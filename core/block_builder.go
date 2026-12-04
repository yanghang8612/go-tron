package core

import (
	"crypto/ecdsa"
	"crypto/sha256"
	"fmt"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// BuildResult holds the output of BuildBlock.
type BuildResult struct {
	Block       *types.Block
	FailedTxIDs []tcommon.Hash // transactions that failed validation and should be evicted
}

// BuildBlockOptions configures optional consensus production constraints for
// BuildBlockWithOptions. Zero values disable optional checks so BuildBlock
// retains full backwards compatibility for existing callers and tests.
type BuildBlockOptions struct {
	// DeadlineMs, when > 0, stops packing additional transactions once
	// NowFunc() > DeadlineMs (mirrors java-tron Manager.generateBlock's
	// BLOCK_PRODUCED_TIME_OUT cutoff).
	DeadlineMs int64
	// SignerAddr, when non-zero and AllowMultiSign is active, must match
	// statedb.WitnessPermissionAddress(witnessAddr) (mirrors java-tron
	// Manager.java:1650-1657).
	SignerAddr tcommon.Address
	// NowFunc optionally overrides wall-clock time (in Unix milliseconds) for
	// deterministic deadline testing.
	NowFunc func() int64
}

// BuildBlock assembles a new block from pending transactions.
// Failing transactions are skipped rather than aborting the block.
// The returned block is unsigned — call SignBlock separately.
func BuildBlock(bc *BlockChain, pool *txpool.TxPool, witnessAddr tcommon.Address, timestamp int64) (*BuildResult, error) {
	return BuildBlockWithOptions(bc, pool, witnessAddr, timestamp, BuildBlockOptions{})
}

// BuildBlockWithOptions assembles a new block from pending transactions while
// enforcing java-tron's block packing constraints: 2MB BlockSize cap, single
// ShieldedTransferContract cap, per-owner serialization after
// AccountPermissionUpdateContract, duplicate transaction skipping/eviction,
// optional production timeout deadline, and AllowMultiSign witness permission
// authorization.
func BuildBlockWithOptions(bc *BlockChain, pool *txpool.TxPool, witnessAddr tcommon.Address, timestamp int64, opts BuildBlockOptions) (buildResult *BuildResult, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			if overflow, ok := tcommon.ArithmeticOverflowFromPanic(recovered); ok {
				buildResult = nil
				err = overflow
				return
			}
			panic(recovered)
		}
	}()
	parent := bc.CurrentBlock()

	// Open StateDB from parent's state root (side store keyed by block
	// hash; falls back to the genesis state root for block #1). Goes
	// through bc.chaindb so frozen blocks transparently resolve through
	// the freezer's `state_roots` table.
	parentRoot, ok, err := bc.stateRootForKnownBlockStrict(parent)
	if err != nil {
		return nil, fmt.Errorf("parent state root: %w", err)
	}
	if !ok {
		return nil, fmt.Errorf("parent state root for block %d not available", parent.Number())
	}
	statedb, err := state.New(parentRoot, bc.stateDB)
	if err != nil {
		return nil, fmt.Errorf("open state: %w", err)
	}
	if err := bc.configureStateCodeColdHistory(statedb); err != nil {
		return nil, fmt.Errorf("configure cold code history: %w", err)
	}

	// Throwaway buffer: all rawdb-accumulator writes during block assembly
	// (cycle rewards, brokerage snapshots, VI accumulations) go here and are
	// never flushed to disk. Reads fall through to bc.buffer first so pending
	// but not-yet-solidified writes from prior blocks (including shielded
	// Merkle anchors) are visible during block assembly. The statedb still sees
	// the full reward (correct account_state_root), and InsertBlock → applyBlock
	// → ProcessBlock is the single canonical rawdb write path. Without this,
	// BuildBlock would write to bc.db directly, then applyBlock would read those
	// values and add again — doubling cycleReward[N][witness] and allowance.
	buildBuf := blockbuffer.New(bc.buffer)
	buildBuf.BeginBlock(tcommon.Hash{}, 0) // sentinel hash; this layer is never committed
	// Trial execution owns this disposable overlay. Remove only its copied
	// canonical identity; never relax the canonical accumulator parent checks.
	trialHead, present, err := rawdb.ReadStateCommitmentHead(buildBuf)
	if err != nil {
		return nil, err
	}
	if !present {
		return nil, rawdb.ErrStateCommitmentHead
	}
	trialHead.BlockHash = tcommon.Hash{}
	trialHead.ParentHash = tcommon.Hash{}
	if err = rawdb.WriteStateCommitmentHead(buildBuf, trialHead); err != nil {
		return nil, err
	}

	statedb.SetAccountKVIndexStore(buildBuf)

	// statedb is already opened at parentRoot; reuse it as the system-KV reader
	// so rooted dynprops load from the parent state the built block extends.
	dynProps := state.LoadDynamicProperties(bc.buffer, statedb)

	// Match java-tron Manager.generateBlock (lines 1650-1657): when
	// AllowMultiSign is active and a signing key address is supplied, refuse to
	// build a block if the signer does not match the witness account's
	// authorized witness permission address.
	if dynProps.AllowMultiSign() && opts.SignerAddr != (tcommon.Address{}) {
		expectedSigner := statedb.WitnessPermissionAddress(witnessAddr)
		if opts.SignerAddr != expectedSigner {
			return nil, fmt.Errorf("witness permission mismatch: signer %s != authorized %s", opts.SignerAddr, expectedSigner)
		}
	}

	// Load witnesses into statedb for maintenance access. Witness index and
	// capsules are rooted in the parent state; GetWitness hydrates the cache
	// without marking records dirty.
	witnessAddrs := statedb.ReadWitnessIndex()
	for _, addr := range witnessAddrs {
		_ = statedb.GetWitness(addr)
	}

	// Pull all pending transactions
	pendingTxs := pool.Pending()

	// Reset per-block energy accumulator.
	dynProps.SetBlockEnergyUsage(0)

	// Execute transactions, collecting successful ones
	var appliedTxProtos []*corepb.Transaction
	var failedTxIDs []tcommon.Hash
	pqTxCount := 0
	shieldedTxCount := 0
	seenTxIDs := make(map[tcommon.Hash]struct{}, len(pendingTxs))
	multiSignOwners := make(map[tcommon.Address]struct{})
	packedOwners := make(map[tcommon.Address]struct{})
	blockNum := parent.Number() + 1

	nowMs := opts.NowFunc
	if nowMs == nil {
		nowMs = func() int64 { return time.Now().UnixMilli() }
	}
	// Estimate the serialized Block header size (including 32B TxTrieRoot, 65B
	// WitnessSignature, and optional 32B AccountStateRoot) so cumulative packed
	// transactions never exceed params.BlockSize (2,000,000 bytes).
	headerTemplate := &corepb.BlockHeader{
		RawData: &corepb.BlockHeaderRaw{
			Number:         int64(blockNum),
			Timestamp:      timestamp,
			ParentHash:     parent.Hash().Bytes(),
			WitnessAddress: witnessAddr.Bytes(),
			Version:        bc.config.EffectiveBlockVersion(),
			TxTrieRoot:     make([]byte, tcommon.HashLength),
		},
		WitnessSignature: make([]byte, 65),
	}
	if dynProps.AllowAccountStateRoot() {
		headerTemplate.RawData.AccountStateRoot = make([]byte, tcommon.HashLength)
	}
	currentSize := int64(proto.Size(&corepb.Block{BlockHeader: headerTemplate}))

	// The block being built has not yet committed, so the chain head
	// timestamp is the parent's — same value java-tron actuators see via
	// LatestBlockHeaderTimestamp during processTransaction.
	prevBlockTime := parent.Timestamp()
	prevBlockHeadSlot := HeadSlot(prevBlockTime, bc.GenesisTimestamp())
	writeHistoryBlockHash(statedb, dynProps, blockNum, parent.Hash())
	accountStateMark := statedb.JournalMark()

	for _, tx := range pendingTxs {
		if opts.DeadlineMs > 0 && nowMs() > opts.DeadlineMs {
			log.Warn("Block build deadline exceeded; stopping tx packing",
				"block", blockNum, "packed", len(appliedTxProtos))
			break
		}
		txHash := tx.Hash()
		if _, dup := seenTxIDs[txHash]; dup || bc.HasTransaction(txHash) {
			failedTxIDs = append(failedTxIDs, txHash)
			continue
		}
		// Enforce java-tron Manager.generateBlock's ChainConstant.BLOCK_SIZE
		// (2,000,000 B) cap. Include maxResultSizeInTx (64 B) headroom when Ret
		// is not yet attached so the finalized block stays within BLOCK_SIZE.
		rawTxSize := proto.Size(tx.Proto())
		retHeadroom := 0
		if len(tx.Proto().GetRet()) == 0 {
			retHeadroom = int(maxResultSizeInTx)
		}
		estPackSize := int64(protowire.SizeTag(1) + protowire.SizeBytes(rawTxSize+retHeadroom))
		if currentSize+estPackSize > params.BlockSize {
			continue // postponed — try packing smaller transactions
		}
		isShielded := tx.ContractType() == corepb.Transaction_Contract_ShieldedTransferContract
		if isShielded && shieldedTxCount >= params.ShieldedTransInBlockCounts {
			continue
		}
		// Match java-tron Manager.generateBlock (lines 1722-1731): isolate
		// AccountPermissionUpdateContract from any other transaction by the
		// same owner in the same block (both directions, since TxPool.Pending
		// returns map iteration order).
		ownerBytes, _, ownerErr := tx.ContractOwnerAddress()
		hasOwner := ownerErr == nil && len(ownerBytes) > 0
		isPermUpdate := tx.ContractType() == corepb.Transaction_Contract_AccountPermissionUpdateContract
		var ownerAddr tcommon.Address
		if hasOwner {
			ownerAddr = tcommon.BytesToAddress(ownerBytes)
			if _, blocked := multiSignOwners[ownerAddr]; blocked {
				continue
			}
			if isPermUpdate {
				if _, alreadyPacked := packedOwners[ownerAddr]; alreadyPacked {
					continue
				}
			}
		}
		if tx.ContractType() == corepb.Transaction_Contract_ExchangeTransactionContract &&
			!dynProps.AllowHardenExchangeCalculation() {
			continue
		}
		hasPQSignature := dynProps.AllowPQSignatures() && len(tx.Proto().GetPqAuthSig()) != 0
		if hasPQSignature && pqTxCount >= 1000 {
			continue
		}
		if hasOwner && bc.HasPermissionUpdatedOwner(ownerAddr) {
			// Match java-tron Manager.generateBlock (lines 1736-1738): an owner
			// whose permissions changed in a prior block or reorg must have its
			// remaining TxPool transactions re-verified against current permissions
			// so stale signatures are evicted instead of producing an invalid block.
			multiSigByAddress := forks.PassVersionFromStore(statedb, 27, prevBlockTime, dynProps.MaintenanceTimeInterval(), bc.effectiveGenesisHash() == params.NileGenesisHash)
			if err := ValidateTxEnvelope(tx, statedb, multiSigByAddress, dynProps); err != nil {
				log.Debug("Evicting tx invalidated by prior permission update", "tx", fmt.Sprintf("%x", txHash[:8]), "err", err)
				failedTxIDs = append(failedTxIDs, txHash)
				continue
			}
		}
		// Producer pulls from txpool whose Add gate already validates the
		// envelope; re-validating here would re-recover signatures for every
		// pending tx on every slot. Trust the pool, run only actuator.Validate.
		result, err := applyTransaction(statedb, dynProps, tx, prevBlockTime, true, prevBlockHeadSlot, timestamp, blockNum,
			bc.vmKV(buildBuf), bc.ActiveWitnesses(), bc.config.EnergyLimitForkBlockNum(), bc.effectiveGenesisHash(),
			tcommon.Address{}, true, false, false, nil, nil)
		if err != nil {
			log.Debug("Skipping tx in build", "tx", fmt.Sprintf("%x", txHash[:8]), "err", err)
			failedTxIDs = append(failedTxIDs, txHash)
			continue // skip failing transactions
		}
		txPB := proto.Clone(tx.Proto()).(*corepb.Transaction)
		txPB.Ret = []*corepb.Transaction_Result{buildTransactionResult(result)}
		appliedTxProtos = append(appliedTxProtos, txPB)
		seenTxIDs[txHash] = struct{}{}
		currentSize += int64(protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(txPB)))
		if hasPQSignature {
			pqTxCount++
		}
		if isShielded {
			shieldedTxCount++
		}
		if hasOwner {
			packedOwners[ownerAddr] = struct{}{}
			if isPermUpdate {
				multiSignOwners[ownerAddr] = struct{}{}
			}
		}
		statedb.FinalizeTransaction()
		// Producer builds a single block: nothing to amortize, so no fork-pass
		// cache (the block-apply path threads bc.versionPassCache instead).
		accumulateBlockEnergyUsage(dynProps, statedb, prevBlockTime, result, nil)
	}

	var accountStateRoot tcommon.Hash
	if dynProps.AllowAccountStateRoot() {
		accountStateRoot, err = defaultStateRootAdapter.JavaAccountStateRoot(statedb, parent.AccountStateRoot(), accountStateMark)
		if err != nil {
			return nil, fmt.Errorf("account state root: %w", err)
		}
	}

	// Per-block adaptive energy limit adjustment. Under harden, a ceiling overflow
	// is a consensus-invalid state (java would reject such a block), so abandon the
	// build rather than emit a block peers would reject.
	if dynProps.AllowAdaptiveEnergy() {
		UpdateTotalEnergyAverageUsage(dynProps, bc.GenesisTimestamp())
		if err := UpdateAdaptiveTotalEnergyLimit(dynProps); err != nil {
			return nil, fmt.Errorf("adaptive total energy limit: %w", err)
		}
	}

	// Pay block reward to witness (brokerage-aware once change_delegation is on)
	// and drain the transaction-fee pool share. Writes go through buildBuf
	// (throwaway) so they don't reach disk here.
	payBlockReward(buildBuf, statedb, dynProps, witnessAddr, dynProps.WitnessPayPerBlock())
	payStandbyWitness(buildBuf, statedb, dynProps)
	payTransactionFeeReward(buildBuf, statedb, dynProps, witnessAddr)

	// Run maintenance if at boundary (before commit so allowances are included).
	// Match MaintenanceManager.applyBlock: block #1 advances next_maintenance_time
	// without running ProcessProposals or doMaintenance.
	if dynProps.NextMaintenanceTime() > 0 && timestamp >= dynProps.NextMaintenanceTime() {
		if blockNum != 1 {
			// nil cache: the producer builds a single block, not a replay of many
			// boundaries, so the terminal-skip cache has nothing to amortise. Result
			// is identical to the cached path (the cache only elides redundant reads).
			if err := ProcessProposals(buildBuf, statedb, dynProps, bc.ActiveWitnesses(), dynProps.NextMaintenanceTime(), forks.NewForkControllerFromState(statedb, bc.effectiveGenesisHash() == params.NileGenesisHash), nil, bc.effectiveGenesisHash()); err != nil {
				return nil, fmt.Errorf("process proposals: %w", err)
			}
			adapter := &chainHeaderAdapter{
				statedb:          statedb,
				dynProps:         dynProps,
				genesisWitnesses: bc.genesisWitnesses,
			}
			allWitnesses := bc.gatherWitnessVotes(statedb)
			dpos.TryRemoveThePowerOfTheGr(adapter, allWitnesses)
			applyRewardVI(buildBuf, statedb, dynProps)
			hasPendingVotes, err := applyPendingVotes(statedb)
			if err != nil {
				return nil, fmt.Errorf("apply pending votes: %w", err)
			}
			if hasPendingVotes {
				allWitnesses = bc.gatherWitnessVotes(statedb)
				sorted := dpos.SortWitnessesByVotesWithOptimization(allWitnesses, dynProps.ConsensusLogicOptimization())
				if !dynProps.ChangeDelegation() {
					dpos.DistributeLegacyStandby(adapter, sorted)
				}
			}
			// Writes go through buildBuf (throwaway); applyBlock's maintenance
			// path is the canonical writer.
			applyRewardCycleSnapshot(buildBuf, statedb, dynProps)
		}
		nextMaint := dpos.CalcNextMaintenanceTime(timestamp, dynProps.NextMaintenanceTime(), dynProps.MaintenanceTimeInterval())
		dynProps.SetNextMaintenanceTime(nextMaint)
	}

	// Stage rooted dynprops into the system account's KV before Commit, exactly
	// as applyBlock does, so the built block's internal state root matches what
	// the applier recomputes on the same block (producer/replay consistency).
	if err := dynProps.FlushRooted(statedb); err != nil {
		return nil, fmt.Errorf("flush rooted dynamic properties: %w", err)
	}

	// Commit state so the throwaway StateDB observes the same post-processing
	// path as applyBlock. The full root is persisted only by InsertBlock;
	// java-tron's block header carries the lightweight account-state root.
	_, err = statedb.Commit()
	if err != nil {
		return nil, fmt.Errorf("commit state: %w", err)
	}

	// Construct the block
	txTrieRoot, err := types.TransactionMerkleRoot(appliedTxProtos)
	if err != nil {
		return nil, fmt.Errorf("transaction merkle root: %w", err)
	}
	raw := &corepb.BlockHeaderRaw{
		Number:         int64(blockNum),
		Timestamp:      timestamp,
		ParentHash:     parent.Hash().Bytes(),
		WitnessAddress: witnessAddr.Bytes(),
		Version:        bc.config.EffectiveBlockVersion(),
		TxTrieRoot:     txTrieRoot.Bytes(),
	}
	if dynProps.AllowAccountStateRoot() {
		raw.AccountStateRoot = accountStateRoot.Bytes()
	}
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: raw,
		},
		Transactions: appliedTxProtos,
	})

	return &BuildResult{Block: block, FailedTxIDs: failedTxIDs}, nil
}

// SignBlock signs the block with the witness private key.
// The signature is SHA256(marshaled BlockHeaderRaw) signed with ECDSA.
func SignBlock(block *types.Block, privKey *ecdsa.PrivateKey) error {
	headerRaw := block.Proto().BlockHeader.RawData
	data, err := proto.Marshal(headerRaw)
	if err != nil {
		return fmt.Errorf("marshal header: %w", err)
	}

	hash := sha256.Sum256(data)
	sig, err := crypto.Sign(hash[:], privKey)
	if err != nil {
		return fmt.Errorf("sign: %w", err)
	}

	block.SetWitnessSignature(sig)
	return nil
}
