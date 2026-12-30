package core

import (
	"crypto/ecdsa"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/crypto/pq"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"github.com/tronprotocol/go-tron/vm"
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
	// SignerAddr, when non-zero, must match the witness or its delegated
	// permission when multi-sign is enabled.
	SignerAddr tcommon.Address
	// PQScheme selects PQ-only signing. Zero reserves an ECDSA signature.
	PQScheme corepb.PQScheme
	// NowFunc optionally overrides wall-clock time (in Unix milliseconds) for
	// deterministic deadline testing.
	NowFunc func() int64
	// PreBuildCheck, when non-nil, is executed inside ProduceBlock after
	// acquiring insertSessionGate and chainmu (and settling async commits) so
	// the producer can re-verify MASTER status, duplicate-witness pause,
	// participation rate, and scheduled slot under the serialized chain lock
	// (matching java-tron DposTask.java:89-118).
	PreBuildCheck func() error
	// OnSigned, when non-nil, is invoked inside ProduceBlock immediately after
	// signFn succeeds and BEFORE insertBlockLocked executes PBFT hooks.
	// Mirrors java-tron BlockHandleImpl.java:51-53 (`broadcast` before
	// `pushBlock`) so a maintenance block hits the wire before any PBFT PREPARE
	// signed by newly rotated SRs can reach java-tron peers.
	OnSigned        func(*types.Block)
	requireEnvelope bool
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
// TAPOS validation, optional production timeout deadline, and AllowMultiSign
// witness permission authorization.
//
// Acquires bc.insertSessionGate and bc.chainmu (and waits for any in-flight
// async commit to settle) so the trial build observes a completely consistent,
// quiesced canonical parent state without racing peer InsertBlock or reorgs.
func BuildBlockWithOptions(bc *BlockChain, pool *txpool.TxPool, witnessAddr tcommon.Address, timestamp int64, opts BuildBlockOptions) (*BuildResult, error) {
	bc.insertSessionGate.Lock()
	defer bc.insertSessionGate.Unlock()
	bc.chainmu.Lock()
	defer bc.chainmu.Unlock()
	if bc.closed.Load() {
		return nil, ErrBlockChainClosed
	}
	if p := bc.commitErr.Load(); p != nil {
		return nil, fmt.Errorf("canonical commit previously failed: %w", *p)
	}
	if p := bc.flushErr.Load(); p != nil {
		return nil, fmt.Errorf("canonical flush previously failed: %w", *p)
	}
	if bc.asyncCommit {
		bc.WaitForCommitSettled()
		if errPtr := bc.commitErr.Load(); errPtr != nil {
			return nil, fmt.Errorf("async commit failed before block build: %w", *errPtr)
		}
	}
	return buildBlockLocked(bc, pool, witnessAddr, timestamp, opts)
}

// ProduceBlock atomically builds, signs, and inserts a block while holding
// bc.insertSessionGate and bc.chainmu (matching java-tron DposTask.java:94-134
// synchronized on Manager), preventing peer blocks, sync sessions, or reorgs
// from interleaving between block construction and canonical insertion.
//
// Invalid pending transactions are evicted after a successful trial build.
// Included ones stay pending until canonical insertion succeeds.
func (bc *BlockChain) ProduceBlock(pool *txpool.TxPool, witnessAddr tcommon.Address, timestamp int64, opts BuildBlockOptions, signFn func(*types.Block) error) (*BuildResult, error) {
	bc.insertSessionGate.Lock()
	defer bc.insertSessionGate.Unlock()
	bc.chainmu.Lock()
	defer bc.chainmu.Unlock()
	if bc.closed.Load() {
		return nil, ErrBlockChainClosed
	}
	if p := bc.commitErr.Load(); p != nil {
		return nil, fmt.Errorf("canonical commit previously failed: %w", *p)
	}
	if p := bc.flushErr.Load(); p != nil {
		return nil, fmt.Errorf("canonical flush previously failed: %w", *p)
	}
	if bc.asyncCommit {
		bc.WaitForCommitSettled()
		if errPtr := bc.commitErr.Load(); errPtr != nil {
			return nil, fmt.Errorf("async commit failed before block production: %w", *errPtr)
		}
	}
	if opts.PreBuildCheck != nil {
		if err := opts.PreBuildCheck(); err != nil {
			return nil, err
		}
	}
	opts.requireEnvelope = true
	res, err := buildBlockLocked(bc, pool, witnessAddr, timestamp, opts)
	if err != nil {
		return nil, err
	}
	if pool != nil && len(res.FailedTxIDs) != 0 {
		pool.RemoveBatch(res.FailedTxIDs)
	}
	if signFn != nil {
		if err := signFn(res.Block); err != nil {
			return nil, err
		}
	}
	if opts.OnSigned != nil {
		opts.OnSigned(res.Block)
	}
	if err := bc.insertBlockLocked(res.Block); err != nil {
		return nil, err
	}
	// Evict included transactions while still holding chainmu so a
	// concurrent reorg cannot restore included transactions and then have our
	// post-lock cleanup delete the newly re-pushed copies.
	if pool != nil {
		if txs := res.Block.Transactions(); len(txs) > 0 {
			included := make([]tcommon.Hash, 0, len(txs))
			for _, tx := range txs {
				included = append(included, tx.Hash())
			}
			pool.RemoveBatch(included)
		}
	}
	return res, nil
}

// buildBlockLocked runs block assembly with bc.insertSessionGate and bc.chainmu
// already held and async commits settled.
func buildBlockLocked(bc *BlockChain, pool *txpool.TxPool, witnessAddr tcommon.Address, timestamp int64, opts BuildBlockOptions) (buildResult *BuildResult, err error) {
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
	dynProps, err := state.LoadDynamicPropertiesStrict(bc.buffer, statedb)
	if err != nil {
		return nil, fmt.Errorf("load dynamic properties: %w", err)
	}

	if err := dynProps.LazyError(); err != nil {
		return nil, fmt.Errorf("load dynamic properties: %w", err)
	}
	if opts.PQScheme != corepb.PQScheme_UNKNOWN_PQ_SCHEME && !pqTxSchemeAllowed(opts.PQScheme, dynProps) {
		return nil, fmt.Errorf("witness scheme %s: %w", opts.PQScheme, ErrPQSignatureNotAllowed)
	}
	if opts.SignerAddr != (tcommon.Address{}) {
		expectedSigner := witnessAddr
		if dynProps.AllowMultiSign() {
			expectedSigner = statedb.WitnessPermissionAddress(witnessAddr)
		}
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

	// TxPool admission checks transactions independently. It has no Java
	// PendingManager revoking session carrying earlier pending writes.
	// Revalidate each envelope and execute in arrival order against this
	// disposable block view. Only ProduceBlock evicts failures.
	var pendingTxs []*types.Transaction
	if pool != nil {
		pendingTxs = pool.Pending()
	}
	forkPassCache := forks.NewVersionPassCache().BlockScope()
	scratch := applyTransactionScratch{buildingBlock: true, enableBlockTemplates: true}

	// Reset per-block energy accumulator.
	dynProps.SetBlockEnergyUsage(0)

	// Execute transactions, collecting successful ones
	var appliedTxProtos []*corepb.Transaction
	var failedTxIDs []tcommon.Hash
	pqTxCount := 0
	shieldedTxCount := 0
	seenTxIDs := make(map[tcommon.Hash]struct{}, len(pendingTxs))
	multiSignOwners := make(map[tcommon.Address]struct{})
	blockNum := parent.Number() + 1

	nowMs := opts.NowFunc
	if nowMs == nil {
		nowMs = func() int64 { return time.Now().UnixMilli() }
	}
	// Estimate the serialized Block header size (including 32B TxTrieRoot, ECDSA
	// or maximum PQ signature, and optional 32B AccountStateRoot) so cumulative packed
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
	}
	reserveWitnessSignature(headerTemplate, opts.PQScheme)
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
		txHash, canonHash, hasCanon := txLookupHashes(tx)
		_, dupRaw := seenTxIDs[txHash]
		dupCanon := false
		if hasCanon {
			_, dupCanon = seenTxIDs[canonHash]
		}
		duplicate := dupRaw || dupCanon
		if !duplicate {
			duplicate, err = bc.hasTransactionBeforeHashes(txHash, canonHash, hasCanon, blockNum)
			if err != nil {
				return nil, fmt.Errorf("duplicate lookup: %w", err)
			}
		}
		if duplicate {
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
		// Pending is ordered by arrival sequence. Manager.generateBlock
		// allows earlier normal transactions but defers all later ones
		// from an owner whose permissions changed in this block.
		ownerBytes, _, ownerErr := tx.ContractOwnerAddress()
		hasOwner := ownerErr == nil && len(ownerBytes) == tcommon.AddressLength
		isPermUpdate := isPermissionMutatingContract(tx.ContractType())
		var ownerAddr tcommon.Address
		if hasOwner {
			ownerAddr = tcommon.BytesToAddress(ownerBytes)
			if _, blocked := multiSignOwners[ownerAddr]; blocked {
				continue
			}
			// Mirror java-tron Manager.generateBlock (Manager.java:1767-1775):
			// reserve multiSignOwners BEFORE processTransaction so even a failed
			// permission-mutating candidate defers later same-owner txs in this block.
			if isPermUpdate {
				multiSignOwners[ownerAddr] = struct{}{}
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
		if bc.engine != nil {
			// Match java-tron Manager.generateBlock -> processTransaction ->
			// validateTapos: re-verify TAPOS against the current canonical head
			// so transactions referencing dropped-fork blocks are evicted
			// instead of producing a block that InsertBlock/peers reject.
			if err := ValidateTAPOSStrict(tx, buildBuf); err != nil {
				if err != ErrTaposBadLength && err != ErrTaposUnknownRef && err != ErrTaposHashMismatch {
					return nil, fmt.Errorf("build TAPOS check: %w", err)
				}
				log.Debug("Evicting tx with stale TAPOS in build", "tx", fmt.Sprintf("%x", txHash[:8]), "err", err)
				failedTxIDs = append(failedTxIDs, txHash)
				continue
			}
		}
		// Reuse recovered signers, never an admission-time authorization
		// decision: scheme gates, deduplication and permissions can change.
		// Standalone BuildBlock unit-test harnesses allow completely unsigned
		// synthetic fixtures; ProduceBlock, signed transactions, and
		// permission-updated owners always enforce full envelope validation.
		validateEnvelope := opts.requireEnvelope ||
			(hasOwner && bc.HasPermissionUpdatedOwnerForTx(ownerAddr, tx)) ||
			len(tx.Proto().GetSignature()) > 0 || len(tx.Proto().GetPqAuthSig()) > 0
		result, err := applyTransactionWithScratch(statedb, dynProps, tx, prevBlockTime, true, prevBlockHeadSlot, timestamp, blockNum,
			bc.vmKV(buildBuf), bc.ActiveWitnesses(), bc.config.EnergyLimitForkBlockNum(), bc.effectiveGenesisHash(),
			witnessAddr, true, validateEnvelope, false, forkPassCache, nil, &scratch, nil, nil)
		if dbErr := dynProps.LazyError(); dbErr != nil {
			return nil, fmt.Errorf("build dynamic properties: %w", dbErr)
		}
		if dbErr := statedb.Error(); dbErr != nil {
			return nil, fmt.Errorf("statedb error during block build: %w", dbErr)
		}
		if errors.Is(err, errTransactionStorage) {
			return nil, err
		}
		if err != nil {
			log.Debug("Skipping tx in build", "tx", fmt.Sprintf("%x", txHash[:8]), "err", err)
			failedTxIDs = append(failedTxIDs, txHash)
			continue // skip failing transactions
		}
		vm.ReleaseExecutionLogs(result.Logs)
		result.Logs = nil
		if hasOwner && bc.HasPermissionUpdatedOwnerForTx(ownerAddr, tx) {
			tx.SetValidatedPermToken(bc.permUpdatedOwners.CurrentToken())
		}
		txPB := proto.Clone(tx.Proto()).(*corepb.Transaction)
		// Match java-tron Manager.processTransaction (line 1579) ->
		// TransactionCapsule.setResultCode: Block.Transactions[i].Ret[0] carries
		// ONLY ContractRet (when supportVM / AllowCreationOfContracts is active).
		// Extended actuator output fields (OrderId, OrderDetails,
		// CancelUnfreezeV2Amount, etc.) belong solely in TransactionInfo and
		// would exceed MAX_RESULT_SIZE_IN_TX (64 B) if serialized onto the wire.
		if dynProps.AllowCreationOfContracts() {
			txPB.Ret = []*corepb.Transaction_Result{{
				ContractRet: corepb.Transaction_ResultContractResult(result.ContractRet),
			}}
		} else {
			txPB.Ret = nil
		}
		appliedTxProtos = append(appliedTxProtos, txPB)
		seenTxIDs[txHash] = struct{}{}
		if hasCanon {
			seenTxIDs[canonHash] = struct{}{}
		}
		currentSize += int64(protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(txPB)))
		if hasPQSignature {
			pqTxCount++
		}
		if isShielded {
			shieldedTxCount++
		}
		statedb.FinalizeTransaction()
		accumulateBlockEnergyUsage(dynProps, statedb, prevBlockTime, result, forkPassCache)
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

	// Post-transaction rewards, maintenance, FlushRooted, and statedb.Commit do
	// not affect the block header (TxTrieRoot / AccountStateRoot / Version) and
	// would be immediately discarded by defer buildBuf.Discard(); canonical
	// InsertBlock runs them when applying the produced block.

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

	if err := statedb.Error(); err != nil {
		return nil, fmt.Errorf("finalize build state: %w", err)
	}
	if err := dynProps.LazyError(); err != nil {
		return nil, fmt.Errorf("finalize build properties: %w", err)
	}
	return &BuildResult{Block: block, FailedTxIDs: failedTxIDs}, nil
}

// Include the enclosing BlockHeader length prefix in the size estimate.
func reserveWitnessSignature(header *corepb.BlockHeader, scheme corepb.PQScheme) {
	if scheme == corepb.PQScheme_UNKNOWN_PQ_SCHEME {
		header.WitnessSignature = make([]byte, 65)
		return
	}
	keySize, _ := pq.PublicKeySize(scheme)
	sigSize := pq.FnDsa512SignatureMaxSize
	if scheme == corepb.PQScheme_ML_DSA_44 {
		sigSize = pq.MlDsa44SignatureSize
	}
	header.PqAuthSig = &corepb.PQAuthSig{Scheme: scheme, PublicKey: make([]byte, keySize), Signature: make([]byte, sigSize)}
}

// PQSigner keeps private key custody with the caller. Sign receives the
// SHA-256 digest of BlockHeader.raw_data, without the block number prefix.
type PQSigner struct {
	Scheme    corepb.PQScheme
	PublicKey []byte
	Sign      func(digest []byte) ([]byte, error)
}

// SignBlockWithPQ installs a PQ-only signature after verifying the callback
// output with the configured public key. Failure leaves the header unchanged.
func SignBlockWithPQ(block *types.Block, signer PQSigner) error {
	if block == nil || block.Proto().GetBlockHeader().GetRawData() == nil || signer.Sign == nil {
		return fmt.Errorf("missing PQ signer or block header")
	}
	addr, err := pq.Address(signer.Scheme, signer.PublicKey)
	if err != nil {
		return err
	}
	data, err := proto.Marshal(block.Proto().BlockHeader.RawData)
	if err != nil {
		return fmt.Errorf("marshal header: %w", err)
	}
	digest := sha256.Sum256(data)
	sig, err := signer.Sign(append([]byte(nil), digest[:]...))
	if err != nil {
		return fmt.Errorf("sign PQ header: %w", err)
	}
	auth := &corepb.PQAuthSig{Scheme: signer.Scheme, PublicKey: append([]byte(nil), signer.PublicKey...), Signature: append([]byte(nil), sig...)}
	if err := pq.Validate(auth, addr, digest[:]); err != nil {
		return err
	}
	block.SetWitnessSignature(nil)
	block.Proto().BlockHeader.PqAuthSig = auth
	return nil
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

	block.Proto().BlockHeader.PqAuthSig = nil
	block.SetWitnessSignature(sig)
	return nil
}
