package freezer

import (
	"errors"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	coretypes "github.com/tronprotocol/go-tron/core/types"
)

// BlockExpiryStore is the optional ancient-store surface used by Erigon-aligned
// full and minimal modes to permanently discard historical blocks, receipts,
// and transaction indexes outside the rolling retention window without building
// cold chain snapshots.
type BlockExpiryStore interface {
	Tail() (uint64, error)
	V2Tail() uint64
	ExpirableV2Tail(targetTail uint64) uint64
	ExpireV2Tail(targetTail uint64) (oldTail, newTail uint64, removedSegments int, err error)
	AdvanceExpiredV2Range(from, to uint64) error
	TruncateTail(items uint64) (uint64, error)
	PruneTailFiles() (uint64, error)
}

func (r *Runner) blockExpiryEnabled() bool {
	return r != nil && r.cfg.BlockExpiryWindow > 0
}

func (r *Runner) blockExpiryFloor() uint64 {
	var floor uint64
	if r == nil {
		return 0
	}
	if r.chain != nil && r.chain.DB() != nil {
		if tail, ok, err := rawdb.ReadChainBlockExpiryTail(r.chain.DB()); err == nil && ok && tail > floor {
			floor = tail
		}
	}
	if store, ok := r.freezer.(BlockExpiryStore); ok {
		if tail, err := store.Tail(); err == nil && tail > floor {
			floor = tail
		}
	}
	return floor
}

func (r *Runner) computeBlockExpiryTarget(solid, freezeTo uint64) uint64 {
	if !r.blockExpiryEnabled() || solid <= r.cfg.BlockExpiryWindow {
		return 0
	}
	target := solid - r.cfg.BlockExpiryWindow
	if capExclusive := freezeTo + 1; target > capExclusive {
		target = capExclusive
	}
	return target
}

// pinGenesisHot ensures genesis block #0 (body, hash->number index, optional
// tx_infos and state root) is durably persisted in hot Pebble before block #0
// is removed from ancient storage. Startup, CHAINID, and P2P Hello always rely
// on block #0 remaining readable even when blocks [1, tail) have expired.
func (r *Runner) pinGenesisHot() error {
	if r == nil || r.chain == nil || r.chain.DB() == nil {
		return errors.New("freezer: nil chain database while pinning genesis")
	}
	db := r.chain.DB()
	if existingHash, ok, err := rawdb.ReadHotGenesisBlockHash(db); err != nil {
		return fmt.Errorf("freezer: inspect hot genesis block before expiry: %w", err)
	} else if ok {
		if err := rawdb.WriteBlockNumber(db, existingHash, 0); err != nil {
			return fmt.Errorf("freezer: pin genesis block number: %w", err)
		}
		return syncKVStore(db)
	}
	if r.freezer == nil {
		return errors.New("freezer: genesis block missing from hot KV and ancient store is nil")
	}
	rawBody, err := r.freezer.Ancient(rawdbAncientBlocks, 0)
	if err != nil {
		return fmt.Errorf("freezer: read ancient genesis block before expiry: %w", err)
	}
	genesisBlock, err := coretypes.UnmarshalBlock(rawBody)
	if err != nil {
		return fmt.Errorf("freezer: decode ancient genesis block before expiry: %w", err)
	}
	if genesisBlock.Number() != 0 {
		return fmt.Errorf("freezer: ancient genesis block has number %d", genesisBlock.Number())
	}
	batch := db.NewBatch()
	defer batch.Reset()
	if err := rawdb.WriteBlockEncoded(batch, genesisBlock, rawBody); err != nil {
		return fmt.Errorf("freezer: pin genesis block body: %w", err)
	}
	if rawTxInfos, err := r.freezer.Ancient(rawdbAncientTxInfos, 0); err == nil && len(rawTxInfos) > 0 {
		if err := rawdb.WriteTransactionInfosRaw(batch, 0, rawTxInfos); err != nil {
			return fmt.Errorf("freezer: pin genesis tx infos: %w", err)
		}
	}
	if rawRoot, err := r.freezer.Ancient(rawdbAncientStateRoots, 0); err == nil && len(rawRoot) == tcommon.HashLength {
		if err := rawdb.WriteBlockStateRoot(batch, genesisBlock.Hash(), tcommon.BytesToHash(rawRoot)); err != nil {
			return fmt.Errorf("freezer: pin genesis state root: %w", err)
		}
	}
	if err := batch.Write(); err != nil {
		return fmt.Errorf("freezer: commit pinned genesis batch: %w", err)
	}
	if err := syncKVStore(db); err != nil {
		return fmt.Errorf("freezer: sync pinned genesis: %w", err)
	}
	if pinnedHash, ok, err := rawdb.ReadHotGenesisBlockHash(db); err != nil || !ok || pinnedHash != genesisBlock.Hash() {
		return fmt.Errorf("freezer: genesis block verification failed after pin (ok=%v err=%v)", ok, err)
	}
	return nil
}

func syncKVStore(db ethdb.KeyValueStore) error {
	if syncer, ok := db.(interface{ SyncKeyValue() error }); ok {
		return syncer.SyncKeyValue()
	}
	return nil
}

// deleteBlockScopedDerivedHotRows removes hot block-keyed derived rows
// (at-* account traces, btrace-* balance traces, psd-* PBFT sign data, tbi-*
// shielded tree block index, mti-* shielded merkle roots by block) for [lo, hi],
// always skipping genesis block #0. AccountTrace rows are removed before
// btrace-* so owner addresses can be discovered from the balance trace.
func deleteBlockScopedDerivedHotRows(db ethdb.KeyValueStore, lo, hi uint64) error {
	if db == nil {
		return nil
	}
	if lo == 0 {
		lo = 1
	}
	if lo > hi {
		return nil
	}
	batch := db.NewBatch()
	defer batch.Reset()
	flush := func() error {
		if batch.ValueSize() == 0 {
			return nil
		}
		if err := batch.Write(); err != nil {
			return err
		}
		batch.Reset()
		return nil
	}
	for num := lo; num <= hi; num++ {
		if btrace, foundTrace, err := rawdb.ReadBlockBalanceTraceStrict(db, int64(num)); err != nil {
			return fmt.Errorf("freezer: read expiring balance trace %d: %w", num, err)
		} else if foundTrace && btrace != nil {
			seenOwners := make(map[tcommon.Address]struct{})
			for _, txTrace := range btrace.GetTransactionBalanceTrace() {
				for _, op := range txTrace.GetOperation() {
					addrBytes := op.GetAddress()
					if len(addrBytes) != tcommon.AddressLength {
						continue
					}
					addr := tcommon.BytesToAddress(addrBytes)
					if _, dup := seenOwners[addr]; dup {
						continue
					}
					seenOwners[addr] = struct{}{}
					if err := rawdb.DeleteAccountTrace(batch, addr.Bytes(), int64(num)); err != nil {
						return fmt.Errorf("freezer: delete expiring account trace %d owner %x: %w", num, addr, err)
					}
				}
			}
		}
		if err := rawdb.DeleteBlockBalanceTrace(batch, int64(num)); err != nil {
			return err
		}
		if err := rawdb.DeleteBlockSignData(batch, int64(num)); err != nil {
			return err
		}
		if err := rawdb.DeleteTreeBlockIndex(batch, int64(num)); err != nil {
			return err
		}
		if err := rawdb.DeleteMerkleTreeRootByBlock(batch, int64(num)); err != nil {
			return err
		}
		if batch.ValueSize() >= txIndexDeleteBatchBytes {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	return flush()
}

// deleteExpiredDerivedHotArtifacts removes hot Pebble derived/index rows for
// expired blocks in [lo, hi] (tx-*, ti-*, bh-*, bsr-*, at-*, btrace-*, psd-*,
// tbi-*, mti-*, sb-*) while keeping b-* and tib-* intact so a crash before
// AdvanceExpiredV2Range can safely retry from hot bodies without orphaning
// derived keys. Always skips genesis block #0.
func (r *Runner) deleteExpiredDerivedHotArtifacts(lo, hi uint64, blockHashes []tcommon.Hash, txHashes [][32]byte) error {
	if r == nil || r.chain == nil || r.chain.DB() == nil {
		return nil
	}
	db := r.chain.DB()
	if lo == 0 {
		lo = 1
		if len(blockHashes) > 0 {
			blockHashes = blockHashes[1:]
		}
	}
	if lo > hi {
		return nil
	}

	// 1. Delete hot tx-index (tx-*) and any legacy per-tx receipt (ti-*) rows.
	if len(txHashes) > 0 {
		batch := db.NewBatchWithSize(txIndexDeleteBatchBytes)
		defer batch.Reset()
		flush := func() error {
			if batch.ValueSize() == 0 {
				return nil
			}
			if err := batch.Write(); err != nil {
				return err
			}
			batch.Reset()
			return nil
		}
		for _, h := range txHashes {
			if err := r.checkStopping(); err != nil {
				return err
			}
			if err := rawdb.DeleteTransactionIndex(batch, h[:]); err != nil {
				return err
			}
			if err := rawdb.DeleteTransactionInfo(batch, h[:]); err != nil {
				return err
			}
			if batch.ValueSize() >= txIndexDeleteBatchBytes {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		if err := flush(); err != nil {
			return err
		}
	}

	// 2. Delete bsr-* and bh-* rows (including non-height-prefixed synthetic
	// test hashes) without touching b-* / tib-* yet.
	if len(blockHashes) > 0 && uint64(len(blockHashes)-1) == hi-lo {
		if err := rawdb.DeleteFrozenBlockStateRoots(db, blockHashes); err != nil {
			return err
		}
		bhBatch := db.NewBatchWithSize(txIndexDeleteBatchBytes)
		defer bhBatch.Reset()
		for _, hash := range blockHashes {
			if err := rawdb.DeleteBlockNumber(bhBatch, hash); err != nil {
				return err
			}
			if bhBatch.ValueSize() >= txIndexDeleteBatchBytes {
				if err := bhBatch.Write(); err != nil {
					return err
				}
				bhBatch.Reset()
			}
		}
		if bhBatch.ValueSize() > 0 {
			if err := bhBatch.Write(); err != nil {
				return err
			}
		}
	} else {
		if _, _, err := rawdb.DeleteFrozenBlockHashesInRange(db, lo, hi); err != nil {
			return err
		}
	}

	// 3. Delete block-keyed derived rows (at-*, btrace-*, psd-*, tbi-*, mti-*)
	// and hot section blooms (sb-*).
	if err := deleteBlockScopedDerivedHotRows(db, lo, hi); err != nil {
		return err
	}
	if _, err := rawdb.DeleteHotSectionBloomsBefore(db, hi+1); err != nil {
		return err
	}
	return nil
}

// expireDirectHotSegment skips V2 Zstd compression and tx-index publication
// during catch-up sync when the entire next direct segment [freezeFromN, capExclusive)
// is already older than the block-expiry boundary.
//
// Crash-safe commit order:
//  1. Pin genesis #0 hot (when freezeFromN == 0).
//  2. Persist StageChainBlockExpiry = capExclusive (fsync) so readers/P2P fail
//     closed immediately on crash.
//  3. Delete all derived hot keys (tx-*, ti-*, bh-*, bsr-*, at-*, btrace-*,
//     psd-*, tbi-*, mti-*, sb-*) while b-* bodies remain intact for retry.
//  4. Advance ancient V2 tail (atomic tail.json fsync).
//  5. Delete hot b-*/tib-* range and advance remaining freezer stage bounds.
//     A crash between (4) and (5) leaves zero derived orphans; restart's
//     HasHotFrozenBlockRows sweep finishes deleting b-*/tib-*.
func (r *Runner) expireDirectHotSegment(freezeFromN, capExclusive uint64) (uint64, error) {
	store, ok := r.freezer.(BlockExpiryStore)
	if !ok || capExclusive <= freezeFromN {
		return 0, nil
	}
	db := r.chain.DB()
	// Verify the retained boundary block capExclusive exists and has a canonical
	// hash before advancing the irreversible expiry boundary.
	boundaryHash, hasBoundary, err := r.chain.ReadBlockHashByNumberStrict(capExclusive)
	if err != nil {
		return 0, fmt.Errorf("freezer: read canonical boundary block %d before direct expiry: %w", capExclusive, err)
	}
	if !hasBoundary || boundaryHash == (tcommon.Hash{}) {
		return 0, nil
	}
	if freezeFromN == 0 {
		if err := r.pinGenesisHot(); err != nil {
			return 0, err
		}
	}

	blockHashes := make([]tcommon.Hash, 0, capExclusive-freezeFromN)
	var txHashes [][32]byte
	for num := freezeFromN; num < capExclusive; num++ {
		if err := r.checkStopping(); err != nil {
			return 0, err
		}
		rawBody, ok, err := r.chain.ReadBlockRawStrict(num)
		if err != nil {
			return 0, fmt.Errorf("freezer: read hot block %d for direct expiry: %w", num, err)
		}
		if !ok || len(rawBody) == 0 {
			return 0, errMissingBlock(num)
		}
		blk, err := coretypes.UnmarshalBlock(rawBody)
		if err != nil {
			return 0, fmt.Errorf("freezer: decode hot block %d for direct expiry: %w", num, err)
		}
		blockHashes = append(blockHashes, blk.Hash())
		if num > 0 {
			for _, tx := range blk.Transactions() {
				txHashes = append(txHashes, tx.Hash())
			}
		}
	}

	frozenHi := capExclusive - 1
	lastExpiredHash := blockHashes[len(blockHashes)-1]
	// Publish the expiry floor durably before removing any hot derived keys.
	if err := r.advanceExpiryStageOnly(db, capExclusive, boundaryHash); err != nil {
		return 0, err
	}
	// Remove derived hot rows while b-*/tib-* are still intact so any crash
	// before AdvanceExpiredV2Range can retry cleanly without orphaning keys.
	if err := r.deleteExpiredDerivedHotArtifacts(freezeFromN, frozenHi, blockHashes, txHashes); err != nil {
		return 0, fmt.Errorf("freezer: delete expired hot block artifacts [%d,%d]: %w", freezeFromN, frozenHi, err)
	}
	if err := store.AdvanceExpiredV2Range(freezeFromN, capExclusive); err != nil {
		return 0, fmt.Errorf("freezer: advance expired V2 range [%d,%d): %w", freezeFromN, capExclusive, err)
	}
	compactLo := freezeFromN
	if compactLo == 0 {
		compactLo = 1
	}
	if compactLo <= frozenHi {
		if err := rawdb.DeleteFrozenBlockRange(db, compactLo, frozenHi); err != nil {
			return 0, fmt.Errorf("freezer: delete expired hot bodies [%d,%d]: %w", compactLo, frozenHi, err)
		}
	}

	if err := r.writeExpiredStageBounds(db, frozenHi, lastExpiredHash, capExclusive, boundaryHash); err != nil {
		return 0, err
	}
	if err := r.checkStopping(); err != nil {
		return 0, err
	}
	if compactLo <= frozenHi {
		r.compactFrozenHotRanges(compactLo, frozenHi, "block-expiry")
	}
	expired := capExclusive - freezeFromN
	r.lastPassFrom.Store(freezeFromN)
	r.lastPassTo.Store(capExclusive)
	r.blockExpiryBlocksExpired.Add(expired)
	r.blockExpiryDirectHotExpired.Add(expired)
	r.blockExpiryTail.Store(capExclusive)
	log.Info("Expired historical blocks directly",
		"from", freezeFromN, "to", capExclusive,
		"blocks", expired, "txsDeleted", len(txHashes), "tail", capExclusive)
	return expired, r.sampleHotBlockNamespaceSize()
}

func (r *Runner) advanceExpiryStageOnly(db ethdb.KeyValueStore, newTail uint64, newTailHash tcommon.Hash) error {
	cur, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageChainBlockExpiry)
	if err != nil {
		return err
	}
	if ok && cur.BlockNum > newTail {
		return nil
	}
	if ok && cur.BlockNum == newTail && cur.HasBlockHash && cur.BlockHash == newTailHash {
		return nil
	}
	if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageChainBlockExpiry, newTail, newTailHash); err != nil {
		return err
	}
	return syncKVStore(db)
}

func (r *Runner) writeExpiredStageBounds(db ethdb.KeyValueStore, lastExpiredBlock uint64, lastExpiredHash tcommon.Hash, newTail uint64, newTailHash tcommon.Hash) error {
	advanceHashBound := func(stage rawdb.StageID, blockNum uint64, blockHash tcommon.Hash) error {
		cur, ok, err := rawdb.ReadStageProgressRow(db, stage)
		if err != nil {
			return err
		}
		if ok && cur.BlockNum > blockNum {
			return nil
		}
		if ok && cur.BlockNum == blockNum && cur.HasBlockHash && cur.BlockHash == blockHash {
			return nil
		}
		return rawdb.WriteStageProgressWithHash(db, stage, blockNum, blockHash)
	}
	if err := advanceHashBound(rawdb.StageChainFreezer, lastExpiredBlock, lastExpiredHash); err != nil {
		return err
	}
	if err := advanceHashBound(rawdb.StageChainFreezerStateRootPrune, lastExpiredBlock, lastExpiredHash); err != nil {
		return err
	}
	if err := advanceHashBound(rawdb.StageChainFreezerBlockHashPrune, lastExpiredBlock, lastExpiredHash); err != nil {
		return err
	}
	if curTxPrune, ok, err := rawdb.ReadStageProgress(db, rawdb.StageFreezerTxIndexPrune); err != nil {
		return err
	} else if !ok || curTxPrune < newTail {
		if err := rawdb.WriteStageProgress(db, rawdb.StageFreezerTxIndexPrune, newTail); err != nil {
			return err
		}
	}
	if err := advanceHashBound(rawdb.StageChainBlockExpiry, newTail, newTailHash); err != nil {
		return err
	}
	return syncKVStore(db)
}

// expireRetainedAncient physically drops already-frozen V2 segments or V1
// shards whose blocks have fallen outside BlockExpiryWindow. Genesis #0 is
// pinned in hot KV before block 0 leaves ancient, and any remaining hot tx-*,
// bh-*, bsr-*, bt-*, or sb-* rows for the expired prefix are cleaned up first.
func (r *Runner) expireRetainedAncient(solid, freezeTo uint64) (uint64, error) {
	if !r.blockExpiryEnabled() {
		return 0, nil
	}
	expireTarget := r.computeBlockExpiryTarget(solid, freezeTo)
	if expireTarget == 0 {
		return 0, nil
	}
	store, ok := r.freezer.(BlockExpiryStore)
	if !ok {
		return 0, nil
	}
	db := r.chain.DB()

	var v2Coverage uint64
	if compactor, ok := r.freezer.(V2Compactor); ok {
		v2Coverage = compactor.V2Coverage()
	}

	if v2Coverage > 0 {
		currentTail := store.V2Tail()
		alignedTarget := store.ExpirableV2Tail(expireTarget)
		if alignedTarget > v2Coverage {
			alignedTarget = store.ExpirableV2Tail(v2Coverage)
		}
		if alignedTarget <= currentTail {
			return 0, nil
		}
		boundaryHash, hasBoundary, err := r.chain.ReadBlockHashByNumberStrict(alignedTarget)
		if err != nil {
			return 0, fmt.Errorf("freezer: read canonical boundary block %d before V2 expiry: %w", alignedTarget, err)
		}
		if !hasBoundary || boundaryHash == (tcommon.Hash{}) {
			return 0, nil
		}
		if currentTail == 0 {
			if err := r.pinGenesisHot(); err != nil {
				return 0, err
			}
		}
		lastExpiredHash, hasLast, err := r.chain.ReadBlockHashByNumberStrict(alignedTarget - 1)
		if err != nil {
			return 0, fmt.Errorf("freezer: read expiring block %d hash: %w", alignedTarget-1, err)
		}
		if !hasLast {
			return 0, nil
		}
		// Clean up any hot tx-* and derived rows not yet pruned before
		// unlinking the V2 segment that owns those block bodies.
		if err := r.advanceExpiryStageOnly(db, alignedTarget, boundaryHash); err != nil {
			return 0, err
		}
		if err := r.cleanupHotRowsBeforeAncientExpiry(currentTail, alignedTarget); err != nil {
			return 0, err
		}
		oldTail, newTail, removedSegs, err := store.ExpireV2Tail(alignedTarget)
		if err != nil {
			return 0, fmt.Errorf("freezer: expire ancient V2 tail to %d: %w", alignedTarget, err)
		}
		if newTail <= oldTail {
			return 0, nil
		}
		if err := r.writeExpiredStageBounds(db, newTail-1, lastExpiredHash, newTail, boundaryHash); err != nil {
			return newTail - oldTail, err
		}
		r.blockExpiryBlocksExpired.Add(newTail - oldTail)
		if removedSegs > 0 {
			r.blockExpirySegmentsRemoved.Add(uint64(removedSegs))
		}
		r.blockExpiryTail.Store(newTail)
		log.Info("Expired ancient V2 segments",
			"oldTail", oldTail, "newTail", newTail,
			"segments", removedSegs, "blocks", newTail-oldTail)
		return newTail - oldTail, nil
	}

	// Legacy V1-only store path.
	ancientHead, err := r.freezer.AncientCount(rawdbAncientBlocks)
	if err != nil || ancientHead == 0 {
		return 0, err
	}
	currentTail, err := store.Tail()
	if err != nil {
		return 0, err
	}
	targetTail := expireTarget
	if targetTail > ancientHead {
		targetTail = ancientHead
	}
	if targetTail <= currentTail {
		return 0, nil
	}
	boundaryHash, hasBoundary, err := r.chain.ReadBlockHashByNumberStrict(targetTail)
	if err != nil {
		return 0, fmt.Errorf("freezer: read canonical boundary block %d before V1 expiry: %w", targetTail, err)
	}
	if !hasBoundary || boundaryHash == (tcommon.Hash{}) {
		return 0, nil
	}
	if currentTail == 0 {
		if err := r.pinGenesisHot(); err != nil {
			return 0, err
		}
	}
	lastExpiredHash, hasLast, err := r.chain.ReadBlockHashByNumberStrict(targetTail - 1)
	if err != nil {
		return 0, fmt.Errorf("freezer: read expiring V1 block %d hash: %w", targetTail-1, err)
	}
	if !hasLast {
		return 0, nil
	}
	if err := r.advanceExpiryStageOnly(db, targetTail, boundaryHash); err != nil {
		return 0, err
	}
	if err := r.cleanupHotRowsBeforeAncientExpiry(currentTail, targetTail); err != nil {
		return 0, err
	}
	oldTail, err := store.TruncateTail(targetTail)
	if err != nil {
		return 0, fmt.Errorf("freezer: truncate V1 tail to %d: %w", targetTail, err)
	}
	removedFiles, err := store.PruneTailFiles()
	if err != nil {
		return targetTail - oldTail, fmt.Errorf("freezer: prune V1 tail files at %d: %w", targetTail, err)
	}
	if err := r.writeExpiredStageBounds(db, targetTail-1, lastExpiredHash, targetTail, boundaryHash); err != nil {
		return targetTail - oldTail, err
	}
	r.blockExpiryBlocksExpired.Add(targetTail - oldTail)
	if removedFiles > 0 {
		r.blockExpirySegmentsRemoved.Add(removedFiles)
	}
	r.blockExpiryTail.Store(targetTail)
	log.Info("Expired ancient V1 tail",
		"oldTail", oldTail, "newTail", targetTail,
		"removedFiles", removedFiles, "blocks", targetTail-oldTail)
	return targetTail - oldTail, nil
}

// cleanupHotRowsBeforeAncientExpiry removes any remaining hot tx-*, ti-*, bh-*,
// bsr-*, bt-*, and sb-* rows covering [max(1, from), to) while those block
// bodies are still readable from ancient storage.
func (r *Runner) cleanupHotRowsBeforeAncientExpiry(from, to uint64) error {
	db := r.chain.DB()
	lo := from
	if lo == 0 {
		lo = 1
	}
	if lo >= to {
		return nil
	}
	txPruned, _, err := rawdb.ReadStageProgress(db, rawdb.StageFreezerTxIndexPrune)
	if err != nil {
		return err
	}
	needTxDeleteFrom := lo
	if txPruned > needTxDeleteFrom {
		needTxDeleteFrom = txPruned
	}
	var txHashes [][32]byte
	var blockHashes []tcommon.Hash
	for num := lo; num < to; num++ {
		if err := r.checkStopping(); err != nil {
			return err
		}
		rawBody, err := r.freezer.Ancient(rawdbAncientBlocks, num)
		if err != nil {
			continue
		}
		if num >= needTxDeleteFrom {
			blk, err := coretypes.UnmarshalBlock(rawBody)
			if err != nil {
				return fmt.Errorf("freezer: decode ancient block %d before expiry: %w", num, err)
			}
			blockHashes = append(blockHashes, blk.Hash())
			for _, tx := range blk.Transactions() {
				txHashes = append(txHashes, tx.Hash())
			}
		} else if hash, err := coretypes.BlockHashFromRaw(rawBody); err == nil {
			blockHashes = append(blockHashes, hash)
		}
	}
	if len(txHashes) > 0 {
		batch := db.NewBatchWithSize(txIndexDeleteBatchBytes)
		defer batch.Reset()
		flush := func() error {
			if batch.ValueSize() == 0 {
				return nil
			}
			if err := batch.Write(); err != nil {
				return err
			}
			batch.Reset()
			return nil
		}
		for _, h := range txHashes {
			if err := rawdb.DeleteTransactionIndex(batch, h[:]); err != nil {
				return err
			}
			if err := rawdb.DeleteTransactionInfo(batch, h[:]); err != nil {
				return err
			}
			if batch.ValueSize() >= txIndexDeleteBatchBytes {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		if err := flush(); err != nil {
			return err
		}
	}
	if len(blockHashes) > 0 {
		if err := rawdb.DeleteFrozenBlockStateRoots(db, blockHashes); err != nil {
			return err
		}
		batch := db.NewBatch()
		defer batch.Reset()
		for _, hash := range blockHashes {
			if err := rawdb.DeleteBlockNumber(batch, hash); err != nil {
				return err
			}
			if batch.ValueSize() >= txIndexDeleteBatchBytes {
				if err := batch.Write(); err != nil {
					return err
				}
				batch.Reset()
			}
		}
		if batch.ValueSize() > 0 {
			if err := batch.Write(); err != nil {
				return err
			}
		}
	}
	if err := deleteBlockScopedDerivedHotRows(db, lo, to-1); err != nil {
		return err
	}
	if _, err := rawdb.DeleteHotSectionBloomsBefore(db, to); err != nil {
		return err
	}
	return nil
}
