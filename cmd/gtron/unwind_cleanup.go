package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
)

// rawdb exposes a validating presence check but no bounds accessor. Capture
// the value it validates, keeping ownership of the physical key in rawdb.
type unwindMarkerReader struct {
	ethdb.KeyValueReader
	value []byte
}

func (r *unwindMarkerReader) Get(key []byte) ([]byte, error) {
	v, err := r.KeyValueReader.Get(key)
	r.value = v
	return v, err
}

func resumeGreenfieldUnwindCleanup(db ethdb.KeyValueStore, chain *rawdb.ChainDB, ancient *rawdbfreezer.Freezer, mgr *statesnapshots.Manager, dataDir string, syncDB func() error) error {
	r := &unwindMarkerReader{KeyValueReader: db}
	pending, err := rawdb.StateCommitmentUnwindCleanupPending(r)
	if err != nil || !pending {
		return err
	}
	if len(r.value) != 16 {
		return rawdb.ErrStateCommitmentHead
	}
	from, height := binary.BigEndian.Uint64(r.value[:8]), binary.BigEndian.Uint64(r.value[8:])
	head, ok, err := rawdb.ReadStateCommitmentHead(db)
	if err != nil {
		return err
	}
	if !ok || height != head.BlockNum || from <= height || from > math.MaxInt64 {
		return fmt.Errorf("unwind cleanup [%d -> %d] inconsistent with commitment HEAD %d (present=%t)", from, height, head.BlockNum, ok)
	}
	if syncDB == nil {
		return errors.New("unwind cleanup requires durable key-value sync")
	}
	// An ancient-only orphan can be the last source of transaction identities.
	// Remove dependent hot rows before retiring its body, in retryable batches.
	if err := cleanupOrphanRows(db, chain, height, from); err != nil {
		return fmt.Errorf("clean orphan metadata: %w", err)
	}
	if err := syncDB(); err != nil {
		return err
	}
	if ancient != nil {
		count, err := ancient.Ancients()
		if err != nil {
			return err
		}
		if count > height+1 {
			if _, err := ancient.TruncateHead(height + 1); err != nil {
				return fmt.Errorf("truncate ancients: %w", err)
			}
		}
		if err := ancient.Sync(); err != nil {
			return err
		}
	}
	if err := truncateOfflineJournal(dataDir, height, true, true); err != nil {
		return err
	}
	if err := mgr.RewindManifestAbove(height, head.TxNum, true); err != nil {
		return fmt.Errorf("rewind snapshots: %w", err)
	}
	if err := clampUnwindProgress(db, head); err != nil {
		return err
	}
	if err := reconcileColdStages(db, chain, syncDB, nil, mgr, height); err != nil {
		return err
	}
	// reconcileColdStages has synced the post-cut writes. Only now is the
	// marker dispensable, including if today's final sync loses its ack.
	if err := rawdb.DeleteStateCommitmentUnwindCleanup(db); err != nil {
		return err
	}
	return syncDB()
}

func cleanupOrphanRows(db ethdb.KeyValueStore, chain *rawdb.ChainDB, height, from uint64) error {
	batch := db.NewBatch()
	defer batch.Close()
	flush := func() error {
		if err := batch.Write(); err != nil {
			return err
		}
		batch.Reset()
		return nil
	}
	if err := rawdb.IterateAccountTraceRows(db, int64(height+1), int64(from), func(owner []byte, n int64, _ int64) (bool, error) {
		if err := rawdb.DeleteAccountTrace(batch, owner, n); err != nil {
			return false, err
		}
		if batch.ValueSize() >= 4<<20 {
			return true, flush()
		}
		return true, nil
	}); err != nil {
		return err
	}
	// Keep each body's reverse lookups and its deletion in the same batch.
	w := &snapshotMetadataWriter{KeyValueWriter: batch}
	for n := height + 1; n <= from; n++ {
		b, ok, err := rawdb.ReadBlockStrict(chain, n)
		if err != nil {
			return err
		}
		deleteHash := func(hash common.Hash) {
			rawdb.DeleteBlockNumber(w, hash)
			rawdb.DeleteBlockStateRoot(w, hash)
		}
		if ok {
			deleteHash(b.Hash())
			if h := types.CanonicalJavaBlockHash(b); h != b.Hash() {
				deleteHash(h)
			}
			for _, tx := range b.Transactions() {
				hashes, count := rawdb.TransactionIndexHashes(tx)
				for _, h := range hashes[:count] {
					rawdb.DeleteTransactionInfo(w, h[:])
					rawdb.DeleteTransactionIndex(w, h[:])
				}
			}
		}
		// bnh is a ring. A prior cleanup attempt may have already removed this
		// height's slot, or the slot may belong to a retained predecessor.
		slot := rawdb.BlockNumberHashStorageKey(n)
		if present, err := db.Has(slot); err != nil {
			return err
		} else if present {
			value, err := db.Get(slot)
			if err != nil {
				return err
			}
			if len(value) != common.HashLength {
				return fmt.Errorf("invalid block hash ring entry for block %d", n)
			}
			if binary.BigEndian.Uint64(value[:8]) == n {
				deleteHash(common.BytesToHash(value))
				rawdb.DeleteBlockNumberHash(w, n)
			}
		}
		rawdb.DeleteBlockSignData(w, int64(n))
		rawdb.DeleteBlockBalanceTrace(w, int64(n))
		rawdb.DeleteTransactionInfosByBlock(w, n)
		rawdb.DeleteBlockBody(w, n)
		if w.err != nil {
			return w.err
		}
		if batch.ValueSize() >= 4<<20 {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := rawdb.ClampLatestPbftBlockNum(db, batch, int64(height)); err != nil {
		return err
	}
	if err := flush(); err != nil {
		return err
	}
	// Older datadirs may still have hot changesets. Truncate postings
	// before deleting the changesets that identify them, in bounded chunks.
	for start := height + 1; start <= from; {
		nums := make([]uint64, min(from-start+1, 1024))
		for i := range nums {
			nums[i] = start + uint64(i)
		}
		hashes, err := rawdb.CollectStateChangePostingHashesForBlocks(db, nums)
		if err != nil {
			return err
		}
		if len(hashes) > 0 {
			if err := rawdb.TruncateStateChangePostingsAbove(db, height, from, hashes); err != nil {
				return err
			}
			if err := rawdb.DeleteStateDomainChangeBlocks(db, nums); err != nil {
				return err
			}
		}
		start += uint64(len(nums))
	}
	if err := rawdb.DeleteStateTxRangeBlockRange(db, height+1, from); err != nil {
		return err
	}
	if err := rawdb.DeleteCallTraceBlocksRangeIfPresent(db, height+1, from+1); err != nil {
		return err
	}
	return rawdb.DeleteCallTracePostingsFromEpoch(db, rawdb.CallTracePostingEpoch(height))
}

func clampUnwindProgress(db ethdb.KeyValueStore, head rawdb.StateCommitmentHead) error {
	batch := db.NewBatch()
	defer batch.Close()
	for _, stage := range []rawdb.StageID{
		rawdb.StageTxLookup, rawdb.StageStateHistoryIndex, rawdb.StageChainFreezer, rawdb.StageChainFreezerStateRootPrune,
		rawdb.StageChainFreezerBlockHashPrune, rawdb.StageCallTraceHotPrune, rawdb.StageSnapshotLatestBuild,
		rawdb.StageSnapshotEventLogBuild, rawdb.StageSnapshotChainLookupPrune, rawdb.StageSnapshotSectionBloomPrune,
		rawdb.StageSnapshotBalanceTracePrune, rawdb.StageSnapshotChainFreezerTailPrune, rawdb.StageSnapshotPrune,
		rawdb.StageFreezerTxIndexPrune, rawdb.StageSnapshotLatest, rawdb.StageSnapshotHistory, rawdb.StageSnapshotAccessor,
		rawdb.StageSnapshotHotPrune, rawdb.StageSnapshotCommitmentFlush, rawdb.StageSnapshotInstall,
	} {
		n, ok, err := rawdb.ReadStageProgress(db, stage)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		switch stage {
		case rawdb.StageFreezerTxIndexPrune:
			if n > head.BlockNum+1 {
				err = rawdb.WriteStageProgress(batch, stage, head.BlockNum+1)
			}
		case rawdb.StageSnapshotLatest, rawdb.StageSnapshotHistory, rawdb.StageSnapshotAccessor, rawdb.StageSnapshotHotPrune, rawdb.StageSnapshotCommitmentFlush, rawdb.StageSnapshotInstall:
			if n > head.TxNum {
				err = rawdb.DeleteStageProgress(batch, stage)
			}
		default:
			if n > head.BlockNum {
				if head.BlockNum == 0 {
					err = rawdb.DeleteStageProgress(batch, stage)
				} else {
					err = rawdb.WriteStageProgressWithHash(batch, stage, head.BlockNum, head.BlockHash)
				}
			}
		}
		if err != nil {
			return err
		}
	}
	return batch.Write()
}

// A freshly opened Journal has no in-memory extents. Recover must discover
// them before TruncateTo. Never give Recover a stale publication watermark
// that would let it unlink an existing prefix before the cut is reconciled.
func journalRecoveryFloor(path, extension string, height uint64) (uint64, error) {
	entries, err := os.ReadDir(path)
	if os.IsNotExist(err) {
		return height, nil
	}
	if err != nil {
		return 0, err
	}
	floor := height
	for _, e := range entries {
		if filepath.Ext(e.Name()) != extension {
			continue
		}
		f, err := os.Open(filepath.Join(path, e.Name()))
		if err != nil {
			return 0, err
		}
		var buf [archivejournal.ExtentHeaderSize]byte
		_, err = io.ReadFull(f, buf[:])
		if err = errors.Join(err, f.Close()); err != nil {
			return 0, err
		}
		header, err := archivejournal.DecodeExtentHeader(buf[:])
		if err != nil {
			return 0, err
		}
		if header.FromBlock == 0 {
			floor = 0
		} else {
			floor = min(floor, header.FromBlock-1)
		}
	}
	return floor, nil
}

// A dormant trace stream may end below the state cut. Only on a recovery
// gap, inspect its last complete frame and retry at that height. Recover
// still validates the full prefix, including payload CRCs and tip bindings.
func dormantTraceTail(dir string) (uint64, error) {
	path := filepath.Join(dir, "calltrace")
	files, err := os.ReadDir(path)
	if err != nil {
		return 0, err
	}
	var end uint64
	for _, file := range files {
		if filepath.Ext(file.Name()) != ".cjrn" {
			continue
		}
		n, err := traceExtentEnd(filepath.Join(path, file.Name()))
		if err != nil {
			return 0, err
		}
		end = max(end, n)
	}
	return end, nil
}

func traceExtentEnd(path string) (uint64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	var trailer [archivejournal.ExtentFooterSize]byte
	if info.Size() >= int64(len(trailer)) {
		if _, err := f.ReadAt(trailer[:], info.Size()-int64(len(trailer))); err != nil {
			return 0, err
		}
		if footer, err := archivejournal.DecodeExtentFooter(trailer[:]); err == nil {
			return footer.ToBlock, nil
		}
	}
	var raw [archivejournal.CallTraceFrameHeaderSize]byte
	var end uint64
	for off := int64(archivejournal.ExtentHeaderSize); off < info.Size(); {
		if _, err := f.ReadAt(raw[:], off); err != nil {
			return 0, err
		}
		hdr, err := archivejournal.DecodeCallTraceFrameHeader(raw[:])
		if err != nil {
			return 0, err
		}
		off += int64(len(raw)) + int64(hdr.PayloadLen)
		if off > info.Size() {
			return 0, io.ErrUnexpectedEOF
		}
		end = hdr.BlockNum
	}
	return end, nil
}

func truncateOfflineJournal(dataDir string, height uint64, state, traces bool) (retErr error) {
	dir := journalDataDir(dataDir)
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	var stateFloor, traceFloor uint64
	var err error
	if state && height > 0 {
		stateFloor, err = journalRecoveryFloor(filepath.Join(dir, "state"), ".sjrn", height)
		if err != nil {
			return err
		}
	}
	if traces && height > 0 {
		traceFloor, err = journalRecoveryFloor(filepath.Join(dir, "calltrace"), ".cjrn", height)
		if err != nil {
			return err
		}
	}
	j, err := archivejournal.Open(archivejournal.Config{Dir: dir, StateEnabled: state, CallTracesEnabled: traces})
	if err != nil {
		return err
	}
	defer func() {
		if j != nil {
			retErr = errors.Join(retErr, j.Close())
		}
	}()
	if height == 0 {
		return j.Reset()
	}
	if err := j.Recover(height, stateFloor, traceFloor); err != nil {
		// Active extents report a short stream as ErrCorruptFrame,
		// sealed extents report ErrCoverageGap. Reject incomplete frames.
		if !traces || !(errors.Is(err, archivejournal.ErrCoverageGap) || errors.Is(err, archivejournal.ErrCorruptFrame)) {
			return fmt.Errorf("recover journal at rewind cut %d: %w", height, err)
		}
		tail, readErr := dormantTraceTail(dir)
		if readErr != nil || tail == 0 || tail >= height {
			return errors.Join(err, readErr)
		}
		closeErr := j.Close()
		j = nil
		if closeErr != nil {
			return closeErr
		}
		if state {
			if err := truncateOfflineJournal(dataDir, height, true, false); err != nil {
				return err
			}
		}
		return truncateOfflineJournal(dataDir, tail, false, true)
	}
	return j.TruncateTo(height)
}

func finishOfflineRewind(dataDir string, cfg *params.ChainConfig, db ethdb.KeyValueStore, chain *rawdb.ChainDB, syncDB func() error, journal *archivejournal.Journal, mgr *statesnapshots.Manager, target uint64) error {
	if !cfg.CallTracesEnabled {
		if _, err := os.Stat(filepath.Join(journalDataDir(dataDir), "calltrace")); err == nil {
			if err := truncateOfflineJournal(dataDir, target, false, true); err != nil {
				return err
			}
		} else if !os.IsNotExist(err) {
			return err
		}
	}
	if journal == nil {
		head, ok, err := rawdb.ReadStateCommitmentHead(db)
		if err != nil {
			return err
		}
		if !ok || head.BlockNum != target {
			return fmt.Errorf("missing commitment at rewind cut %d", target)
		}
		if err := mgr.RewindManifestAbove(target, head.TxNum, true); err != nil {
			return err
		}
	}
	return reconcileColdStages(db, chain, syncDB, journal, mgr, target)
}

func verifyCallTraceJournalTip(chain *rawdb.ChainDB, j *archivejournal.Journal, head uint64) error {
	view, release := j.PinCallTraceView(head)
	defer release()
	_, to, ok := view.Bounds()
	if !ok {
		return nil
	}
	frame, _, present, err := view.ReadBlock(to)
	if err != nil {
		return err
	}
	hash, found, err := readCanonicalJavaBlockHashByNumberStrict(chain, to)
	if err != nil {
		return err
	}
	if !present || !found || hash != frame.BlockHash {
		return fmt.Errorf("call-trace journal block %d hash %x differs from canonical hash %x; use --sync.restart-from at a common ancestor or rebuild with snapshot backfill-call-traces", to, frame.BlockHash, hash)
	}
	return nil
}
