package snapshots

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

// SnapshotPruneOptions is for offline callers already coordinating other
// snapshot operations under AcquireSnapshotMigrationLock.
type SnapshotPruneOptions struct {
	MigrationLockHeld bool
	WithProgress      bool
}

// lockPruneManifest holds the directory and publication locks through the
// last deletion and stage update. A catalog alone is not runtime coverage.
func lockPruneManifest(dir string, m *Manifest, kind SegmentKind, held bool) (func(), error) {
	if m == nil {
		return nil, errors.New("snapshots: nil prune manifest")
	}
	var candidates []SegmentRef
	for _, ref := range m.Segments {
		if ref.Kind != kind {
			continue
		}
		if kind == SegmentChainFreezer {
			idx, ok := chainIndexRefForFreezer(m, ref)
			if !ok {
				continue
			}
			candidates = append(candidates, idx)
		}
		candidates = append(candidates, ref)
	}
	unlock := func() error { return nil }
	if !held {
		var err error
		unlock, err = AcquireSnapshotMigrationLock(dir)
		if err != nil {
			return nil, err
		}
	}
	manifestPublicationMu.Lock()
	release := func() { manifestPublicationMu.Unlock(); _ = unlock() }
	if len(candidates) > 0 {
		root, err := LoadProductionManifest(dir)
		if err == nil {
			err = requireBuiltSegmentsActive(root, candidates)
		}
		if err == nil {
			err = syncSnapshotDir(dir)
		}
		if err != nil {
			release()
			return nil, fmt.Errorf("snapshots: prune runtime coverage: %w", err)
		}
	}
	return release, nil
}

func pruneStageCovered(m *Manifest, stage rawdb.StageID, block, maxBlock uint64) bool {
	if m == nil || block > maxBlock {
		return false
	}
	for _, ref := range m.Segments {
		if ref.FromTxNum > block || ref.ToTxNum < block || ref.ToTxNum > maxBlock {
			continue
		}
		switch stage {
		case rawdb.StageSnapshotBalanceTracePrune:
			if ref.Kind == SegmentBalanceTrace {
				return true
			}
		case rawdb.StageSnapshotSectionBloomPrune:
			if ref.Kind == SegmentSectionBloom {
				return true
			}
		case rawdb.StageSnapshotChainLookupPrune:
			if ref.Kind == SegmentChainFreezer {
				_, ok := chainIndexRefForFreezer(m, ref)
				return ok
			}
		}
	}
	return false
}

// ClampSnapshotPruneStagesAbove drops invalid cursors in the caller's unwind
// batch. Replaying idempotent deletes is safe, guessing an earlier hash isn't.
func ClampSnapshotPruneStagesAbove(db ethdb.KeyValueReader, w ethdb.KeyValueWriter, manifest *Manifest, maxBlock uint64) error {
	for _, stage := range []rawdb.StageID{rawdb.StageSnapshotBalanceTracePrune, rawdb.StageSnapshotChainLookupPrune, rawdb.StageSnapshotSectionBloomPrune} {
		if err := clampSnapshotPruneStage(db, w, manifest, stage, maxBlock); err != nil {
			return err
		}
	}
	return nil
}
func clampSnapshotPruneStage(db ethdb.KeyValueReader, w ethdb.KeyValueWriter, m *Manifest, stage rawdb.StageID, maxBlock uint64) error {
	row, ok, err := rawdb.ReadStageProgressRow(db, stage)
	if err != nil || !ok {
		return err
	}
	if !pruneStageCovered(m, stage, row.BlockNum, maxBlock) {
		return rawdb.DeleteStageProgress(w, stage)
	}
	return nil
}

func reconcilePruneResume(db ethdb.KeyValueStore, m *Manifest, stage rawdb.StageID) error {
	if db == nil {
		return errors.New("snapshots: nil prune database")
	}
	limit := ^uint64(0)
	if head, ok, err := rawdb.ReadStateCommitmentHead(db); err != nil {
		return err
	} else if ok {
		limit = head.BlockNum
	}
	if finish, ok, err := rawdb.ReadStageProgress(db, rawdb.StageFinish); err != nil {
		return err
	} else if ok {
		limit = min(limit, finish)
	}
	if err := clampSnapshotPruneStage(db, db, m, stage, limit); err != nil {
		return err
	}
	// The root itself can still be awaiting rewind. Replaying a cleared
	// cursor against old-fork segments would advance it past the new head.
	if limit != ^uint64(0) {
		for _, ref := range m.Segments {
			if ref.ToTxNum <= limit {
				continue
			}
			if (stage == rawdb.StageSnapshotBalanceTracePrune && ref.Kind == SegmentBalanceTrace) ||
				(stage == rawdb.StageSnapshotSectionBloomPrune && ref.Kind == SegmentSectionBloom) ||
				(stage == rawdb.StageSnapshotChainLookupPrune && ref.Kind == SegmentChainFreezer) {
				return fmt.Errorf("snapshots: %s segment %q exceeds canonical head %d", stage, ref.Path, limit)
			}
		}
	}
	return nil
}

// hotPruneWriter uses the rawdb key encoder and a physical Has check.
// Cold fallback must never turn a retry into another counted deletion.
// A nil writer is a read-only presence probe for rewind preflight.
type hotPruneWriter struct {
	reader  ethdb.KeyValueReader
	writer  ethdb.KeyValueWriter
	present bool
}

func (d *hotPruneWriter) Put([]byte, []byte) error {
	return errors.New("snapshots: unexpected write in snapshot pruning")
}
func (d *hotPruneWriter) Delete(key []byte) error {
	ok, err := d.reader.Has(key)
	d.present = ok
	if err != nil || !ok || d.writer == nil {
		return err
	}
	return d.writer.Delete(key)
}

// ErrRetainedHotRowMissing distinguishes a coverage gap from corrupt data
// or a failed read. The latter must reach the operator unchanged.
var ErrRetainedHotRowMissing = errors.New("retained hot row missing")

// Hide ChainDB sidecars so a retiring segment cannot prove its own hot
// coverage. A present empty balance trace or bloom is corrupt. Account
// traces use the plain reader because zero balance encodes as empty bytes.
type retainedPayloadReader struct{ ethdb.KeyValueReader }

func (r retainedPayloadReader) Get(key []byte) ([]byte, error) {
	data, err := r.KeyValueReader.Get(key)
	if err == nil && len(data) == 0 {
		return nil, fmt.Errorf("snapshots: empty retained hot payload at %x", key)
	}
	return data, err
}

// VerifyRetainedHotRows checks that every row in seg at or below maxBlock
// remains present in hot storage db (bypassing ChainDB cold fallbacks).
func (m *Manager) VerifyRetainedHotRows(db ethdb.KeyValueReader, seg SegmentRef, maxBlock uint64) error {
	if m == nil || m.dir == "" {
		return nil
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return err
	}
	return verifyRetainedHotRows(db, m.dir, manifest, seg, maxBlock)
}

// A missing progress row is not proof of hot coverage. A crash can leave
// any prefix deleted before the progress write. Reuse rawdb's delete key
// encoders with a read-only probe, bypassing ChainDB cold fallbacks.
func verifyRetainedHotRows(db ethdb.KeyValueReader, dir string, m *Manifest, seg SegmentRef, maxBlock uint64) error {
	probe := &hotPruneWriter{reader: db}
	require := func(err error) error {
		if err != nil {
			return err
		}
		if !probe.present {
			return ErrRetainedHotRowMissing
		}
		return nil
	}
	switch seg.Kind {
	case SegmentBalanceTrace:
		cold, err := OpenBalanceTraceSegment(dir, seg)
		if err != nil {
			return err
		}
		defer cold.Close()
		hot := retainedPayloadReader{db}
		for b := seg.FromTxNum; b <= min(maxBlock, seg.ToTxNum); b++ {
			trace, ok, err := rawdb.ReadBlockBalanceTraceStrict(hot, int64(b))
			if err != nil {
				return err
			}
			if !ok {
				return ErrRetainedHotRowMissing
			}
			if trace.GetBlockIdentifier() == nil || trace.GetBlockIdentifier().GetNumber() != int64(b) {
				return fmt.Errorf("snapshots: invalid retained balance trace identity at %d", b)
			}
		}
		return cold.IterateAccountTraceRows(func(owner common.Address, b uint64, want int64) error {
			if b > maxBlock {
				return nil
			}
			got, ok, err := rawdb.ReadAccountTraceStrict(struct{ ethdb.KeyValueReader }{db}, owner.Bytes(), int64(b))
			if err != nil {
				return err
			}
			if !ok {
				return ErrRetainedHotRowMissing
			}
			if got != want {
				return fmt.Errorf("snapshots: retained account trace mismatch at %d for %x", b, owner)
			}
			return nil
		})
	case SegmentSectionBloom:
		cold, err := OpenSectionBloomSegment(dir, seg)
		if err != nil {
			return err
		}
		defer cold.Close()
		return cold.IterateRows(func(section, bit uint64, want []byte) error {
			if section > maxBlock/rawdb.SectionBloomBlockPerSection {
				return nil
			}
			got, ok, err := rawdb.ReadSectionBloomStrict(retainedPayloadReader{db}, section, bit)
			if err != nil {
				return err
			}
			if !ok {
				return ErrRetainedHotRowMissing
			}
			if !bytes.Equal(got, want) {
				return fmt.Errorf("snapshots: retained section bloom mismatch at %d/%d", section, bit)
			}
			return nil
		})
	case SegmentCallTraceIndex:
		if coverage, ok, err := rawdb.ReadCallTraceHotCoverage(db); err != nil {
			return err
		} else if ok && coverage.FromBlock > seg.FromTxNum {
			return errors.New("call trace hot coverage starts after segment")
		}
		for b := seg.FromTxNum; b <= maxBlock; b++ {
			if _, ok, err := rawdb.ReadCallTraceBlock(db, b); err != nil {
				return err
			} else if !ok {
				return fmt.Errorf("missing hot call traces at %d", b)
			}
		}
	case SegmentChainIndex:
		for _, fr := range m.Segments {
			if fr.Kind == SegmentChainFreezer && fr.FromTxNum == seg.FromTxNum && fr.ToTxNum == seg.ToTxNum {
				return nil
			}
		}
		return errors.New("no matching freezer to verify hot lookup coverage")
	case SegmentChainFreezer:
		return iterateChainFreezerSegmentRows(dir, seg, func(row chainFreezerRow) error {
			if row.blockNum > maxBlock {
				return nil
			}
			verified, err := validateChainFreezerRowPayload(row, "rewind")
			if err != nil {
				return err
			}
			if err := require(rawdb.DeleteBlockNumber(probe, verified.block.Hash())); err != nil {
				return err
			}
			return visitChainIndexHashes(verified.block, row.blockNum, func(h common.Hash, _ uint32, _ bool) error { return require(rawdb.DeleteTransactionIndex(probe, h[:])) })
		})
	}
	return nil
}
