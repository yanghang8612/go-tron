package pruning

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
)

type Store interface {
	ethdb.KeyValueReader
	ethdb.KeyValueWriter
	ethdb.Iteratee
}

type Worker struct {
	DB          Store
	Policy      Policy
	MaxBlocks   int
	SnapshotDir string
	// HistoryStaging takes over payload retirement once routes are enabled.
	// The legacy pruner cannot delete a source-owned or claimed bucket.
	HistoryStaging *rawdb.HistoryStagingManager

	// HistoryRangePrune changes only the expression of already-authorized hot
	// history deletes. Cold coverage and progress publication remain unchanged.
	HistoryRangePrune bool
	// HistoryRangeGuard optionally admits the range scan and its batch flush
	// under the live writer locks. Busy admission retains the original point
	// deletion path. Proof failures must return an error, never busy admission.
	HistoryRangeGuard func(context.Context, uint64, func() error) (bool, error)
	// HistoryRangeQueuedGuard may wait for a chain-lock handoff before applying
	// the same proof as HistoryRangeGuard. Each pass spends at most
	// HistoryRangeQueuedMaxBlocks (default 25,000) selected blocks in
	// HistoryRangeQueuedChunkBlocks (default 256, capped at 256) attempts,
	// including busy admission, across all calls to its hot-history deleter.
	// HistoryRangeQueuedMaxDuration (default 2s) is a soft per-pass admission
	// budget checked before starting each queued attempt: an already-admitted
	// attempt may wait for or hold the writer lock past the remaining budget,
	// after which remaining blocks in that pass fall back to the Try guard.
	// Shared-chunk GC may separately spend one attempt on a fully covered bucket
	// after the hot-history flush; the other GC candidates remain opportunistic.
	HistoryRangeQueuedGuard       func(context.Context, uint64, func() error) (bool, error)
	HistoryRangeQueuedChunkBlocks int
	HistoryRangeQueuedMaxBlocks   int
	HistoryRangeQueuedMaxDuration time.Duration
	// HistorySharedChunkGC retires only empty, entirely cold-covered v3 buckets.
	// It remains useful when shared writing is disabled on a reader bridge.
	HistorySharedChunkGC bool
	historyChunkGC       *historyChunkGCState
	// HistoryRangeGuardProbe is an optional lock-availability hint for the
	// extra opportunistic shared-GC candidates. It grants no prune authority;
	// the real guard still runs after complete cold-coverage verification.
	HistoryRangeGuardProbe func(context.Context) (bool, error)

	// ShouldDeferStateCodePrune skips the optional full CodeDomain reference
	// scan when it returns true at the stage boundary. Hot code is immutable and
	// remains authoritative while retained; a later pass scans every hot code
	// hash again, so no separate resume cursor is required. Production uses this
	// only during active historical sync. Evaluating it here, rather than when
	// the pass starts, closes the race where sync begins during hot-history prune.
	ShouldDeferStateCodePrune func() bool

	// PruneHeadHash, when set by the live pruner, binds SnapshotPrune
	// progress to the canonical block hash that capped this prune pass.
	PruneHeadHash    common.Hash
	PruneHeadHasHash bool

	coverageVerificationCache   *snapshotCoverageVerificationCache
	coverageVerificationContext context.Context
	coverageVerificationDone    func()
	coldManager                 *snapshots.Manager
	legacyTxRangePruneChunk     uint64
}

type Stats struct {
	DeletedTxRanges              int
	DeletedDomainChangeBlocks    int
	DeletedCommitmentCheckpoints int
	DeletedStateCodeRows         int
	StateCodePruneDeferred       bool
	DomainChangeStartBlock       uint64
	DomainChangePrunedThrough    uint64
	DomainChangePrunedThroughTx  uint64
	VerifiedHotPrunedThrough     uint64
	VerifiedHotPrunedThroughTx   uint64
	// HistoryMetadataDuration covers manifest planning/progress work only.
	// Lazy content verification, hot row reads/deletes and every batch flush
	// remain outside it. Only separately timed independent shared GC is also
	// excluded from the adaptive current-batch row-work estimate.
	HistoryMetadataDuration time.Duration
	// HistoryChunkGCDuration measures the complete independent shared-GC phase,
	// including metadata scan, old cold coverage authentication and guard wait.
	// It does not overlap HistoryMetadataDuration or the current hot-row prune.
	HistoryChunkGCDuration time.Duration
	// HistoryDeletes counts accepted logical deletes from a completely
	// successful pass. It is not reclaimed filesystem space.
	HistoryDeletes               rawdb.StateDomainChangeDeleteStats
	HistoryRangeFallbackBlocks   uint64
	HistoryRangeGuardDuration    time.Duration
	HistoryRangeGuardMaxDuration time.Duration
	HistoryChunkGC               HistorySharedChunkGCStats
}

const maxPruneBatchValueSize = 32 << 20

// Limit each optional critical section independently of the adaptive pass size.
// This bounds rows, not individual storage call latency or unusually large packs.
const maxHistoryRangeGuardBlocks = 256

const (
	minHistoryRangeQueuedBlocks          = 64
	historyRangeQueuedGuardBlocks        = 256
	maxHistoryRangeQueuedBlocksPerPass   = 25_000
	maxHistoryRangeQueuedDurationPerPass = 2 * time.Second
	defaultLegacyTxRangePruneChunkBlock  = uint64(65_536)
)

// pruneBatchStore keeps scans on the committed store while directing writes to
// bounded batches. Pruning is idempotent and advances progress only after all
// deletes finish, so committing bounded chunks is safe and avoids Pebble's hard
// 4 GiB batch limit on unusually large historical passes.
type pruneBatchStore struct {
	ethdb.KeyValueReader
	ethdb.KeyValueWriter
	ethdb.Iteratee
}

// Expose range deletion only for the opted-in hot-history phase. Promoting it
// on every prune store would change capability-based behavior in other phases.
type rangePruneBatchStore struct {
	pruneBatchStore
	deleteRange func([]byte, []byte) error
}

func (s rangePruneBatchStore) DeleteRange(start, end []byte) error {
	return s.deleteRange(start, end)
}

// GetWithPresence preserves the atomic point-read capability of the committed
// store. The bounded prune writer intentionally exposes committed reads only:
// prune deletes are idempotent and callers must not make correctness depend on
// whether an earlier bounded batch has already been flushed. Without this
// forwarding method, hot-history pruning falls back to Has+Get for every live
// posting row and doubles Pebble point reads on the success path.
func (s pruneBatchStore) GetWithPresence(key []byte) ([]byte, bool, error) {
	if reader, ok := s.KeyValueReader.(interface {
		GetWithPresence([]byte) ([]byte, bool, error)
	}); ok {
		return reader.GetWithPresence(key)
	}
	exists, err := s.KeyValueReader.Has(key)
	if err != nil || !exists {
		return nil, false, err
	}
	value, err := s.KeyValueReader.Get(key)
	if err != nil {
		return nil, false, err
	}
	return value, true, nil
}

func (s pruneBatchStore) NewKeyValueSnapshot() (pointread.KeyValueSnapshot, error) {
	if factory, ok := s.KeyValueReader.(pointread.KeyValueSnapshotter); ok {
		return factory.NewKeyValueSnapshot()
	}
	return nil, pointread.ErrKeyValueSnapshotUnsupported
}

func (s pruneBatchStore) IsPinnedKeyValueView() bool {
	view, ok := s.KeyValueReader.(pointread.PinnedKeyValueView)
	return ok && view.IsPinnedKeyValueView()
}

func newPruneBatchStore(store Store) (Store, func() error) {
	return newPruneBatchStoreWithLimit(store, maxPruneBatchValueSize)
}

func newPruneBatchStoreWithLimit(store Store, limit int) (Store, func() error) {
	return newPruneBatchStoreWithRanges(store, limit, false)
}

func newPruneBatchStoreWithRanges(store Store, limit int, ranges bool) (Store, func() error) {
	wrapped, flush, _ := newPruneBatchStoreWithRangesControlled(store, limit, ranges)
	return wrapped, flush
}

func newPruneBatchStoreWithRangesControlled(store Store, limit int, ranges bool) (Store, func() error, func()) {
	batcher, ok := store.(ethdb.Batcher)
	if !ok {
		return store, func() error { return nil }, func() {}
	}
	writer := &boundedPruneBatchWriter{
		batch: batcher.NewBatch(),
		limit: limit,
	}
	wrapped := pruneBatchStore{
		KeyValueReader: store,
		KeyValueWriter: writer,
		Iteratee:       store,
	}
	if ranges {
		return rangePruneBatchStore{pruneBatchStore: wrapped, deleteRange: writer.DeleteRange}, writer.Flush, writer.Discard
	}
	return wrapped, writer.Flush, writer.Discard
}

type boundedPruneBatchWriter struct {
	batch ethdb.Batch
	limit int
}

func (w *boundedPruneBatchWriter) Put(key, value []byte) error {
	if err := w.flushBefore(len(key) + len(value)); err != nil {
		return err
	}
	return w.batch.Put(key, value)
}

func (w *boundedPruneBatchWriter) Delete(key []byte) error {
	if err := w.flushBefore(len(key)); err != nil {
		return err
	}
	return w.batch.Delete(key)
}

func (w *boundedPruneBatchWriter) DeleteRange(start, end []byte) error {
	if err := w.flushBefore(len(start) + len(end)); err != nil {
		return err
	}
	return w.batch.DeleteRange(start, end)
}

func (w *boundedPruneBatchWriter) flushBefore(nextSize int) error {
	if w == nil || w.batch == nil || w.limit <= 0 || w.batch.ValueSize() == 0 || w.batch.ValueSize()+nextSize <= w.limit {
		return nil
	}
	return w.flush()
}

func (w *boundedPruneBatchWriter) flush() error {
	if w == nil || w.batch == nil || w.batch.ValueSize() == 0 {
		return nil
	}
	err := w.batch.Write()
	w.batch.Reset()
	return err
}

func (w *boundedPruneBatchWriter) Flush() error {
	if w == nil {
		return nil
	}
	defer func() {
		if w.batch != nil {
			w.batch.Reset()
		}
	}()
	return w.flush()
}

func (w *boundedPruneBatchWriter) Discard() {
	if w == nil || w.batch == nil {
		return
	}
	w.batch.Reset()
}

func Run(db Store, policy Policy, headNum uint64) (Stats, error) {
	return Worker{DB: db, Policy: policy}.PruneTo(headNum)
}

func (w Worker) PruneTo(headNum uint64) (Stats, error) {
	return w.PruneToContext(context.Background(), headNum)
}

// PruneToContext runs one bounded prune pass and stops before starting the
// next mutation phase when ctx is cancelled. The expensive CodeDomain
// reference scan also observes ctx while iterating account and history rows,
// which keeps graceful shutdown from waiting for a full-chain scan.
func (w Worker) PruneToContext(ctx context.Context, headNum uint64) (Stats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Stats{}, err
	}
	if w.DB == nil {
		return Stats{}, errors.New("pruning: nil database")
	}
	if err := w.Policy.Validate(); err != nil {
		return Stats{}, err
	}
	if w.HistorySharedChunkGC && (w.Policy.Mode != ModeArchive || w.Policy.HistoryWindow == 0 || w.SnapshotDir == "" || w.HistoryRangeGuard == nil) {
		return Stats{}, errors.New("pruning: shared chunk GC requires archive mode with cold snapshots and a writer guard")
	}
	if w.Policy.Mode == ModeArchive && w.Policy.HistoryWindow == 0 {
		return Stats{}, nil
	}
	var stats Stats
	if w.HistoryStaging == nil {
		if _, ok := w.DB.(ethdb.Batcher); !ok {
			return Stats{}, errors.New("pruning: hot history pruning requires an atomic batch-capable store")
		}
		coverageCtx := ctx
		if w.coverageVerificationContext != nil {
			coverageCtx = w.coverageVerificationContext
		}
		coverageDone := w.coverageVerificationDone
		defer func() {
			if coverageDone != nil {
				coverageDone()
			}
		}()
		metadataStarted := time.Now()
		coverage, err := w.newSnapshotStateDomainChangeCoverageGateForPrune(coverageCtx)
		stats.HistoryMetadataDuration += time.Since(metadataStarted)
		if err != nil {
			return Stats{}, err
		}
		if len(coverage.segments) == 0 && coverageDone != nil {
			coverageDone()
			coverageDone = nil
		}
		historyCfg, err := w.hotHistoryDomainConfig()
		if err != nil {
			return Stats{}, err
		}
		var historyDeletes rawdb.StateDomainChangeDeleteStats
		// Disable intermediate auto-flushes (limit=0) on the hot-history batch
		// store because PruneHotHistory commits bounded chunks of at most
		// maxHistoryRangeGuardBlocks (256) blocks where each chunk's changesets
		// and matching StateTxRange rows are written in one atomic batch.
		historyStore, flushHistory, discardHistory := newPruneBatchStoreWithRangesControlled(w.DB, 0, w.HistoryRangePrune)
		defer discardHistory()
		var deleteHotHistoryChunk func(rawdb.StateKVLatestStore, []uint64, func(rawdb.StateKVLatestStore, []uint64) (int, error)) error
		if w.HistoryRangePrune {
			if w.Policy.Mode == ModeArchive && w.SnapshotDir == "" {
				return Stats{}, errors.New("pruning: history range pruning in cold modes requires cold snapshots")
			}
			if w.HistoryRangeGuard == nil {
				return Stats{}, errors.New("pruning: history range pruning requires a writer guard")
			}
			deleteHotHistoryChunk = w.historyRangeChunkDeleter(ctx, flushHistory, discardHistory, &stats, &historyDeletes)
		}
		metadataStarted = time.Now()
		hotPruneStartBlock, err := w.hotHistoryPruneStartBlock()
		stats.HistoryMetadataDuration += time.Since(metadataStarted)
		if err != nil {
			return Stats{}, err
		}
		stats.DomainChangeStartBlock = hotPruneStartBlock
		var (
			hasIndexedCeiling    bool
			indexedCeiling       uint64
			txRangeDeleteStopped bool
			verifyTxRangeDeletes func([]rawdb.StateTxRange) (int, error)
		)
		// Apply StageStateHistoryIndex as a hot-history pruning ceiling across
		// ALL non-staged modes (finite AND cold-backed archive) whenever
		// the stage row is present, so neither range-disabled point pruning nor
		// busy-guard fallback nor legacy tx-range cleanup can delete hot source
		// rows still required by an in-flight or lagging StateHistoryIndex ETL.
		// Legacy stores that lack a StageStateHistoryIndex row keep existing behavior.
		if idxRow, ok, idxErr := rawdb.ReadStageProgressRow(w.DB, rawdb.StageStateHistoryIndex); idxErr != nil {
			return Stats{}, fmt.Errorf("pruning: read state history index ceiling: %w", idxErr)
		} else if ok {
			hasIndexedCeiling = true
			indexedCeiling = idxRow.BlockNum
		}
		if w.Policy.Mode == ModeArchive {
			verifyTxRangeDeletes = func(candidates []rawdb.StateTxRange) (int, error) {
				coldMgr, release, err := w.pinColdManager(coverage)
				if err != nil {
					if errors.Is(err, snapshots.ErrHistoryReadLeaseBusy) {
						return 0, nil
					}
					return 0, err
				}
				if coldMgr == nil {
					return len(candidates), nil
				}
				defer release()
				return verifyColdStateTxRangesPrefix(ctx, coldMgr, candidates)
			}
		}
		hotStats, err := historyCfg.PruneHotHistory(historyStore, snapshots.HotHistoryPruneOptions{
			MaxBlocks:             w.MaxBlocks,
			StartBlock:            hotPruneStartBlock,
			VerifyTxRangeDeletes:  verifyTxRangeDeletes,
			AtomicChunkBlocks:     maxHistoryRangeGuardBlocks,
			FlushChunk:            flushHistory,
			DeleteHotHistoryChunk: deleteHotHistoryChunk,
			Decide: func(row rawdb.StateTxRange) (snapshots.HotHistoryPruneDecision, error) {
				if err := ctx.Err(); err != nil {
					return snapshots.HotHistoryPruneDecision{}, err
				}
				if w.Policy.RetainHotHistory(row.BlockNum, headNum) {
					return snapshots.HotHistoryPruneDecision{}, nil
				}
				switch w.Policy.Mode {
				case ModeFull, ModeBlocks, ModeMinimal:
					if hasIndexedCeiling && row.BlockNum > indexedCeiling {
						return snapshots.HotHistoryPruneDecision{Stop: true}, nil
					}
					return snapshots.HotHistoryPruneDecision{DeleteTxRange: true, DeleteHistoryBlock: true}, nil
				case ModeArchive:
					if hasIndexedCeiling && row.BlockNum > indexedCeiling {
						return snapshots.HotHistoryPruneDecision{Stop: true}, nil
					}
					covered, err := coverage.covers(row.BeginTxNum, row.EndTxNum)
					if err != nil {
						return snapshots.HotHistoryPruneDecision{}, err
					}
					if !covered {
						return snapshots.HotHistoryPruneDecision{Stop: true}, nil
					}
					deleteTxRange := false
					if !txRangeDeleteStopped {
						singleCovered, err := coverage.coversSingleSegment(row.BeginTxNum, row.EndTxNum)
						if err != nil {
							return snapshots.HotHistoryPruneDecision{}, err
						}
						if singleCovered {
							deleteTxRange = true
						} else {
							txRangeDeleteStopped = true
						}
					}
					return snapshots.HotHistoryPruneDecision{DeleteTxRange: deleteTxRange, DeleteHistoryBlock: true}, nil
				}
				return snapshots.HotHistoryPruneDecision{}, nil
			},
		})
		if err != nil {
			return Stats{}, err
		}
		if err := flushHistory(); err != nil {
			return Stats{}, fmt.Errorf("pruning: flush hot history delete batch: %w", err)
		}
		if w.HistorySharedChunkGC {
			gcStarted := time.Now()
			stats.HistoryChunkGC = w.pruneHistorySharedChunks(ctx, coverage, headNum)
			stats.HistoryChunkGCDuration = time.Since(gcStarted)
			if err := ctx.Err(); err != nil {
				return Stats{}, err
			}
		}
		legacyDeletedTxRanges, err := w.pruneLegacyColdCoveredTxRanges(ctx, coverage, headNum, hotPruneStartBlock, hasIndexedCeiling, indexedCeiling)
		if err != nil {
			return Stats{}, err
		}
		if hotStats.DeletedHistoryBlocks == 0 {
			switch w.Policy.Mode {
			case ModeArchive:
				if w.SnapshotDir != "" && coverage.manifest != nil && coverage.manifest.Progress != nil {
					prunedBlock := coverage.manifest.Progress.HotPruneBlockNum
					prunedTx := coverage.manifest.Progress.HotPruneTxNum
					if prunedBlock > 0 && prunedTx > 0 && (!hasIndexedCeiling || prunedBlock <= indexedCeiling) &&
						!w.Policy.RetainHotHistory(prunedBlock, headNum) &&
						coverage.manifest.VisibleTxStart > 0 && coverage.manifest.VisibleTxStart <= prunedTx {
						stage, stagePresent, stageErr := newRawDBStageProgressStore(w.DB).Read(rawdb.StageSnapshotHotPrune)
						if stageErr != nil {
							return Stats{}, fmt.Errorf("pruning: read snapshot/hot-prune stage progress: %w", stageErr)
						}
						if stagePresent && stage.BlockNum >= prunedTx && coverage.coversMetadata(coverage.manifest.VisibleTxStart, prunedTx) {
							covered, covErr := coverage.covers(prunedTx, prunedTx)
							if covErr != nil {
								return Stats{}, covErr
							}
							blockTxAligned := false
							if covered {
								if txRange, hasTxRange, txErr := rawdb.ReadStateTxRange(w.DB, prunedBlock); txErr != nil {
									return Stats{}, fmt.Errorf("pruning: verify hot-pruned block %d tx range: %w", prunedBlock, txErr)
								} else if hasTxRange {
									blockTxAligned = txRange.EndTxNum <= prunedTx
								} else if coldMgr, releaseCold, mgrErr := w.pinColdManager(coverage); mgrErr != nil {
									return Stats{}, fmt.Errorf("pruning: open cold manager for hot-pruned block %d: %w", prunedBlock, mgrErr)
								} else if coldMgr != nil {
									coldRange, hasColdRange, coldErr := coldMgr.StateTxRangeForBlockContext(ctx, prunedBlock)
									if releaseCold != nil {
										releaseCold()
									}
									if coldErr != nil {
										return Stats{}, fmt.Errorf("pruning: verify cold tx range for hot-pruned block %d: %w", prunedBlock, coldErr)
									}
									if hasColdRange && coldRange != nil {
										blockTxAligned = coldRange.EndTxNum <= prunedTx
									}
								}
							}
							if covered && blockTxAligned {
								stats.VerifiedHotPrunedThrough = prunedBlock
								stats.VerifiedHotPrunedThroughTx = prunedTx
							}
						}
					}
				}
			case ModeFull, ModeBlocks, ModeMinimal:
				if w.Policy.HistoryWindow > 0 && headNum >= w.Policy.HistoryWindow {
					cutoff := headNum - w.Policy.HistoryWindow
					if hasIndexedCeiling && cutoff > indexedCeiling {
						cutoff = indexedCeiling
					}
					if cutoff > 0 {
						stats.VerifiedHotPrunedThrough = cutoff
					}
				}
			}
		}
		if coverageDone != nil {
			coverageDone()
			coverageDone = nil
		}
		stats.HistoryDeletes = historyDeletes
		stats.DeletedTxRanges = hotStats.DeletedTxRanges + legacyDeletedTxRanges
		stats.DeletedDomainChangeBlocks = hotStats.DeletedHistoryBlocks
		stats.DomainChangePrunedThrough = hotStats.MaxDeletedHistoryBlock
		stats.DomainChangePrunedThroughTx = hotStats.MaxDeletedHistoryBlockTx
		if hotStats.MaxDeletedHistoryBlockTx != 0 && w.SnapshotDir != "" {
			if syncer, ok := w.DB.(interface{ SyncKeyValue() error }); ok {
				if syncErr := syncer.SyncKeyValue(); syncErr != nil {
					return Stats{}, fmt.Errorf("pruning: sync hot history delete batch before progress update: %w", syncErr)
				}
			}
			metadataStarted = time.Now()
			progressErr := snapshots.UpdateHotPruneProgress(w.SnapshotDir, hotStats.MaxDeletedHistoryBlock, hotStats.MaxDeletedHistoryBlockTx)
			stats.HistoryMetadataDuration += time.Since(metadataStarted)
			if progressErr != nil {
				return Stats{}, progressErr
			}
			if err := newRawDBStageProgressStore(w.DB).Write(rawdb.StageSnapshotHotPrune, hotStats.MaxDeletedHistoryBlockTx); err != nil {
				return Stats{}, fmt.Errorf("pruning: write snapshot/hot-prune stage progress: %w", err)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return Stats{}, err
	}
	deferStateCodePrune := w.ShouldDeferStateCodePrune != nil && w.ShouldDeferStateCodePrune()
	if deferStateCodePrune && w.Policy.Mode == ModeArchive && w.Policy.HistoryWindow > 0 && w.SnapshotDir != "" {
		stats.StateCodePruneDeferred = true
	} else {
		codeStore, flushCode := newPruneBatchStore(w.DB)
		deletedCodeRows, err := w.pruneStateCodeRowsContext(ctx, codeStore, headNum)
		if err != nil {
			return Stats{}, err
		}
		if err := flushCode(); err != nil {
			return Stats{}, fmt.Errorf("pruning: flush CodeDomain delete batch: %w", err)
		}
		stats.DeletedStateCodeRows = deletedCodeRows
	}

	if w.Policy.Mode != ModeArchive || w.Policy.HistoryWindow > 0 {
		checkpointCfg, err := latestDomainConfig(snapshots.SegmentDatasetCommitmentCheckpoint)
		if err != nil {
			return Stats{}, err
		}
		if checkpointCfg.IterateHotCommitmentCheckpoints == nil || checkpointCfg.DeleteHotCommitmentCheckpoint == nil {
			return Stats{}, errors.New("pruning: missing commitment checkpoint lifecycle hooks")
		}
		checkpointStore, flushCheckpoints := newPruneBatchStore(w.DB)
		var commitmentBlocks []uint64
		if err := checkpointCfg.IterateHotCommitmentCheckpoints(checkpointStore, func(cp *rawdb.StateCommitmentCheckpoint) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if !w.Policy.RetainReorgData(cp.BlockNum, headNum) {
				commitmentBlocks = append(commitmentBlocks, cp.BlockNum)
			}
			return true, nil
		}); err != nil {
			return Stats{}, err
		}
		for _, blockNum := range commitmentBlocks {
			if err := checkpointCfg.DeleteHotCommitmentCheckpoint(checkpointStore, blockNum); err != nil {
				return Stats{}, err
			}
			stats.DeletedCommitmentCheckpoints++
		}
		if err := flushCheckpoints(); err != nil {
			return Stats{}, fmt.Errorf("pruning: flush commitment checkpoint delete batch: %w", err)
		}
	} else if err := ctx.Err(); err != nil {
		return Stats{}, err
	}
	if err := w.writeSnapshotPruneProgress(headNum); err != nil {
		return Stats{}, fmt.Errorf("pruning: write snapshot/prune stage progress: %w", err)
	}
	return stats, nil
}

// historyRangeBlockDeleter is created once per pass. Its queue allowance must
// outlive each callback invocation, since a domain may delete several plans.
func (w Worker) historyRangeBlockDeleter(ctx context.Context, flushHistory func() error, stats *Stats, historyDeletes *rawdb.StateDomainChangeDeleteStats) func(rawdb.StateKVLatestStore, []uint64) error {
	chunkDeleter := w.historyRangeChunkDeleter(ctx, flushHistory, nil, stats, historyDeletes)
	return func(store rawdb.StateKVLatestStore, blocks []uint64) error {
		return chunkDeleter(store, blocks, nil)
	}
}

// historyRangeChunkDeleter commits each bounded chunk's changeset deletes and
// matching StateTxRange deletes in one atomic batch under the writer guard (or
// point fallback on busy admission).
func (w Worker) historyRangeChunkDeleter(ctx context.Context, flushHistory func() error, discardHistory func(), stats *Stats, historyDeletes *rawdb.StateDomainChangeDeleteStats) func(rawdb.StateKVLatestStore, []uint64, func(rawdb.StateKVLatestStore, []uint64) (int, error)) error {
	queuedChunk := w.HistoryRangeQueuedChunkBlocks
	if queuedChunk <= 0 {
		queuedChunk = historyRangeQueuedGuardBlocks
	}
	if queuedChunk > maxHistoryRangeGuardBlocks {
		queuedChunk = maxHistoryRangeGuardBlocks
	}
	queuedBlocksLeft := w.HistoryRangeQueuedMaxBlocks
	if queuedBlocksLeft <= 0 {
		queuedBlocksLeft = maxHistoryRangeQueuedBlocksPerPass
	}
	queuedMaxDuration := w.HistoryRangeQueuedMaxDuration
	if queuedMaxDuration <= 0 {
		queuedMaxDuration = maxHistoryRangeQueuedDurationPerPass
	}
	var queuedDurationUsed time.Duration
	discard := func() {
		if discardHistory != nil {
			discardHistory()
		}
	}
	return func(store rawdb.StateKVLatestStore, blocks []uint64, deleteTxRanges func(rawdb.StateKVLatestStore, []uint64) (int, error)) error {
		for len(blocks) > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			n := min(len(blocks), maxHistoryRangeGuardBlocks)
			guard := w.HistoryRangeGuard
			useQueued := w.HistoryRangeQueuedGuard != nil &&
				len(blocks) >= minHistoryRangeQueuedBlocks &&
				queuedBlocksLeft >= minHistoryRangeQueuedBlocks &&
				queuedDurationUsed < queuedMaxDuration
			if useQueued {
				n = min(len(blocks), queuedChunk, queuedBlocksLeft)
				guard = w.HistoryRangeQueuedGuard
				// Charge attempts before admission so contention cannot renew the
				// per-pass wait allowance. The closure owns this shared budget.
				queuedBlocksLeft -= n
			}
			part := blocks[:n]
			guardStarted := time.Now()
			admitted, err := guard(ctx, part[n-1], func() error {
				started := time.Now()
				defer func() {
					elapsed := time.Since(started)
					stats.HistoryRangeGuardDuration += elapsed
					stats.HistoryRangeGuardMaxDuration = max(stats.HistoryRangeGuardMaxDuration, elapsed)
				}()
				deleted, err := rawdb.DeleteStateDomainChangeBlocksWithOptions(store, part, rawdb.StateDomainChangeDeleteOptions{EnableRangeDelete: true})
				if err != nil {
					discard()
					return err
				}
				if deleteTxRanges != nil {
					if _, err := deleteTxRanges(store, part); err != nil {
						discard()
						return err
					}
				}
				if err := ctx.Err(); err != nil {
					discard()
					return err
				}
				if err := flushHistory(); err != nil {
					discard()
					return err
				}
				historyDeletes.RangeRuns += deleted.RangeRuns
				historyDeletes.RangeRows += deleted.RangeRows
				historyDeletes.RangeBytes += deleted.RangeBytes
				historyDeletes.PointRows += deleted.PointRows
				historyDeletes.PointBytes += deleted.PointBytes
				return nil
			})
			if useQueued {
				queuedDurationUsed += time.Since(guardStarted)
			}
			if err != nil {
				discard()
				return err
			}
			if !admitted {
				// Busy admission is not permission for a range. Strip the
				// DeleteRange capability so BOTH changeset and tx-range deletes
				// use pure point deletes, preserving the guard contract.
				pointStore := store
				if rs, ok := store.(rangePruneBatchStore); ok {
					pointStore = rs.pruneBatchStore
				}
				if err := rawdb.DeleteStateDomainChangeBlocks(pointStore, part); err != nil {
					discard()
					return err
				}
				if deleteTxRanges != nil {
					if _, err := deleteTxRanges(pointStore, part); err != nil {
						discard()
						return err
					}
				}
				if err := ctx.Err(); err != nil {
					discard()
					return err
				}
				if err := flushHistory(); err != nil {
					discard()
					return err
				}
				stats.HistoryRangeFallbackBlocks += uint64(n)
			}
			blocks = blocks[n:]
		}
		return nil
	}
}

func (w Worker) hotHistoryPruneStartBlock() (uint64, error) {
	if w.Policy.Mode != ModeArchive || w.SnapshotDir == "" {
		return 0, nil
	}
	manifest, err := snapshots.LoadProductionManifestReadOnly(w.SnapshotDir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	if manifest.Progress == nil || manifest.Progress.HotPruneBlockNum == 0 {
		return 0, nil
	}
	if manifest.Progress.HotPruneBlockNum == ^uint64(0) {
		return manifest.Progress.HotPruneBlockNum, nil
	}
	return manifest.Progress.HotPruneBlockNum + 1, nil
}

func (w Worker) writeSnapshotPruneProgress(headNum uint64) error {
	store := newRawDBStageProgressStore(w.DB)
	if w.PruneHeadHasHash {
		return store.WriteWithHash(rawdb.StageSnapshotPrune, headNum, w.PruneHeadHash)
	}
	return store.Write(rawdb.StageSnapshotPrune, headNum)
}

func (w Worker) hotHistoryDomainConfig() (snapshots.DomainCfg, error) {
	cfg, ok := snapshots.DefaultDomainRegistry().Dataset(snapshots.SegmentDatasetStateDomainChange)
	if !ok || cfg.DeleteHotHistoryBlock == nil {
		return snapshots.DomainCfg{}, errors.New("pruning: missing state-domain hot history deleter")
	}
	return cfg, nil
}

func (w Worker) pruneStateCodeRows(db Store, headNum uint64) (int, error) {
	return w.pruneStateCodeRowsContext(context.Background(), db, headNum)
}

func (w Worker) pruneStateCodeRowsContext(ctx context.Context, db Store, headNum uint64) (int, error) {
	if w.Policy.Mode != ModeArchive || w.Policy.HistoryWindow == 0 || w.SnapshotDir == "" {
		return 0, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	// Fast read-only precheck before snapshots.OpenManager so passes without
	// any CodeDomain latest snapshot skip opening a temporary Manager, loading
	// the persistent verification cache, and cloning the manifest.
	if err := snapshots.EnsureManifestDirSynced(w.SnapshotDir); err != nil {
		return 0, err
	}
	roManifest, err := snapshots.LoadProductionManifestReadOnly(w.SnapshotDir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	if roManifest == nil {
		return 0, nil
	}
	headTxNum, err := snapshots.StateDomainHistoryTxNumAtBlockEnd(db, headNum)
	if err != nil {
		return 0, err
	}
	if !roManifest.HasCodeSnapshotAtOrBefore(headTxNum) {
		return 0, nil
	}
	mgr, err := snapshots.OpenManager(w.SnapshotDir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	manifest := mgr.Manifest()
	if manifest == nil {
		return 0, nil
	}
	accountCfg, err := latestDomainConfig(snapshots.SegmentDatasetAccountLatest)
	if err != nil {
		return 0, err
	}
	if accountCfg.IterateHotAccountLatest == nil {
		return 0, errors.New("pruning: missing account latest iterator")
	}
	codeCfg, err := latestDomainConfig(snapshots.SegmentDatasetCode)
	if err != nil {
		return 0, err
	}
	if codeCfg.IterateHotCodeHashes == nil || codeCfg.DeleteHotCode == nil {
		return 0, errors.New("pruning: missing CodeDomain lifecycle hooks")
	}
	// If the manifest has no CodeDomain latest snapshot visible at or before
	// headTxNum, no hot code row can be pruned; skip iterating hot CodeDomain
	// hashes altogether.
	hasCodeSnapshot, err := mgr.HasCodeSnapshotAtOrBefore(headTxNum)
	if err != nil {
		return 0, err
	}
	if !hasCodeSnapshot {
		return 0, nil
	}
	// Code references only matter for hashes that still have a hot CodeDomain
	// row. Once all eligible rows have been moved behind snapshot coverage,
	// avoid rescanning the entire account history on every lifecycle pass.
	var hotCodeHashes []common.Hash
	if err := codeCfg.IterateHotCodeHashes(db, func(hash common.Hash) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if isMeaningfulCodeHash(hash) {
			hotCodeHashes = append(hotCodeHashes, hash)
		}
		return true, nil
	}); err != nil {
		return 0, err
	}
	if len(hotCodeHashes) == 0 {
		return 0, nil
	}
	// A hot code row with no CodeDomain snapshot visible at the current head
	// cannot be deleted regardless of its account-history references. Gate the
	// expensive full history scan on that necessary condition. This matters in
	// VM-heavy sync ranges where new bytecode arrives continuously but latest
	// snapshots lag behind the head: without the gate, every lifecycle pass
	// rescans all hot history only to reach the same uncovered result.
	coveredHotCodeHashes := hotCodeHashes[:0]
	coveredHotCodeSet := make(map[common.Hash]struct{})
	for _, hash := range hotCodeHashes {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		covered, err := codeHashAvailableInSnapshot(mgr, hash, headTxNum)
		if err != nil {
			return 0, err
		}
		if covered {
			coveredHotCodeHashes = append(coveredHotCodeHashes, hash)
			coveredHotCodeSet[hash] = struct{}{}
		}
	}
	if len(coveredHotCodeHashes) == 0 {
		return 0, nil
	}
	hotCodeHashes = coveredHotCodeHashes
	refs := make(codeHashRefs)
	if err := accountCfg.IterateHotAccountLatest(db, nil, func(row rawdb.StateAccountLatestRow) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		hash, err := decodeAccountEnvelopeCodeHash(row.Value)
		if err != nil {
			return false, fmt.Errorf("pruning: decode account latest %x: %w", row.Owner, err)
		}
		if _, ok := coveredHotCodeSet[hash]; ok {
			refs.add(hash, headTxNum)
		}
		return true, nil
	}); err != nil {
		return 0, err
	}
	collector := Checker{DB: db, SnapshotDir: w.SnapshotDir}
	historyCfg, ok := snapshots.DefaultDomainRegistry().Dataset(snapshots.SegmentDatasetStateDomainChange)
	if !ok {
		return 0, errors.New("pruning: missing state-domain history config")
	}
	if err := collectHotHistoryCodeHashesFiltered(ctx, historyCfg, db, refs, coveredHotCodeSet); err != nil {
		return 0, err
	}

	// CodeDomain is immutable and GetCodeAtOrBefore keeps older segments
	// visible. Coverage at the earliest possible reference (VisibleTxStart or
	// an even earlier hot reference) guarantees every historical query can
	// resolve the code hash without hot Pebble rows. A referenced hash whose
	// CodeDomain snapshot starts after VisibleTxStart (e.g. FromTxNum >
	// VisibleTxStart) must NOT be deleted because AccountLatest and
	// StateDomainChange.Prev records remain valid back to VisibleTxStart.
	// Unreferenced hot hashes still need a cold-history check before orphan
	// deletion.
	fullyCovered := make(map[common.Hash]struct{})
	coldWanted := make(map[common.Hash]struct{})
	for _, hash := range hotCodeHashes {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		earliest := manifest.VisibleTxStart
		hotTxNum, hotReferenced := refs[hash]
		if hotReferenced && hotTxNum < earliest {
			earliest = hotTxNum
		}
		covered, err := codeHashAvailableInSnapshot(mgr, hash, earliest)
		if err != nil {
			return 0, err
		}
		if covered {
			fullyCovered[hash] = struct{}{}
		} else if !hotReferenced {
			// Not yet referenced in hot state; check cold history to determine
			// whether this hash is a truly unreferenced orphan covered at head.
			coldWanted[hash] = struct{}{}
		}
	}
	if len(coldWanted) != 0 {
		if err := collector.collectColdHistoryCodeHashesFilteredContext(ctx, refs, coldWanted, mgr); err != nil {
			return 0, err
		}
	}

	deleteHashes := hotCodeHashes[:0]
	for _, hash := range hotCodeHashes {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if _, covered := fullyCovered[hash]; covered {
			deleteHashes = append(deleteHashes, hash)
			continue
		}
		if _, referenced := refs[hash]; referenced {
			// Referenced hashes not covered at min(VisibleTxStart, earliestRef)
			// must retain their hot CodeDomain row.
			continue
		}
		// Completely unreferenced orphan hash (already verified covered at headTxNum).
		deleteHashes = append(deleteHashes, hash)
	}
	for _, hash := range deleteHashes {
		if err := codeCfg.DeleteHotCode(db, hash); err != nil {
			return 0, err
		}
	}
	return len(deleteHashes), nil
}

type snapshotTxRange struct {
	from uint64
	to   uint64
}

type snapshotTxCoverage []snapshotTxRange

type snapshotStateDomainCoverageSegment struct {
	ref      snapshots.SegmentRef
	key      snapshotHistoryVerificationKey
	verified bool
}

// snapshotStateDomainCoverageGate binds one production manifest view to the
// exact immutable file identities it names. Construction checks every active
// companion's presence and size and retains all active durable cache records,
// but deliberately postpones SHA-256 and semantic verification until a hot row
// is actually eligible for deletion.
type snapshotStateDomainCoverageGate struct {
	ctx         context.Context
	dir         string
	manifest    *snapshots.Manifest
	companions  *snapshots.HistoryCompanionView
	cache       *snapshotCoverageVerificationCache
	coldMgr     *snapshots.Manager
	segments    []snapshotStateDomainCoverageSegment
	prefixMaxTo []uint64
	lazyStat    bool
}

func (g *snapshotStateDomainCoverageGate) coldManager() (*snapshots.Manager, error) {
	if g == nil || g.manifest == nil || g.dir == "" {
		return nil, nil
	}
	if g.coldMgr != nil {
		return g.coldMgr, nil
	}
	mgr, err := snapshots.OpenPinnedManager(g.dir, g.manifest)
	if err != nil {
		return nil, err
	}
	g.coldMgr = mgr
	return mgr, nil
}

func (w Worker) pinColdManager(coverage *snapshotStateDomainCoverageGate) (*snapshots.Manager, func(), error) {
	if w.coldManager != nil {
		pinned, release, err := w.coldManager.PinHistoryReadView()
		if err != nil {
			return nil, nil, err
		}
		if pinned != nil {
			return pinned, release, nil
		}
		if release != nil {
			release()
		}
	}
	mgr, err := coverage.coldManager()
	if err != nil {
		return nil, nil, err
	}
	return mgr, func() {}, nil
}

// verifyColdStateTxRangesPrefix streams visible cold StateTxRange rows for
// hotRows (which must be sorted in strictly ascending BlockNum order) and
// returns the length of the longest contiguous prefix where every hot row has
// an exact visible match in coldMgr.
func verifyColdStateTxRangesPrefix(ctx context.Context, coldMgr *snapshots.Manager, hotRows []rawdb.StateTxRange) (int, error) {
	if len(hotRows) == 0 {
		return 0, nil
	}
	firstBlock := hotRows[0].BlockNum
	lastBlock := hotRows[len(hotRows)-1].BlockNum
	minTxNum := hotRows[0].BeginTxNum
	maxTxNum := hotRows[0].EndTxNum
	for i := 1; i < len(hotRows); i++ {
		if hotRows[i].BlockNum <= hotRows[i-1].BlockNum {
			return 0, fmt.Errorf("pruning: hot state tx ranges not strictly ascending (%d <= %d)", hotRows[i].BlockNum, hotRows[i-1].BlockNum)
		}
		if hotRows[i].BeginTxNum < minTxNum {
			minTxNum = hotRows[i].BeginTxNum
		}
		if hotRows[i].EndTxNum > maxTxNum {
			maxTxNum = hotRows[i].EndTxNum
		}
	}
	verified := 0
	err := coldMgr.IterateStateTxRangesByBlockAndTxRangeContext(ctx, firstBlock, lastBlock, minTxNum, maxTxNum, func(cold *rawdb.StateTxRange) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if cold == nil || verified >= len(hotRows) {
			return false, nil
		}
		want := hotRows[verified]
		if cold.BlockNum < want.BlockNum {
			return true, nil
		}
		if cold.BlockNum > want.BlockNum || *cold != want {
			return false, nil
		}
		verified++
		return verified < len(hotRows), nil
	})
	if err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return verified, nil
}

// pruneLegacyColdCoveredTxRanges incrementally drains historical
// state-tx-range-v1- rows left behind below hotPruneStartBlock by nodes that
// previously ran snap/archive-cold pruning before tx-range deletion was
// enabled. Each pass seeks O(1) to the lowest remaining hot block in
// [1, safeThrough], verifies every hot row in the bounded chunk in lock-step
// against streaming cold StateTxRange iteration plus single-segment coverage,
// and deletes only the verified contiguous prefix. Once drained, subsequent
// passes stop after a single Pebble seek.
func (w Worker) pruneLegacyColdCoveredTxRanges(ctx context.Context, coverage *snapshotStateDomainCoverageGate, headNum, hotPruneStartBlock uint64, hasIndexedCeiling bool, indexedCeiling uint64) (int, error) {
	if w.Policy.Mode != ModeArchive || w.SnapshotDir == "" {
		return 0, nil
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if coverage == nil || coverage.manifest == nil || coverage.manifest.Progress == nil {
		return 0, nil
	}
	prunedBlock := coverage.manifest.Progress.HotPruneBlockNum
	prunedTx := coverage.manifest.Progress.HotPruneTxNum
	if prunedBlock == 0 || prunedTx == 0 || prunedBlock >= hotPruneStartBlock {
		return 0, nil
	}
	if w.Policy.RetainHotHistory(prunedBlock, headNum) || headNum < w.Policy.HistoryWindow {
		return 0, nil
	}
	if coverage.manifest.VisibleTxStart == 0 || coverage.manifest.VisibleTxStart > prunedTx {
		return 0, nil
	}
	stage, stagePresent, err := newRawDBStageProgressStore(w.DB).Read(rawdb.StageSnapshotHotPrune)
	if err != nil {
		return 0, fmt.Errorf("pruning: read snapshot/hot-prune stage progress: %w", err)
	}
	if !stagePresent || stage.BlockNum < prunedTx {
		return 0, nil
	}
	safeThrough := min(prunedBlock, headNum-w.Policy.HistoryWindow)
	if hasIndexedCeiling && safeThrough > indexedCeiling {
		safeThrough = indexedCeiling
	}
	if safeThrough == 0 {
		return 0, nil
	}

	// Preserve genesis block 0 if ever present; post-genesis tx ranges start at 1.
	var (
		firstRow  rawdb.StateTxRange
		haveFirst bool
	)
	if err := rawdb.IterateStateTxRangesByBlockRangeBorrowed(w.DB, 1, safeThrough, func(row *rawdb.StateTxRange) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		firstRow = *row
		haveFirst = true
		return false, nil
	}); err != nil {
		return 0, err
	}
	if !haveFirst {
		return 0, nil
	}
	if firstRow.EndTxNum < firstRow.BeginTxNum {
		return 0, fmt.Errorf("pruning: legacy hot state tx range for block %d is inverted", firstRow.BlockNum)
	}
	if firstRow.BeginTxNum < coverage.manifest.VisibleTxStart || firstRow.EndTxNum > prunedTx {
		return 0, nil
	}
	if !coverage.coversMetadata(coverage.manifest.VisibleTxStart, prunedTx) {
		return 0, nil
	}
	if _, ok := coverage.coversSingleSegmentMetadata(firstRow.BeginTxNum, firstRow.EndTxNum); !ok {
		return 0, nil
	}

	chunkBlocks := w.legacyTxRangePruneChunk
	if chunkBlocks == 0 {
		chunkBlocks = defaultLegacyTxRangePruneChunkBlock
	}
	chunkEnd := safeThrough
	if chunkEnd-firstRow.BlockNum >= chunkBlocks {
		chunkEnd = firstRow.BlockNum + chunkBlocks - 1
	}

	var hotRows []rawdb.StateTxRange
	if err := rawdb.IterateStateTxRangesByBlockRangeBorrowed(w.DB, firstRow.BlockNum, chunkEnd, func(r *rawdb.StateTxRange) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if r.EndTxNum < r.BeginTxNum {
			return false, fmt.Errorf("pruning: legacy hot state tx range for block %d is inverted", r.BlockNum)
		}
		if r.BeginTxNum < coverage.manifest.VisibleTxStart || r.EndTxNum > prunedTx {
			return false, nil
		}
		if _, ok := coverage.coversSingleSegmentMetadata(r.BeginTxNum, r.EndTxNum); !ok {
			return false, nil
		}
		hotRows = append(hotRows, *r)
		return true, nil
	}); err != nil {
		return 0, err
	}
	if len(hotRows) == 0 {
		return 0, nil
	}

	coldMgr, release, err := w.pinColdManager(coverage)
	if err != nil {
		if errors.Is(err, snapshots.ErrHistoryReadLeaseBusy) {
			return 0, nil
		}
		return 0, err
	}
	if coldMgr == nil {
		return 0, nil
	}
	defer release()

	verified, err := verifyColdStateTxRangesPrefix(ctx, coldMgr, hotRows)
	if err != nil {
		return 0, err
	}
	if verified == 0 {
		return 0, nil
	}
	verifiedFirst := hotRows[0].BlockNum
	verifiedLast := hotRows[verified-1].BlockNum

	txRangeStore, flushTxRanges := newPruneBatchStoreWithRanges(w.DB, maxPruneBatchValueSize, true)
	if err := rawdb.DeleteStateTxRangeBlockRange(txRangeStore, verifiedFirst, verifiedLast); err != nil {
		return 0, fmt.Errorf("pruning: delete legacy state tx ranges [%d,%d]: %w", verifiedFirst, verifiedLast, err)
	}
	if err := flushTxRanges(); err != nil {
		return 0, fmt.Errorf("pruning: flush legacy state tx range delete batch [%d,%d]: %w", verifiedFirst, verifiedLast, err)
	}
	return verified, nil
}

func (w Worker) snapshotStateDomainChangeCoverage() (snapshotTxCoverage, error) {
	return w.snapshotStateDomainChangeCoverageContext(context.Background())
}

func (w Worker) snapshotStateDomainChangeCoverageContext(ctx context.Context) (snapshotTxCoverage, error) {
	gate, err := w.newSnapshotStateDomainChangeCoverageGate(ctx)
	if err != nil {
		return nil, err
	}
	coverage := make(snapshotTxCoverage, 0, len(gate.segments))
	for i := range gate.segments {
		if err := gate.verify(i); err != nil {
			return nil, err
		}
		ref := gate.segments[i].ref
		coverage = append(coverage, snapshotTxRange{from: ref.FromTxNum, to: ref.ToTxNum})
	}
	return coverage, nil
}

func (w Worker) newSnapshotStateDomainChangeCoverageGate(ctx context.Context) (*snapshotStateDomainCoverageGate, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	gate := &snapshotStateDomainCoverageGate{ctx: ctx, dir: w.SnapshotDir, cache: w.coverageVerificationCache}
	if w.Policy.Mode != ModeArchive || w.SnapshotDir == "" {
		return gate, nil
	}
	if err := snapshots.EnsureManifestDirSynced(w.SnapshotDir); err != nil {
		return nil, err
	}
	manifest, err := snapshots.LoadProductionManifest(w.SnapshotDir)
	if err != nil {
		if os.IsNotExist(err) {
			return gate, nil
		}
		return nil, err
	}
	gate.manifest = manifest
	// Only the bulk key-construction pass needs an index. Keep the detached
	// view local; the gate retains the original mutable-loader contract and
	// lazy verification still resolves companions and Stats files afresh.
	companions := snapshots.NewHistoryCompanionView(manifest)
	gate.companions = companions
	refs := make([]snapshots.SegmentRef, 0, len(manifest.Segments))
	for _, ref := range manifest.Segments {
		if ref.NormalizedDataset() != snapshots.SegmentDatasetStateDomainChange || ref.Kind != snapshots.SegmentHistory {
			continue
		}
		refs = append(refs, ref)
	}
	activeCacheKeys := make(map[snapshotHistoryVerificationKey]struct{}, len(refs))
	gate.segments = make([]snapshotStateDomainCoverageSegment, 0, len(refs))
	const parallelStatThreshold = 64
	if len(refs) < parallelStatThreshold {
		for _, ref := range refs {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			cacheKey, err := snapshotHistoryVerificationKeyForView(w.SnapshotDir, manifest, ref, companions)
			if err != nil {
				return nil, fmt.Errorf("hot prune coverage: identify state-domain history %q: %w", ref.Path, err)
			}
			activeCacheKeys[cacheKey] = struct{}{}
			gate.segments = append(gate.segments, snapshotStateDomainCoverageSegment{ref: ref, key: cacheKey})
		}
	} else {
		keys := make([]snapshotHistoryVerificationKey, len(refs))
		errs := make([]error, len(refs))
		workers := runtime.GOMAXPROCS(0)
		if workers > 8 {
			workers = 8
		}
		if workers < 1 {
			workers = 1
		}
		if workers > len(refs) {
			workers = len(refs)
		}
		var nextIdx atomic.Int64
		var wg sync.WaitGroup
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				for {
					if ctx.Err() != nil {
						return
					}
					idx := int(nextIdx.Add(1) - 1)
					if idx >= len(refs) {
						return
					}
					keys[idx], errs[idx] = snapshotHistoryVerificationKeyForView(w.SnapshotDir, manifest, refs[idx], companions)
				}
			}()
		}
		wg.Wait()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for i, err := range errs {
			if err != nil {
				return nil, fmt.Errorf("hot prune coverage: identify state-domain history %q: %w", refs[i].Path, err)
			}
		}
		for i, ref := range refs {
			cacheKey := keys[i]
			activeCacheKeys[cacheKey] = struct{}{}
			gate.segments = append(gate.segments, snapshotStateDomainCoverageSegment{ref: ref, key: cacheKey})
		}
	}
	if w.coverageVerificationCache != nil {
		w.coverageVerificationCache.setActiveManifest(activeCacheKeys)
		if err := w.coverageVerificationCache.retain(activeCacheKeys); err != nil {
			return nil, fmt.Errorf("pruning: retain active state-domain history verifications: %w", err)
		}
	}
	sortSnapshotStateDomainCoverageGate(gate)
	return gate, nil
}

// newSnapshotStateDomainChangeCoverageGateForPrune constructs the coverage gate
// from manifest metadata alone without upfront os.Stat calls across the full
// active catalog. Fresh os.Stat + identity checks still execute inside verify(i)
// for every segment actually consulted before deleting hot rows or chunks.
func (w Worker) newSnapshotStateDomainChangeCoverageGateForPrune(ctx context.Context) (*snapshotStateDomainCoverageGate, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	gate := &snapshotStateDomainCoverageGate{
		ctx:      ctx,
		dir:      w.SnapshotDir,
		cache:    w.coverageVerificationCache,
		lazyStat: true,
	}
	if w.Policy.Mode != ModeArchive || w.SnapshotDir == "" {
		return gate, nil
	}
	if err := snapshots.EnsureManifestDirSynced(w.SnapshotDir); err != nil {
		return nil, err
	}
	manifest, err := snapshots.LoadProductionManifestReadOnly(w.SnapshotDir)
	if err != nil {
		if os.IsNotExist(err) {
			return gate, nil
		}
		return nil, err
	}
	gate.manifest = manifest
	companions := snapshots.NewHistoryCompanionView(manifest)
	gate.companions = companions
	var matching int
	for _, ref := range manifest.Segments {
		if ref.NormalizedDataset() == snapshots.SegmentDatasetStateDomainChange && ref.Kind == snapshots.SegmentHistory {
			matching++
		}
	}
	activeRecords := make(map[snapshotHistoryVerificationRecord]struct{}, matching)
	var activeBytes uint64
	gate.segments = make([]snapshotStateDomainCoverageSegment, 0, matching)
	for _, ref := range manifest.Segments {
		if ref.NormalizedDataset() != snapshots.SegmentDatasetStateDomainChange || ref.Kind != snapshots.SegmentHistory {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		record, segBytes, err := snapshotHistoryVerificationRecordForView(manifest, ref, companions)
		if err != nil {
			return nil, fmt.Errorf("hot prune coverage: identify state-domain history %q: %w", ref.Path, err)
		}
		if _, exists := activeRecords[record]; !exists {
			activeRecords[record] = struct{}{}
			activeBytes = addSaturatingUint64(activeBytes, segBytes)
		}
		gate.segments = append(gate.segments, snapshotStateDomainCoverageSegment{ref: ref})
	}
	if w.coverageVerificationCache != nil {
		w.coverageVerificationCache.setActiveManifestSummary(uint64(len(activeRecords)), activeBytes)
		if err := w.coverageVerificationCache.retainRecords(activeRecords); err != nil {
			return nil, fmt.Errorf("pruning: retain active state-domain history verifications: %w", err)
		}
	}
	sortSnapshotStateDomainCoverageGate(gate)
	return gate, nil
}

func sortSnapshotStateDomainCoverageGate(gate *snapshotStateDomainCoverageGate) {
	sort.Slice(gate.segments, func(i, j int) bool {
		if gate.segments[i].ref.FromTxNum != gate.segments[j].ref.FromTxNum {
			return gate.segments[i].ref.FromTxNum < gate.segments[j].ref.FromTxNum
		}
		return gate.segments[i].ref.ToTxNum < gate.segments[j].ref.ToTxNum
	})
	if len(gate.segments) > 0 {
		gate.prefixMaxTo = make([]uint64, len(gate.segments))
		var maxTo uint64
		for i := range gate.segments {
			if to := gate.segments[i].ref.ToTxNum; to > maxTo {
				maxTo = to
			}
			gate.prefixMaxTo[i] = maxTo
		}
	}
}

func (g *snapshotStateDomainCoverageGate) firstSegmentFor(from uint64) int {
	if len(g.prefixMaxTo) == len(g.segments) {
		return sort.Search(len(g.prefixMaxTo), func(i int) bool {
			return g.prefixMaxTo[i] >= from
		})
	}
	return 0
}

func (g *snapshotStateDomainCoverageGate) verify(index int) error {
	if g == nil || index < 0 || index >= len(g.segments) {
		return errors.New("pruning: invalid state-domain coverage segment")
	}
	segment := &g.segments[index]
	if segment.verified {
		return nil
	}
	key, _, err := g.cache.verifyHistoryWithView(g.ctx, g.dir, g.manifest, segment.ref, g.companions, false, "hot prune coverage")
	if err != nil {
		return err
	}
	if !g.lazyStat && key != segment.key {
		return fmt.Errorf("hot prune coverage: state-domain history %q identity changed before verification", segment.ref.Path)
	}
	segment.key = key
	segment.verified = true
	return nil
}

func (g *snapshotStateDomainCoverageGate) covers(from, to uint64) (bool, error) {
	if g == nil || to < from {
		return false, nil
	}
	if g.ctx != nil {
		if err := g.ctx.Err(); err != nil {
			return false, err
		}
	}
	if !g.coversMetadata(from, to) {
		return false, nil
	}
	next := from
	for i := g.firstSegmentFor(from); i < len(g.segments); i++ {
		ref := g.segments[i].ref
		if ref.ToTxNum < next {
			continue
		}
		if err := g.verify(i); err != nil {
			return false, err
		}
		if ref.ToTxNum >= to {
			return true, nil
		}
		next = ref.ToTxNum + 1
	}
	return false, nil
}

func (g *snapshotStateDomainCoverageGate) coversMetadata(from, to uint64) bool {
	next := from
	for i := g.firstSegmentFor(from); i < len(g.segments); i++ {
		ref := g.segments[i].ref
		if ref.ToTxNum < next {
			continue
		}
		if ref.FromTxNum > next {
			return false
		}
		if ref.ToTxNum >= to {
			return true
		}
		next = ref.ToTxNum + 1
	}
	return false
}

func (g *snapshotStateDomainCoverageGate) coversSingleSegmentMetadata(from, to uint64) (int, bool) {
	if g == nil || to < from {
		return -1, false
	}
	if g.manifest != nil && (from < g.manifest.VisibleTxStart || to > g.manifest.VisibleTxEnd) {
		return -1, false
	}
	for i := g.firstSegmentFor(from); i < len(g.segments); i++ {
		ref := g.segments[i].ref
		if ref.FromTxNum > from {
			return -1, false
		}
		if ref.ToTxNum >= to {
			return i, true
		}
	}
	return -1, false
}

func (g *snapshotStateDomainCoverageGate) coversSingleSegment(from, to uint64) (bool, error) {
	if g == nil || to < from {
		return false, nil
	}
	if g.ctx != nil {
		if err := g.ctx.Err(); err != nil {
			return false, err
		}
	}
	idx, ok := g.coversSingleSegmentMetadata(from, to)
	if !ok {
		return false, nil
	}
	if err := g.verify(idx); err != nil {
		return false, err
	}
	return true, nil
}

func (c snapshotTxCoverage) covers(from, to uint64) bool {
	if to < from {
		return false
	}
	next := from
	for _, r := range c {
		if r.to < next {
			continue
		}
		if r.from > next {
			return false
		}
		if r.to >= to {
			return true
		}
		next = r.to + 1
	}
	return false
}
