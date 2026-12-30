package freezer

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	coretypes "github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// ensureManifestDirSyncedFn is a package-level seam defaulting to
// snapshots.EnsureManifestDirSynced for deterministic dirsync fault-injection
// tests.
var ensureManifestDirSyncedFn = snapshots.EnsureManifestDirSynced

const (
	defaultEpochFinalizerWorkers = 4
	maxEpochChunkBytes           = 16 << 20
	epochChunkArenaInitSlabSize  = 256 << 10
	epochChunkArenaSlabSize      = 1 << 20
	reconcileTxIndexETLBufBytes  = 32 << 20
)

// EventLogStream accepts canonical per-block TransactionInfo slices in strictly
// ascending block order and produces a verified EventLog V8 (.seg) + Index V3
// (.idx) companion pair. *snapshots.EventLogV8StreamWriter implements this
// interface directly.
type EventLogStream interface {
	AddBlock(blockNum uint64, blockHash tcommon.Hash, infos []*corepb.TransactionInfo) error
	Finish(ctx context.Context) (evRef, idxRef snapshots.SegmentRef, err error)
	Abort()
}

// EventLogPublisher abstracts EventLog V8+V3 coverage checks, single-pass stream
// construction, and durable manifest publication for FinalizeChainEpoch.
type EventLogPublisher interface {
	ReceiptLogRangeCovered(fromBlock, toBlock uint64) (bool, error)
	NewEventLogStream(ctx context.Context, fromBlock, toBlock uint64, sourceBlockHash tcommon.Hash, workers int) (EventLogStream, error)
	PublishEventLogEpoch(ctx context.Context, fromBlock, toBlock uint64, terminalHash tcommon.Hash, evRef, idxRef snapshots.SegmentRef) (*snapshots.Manifest, error)
}

// ChainEpochSource extends ChainSource with the zero-debt unfrozen tx-index
// handoff and O(1) lock-free unfrozen chaindata byte telemetry required by
// FinalizeChainEpoch and EpochRunner.
type ChainEpochSource interface {
	ChainSource

	// OnEpochFrozen is invoked strictly AFTER immutable Ancient V2 + fused
	// tx-index V4 (or direct block expiry) has durably installed coverage
	// through epochEnd (exclusive) and BEFORE hot Pebble deletion begins.
	// Production wiring advances UnfrozenTxIndex.AdvanceFrozenCoverage(epochEnd)
	// and updates unfrozen-byte accounting.
	OnEpochFrozen(epochEnd uint64)

	// UnfrozenChainBytes returns an O(1), lock-free byte estimate of hot
	// unfrozen block/receipt data currently above ancient coverage.
	UnfrozenChainBytes() uint64
}

// EpochFreezerStore is the narrow freezer store contract required by
// FinalizeChainEpoch and EpochRunner. *rawdbfreezer.Freezer implements it
// directly.
type EpochFreezerStore interface {
	BeginDirectV2Epoch(ctx context.Context, opts rawdbfreezer.V2EpochWriterOptions) (*rawdbfreezer.V2EpochWriter, error)
	HasUnresolvedV2Publication() bool
	ReconcileUnresolvedV2Publication(ctx context.Context) (bool, error)
	V2Coverage() uint64
	V2Tail() uint64
	Tail() (uint64, error)
	CanAppendV2Direct(start uint64) bool
	TransactionIndexCoverage() uint64
	TransactionIndexTail() uint64
	TransactionIndexRunCount() int
	AncientDatadir() (string, error)
	Ancient(kind string, number uint64) ([]byte, error)
	AncientCount(kind string) (uint64, error)
	HasAncient(kind string, number uint64) (bool, error)
	PublishTransactionIndexRun(result rawdbfreezer.TransactionIndexBuildResult) error
	HasBoundedTransactionIndexCompaction(maxRows uint64) bool
	CompactTransactionIndexBoundedWithStatsContext(ctx context.Context, maxRows uint64) (rawdbfreezer.TransactionIndexCompactStats, error)
	CompactTransactionIndexTailWithStatsContext(ctx context.Context) (rawdbfreezer.TransactionIndexCompactStats, error)
	ExpirableV2Tail(targetTail uint64) uint64
	ExpireV2Tail(targetTail uint64) (oldTail, newTail uint64, removedSegments int, err error)
	ExpireTransactionIndexTail(targetTail uint64) (uint64, error)
	AdvanceExpiredV2Range(from, to uint64) error
	AcquireV2ExpiryLease() (func(), error)
	CanAdvanceExpiredV2Range(from, to uint64) error
	Sync() error
}

var (
	_ EventLogStream    = (*snapshots.EventLogV8StreamWriter)(nil)
	_ EventLogPublisher = (*ManifestEventLogPublisher)(nil)
	_ EpochFreezerStore = (*rawdbfreezer.Freezer)(nil)
)

// ManifestEventLogPublisherConfig configures the concrete EventLogPublisher
// adapter backed by snapshots.EventLogV8StreamWriter and
// snapshots.ManifestPublisher.
type ManifestEventLogPublisherConfig struct {
	Dir               string
	Publisher         *snapshots.ManifestPublisher
	Manager           *snapshots.Manager                       // optional; if nil, opened against Dir + VerificationCache
	VerificationCache *snapshots.ChainFreezerVerificationCache // optional; bound to owned Manager and flushed after publish
	DB                ethdb.KeyValueStore                      // optional; advances StageSnapshotEventLogBuild monotonically
	CanonicalHash     func(uint64) (tcommon.Hash, bool, error) // optional; authenticates terminal SourceBlockHash
	SpoolMemBytes     int                                      // optional; 0 -> snapshots default (64 MiB)
	Priority          snapshots.PublishPriority                // default PublishCoalesce
}

// ManifestEventLogPublisher wires snapshots.NewEventLogV8StreamWriter,
// snapshots.ManifestPublisher, snapshots.Manager, and
// snapshots.ChainFreezerVerificationCache into EventLogPublisher.
type ManifestEventLogPublisher struct {
	cfg     ManifestEventLogPublisherConfig
	mgr     *snapshots.Manager
	ownsMgr bool
}

// NewManifestEventLogPublisher constructs a ManifestEventLogPublisher. Callers
// should invoke Close when finished if no external Manager was supplied.
func NewManifestEventLogPublisher(cfg ManifestEventLogPublisherConfig) (*ManifestEventLogPublisher, error) {
	if cfg.Dir == "" {
		return nil, errors.New("freezer: manifest event-log publisher requires non-empty Dir")
	}
	if cfg.Publisher == nil {
		return nil, errors.New("freezer: manifest event-log publisher requires non-nil ManifestPublisher")
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, fmt.Errorf("freezer: create event-log snapshot dir %q: %w", cfg.Dir, err)
	}
	mgr := cfg.Manager
	ownsMgr := false
	if mgr == nil {
		var err error
		mgr, err = snapshots.OpenManagerWithChainVerificationCache(cfg.Dir, cfg.VerificationCache)
		if err != nil {
			return nil, fmt.Errorf("freezer: open event-log snapshot manager for %q: %w", cfg.Dir, err)
		}
		if cfg.CanonicalHash != nil {
			lookup := cfg.CanonicalHash
			mgr.SetEventLogCanonicalVerifier(func(blockNum uint64, expected tcommon.Hash) (bool, error) {
				got, ok, err := lookup(blockNum)
				if err != nil || !ok {
					return false, err
				}
				if got != expected {
					return false, fmt.Errorf("freezer: event-log source block %d hash %s does not match canonical hash %s",
						blockNum, expected.Hex(), got.Hex())
				}
				return true, nil
			})
		}
		ownsMgr = true
	}
	return &ManifestEventLogPublisher{
		cfg:     cfg,
		mgr:     mgr,
		ownsMgr: ownsMgr,
	}, nil
}

// Close releases an internally opened snapshot Manager, if any.
func (p *ManifestEventLogPublisher) Close() error {
	if p == nil || !p.ownsMgr || p.mgr == nil {
		return nil
	}
	return p.mgr.Close()
}

// EnsureManifestDirSynced guarantees that any prior or concurrent in-process
// manifest.json rename in p.cfg.Dir has durably synced its parent directory
// before callers trust EventLog coverage to skip publication, externalize
// receipt logs, commit V2, or prune hot receipts.
func (p *ManifestEventLogPublisher) EnsureManifestDirSynced() error {
	if p == nil {
		return errors.New("freezer: nil manifest event-log publisher")
	}
	fn := ensureManifestDirSyncedFn
	if fn == nil {
		fn = snapshots.EnsureManifestDirSynced
	}
	if err := fn(p.cfg.Dir); err != nil {
		return fmt.Errorf("freezer: ensure event-log manifest directory %q synced: %w", p.cfg.Dir, err)
	}
	return nil
}

// ReceiptLogRangeCovered reports whether [fromBlock, toBlock] is durably
// covered and verified in manifest.json (including companion EventLog Index V3
// verification, canonical SourceBlockHash authentication when configured, and
// post-rename parent-directory fsync durability).
func (p *ManifestEventLogPublisher) ReceiptLogRangeCovered(fromBlock, toBlock uint64) (bool, error) {
	if p == nil || p.mgr == nil {
		return false, errors.New("freezer: nil manifest event-log publisher")
	}
	if toBlock < fromBlock {
		return false, fmt.Errorf("freezer: inverted event-log coverage range [%d,%d]", fromBlock, toBlock)
	}
	covered, err := p.mgr.EventLogRangeCoveredForReceiptExternalization(fromBlock, toBlock)
	if err != nil || !covered {
		return false, err
	}
	// Verify any prior or concurrent manifest.json rename in p.cfg.Dir has
	// durably completed its parent-directory fsync AFTER observing coverage on
	// disk (closing both prior-failed-dirsync and concurrent-rename windows)
	// before callers may skip publication, externalize receipts, or prune hot rows.
	if err := p.EnsureManifestDirSynced(); err != nil {
		return false, err
	}
	// When an external Manager was supplied alongside CanonicalHash, enforce
	// canonical SourceBlockHash authentication without mutating the shared Manager.
	if !p.ownsMgr && p.cfg.CanonicalHash != nil {
		manifest := p.mgr.Manifest()
		if manifest == nil {
			return false, nil
		}
		if err := verifyManifestEventLogSourcesCanonical(manifest, fromBlock, toBlock, p.cfg.CanonicalHash); err != nil {
			return false, err
		}
	}
	return true, nil
}

// NewEventLogStream opens a single-pass streaming EventLog V8+V3 writer bound
// to [fromBlock, toBlock] and authenticated against sourceBlockHash.
func (p *ManifestEventLogPublisher) NewEventLogStream(ctx context.Context, fromBlock, toBlock uint64, sourceBlockHash tcommon.Hash, workers int) (EventLogStream, error) {
	if p == nil {
		return nil, errors.New("freezer: nil manifest event-log publisher")
	}
	return snapshots.NewEventLogV8StreamWriter(ctx, snapshots.EventLogV8StreamConfig{
		Dir:             p.cfg.Dir,
		FromBlock:       fromBlock,
		ToBlock:         toBlock,
		Workers:         workers,
		SpoolMemBytes:   p.cfg.SpoolMemBytes,
		SourceBlockHash: sourceBlockHash,
	})
}

// PublishEventLogEpoch validates SourceBlockHash and segment bounds, publishes
// the verified EventLog V8 + Index V3 pair durably via ManifestPublisher,
// warms ChainFreezerVerificationCache (if attached), monotonically updates
// StageSnapshotEventLogBuild (if DB attached and coverage from #1 is contiguous),
// and returns the durably synced Manifest.
func (p *ManifestEventLogPublisher) PublishEventLogEpoch(ctx context.Context, fromBlock, toBlock uint64, terminalHash tcommon.Hash, evRef, idxRef snapshots.SegmentRef) (published *snapshots.Manifest, retErr error) {
	if p == nil || p.cfg.Publisher == nil {
		return nil, errors.New("freezer: nil manifest event-log publisher")
	}
	defer func() {
		if retErr != nil {
			cleanupUnreferencedEventLogOutputs(p.cfg.Dir, evRef, idxRef)
		}
	}()
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if toBlock < fromBlock {
		return nil, fmt.Errorf("freezer: inverted event-log publish range [%d,%d]", fromBlock, toBlock)
	}
	if terminalHash == (tcommon.Hash{}) {
		return nil, fmt.Errorf("freezer: event-log publish [%d,%d] requires non-zero terminal hash", fromBlock, toBlock)
	}
	if evRef.Kind != snapshots.SegmentEventLog || (evRef.Dataset != "" && evRef.Dataset != snapshots.SegmentDatasetEventLog) {
		return nil, fmt.Errorf("freezer: invalid event-log segment ref %s/%s", evRef.Dataset, evRef.Kind)
	}
	if idxRef.Kind != snapshots.SegmentEventLogIndex || (idxRef.Dataset != "" && idxRef.Dataset != snapshots.SegmentDatasetEventLog) {
		return nil, fmt.Errorf("freezer: invalid event-log index ref %s/%s", idxRef.Dataset, idxRef.Kind)
	}
	if evRef.FromTxNum != fromBlock || evRef.ToTxNum != toBlock {
		return nil, fmt.Errorf("freezer: event-log ref range [%d,%d] does not match [%d,%d]", evRef.FromTxNum, evRef.ToTxNum, fromBlock, toBlock)
	}
	if idxRef.FromTxNum != fromBlock || idxRef.ToTxNum != toBlock {
		return nil, fmt.Errorf("freezer: event-log index ref range [%d,%d] does not match [%d,%d]", idxRef.FromTxNum, idxRef.ToTxNum, fromBlock, toBlock)
	}
	evRef.Dataset = snapshots.SegmentDatasetEventLog
	idxRef.Dataset = snapshots.SegmentDatasetEventLog

	wantHashHex := terminalHash.Hex()
	if evRef.SourceBlockHash != "" && evRef.SourceBlockHash != wantHashHex {
		return nil, fmt.Errorf("freezer: event-log ref SourceBlockHash %q does not match terminal hash %q", evRef.SourceBlockHash, wantHashHex)
	}
	evRef.SourceBlockHash = wantHashHex

	if p.cfg.CanonicalHash != nil {
		gotHash, ok, err := p.cfg.CanonicalHash(toBlock)
		if err != nil {
			return nil, fmt.Errorf("freezer: verify canonical terminal hash at block %d before event-log publish: %w", toBlock, err)
		}
		if !ok || gotHash != terminalHash {
			return nil, fmt.Errorf("freezer: canonical terminal hash at block %d (ok=%v hash=%s) does not match %s",
				toBlock, ok, gotHash.Hex(), terminalHash.Hex())
		}
	}

	var err error
	published, err = p.cfg.Publisher.Publish(ctx, snapshots.ManifestMutation{
		Lane:        maintenance.LaneChainEpoch,
		Kind:        snapshots.MutationAddEventLog,
		Priority:    p.cfg.Priority,
		NewSegments: []snapshots.SegmentRef{evRef, idxRef},
		Validate: func(current *snapshots.Manifest) error {
			return validateEventLogEpochRewrite(current, fromBlock, toBlock)
		},
		Apply: func(next *snapshots.Manifest) error {
			applyEventLogEpochSegments(next, fromBlock, toBlock, evRef, idxRef)
			return nil
		},
	})
	if err != nil {
		return nil, fmt.Errorf("freezer: publish event-log epoch [%d,%d]: %w", fromBlock, toBlock, err)
	}

	// Authenticate the durably published companion pair on the caller goroutine
	// (strictly outside ManifestPublisher's writer goroutine) and warm
	// ChainFreezerVerificationCache if attached.
	if p.mgr != nil {
		covered, covErr := p.mgr.EventLogRangeCoveredForReceiptExternalization(fromBlock, toBlock)
		if covErr != nil {
			return nil, fmt.Errorf("freezer: post-publish event-log verification [%d,%d]: %w", fromBlock, toBlock, covErr)
		}
		if !covered {
			return nil, fmt.Errorf("freezer: event-log range [%d,%d] not covered immediately after durable manifest publish", fromBlock, toBlock)
		}
		if p.cfg.VerificationCache != nil {
			if flushErr := p.cfg.VerificationCache.Flush(); flushErr != nil {
				log.Debug("Event-log verification cache flush failed (advisory)", "from", fromBlock, "to", toBlock, "err", flushErr)
			}
		}
	}

	// Monotonically advance StageSnapshotEventLogBuild when [1, toBlock] is
	// continuously covered in the durably published manifest.
	if p.cfg.DB != nil && manifestHasContinuousEventLogCoverage(published, 1, toBlock) {
		if err := advanceEventLogBuildStageMonotonic(p.cfg.DB, toBlock, terminalHash); err != nil {
			return nil, fmt.Errorf("freezer: advance %s stage to %d: %w", rawdb.StageSnapshotEventLogBuild, toBlock, err)
		}
	}
	return published, nil
}

func cleanupUnreferencedEventLogOutputs(dir string, refs ...snapshots.SegmentRef) {
	snapshots.ReclaimUnreferencedEventLogOutputs(dir, refs...)
}

func isEventLogDatasetRef(ref snapshots.SegmentRef) bool {
	if ref.Kind != snapshots.SegmentEventLog && ref.Kind != snapshots.SegmentEventLogIndex {
		return false
	}
	return ref.Dataset == "" || ref.Dataset == snapshots.SegmentDatasetEventLog
}

func validateEventLogEpochRewrite(current *snapshots.Manifest, fromBlock, toBlock uint64) error {
	if current == nil {
		return nil
	}
	for _, ref := range current.Segments {
		if !isEventLogDatasetRef(ref) || ref.ToTxNum < fromBlock || ref.FromTxNum > toBlock {
			continue
		}
		if ref.FromTxNum < fromBlock || ref.ToTxNum > toBlock {
			return fmt.Errorf("freezer: event-log epoch [%d,%d] would displace wider active %s [%d,%d]",
				fromBlock, toBlock, ref.Kind, ref.FromTxNum, ref.ToTxNum)
		}
	}
	return nil
}

func applyEventLogEpochSegments(next *snapshots.Manifest, fromBlock, toBlock uint64, evRef, idxRef snapshots.SegmentRef) {
	retiredPaths := make(map[string]struct{}, len(next.Retired))
	for _, r := range next.Retired {
		retiredPaths[r.Path] = struct{}{}
	}
	kept := make([]snapshots.SegmentRef, 0, len(next.Segments)+2)
	for _, ref := range next.Segments {
		if isEventLogDatasetRef(ref) && ref.ToTxNum >= fromBlock && ref.FromTxNum <= toBlock {
			if ref.Path != evRef.Path && ref.Path != idxRef.Path {
				if _, dup := retiredPaths[ref.Path]; !dup {
					next.Retired = append(next.Retired, ref)
					retiredPaths[ref.Path] = struct{}{}
				}
			}
			continue
		}
		kept = append(kept, ref)
	}
	kept = append(kept, evRef, idxRef)
	next.Segments = kept
}

func verifyManifestEventLogSourcesCanonical(manifest *snapshots.Manifest, fromBlock, toBlock uint64, lookup func(uint64) (tcommon.Hash, bool, error)) error {
	for _, ref := range manifest.Segments {
		if ref.Kind != snapshots.SegmentEventLog || (ref.Dataset != "" && ref.Dataset != snapshots.SegmentDatasetEventLog) {
			continue
		}
		if ref.ToTxNum < fromBlock || ref.FromTxNum > toBlock {
			continue
		}
		if ref.SourceBlockHash == "" {
			return fmt.Errorf("freezer: event-log segment %q [%d,%d] missing SourceBlockHash", ref.Path, ref.FromTxNum, ref.ToTxNum)
		}
		got, ok, err := lookup(ref.ToTxNum)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("freezer: canonical hash missing for event-log terminal block %d", ref.ToTxNum)
		}
		if got.Hex() != ref.SourceBlockHash {
			return fmt.Errorf("freezer: event-log segment %q terminal block %d SourceBlockHash %s != canonical %s",
				ref.Path, ref.ToTxNum, ref.SourceBlockHash, got.Hex())
		}
	}
	return nil
}

func manifestHasContinuousEventLogCoverage(manifest *snapshots.Manifest, fromBlock, toBlock uint64) bool {
	if manifest == nil || toBlock < fromBlock {
		return false
	}
	var refs []snapshots.SegmentRef
	for _, ref := range manifest.Segments {
		if ref.Kind == snapshots.SegmentEventLog && (ref.Dataset == "" || ref.Dataset == snapshots.SegmentDatasetEventLog) {
			refs = append(refs, ref)
		}
	}
	sort.Slice(refs, func(i, j int) bool {
		if refs[i].FromTxNum != refs[j].FromTxNum {
			return refs[i].FromTxNum < refs[j].FromTxNum
		}
		return refs[i].ToTxNum < refs[j].ToTxNum
	})
	next := fromBlock
	for _, ref := range refs {
		if ref.ToTxNum < next {
			continue
		}
		if ref.FromTxNum > next {
			return false
		}
		if ref.ToTxNum >= toBlock {
			return true
		}
		if ref.ToTxNum == math.MaxUint64 {
			return false
		}
		next = ref.ToTxNum + 1
	}
	return false
}

func advanceEventLogBuildStageMonotonic(db ethdb.KeyValueStore, toBlock uint64, terminalHash tcommon.Hash) error {
	cur, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild)
	if err != nil {
		return err
	}
	if ok {
		if cur.BlockNum > toBlock {
			return nil
		}
		if cur.BlockNum == toBlock && cur.HasBlockHash {
			if cur.BlockHash != terminalHash {
				return fmt.Errorf("existing %s stage block %d hash %s conflicts with %s",
					rawdb.StageSnapshotEventLogBuild, toBlock, cur.BlockHash.Hex(), terminalHash.Hex())
			}
			return nil
		}
	}
	return rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotEventLogBuild, toBlock, terminalHash)
}

// ChainEpochFinalizeOptions configures one single-pass fused Chain Epoch
// finalization covering [StartBlock, StartBlock+Count).
type ChainEpochFinalizeOptions struct {
	StartBlock                 uint64
	Count                      uint64 // default 65,536
	FrameBlocks                uint32 // default 64
	Workers                    int    // default 4 (from ResourceLease.CPUWorkers)
	TransactionIndexPrefixBits uint32 // default 20
	BuildEventLogs             bool
	ExternalizeV2ReceiptLogs   bool
	AllowRestoreBridge         bool
	SyncActive                 func() bool
	EventLogPublisher          EventLogPublisher
	Source                     ChainEpochSource
	Freezer                    EpochFreezerStore
	Backpressure               *maintenance.BackpressureController

	// OnCoverageAdvanced is invoked right after V2 + fused tx-index V4 commit
	// and Source.OnEpochFrozen(epochEnd), strictly BEFORE Backpressure.NotifyProgress(),
	// so EpochRunner can update its lock-free O(1) V2 coverage watermark before
	// BackpressureController evaluates ChainEpochBacklog().
	OnCoverageAdvanced func(newCoverage uint64)

	// Optional deterministic fault-injection hooks for crash-recovery testing.
	AfterEventLogPublish          func(manifest *snapshots.Manifest) error
	BeforeTransactionIndexPublish func() error
	AfterV2Commit                 func(res rawdbfreezer.V2MigrationResult) error
	AfterOnEpochFrozen            func(epochEnd uint64) error
}

// ChainEpochFinalizeResult summarizes a single FinalizeChainEpoch execution.
type ChainEpochFinalizeResult struct {
	ReclaimedHotBytes      uint64
	StartBlock             uint64
	EndBlock               uint64
	EventLogPublished      bool
	EventLogSkippedCovered bool
	EventLogManifest       *snapshots.Manifest
	V2Committed            bool
	V2SkippedCovered       bool
	V2Result               rawdbfreezer.V2MigrationResult
	TxIndexRecovered       bool
	HotPruned              bool
	UsedO1RangeDelete      bool
	AllCanonicalHashes     bool
	Elapsed                time.Duration
}

// FinalizeChainEpoch runs the single-pass fused Chain Epoch Finalizer over the
// contiguous epoch [opts.StartBlock, opts.StartBlock+opts.Count).
//
// Crash-safe durability order (strict):
//  1. EventLog V8+V3 durable via EventLogPublisher / ManifestPublisher (skipped
//     idempotently if already covered in manifest from a prior crash).
//  2. Ancient V2 + ALWAYS-fused tx-index V4 durable & installed via
//     V2EpochWriter.CommitAndInstall (even when SyncActive == true).
//  3. ChainEpochSource.OnEpochFrozen(epochEnd) (advances UnfrozenTxIndex with
//     zero visibility gap).
//  4. 4x O(1) DeleteRange via rawdb.DeleteFrozenBlockRangeO1 on b-, tib-, bh-,
//     bsr- (always preserving genesis block #0 via lo = max(start, 1)) +
//     Backpressure.NotifyProgress().
func FinalizeChainEpoch(ctx context.Context, opts ChainEpochFinalizeOptions) (result ChainEpochFinalizeResult, retErr error) {
	started := time.Now()
	defer func() {
		result.Elapsed = time.Since(started)
	}()

	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if opts.Source == nil || opts.Source.DB() == nil {
		return result, errors.New("freezer: finalize chain epoch requires non-nil source and DB")
	}
	if opts.Freezer == nil {
		return result, errors.New("freezer: finalize chain epoch requires non-nil freezer")
	}
	if opts.Count == 0 {
		opts.Count = defaultV2SegmentBlocks
	}
	if opts.FrameBlocks == 0 {
		opts.FrameBlocks = defaultV2FrameBlocks
	}
	if opts.Workers <= 0 {
		opts.Workers = defaultEpochFinalizerWorkers
	}
	if opts.TransactionIndexPrefixBits == 0 {
		opts.TransactionIndexPrefixBits = defaultTxIndexPrefixBits
	}
	if opts.StartBlock > math.MaxUint64-opts.Count {
		return result, fmt.Errorf("freezer: epoch range overflow start=%d count=%d", opts.StartBlock, opts.Count)
	}
	if err := rawdbfreezer.ValidateV2DirectSegmentDimensions(opts.StartBlock, opts.Count, opts.FrameBlocks); err != nil {
		return result, fmt.Errorf("freezer: invalid epoch dimensions: %w", err)
	}
	if !opts.AllowRestoreBridge && opts.StartBlock%opts.Count != 0 {
		return result, fmt.Errorf("freezer: epoch start %d is not aligned to count %d", opts.StartBlock, opts.Count)
	}
	if (opts.BuildEventLogs || opts.ExternalizeV2ReceiptLogs) && opts.EventLogPublisher == nil {
		return result, errors.New("freezer: EventLogPublisher is required when BuildEventLogs or ExternalizeV2ReceiptLogs is enabled")
	}

	start := opts.StartBlock
	count := opts.Count
	end := start + count
	hi := end - 1
	result.StartBlock = start
	result.EndBlock = end

	eventLogFrom := start
	if eventLogFrom == 0 {
		// Genesis block #0 has no transaction logs; EventLog segments begin at #1.
		eventLogFrom = 1
	}
	eventLogTo := hi
	hasEventLogSpan := eventLogFrom <= eventLogTo

	// Crash-idempotent pre-check on unresolved V2 publication, Ancient V2, and tx-index V4 coverage.
	if opts.Freezer.HasUnresolvedV2Publication() {
		if _, err := opts.Freezer.ReconcileUnresolvedV2Publication(ctx); err != nil {
			return result, fmt.Errorf("freezer: reconcile unresolved V2 publication before epoch [%d,%d): %w", start, end, err)
		}
	}
	v2Cov := opts.Freezer.V2Coverage()
	txCov := opts.Freezer.TransactionIndexCoverage()

	if v2Cov >= end {
		// Ancient V2 already covers [start, end) (prior crash between V2 commit
		// and tx-index publish or hot prune). Finish any lagging tx-index
		// recovery and O(1) hot cleanup idempotently.
		if (opts.BuildEventLogs || opts.ExternalizeV2ReceiptLogs) && opts.EventLogPublisher != nil && hasEventLogSpan {
			covered, covErr := opts.EventLogPublisher.ReceiptLogRangeCovered(eventLogFrom, eventLogTo)
			if covErr != nil {
				return result, fmt.Errorf("freezer: verify event-log coverage [%d,%d] before lagging hot prune: %w", eventLogFrom, eventLogTo, covErr)
			}
			if !covered {
				return result, fmt.Errorf("freezer: refusing lagging hot prune for [%d,%d] without durable event-log coverage", eventLogFrom, eventLogTo)
			}
			if err := ensureEventLogPublisherDirSynced(opts.EventLogPublisher); err != nil {
				return result, fmt.Errorf("freezer: ensure event-log manifest dir synced [%d,%d] before lagging hot prune: %w", eventLogFrom, eventLogTo, err)
			}
			h, err := resolveCommittedBlockHash(ctx, opts.Source, opts.Freezer, hi)
			if err != nil {
				return result, err
			}
			if err := advanceEventLogBuildStageMonotonic(opts.Source.DB(), hi, h); err != nil {
				return result, err
			}
			result.EventLogSkippedCovered = true
		}
		if txCov < end {
			if err := reconcileFusedTxIndexCoverage(ctx, opts.Freezer, end, opts.Count, opts.TransactionIndexPrefixBits); err != nil {
				return result, fmt.Errorf("freezer: recover fused tx-index [%d,%d): %w", txCov, end, err)
			}
			result.TxIndexRecovered = true
		}
		result.V2SkippedCovered = true
		if opts.Source != nil {
			if result.ReclaimedHotBytes > 0 {
				notifyEpochFrozen(opts.Source, end, result.ReclaimedHotBytes)
			} else {
				opts.Source.OnEpochFrozen(end)
			}
		}
		if opts.OnCoverageAdvanced != nil {
			opts.OnCoverageAdvanced(opts.Freezer.V2Coverage())
		}
		if opts.AfterOnEpochFrozen != nil {
			if err := opts.AfterOnEpochFrozen(end); err != nil {
				return result, err
			}
		}
		pruned, usedO1, allCanon, err := finishLaggingEpochHotPrune(ctx, opts.Source, opts.Freezer, start, hi, opts.AllowRestoreBridge)
		if err != nil {
			return result, err
		}
		result.HotPruned = pruned
		result.UsedO1RangeDelete = usedO1
		result.AllCanonicalHashes = allCanon
		if opts.Backpressure != nil {
			opts.Backpressure.NotifyProgress()
		}
		return result, nil
	}

	if v2Cov != start {
		return result, fmt.Errorf("freezer: V2 coverage %d does not match epoch start %d", v2Cov, start)
	}
	if txCov < start {
		// Prior epoch committed V2 manifest before tx-index manifest; reconcile
		// [txCov, start) from Ancient V2 before opening the next V2EpochWriter.
		if err := reconcileFusedTxIndexCoverage(ctx, opts.Freezer, start, opts.Count, opts.TransactionIndexPrefixBits); err != nil {
			return result, fmt.Errorf("freezer: reconcile prior tx-index coverage [%d,%d): %w", txCov, start, err)
		}
		result.TxIndexRecovered = true
	}

	// Phase 0a: Check EventLog coverage for crash-between-EventLog-and-V2 resume.
	buildEventLogNow := false
	if (opts.BuildEventLogs || opts.ExternalizeV2ReceiptLogs) && hasEventLogSpan {
		covered, err := opts.EventLogPublisher.ReceiptLogRangeCovered(eventLogFrom, eventLogTo)
		if err != nil {
			return result, fmt.Errorf("freezer: check event-log coverage [%d,%d]: %w", eventLogFrom, eventLogTo, err)
		}
		if covered {
			if err := ensureEventLogPublisherDirSynced(opts.EventLogPublisher); err != nil {
				return result, fmt.Errorf("freezer: ensure event-log manifest dir synced [%d,%d]: %w", eventLogFrom, eventLogTo, err)
			}
			result.EventLogSkippedCovered = true
		} else if opts.BuildEventLogs {
			buildEventLogNow = true
		} else {
			return result, fmt.Errorf("freezer: event-log coverage [%d,%d] missing for receipt externalization", eventLogFrom, eventLogTo)
		}
	}

	// Phase 0b: Pin ONE Pebble KeyValueSnapshot of chaindata/ for the entire
	// dictionary pre-sample + single sequential scan over b-, tib-, bsr-.
	view, err := openEpochSnapshotView(opts.Source.DB())
	if err != nil {
		return result, fmt.Errorf("freezer: open pinned chaindata snapshot for epoch [%d,%d): %w", start, end, err)
	}
	defer view.close()

	// Resolve and validate terminal block hash on the pinned snapshot before
	// launching stream writers.
	terminalBodyRaw, err := view.readBlockRaw(hi)
	if err != nil {
		return result, err
	}
	terminalHash, err := extractBlockHeaderHashStrict(ctx, hi, terminalBodyRaw)
	if err != nil {
		return result, fmt.Errorf("freezer: decode terminal block %d header: %w", hi, err)
	}
	if terminalHash == (tcommon.Hash{}) {
		return result, fmt.Errorf("freezer: terminal block %d has zero hash", hi)
	}

	// Phase 0c: Train Zstd bodies dictionary from <= 256 evenly spaced blocks
	// on the same pinned snapshot (nil, nil fallback when corpus is too small).
	bodiesDict, err := rawdbfreezer.TrainV2BodiesDictionary(start, count, func(n uint64) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return view.readBlockRaw(n)
	})
	if err != nil {
		return result, fmt.Errorf("freezer: train V2 bodies dictionary [%d,%d): %w", start, end, err)
	}

	// Partition the granted CPU worker budget cleanly across decode, V2 bodies,
	// V2 tx_infos, and optional EventLog compression so peak concurrent CPU
	// workers never exceed opts.Workers (e.g. 4-CPU lease stays <= 4, not 16).
	workerPlan := partitionEpochWorkers(opts.Workers, buildEventLogNow)

	// Open optional EventLog V8+V3 stream writer and off-lock V2EpochWriter.
	var evStream EventLogStream
	if buildEventLogNow {
		evStream, err = opts.EventLogPublisher.NewEventLogStream(ctx, eventLogFrom, eventLogTo, terminalHash, workerPlan.eventLogs)
		if err != nil {
			return result, fmt.Errorf("freezer: open event-log V8 stream [%d,%d]: %w", eventLogFrom, eventLogTo, err)
		}
		defer evStream.Abort()
	}

	v2Writer, err := opts.Freezer.BeginDirectV2Epoch(ctx, rawdbfreezer.V2EpochWriterOptions{
		StartBlock:                    start,
		Count:                         count,
		FrameBlocks:                   opts.FrameBlocks,
		BodiesDict:                    bodiesDict,
		CompressionWorkers:            workerPlan.bodies,
		TxInfoCompressionWorkers:      workerPlan.txInfos,
		TransactionIndexPrefixBits:    opts.TransactionIndexPrefixBits,
		TxInfoIDsCompacted:            true,
		AllowRestoreBridge:            opts.AllowRestoreBridge,
		BeforeTransactionIndexPublish: opts.BeforeTransactionIndexPublish,
	})
	if err != nil {
		return result, fmt.Errorf("freezer: begin direct V2 epoch [%d,%d): %w", start, end, err)
	}
	defer v2Writer.Abort()

	// Phase 1: Single sequential scan over b- and tib- with bounded-chunk
	// parallel CPU decode + reusable bsr- cursor on the pinned snapshot.
	deleteLo := max(start, uint64(1))
	allCanonicalHashes := true
	var fallbackHashes []tcommon.Hash
	var fallbackSRMask []bool
	var fallbackExtraSRHashes []tcommon.Hash
	if deleteLo <= hi {
		fallbackHashes = make([]tcommon.Hash, hi-deleteLo+1)
		fallbackSRMask = make([]bool, hi-deleteLo+1)
	}

	scanErr := scanAndFanoutEpoch(ctx, view, epochScanParams{
		start:        start,
		end:          end,
		frameBlocks:  opts.FrameBlocks,
		workers:      workerPlan.decode,
		eventLogFrom: eventLogFrom,
		buildEvents:  buildEventLogNow,
		externalize:  opts.ExternalizeV2ReceiptLogs,
		evStream:     evStream,
		v2Writer:     v2Writer,
		reclaimed:    &result.ReclaimedHotBytes,
		onBlock: func(num uint64, blockHash, extraSRHash tcommon.Hash, hasStateRoot bool) error {
			if num == hi && blockHash != terminalHash {
				return fmt.Errorf("freezer: scanned terminal block %d hash %s does not match snapshot header %s",
					hi, blockHash.Hex(), terminalHash.Hex())
			}
			if num >= deleteLo {
				if binary.BigEndian.Uint64(blockHash[:8]) != num {
					allCanonicalHashes = false
				}
				idx := num - deleteLo
				fallbackHashes[idx] = blockHash
				fallbackSRMask[idx] = hasStateRoot
				if extraSRHash != (tcommon.Hash{}) {
					if binary.BigEndian.Uint64(extraSRHash[:8]) != num {
						allCanonicalHashes = false
					}
					fallbackExtraSRHashes = append(fallbackExtraSRHashes, extraSRHash)
				}
			}
			return nil
		},
	})
	// Immediately release the Pebble snapshot and iterators as soon as Phase 1
	// completes so Pebble never pins old SSTables during Phase 2/3/4.
	closeErr := view.close()
	if scanErr != nil {
		return result, scanErr
	}
	if closeErr != nil {
		return result, fmt.Errorf("freezer: close pinned chaindata snapshot [%d,%d): %w", start, end, closeErr)
	}
	if binary.BigEndian.Uint64(terminalHash[:8]) != hi {
		allCanonicalHashes = false
	}
	result.AllCanonicalHashes = allCanonicalHashes

	// Pre-publish durability barrier: chaindata/ runs with pebble.NoSync, so
	// force a Pebble WAL fsync strictly BEFORE publishing immutable cold EventLog
	// V8 or Ancient V2 + tx-index V4 manifests. On power loss, cold/ancient
	// coverage can therefore never outrun durable chaindata HEAD / StageFinish.
	if err := syncKVStore(opts.Source.DB()); err != nil {
		return result, fmt.Errorf("freezer: sync chaindata before publishing epoch [%d,%d): %w", start, end, err)
	}

	// Phase 2 (Durability Step 1): Finalize and durably publish EventLog V8+V3
	// via ManifestPublisher STRICTLY BEFORE committing Ancient V2. Keep built
	// .evl/.evi outputs pinned across Finish -> PublishEventLogEpoch so
	// background orphan sweeps cannot race before manifest installation.
	if buildEventLogNow {
		pinCtx := ctx
		releasePin := func() {}
		if dirProvider, ok := evStream.(interface{ SnapshotDir() string }); ok && dirProvider.SnapshotDir() != "" {
			pinCtx, releasePin = snapshots.WithPendingOutputScope(ctx, dirProvider.SnapshotDir())
		}
		evRef, idxRef, err := evStream.Finish(pinCtx)
		if err != nil {
			releasePin()
			return result, fmt.Errorf("freezer: finish event-log V8 stream [%d,%d]: %w", eventLogFrom, eventLogTo, err)
		}
		manifest, err := opts.EventLogPublisher.PublishEventLogEpoch(pinCtx, eventLogFrom, eventLogTo, terminalHash, evRef, idxRef)
		releasePin()
		if err != nil {
			if dirProvider, ok := evStream.(interface{ SnapshotDir() string }); ok && dirProvider.SnapshotDir() != "" {
				cleanupUnreferencedEventLogOutputs(dirProvider.SnapshotDir(), evRef, idxRef)
			}
			return result, err
		}
		result.EventLogPublished = true
		result.EventLogManifest = manifest
		if opts.AfterEventLogPublish != nil {
			if err := opts.AfterEventLogPublish(manifest); err != nil {
				return result, err
			}
		}
	}

	// Phase 3 (Durability Step 2): Finalize, verify off-lock, and atomically
	// publish + install Ancient V2 + ALWAYS-fused tx-index V4.
	if result.EventLogSkippedCovered && opts.EventLogPublisher != nil && hasEventLogSpan {
		if err := ensureEventLogPublisherDirSynced(opts.EventLogPublisher); err != nil {
			return result, fmt.Errorf("freezer: ensure event-log manifest dir synced [%d,%d] before V2 commit: %w", eventLogFrom, eventLogTo, err)
		}
	}
	if result.EventLogSkippedCovered {
		if err := advanceEventLogBuildStageMonotonic(opts.Source.DB(), hi, terminalHash); err != nil {
			return result, err
		}
	}
	v2Res, err := v2Writer.CommitAndInstall(ctx)
	if err != nil {
		return result, fmt.Errorf("freezer: commit and install V2 epoch [%d,%d): %w", start, end, err)
	}
	result.V2Committed = true
	result.V2Result = v2Res
	if opts.AfterV2Commit != nil {
		if err := opts.AfterV2Commit(v2Res); err != nil {
			return result, err
		}
	}

	if err := verifyInstalledEpoch(opts.Freezer, start, hi); err != nil {
		return result, err
	}

	// Phase 4a (Durability Step 3): Advance UnfrozenTxIndex coverage strictly
	// AFTER f.v2 and f.txIndex are both installed (zero visibility gap).
	notifyEpochFrozen(opts.Source, end, result.ReclaimedHotBytes)
	if opts.OnCoverageAdvanced != nil {
		opts.OnCoverageAdvanced(end)
	}
	if opts.AfterOnEpochFrozen != nil {
		if err := opts.AfterOnEpochFrozen(end); err != nil {
			return result, err
		}
	}

	// Phase 4b (Durability Step 4): Reclaim hot Pebble rows via 4x O(1)
	// DeleteRange (preserving genesis #0 via deleteLo = max(start, 1)).
	usedO1, pruned, err := pruneFrozenEpochHotRows(opts.Source.DB(), deleteLo, hi, terminalHash, allCanonicalHashes, fallbackHashes, fallbackSRMask, fallbackExtraSRHashes, opts.AllowRestoreBridge)
	if err != nil {
		return result, err
	}
	result.UsedO1RangeDelete = usedO1
	result.HotPruned = pruned

	// Never trigger synchronous manual compaction of [deleteLo, hi] during bulk
	// sync; retain only the 2 GiB settled-prefix dead-bytes safety valve.
	syncActive := opts.SyncActive != nil && opts.SyncActive()
	maybeCompactSettledDeadHotPrefix(opts.Source.DB(), deleteLo, syncActive)

	if opts.Backpressure != nil {
		opts.Backpressure.NotifyProgress()
	}
	return result, nil
}

var (
	epochBlockPrefix     []byte
	epochTxInfoPrefix    []byte
	epochStateRootPrefix []byte
)

func init() {
	bStart, _ := rawdb.BlockRangeBounds(0, 0)
	epochBlockPrefix = bytes.Clone(bStart[:len(bStart)-8])
	tibStart, _ := rawdb.TxInfoBlockRangeBounds(0, 0)
	epochTxInfoPrefix = bytes.Clone(tibStart[:len(tibStart)-8])
	bsrStart, _ := rawdb.BlockStateRootRangeBounds(0, 0)
	epochStateRootPrefix = bytes.Clone(bsrStart[:len(bsrStart)-8])
}

type epochSnapshotView struct {
	reader   ethdb.KeyValueReader
	iteratee ethdb.Iteratee
	snap     pointread.KeyValueSnapshot
	pointCur pointread.Cursor
	closed   bool
}

func openEpochSnapshotView(db ethdb.KeyValueStore) (*epochSnapshotView, error) {
	if db == nil {
		return nil, errors.New("freezer: nil database")
	}
	view := &epochSnapshotView{
		reader:   db,
		iteratee: db,
	}
	if factory, ok := db.(pointread.KeyValueSnapshotter); ok {
		snap, err := factory.NewKeyValueSnapshot()
		if err == nil {
			view.snap = snap
			view.reader = snap
			view.iteratee = snap
			if curFactory, ok := snap.(pointread.KeyValueCursorSnapshot); ok {
				if cur, curErr := curFactory.NewPointReadCursor(); curErr == nil {
					view.pointCur = cur
				} else if !errors.Is(curErr, pointread.ErrPointReadCursorUnsupported) {
					_ = view.close()
					return nil, curErr
				}
			}
		} else if !errors.Is(err, pointread.ErrKeyValueSnapshotUnsupported) {
			return nil, err
		}
	}
	return view, nil
}

func (v *epochSnapshotView) close() error {
	if v == nil || v.closed {
		return nil
	}
	v.closed = true
	var err error
	if v.pointCur != nil {
		err = errors.Join(err, v.pointCur.Close())
		v.pointCur = nil
	}
	if v.snap != nil {
		err = errors.Join(err, v.snap.Close())
		v.snap = nil
	}
	return err
}

func (v *epochSnapshotView) readBlockRaw(number uint64) ([]byte, error) {
	if v.pointCur != nil {
		var keyBuf [16]byte
		key := append(keyBuf[:0], epochBlockPrefix...)
		key = binary.BigEndian.AppendUint64(key, number)
		var out []byte
		found, err := v.pointCur.View(key, func(val []byte) error {
			out = bytes.Clone(val)
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("freezer: read snapshot block %d: %w", number, err)
		}
		if !found || len(out) == 0 {
			return nil, errMissingBlock(number)
		}
		return out, nil
	}
	raw, ok, err := rawdb.ReadBlockRawStrict(v.reader, number)
	if err != nil {
		return nil, fmt.Errorf("freezer: read snapshot block %d: %w", number, err)
	}
	if !ok || len(raw) == 0 {
		return nil, errMissingBlock(number)
	}
	return raw, nil
}

func ensureEventLogPublisherDirSynced(pub EventLogPublisher) error {
	if pub == nil {
		return nil
	}
	if syncer, ok := pub.(interface{ EnsureManifestDirSynced() error }); ok {
		return syncer.EnsureManifestDirSynced()
	}
	return nil
}

type epochWorkerPlan struct {
	decode    int
	bodies    int
	txInfos   int
	eventLogs int
}

func (p epochWorkerPlan) peakConcurrent(buildEventLogs bool) int {
	total := max(1, p.decode)
	if p.bodies > 1 {
		total += p.bodies
	}
	if p.txInfos > 1 {
		total += p.txInfos
	}
	if buildEventLogs && p.eventLogs > 1 {
		total += p.eventLogs
	}
	return total
}

// partitionEpochWorkers splits a scheduler CPU grant across decode and
// background Zstd compression pools (bodies, txInfos, optional EventLog) so
// peak concurrent CPU workers never exceed budget. Stages assigned 1 worker
// execute inline on the scanner goroutine with zero extra worker goroutines.
func partitionEpochWorkers(budget int, buildEventLogs bool) epochWorkerPlan {
	if budget <= 1 {
		return epochWorkerPlan{decode: 1, bodies: 1, txInfos: 1, eventLogs: 1}
	}
	if budget == 2 {
		return epochWorkerPlan{decode: 2, bodies: 1, txInfos: 1, eventLogs: 1}
	}
	plan := epochWorkerPlan{decode: 1, bodies: 2, txInfos: 1, eventLogs: 1}
	rem := budget - 3

	if rem > 0 {
		plan.decode++
		rem--
	}
	if buildEventLogs && rem >= 2 {
		plan.eventLogs = 2
		rem -= 2
	}
	if rem >= 2 {
		plan.txInfos = 2
		rem -= 2
	}
	for rem > 0 {
		progressed := false
		if plan.bodies < 8 && rem > 0 {
			plan.bodies++
			rem--
			progressed = true
		}
		if plan.decode < 8 && rem > 0 {
			plan.decode++
			rem--
			progressed = true
		}
		if buildEventLogs && plan.eventLogs < 4 && rem > 0 {
			plan.eventLogs++
			rem--
			progressed = true
		}
		if plan.txInfos < 4 && rem > 0 {
			plan.txInfos++
			rem--
			progressed = true
		}
		if !progressed {
			break
		}
	}
	return plan
}

func (v *epochSnapshotView) readStateRootRaw(blockHash tcommon.Hash) ([]byte, error) {
	if v.pointCur != nil {
		var keyBuf [40]byte
		key := append(keyBuf[:0], epochStateRootPrefix...)
		key = append(key, blockHash[:]...)
		var out []byte
		found, err := v.pointCur.View(key, func(val []byte) error {
			out = bytes.Clone(val)
			return nil
		})
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, nil
		}
		return out, nil
	}
	raw, ok, err := rawdb.ReadBlockStateRootRawStrict(v.reader, blockHash)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	return raw, nil
}

// resolveStateRootRaw looks up bsr-<canonHash> and, when the block header's raw
// protobuf order yields a distinct rawBlockHash = block.Hash(), also checks
// bsr-<rawBlockHash> so reordered-header normalization never drops stored
// out-of-band state roots while refusing destructive prune if both keys exist
// with conflicting values.
func (v *epochSnapshotView) resolveStateRootRaw(num uint64, canonHash, rawBlockHash tcommon.Hash) (root []byte, hasRawKey bool, err error) {
	canonRoot, err := v.readStateRootRaw(canonHash)
	if err != nil {
		return nil, false, fmt.Errorf("freezer: read state root for block %d hash %s: %w", num, canonHash.Hex(), err)
	}
	if err := validateFreezerStateRootRaw(num, canonRoot); err != nil {
		return nil, false, err
	}
	if rawBlockHash == (tcommon.Hash{}) || rawBlockHash == canonHash {
		return canonRoot, false, nil
	}
	rawRoot, err := v.readStateRootRaw(rawBlockHash)
	if err != nil {
		return nil, false, fmt.Errorf("freezer: read fallback state root for block %d raw hash %s: %w", num, rawBlockHash.Hex(), err)
	}
	if err := validateFreezerStateRootRaw(num, rawRoot); err != nil {
		return nil, false, err
	}
	if len(canonRoot) > 0 && len(rawRoot) > 0 && !bytes.Equal(canonRoot, rawRoot) {
		return nil, false, fmt.Errorf("freezer: refusing prune for block %d due to conflicting hot state roots: canonical %s (%x) != raw %s (%x)",
			num, canonHash.Hex(), canonRoot, rawBlockHash.Hex(), rawRoot)
	}
	if len(canonRoot) > 0 {
		return canonRoot, len(rawRoot) > 0, nil
	}
	if len(rawRoot) > 0 {
		return rawRoot, true, nil
	}
	return nil, false, nil
}

type epochScanParams struct {
	reclaimed    *uint64
	start        uint64
	end          uint64
	frameBlocks  uint32
	workers      int
	eventLogFrom uint64
	buildEvents  bool
	externalize  bool
	evStream     EventLogStream
	v2Writer     *rawdbfreezer.V2EpochWriter
	onBlock      func(num uint64, blockHash, extraSRHash tcommon.Hash, hasStateRoot bool) error
}

type epochRawBlockItem struct {
	num       uint64
	bodyRaw   []byte
	txInfoRaw []byte
}

type epochPreparedBlockItem struct {
	num            uint64
	bodyRaw        []byte
	blockHash      tcommon.Hash
	rawBlockHash   tcommon.Hash
	txHashes32     [][32]byte
	txInfoPrepared []byte
	eventInfos     []*corepb.TransactionInfo
	err            error
}

type numberedPrefixCursor struct {
	iter   ethdb.Iterator
	prefix []byte
	valid  bool
	curNum uint64
	err    error
}

func newNumberedPrefixCursor(iteratee ethdb.Iteratee, prefix []byte, start uint64) *numberedPrefixCursor {
	var startBuf [8]byte
	binary.BigEndian.PutUint64(startBuf[:], start)
	c := &numberedPrefixCursor{
		iter:   iteratee.NewIterator(prefix, startBuf[:]),
		prefix: prefix,
	}
	c.advance()
	return c
}

func (c *numberedPrefixCursor) advance() {
	for c.iter.Next() {
		key := c.iter.Key()
		if len(key) != len(c.prefix)+8 || !bytes.HasPrefix(key, c.prefix) {
			continue
		}
		c.curNum = binary.BigEndian.Uint64(key[len(c.prefix):])
		c.valid = true
		return
	}
	c.valid = false
	c.err = c.iter.Error()
}

type epochChunkArena struct {
	slabs   [][]byte
	slabIdx int
	off     int
}

func (a *epochChunkArena) cloneValue(val []byte) []byte {
	if val == nil {
		return nil
	}
	n := len(val)
	if n == 0 {
		return []byte{}
	}
	if n > epochChunkArenaSlabSize {
		out := make([]byte, n)
		copy(out, val)
		return out
	}
	if a.slabIdx < len(a.slabs) && len(a.slabs[a.slabIdx])-a.off < n {
		a.slabIdx++
		a.off = 0
	}
	if a.slabIdx >= len(a.slabs) {
		slabSize := epochChunkArenaSlabSize
		if len(a.slabs) == 0 && n <= epochChunkArenaInitSlabSize {
			slabSize = epochChunkArenaInitSlabSize
		}
		a.slabs = append(a.slabs, make([]byte, slabSize))
	}
	slab := a.slabs[a.slabIdx]
	dst := slab[a.off : a.off+n : a.off+n]
	copy(dst, val)
	a.off += n
	return dst
}

func (a *epochChunkArena) reset() {
	a.slabIdx = 0
	a.off = 0
}

func (a *epochChunkArena) release() {
	a.slabs = nil
	a.slabIdx = 0
	a.off = 0
}

func (c *numberedPrefixCursor) readExact(target uint64) ([]byte, bool, error) {
	return c.readExactInto(target, nil)
}

func (c *numberedPrefixCursor) readExactInto(target uint64, arena *epochChunkArena) ([]byte, bool, error) {
	for c.valid && c.curNum < target {
		c.advance()
	}
	if c.err != nil {
		return nil, false, c.err
	}
	if !c.valid || c.curNum != target {
		return nil, false, nil
	}
	var val []byte
	if arena != nil {
		val = arena.cloneValue(c.iter.Value())
	} else {
		val = bytes.Clone(c.iter.Value())
	}
	c.advance()
	if c.err != nil {
		return nil, false, c.err
	}
	return val, true, nil
}

func (c *numberedPrefixCursor) release() {
	if c != nil && c.iter != nil {
		c.iter.Release()
		c.iter = nil
	}
}

func scanAndFanoutEpoch(ctx context.Context, view *epochSnapshotView, p epochScanParams) error {
	blockCur := newNumberedPrefixCursor(view.iteratee, epochBlockPrefix, p.start)
	defer blockCur.release()
	txInfoCur := newNumberedPrefixCursor(view.iteratee, epochTxInfoPrefix, p.start)
	defer txInfoCur.release()

	chunkLimit := int(p.frameBlocks)
	if chunkLimit <= 0 {
		chunkLimit = int(defaultV2FrameBlocks)
	}
	workers := max(1, min(p.workers, chunkLimit))

	rawChunk := make([]epochRawBlockItem, 0, chunkLimit)
	prepChunk := make([]epochPreparedBlockItem, 0, chunkLimit)
	var chunkArena epochChunkArena
	defer chunkArena.release()

	for cur := p.start; cur < p.end; {
		if err := ctx.Err(); err != nil {
			return err
		}
		// 1. Sequentially read up to one frame (bounded to maxEpochChunkBytes)
		// from the pinned Pebble snapshot iterators into chunkArena. All
		// prior-chunk workers and sequential V2/EventLog emissions have already
		// finished and copied out their payloads before reset().
		chunkArena.reset()
		rawChunk = rawChunk[:0]
		var chunkBytes int
		for cur < p.end && len(rawChunk) < chunkLimit {
			bodyRaw, ok, err := blockCur.readExactInto(cur, &chunkArena)
			if err != nil {
				return fmt.Errorf("freezer: scan block %d: %w", cur, err)
			}
			if !ok || len(bodyRaw) == 0 {
				return errMissingBlock(cur)
			}
			txInfoRaw, _, err := txInfoCur.readExactInto(cur, &chunkArena)
			if err != nil {
				return fmt.Errorf("freezer: scan tx infos %d: %w", cur, err)
			}
			rawChunk = append(rawChunk, epochRawBlockItem{
				num:       cur,
				bodyRaw:   bodyRaw,
				txInfoRaw: txInfoRaw,
			})
			if p.reclaimed != nil {
				*p.reclaimed += uint64(len(bodyRaw)) + uint64(len(txInfoRaw)) + epochBlockMetadataOverheadB
			}
			chunkBytes += len(bodyRaw) + len(txInfoRaw)
			cur++
			if chunkBytes >= maxEpochChunkBytes {
				break
			}
		}

		// 2. Decode block wire identity & prepare receipts across workers
		// (ZERO duplicate body decode).
		n := len(rawChunk)
		prepChunk = prepChunk[:n]
		if workers <= 1 || n == 1 {
			var scratch []tcommon.Hash
			for i := 0; i < n; i++ {
				prepChunk[i], scratch = prepareEpochBlock(ctx, rawChunk[i], p.buildEvents && rawChunk[i].num >= p.eventLogFrom, p.externalize, scratch)
				if prepChunk[i].err != nil {
					return prepChunk[i].err
				}
			}
		} else {
			wCount := min(workers, n)
			var wg sync.WaitGroup
			wg.Add(wCount)
			for w := 0; w < wCount; w++ {
				go func(workerID int) {
					defer wg.Done()
					var scratch []tcommon.Hash
					for i := workerID; i < n; i += wCount {
						if ctx.Err() != nil {
							prepChunk[i].err = ctx.Err()
							return
						}
						prepChunk[i], scratch = prepareEpochBlock(ctx, rawChunk[i], p.buildEvents && rawChunk[i].num >= p.eventLogFrom, p.externalize, scratch)
					}
				}(w)
			}
			wg.Wait()
			for i := 0; i < n; i++ {
				if prepChunk[i].err != nil {
					return prepChunk[i].err
				}
			}
		}

		// 3. Emit in strictly ascending block order to bsr- cursor, EventLog
		// V8 stream, and V2EpochWriter (bodies + tx_infos + state_roots + fused
		// tx-index V4).
		for i := 0; i < n; i++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			item := &prepChunk[i]
			stateRootRaw, hasRawSRKey, err := view.resolveStateRootRaw(item.num, item.blockHash, item.rawBlockHash)
			if err != nil {
				return err
			}
			var extraSRHash tcommon.Hash
			if hasRawSRKey {
				extraSRHash = item.rawBlockHash
			}
			if p.onBlock != nil {
				if err := p.onBlock(item.num, item.blockHash, extraSRHash, len(stateRootRaw) == tcommon.HashLength); err != nil {
					return err
				}
			}
			if p.buildEvents && item.num >= p.eventLogFrom {
				if err := p.evStream.AddBlock(item.num, item.blockHash, item.eventInfos); err != nil {
					return fmt.Errorf("freezer: append event-log V8 block %d: %w", item.num, err)
				}
			}
			if err := p.v2Writer.AppendBlock(item.num, item.bodyRaw, item.txInfoPrepared, stateRootRaw, item.txHashes32); err != nil {
				return fmt.Errorf("freezer: append V2 epoch block %d: %w", item.num, err)
			}
			// Release per-block references immediately for prompt GC.
			prepChunk[i] = epochPreparedBlockItem{}
			rawChunk[i] = epochRawBlockItem{}
		}
	}
	return nil
}

func extractBlockHeaderHashStrict(ctx context.Context, num uint64, rawBody []byte) (tcommon.Hash, error) {
	gotNum, hash, err := coretypes.ExtractBlockWireHeader(ctx, rawBody)
	if err == nil {
		if gotNum != num {
			return tcommon.Hash{}, fmt.Errorf("freezer: block row %d contains block number %d", num, gotNum)
		}
		return hash, nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return tcommon.Hash{}, err
	}
	blk, decErr := decodeDirectV2BlockBorrowed(num, rawBody)
	if decErr != nil {
		return tcommon.Hash{}, decErr
	}
	return coretypes.CanonicalJavaBlockHash(blk), nil
}

func isKnownBlockHeaderRawField(field protowire.Number, wireType protowire.Type) bool {
	switch field {
	case 1, 7, 8, 10: // timestamp, number, witness_id, version
		return wireType == protowire.VarintType
	case 2, 3, 9, 11: // txTrieRoot, parentHash, witness_address, accountStateRoot
		return wireType == protowire.BytesType
	default:
		return false
	}
}

// blockHeaderMayHaveDistinctRawHash reports whether rawBody's BlockHeaderRaw
// contains any unknown protobuf field (or malformed/non-standard header wire
// structure) that could cause coretypes.CanonicalJavaBlockHash(block) to differ
// from block.Hash(). Standard canonical blocks return false with zero
// allocations.
func blockHeaderMayHaveDistinctRawHash(rawBody []byte) bool {
	rest := rawBody
	for len(rest) > 0 {
		field, wireType, n := protowire.ConsumeTag(rest)
		if n < 0 {
			return true
		}
		rest = rest[n:]
		if field == 2 && wireType == protowire.BytesType {
			hdrBytes, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return true
			}
			rest = rest[m:]
			hRest := hdrBytes
			for len(hRest) > 0 {
				hf, hwt, hn := protowire.ConsumeTag(hRest)
				if hn < 0 {
					return true
				}
				hRest = hRest[hn:]
				if hf == 1 && hwt == protowire.BytesType {
					rawHdr, hm := protowire.ConsumeBytes(hRest)
					if hm < 0 {
						return true
					}
					hRest = hRest[hm:]
					rRest := rawHdr
					for len(rRest) > 0 {
						rf, rwt, rn := protowire.ConsumeTag(rRest)
						if rn < 0 || !isKnownBlockHeaderRawField(rf, rwt) {
							return true
						}
						rRest = rRest[rn:]
						rm := protowire.ConsumeFieldValue(rf, rwt, rRest)
						if rm < 0 {
							return true
						}
						rRest = rRest[rm:]
					}
					continue
				}
				hm := protowire.ConsumeFieldValue(hf, hwt, hRest)
				if hm < 0 {
					return true
				}
				hRest = hRest[hm:]
			}
			continue
		}
		m := protowire.ConsumeFieldValue(field, wireType, rest)
		if m < 0 {
			return true
		}
		rest = rest[m:]
	}
	return false
}

func extractEpochBlockIdentity(ctx context.Context, num uint64, rawBody []byte, txScratch []tcommon.Hash) (canonHash tcommon.Hash, rawHash tcommon.Hash, txHashes []tcommon.Hash, decodedBlk *coretypes.Block, err error) {
	gotNum, blockHash, txHashes, fallbackBlk, err := coretypes.ExtractBlockWireIdentityWithDecodedFallback(ctx, rawBody, txScratch[:0])
	if err == nil {
		if gotNum != num {
			return tcommon.Hash{}, tcommon.Hash{}, txHashes, nil, fmt.Errorf("freezer: block row %d contains block number %d", num, gotNum)
		}
		if fallbackBlk != nil {
			if h := fallbackBlk.Hash(); h != (tcommon.Hash{}) && h != blockHash {
				rawHash = h
			}
			return blockHash, rawHash, txHashes, fallbackBlk, nil
		}
		if blockHeaderMayHaveDistinctRawHash(rawBody) {
			if hdr, hdrErr := coretypes.UnmarshalBlockHeader(rawBody); hdrErr == nil && hdr.Number() == num {
				if h := hdr.Hash(); h != (tcommon.Hash{}) && h != blockHash {
					rawHash = h
				}
			}
		}
		return blockHash, rawHash, txHashes, nil, nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return tcommon.Hash{}, tcommon.Hash{}, txScratch[:0], nil, err
	}
	blk, decErr := decodeDirectV2BlockBorrowed(num, rawBody)
	if decErr != nil {
		return tcommon.Hash{}, tcommon.Hash{}, txScratch[:0], nil, decErr
	}
	txs := blk.Transactions()
	txScratch = txScratch[:0]
	for _, tx := range txs {
		if tx != nil {
			txScratch = append(txScratch, coretypes.CanonicalJavaTransactionHash(tx))
		}
	}
	canon := coretypes.CanonicalJavaBlockHash(blk)
	if raw := blk.Hash(); raw != (tcommon.Hash{}) && raw != canon {
		rawHash = raw
	}
	return canon, rawHash, txScratch, blk, nil
}

func prepareEpochBlock(ctx context.Context, raw epochRawBlockItem, wantEvents, externalize bool, txScratch []tcommon.Hash) (epochPreparedBlockItem, []tcommon.Hash) {
	out := epochPreparedBlockItem{
		num:     raw.num,
		bodyRaw: raw.bodyRaw,
	}
	blockHash, rawBlockHash, txHashes, decodedBlk, err := extractEpochBlockIdentity(ctx, raw.num, raw.bodyRaw, txScratch)
	if err != nil {
		out.err = err
		return out, txHashes
	}
	if blockHash == (tcommon.Hash{}) {
		out.err = fmt.Errorf("freezer: block %d has zero hash", raw.num)
		return out, txHashes
	}
	if len(txHashes) > int(^uint16(0))+1 {
		out.err = fmt.Errorf("freezer: block %d has %d transactions exceeding uint16 ordinal", raw.num, len(txHashes))
		return out, txHashes
	}
	out.blockHash = blockHash
	out.rawBlockHash = rawBlockHash
	if len(txHashes) > 0 {
		out.txHashes32 = make([][32]byte, len(txHashes))
		for i, h := range txHashes {
			out.txHashes32[i] = [32]byte(h)
		}
	}

	// Stay on the wire fast path unless a receipt may use the alternate
	// transaction identity. The block validator checks both index hashes.
	var txs []*coretypes.Transaction
	if decodedBlk != nil {
		txs = decodedBlk.Transactions()
	}
	decodeTxs := func() error {
		if txs == nil {
			block, err := decodeDirectV2BlockBorrowed(raw.num, raw.bodyRaw)
			if err != nil {
				return err
			}
			txs = block.Transactions()
		}
		return nil
	}
	prepare := func(external bool) ([]byte, error) {
		if txs == nil {
			data, err := rawdb.PrepareAncientV2TransactionInfosForHashes(raw.num, txHashes, raw.txInfoRaw, raw.bodyRaw, external)
			if err == nil {
				return data, nil
			}
			if err := decodeTxs(); err != nil {
				return nil, err
			}
		}
		return rawdb.PrepareAncientV2TransactionInfos(raw.num, txs, raw.txInfoRaw, raw.bodyRaw, external)
	}
	prepareDecoded := func(ret *corepb.TransactionRet, external bool) ([]byte, error) {
		if txs == nil {
			return rawdb.PrepareAncientV2TransactionInfosDecoded(raw.num, ret, txHashes, raw.txInfoRaw, raw.bodyRaw, external)
		}
		return rawdb.PrepareAncientV2TransactionInfosDecodedForBlock(raw.num, ret, txs, raw.txInfoRaw, raw.bodyRaw, external)
	}
	if len(raw.txInfoRaw) > 0 && !rawdb.HasExternalizedTransactionRetEnvelope(raw.txInfoRaw) {
		// Wire-only fast path whenever neither EventLog V8 emission nor V2 log
		// externalization requires a decoded TransactionRet graph.
		if ok, hasIDField, hasLogField := rawdb.ValidateTransactionRetWireForHashes(raw.num, txHashes, raw.txInfoRaw); ok && ((!wantEvents && !externalize) || !hasLogField) {
			if !hasIDField {
				out.txInfoPrepared = raw.txInfoRaw
				return out, txHashes
			}
			prepared, prepErr := rawdb.CompactAncientV2TxInfos(raw.num, raw.txInfoRaw, raw.bodyRaw)
			if prepErr != nil {
				out.err = prepErr
				return out, txHashes
			}
			out.txInfoPrepared = prepared
			return out, txHashes
		}
		var ret corepb.TransactionRet
		if err := proto.Unmarshal(raw.txInfoRaw, &ret); err != nil {
			out.err = fmt.Errorf("freezer: decode tx infos for block %d: %w", raw.num, err)
			return out, txHashes
		}
		if ret.BlockNumber != 0 && ret.BlockNumber != int64(raw.num) {
			out.err = fmt.Errorf("freezer: tx infos row %d contains block number %d", raw.num, ret.BlockNumber)
			return out, txHashes
		}
		normalizeEventIDs := false
		if err := rawdb.ValidateTransactionInfosForHashes(raw.num, txHashes, ret.Transactioninfo, "chain epoch finalizer"); err != nil {
			if out.err = decodeTxs(); out.err != nil {
				return out, txHashes
			}
			if out.err = rawdb.ValidateTransactionInfosForBlock(raw.num, txs, ret.Transactioninfo, "chain epoch finalizer"); out.err != nil {
				return out, txHashes
			}
			normalizeEventIDs = true
		}
		hasLogs := false
		for _, info := range ret.Transactioninfo {
			for _, l := range info.GetLog() {
				if l != nil {
					hasLogs = true
					break
				}
			}
			if hasLogs {
				break
			}
		}
		if hasLogs {
			// Run the non-mutating Ancient V2 receipt codec BEFORE normalizing
			// ret.Transactioninfo IDs for EventLog V8 so wire-hash compaction
			// and externalization observe the exact original TransactionRet.
			prepared, prepErr := prepareDecoded(&ret, externalize)
			if prepErr != nil {
				out.err = prepErr
				return out, txHashes
			}
			if wantEvents {
				if normalizeEventIDs {
					for i, info := range ret.Transactioninfo {
						if len(info.Id) > 0 {
							info.Id = txHashes[i].Bytes()
						}
					}
				}
				out.eventInfos = ret.Transactioninfo
			}
			out.txInfoPrepared = prepared
		} else {
			// Zero logs: EventLogV8StreamWriter omits empty blocks, and
			// log externalization is an exact no-op returning ID-compacted wire bytes.
			prepared, prepErr := prepareDecoded(&ret, false)
			if prepErr != nil {
				out.err = prepErr
				return out, txHashes
			}
			out.txInfoPrepared = prepared
		}
		return out, txHashes
	}

	prepared, prepErr := prepare(externalize)
	if prepErr != nil {
		out.err = prepErr
		return out, txHashes
	}
	out.txInfoPrepared = prepared
	return out, txHashes
}

func pruneFrozenEpochHotRows(
	db ethdb.KeyValueStore,
	deleteLo, hi uint64,
	terminalHash tcommon.Hash,
	allCanonicalHashes bool,
	fallbackHashes []tcommon.Hash,
	fallbackSRMask []bool,
	fallbackExtraSRHashes []tcommon.Hash,
	deleteRestoreBridge bool,
) (usedO1 bool, pruned bool, err error) {
	stageTarget := hi
	stageHash := terminalHash
	if curStage, ok, sErr := rawdb.ReadStageProgressRow(db, rawdb.StageChainFreezer); sErr != nil {
		return false, false, sErr
	} else if ok && curStage.HasBlockHash && curStage.BlockNum > stageTarget {
		stageTarget = curStage.BlockNum
		stageHash = curStage.BlockHash
	}
	if deleteLo <= hi {
		if allCanonicalHashes && binary.BigEndian.Uint64(stageHash[:8]) == stageTarget {
			if err := rawdb.DeleteFrozenBlockRangeO1(db, deleteLo, hi, stageTarget, stageHash); err != nil {
				return false, false, fmt.Errorf("freezer: O(1) delete frozen block range [%d,%d]: %w", deleteLo, hi, err)
			}
			usedO1 = true
			pruned = true
		} else {
			var deleteSRHashes []tcommon.Hash
			for i, h := range fallbackHashes {
				if i < len(fallbackSRMask) && fallbackSRMask[i] {
					deleteSRHashes = append(deleteSRHashes, h)
				}
			}
			deleteSRHashes = append(deleteSRHashes, fallbackExtraSRHashes...)
			if err := rawdb.DeleteFrozenBlockRangeWithSelectiveStateRoots(db, deleteLo, hi, fallbackHashes, deleteSRHashes); err != nil {
				return false, false, fmt.Errorf("freezer: delete frozen block range [%d,%d]: %w", deleteLo, hi, err)
			}
			if err := writeFrozenEpochStagesBatch(db, stageTarget, stageHash); err != nil {
				return false, false, err
			}
			pruned = true
		}
	} else {
		// Single-block epoch [0, 1) with genesis preserved hot: advance stages only.
		if err := writeFrozenEpochStagesBatch(db, stageTarget, stageHash); err != nil {
			return false, false, err
		}
	}
	if deleteRestoreBridge {
		if err := rawdb.DeleteAncientRestoreAlignmentBoundary(db); err != nil {
			return usedO1, pruned, fmt.Errorf("freezer: delete restore alignment boundary: %w", err)
		}
	}
	return usedO1, pruned, nil
}

func writeFrozenEpochStagesBatch(db ethdb.KeyValueStore, target uint64, hash tcommon.Hash) error {
	batch := db.NewBatch()
	defer batch.Close()
	val := rawdb.NewStageProgressValueWithHash(target, hash)
	for _, st := range []rawdb.StageID{
		rawdb.StageChainFreezer,
		rawdb.StageChainFreezerStateRootPrune,
		rawdb.StageChainFreezerBlockHashPrune,
	} {
		if err := val.Write(batch, st); err != nil {
			return fmt.Errorf("freezer: write %s stage %d: %w", st, target, err)
		}
	}
	return batch.Write()
}

// finishLaggingEpochHotPrune idempotently completes O(1) hot cleanup and
// stage updates for an already-committed Ancient V2 epoch [start, hi] after a
// crash between V2 commit and hot deletion.
func verifyInstalledEpoch(fz EpochFreezerStore, lo, hi uint64) error {
	if fz.V2Coverage() <= hi || fz.TransactionIndexCoverage() <= hi {
		return fmt.Errorf("freezer: incomplete coverage through %d", hi)
	}
	for _, table := range []string{rawdbAncientBlocks, rawdbAncientTxInfos, rawdbAncientStateRoots} {
		for _, n := range []uint64{lo, hi} {
			ok, err := fz.HasAncient(table, n)
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("freezer: missing installed %s segment at %d", table, n)
			}
		}
	}
	return nil
}

func finishLaggingEpochHotPrune(ctx context.Context, source ChainEpochSource, fz EpochFreezerStore, start, hi uint64, deleteRestoreBridge bool) (pruned bool, usedO1 bool, allCanonical bool, err error) {
	db := source.DB()
	deleteLo := max(start, uint64(1))

	stagesCurrent, err := epochFreezerStagesAtLeast(db, hi)
	if err != nil {
		return false, false, false, err
	}
	hasHot := false
	if deleteLo <= hi {
		if _, found, err := rawdb.FirstHotFrozenBlockInRange(db, deleteLo, hi); err != nil {
			return false, false, false, fmt.Errorf("freezer: scan lagging hot blocks [%d,%d]: %w", deleteLo, hi, err)
		} else if found {
			hasHot = true
		}
		if !hasHot {
			if found, err := rawdb.HasAnyHotBlockStateRootInRange(db, deleteLo, hi); err != nil {
				return false, false, false, fmt.Errorf("freezer: scan lagging hot state roots [%d,%d]: %w", deleteLo, hi, err)
			} else if found {
				hasHot = true
			}
		}
	}
	if !hasHot && stagesCurrent {
		if deleteRestoreBridge {
			if err := rawdb.DeleteAncientRestoreAlignmentBoundary(db); err != nil {
				return false, false, false, err
			}
		}
		return false, false, true, nil
	}

	terminalHash, err := resolveCommittedBlockHash(ctx, source, fz, hi)
	if err != nil {
		return false, false, false, fmt.Errorf("freezer: resolve terminal hash for lagging hot prune at block %d: %w", hi, err)
	}
	allCanonical = binary.BigEndian.Uint64(terminalHash[:8]) == hi
	var fallbackHashes []tcommon.Hash
	var fallbackSRMask []bool
	if lo := max(deleteLo, fz.V2Tail()); lo <= hi && hasHot {
		if err := verifyInstalledEpoch(fz, lo, hi); err != nil {
			return false, false, false, err
		}
		if verifier, ok := fz.(interface {
			VerifyPersistentRangeContext(context.Context, uint64, uint64, ...string) error
		}); ok {
			if err := verifier.VerifyPersistentRangeContext(ctx, lo, hi+1, rawdbAncientBlocks, rawdbAncientTxInfos, rawdbAncientStateRoots); err != nil {
				return false, false, false, err
			}
		}
		for n := lo; n <= hi; n++ {
			if err := ctx.Err(); err != nil {
				return false, false, false, err
			}
			h, err := resolveCommittedBlockHash(ctx, source, fz, n)
			if err != nil {
				return false, false, false, err
			}
			if binary.BigEndian.Uint64(h[:8]) != n {
				allCanonical = false
				break
			}
		}
	}
	if deleteLo <= hi && !allCanonical {
		fallbackHashes = make([]tcommon.Hash, hi-deleteLo+1)
		fallbackSRMask = make([]bool, hi-deleteLo+1)
		for n := deleteLo; n <= hi; n++ {
			if err := ctx.Err(); err != nil {
				return false, false, false, err
			}
			h, hErr := resolveCommittedBlockHash(ctx, source, fz, n)
			if hErr != nil {
				return false, false, false, hErr
			}
			idx := n - deleteLo
			fallbackHashes[idx] = h
			if okSR, srErr := rawdb.HasHotBlockStateRoot(db, h); srErr != nil {
				return false, false, false, srErr
			} else {
				fallbackSRMask[idx] = okSR
			}
		}
	}
	usedO1, pruned, err = pruneFrozenEpochHotRows(db, deleteLo, hi, terminalHash, allCanonical, fallbackHashes, fallbackSRMask, nil, deleteRestoreBridge)
	return pruned, usedO1, allCanonical, err
}

func epochFreezerStagesAtLeast(db ethdb.KeyValueStore, target uint64) (bool, error) {
	for _, st := range []rawdb.StageID{
		rawdb.StageChainFreezer,
		rawdb.StageChainFreezerStateRootPrune,
		rawdb.StageChainFreezerBlockHashPrune,
	} {
		row, ok, err := rawdb.ReadStageProgressRow(db, st)
		if err != nil {
			return false, err
		}
		if !ok || !row.HasBlockHash || row.BlockNum < target {
			return false, nil
		}
	}
	return true, nil
}

func resolveCommittedBlockHash(ctx context.Context, source ChainEpochSource, fz EpochFreezerStore, num uint64) (tcommon.Hash, error) {
	if h, ok, err := source.ReadBlockHashByNumberStrict(num); err != nil {
		return tcommon.Hash{}, err
	} else if ok && h != (tcommon.Hash{}) {
		return h, nil
	}
	if fz != nil {
		if body, err := fz.Ancient(rawdbAncientBlocks, num); err == nil && len(body) > 0 {
			return extractBlockHeaderHashStrict(ctx, num, body)
		}
	}
	// If block num was directly expired (AdvanceExpiredV2Range), block num+1's
	// ParentHash cryptographically authenticates block num.
	if num < math.MaxUint64 {
		if rawNext, ok, err := source.ReadBlockRawStrict(num + 1); err == nil && ok && len(rawNext) > 0 {
			if hdr, decErr := coretypes.UnmarshalBlockHeader(rawNext); decErr == nil && hdr.Number() == num+1 && hdr.ParentHash() != (tcommon.Hash{}) {
				return hdr.ParentHash(), nil
			}
		}
	}
	return tcommon.Hash{}, fmt.Errorf("freezer: cannot resolve canonical hash for block %d", num)
}

// reconcileFusedTxIndexCoverage rebuilds and publishes any missing immutable
// .gtxi V4 runs covering [TransactionIndexCoverage(), targetEnd) from Ancient
// V2 bodies (recovering from a crash between V2 manifest and tx-index manifest
// publication).
func reconcileFusedTxIndexCoverage(ctx context.Context, fz EpochFreezerStore, targetEnd, chunkBlocks uint64, prefixBits uint32) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if chunkBlocks == 0 {
		chunkBlocks = defaultV2SegmentBlocks
	}
	if prefixBits == 0 {
		prefixBits = defaultTxIndexPrefixBits
	}
	v2Cov := fz.V2Coverage()
	if targetEnd > v2Cov {
		targetEnd = v2Cov
	}
	txCov := fz.TransactionIndexCoverage()
	if txCov >= targetEnd {
		return nil
	}
	// If a prior crash advanced V2Tail past TransactionIndexCoverage before
	// tx-index/manifest.json updated, advance tx-index tail to V2Tail first
	// so we never attempt to read expired ancient bodies in [0, V2Tail).
	if v2Tail := fz.V2Tail(); txCov < v2Tail {
		if _, err := fz.ExpireTransactionIndexTail(v2Tail); err != nil {
			return fmt.Errorf("advance lagging tx-index tail to V2 tail %d: %w", v2Tail, err)
		}
		txCov = fz.TransactionIndexCoverage()
		if txCov < v2Tail {
			return fmt.Errorf("tx-index coverage %d still lags V2 tail %d after tail expiry", txCov, v2Tail)
		}
		if txCov >= targetEnd {
			return nil
		}
	}
	ancientDir, err := fz.AncientDatadir()
	if err != nil {
		return fmt.Errorf("resolve ancient datadir: %w", err)
	}
	etlDir := filepath.Join(ancientDir, "tx-index", "etl")
	if _, err := etl.CleanupStaleCollectors(etlDir); err != nil {
		return fmt.Errorf("clean tx-index ETL scratch: %w", err)
	}

	for curStart := txCov; curStart < targetEnd; {
		if err := ctx.Err(); err != nil {
			return err
		}
		curEnd := min(targetEnd, curStart+chunkBlocks)
		if err := buildAndPublishAncientTxIndexRun(ctx, fz, ancientDir, etlDir, curStart, curEnd, prefixBits); err != nil {
			return err
		}
		curStart = curEnd
	}
	return nil
}

func buildAndPublishAncientTxIndexRun(ctx context.Context, fz EpochFreezerStore, ancientDir, etlDir string, start, end uint64, prefixBits uint32) error {
	collector, err := etl.NewCollector(etl.Options{
		TempDir:     etlDir,
		BufferLimit: reconcileTxIndexETLBufBytes,
	})
	if err != nil {
		return err
	}
	defer collector.Close()

	var rows uint64
	for num := start; num < end; num++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		body, err := fz.Ancient(rawdbAncientBlocks, num)
		if err != nil {
			return fmt.Errorf("read ancient body %d for tx-index recovery: %w", num, err)
		}
		entries, err := rawdb.AncientTransactionIndexEntries(num, body)
		if err != nil {
			return fmt.Errorf("extract tx-index entries from ancient body %d: %w", num, err)
		}
		for _, entry := range entries {
			e := entry
			if err := collector.PutEncoded(40, 0, func(key, _ []byte) {
				copy(key[:32], e.Hash[:])
				binary.BigEndian.PutUint64(key[32:], e.Location)
			}); err != nil {
				return err
			}
			rows++
		}
	}

	runPath := rawdbfreezer.TransactionIndexRunPath(ancientDir, start, end)
	res, _, err := rawdbfreezer.BuildOrRecoverTransactionIndexRun(ctx, runPath, start, end, prefixBits, collector, nil, nil)
	if err != nil {
		return err
	}
	if res.Rows != rows {
		return fmt.Errorf("tx-index recovery [%d,%d): wrote %d rows from %d entries", start, end, res.Rows, rows)
	}
	if err := fz.PublishTransactionIndexRun(res); err != nil {
		return err
	}
	return nil
}

func maybeCompactSettledDeadHotPrefix(db ethdb.KeyValueStore, deleteLo uint64, syncActive bool) {
	if db == nil || !syncActive || deleteLo <= 1 {
		return
	}
	estDB := any(db)
	if cdb, ok := db.(*rawdb.ChainDB); ok && cdb != nil && cdb.KeyValueStore != nil {
		estDB = cdb.KeyValueStore
	}
	estimator, ok := estDB.(interface {
		EstimateDiskUsage(start, end []byte) (uint64, error)
	})
	if !ok {
		return
	}
	olderHi := deleteLo - 1
	bStart, bLimit := rawdb.BlockRangeSettledBounds(1, olderHi)
	tibStart, tibLimit := rawdb.TxInfoBlockRangeSettledBounds(1, olderHi)
	for _, r := range [2]struct {
		name         string
		start, limit []byte
	}{
		{rawdbAncientBlocks, bStart, bLimit},
		{rawdbAncientTxInfos, tibStart, tibLimit},
	} {
		usage, err := estimator.EstimateDiskUsage(r.start, r.limit)
		if err != nil || usage < frozenHotDeadCompactThreshold {
			continue
		}
		if err := db.Compact(r.start, r.limit); err != nil {
			log.Warn("Settled dead hot-prefix compact failed",
				"table", r.name, "from", uint64(1), "to", olderHi, "deadBytes", usage, "err", err)
		}
	}
}
