// Package freezer drives the background freezing goroutine that moves
// solidified chain data out of Pebble and into the slice-1 freezer's
// append-only flat files. It registers as a `node.Lifecycle` so cmd/gtron
// can start it alongside the other long-running services.
//
// The runner owns the "when" and "how much" of each pass:
//
//  1. Read the chain's latest solidified block number from the supplied
//     ChainSource.
//  2. Compute `freezeTo = solidified - cfg.MarginBlocks` (don't get any
//     closer to the live head than the configured margin), then cap it at
//     the verified hash-bound `StageFinish` row when that stage exists.
//  3. `freezeFrom = freezer.AncientCount("bodies")` — the freezer's own
//     position is the canonical resume point; all three slice-1 tables
//     advance in lockstep via ModifyAncients, so `bodies` is enough.
//  4. Cap the per-pass range at `freezeFrom + cfg.BatchBlocks`.
//  5. Read each block's raw KV bytes (block proto, tx-infos-per-block,
//     state-root-by-hash-resolved-via-block-hash) and append them inside
//     a single ModifyAncients call. The freezer rolls back atomically on
//     error so a partial pass leaves no orphan ancient rows.
//  6. fsync the ancient (`freezer.Sync()`).
//  7. Delete the now-frozen `b-<num>`, `tib-<num>`, and `bsr-<hash>` rows
//     from Pebble. Direct V2 also publishes the immutable transaction index
//     and deletes its covered `tx-<hash>` duplicates in the same heavy-work
//     lease. `bh-<hash>` and `ti-<txid>` follow their own verified cold-index
//     and receipt-retention lifecycles.
//  8. Compact the freed range so Pebble reclaims space promptly.
//
// Crash safety: every batch first appends to ancient (with fsync), then
// deletes from Pebble. If the process dies between (6) and (7) the
// ancient has rows we already wrote (idempotent — `freezeFrom` re-reads
// AncientCount on the next pass) and Pebble may still have some of those
// rows (next pass re-deletes, no-op). No data loss; worst case is small
// duplicate work.
package freezer

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/metrics"
	tcommon "github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	coretypes "github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

var log = gtronlog.NewModule("core/freezer")

// errRunnerStopping is internal control flow, not an operational failure. A
// pass returns it only at a boundary where either no freezer mutation has been
// committed, ModifyAncients has rolled the mutation back, or the ancient rows
// have already crossed the explicit fsync barrier. The loop suppresses warning
// logs for this error and exits.
var errRunnerStopping = errors.New("freezer runner stopping")
var errHeavyMaintenanceDeferred = errors.New("freezer: heavy maintenance deferred for active sync")

// Defaults applied when Config fields are zero. They mirror the spec's
// recommended production values: 30-second cadence, 128-block margin
// (keeps us well below the PBFT solidification line under steady-state
// 27-SR DPoS), and 30 000 blocks per pass (large enough to drain a
// fresh-install backlog in under an hour, small enough that one pass
// can't dominate Pebble's compaction queue).
const (
	defaultInterval                     = 30 * time.Second
	defaultMarginBlocks                 = uint64(128)
	defaultBatchBlocks                  = uint64(30_000)
	frozenBlockHashPruneChunkBlocks     = uint64(1_000_000)
	defaultV2FrameBlocks                = uint32(64)
	defaultV2SegmentBlocks              = uint64(65_536)
	defaultV2CatchupTimeBudget          = 45 * time.Second
	defaultV2CatchupMaxSegments         = uint64(16)
	defaultTxIndexPrefixBits            = uint32(20)
	defaultTxIndexIdleCompactTimeBudget = 12 * time.Second
	defaultTxIndexIdleCompactMaxMerges  = 32
	defaultCatchupMaintenanceInterval   = 5 * time.Minute
	defaultHeavyMaintenanceStartupDelay = time.Minute
	defaultHeavyMaintenanceErrorBackoff = 30 * time.Minute
	heavyMaintenancePollInterval        = 250 * time.Millisecond
	txIndexDeleteBatchBytes             = 16 << 20
	txIndexPruneProbeWindow             = 65536
	txIndexPruneParallelMin             = 1024
	transactionIndexMaintenanceBlocks   = rawdbfreezer.TransactionIndexCompactionLeafBlocks
	defaultMetricsNamespace             = "chain/freezer/"
)

// Config governs the freezing pass cadence and batch sizing.
//
// Zero-valued fields are filled in by Default() so callers can populate
// only the knobs they care about. Tests that drive the runner
// synchronously (via OnePass) typically only set Enabled and
// MarginBlocks; production code reads everything from the operator's
// TOML / CLI overrides.
type Config struct {
	// Enabled is the master switch. Default true. When false, OnePass
	// returns (0, nil) without touching either store — useful as an
	// operator escape hatch on tiny dev chains that don't benefit from
	// freezing and want the smallest possible datadir layout.
	Enabled bool

	// Interval is the period between freezing passes. Default
	// defaultInterval (30s). The loop fires once on Start so a fresh-
	// install backlog begins draining without waiting an interval.
	Interval time.Duration

	// MarginBlocks is the buffer below the solidified line beneath which
	// the freezer never goes. Default 128 — but only when constructed via
	// Default(); applyDefaults leaves an explicit 0 untouched so an operator
	// can freeze right up to the solidified line. The freezer trails
	// solidified by at least this much so reorgs (bounded by KhaosDB's
	// 1024-block window) never have to unfreeze. Solidified blocks are
	// already final, so 0 is reorg-safe; the 128-block default is extra
	// caution against an upstream solidification regression.
	MarginBlocks uint64

	// BatchBlocks caps the number of blocks frozen in one pass. Default
	// defaultBatchBlocks (30 000). Higher = catch up faster, but each
	// pass holds the freezer write lock for longer and produces a larger
	// burst of Pebble DeleteRange tombstones; the default is calibrated
	// so one pass fits comfortably under the Interval ceiling.
	BatchBlocks uint64

	// V2Enabled incrementally promotes complete V1 ranges into seekable Zstd
	// segments. Production defaults to enabled; explicit Config literals stay
	// opt-in unless they set this field.
	V2Enabled bool
	// DirectV2 lets a fresh sync keep an incomplete segment in canonical Pebble
	// and publish each complete segment straight to V2, avoiding the normal V1
	// append-and-rewrite path. It is used only when the store proves V1 has no
	// live suffix; otherwise the runner safely falls back to V1.
	DirectV2 bool

	// V2PromotionAllowed lets the sync coordinator defer compression during an
	// I/O-sensitive phase without disabling the freezer itself.
	V2PromotionAllowed func() bool
	// SyncActive and CatchupMaintenanceInterval turn V2 promotion and immutable
	// transaction-index work into a bounded catch-up duty cycle. Base freezing
	// remains active so Pebble block rows cannot grow without bound.
	SyncActive                 func() bool
	CatchupMaintenanceInterval time.Duration
	// HeavyMaintenanceStartupDelay gives peer discovery enough time to expose
	// an active historical sync before the first optional compression/index job.
	HeavyMaintenanceStartupDelay time.Duration
	// HeavyMaintenanceErrorBackoff prevents a persistent immutable-build error
	// from rebuilding the same large segment on every scheduler tick. Zero
	// keeps immediate retries for explicit test/tool configurations.
	HeavyMaintenanceErrorBackoff time.Duration
	// HeavyWorkGate prevents optional freezer work from overlapping snapshot
	// history/accessor construction in the same process.
	HeavyWorkGate *maintenance.HeavyWorkGate

	V2FrameBlocks   uint32
	V2SegmentBlocks uint64
	// V2CatchupTimeBudget and V2CatchupMaxSegments bound one admitted V2
	// maintenance lease. The runner sizes the batch from the current backlog;
	// the freezer checks the soft time budget only between crash-safe segment
	// publications. This lets fast historical sync convert several small
	// segments per catch-up slot without letting one pass run unbounded.
	V2CatchupTimeBudget  time.Duration
	V2CatchupMaxSegments uint64

	// TransactionIndexEnabled moves V2-covered tx-* rows into immutable
	// fingerprint runs. Publication is completed and verified before hot rows
	// are removed, so readers always retain at least one valid lookup path.
	TransactionIndexEnabled    bool
	TransactionIndexPrefixBits uint32
	// TransactionIndexIdleCompactTimeBudget and TransactionIndexIdleCompactMaxMerges
	// bound how many geometric tail merges one scheduled idle pass may perform
	// under a single admitted heavy-work lease before yielding.
	TransactionIndexIdleCompactTimeBudget time.Duration
	TransactionIndexIdleCompactMaxMerges  int
	// TransactionIndexLoadProbe enables adaptive, independently scheduled online
	// index quanta. Missing/stale measurements retain conservative pacing.
	TransactionIndexLoadProbe func() maintenance.StoragePressure
	// ExternalizeV2ReceiptLogs removes duplicate TransactionInfo.Log payloads
	// from direct Ancient V2 receipts only after the matching immutable event-
	// log range is fully covered. Readers reconstruct logs from that sidecar.
	// This is intentionally opt-in at the runner boundary because legacy/full
	// configurations may not build a cold event-log archive.
	ExternalizeV2ReceiptLogs bool

	// BlockExpiryWindow, when non-zero (Erigon-aligned full and minimal modes),
	// permanently discards historical blocks, receipts, state roots, block-hash
	// lookups, tx lookups, section blooms, and balance traces older than
	// (solidified - BlockExpiryWindow) without building cold chain snapshots.
	// Genesis block #0 is always preserved in hot KV.
	BlockExpiryWindow uint64

	// DisableStateHistoryIndexExpiryGuard disables clamping rolling block
	// expiry by the verified StageStateHistoryIndex watermark. It defaults to
	// false so any datadir with a StageStateHistoryIndex row cannot expire
	// blocks still needed to verify or advance that stage. Callers running
	// with state history explicitly disabled (--history.enabled=false) set
	// this true so a frozen historical StageStateHistoryIndex row left from
	// an earlier run cannot permanently stall rolling block expiry.
	DisableStateHistoryIndexExpiryGuard bool

	// MetricsNamespace is the go-ethereum metrics prefix used for runner
	// gauges. Default "chain/freezer/". Tests may override it to avoid
	// sharing process-global metric names across parallel runners.
	MetricsNamespace string
}

// Default returns the production defaults. Used by cmd/gtron when no
// operator overrides have been supplied.
func Default() Config {
	return Config{
		Enabled:                               true,
		Interval:                              defaultInterval,
		MarginBlocks:                          defaultMarginBlocks,
		BatchBlocks:                           defaultBatchBlocks,
		V2Enabled:                             true,
		DirectV2:                              true,
		V2FrameBlocks:                         defaultV2FrameBlocks,
		V2SegmentBlocks:                       defaultV2SegmentBlocks,
		V2CatchupTimeBudget:                   defaultV2CatchupTimeBudget,
		V2CatchupMaxSegments:                  defaultV2CatchupMaxSegments,
		TransactionIndexEnabled:               true,
		TransactionIndexPrefixBits:            defaultTxIndexPrefixBits,
		TransactionIndexIdleCompactTimeBudget: defaultTxIndexIdleCompactTimeBudget,
		TransactionIndexIdleCompactMaxMerges:  defaultTxIndexIdleCompactMaxMerges,
		CatchupMaintenanceInterval:            defaultCatchupMaintenanceInterval,
		HeavyMaintenanceStartupDelay:          defaultHeavyMaintenanceStartupDelay,
		HeavyMaintenanceErrorBackoff:          defaultHeavyMaintenanceErrorBackoff,
		MetricsNamespace:                      defaultMetricsNamespace,
	}
}

// applyDefaults fills in zero fields with package defaults. Returns a
// copy so the caller's struct stays untouched.
//
// Two fields are intentionally NOT defaulted:
//   - Enabled: explicit false means "disabled" while explicit true (or the
//     constructor calling Default()) is the only path to "enabled".
//   - MarginBlocks: zero is a legitimate operator choice meaning "freeze
//     right up to the solidified line" (solidified blocks are final, so a
//     zero extra margin is reorg-safe). The production 128-block margin is
//     applied only via Default(); leaving an explicit 0 untouched here lets
//     callers — and the missing-block test — drive a true zero margin.
//
// WIRING CONTRACT: applyDefaults deliberately does NOT default MarginBlocks
// (an explicit 0 is a valid "freeze up to solidified" choice). The
// production 128-block cushion lives in Default(). The cmd/gtron config
// loader MUST therefore start from Default() and overlay operator values —
// starting from a zero-value Config{} would silently run with margin 0.
func (c Config) applyDefaults() Config {
	if c.Interval <= 0 {
		c.Interval = defaultInterval
	}
	if c.BatchBlocks == 0 {
		c.BatchBlocks = defaultBatchBlocks
	}
	if c.V2FrameBlocks == 0 {
		c.V2FrameBlocks = defaultV2FrameBlocks
	}
	if c.V2SegmentBlocks == 0 {
		c.V2SegmentBlocks = defaultV2SegmentBlocks
	}
	if c.V2CatchupTimeBudget <= 0 {
		c.V2CatchupTimeBudget = defaultV2CatchupTimeBudget
	}
	if c.V2CatchupMaxSegments == 0 {
		c.V2CatchupMaxSegments = defaultV2CatchupMaxSegments
	}
	if c.TransactionIndexPrefixBits == 0 {
		c.TransactionIndexPrefixBits = defaultTxIndexPrefixBits
	}
	if c.TransactionIndexIdleCompactTimeBudget <= 0 {
		c.TransactionIndexIdleCompactTimeBudget = defaultTxIndexIdleCompactTimeBudget
	}
	if c.TransactionIndexIdleCompactMaxMerges <= 0 {
		c.TransactionIndexIdleCompactMaxMerges = defaultTxIndexIdleCompactMaxMerges
	}
	if c.MetricsNamespace == "" {
		c.MetricsNamespace = defaultMetricsNamespace
	}
	return c
}

// ChainSource is the narrow contract the freezer needs from the chain.
// Extracting it into an interface lets unit tests drive the runner with
// a fake that can inject specific block layouts; production callers wire
// a thin adapter around *core.BlockChain.
//
// The accessor split mirrors the freezer's three slice-1 ancient tables:
// `bodies` reads the marshalled `corepb.Block` proto under `b-<num>`,
// `tx_infos` reads the marshalled `corepb.TransactionRet` under
// `tib-<num>`, and `state_roots` reads the 32-byte root under
// `bsr-<block-hash>` (the only hash-keyed one — the runner resolves the
// hash from the block proto on the fly). Returning raw bytes (not parsed
// types) skips a marshal round-trip and keeps the freezer hot loop
// allocation-free.
type ChainSource interface {
	// LatestSolidifiedBlockNum returns the most-recently-solidified
	// block number. The freezer cutoff is (solidified - MarginBlocks);
	// blocks at or above the cutoff stay hot.
	LatestSolidifiedBlockNum() int64

	// DB returns the disk KV store the freezer mutates during the
	// DeleteRange / Compact phases. Writes bypass the in-memory
	// applyBlock buffer because every row the freezer touches is
	// strictly below the solidified line, which the buffer flushes past
	// on every InsertBlock — the rows are already on disk by the time
	// freezing considers them.
	DB() ethdb.KeyValueStore

	// ReadBlockRawStrict returns the marshalled `corepb.Block` bytes under
	// `b-<num>`. A missing row is treated as a hard error by the freezer pass:
	// if a solidified block disappeared from Pebble, something else is wrong
	// upstream. Storage read errors must be surfaced so the pass rolls back
	// instead of recording ambiguous ancient data.
	ReadBlockRawStrict(number uint64) ([]byte, bool, error)

	// ReadTransactionInfosRawStrict returns the marshalled
	// `corepb.TransactionRet` bytes under `tib-<num>`, or nil if absent.
	// Empty blocks (no transactions) still have a row written by
	// applyBlock through the compact typed writer, so nil only
	// occurs in test fakes; the freezer pass treats nil as "no rows" and
	// appends an empty byte slice to preserve the per-num cardinality of
	// the ancient table.
	ReadTransactionInfosRawStrict(number uint64) ([]byte, bool, error)

	// ReadBlockHashByNumberStrict returns the canonical block hash for the
	// given number. Used by the freezer to verify hash-bound stages and write
	// its own ChainFreezer stage. Storage corruption must return an error so
	// the pass rolls back instead of treating the hash as unavailable.
	ReadBlockHashByNumberStrict(number uint64) (tcommon.Hash, bool, error)

	// ReadBlockStateRootRaw returns the raw state-root bytes under
	// `bsr-<hash>`, or nil if absent. Pre-AccountStateRoot fork blocks
	// don't have this row; the freezer pass writes an empty entry in
	// that case so per-num cardinality matches across all three tables.
	// Corruption and cold-index lookup failures must return an error so
	// the pass rolls back instead of appending an empty state-root row.
	ReadBlockStateRootRaw(hash tcommon.Hash) ([]byte, error)
}

type receiptLogCoverageSource interface {
	ReceiptLogRangeCovered(fromBlock, toBlock uint64) (bool, error)
}

// FreezerStore is the writer surface the runner needs from the freezer.
// Implemented by *freezer.Freezer (via rawdb.AncientWriter) — abstracted
// for the same testability reason as ChainSource: unit tests substitute
// an in-memory implementation that lets them assert on the rows the
// runner appended.
type FreezerStore interface {
	rawdb.AncientReader
	rawdb.AncientWriter
}

type V2Compactor interface {
	V2Coverage() uint64
	MigrateV2(rawdbfreezer.V2MigrationOptions) (rawdbfreezer.V2MigrationResult, error)
}

type V2DirectAppender interface {
	CanAppendV2Direct(start uint64) bool
	MigrateV2(rawdbfreezer.V2MigrationOptions) (rawdbfreezer.V2MigrationResult, error)
}

// TransactionIndexCompactor is optional so lightweight ancient test stores
// and deployments without the compact index keep working unchanged.
type TransactionIndexCompactor interface {
	AncientDatadir() (string, error)
	TransactionIndexCoverage() uint64
	PublishTransactionIndexRun(rawdbfreezer.TransactionIndexBuildResult) error
	CompactTransactionIndexTail() (bool, error)
}

const busyTransactionIndexCompactMaxRows = uint64(16_000_000)

type transactionIndexBoundedCompactor interface {
	HasBoundedTransactionIndexCompaction(maxRows uint64) bool
	CompactTransactionIndexBoundedContext(ctx context.Context, maxRows uint64) (bool, error)
}

type transactionIndexContextCompactor interface {
	CompactTransactionIndexTailContext(context.Context) (bool, error)
}

type transactionIndexStatsCompactor interface {
	CompactTransactionIndexTailWithStatsContext(context.Context) (rawdbfreezer.TransactionIndexCompactStats, error)
	CompactTransactionIndexBoundedWithStatsContext(ctx context.Context, maxRows uint64) (rawdbfreezer.TransactionIndexCompactStats, error)
}

// Stats is a thread-safe snapshot of runner progress. Operators consume it via
// Runner.Snapshot, and the runner mirrors the same values into metrics gauges.
type Stats struct {
	// FrozenMin is the lowest block number currently in ancient. Slice 1
	// of the freezer spec never truncates the tail, so this is always 0
	// once any pass has succeeded. Kept on the struct for forward
	// compatibility with the eventual TruncateTail support.
	FrozenMin uint64
	// FrozenMax is the highest block number currently in ancient,
	// inclusive. Equivalent to AncientCount("bodies") - 1 (or absent if
	// the freezer is empty).
	FrozenMax uint64
	// HasFrozen distinguishes "FrozenMax = 0 because nothing is frozen"
	// from "FrozenMax = 0 because block #0 is the only frozen block".
	// Avoids the sentinel-value ambiguity around an empty ancient.
	HasFrozen bool
	// BlocksFrozen is the cumulative count of blocks moved into ancient
	// by this runner since it started.
	BlocksFrozen uint64
	// PassesCompleted is the count of completed (no-op + non-no-op)
	// pass iterations.
	PassesCompleted uint64
	// LastPassAt is the wall-clock time the most recent pass started.
	// Zero value if no pass has run yet.
	LastPassAt time.Time
	// LastPassDuration is the wall-clock duration of the most recent
	// pass. p99 latency dashboards layer over this.
	LastPassDuration time.Duration
	// PebbleSizeAfter is sampled logical key+value bytes for still-hot b-*
	// rows only, not physical Pebble bytes or receipts. The scan is bounded:
	// when PebbleSizeAfterComplete is false this is only a prefix lower bound,
	// NOT a total-size estimate or a valid full-namespace growth trend. Use
	// V2BacklogBlocks to observe the backlog while the size scan is incomplete.
	// A zero SampledAt means no sample; failed/cancelled scans retain the last
	// successful sample and its original timestamp.
	PebbleSizeAfter          uint64
	PebbleSizeAfterRows      uint64
	PebbleSizeAfterComplete  bool
	PebbleSizeAfterSampledAt time.Time
	V2Coverage               uint64
	V2BlocksCompacted        uint64
	V2BacklogBlocks          uint64
	V2BacklogSegments        uint64
	V2LastBatchSegments      uint64
	V2LastBatchDuration      time.Duration
	V2BudgetExhausted        uint64
	// TransactionIndexCoverage is the first block not covered by an immutable
	// index run. TransactionIndexPruned is the exclusive hot-row deletion
	// cursor and must never advance beyond coverage.
	TransactionIndexCoverage uint64
	TransactionIndexPruned   uint64
	// TransactionIndexDebtBlocks is the V2-covered range which still needs
	// either immutable-index publication or durable hot-row pruning.
	TransactionIndexDebtBlocks   uint64
	TransactionIndexRowsArchived uint64
	TransactionIndexRowsPruned   uint64
	TransactionIndexBlocksPruned uint64
	// TransactionIndexPruneDuration is cumulative time spent in successfully
	// committed prune quanta since this runner started.
	TransactionIndexPruneDuration        time.Duration
	TransactionIndexMaintenanceAdmitted  uint64
	TransactionIndexMaintenanceDeferred  uint64
	TransactionIndexSyncDeferred         uint64
	V2CatchupDeferred                    uint64
	V2ResourceDeferred                   uint64
	V2ErrorBackoffDeferred               uint64
	V2SourcePrunedDeferred               uint64
	V2Errors                             uint64
	TransactionIndexCatchupDeferred      uint64
	TransactionIndexResourceDeferred     uint64
	TransactionIndexErrorBackoffDeferred uint64
	TransactionIndexErrors               uint64
	// BlockExpiry* track Erigon 3.5-aligned rolling block-history expiration.
	BlockExpiryTail             uint64
	BlockExpiryBlocksExpired    uint64
	BlockExpirySegmentsRemoved  uint64
	BlockExpiryDirectHotExpired uint64
	BlockExpiryErrors           uint64
}

type runnerMetrics struct {
	frozenMin                   *metrics.Gauge
	frozenMax                   *metrics.Gauge
	frozenHas                   *metrics.Gauge
	blocksFrozen                *metrics.Gauge
	passesCompleted             *metrics.Gauge
	lastPassAt                  *metrics.Gauge
	lastPassDuration            *metrics.Gauge
	pebbleSizeAfter             *metrics.Gauge
	pebbleSizeAfterRows         *metrics.Gauge
	pebbleSizeAfterComplete     *metrics.Gauge
	pebbleSizeAfterSampledAt    *metrics.Gauge
	v2Coverage                  *metrics.Gauge
	v2Blocks                    *metrics.Gauge
	v2BacklogBlocks             *metrics.Gauge
	v2BacklogSegments           *metrics.Gauge
	v2LastBatchSegments         *metrics.Gauge
	v2LastBatchDuration         *metrics.Gauge
	v2BudgetExhausted           *metrics.Gauge
	txIndexCoverage             *metrics.Gauge
	txIndexPruned               *metrics.Gauge
	txIndexArchived             *metrics.Gauge
	txIndexRowsPruned           *metrics.Gauge
	txIndexDebtBlocks           *metrics.Gauge
	txIndexPruneBlocks          *metrics.Gauge
	txIndexPruneRows            *metrics.Gauge
	txIndexPruneDuration        *metrics.Gauge
	txIndexAdmitted             *metrics.Gauge
	txIndexDeferred             *metrics.Gauge
	txIndexSyncDeferred         *metrics.Gauge
	v2CatchupDeferred           *metrics.Gauge
	v2ResourceDeferred          *metrics.Gauge
	v2ErrorBackoffDeferred      *metrics.Gauge
	v2SourcePrunedDeferred      *metrics.Gauge
	v2Errors                    *metrics.Gauge
	txIndexCatchupDeferred      *metrics.Gauge
	txIndexResourceDeferred     *metrics.Gauge
	txIndexErrorDeferred        *metrics.Gauge
	txIndexErrors               *metrics.Gauge
	blockExpiryTail             *metrics.Gauge
	blockExpiryBlocksExpired    *metrics.Gauge
	blockExpirySegmentsRemoved  *metrics.Gauge
	blockExpiryDirectHotExpired *metrics.Gauge
	blockExpiryErrors           *metrics.Gauge
}

func newRunnerMetrics(namespace string) runnerMetrics {
	namespace = normalizeMetricNamespace(namespace)
	return runnerMetrics{
		frozenMin:       metrics.GetOrRegisterGauge(namespace+"frozen/min", nil),
		frozenMax:       metrics.GetOrRegisterGauge(namespace+"frozen/max", nil),
		frozenHas:       metrics.GetOrRegisterGauge(namespace+"frozen/has", nil),
		blocksFrozen:    metrics.GetOrRegisterGauge(namespace+"blocks", nil),
		passesCompleted: metrics.GetOrRegisterGauge(namespace+"passes", nil),
		lastPassAt:      metrics.GetOrRegisterGauge(namespace+"lastpass/time", nil),
		lastPassDuration: metrics.GetOrRegisterGauge(
			namespace+"lastpass/duration",
			nil,
		),
		pebbleSizeAfter:             metrics.GetOrRegisterGauge(namespace+"pebble/size", nil),
		pebbleSizeAfterRows:         metrics.GetOrRegisterGauge(namespace+"pebble/size/rows", nil),
		pebbleSizeAfterComplete:     metrics.GetOrRegisterGauge(namespace+"pebble/size/complete", nil),
		pebbleSizeAfterSampledAt:    metrics.GetOrRegisterGauge(namespace+"pebble/size/sampled_at", nil),
		v2Coverage:                  metrics.GetOrRegisterGauge(namespace+"v2/coverage", nil),
		v2Blocks:                    metrics.GetOrRegisterGauge(namespace+"v2/blocks", nil),
		v2BacklogBlocks:             metrics.GetOrRegisterGauge(namespace+"v2/backlog/blocks", nil),
		v2BacklogSegments:           metrics.GetOrRegisterGauge(namespace+"v2/backlog/segments", nil),
		v2LastBatchSegments:         metrics.GetOrRegisterGauge(namespace+"v2/batch/segments", nil),
		v2LastBatchDuration:         metrics.GetOrRegisterGauge(namespace+"v2/batch/duration", nil),
		v2BudgetExhausted:           metrics.GetOrRegisterGauge(namespace+"v2/batch/budget_exhausted", nil),
		txIndexCoverage:             metrics.GetOrRegisterGauge(namespace+"txindex/coverage", nil),
		txIndexPruned:               metrics.GetOrRegisterGauge(namespace+"txindex/pruned", nil),
		txIndexArchived:             metrics.GetOrRegisterGauge(namespace+"txindex/rows/archived", nil),
		txIndexRowsPruned:           metrics.GetOrRegisterGauge(namespace+"txindex/rows/pruned", nil),
		txIndexDebtBlocks:           metrics.GetOrRegisterGauge(namespace+"txindex/debt/blocks", nil),
		txIndexPruneBlocks:          metrics.GetOrRegisterGauge(namespace+"txindex/prune/blocks", nil),
		txIndexPruneRows:            metrics.GetOrRegisterGauge(namespace+"txindex/prune/rows", nil),
		txIndexPruneDuration:        metrics.GetOrRegisterGauge(namespace+"txindex/prune/duration", nil),
		txIndexAdmitted:             metrics.GetOrRegisterGauge(namespace+"txindex/maintenance/admitted", nil),
		txIndexDeferred:             metrics.GetOrRegisterGauge(namespace+"txindex/maintenance/deferred", nil),
		txIndexSyncDeferred:         metrics.GetOrRegisterGauge(namespace+"txindex/deferred/sync", nil),
		v2CatchupDeferred:           metrics.GetOrRegisterGauge(namespace+"v2/deferred/catchup", nil),
		v2ResourceDeferred:          metrics.GetOrRegisterGauge(namespace+"v2/deferred/resource", nil),
		v2ErrorBackoffDeferred:      metrics.GetOrRegisterGauge(namespace+"v2/deferred/error_backoff", nil),
		v2SourcePrunedDeferred:      metrics.GetOrRegisterGauge(namespace+"v2/deferred/source_pruned", nil),
		v2Errors:                    metrics.GetOrRegisterGauge(namespace+"v2/errors", nil),
		txIndexCatchupDeferred:      metrics.GetOrRegisterGauge(namespace+"txindex/deferred/catchup", nil),
		txIndexResourceDeferred:     metrics.GetOrRegisterGauge(namespace+"txindex/deferred/resource", nil),
		txIndexErrorDeferred:        metrics.GetOrRegisterGauge(namespace+"txindex/deferred/error_backoff", nil),
		txIndexErrors:               metrics.GetOrRegisterGauge(namespace+"txindex/errors", nil),
		blockExpiryTail:             metrics.GetOrRegisterGauge(namespace+"block_expiry/tail", nil),
		blockExpiryBlocksExpired:    metrics.GetOrRegisterGauge(namespace+"block_expiry/blocks_expired", nil),
		blockExpirySegmentsRemoved:  metrics.GetOrRegisterGauge(namespace+"block_expiry/segments_removed", nil),
		blockExpiryDirectHotExpired: metrics.GetOrRegisterGauge(namespace+"block_expiry/direct_hot_expired", nil),
		blockExpiryErrors:           metrics.GetOrRegisterGauge(namespace+"block_expiry/errors", nil),
	}
}

func normalizeMetricNamespace(namespace string) string {
	if namespace == "" {
		namespace = defaultMetricsNamespace
	}
	if !strings.HasSuffix(namespace, "/") {
		namespace += "/"
	}
	return namespace
}

func (m runnerMetrics) update(stats Stats) {
	m.frozenMin.Update(uint64GaugeValue(stats.FrozenMin))
	m.frozenMax.Update(uint64GaugeValue(stats.FrozenMax))
	m.frozenHas.Update(boolGaugeValue(stats.HasFrozen))
	m.blocksFrozen.Update(uint64GaugeValue(stats.BlocksFrozen))
	m.passesCompleted.Update(uint64GaugeValue(stats.PassesCompleted))
	if stats.LastPassAt.IsZero() {
		m.lastPassAt.Update(0)
	} else {
		m.lastPassAt.Update(stats.LastPassAt.Unix())
	}
	m.lastPassDuration.Update(int64(stats.LastPassDuration))
	m.pebbleSizeAfter.Update(uint64GaugeValue(stats.PebbleSizeAfter))
	m.pebbleSizeAfterRows.Update(uint64GaugeValue(stats.PebbleSizeAfterRows))
	m.pebbleSizeAfterComplete.Update(boolGaugeValue(stats.PebbleSizeAfterComplete))
	if stats.PebbleSizeAfterSampledAt.IsZero() {
		m.pebbleSizeAfterSampledAt.Update(0)
	} else {
		m.pebbleSizeAfterSampledAt.Update(stats.PebbleSizeAfterSampledAt.Unix())
	}
	m.v2Coverage.Update(uint64GaugeValue(stats.V2Coverage))
	m.v2Blocks.Update(uint64GaugeValue(stats.V2BlocksCompacted))
	m.v2BacklogBlocks.Update(uint64GaugeValue(stats.V2BacklogBlocks))
	m.v2BacklogSegments.Update(uint64GaugeValue(stats.V2BacklogSegments))
	m.v2LastBatchSegments.Update(uint64GaugeValue(stats.V2LastBatchSegments))
	m.v2LastBatchDuration.Update(int64(stats.V2LastBatchDuration))
	m.v2BudgetExhausted.Update(uint64GaugeValue(stats.V2BudgetExhausted))
	m.txIndexCoverage.Update(uint64GaugeValue(stats.TransactionIndexCoverage))
	m.txIndexPruned.Update(uint64GaugeValue(stats.TransactionIndexPruned))
	m.txIndexArchived.Update(uint64GaugeValue(stats.TransactionIndexRowsArchived))
	m.txIndexRowsPruned.Update(uint64GaugeValue(stats.TransactionIndexRowsPruned))
	m.txIndexDebtBlocks.Update(uint64GaugeValue(stats.TransactionIndexDebtBlocks))
	m.txIndexPruneBlocks.Update(uint64GaugeValue(stats.TransactionIndexBlocksPruned))
	m.txIndexPruneRows.Update(uint64GaugeValue(stats.TransactionIndexRowsPruned))
	m.txIndexPruneDuration.Update(int64(stats.TransactionIndexPruneDuration))
	m.txIndexAdmitted.Update(uint64GaugeValue(stats.TransactionIndexMaintenanceAdmitted))
	m.txIndexDeferred.Update(uint64GaugeValue(stats.TransactionIndexMaintenanceDeferred))
	m.txIndexSyncDeferred.Update(uint64GaugeValue(stats.TransactionIndexSyncDeferred))
	m.v2CatchupDeferred.Update(uint64GaugeValue(stats.V2CatchupDeferred))
	m.v2ResourceDeferred.Update(uint64GaugeValue(stats.V2ResourceDeferred))
	m.v2ErrorBackoffDeferred.Update(uint64GaugeValue(stats.V2ErrorBackoffDeferred))
	m.v2SourcePrunedDeferred.Update(uint64GaugeValue(stats.V2SourcePrunedDeferred))
	m.v2Errors.Update(uint64GaugeValue(stats.V2Errors))
	m.txIndexCatchupDeferred.Update(uint64GaugeValue(stats.TransactionIndexCatchupDeferred))
	m.txIndexResourceDeferred.Update(uint64GaugeValue(stats.TransactionIndexResourceDeferred))
	m.txIndexErrorDeferred.Update(uint64GaugeValue(stats.TransactionIndexErrorBackoffDeferred))
	m.txIndexErrors.Update(uint64GaugeValue(stats.TransactionIndexErrors))
	m.blockExpiryTail.Update(uint64GaugeValue(stats.BlockExpiryTail))
	m.blockExpiryBlocksExpired.Update(uint64GaugeValue(stats.BlockExpiryBlocksExpired))
	m.blockExpirySegmentsRemoved.Update(uint64GaugeValue(stats.BlockExpirySegmentsRemoved))
	m.blockExpiryDirectHotExpired.Update(uint64GaugeValue(stats.BlockExpiryDirectHotExpired))
	m.blockExpiryErrors.Update(uint64GaugeValue(stats.BlockExpiryErrors))
}

func boolGaugeValue(v bool) int64 {
	if v {
		return 1
	}
	return 0
}

func uint64GaugeValue(v uint64) int64 {
	const maxInt64GaugeValue = uint64(1<<63 - 1)
	if v > maxInt64GaugeValue {
		return int64(maxInt64GaugeValue)
	}
	return int64(v)
}

// Runner is the freezer's Lifecycle service. Construct with New, register
// the returned value with the node, and the loop fires on its own timer
// until Stop returns.
type Runner struct {
	chain   ChainSource
	freezer FreezerStore
	cfg     Config
	metrics runnerMetrics

	wake chan struct{}
	quit chan struct{}
	done chan struct{}
	once sync.Once

	hookMu       sync.Mutex
	advanceHooks []func()

	// stats fields are atomics so Snapshot is lock-free against the running
	// goroutine.
	blocksFrozen                  atomic.Uint64
	lastPassFrom                  atomic.Uint64
	lastPassTo                    atomic.Uint64
	passesCompleted               atomic.Uint64
	lastPassUnixNano              atomic.Int64
	lastPassDuration              atomic.Int64 // nanoseconds
	pebbleSizeSample              atomic.Pointer[hotBlockSizeSample]
	v2BlocksCompacted             atomic.Uint64
	v2LastBatchSegments           atomic.Uint64
	v2LastBatchDuration           atomic.Int64
	v2BudgetExhausted             atomic.Uint64
	lastV2Promotion               atomic.Int64
	txIndexRowsArchived           atomic.Uint64
	txIndexRowsPruned             atomic.Uint64
	txIndexBlocksPruned           atomic.Uint64
	txIndexPruneDuration          atomic.Int64
	txIndexMaintenanceAdmitted    atomic.Uint64
	txIndexMaintenanceDeferred    atomic.Uint64
	txIndexSyncDeferred           atomic.Uint64
	v2CatchupDeferred             atomic.Uint64
	v2ResourceDeferred            atomic.Uint64
	v2ErrorBackoffDeferred        atomic.Uint64
	v2SourcePrunedDeferred        atomic.Uint64
	v2SourcePrunedWarned          atomic.Bool
	v2Errors                      atomic.Uint64
	directV2RetryAt               atomic.Int64
	directV2RetryMu               sync.Mutex // hint and its observation gauges only
	txIndexCatchupDeferred        atomic.Uint64
	txIndexResourceDeferred       atomic.Uint64
	txIndexErrorBackoffDeferred   atomic.Uint64
	txIndexErrors                 atomic.Uint64
	blockExpiryTail               atomic.Uint64
	blockExpiryBlocksExpired      atomic.Uint64
	blockExpirySegmentsRemoved    atomic.Uint64
	blockExpiryDirectHotExpired   atomic.Uint64
	blockExpiryErrors             atomic.Uint64
	v2ExpiryReconcilePending      atomic.Bool
	preservedNonCanonicalSR       atomic.Bool
	v2ExpiryReconcileMu           sync.Mutex
	v2ExpiryReconciledValid       bool
	v2ExpiryReconciledV2Tail      uint64
	v2ExpiryReconciledTxTail      uint64
	v2ExpiryReconciledTxCov       uint64
	syncedExpiryStageValid        bool
	syncedExpiryStageBlock        uint64
	syncedExpiryStageHash         tcommon.Hash
	lastV2CatchupMaintenance      atomic.Int64
	lastTxIndexCatchupMaintenance atomic.Int64
	lastV2MaintenanceError        atomic.Int64
	lastTxIndexMaintenanceError   atomic.Int64
	txIndexBudget                 transactionIndexBudget
	txIndexMu                     sync.Mutex
	// workMu serializes all public maintenance entrypoints before shared-gate
	// admission, including while a direct V2 job cooperatively yields its lease.
	// One Runner owns each underlying freezer instance.
	workMu    sync.Mutex
	startedAt time.Time

	// pauseCtx wraps the quit channel for callers that prefer a Context
	// API. Sealed only when Stop is called.
	pauseCtx    context.Context
	pauseCancel context.CancelFunc
}

// New constructs a Runner against the supplied chain source and freezer
// store. The Config is shallow-copied and zero fields are defaulted; the
// caller's struct stays untouched. Exactly one Runner must own each underlying
// freezer instance. All public maintenance entrypoints serialize with workMu
// before shared-gate admission, including explicit concurrent callers.
//
// Returns a nil runner when freezer == nil — callers (cmd/gtron) use this
// to skip Lifecycle registration when the freezer is disabled at the CLI
// level. Production wiring: if cfg.Enabled == false, cmd/gtron simply
// doesn't open a freezer and never calls New.
func New(chain ChainSource, fz FreezerStore, cfg Config) *Runner {
	if fz == nil {
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	cfg = cfg.applyDefaults()
	r := &Runner{
		chain:       chain,
		freezer:     fz,
		cfg:         cfg,
		metrics:     newRunnerMetrics(cfg.MetricsNamespace),
		wake:        make(chan struct{}, 1),
		quit:        make(chan struct{}),
		done:        make(chan struct{}),
		pauseCtx:    ctx,
		pauseCancel: cancel,
		startedAt:   time.Now(),
	}
	r.updateMetrics()
	return r
}

// Start implements node.Lifecycle. Launches the freezing goroutine. If
// the runner is disabled (cfg.Enabled == false), it still takes the
// Lifecycle slot — Stop completes immediately and Snapshot reports zero
// counters — so an operator can disable freezing without rebuilding
// gtron's wiring graph.
func (r *Runner) Start() error {
	if !r.cfg.Enabled {
		log.Info("Freezer runner disabled")
		close(r.done)
		r.pauseCancel()
		return nil
	}
	go r.loop()
	log.Info("Freezer runner started",
		"interval", gtronlog.Duration(r.cfg.Interval),
		"margin", r.cfg.MarginBlocks,
		"batch", r.cfg.BatchBlocks,
		"directV2", r.cfg.DirectV2,
		"externalLogs", r.cfg.ExternalizeV2ReceiptLogs)
	log.Debug("Freezer runner details",
		"catchupMaintenanceInterval", gtronlog.Duration(r.cfg.CatchupMaintenanceInterval),
		"v2CatchupTimeBudget", gtronlog.Duration(r.cfg.V2CatchupTimeBudget),
		"v2CatchupMaxSegments", r.cfg.V2CatchupMaxSegments,
		"heavyMaintenanceStartupDelay", gtronlog.Duration(r.cfg.HeavyMaintenanceStartupDelay),
		"heavyMaintenanceErrorBackoff", gtronlog.Duration(r.cfg.HeavyMaintenanceErrorBackoff),
		"sharedHeavyWorkGate", r.cfg.HeavyWorkGate != nil)
	return nil
}

// Stop implements node.Lifecycle. It signals the loop to stop at the next
// crash-safe boundary and joins the goroutine before callers close either
// database. Idempotent: safe to call from multiple goroutines / multiple times.
func (r *Runner) Stop() error {
	if r == nil {
		return nil
	}
	r.BeginStop()
	<-r.done
	r.workMu.Lock()
	r.workMu.Unlock()
	log.Info("Freezer runner stopped",
		"blocksFrozen", r.blocksFrozen.Load(),
		"passes", r.passesCompleted.Load())
	return nil
}

// BeginStop signals cancellation without waiting for the runner goroutine.
// Shutdown coordinators use it before draining other services so the freezer
// can roll back or reach its next durable boundary concurrently. Stop must
// still be called before closing either database.
func (r *Runner) BeginStop() {
	if r == nil {
		return
	}
	r.once.Do(func() {
		close(r.quit)
		r.pauseCancel()
		r.clearDirectV2Retry()
	})
}

func (r *Runner) checkStopping() error {
	if r == nil || r.pauseCtx == nil {
		return nil
	}
	if r.pauseCtx.Err() != nil {
		return errRunnerStopping
	}
	return nil
}

// RequestPass schedules one freezer pass without waiting for it. Requests
// coalesce while a pass is pending, so sync completion can wake the freezer
// without creating an unbounded queue during catch-up.
func (r *Runner) RequestPass() {
	if r == nil {
		return
	}
	select {
	case <-r.quit:
		return
	default:
	}
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// AddChainFreezerAdvanceHook registers a callback that runs after a pass
// advances or repairs the hash-bound ChainFreezer stage. Hooks run without
// runner locks held and must return promptly.
func (r *Runner) AddChainFreezerAdvanceHook(hook func()) {
	if r == nil || hook == nil {
		return
	}
	r.hookMu.Lock()
	r.advanceHooks = append(r.advanceHooks, hook)
	r.hookMu.Unlock()
}

func (r *Runner) notifyChainFreezerAdvance() {
	r.hookMu.Lock()
	hooks := append([]func(){}, r.advanceHooks...)
	r.hookMu.Unlock()
	for _, hook := range hooks {
		hook()
	}
}

// Snapshot returns a thread-safe copy of the runner's current counters.
// Safe to call from any goroutine — every field is read from an atomic.
func (r *Runner) Snapshot() Stats {
	return r.snapshot()
}

func (r *Runner) snapshot() Stats {
	stats := Stats{
		BlocksFrozen:                         r.blocksFrozen.Load(),
		PassesCompleted:                      r.passesCompleted.Load(),
		LastPassDuration:                     time.Duration(r.lastPassDuration.Load()),
		V2BlocksCompacted:                    r.v2BlocksCompacted.Load(),
		V2LastBatchSegments:                  r.v2LastBatchSegments.Load(),
		V2LastBatchDuration:                  time.Duration(r.v2LastBatchDuration.Load()),
		V2BudgetExhausted:                    r.v2BudgetExhausted.Load(),
		TransactionIndexRowsArchived:         r.txIndexRowsArchived.Load(),
		TransactionIndexRowsPruned:           r.txIndexRowsPruned.Load(),
		TransactionIndexBlocksPruned:         r.txIndexBlocksPruned.Load(),
		TransactionIndexPruneDuration:        time.Duration(r.txIndexPruneDuration.Load()),
		TransactionIndexMaintenanceAdmitted:  r.txIndexMaintenanceAdmitted.Load(),
		TransactionIndexMaintenanceDeferred:  r.txIndexMaintenanceDeferred.Load(),
		TransactionIndexSyncDeferred:         r.txIndexSyncDeferred.Load(),
		V2CatchupDeferred:                    r.v2CatchupDeferred.Load(),
		V2ResourceDeferred:                   r.v2ResourceDeferred.Load(),
		V2ErrorBackoffDeferred:               r.v2ErrorBackoffDeferred.Load(),
		V2SourcePrunedDeferred:               r.v2SourcePrunedDeferred.Load(),
		V2Errors:                             r.v2Errors.Load(),
		TransactionIndexCatchupDeferred:      r.txIndexCatchupDeferred.Load(),
		TransactionIndexResourceDeferred:     r.txIndexResourceDeferred.Load(),
		TransactionIndexErrorBackoffDeferred: r.txIndexErrorBackoffDeferred.Load(),
		TransactionIndexErrors:               r.txIndexErrors.Load(),
		BlockExpiryTail:                      max(r.blockExpiryTail.Load(), r.blockExpiryFloor()),
		BlockExpiryBlocksExpired:             r.blockExpiryBlocksExpired.Load(),
		BlockExpirySegmentsRemoved:           r.blockExpirySegmentsRemoved.Load(),
		BlockExpiryDirectHotExpired:          r.blockExpiryDirectHotExpired.Load(),
		BlockExpiryErrors:                    r.blockExpiryErrors.Load(),
	}
	if sample := r.pebbleSizeSample.Load(); sample != nil {
		stats.PebbleSizeAfter = sample.bytes
		stats.PebbleSizeAfterRows = sample.rows
		stats.PebbleSizeAfterComplete = sample.complete
		stats.PebbleSizeAfterSampledAt = sample.sampledAt
	}
	if t := r.lastPassUnixNano.Load(); t > 0 {
		stats.LastPassAt = time.Unix(0, t)
	}
	if compactor, ok := r.freezer.(V2Compactor); ok {
		stats.V2Coverage = compactor.V2Coverage()
		directAppender, direct := r.freezer.(V2DirectAppender)
		direct = direct && r.cfg.V2Enabled && r.cfg.DirectV2 && directAppender.CanAppendV2Direct(stats.V2Coverage)
		if direct && r.chain != nil {
			solid := r.chain.LatestSolidifiedBlockNum()
			if solid > 0 && uint64(solid) >= r.cfg.MarginBlocks {
				targetExclusive := uint64(solid) - r.cfg.MarginBlocks + 1
				if finish, ok, err := r.verifiedFinishStageBlock(); err == nil && ok && finish+1 < targetExclusive {
					targetExclusive = finish + 1
				}
				target := targetExclusive / r.cfg.V2SegmentBlocks * r.cfg.V2SegmentBlocks
				if target > stats.V2Coverage {
					stats.V2BacklogBlocks = target - stats.V2Coverage
					stats.V2BacklogSegments = stats.V2BacklogBlocks / r.cfg.V2SegmentBlocks
				}
			}
		} else if count, err := r.freezer.AncientCount(rawdbAncientBlocks); err == nil {
			target := count / r.cfg.V2SegmentBlocks * r.cfg.V2SegmentBlocks
			if target > stats.V2Coverage {
				stats.V2BacklogBlocks = target - stats.V2Coverage
				stats.V2BacklogSegments = stats.V2BacklogBlocks / r.cfg.V2SegmentBlocks
			}
		}
	}
	if compactor, ok := r.freezer.(TransactionIndexCompactor); ok {
		stats.TransactionIndexCoverage = compactor.TransactionIndexCoverage()
	}
	if r.chain != nil {
		if progress, ok, err := rawdb.ReadStageProgress(r.chain.DB(), rawdb.StageFreezerTxIndexPrune); err == nil && ok {
			stats.TransactionIndexPruned = progress
		}
	}
	if r.cfg.TransactionIndexEnabled && stats.V2Coverage > stats.TransactionIndexPruned {
		stats.TransactionIndexDebtBlocks = stats.V2Coverage - stats.TransactionIndexPruned
	}
	// FrozenMin / FrozenMax come straight from the ancient store so the
	// caller always sees the canonical position even if a concurrent
	// pass is appending. Mismatches across the three tables would be
	// caught by AncientCount returning errors (handled lazily here).
	count, err := r.freezer.AncientCount(rawdbAncientBlocks)
	if err == nil && count > 0 {
		var tail uint64
		if expiry, ok := r.freezer.(BlockExpiryStore); ok {
			if t, tailErr := expiry.Tail(); tailErr == nil {
				tail = t
			}
		}
		if count > tail {
			stats.HasFrozen = true
			stats.FrozenMin = tail
			stats.FrozenMax = count - 1
		}
	}
	return stats
}

type heavyMaintenanceKind uint8

const (
	heavyMaintenanceV2 heavyMaintenanceKind = iota + 1
	heavyMaintenanceTxIndex
)

type heavyMaintenanceDeferral uint8

const (
	heavyMaintenanceDeferredCatchup heavyMaintenanceDeferral = iota + 1
	heavyMaintenanceDeferredResource
	heavyMaintenanceDeferredErrorBackoff
)

type heavyMaintenanceLease struct {
	ctx     context.Context
	release func()
}

func (l *heavyMaintenanceLease) Close() {
	if l != nil && l.release != nil {
		l.release()
	}
}

func (r *Runner) beginHeavyMaintenance(kind heavyMaintenanceKind, lastCatchup, lastError *atomic.Int64) (*heavyMaintenanceLease, bool) {
	if r == nil {
		return nil, false
	}
	now := time.Now()
	if r.cfg.HeavyMaintenanceErrorBackoff > 0 {
		if failedAt := lastError.Load(); failedAt > 0 && now.Sub(time.Unix(0, failedAt)) < r.cfg.HeavyMaintenanceErrorBackoff {
			r.recordHeavyMaintenanceDeferred(kind, heavyMaintenanceDeferredErrorBackoff)
			return nil, false
		}
	}
	if r.cfg.HeavyMaintenanceStartupDelay > 0 && now.Sub(r.startedAt) < r.cfg.HeavyMaintenanceStartupDelay {
		r.recordHeavyMaintenanceDeferred(kind, heavyMaintenanceDeferredCatchup)
		return nil, false
	}
	active := r.cfg.SyncActive != nil && r.cfg.SyncActive()
	if active && r.cfg.CatchupMaintenanceInterval > 0 {
		if last := lastCatchup.Load(); last > 0 && now.Sub(time.Unix(0, last)) < r.cfg.CatchupMaintenanceInterval {
			r.recordHeavyMaintenanceDeferred(kind, heavyMaintenanceDeferredCatchup)
			return nil, false
		}
	}
	owner := maintenance.HeavyWorkTransactionIndex
	if kind == heavyMaintenanceV2 {
		owner = maintenance.HeavyWorkDirectV2
	}
	var releaseGate func()
	var ok bool
	healthyAtRelease := false
	useAdaptiveIdleTxIndexCooldown := kind == heavyMaintenanceTxIndex && !active && r.cfg.TransactionIndexLoadProbe != nil
	if useAdaptiveIdleTxIndexCooldown {
		policy := func(held, defaultCooldown time.Duration) time.Duration {
			if healthyAtRelease {
				if defaultCooldown == 0 {
					return 0
				}
				return min(defaultCooldown, min(transactionIndexRecovery, held))
			}
			return defaultCooldown
		}
		releaseGate, ok = r.cfg.HeavyWorkGate.TryAcquireWithReleaseCooldown(policy, owner)
	} else {
		releaseGate, ok = r.cfg.HeavyWorkGate.TryAcquireNamed(owner)
	}
	if !ok {
		r.recordHeavyMaintenanceDeferred(kind, heavyMaintenanceDeferredResource)
		return nil, false
	}
	// Recheck after admission so a sync transition cannot consume an old
	// catch-up token while this task waited behind another maintenance stage.
	now = time.Now()
	active = r.cfg.SyncActive != nil && r.cfg.SyncActive()
	if active && r.cfg.CatchupMaintenanceInterval > 0 {
		if last := lastCatchup.Load(); last > 0 && now.Sub(time.Unix(0, last)) < r.cfg.CatchupMaintenanceInterval {
			releaseGate()
			r.recordHeavyMaintenanceDeferred(kind, heavyMaintenanceDeferredCatchup)
			return nil, false
		}
		lastCatchup.Store(now.UnixNano())
	}

	ctx := r.pauseCtx
	stopWatch := func() {}
	// A task explicitly admitted from the catch-up budget may finish its one
	// bounded transaction. A task which began while idle is canceled if peer
	// discovery turns sync on underneath it.
	if !active && r.cfg.SyncActive != nil {
		ctx, stopWatch = r.contextWithSyncActiveCancellation()
	}
	if kind == heavyMaintenanceTxIndex {
		r.txIndexMaintenanceAdmitted.Add(1)
		r.updateMetrics()
	}
	var releaseOnce sync.Once
	return &heavyMaintenanceLease{
		ctx: ctx,
		release: func() {
			releaseOnce.Do(func() {
				stopWatch()
				if useAdaptiveIdleTxIndexCooldown && (lastError == nil || lastError.Load() == 0) {
					completed := r.txIndexBudget.now()
					p := r.cfg.TransactionIndexLoadProbe()
					r.txIndexBudget.mu.Lock()
					healthyAtRelease = r.txIndexBudget.healthy(p, completed)
					r.txIndexBudget.mu.Unlock()
				}
				releaseGate()
			})
		},
	}, true
}

func (r *Runner) recordHeavyMaintenanceDeferred(kind heavyMaintenanceKind, reason heavyMaintenanceDeferral) {
	if r == nil {
		return
	}
	switch kind {
	case heavyMaintenanceV2:
		switch reason {
		case heavyMaintenanceDeferredResource:
			r.v2ResourceDeferred.Add(1)
		case heavyMaintenanceDeferredErrorBackoff:
			r.v2ErrorBackoffDeferred.Add(1)
		default:
			r.v2CatchupDeferred.Add(1)
		}
	case heavyMaintenanceTxIndex:
		r.txIndexMaintenanceDeferred.Add(1)
		switch reason {
		case heavyMaintenanceDeferredResource:
			r.txIndexResourceDeferred.Add(1)
		case heavyMaintenanceDeferredErrorBackoff:
			r.txIndexErrorBackoffDeferred.Add(1)
		default:
			r.txIndexCatchupDeferred.Add(1)
		}
	}
	r.updateMetrics()
}

func (r *Runner) recordTransactionIndexSyncDeferred() {
	if r == nil {
		return
	}
	r.txIndexSyncDeferred.Add(1)
	r.updateMetrics()
}

func (r *Runner) contextWithSyncActiveCancellation() (context.Context, func()) {
	if r == nil {
		return context.Background(), func() {}
	}
	if r.cfg.SyncActive == nil {
		return r.pauseCtx, func() {}
	}
	ctx, cancel := context.WithCancelCause(r.pauseCtx)
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		if r.cfg.SyncActive() {
			cancel(errHeavyMaintenanceDeferred)
			return
		}
		ticker := time.NewTicker(heavyMaintenancePollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if r.cfg.SyncActive() {
					cancel(errHeavyMaintenanceDeferred)
					return
				}
			case <-stop:
				return
			case <-ctx.Done():
				return
			}
		}
	}()
	var stopOnce sync.Once
	return ctx, func() {
		stopOnce.Do(func() { close(stop) })
		<-done
		cancel(nil)
	}
}

func syncActivationDeferred(ctx context.Context, err error) bool {
	return errors.Is(err, context.Canceled) && errors.Is(context.Cause(ctx), errHeavyMaintenanceDeferred)
}

// MaintainTransactionIndexOnce performs one bounded, crash-resumable action:
// prune one published quantum, merge one balanced run pair, or publish and
// prune one newly V2-covered quantum. Publication always precedes hot-row
// deletion, whose durable stage advances only after the deletes complete.
func (r *Runner) MaintainTransactionIndexOnce() (bool, error) {
	return r.maintainTransactionIndex(1, 0)
}

// maintainTransactionIndexScheduled runs scheduled background transaction-index
// maintenance. During active sync it keeps the same single-quantum contract as
// MaintainTransactionIndexOnce; while idle it may merge multiple balanced tail
// run pairs under one admitted lease up to the configured count/time budget,
// yielding immediately if sync resumes, shutdown starts, or cold-history work
// contends for the shared heavy-work gate.
func (r *Runner) maintainTransactionIndexScheduled() (bool, error) {
	return r.maintainTransactionIndex(r.cfg.TransactionIndexIdleCompactMaxMerges, r.cfg.TransactionIndexIdleCompactTimeBudget)
}

func (r *Runner) maintainTransactionIndex(maxIdleTailMerges int, idleTailBudget time.Duration) (bool, error) {
	if !r.workMu.TryLock() {
		return false, nil
	}
	defer r.workMu.Unlock()
	// The lifecycle and explicit callers can request maintenance together.
	// Keep both scratch ownership and budget accounting single-writer even
	// when a test/tool has not configured the shared heavy-work gate.
	if !r.txIndexMu.TryLock() {
		return false, nil
	}
	defer r.txIndexMu.Unlock()
	if err := r.checkStopping(); err != nil {
		return false, err
	}
	if !r.cfg.Enabled || !r.cfg.V2Enabled || !r.cfg.TransactionIndexEnabled {
		r.resetTransactionIndexBudget()
		return false, nil
	}
	var lease *heavyMaintenanceLease
	var ok bool
	if r.cfg.TransactionIndexLoadProbe != nil && r.cfg.SyncActive != nil && r.cfg.SyncActive() {
		lease, ok = r.beginTransactionIndexBudget()
	} else {
		r.resetTransactionIndexBudget()
		lease, ok = r.beginHeavyMaintenance(heavyMaintenanceTxIndex, &r.lastTxIndexCatchupMaintenance, &r.lastTxIndexMaintenanceError)
	}
	if !ok {
		return false, nil
	}
	defer lease.Close()
	changed, err := r.maintainTransactionIndexContext(lease.ctx, maxIdleTailMerges, idleTailBudget)
	if errors.Is(err, context.Canceled) && errors.Is(context.Cause(lease.ctx), errHeavyMaintenanceDeferred) {
		// Admission already succeeded; a later sync transition is an interrupted
		// admitted attempt, not a second pre-admission deferral. Keep the two
		// populations mutually exclusive for scheduler diagnostics. Preserve a
		// successful immutable publication even when its same-lease hot prune was
		// canceled; the next pass will repay that retryable debt first.
		r.recordTransactionIndexSyncDeferred()
		return changed, nil
	}
	if err != nil {
		r.lastTxIndexMaintenanceError.Store(time.Now().UnixNano())
		r.txIndexErrors.Add(1)
		r.updateMetrics()
	} else {
		r.lastTxIndexMaintenanceError.Store(0)
		if changed {
			r.logTransactionIndexProgress(lease.ctx)
		}
	}
	return changed, err
}

func (r *Runner) maintainTransactionIndexOnceContext(ctx context.Context) (bool, error) {
	return r.maintainTransactionIndexContext(ctx, 1, 0)
}

func (r *Runner) maintainTransactionIndexContext(ctx context.Context, maxIdleTailMerges int, idleTailBudget time.Duration) (bool, error) {
	v2, ok := r.freezer.(V2Compactor)
	if !ok {
		return false, nil
	}
	index, ok := r.freezer.(TransactionIndexCompactor)
	if !ok {
		return false, nil
	}
	coverage := index.TransactionIndexCoverage()
	v2Coverage := v2.V2Coverage()
	if coverage > v2Coverage {
		return false, fmt.Errorf("freezer: transaction index coverage %d exceeds V2 coverage %d", coverage, v2Coverage)
	}
	pruned, initialized, err := r.transactionIndexPruneProgress(coverage)
	if err != nil || !initialized {
		return false, err
	}
	if pruned > coverage {
		return false, fmt.Errorf("freezer: transaction index prune progress %d exceeds coverage %d", pruned, coverage)
	}
	if pruned < coverage {
		return r.pruneTransactionIndexDebtContext(ctx, coverage)
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	syncActive := r.cfg.SyncActive != nil && r.cfg.SyncActive()
	if bounded, _ := ctx.Value(transactionIndexBoundedContextKey{}).(bool); bounded {
		syncActive = true
	}
	if !syncActive && !r.blockExpiryEnabled() {
		// Active maintenance tokens are reserved for bounded build/prune quanta.
		// Idle production stores expose a context-aware merge so a sync transition
		// cancels the build before manifest publication. Legacy/fake stores without
		// that surface are merged only when no sync callback is configured.
		// Block-expiring modes (full/minimal) keep runs segment-aligned so each
		// expired segment's run unlinks immediately without straddling merges.
		if err := ctx.Err(); err != nil {
			return false, err
		}
		syncActive = r.cfg.SyncActive != nil && r.cfg.SyncActive()
		if !syncActive {
			changed, err := r.compactTransactionIndexTailIdleBatchContext(ctx, index, coverage, v2Coverage, maxIdleTailMerges, idleTailBudget)
			if err != nil || changed {
				return changed, err
			}
		}
	}
	if coverage >= v2Coverage {
		if syncActive && !r.blockExpiryEnabled() {
			started := time.Now()
			if statsCompactor, ok := r.freezer.(transactionIndexStatsCompactor); ok {
				if bc, ok := r.freezer.(transactionIndexBoundedCompactor); ok && bc.HasBoundedTransactionIndexCompaction(busyTransactionIndexCompactMaxRows) {
					stats, err := statsCompactor.CompactTransactionIndexBoundedWithStatsContext(ctx, busyTransactionIndexCompactMaxRows)
					if err != nil {
						return false, err
					}
					elapsed := time.Since(started).Round(time.Millisecond)
					if stats.Merged {
						logTransactionIndexDetail(ctx, "Bounded-merged tx-index pair",
							"from", stats.StartBlock,
							"to", stats.EndBlock,
							"blocks", stats.EndBlock-stats.StartBlock,
							"rows", stats.Rows,
							"size", gtronlog.Bytes(stats.FileBytes),
							"remainingRuns", stats.RemainingRuns,
							"elapsed", gtronlog.Duration(elapsed))
						return true, nil
					}
					if stats.CleanedFiles > 0 {
						logTransactionIndexDetail(ctx, "Cleaned orphan tx-index runs",
							"files", stats.CleanedFiles,
							"elapsed", gtronlog.Duration(elapsed))
						return true, nil
					}
				}
			} else if bc, ok := r.freezer.(transactionIndexBoundedCompactor); ok {
				merged, err := bc.CompactTransactionIndexBoundedContext(ctx, busyTransactionIndexCompactMaxRows)
				if err != nil {
					return false, err
				}
				if merged {
					logTransactionIndexDetail(ctx, "Bounded-merged tx-index pair",
						"coverage", coverage,
						"v2Coverage", v2Coverage,
						"elapsed", gtronlog.Duration(time.Since(started)))
					return true, nil
				}
			}
		}
		return false, nil
	}
	target := r.transactionIndexMaintenanceEnd(coverage, v2Coverage)
	// Repay the hot-row debt created by this immutable publication under the
	// same admitted lease. If deletion or its final stage sync fails, coverage
	// remains readable from the immutable run and the unchanged prune cursor
	// makes the next pass retry the idempotent deletes.
	return r.buildAndPruneTransactionIndexContext(ctx, target)
}

func (r *Runner) compactTransactionIndexTailIdleBatchContext(
	ctx context.Context,
	index TransactionIndexCompactor,
	coverage, v2Coverage uint64,
	maxMerges int,
	timeBudget time.Duration,
) (bool, error) {
	if maxMerges < 1 {
		maxMerges = 1
	}
	batchStarted := time.Now()
	statsCompactor, hasStatsCompactor := r.freezer.(transactionIndexStatsCompactor)
	ctxCompactor, hasCtxCompactor := r.freezer.(transactionIndexContextCompactor)

	var (
		merges             int
		totalCleaned       int
		totalBlocks        uint64
		totalRows          uint64
		totalBytes         uint64
		lastStats          rawdbfreezer.TransactionIndexCompactStats
		singleMergeElapsed time.Duration
		hasStats           bool
		stopReason         = "exhausted"
	)

	logCompleted := func(reason string) {
		if merges == 1 {
			if hasStats {
				fields := []any{
					"from", lastStats.StartBlock,
					"to", lastStats.EndBlock,
					"blocks", lastStats.EndBlock - lastStats.StartBlock,
					"rows", lastStats.Rows,
					"size", gtronlog.Bytes(lastStats.FileBytes),
					"remainingRuns", lastStats.RemainingRuns,
				}
				if totalCleaned > 0 {
					fields = append(fields, "cleanedFiles", totalCleaned)
				}
				fields = append(fields, "elapsed", gtronlog.Duration(singleMergeElapsed))
				log.Info("Merged tx-index tail", fields...)
			} else {
				log.Info("Merged tx-index tail",
					"coverage", coverage,
					"v2Coverage", v2Coverage,
					"elapsed", gtronlog.Duration(singleMergeElapsed))
			}
			return
		}
		if merges > 1 {
			batchElapsed := time.Since(batchStarted)
			if hasStats {
				fields := []any{
					"merges", merges,
					"blocks", totalBlocks,
					"rows", totalRows,
					"size", gtronlog.Bytes(totalBytes),
					"remainingRuns", lastStats.RemainingRuns,
					"lastFrom", lastStats.StartBlock,
					"lastTo", lastStats.EndBlock,
					"stopReason", reason,
				}
				if totalCleaned > 0 {
					fields = append(fields, "cleanedFiles", totalCleaned)
				}
				fields = append(fields, "elapsed", gtronlog.Duration(batchElapsed))
				log.Info("Merged tx-index tail batch", fields...)
			} else {
				log.Info("Merged tx-index tail batch",
					"merges", merges,
					"coverage", coverage,
					"v2Coverage", v2Coverage,
					"stopReason", reason,
					"elapsed", gtronlog.Duration(batchElapsed))
			}
			return
		}
		if totalCleaned > 0 {
			log.Info("Cleaned orphan tx-index runs",
				"files", totalCleaned,
				"elapsed", gtronlog.Duration(time.Since(batchStarted)))
		}
	}

	for merges < maxMerges {
		if merges > 0 {
			if r.checkStopping() != nil || ctx.Err() != nil {
				stopReason = "canceled"
				break
			}
			if r.cfg.SyncActive != nil && r.cfg.SyncActive() {
				stopReason = "sync-active"
				break
			}
			if r.cfg.HeavyWorkGate != nil && r.cfg.HeavyWorkGate.HistoryContended(directV2HistoryFresh) {
				stopReason = "history-contended"
				break
			}
			if timeBudget > 0 && time.Since(batchStarted) >= timeBudget {
				stopReason = "budget"
				break
			}
		}

		stepStarted := time.Now()
		if hasStatsCompactor {
			stats, err := statsCompactor.CompactTransactionIndexTailWithStatsContext(ctx)
			if err != nil {
				if merges > 0 || totalCleaned > 0 {
					reason := "error"
					if errors.Is(err, context.Canceled) {
						reason = "canceled"
					}
					logCompleted(reason)
					return true, err
				}
				return false, err
			}
			stepElapsed := time.Since(stepStarted).Round(time.Millisecond)
			totalCleaned += stats.CleanedFiles
			if !stats.Merged {
				stopReason = "exhausted"
				break
			}
			merges++
			hasStats = true
			lastStats = stats
			singleMergeElapsed = stepElapsed
			totalBlocks += stats.EndBlock - stats.StartBlock
			totalRows += stats.Rows
			totalBytes += stats.FileBytes
			if maxMerges > 1 {
				log.Debug("Merged tx-index tail step",
					"step", merges,
					"from", stats.StartBlock,
					"to", stats.EndBlock,
					"blocks", stats.EndBlock-stats.StartBlock,
					"rows", stats.Rows,
					"size", gtronlog.Bytes(stats.FileBytes),
					"remainingRuns", stats.RemainingRuns,
					"elapsed", gtronlog.Duration(stepElapsed))
			}
			continue
		}

		var merged bool
		var err error
		if hasCtxCompactor {
			merged, err = ctxCompactor.CompactTransactionIndexTailContext(ctx)
		} else if r.cfg.SyncActive == nil {
			merged, err = index.CompactTransactionIndexTail()
		}
		if err != nil {
			if merges > 0 {
				reason := "error"
				if errors.Is(err, context.Canceled) {
					reason = "canceled"
				}
				logCompleted(reason)
				return true, err
			}
			return false, err
		}
		if !merged {
			stopReason = "exhausted"
			break
		}
		merges++
		singleMergeElapsed = time.Since(stepStarted).Round(time.Millisecond)
	}

	if merges == maxMerges && stopReason == "exhausted" && maxMerges > 1 {
		stopReason = "max-merges"
	}
	if merges == 0 && totalCleaned == 0 {
		return false, nil
	}
	logCompleted(stopReason)
	return true, nil
}

func (r *Runner) transactionIndexMaintenanceEnd(start, limit uint64) uint64 {
	if start >= limit {
		return limit
	}
	segmentBlocks := r.cfg.V2SegmentBlocks
	if segmentBlocks == 0 {
		segmentBlocks = defaultV2SegmentBlocks
	}
	// Split every V2 segment into a power-of-two count of balanced chunks. Chunk
	// sizes differ by at most one block, so even prime/custom segment sizes keep
	// the sync quantum near 8192 instead of degenerating to one-block work, and
	// the generation compactor can retain its binary-counter layout.
	needed := uint64(1) + (segmentBlocks-1)/transactionIndexMaintenanceBlocks
	chunks := uint64(1) << bits.Len64(needed-1)
	base := segmentBlocks / chunks
	extra := segmentBlocks % chunks
	offset := start % segmentBlocks
	largeSpan := extra * (base + 1)
	var nextOffset uint64
	if offset < largeSpan {
		nextOffset = (offset/(base+1) + 1) * (base + 1)
	} else {
		nextOffset = largeSpan + ((offset-largeSpan)/base+1)*base
	}
	segmentStart := start - offset
	end := segmentStart + nextOffset
	if end < start || end > limit {
		return limit
	}
	return end
}

func (r *Runner) transactionIndexPruneProgress(coverage uint64) (uint64, bool, error) {
	progress, ok, err := rawdb.ReadStageProgress(r.chain.DB(), rawdb.StageFreezerTxIndexPrune)
	if err != nil {
		return progress, true, err
	}
	floor, err := r.resolveBlockExpiryFloor()
	if err != nil {
		return progress, true, err
	}
	if floor > progress {
		progress = floor
	}
	if ok || coverage == 0 || progress > 0 {
		return progress, true, nil
	}
	// Fresh direct-V2 databases have no legacy pre-pruned state to discover.
	// Starting from zero is idempotent and avoids an unbounded scan of every
	// tx-* row exactly when the first immutable index run is published.
	return 0, true, nil
}

func (r *Runner) iterateTransactionIndexEntriesContext(ctx context.Context, start, end uint64, yield func(rawdbfreezer.TransactionIndexEntry) error) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if yield == nil {
		return 0, errors.New("freezer: nil transaction-index iterator")
	}
	started := time.Now()
	lastProgress := started
	var rows uint64
	for number := start; number < end; number++ {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if err := r.checkStopping(); err != nil {
			return 0, err
		}
		body, err := r.freezer.Ancient(rawdbAncientBlocks, number)
		if err != nil {
			return 0, fmt.Errorf("read ancient body %d for transaction index: %w", number, err)
		}
		if err := coretypes.IterateBlockTransactionHashes(ctx, body, func(ordinal int, hash tcommon.Hash) error {
			if err := r.checkStopping(); err != nil {
				return err
			}
			location, err := rawdb.EncodeTransactionLocation(number, ordinal)
			if err != nil {
				return err
			}
			if err := yield(rawdbfreezer.TransactionIndexEntry{Hash: hash, Location: location}); err != nil {
				return err
			}
			rows++
			return nil
		}); err != nil {
			return 0, fmt.Errorf("iterate ancient body %d for transaction index: %w", number, err)
		}
		if time.Since(lastProgress) >= 30*time.Second {
			log.Info("Streaming transaction index", "from", start, "to", end, "block", number, "rows", rows, "elapsed", gtronlog.Duration(time.Since(started)))
			lastProgress = time.Now()
		}
	}
	return rows, nil
}

func (r *Runner) buildOrRecoverOnlineTransactionIndexRangeContext(ctx context.Context, ancientPath, path string, start, end uint64, prefixBits uint32) (rawdbfreezer.TransactionIndexBuildResult, bool, error) {
	return r.buildOrRecoverOnlineTransactionIndexReplay(ctx, ancientPath, path, start, end, prefixBits, nil)
}

func (r *Runner) buildOrRecoverOnlineTransactionIndexReplay(ctx context.Context, ancientPath, path string, start, end uint64, prefixBits uint32, replay *transactionHashReplay) (rawdbfreezer.TransactionIndexBuildResult, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return rawdbfreezer.TransactionIndexBuildResult{}, false, err
	}
	tempDir := filepath.Join(ancientPath, "tx-index", "etl")
	if _, err := etl.CleanupStaleCollectors(tempDir); err != nil {
		return rawdbfreezer.TransactionIndexBuildResult{}, false, fmt.Errorf("clean transaction-index ETL scratch: %w", err)
	}
	collector, err := etl.NewCollector(etl.Options{TempDir: tempDir, BufferLimit: 32 << 20})
	if err != nil {
		return rawdbfreezer.TransactionIndexBuildResult{}, false, err
	}
	if replay == nil {
		defer collector.Close()
	} else {
		replay.useCollector(collector.TempDir(), collector.Close, start, end)
	}
	rows, err := r.iterateTransactionIndexEntriesContext(ctx, start, end, func(entry rawdbfreezer.TransactionIndexEntry) error {
		return collector.PutEncoded(40, 0, func(key, _ []byte) {
			copy(key[:32], entry.Hash[:])
			binary.BigEndian.PutUint64(key[32:], entry.Location)
		})
	})
	if err != nil {
		return rawdbfreezer.TransactionIndexBuildResult{}, false, err
	}
	var (
		onEntry func(rawdbfreezer.TransactionIndexEntry) error
		onReset func()
	)
	if replay != nil {
		onEntry = func(entry rawdbfreezer.TransactionIndexEntry) error {
			return replay.append(entry.Hash[:])
		}
		onReset = replay.reset
	}
	result, recovered, err := rawdbfreezer.BuildOrRecoverTransactionIndexRun(ctx, path, start, end, prefixBits, collector, onEntry, onReset)
	if err == nil && result.Rows != rows {
		return rawdbfreezer.TransactionIndexBuildResult{}, false, fmt.Errorf("transaction-index build wrote %d rows from %d collected entries", result.Rows, rows)
	}
	if err == nil && replay != nil {
		err = replay.seal(result.Rows)
	}
	return result, recovered, err
}

func (r *Runner) ensureTransactionIndexCoverageContext(ctx context.Context, target uint64) (bool, error) {
	return r.ensureTransactionIndexCoverageReplay(ctx, target, nil)
}

func (r *Runner) ensureTransactionIndexCoverageReplay(ctx context.Context, target uint64, replay *transactionHashReplay) (bool, error) {
	index, ok := r.freezer.(TransactionIndexCompactor)
	if !ok || !r.cfg.TransactionIndexEnabled {
		return false, nil
	}
	coverage := index.TransactionIndexCoverage()
	if coverage >= target {
		return false, nil
	}
	end := r.transactionIndexMaintenanceEnd(coverage, target)
	path, err := index.AncientDatadir()
	if err != nil {
		return false, err
	}
	runPath := rawdbfreezer.TransactionIndexRunPath(path, coverage, end)
	result, recovered, err := r.buildOrRecoverOnlineTransactionIndexReplay(ctx, path, runPath, coverage, end, r.cfg.TransactionIndexPrefixBits, replay)
	if err != nil {
		return false, err
	}
	if err := index.PublishTransactionIndexRun(result); err != nil {
		return false, err
	}
	r.txIndexRowsArchived.Add(result.Rows)
	r.updateMetrics()
	logTransactionIndexDetail(ctx, "Published online tx-index",
		"from", coverage, "to", end, "rows", result.Rows,
		"size", gtronlog.Bytes(result.FileBytes), "recovered", recovered)
	return true, nil
}

func (r *Runner) pruneHotTransactionIndexRangeContext(ctx context.Context, start, end uint64) (uint64, error) {
	return r.pruneHotTransactionIndexRangeReplay(ctx, start, end, nil)
}

func (r *Runner) txIndexPruneProbeWorkers(count int) int {
	if count < txIndexPruneParallelMin {
		return 1
	}
	procs := runtime.GOMAXPROCS(0)
	if procs <= 1 {
		return 1
	}
	if r.cfg.SyncActive != nil && r.cfg.SyncActive() {
		return min(max(procs/4, 2), 6)
	}
	return min(max(procs/2, 2), 8)
}

func isCancellationOnlyErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func (r *Runner) probeHotTransactionIndexWindow(ctx context.Context, snapshotter pointread.Snapshotter, end uint64, hashes [][32]byte, keep []bool) (retErr error) {
	if len(hashes) == 0 {
		return nil
	}
	workers := min(r.txIndexPruneProbeWorkers(len(hashes)), len(hashes))
	var (
		snap pointread.Snapshot
		err  error
	)
	if capSnap, ok := snapshotter.(pointread.CapacitySnapshotter); ok {
		snap, err = capSnap.NewPointReadSnapshotWithCapacity(workers)
	} else {
		snap, err = snapshotter.NewPointReadSnapshot()
	}
	if err != nil {
		return err
	}
	txPrefix := rawdb.TransactionIndexPrefix()
	cursors := make([]pointread.Cursor, 0, workers)
	var wg sync.WaitGroup
	// Always join worker goroutines before closing cursors and snapshot, even
	// on panic, so a short-lived Pebble snapshot can never leak.
	defer func() {
		wg.Wait()
		var closeErr error
		for _, cur := range cursors {
			closeErr = errors.Join(closeErr, cur.Close())
		}
		closeErr = errors.Join(closeErr, snap.Close())
		if closeErr != nil {
			if isCancellationOnlyErr(retErr) && !isCancellationOnlyErr(closeErr) {
				// Never let expected cancellation mask a real cleanup/storage error.
				retErr = closeErr
			} else {
				retErr = errors.Join(retErr, closeErr)
			}
		}
	}()
	for i := 0; i < workers; i++ {
		cur, curErr := pointread.NewCursorWithPurpose(snap, txPrefix, pointread.CursorPurposeTxIndex)
		if curErr != nil {
			return curErr
		}
		cursors = append(cursors, cur)
	}

	probeRange := func(probeCtx context.Context, cur pointread.Cursor, lo, hi int) error {
		for i := lo; i < hi; i++ {
			if i&255 == 0 {
				if err := probeCtx.Err(); err != nil {
					return err
				}
				if err := r.checkStopping(); err != nil {
					return err
				}
			}
			hotBlock, hasHot, hotErr := rawdb.ReadHotTransactionIndexWithCursorStrict(cur, hashes[i][:])
			if hotErr != nil {
				return hotErr
			}
			// Preserve exact parity with the scalar prune path: skip deletion
			// only when a hot row exists at or above the pruned range end.
			keep[i] = hasHot && hotBlock >= end
		}
		return nil
	}

	if workers == 1 {
		return probeRange(ctx, cursors[0], 0, len(hashes))
	}
	probeCtx, cancelProbe := context.WithCancel(ctx)
	defer cancelProbe()
	var (
		errMu    sync.Mutex
		probeErr error
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		// Prefer genuine storage/decode errors over sibling cancellation so
		// sync-activation cancellation never masks a real DB failure.
		if probeErr == nil || (isCancellationOnlyErr(probeErr) && !isCancellationOnlyErr(err)) {
			probeErr = err
		}
		errMu.Unlock()
		cancelProbe()
	}
	chunk := (len(hashes) + workers - 1) / workers
	for w := 0; w < workers; w++ {
		lo := w * chunk
		if lo >= len(hashes) {
			break
		}
		hi := min(lo+chunk, len(hashes))
		cur := cursors[w]
		wg.Add(1)
		go func(cur pointread.Cursor, lo, hi int) {
			defer wg.Done()
			if err := probeRange(probeCtx, cur, lo, hi); err != nil {
				recordErr(err)
			}
		}(cur, lo, hi)
	}
	wg.Wait()
	return probeErr
}

func (r *Runner) pruneHotTransactionIndexRangeReplay(ctx context.Context, start, end uint64, replay *transactionHashReplay) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	batch := r.chain.DB().NewBatchWithSize(txIndexDeleteBatchBytes)
	defer batch.Close()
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
	var deleteKeyBuf [64]byte
	snapshotter, useSnapshot := r.chain.DB().(pointread.Snapshotter)
	var (
		window       [][32]byte
		keep         []bool
		windowSorted = true
	)
	initWindowCap := min(txIndexPruneProbeWindow, 1024)
	if replay != nil && replay.sealed && replay.rows > 0 {
		if replay.rows < uint64(txIndexPruneProbeWindow) {
			initWindowCap = int(replay.rows)
		} else {
			initWindowCap = txIndexPruneProbeWindow
		}
	}
	scalarDeleteHash := func(hash []byte) error {
		if hotBlock, hasHot, hotErr := rawdb.ReadHotTransactionIndexStrict(r.chain.DB(), hash); hotErr != nil {
			return hotErr
		} else if hasHot && hotBlock >= end {
			return nil
		}
		if err := rawdb.DeleteTransactionIndexInto(batch, deleteKeyBuf[:], hash); err != nil {
			return err
		}
		if batch.ValueSize() >= txIndexDeleteBatchBytes {
			return flush()
		}
		return nil
	}
	flushWindow := func() error {
		if len(window) == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.checkStopping(); err != nil {
			return err
		}
		if !windowSorted && len(window) > 1 {
			slices.SortFunc(window, func(a, b [32]byte) int {
				return bytes.Compare(a[:], b[:])
			})
		}
		if cap(keep) < len(window) {
			keep = make([]bool, len(window))
		} else {
			keep = keep[:len(window)]
			clear(keep)
		}
		if err := r.probeHotTransactionIndexWindow(ctx, snapshotter, end, window, keep); err != nil {
			if errors.Is(err, rawdb.ErrPointReadSnapshotsUnsupported) {
				useSnapshot = false
				for i := range window {
					if i&255 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
						if err := r.checkStopping(); err != nil {
							return err
						}
					}
					if err := scalarDeleteHash(window[i][:]); err != nil {
						return err
					}
				}
				window = window[:0]
				windowSorted = true
				return nil
			}
			return err
		}
		for i := range window {
			if i&255 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := r.checkStopping(); err != nil {
					return err
				}
			}
			if keep[i] {
				continue
			}
			if err := rawdb.DeleteTransactionIndexInto(batch, deleteKeyBuf[:], window[i][:]); err != nil {
				return err
			}
			if batch.ValueSize() >= txIndexDeleteBatchBytes {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		window = window[:0]
		windowSorted = true
		return nil
	}
	deleteHash := func(hash []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.checkStopping(); err != nil {
			return err
		}
		if useSnapshot && len(hash) == len([32]byte{}) {
			if window == nil {
				window = make([][32]byte, 0, initWindowCap)
			}
			var h [32]byte
			copy(h[:], hash)
			if len(window) > 0 && bytes.Compare(window[len(window)-1][:], h[:]) > 0 {
				windowSorted = false
			}
			window = append(window, h)
			if len(window) >= txIndexPruneProbeWindow {
				return flushWindow()
			}
			return nil
		}
		return scalarDeleteHash(hash)
	}
	var rows uint64
	var err error
	if replay != nil && replay.sealed {
		if replay.start != start || replay.end != end {
			return 0, errors.New("transaction hash replay: prune range mismatch")
		}
		err = replay.iterate(ctx, deleteHash)
		rows = replay.rows
	} else {
		rows, err = r.iterateTransactionIndexEntriesContext(ctx, start, end, func(entry rawdbfreezer.TransactionIndexEntry) error {
			return deleteHash(entry.Hash[:])
		})
	}
	if err != nil {
		return 0, err
	}
	if err := flushWindow(); err != nil {
		return 0, err
	}
	return rows, flush()
}

func (r *Runner) commitTransactionIndexPrune(end, blocks, rows uint64, started time.Time) error {
	if err := rawdb.WriteStageProgress(r.chain.DB(), rawdb.StageFreezerTxIndexPrune, end); err != nil {
		return err
	}
	if syncer, ok := r.chain.DB().(interface{ SyncKeyValue() error }); ok {
		if err := syncer.SyncKeyValue(); err != nil {
			return err
		}
	}
	r.txIndexRowsPruned.Add(rows)
	r.txIndexBlocksPruned.Add(blocks)
	r.txIndexPruneDuration.Add(int64(time.Since(started)))
	r.updateMetrics()
	return nil
}

// pruneTransactionIndexDebtContext deletes at most one bounded quantum of
// immutable-covered hot tx-* rows. The durable stage advances after every
// quantum, and only after every idempotent delete batch has completed, so an
// interruption simply retries that quantum without exposing a lookup gap.
func (r *Runner) pruneTransactionIndexDebtContext(ctx context.Context, maxEnd uint64) (bool, error) {
	return r.pruneTransactionIndexDebtReplay(ctx, maxEnd, nil)
}

func (r *Runner) pruneTransactionIndexDebtReplay(ctx context.Context, maxEnd uint64, replay *transactionHashReplay) (bool, error) {
	index, ok := r.freezer.(TransactionIndexCompactor)
	if !ok || !r.cfg.TransactionIndexEnabled {
		return false, nil
	}
	coverage := index.TransactionIndexCoverage()
	if coverage > maxEnd {
		coverage = maxEnd
	}
	pruned, initialized, err := r.transactionIndexPruneProgress(coverage)
	if err != nil || !initialized {
		return false, err
	}
	if pruned > coverage {
		return false, fmt.Errorf("freezer: transaction index prune progress %d exceeds eligible coverage %d", pruned, coverage)
	}
	if pruned == coverage {
		return false, nil
	}
	end := r.transactionIndexMaintenanceEnd(pruned, coverage)
	started := time.Now()
	rows, err := r.pruneHotTransactionIndexRangeReplay(ctx, pruned, end, replay)
	if err != nil {
		return false, err
	}
	if err := r.commitTransactionIndexPrune(end, end-pruned, rows, started); err != nil {
		return false, err
	}
	logTransactionIndexDetail(ctx, "Pruned hot tx-index rows", "from", pruned, "to", end, "rows", rows)
	return true, nil
}

// serviceDirectTransactionIndexDebt lets an idle direct-V2 publisher repay one
// bounded immutable-index quantum before publishing another segment. Active
// sync bypasses this path entirely; the normal maintenance duty cycle catches
// up later without stalling historical import.
func (r *Runner) serviceDirectTransactionIndexDebt(maxEnd uint64) (handled, syncDeferred bool, err error) {
	if !r.cfg.V2Enabled || !r.cfg.TransactionIndexEnabled {
		return false, false, nil
	}
	if !r.txIndexMu.TryLock() {
		return true, false, nil
	}
	defer r.txIndexMu.Unlock()
	index, ok := r.freezer.(TransactionIndexCompactor)
	if !ok {
		return false, false, nil
	}
	coverage := index.TransactionIndexCoverage()
	if coverage > maxEnd {
		return false, false, fmt.Errorf("freezer: transaction index coverage %d exceeds direct V2 coverage %d", coverage, maxEnd)
	}
	pruned, initialized, err := r.transactionIndexPruneProgress(coverage)
	if err != nil || !initialized {
		return false, false, err
	}
	if pruned > coverage {
		return false, false, fmt.Errorf("freezer: transaction index prune progress %d exceeds direct coverage %d", pruned, coverage)
	}
	if pruned == coverage && coverage == maxEnd {
		return false, false, nil
	}
	if r.cfg.SyncActive != nil && r.cfg.SyncActive() {
		r.recordTransactionIndexSyncDeferred()
		return false, true, nil
	}
	if r.cfg.HeavyMaintenanceErrorBackoff > 0 {
		if failedAt := r.lastTxIndexMaintenanceError.Load(); failedAt > 0 && time.Since(time.Unix(0, failedAt)) < r.cfg.HeavyMaintenanceErrorBackoff {
			r.recordHeavyMaintenanceDeferred(heavyMaintenanceTxIndex, heavyMaintenanceDeferredErrorBackoff)
			return true, false, nil
		}
	}
	release, ok := r.cfg.HeavyWorkGate.TryAcquireNamed(maintenance.HeavyWorkTransactionIndex)
	if !ok {
		r.recordHeavyMaintenanceDeferred(heavyMaintenanceTxIndex, heavyMaintenanceDeferredResource)
		return true, false, nil
	}
	debtCtx, stopWatch := r.contextWithSyncActiveCancellation()
	defer stopWatch()
	if r.cfg.SyncActive != nil && r.cfg.SyncActive() {
		release()
		r.recordTransactionIndexSyncDeferred()
		return false, true, nil
	}
	r.txIndexMaintenanceAdmitted.Add(1)
	r.updateMetrics()
	defer release()
	changed := false
	if pruned < coverage {
		changed, err = r.pruneTransactionIndexDebtContext(debtCtx, coverage)
	} else {
		target := r.transactionIndexMaintenanceEnd(coverage, maxEnd)
		changed, err = r.buildAndPruneTransactionIndexContext(debtCtx, target)
	}
	if syncActivationDeferred(debtCtx, err) || (err == nil && r.cfg.SyncActive != nil && r.cfg.SyncActive()) {
		r.recordTransactionIndexSyncDeferred()
		return false, true, nil
	}
	if err != nil {
		r.lastTxIndexMaintenanceError.Store(time.Now().UnixNano())
		r.txIndexErrors.Add(1)
		r.updateMetrics()
		return true, false, err
	}
	r.lastTxIndexMaintenanceError.Store(0)
	return changed, false, nil
}

func (r *Runner) updateMetrics() {
	r.metrics.update(r.snapshot())
}

// OnePass runs a single freezing pass synchronously and returns the
// number of blocks moved into ancient. Exported so tests can drive the
// pass deterministically without spinning up the loop.
//
// Returns nil error on success, even on no-op passes (e.g. chain hasn't
// produced enough blocks above the margin yet). Per-pass errors leave
// the freezer in a consistent state thanks to ModifyAncients' atomic
// rollback; the next pass simply retries.
func (r *Runner) OnePass() (frozen uint64, err error) {
	if !r.workMu.TryLock() {
		return 0, nil
	}
	defer r.workMu.Unlock()
	// A fresh plan supersedes the previous rejected-admission hint. All
	// prerequisite and error exits retain the ordinary maintenance cadence.
	r.clearDirectV2Retry()
	if err := r.checkStopping(); err != nil {
		return 0, err
	}
	start := time.Now()
	stageAdvanced := false
	txIndexErrsBefore := r.txIndexErrors.Load()
	blockExpiryErrsBefore := r.blockExpiryErrors.Load()
	defer func() {
		if errors.Is(err, errRunnerStopping) {
			return
		}
		if err != nil {
			if r.cfg.V2Enabled &&
				!(errors.Is(err, context.Canceled) && r.pauseCtx.Err() != nil) &&
				r.txIndexErrors.Load() == txIndexErrsBefore &&
				r.blockExpiryErrors.Load() == blockExpiryErrsBefore {
				r.lastV2MaintenanceError.Store(time.Now().UnixNano())
				r.v2Errors.Add(1)
			}
		} else if frozen > 0 {
			r.lastV2MaintenanceError.Store(0)
		}
		r.lastPassUnixNano.Store(start.UnixNano())
		r.lastPassDuration.Store(int64(time.Since(start)))
		r.passesCompleted.Add(1)
		r.updateMetrics()
		if err == nil && stageAdvanced {
			r.notifyChainFreezerAdvance()
		}
	}()

	if !r.cfg.Enabled {
		return 0, nil
	}

	solid := r.chain.LatestSolidifiedBlockNum()
	if solid <= 0 {
		// Pre-genesis or chain not yet producing — nothing to freeze.
		return 0, nil
	}
	if uint64(solid) < r.cfg.MarginBlocks {
		// Chain hasn't accumulated more than `MarginBlocks` solidified
		// blocks yet, so every block is still inside the reorg-safe
		// window.
		return 0, nil
	}
	freezeTo := uint64(solid) - r.cfg.MarginBlocks // inclusive upper bound
	finishStage, hasFinishStage, err := r.verifiedFinishStageBlock()
	if err != nil {
		return 0, err
	}
	if hasFinishStage && finishStage < freezeTo {
		freezeTo = finishStage
	}

	// Resume from the freezer's own canonical position. Reading
	// AncientCount on every pass means we never need to persist a
	// separate cursor — the freezer table itself is the source of truth.
	freezeFromN, err := r.freezer.AncientCount(rawdbAncientBlocks)
	if err != nil {
		return 0, err
	}
	txInfosCount, err := r.freezer.AncientCount(rawdbAncientTxInfos)
	if err != nil {
		return 0, err
	}
	stateRootsCount, err := r.freezer.AncientCount(rawdbAncientStateRoots)
	if err != nil {
		return 0, err
	}
	if txInfosCount != freezeFromN || stateRootsCount != freezeFromN {
		return 0, fmt.Errorf("freezer: diverged ancient table counts bodies=%d tx_infos=%d state_roots=%d", freezeFromN, txInfosCount, stateRootsCount)
	}
	if hasFinishStage && freezeFromN > 0 && freezeFromN-1 > finishStage {
		return 0, fmt.Errorf("freezer: ancient head %d exceeds verified finish stage %d", freezeFromN-1, finishStage)
	}
	// Crash reconciliation. A crash that landed
	// between Phase 2 (ancient Sync) and Phase 3 (Pebble DeleteRange) of a
	// prior pass leaves blocks [x, freezeFromN) durably in ancient but
	// with their hot `b-`/`tib-` rows still in Pebble. No later pass would
	// ever revisit them — passes only delete the range they just froze
	// ([freezeFromN, cap)) — so the frozen-but-undeleted rows would leak
	// disk space forever. Detect the condition cheaply on every pass by probing
	// both highest frozen hot rows and sweep [0, freezeFromN) when either is
	// present. Checking every pass also repairs a Phase-3 delete failure from a
	// later segment without requiring a process restart. The
	// expensive DeleteRange+Compact only runs when a crash actually left
	// rows behind; a clean pass pays two point reads.
	if freezeFromN > 0 {
		leftoverLo := uint64(0)
		if r.blockExpiryEnabled() {
			leftoverLo = 1
		} else {
			if tailer, ok := r.freezer.(rawdb.AncientTailReader); ok {
				ancientTail, tailErr := tailer.Tail()
				if tailErr != nil {
					return 0, fmt.Errorf("freezer: read ancient tail before crash-leftover sweep: %w", tailErr)
				}
				if ancientTail > 0 {
					leftoverLo = 1
				}
			}
			if leftoverLo == 0 {
				if v2Tailer, ok := r.freezer.(interface{ V2Tail() uint64 }); ok && v2Tailer.V2Tail() > 0 {
					leftoverLo = 1
				}
			}
			if leftoverLo == 0 {
				hasGenesisBody, hasErr := r.freezer.HasAncient(rawdbAncientBlocks, 0)
				if hasErr != nil {
					return 0, fmt.Errorf("freezer: check ancient genesis block before crash-leftover sweep: %w", hasErr)
				}
				hasGenesisTxInfo, hasErr := r.freezer.HasAncient(rawdbAncientTxInfos, 0)
				if hasErr != nil {
					return 0, fmt.Errorf("freezer: check ancient genesis tx_infos before crash-leftover sweep: %w", hasErr)
				}
				if !hasGenesisBody || !hasGenesisTxInfo {
					leftoverLo = 1
				}
			}
		}
		leftoverHi := freezeFromN - 1
		if leftoverHi >= leftoverLo {
			leftoverBlock, leftoverTxInfos, err := rawdb.HasHotFrozenBlockRows(r.chain.DB(), leftoverHi)
			if err != nil {
				return 0, err
			}
			if leftoverBlock || leftoverTxInfos {
				type sweepSpan struct {
					lo uint64
					hi uint64
				}
				var spans []sweepSpan
				if leftoverLo == 0 {
					hasGenB, hasGenTI, genErr := rawdb.HasHotFrozenBlockRows(r.chain.DB(), 0)
					if genErr != nil {
						return 0, genErr
					}
					var nextHot uint64
					var foundNext bool
					if leftoverHi >= 1 {
						nextHot, foundNext, err = rawdb.FirstHotFrozenBlockInRange(r.chain.DB(), 1, leftoverHi)
						if err != nil {
							return 0, err
						}
					}
					switch {
					case (hasGenB || hasGenTI) && foundNext && nextHot == 1:
						spans = append(spans, sweepSpan{lo: 0, hi: leftoverHi})
					case (hasGenB || hasGenTI) && foundNext:
						spans = append(spans, sweepSpan{lo: 0, hi: 0}, sweepSpan{lo: nextHot, hi: leftoverHi})
					case hasGenB || hasGenTI:
						spans = append(spans, sweepSpan{lo: 0, hi: 0})
					case foundNext:
						spans = append(spans, sweepSpan{lo: nextHot, hi: leftoverHi})
					}
				} else {
					firstHot, foundHot, scanErr := rawdb.FirstHotFrozenBlockInRange(r.chain.DB(), leftoverLo, leftoverHi)
					if scanErr != nil {
						return 0, scanErr
					}
					if foundHot {
						spans = append(spans, sweepSpan{lo: firstHot, hi: leftoverHi})
					}
				}
				var (
					activeSpans          []sweepSpan
					expiredFloor         uint64
					hasPreservedRetained bool
					maxSweptHi           uint64
				)
				if len(spans) > 0 {
					expiredFloor, err = r.resolveBlockExpiryFloor()
					if err != nil {
						return 0, fmt.Errorf("freezer: resolve ancient expiry floor before crash-leftover sweep: %w", err)
					}
				}
				for _, sp := range spans {
					verifiedUncached, verifyErr := r.verifyPersistentAncientRange(sp.lo, sp.hi+1, rawdbAncientBlocks, rawdbAncientTxInfos)
					if verifyErr != nil {
						return 0, fmt.Errorf("freezer: verify persistent ancient rows [%d,%d] before crash-leftover sweep: %w", sp.lo, sp.hi, verifyErr)
					}
					if !verifiedUncached {
						// Without uncached persistent verification, probe retained
						// rows so missing/unreadable rows still fail closed, then
						// preserve ALL retained hot rows (>= expiredFloor) and
						// genesis #0; sweep ONLY strictly expired non-genesis rows
						// [max(sp.lo, 1), min(sp.hi, expiredFloor-1)] (R25-P1-3, R25-P1-4).
						checkFrom := sp.lo
						if checkFrom == 0 {
							checkFrom = 1
						}
						if expiredFloor > checkFrom {
							checkFrom = expiredFloor
						}
						for n := checkFrom; n <= sp.hi; n++ {
							if err := r.checkStopping(); err != nil {
								return 0, err
							}
							body, bodyErr := r.freezer.Ancient(rawdbAncientBlocks, n)
							if bodyErr != nil {
								return 0, fmt.Errorf("freezer: verify ancient block %d readability before crash-leftover sweep: %w", n, bodyErr)
							}
							if len(body) == 0 {
								return 0, fmt.Errorf("freezer: ancient block %d payload is empty before crash-leftover sweep", n)
							}
							if _, txErr := r.freezer.Ancient(rawdbAncientTxInfos, n); txErr != nil {
								return 0, fmt.Errorf("freezer: verify ancient tx_infos %d readability before crash-leftover sweep: %w", n, txErr)
							}
						}
						if sp.hi >= expiredFloor {
							hasPreservedRetained = true
						}
						sweepLo := sp.lo
						if sweepLo == 0 {
							sweepLo = 1
						}
						if expiredFloor <= 1 || sweepLo >= expiredFloor {
							continue
						}
						sweepHi := sp.hi
						if sweepHi >= expiredFloor {
							sweepHi = expiredFloor - 1
						}
						if sweepHi < sweepLo {
							continue
						}
						sp = sweepSpan{lo: sweepLo, hi: sweepHi}
					}
					activeSpans = append(activeSpans, sp)
					if sp.hi > maxSweptHi {
						maxSweptHi = sp.hi
					}
				}
				if len(activeSpans) > 0 {
					if err := r.freezer.Sync(); err != nil {
						return 0, err
					}
					for _, sp := range activeSpans {
						if err := rawdb.DeleteFrozenBlockRange(r.chain.DB(), sp.lo, sp.hi); err != nil {
							return 0, err
						}
					}
					stageTarget := leftoverHi
					if hasPreservedRetained {
						stageTarget = maxSweptHi
					}
					advanced, err := r.writeChainFreezerStage(stageTarget)
					if err != nil {
						return 0, err
					}
					stageAdvanced = stageAdvanced || advanced
					if err := r.checkStopping(); err != nil {
						return 0, err
					}
					for _, sp := range activeSpans {
						r.compactFrozenHotRanges(sp.lo, sp.hi, "crash-leftover")
					}
					log.Info("Swept crash-leftover hot rows", "upTo", stageTarget)
				}
			}
		}
	}
	var (
		stageAheadPrecheckedCap uint64
		hasStageAheadPrechecked bool
		stageAheadLease         func()
	)
	defer func() {
		if stageAheadLease != nil {
			stageAheadLease()
		}
	}()
	if r.blockExpiryEnabled() {
		var freezerTail uint64
		if store, ok := r.freezer.(BlockExpiryStore); ok {
			var tailErr error
			freezerTail, tailErr = store.Tail()
			if tailErr != nil {
				return 0, fmt.Errorf("freezer: read ancient tail during expiry reconciliation: %w", tailErr)
			}
		}
		// Distinguish stale StageChainBlockExpiry markers strictly below an
		// already authoritative durable freezerTail (whose expired block may
		// have been deleted, allowing the tail-repair branch below to advance
		// the marker to freezerTail) from untrusted or stage-ahead markers
		// (>= freezerTail), which MUST verify canonical hash binding BEFORE
		// any reconciliation or retained-expiry mutation runs.
		stageTail, hasStage, stageErr := rawdb.ReadChainBlockExpiryTail(r.chain.DB())
		if stageErr != nil {
			r.blockExpiryErrors.Add(1)
			return 0, stageErr
		}
		if hasStage && (freezerTail == 0 || stageTail >= freezerTail) {
			if _, _, stageVerifyErr := r.verifiedStageBlock(rawdb.StageChainBlockExpiry); stageVerifyErr != nil {
				r.blockExpiryErrors.Add(1)
				return 0, stageVerifyErr
			}
		}
		// Validate direct-V2 head alignment and any stage-ahead direct-expiry
		// prerequisites BEFORE reconcilePendingV2Expiry / expireRetainedAncient
		// can mutate hot rows or ancient segments.
		var preflightErr error
		stageAheadPrecheckedCap, hasStageAheadPrechecked, stageAheadLease, preflightErr = r.preflightDirectExpiryState(freezeFromN, uint64(solid), finishStage, hasFinishStage)
		if preflightErr != nil {
			r.blockExpiryErrors.Add(1)
			return 0, preflightErr
		}
		var (
			deferPendingExpiry    func() bool
			deferredReconcileTail uint64
			hasDeferredReconcile  bool
		)
		if store, ok := r.freezer.(BlockExpiryStore); ok {
			tailBeforeReconcile := store.V2Tail()
			deferPendingExpiry = func() bool {
				return r.canResolvePendingExpiryInThisPass(store, freezeFromN, uint64(solid), freezeTo, hasStageAheadPrechecked)
			}
			deferred, err := r.reconcilePendingV2ExpiryWithDefer(store, deferPendingExpiry)
			if err != nil {
				if !errors.Is(err, errRunnerStopping) {
					r.blockExpiryErrors.Add(1)
				}
				return 0, err
			}
			if deferred {
				deferredReconcileTail = store.V2Tail()
				hasDeferredReconcile = true
			}
			if store.V2Tail() != tailBeforeReconcile {
				hasStageAheadPrechecked = false
			}
			if freezerTail > 0 {
				needFreezerStageRepair := false
				for _, st := range []rawdb.StageID{
					rawdb.StageChainFreezer,
					rawdb.StageChainFreezerStateRootPrune,
					rawdb.StageChainFreezerBlockHashPrune,
				} {
					if row, ok, sErr := rawdb.ReadStageProgressRow(r.chain.DB(), st); sErr != nil {
						return 0, sErr
					} else if !ok || row.BlockNum < freezerTail-1 {
						needFreezerStageRepair = true
						break
					}
				}
				if !hasStage || stageTail < freezerTail || needFreezerStageRepair {
					boundaryHash, ok, err := r.chain.ReadBlockHashByNumberStrict(freezerTail)
					if err != nil {
						return 0, fmt.Errorf("freezer: read canonical boundary block %d during expiry reconciliation: %w", freezerTail, err)
					}
					if !ok || boundaryHash == (tcommon.Hash{}) {
						if freezerTail <= uint64(solid) {
							return 0, fmt.Errorf("freezer: canonical boundary block %d missing during expiry reconciliation", freezerTail)
						}
					} else {
						var (
							lastExpiredHash tcommon.Hash
							haveLastExpired bool
						)
						if needFreezerStageRepair {
							if rawBoundary, rawOK, rawErr := r.chain.ReadBlockRawStrict(freezerTail); rawErr != nil {
								return 0, fmt.Errorf("freezer: read boundary block %d header during expiry reconciliation: %w", freezerTail, rawErr)
							} else if rawOK {
								if hdr, decErr := coretypes.UnmarshalBlockHeader(rawBoundary); decErr == nil && hdr.Hash() == boundaryHash && hdr.ParentHash() != (tcommon.Hash{}) {
									lastExpiredHash = hdr.ParentHash()
									haveLastExpired = true
								}
							}
						}
						if haveLastExpired {
							if err := r.writeExpiredStageBounds(r.chain.DB(), freezerTail-1, lastExpiredHash, freezerTail, boundaryHash); err != nil {
								return 0, err
							}
						} else if !hasStage || stageTail < freezerTail {
							if err := rawdb.WriteStageProgressWithHash(r.chain.DB(), rawdb.StageChainBlockExpiry, freezerTail, boundaryHash); err != nil {
								return 0, err
							}
							if err := syncKVStore(r.chain.DB()); err != nil {
								return 0, err
							}
							r.recordSyncedExpiryStage(freezerTail, boundaryHash)
						}
					}
				}
				if curTxPrune, ok, err := rawdb.ReadStageProgress(r.chain.DB(), rawdb.StageFreezerTxIndexPrune); err != nil {
					return 0, err
				} else if !ok || curTxPrune < freezerTail {
					if err := rawdb.WriteStageProgress(r.chain.DB(), rawdb.StageFreezerTxIndexPrune, freezerTail); err != nil {
						return 0, err
					}
				}
			}
		}
		var tailBeforeRetained uint64
		if store, ok := r.freezer.(BlockExpiryStore); ok {
			tailBeforeRetained = store.V2Tail()
		}
		if expiredRetained, expErr := r.expireRetainedAncientWithDefer(uint64(solid), freezeTo, deferPendingExpiry, deferredReconcileTail, hasDeferredReconcile); expErr != nil {
			if store, ok := r.freezer.(BlockExpiryStore); ok && store.V2Tail() != tailBeforeRetained {
				hasStageAheadPrechecked = false
			}
			if errors.Is(expErr, rawdbfreezer.ErrUnresolvedV2Publication) && (hasStageAheadPrechecked || r.canDeferExpiryForDirectRecovery(freezeFromN, freezeTo)) {
				log.Warn("Deferring retained block expiry until unresolved direct V2 publication is recovered", "from", freezeFromN, "err", expErr)
			} else {
				hasStageAheadPrechecked = false
				if !errors.Is(expErr, errRunnerStopping) {
					r.blockExpiryErrors.Add(1)
				}
				return 0, expErr
			}
		} else if expiredRetained > 0 {
			hasStageAheadPrechecked = false
		}
	}
	if freezeFromN > 0 {
		advanced, err := r.writeChainFreezerStage(freezeFromN - 1)
		if err != nil {
			return 0, err
		}
		stageAdvanced = stageAdvanced || advanced
	}
	if err := r.checkStopping(); err != nil {
		return 0, err
	}

	// Progress the hash-keyed cleanup cursor on every pass. Direct V2 may leave
	// an incomplete segment hot for hours; tying this cleanup only to successful
	// segment publication would otherwise strand crash leftovers during that
	// entire interval.
	if freezeFromN > 0 {
		if err := r.pruneFrozenStateRoots(freezeFromN - 1); err != nil {
			return 0, err
		}
		if err := r.pruneFrozenBlockHashes(freezeFromN - 1); err != nil {
			return 0, err
		}
	}
	directAppender, directLayout := r.freezer.(V2DirectAppender)
	directLayout = directLayout && directAppender.CanAppendV2Direct(freezeFromN)
	if directLayout {
		expired, handled, expErr := r.reconcileStageAheadDirectExpiryWithPrecheck(freezeFromN, uint64(solid), finishStage, hasFinishStage, stageAheadPrecheckedCap, hasStageAheadPrechecked)
		if stageAheadLease != nil {
			stageAheadLease()
			stageAheadLease = nil
		}
		if expErr != nil {
			if !errors.Is(expErr, errRunnerStopping) {
				r.blockExpiryErrors.Add(1)
			}
			return 0, expErr
		}
		if handled {
			return expired, nil
		}
	} else if stageAheadLease != nil {
		stageAheadLease()
		stageAheadLease = nil
	}
	syncActive := r.cfg.SyncActive != nil && r.cfg.SyncActive()
	txIndexSyncDeferred := false
	if directLayout && !syncActive {
		handled, deferredForSync, err := r.serviceDirectTransactionIndexDebt(freezeFromN)
		if err != nil {
			return 0, err
		}
		if deferredForSync {
			syncActive = true
			txIndexSyncDeferred = true
		}
		if handled {
			return 0, nil
		}
	}
	if freezeTo < freezeFromN {
		return 0, nil
	}
	// The freezer pass works in half-open [freezeFromN, capExclusive). A
	// direct V2 store leaves an incomplete segment in canonical Pebble and
	// publishes exactly one complete immutable V2 segment per pass. Non-direct
	// configurations use the bounded ModifyAncients V2 batch path.
	capExclusive := freezeTo + 1
	directV2 := directLayout && r.cfg.V2Enabled && r.cfg.DirectV2
	if directV2 && r.cfg.V2PromotionAllowed != nil && !r.cfg.V2PromotionAllowed() {
		return 0, nil
	}
	var (
		directLease                *directV2Lease
		restoreAlignmentBridge     bool
		restoreAlignmentFrameBlock uint32
	)
	if directV2 {
		if err := rawdbfreezer.ValidateV2DirectSegmentDimensions(freezeFromN, r.cfg.V2SegmentBlocks, r.cfg.V2FrameBlocks); err != nil {
			return 0, fmt.Errorf("freezer: invalid direct V2 segment dimensions: %w", err)
		}
		if freezeFromN%r.cfg.V2SegmentBlocks != 0 {
			bridgeEnd, bridgeFrameBlocks, authorized, bridgeErr := r.authorizedRestoreAlignmentTarget(freezeFromN)
			if bridgeErr != nil {
				return 0, bridgeErr
			}
			if !authorized {
				return 0, fmt.Errorf("freezer: direct V2 head %d is not aligned to V2SegmentBlocks %d", freezeFromN, r.cfg.V2SegmentBlocks)
			}
			if capExclusive < bridgeEnd {
				return 0, nil
			}
			capExclusive = bridgeEnd
			restoreAlignmentBridge = true
			restoreAlignmentFrameBlock = bridgeFrameBlocks
		} else {
			if capExclusive-freezeFromN < r.cfg.V2SegmentBlocks {
				return 0, nil
			}
			capExclusive = freezeFromN + r.cfg.V2SegmentBlocks
		}
		if r.blockExpiryEnabled() && !restoreAlignmentBridge {
			expireTarget, expTargetErr := r.computeBlockExpiryTarget(uint64(solid), freezeTo)
			if expTargetErr != nil {
				r.blockExpiryErrors.Add(1)
				log.Warn("Skipping direct block expiry due to unverified stage progress", "err", expTargetErr)
				return 0, expTargetErr
			}
			if capExclusive <= expireTarget {
				releaseExpiryLease, eligErr := r.checkCanAdvanceExpiredV2RangeWithLease(freezeFromN, capExclusive)
				if eligErr != nil {
					if errors.Is(eligErr, rawdbfreezer.ErrUnresolvedV2Publication) {
						log.Warn("Deferring direct hot expiry until unresolved V2 publication is recovered", "from", freezeFromN, "to", capExclusive, "err", eligErr)
					} else {
						r.blockExpiryErrors.Add(1)
						return 0, eligErr
					}
				} else {
					defer releaseExpiryLease()
					expired, expErr := r.expireDirectHotSegmentChecked(freezeFromN, capExclusive, true)
					if expErr != nil && !errors.Is(expErr, errRunnerStopping) {
						r.blockExpiryErrors.Add(1)
					}
					return expired, expErr
				}
			}
		}
		if r.cfg.ExternalizeV2ReceiptLogs {
			coverage, ok := r.chain.(receiptLogCoverageSource)
			if !ok {
				return 0, errors.New("freezer: receipt-log externalization requires an event-log coverage source")
			}
			coverageFrom := freezeFromN
			if coverageFrom == 0 {
				// Genesis has no transaction logs and event-log manifests begin at
				// block one. Do not make the first V2 segment wait for impossible
				// block-zero event coverage.
				coverageFrom = 1
			}
			if coverageFrom < capExclusive {
				covered, err := coverage.ReceiptLogRangeCovered(coverageFrom, capExclusive-1)
				if err != nil {
					return 0, fmt.Errorf("freezer: verify event-log coverage for receipt range [%d,%d): %w", freezeFromN, capExclusive, err)
				}
				if !covered {
					return 0, nil
				}
			}
		}
		directLease = &directV2Lease{r: r}
		if !directLease.tryAcquire() {
			r.recordHeavyMaintenanceDeferred(heavyMaintenanceV2, heavyMaintenanceDeferredResource)
			r.deferDirectV2Admission()
			return 0, nil
		}
		directLease.jobStart = time.Now()
		directLease.metric("job_active", 1)
		directLease.addMetric("job_start_count", 1)
		directLease.metric("job_start_unix_ns", directLease.jobStart.UnixNano())
		directLease.metric("held", 1)
		log.Debug("Direct V2 shared job started", "from", freezeFromN, "to", capExclusive, "blocks", capExclusive-freezeFromN)
		defer func() { directLease.finish(err) }()
	} else if r.cfg.BatchBlocks > 0 && capExclusive-freezeFromN > r.cfg.BatchBlocks {
		capExclusive = freezeFromN + r.cfg.BatchBlocks
	}
	if capExclusive <= freezeFromN {
		return 0, nil
	}
	var (
		blockHashes           []tcommon.Hash
		stateRootDeleteMask   []bool
		preservedUnverifiedSR bool
	)
	buildDirectTransactionIndex := r.cfg.TransactionIndexEnabled && !syncActive
	deferDirectTransactionIndexIfSyncActive := func() bool {
		if !directV2 || !r.cfg.TransactionIndexEnabled || !buildDirectTransactionIndex {
			return !buildDirectTransactionIndex
		}
		if r.cfg.SyncActive == nil || !r.cfg.SyncActive() {
			return false
		}
		buildDirectTransactionIndex = false
		if !txIndexSyncDeferred {
			r.recordTransactionIndexSyncDeferred()
			txIndexSyncDeferred = true
		}
		return true
	}
	if directV2 && r.cfg.TransactionIndexEnabled && !buildDirectTransactionIndex && !txIndexSyncDeferred {
		r.recordTransactionIndexSyncDeferred()
		txIndexSyncDeferred = true
	}
	deferDirectTransactionIndexIfSyncActive()

	// Phase 1: publish one complete segment directly when DirectV2 is enabled,
	// or use the bounded ModifyAncients V2 batch path for non-direct configs.
	if directV2 {
		appendCtx := r.pauseCtx
		stopWatch := func() {}
		if buildDirectTransactionIndex {
			appendCtx, stopWatch = r.contextWithSyncActiveCancellation()
		}
		var appendErr error
		blockHashes, stateRootDeleteMask, preservedUnverifiedSR, appendErr = r.appendDirectV2SegmentWithStateRootsOpts(appendCtx, directAppender, freezeFromN, capExclusive, r.cfg.ExternalizeV2ReceiptLogs, buildDirectTransactionIndex, directV2PreparationWorkers(), restoreAlignmentBridge, restoreAlignmentFrameBlock, directLease.hooks())
		stopWatch()
		if syncActivationDeferred(appendCtx, appendErr) {
			buildDirectTransactionIndex = false
			if !txIndexSyncDeferred {
				r.recordTransactionIndexSyncDeferred()
				txIndexSyncDeferred = true
			}
			// A canceled fused build has not made transaction-index coverage
			// visible. Retry the same direct V2 segment without that optional sidecar;
			// MigrateV2 owns stale-file cleanup and manifest recovery.
			if acquireErr := directLease.ensure(r.pauseCtx); acquireErr != nil {
				return 0, acquireErr
			}
			blockHashes, stateRootDeleteMask, preservedUnverifiedSR, appendErr = r.appendDirectV2SegmentWithStateRootsOpts(r.pauseCtx, directAppender, freezeFromN, capExclusive, r.cfg.ExternalizeV2ReceiptLogs, false, directV2PreparationWorkers(), restoreAlignmentBridge, restoreAlignmentFrameBlock, directLease.hooks())
		}
		if appendErr != nil {
			return 0, appendErr
		}
		deferDirectTransactionIndexIfSyncActive()
	} else if _, err := r.freezer.ModifyAncients(func(op rawdb.AncientWriteOp) error {
		blockHashes = make([]tcommon.Hash, 0, capExclusive-freezeFromN)
		stateRootDeleteMask = make([]bool, 0, capExclusive-freezeFromN)
		for n := freezeFromN; n < capExclusive; n++ {
			// Returning from the callback with an error makes ModifyAncients
			// truncate every table back to its pre-pass head. This is the only
			// safe way to interrupt phase 1 without exposing partial ancient
			// table cardinalities.
			if err := r.checkStopping(); err != nil {
				return err
			}
			blockRaw, ok, err := r.chain.ReadBlockRawStrict(n)
			if err != nil {
				return fmt.Errorf("freezer: read block %d: %w", n, err)
			}
			if !ok || len(blockRaw) == 0 {
				return errMissingBlock(n)
			}
			block, err := decodeFreezerBlockRaw(n, blockRaw)
			if err != nil {
				return err
			}
			if err := op.AppendRaw(rawdbAncientBlocks, n, blockRaw); err != nil {
				return err
			}
			txInfosRaw, _, err := r.chain.ReadTransactionInfosRawStrict(n)
			if err != nil {
				return fmt.Errorf("freezer: read tx infos for block %d: %w", n, err)
			}
			if err := validateFreezerTransactionInfosRaw(n, block, txInfosRaw); err != nil {
				return err
			}
			if err := op.AppendRaw(rawdbAncientTxInfos, n, txInfosRaw); err != nil {
				return err
			}
			// State-root row is hash-keyed; resolve via the block proto.
			// Pre-AccountStateRoot fork blocks have no row, in which case
			// ReadBlockStateRootRaw returns nil — append nil so the
			// ancient table's per-num cardinality stays aligned with
			// `bodies` / `tx_infos`. Empty entries decode back to the
			// zero hash via the slice-2 read path, which matches the
			// pre-freezer Pebble miss → zero-hash behavior.
			hash := block.Hash()
			stateRoot, err := r.chain.ReadBlockStateRootRaw(hash)
			if err != nil {
				return fmt.Errorf("freezer: read state root for block %d hash %x: %w", n, hash.Bytes(), err)
			}
			if err := validateFreezerStateRootRaw(n, stateRoot); err != nil {
				return err
			}
			if err := op.AppendRaw(rawdbAncientStateRoots, n, stateRoot); err != nil {
				return err
			}
			blockHashes = append(blockHashes, hash)
			stateRootDeleteMask = append(stateRootDeleteMask, len(stateRoot) == tcommon.HashLength)
		}
		return nil
	}); err != nil {
		return 0, err
	}
	deferDirectTransactionIndexIfSyncActive()
	if directV2 && buildDirectTransactionIndex {
		// A crash can publish the V2 manifest after building, but before
		// publishing, its fused transaction-index run. Recover or rebuild that
		// run before hot tx-* deletion. Active sync deliberately omits the fused
		// run and retains hot tx-* until bounded maintenance catches up.
		indexCtx, stopWatch := r.contextWithSyncActiveCancellation()
		_, ensureErr := r.ensureTransactionIndexCoverageContext(indexCtx, capExclusive)
		stopWatch()
		if syncActivationDeferred(indexCtx, ensureErr) {
			buildDirectTransactionIndex = false
			if !txIndexSyncDeferred {
				r.recordTransactionIndexSyncDeferred()
				txIndexSyncDeferred = true
			}
		} else if ensureErr != nil {
			r.lastTxIndexMaintenanceError.Store(time.Now().UnixNano())
			r.txIndexErrors.Add(1)
			r.updateMetrics()
			return 0, ensureErr
		}
		deferDirectTransactionIndexIfSyncActive()
	}

	directLease.phase("prune")
	// Phase 2: explicit fsync. This is the durability barrier, NOT
	// belt-and-braces: freezerTableBatch.commit() only fsyncs periodically
	// (every ~30s past freezerTableFlushThreshold), so without this call a
	// Phase-3 Pebble delete could outrun the ancient write to stable
	// storage — exactly the ordering the crash-recovery contract forbids.
	// Do not remove.
	if err := r.freezer.Sync(); err != nil {
		return 0, err
	}
	// Once ModifyAncients has committed we must not honor cancellation until
	// after Sync: Pebble deletion is allowed to lag ancient durability, never
	// lead it. If shutdown lands here, the next process detects the durable
	// ancient head plus duplicate hot rows and reconciles them before freezing
	// new blocks.
	if err := r.checkStopping(); err != nil {
		return 0, err
	}

	// Phase 3: delete the now-frozen hot rows from Pebble. `b-<num>` and
	// `tib-<num>` leave through range tombstones while `bsr-<hash>` leaves in
	// the same batch: state_roots is already durable in ancient, and hot
	// bh-<hash> rows retain the ancient fallback path until cold chain-index
	// coverage permits pruning those lookup rows too.
	frozenHi := capExclusive - 1
	deleteLo := freezeFromN
	deleteHashes := blockHashes
	deleteOffset := uint64(0)
	if r.blockExpiryEnabled() && deleteLo == 0 {
		// Preserve genesis block #0 (b-0, bh-<genesis>, bsr-<genesis>) in hot KV
		// so later tail expiry can unlink segment 0 without breaking startup or CHAINID.
		deleteLo = 1
		deleteOffset = 1
		if len(deleteHashes) > 0 {
			deleteHashes = deleteHashes[1:]
		}
	}
	if deleteLo <= frozenHi {
		deleteStateRootHashes := make([]tcommon.Hash, 0, len(deleteHashes))
		for i, h := range deleteHashes {
			maskIdx := int(deleteOffset) + i
			if maskIdx < len(stateRootDeleteMask) && stateRootDeleteMask[maskIdx] {
				deleteStateRootHashes = append(deleteStateRootHashes, h)
			}
		}
		if err := rawdb.DeleteFrozenBlockRangeWithSelectiveStateRoots(r.chain.DB(), deleteLo, frozenHi, deleteHashes, deleteStateRootHashes); err != nil {
			return 0, err
		}
	}
	advanced, err := r.writeChainFreezerStage(frozenHi)
	if err != nil {
		return 0, err
	}
	stageAdvanced = stageAdvanced || advanced
	if directV2 {
		if restoreAlignmentBridge {
			if err := rawdb.DeleteAncientRestoreAlignmentBoundary(r.chain.DB()); err != nil {
				return 0, err
			}
		}
		if !preservedUnverifiedSR {
			if err := r.fastForwardDirectStateRootPruneStage(freezeFromN, frozenHi); err != nil {
				return 0, err
			}
		}
		if err := r.fastForwardDirectBlockHashPruneStage(freezeFromN, frozenHi, blockHashes); err != nil {
			return 0, err
		}
	}
	deferDirectTransactionIndexIfSyncActive()
	if directV2 && buildDirectTransactionIndex {
		// The fused immutable tx index was published under the same V2 commit.
		// Remove its hot duplicate before releasing the heavy-work lease so the
		// optional maintenance scheduler and its cooldown cannot starve cleanup.
		indexCtx, stopWatch := r.contextWithSyncActiveCancellation()
		_, pruneErr := r.pruneTransactionIndexDebtContext(indexCtx, capExclusive)
		stopWatch()
		if syncActivationDeferred(indexCtx, pruneErr) {
			buildDirectTransactionIndex = false
			if !txIndexSyncDeferred {
				r.recordTransactionIndexSyncDeferred()
				txIndexSyncDeferred = true
			}
		} else if pruneErr != nil {
			r.lastTxIndexMaintenanceError.Store(time.Now().UnixNano())
			r.txIndexErrors.Add(1)
			r.updateMetrics()
			return 0, pruneErr
		}
		if buildDirectTransactionIndex {
			r.lastTxIndexMaintenanceError.Store(0)
		}
	}
	// Compaction only reclaims space; it is not part of the data-durability
	// transition. Skip starting it during shutdown. A compaction already inside
	// Pebble v1 cannot be interrupted, but this check and the loop's stop
	// priority ensure shutdown never starts another one.
	if err := r.checkStopping(); err != nil {
		return 0, err
	}

	// Phase 4: compact the freed range. Pebble turns DeleteRange into
	// range tombstones, which are O(1) on the write path but only reclaim
	// space when their containing SSTables get compacted. Explicit
	// Compact triggers a synchronous compaction so the operator sees the
	// datadir shrink without waiting for background compaction to roll
	// through (which can take hours on a healthy LSM).
	directLease.phase("compact")
	compactLo := freezeFromN
	if r.blockExpiryEnabled() && compactLo == 0 {
		compactLo = 1
	}
	if compactLo <= frozenHi {
		r.compactFrozenHotRanges(compactLo, frozenHi, "freeze")
	}
	if err := r.pruneFrozenStateRoots(frozenHi); err != nil {
		return 0, err
	}
	if err := r.pruneFrozenBlockHashes(frozenHi); err != nil {
		return 0, err
	}
	if r.blockExpiryEnabled() {
		if _, expErr := r.expireRetainedAncient(uint64(solid), freezeTo); expErr != nil {
			if !errors.Is(expErr, errRunnerStopping) {
				r.blockExpiryErrors.Add(1)
			}
			return 0, expErr
		}
	}
	if err := r.checkStopping(); err != nil {
		return 0, err
	}

	// Phase 5: account for completed freezing before the observational scan.
	// Sampling is bounded even when the still-hot backlog is large; a failed
	// or cancelled scan must not erase blocks already frozen by this pass.
	frozen = capExclusive - freezeFromN
	r.lastPassFrom.Store(freezeFromN)
	r.lastPassTo.Store(capExclusive)
	r.blocksFrozen.Add(frozen)
	return frozen, r.sampleHotBlockNamespaceSize()
}

func (r *Runner) logFrozenBlocks(trigger string, frozen uint64, elapsed time.Duration) {
	from := r.lastPassFrom.Load()
	to := r.lastPassTo.Load()
	fields := []any{"trigger", trigger}
	if to > from {
		fields = append(fields, "from", from, "to", to)
	}
	fields = append(fields, "blocks", frozen, "elapsed", gtronlog.Duration(elapsed))
	log.Info("Frozen blocks", fields...)
}

func (r *Runner) appendDirectV2Segment(ctx context.Context, appender V2DirectAppender, start, end uint64, externalizeReceiptLogs, buildTransactionIndex bool, cooperative ...*rawdbfreezer.V2CooperativeYield) ([]tcommon.Hash, error) {
	hashes, _, _, err := r.appendDirectV2SegmentWithStateRoots(ctx, appender, start, end, externalizeReceiptLogs, buildTransactionIndex, directV2PreparationWorkers(), cooperative...)
	return hashes, err
}

func (r *Runner) appendDirectV2SegmentWithWorkers(ctx context.Context, appender V2DirectAppender, start, end uint64, externalizeReceiptLogs, buildTransactionIndex bool, workers int, cooperative ...*rawdbfreezer.V2CooperativeYield) ([]tcommon.Hash, error) {
	hashes, _, _, err := r.appendDirectV2SegmentWithStateRoots(ctx, appender, start, end, externalizeReceiptLogs, buildTransactionIndex, workers, cooperative...)
	return hashes, err
}

func gcdFrameBlocks(count uint64, preferred uint32) uint32 {
	if preferred == 0 {
		preferred = defaultV2FrameBlocks
	}
	a := count
	b := uint64(preferred)
	for b != 0 {
		a, b = b, a%b
	}
	if a == 0 {
		return 1
	}
	return uint32(a)
}

func (r *Runner) authorizedRestoreAlignmentTarget(freezeFromN uint64) (bridgeEnd uint64, frameBlocks uint32, authorized bool, err error) {
	if r.cfg.V2SegmentBlocks == 0 || freezeFromN == 0 || freezeFromN%r.cfg.V2SegmentBlocks == 0 {
		return 0, 0, false, nil
	}
	boundaryHead, anchorBlock, anchorHash, ok, err := rawdb.ReadAncientRestoreAlignmentBoundary(r.chain.DB())
	if err != nil || !ok || boundaryHead != freezeFromN {
		return 0, 0, false, err
	}
	gotHash, hasHash, err := r.chain.ReadBlockHashByNumberStrict(anchorBlock)
	if err != nil {
		return 0, 0, false, fmt.Errorf("freezer: verify restore alignment anchor block %d: %w", anchorBlock, err)
	}
	if !hasHash && anchorBlock+1 == boundaryHead {
		// Rolling expiry may legitimately expire the pre-restore [0, boundaryHead)
		// prefix before the DirectV2 bridge [boundaryHead, nextAligned) promotes.
		// Block boundaryHead is the first unfrozen hot block of that bridge, so
		// its ParentHash cryptographically authenticates anchorBlock (boundaryHead - 1).
		rawHead, headOK, headErr := r.chain.ReadBlockRawStrict(boundaryHead)
		if headErr != nil {
			return 0, 0, false, fmt.Errorf("freezer: read restore boundary block %d header: %w", boundaryHead, headErr)
		}
		if headOK {
			if hdr, decErr := coretypes.UnmarshalBlockHeader(rawHead); decErr == nil && hdr.Number() == boundaryHead && hdr.ParentHash() != (tcommon.Hash{}) {
				gotHash = hdr.ParentHash()
				hasHash = true
			}
		}
	}
	if !hasHash || gotHash != anchorHash {
		return 0, 0, false, nil
	}
	rem := freezeFromN % r.cfg.V2SegmentBlocks
	count := r.cfg.V2SegmentBlocks - rem
	if count == 0 || count > ^uint64(0)-freezeFromN {
		return 0, 0, false, nil
	}
	fb := gcdFrameBlocks(count, r.cfg.V2FrameBlocks)
	if err := rawdbfreezer.ValidateV2DirectSegmentDimensions(freezeFromN, count, fb); err != nil {
		return 0, 0, false, err
	}
	return freezeFromN + count, fb, true, nil
}

func (r *Runner) appendDirectV2SegmentWithStateRoots(ctx context.Context, appender V2DirectAppender, start, end uint64, externalizeReceiptLogs, buildTransactionIndex bool, workers int, cooperative ...*rawdbfreezer.V2CooperativeYield) ([]tcommon.Hash, []bool, bool, error) {
	return r.appendDirectV2SegmentWithStateRootsOpts(ctx, appender, start, end, externalizeReceiptLogs, buildTransactionIndex, workers, false, r.cfg.V2FrameBlocks, cooperative...)
}

func (r *Runner) appendDirectV2SegmentWithStateRootsOpts(ctx context.Context, appender V2DirectAppender, start, end uint64, externalizeReceiptLogs, buildTransactionIndex bool, workers int, allowRestoreBridge bool, frameBlocks uint32, cooperative ...*rawdbfreezer.V2CooperativeYield) ([]tcommon.Hash, []bool, bool, error) {
	if appender == nil || end <= start {
		return nil, nil, false, errors.New("freezer: invalid direct V2 segment")
	}
	if frameBlocks == 0 {
		frameBlocks = r.cfg.V2FrameBlocks
	}
	if err := rawdbfreezer.ValidateV2DirectSegmentDimensions(start, end-start, frameBlocks); err != nil {
		return nil, nil, false, fmt.Errorf("freezer: invalid direct V2 segment dimensions: %w", err)
	}
	if ctx == nil {
		ctx = r.pauseCtx
	}
	directV2HashSliceAllocCount.Add(1)
	hashes := make([]tcommon.Hash, end-start)
	stateRootMask := make([]bool, end-start)
	readSource := func(kind string, number uint64) ([]byte, error) {
		if number < start || number >= end {
			return nil, fmt.Errorf("freezer: direct V2 source %s[%d] outside [%d,%d)", kind, number, start, end)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := r.checkStopping(); err != nil {
			return nil, err
		}
		index := number - start
		switch kind {
		case rawdbAncientBlocks:
			blockRaw, ok, err := r.chain.ReadBlockRawStrict(number)
			if err != nil {
				return nil, fmt.Errorf("freezer: read block %d: %w", number, err)
			}
			if !ok || len(blockRaw) == 0 {
				return nil, errMissingBlock(number)
			}
			return blockRaw, nil
		case rawdbAncientTxInfos:
			raw, _, err := r.chain.ReadTransactionInfosRawStrict(number)
			if err != nil {
				return nil, fmt.Errorf("freezer: read tx infos for block %d: %w", number, err)
			}
			return raw, nil
		case rawdbAncientStateRoots:
			hash := hashes[index]
			if hash == (tcommon.Hash{}) {
				blockRaw, ok, err := r.chain.ReadBlockRawStrict(number)
				if err != nil {
					return nil, fmt.Errorf("freezer: read block %d for state root: %w", number, err)
				}
				if !ok || len(blockRaw) == 0 {
					return nil, errMissingBlock(number)
				}
				block, err := decodeFreezerBlockRaw(number, blockRaw)
				if err != nil {
					return nil, err
				}
				hash = block.Hash()
				hashes[index] = hash
			}
			raw, err := r.chain.ReadBlockStateRootRaw(hash)
			if err != nil {
				return nil, fmt.Errorf("freezer: read state root for block %d hash %x: %w", number, hash.Bytes(), err)
			}
			if err := validateFreezerStateRootRaw(number, raw); err != nil {
				return nil, err
			}
			stateRootMask[index] = len(raw) == tcommon.HashLength
			return raw, nil
		default:
			return nil, fmt.Errorf("freezer: unknown direct V2 table %s", kind)
		}
	}
	sourceReturnsOwned := false
	if ownedSource, ok := r.chain.(interface{ DirectV2RawReadsOwned() bool }); ok && ownedSource.DirectV2RawReadsOwned() {
		sourceReturnsOwned = true
	}
	transform := directV2Transform(ctx, start, hashes, externalizeReceiptLogs)
	compressionWorkers := 0
	if r.cfg.SyncActive != nil && r.cfg.SyncActive() {
		// Cap background Zstd compression concurrency during bulk sync so
		// foreground import keeps CPU/GC headroom without throttling direct V2
		// freezing to an 11% fence duty cycle.
		compressionWorkers = 2
	}
	options := rawdbfreezer.V2MigrationOptions{
		Tables:                      []string{rawdbAncientBlocks, rawdbAncientTxInfos, rawdbAncientStateRoots},
		SegmentBlocks:               end - start,
		FrameBlocks:                 frameBlocks,
		MaxSegments:                 1,
		Online:                      true,
		Context:                     ctx,
		Source:                      readSource,
		SourceHead:                  end,
		SourceReturnsOwned:          sourceReturnsOwned,
		Transform:                   transform,
		PreparationWorkers:          workers,
		CompressionWorkers:          compressionWorkers,
		TransactionIndexPrefixBits:  r.cfg.TransactionIndexPrefixBits,
		AllowRestoreAlignmentBridge: allowRestoreBridge,
	}
	if len(cooperative) > 0 {
		options.CooperativeYield = cooperative[0]
	}
	if r.cfg.TransactionIndexEnabled && buildTransactionIndex {
		options.TransactionIndexEntries = rawdb.AncientTransactionIndexEntries
	}
	result, err := appender.MigrateV2(options)
	if err != nil {
		return nil, nil, false, err
	}
	if result.Start != start || result.End != end || result.Segments != 1 {
		return nil, nil, false, fmt.Errorf("freezer: direct V2 published range [%d,%d) segments=%d, want [%d,%d) segments=1", result.Start, result.End, result.Segments, start, end)
	}
	// Same-process recovery of a manifest that was published before live
	// installation deliberately skips the source scan. Reconstruct any missing
	// hashes and validate recovered ancient state roots against any hot bsr-*
	// rows so empty placeholders preserve hot roots and corrupted replacements
	// fail closed (R25-P1-8).
	recoveredAny := false
	for number := start; number < end; number++ {
		index := number - start
		if hashes[index] != (tcommon.Hash{}) {
			continue
		}
		recoveredAny = true
		blockRaw, ok, err := r.chain.ReadBlockRawStrict(number)
		if err != nil {
			return nil, nil, false, fmt.Errorf("freezer: recover block hash %d: %w", number, err)
		}
		if !ok || len(blockRaw) == 0 {
			return nil, nil, false, errMissingBlock(number)
		}
		block, err := decodeFreezerBlockRaw(number, blockRaw)
		if err != nil {
			return nil, nil, false, err
		}
		hashes[index] = block.Hash()
	}
	preservedUnverified := false
	if recoveredAny {
		var verifyErr error
		preservedUnverified, verifyErr = r.verifyRecoveredDirectStateRoots(start, end, hashes, stateRootMask)
		if verifyErr != nil {
			return nil, nil, false, verifyErr
		}
	}
	if result.TransactionIndexRows > 0 {
		r.txIndexRowsArchived.Add(result.TransactionIndexRows)
	}
	r.v2BlocksCompacted.Add(end - start)
	r.v2LastBatchSegments.Store(1)
	r.v2LastBatchDuration.Store(int64(result.Elapsed))
	metrics.GetOrRegisterGauge(normalizeMetricNamespace(r.cfg.MetricsNamespace)+"v2/preparation/workers", nil).Update(int64(max(1, min(workers, 8))))
	r.updateMetrics()
	return hashes, stateRootMask, preservedUnverified, nil
}

func (r *Runner) verifyRecoveredDirectStateRoots(start, end uint64, hashes []tcommon.Hash, deleteMask []bool) (bool, error) {
	count := end - start
	hotRoots := make([][]byte, count)
	hasHot := make([]bool, count)
	anyHot := false
	for i := uint64(0); i < count; i++ {
		raw, ok, err := rawdb.ReadHotBlockStateRootRaw(r.chain.DB(), hashes[i])
		if err != nil {
			return false, fmt.Errorf("freezer: read hot state root for recovered block %d: %w", start+i, err)
		}
		if ok {
			hotRoots[i] = raw
			hasHot[i] = true
			anyHot = true
		}
		deleteMask[i] = false
	}
	seen := make([]bool, count)
	verifiedUncached, verifyErr := r.verifyPersistentStateRoots(start, end, func(blockNum uint64, ancientRoot []byte) error {
		if err := validateFreezerStateRootRaw(blockNum, ancientRoot); err != nil {
			return err
		}
		idx := blockNum - start
		seen[idx] = true
		if !hasHot[idx] {
			return nil
		}
		if len(ancientRoot) == tcommon.HashLength {
			if !bytes.Equal(ancientRoot, hotRoots[idx]) {
				return fmt.Errorf("freezer: recovered ancient state root %d mismatch vs hot copy", blockNum)
			}
			deleteMask[idx] = true
		} else if binary.BigEndian.Uint64(hashes[idx][:8]) != blockNum {
			r.preservedNonCanonicalSR.Store(true)
		}
		return nil
	})
	if verifyErr != nil {
		return false, fmt.Errorf("freezer: verify recovered ancient state roots [%d,%d): %w", start, end, verifyErr)
	}
	if verifiedUncached {
		for i := uint64(0); i < count; i++ {
			if !seen[i] {
				return false, fmt.Errorf("freezer: recovered ancient state root %d is missing", start+i)
			}
		}
		return false, nil
	}
	// Uncached verification unavailable: still probe ancient rows so missing,
	// invalid-length, or mismatched values fail closed, but preserve hot bsr-*.
	for i := uint64(0); i < count; i++ {
		number := start + i
		ancientRoot, err := r.freezer.Ancient(rawdbAncientStateRoots, number)
		if err != nil {
			return false, fmt.Errorf("freezer: read recovered ancient state root %d: %w", number, err)
		}
		if err := validateFreezerStateRootRaw(number, ancientRoot); err != nil {
			return false, err
		}
		if hasHot[i] && len(ancientRoot) == tcommon.HashLength && !bytes.Equal(ancientRoot, hotRoots[i]) {
			return false, fmt.Errorf("freezer: recovered ancient state root %d mismatch vs hot copy", number)
		}
	}
	return anyHot, nil
}

func decodeFreezerBlockRaw(blockNum uint64, raw []byte) (*coretypes.Block, error) {
	block, err := coretypes.UnmarshalBlock(raw)
	if err != nil {
		return nil, fmt.Errorf("freezer: decode block %d: %w", blockNum, err)
	}
	if block.Number() != blockNum {
		return nil, fmt.Errorf("freezer: block row %d contains block number %d", blockNum, block.Number())
	}
	return block, nil
}

func validateFreezerTransactionInfosRaw(blockNum uint64, block *coretypes.Block, raw []byte) error {
	if len(raw) == 0 {
		if blockNum == 0 {
			var txs []*coretypes.Transaction
			if block != nil {
				txs = block.Transactions()
			}
			return rawdb.ValidateTransactionInfosForBlock(blockNum, txs, nil, "chain freezer append")
		}
		if block != nil && len(block.Transactions()) != 0 {
			return fmt.Errorf("freezer: missing transaction info coverage for block %d with %d transactions", blockNum, len(block.Transactions()))
		}
		return nil
	}
	var ret corepb.TransactionRet
	if err := proto.Unmarshal(raw, &ret); err != nil {
		return fmt.Errorf("freezer: decode tx infos for block %d: %w", blockNum, err)
	}
	if ret.BlockNumber != 0 && ret.BlockNumber != int64(blockNum) {
		return fmt.Errorf("freezer: tx infos row %d contains block number %d", blockNum, ret.BlockNumber)
	}
	return rawdb.ValidateTransactionInfosForBlock(blockNum, block.Transactions(), ret.Transactioninfo, "chain freezer append")
}

func validateFreezerStateRootRaw(blockNum uint64, raw []byte) error {
	if len(raw) == 0 {
		return nil
	}
	if len(raw) != tcommon.HashLength {
		return fmt.Errorf("freezer: state root for block %d has length %d, want %d", blockNum, len(raw), tcommon.HashLength)
	}
	return nil
}

// frozenHotDeadCompactThreshold is the high-height safety valve for deferred
// manual compaction during active catch-up sync. Pebble's background picker
// reclaims DeleteRange tombstones asynchronously via RangeDeletionsBytesEstimate
// without forcing L0->L6 Zstd rewrite storms; if settled older frozen b-*/tib-*
// ranges ever accumulate past this threshold (e.g., dense 50M-88M+ blocks),
// compactFrozenHotRanges reclaims that settled prefix before disk usage grows
// unbounded.
const frozenHotDeadCompactThreshold uint64 = 2 << 30

func (r *Runner) compactFrozenHotRanges(lo, hi uint64, reason string) {
	if r == nil || r.chain == nil || r.chain.DB() == nil || lo > hi {
		return
	}
	db := r.chain.DB()
	syncActive := r.cfg.SyncActive != nil && r.cfg.SyncActive()
	if syncActive && reason != "crash-leftover" {
		// Avoid synchronous L0->L6 manual compaction of the just-deleted hot
		// segment [lo, hi] while catch-up sync is actively importing blocks.
		// Only reclaim settled older frozen ranges [1, lo-1] if Pebble's
		// automatic range-deletion picker fell behind the high-height safety
		// valve.
		if lo <= 1 {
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
		olderHi := lo - 1
		olderRanges := [2]struct {
			name         string
			start, limit []byte
		}{
			{name: rawdbAncientBlocks},
			{name: rawdbAncientTxInfos},
		}
		olderRanges[0].start, olderRanges[0].limit = rawdb.BlockRangeSettledBounds(1, olderHi)
		olderRanges[1].start, olderRanges[1].limit = rawdb.TxInfoBlockRangeSettledBounds(1, olderHi)
		for index, keyRange := range olderRanges {
			if index > 0 && r.checkStopping() != nil {
				return
			}
			usage, estErr := estimator.EstimateDiskUsage(keyRange.start, keyRange.limit)
			if estErr != nil {
				log.Debug("Hot range disk estimate failed",
					"reason", reason+"-dead-prefix", "table", keyRange.name,
					"from", uint64(1), "to", olderHi, "err", estErr)
				continue
			}
			if usage < frozenHotDeadCompactThreshold {
				continue
			}
			if err := db.Compact(keyRange.start, keyRange.limit); err != nil {
				log.Warn("Hot range compact failed",
					"reason", reason+"-dead-prefix", "table", keyRange.name,
					"from", uint64(1), "to", olderHi, "deadBytes", usage, "err", err)
			}
		}
		return
	}
	ranges := [2]struct {
		name         string
		start, limit []byte
	}{
		{name: rawdbAncientBlocks},
		{name: rawdbAncientTxInfos},
	}
	ranges[0].start, ranges[0].limit = rawdb.BlockRangeBounds(lo, hi)
	ranges[1].start, ranges[1].limit = rawdb.TxInfoBlockRangeBounds(lo, hi)
	for index, keyRange := range ranges {
		if index > 0 && r.checkStopping() != nil {
			return
		}
		if err := db.Compact(keyRange.start, keyRange.limit); err != nil {
			// Compaction only reclaims physical space. Logical deletion already
			// committed atomically, so a failure is safe to retry in the background.
			log.Warn("Hot range compact failed",
				"reason", reason, "table", keyRange.name,
				"from", lo, "to", hi, "err", err)
		}
	}
}

// fastForwardDirectStateRootPruneStage records the full direct segment in one
// step when Phase 3 has just atomically deleted every bsr-* row in it. The
// cursor advances only across a proven contiguous boundary; gaps left by older
// binaries continue through the bounded pruneFrozenStateRoots fallback.
func (r *Runner) fastForwardDirectStateRootPruneStage(start, end uint64) error {
	if r == nil || r.chain == nil || r.chain.DB() == nil || end < start {
		return nil
	}
	current, ok, err := rawdb.ReadStageProgressRow(r.chain.DB(), rawdb.StageChainFreezerStateRootPrune)
	if err != nil {
		return err
	}
	contiguous := !ok && start == 0
	if ok && current.HasBlockHash && current.BlockNum < ^uint64(0) && current.BlockNum+1 == start {
		contiguous = true
	}
	if !contiguous {
		return nil
	}
	_, err = r.writeChainFreezerStateRootPruneStage(end)
	return err
}

func (r *Runner) fastForwardDirectBlockHashPruneStage(start, end uint64, blockHashes []tcommon.Hash) error {
	if r == nil || r.chain == nil || r.chain.DB() == nil || end < start {
		return nil
	}
	if len(blockHashes) == 0 || uint64(len(blockHashes)-1) != end-start {
		return nil
	}
	for i, hash := range blockHashes {
		if binary.BigEndian.Uint64(hash[:8]) != start+uint64(i) {
			return nil
		}
	}
	current, ok, err := rawdb.ReadStageProgressRow(r.chain.DB(), rawdb.StageChainFreezerBlockHashPrune)
	if err != nil {
		return err
	}
	contiguous := !ok && start == 0
	if ok && current.HasBlockHash && current.BlockNum < ^uint64(0) && current.BlockNum+1 == start {
		contiguous = true
	}
	if !contiguous {
		return nil
	}
	_, err = r.writeChainFreezerBlockHashPruneStage(end)
	return err
}

func (r *Runner) writeChainFreezerBlockHashPruneStage(blockNum uint64) (bool, error) {
	return r.writeHashBoundStage(rawdb.StageChainFreezerBlockHashPrune, blockNum)
}

// pruneFrozenBlockHashes incrementally removes legacy hot bh-<hash> lookup
// rows covered by the local ancient bodies table. Because TRON BlockIDs carry
// their big-endian height in hash[0:8], deleting a contiguous frozen block
// range needs no ancient body reads and issues a single Pebble range tombstone.
func (r *Runner) pruneFrozenBlockHashes(upTo uint64) error {
	if r == nil || r.chain == nil || r.chain.DB() == nil || r.freezer == nil {
		return nil
	}
	current, hasCurrent, err := rawdb.ReadStageProgressRow(r.chain.DB(), rawdb.StageChainFreezerBlockHashPrune)
	if err != nil {
		return err
	}
	expiredFloor, err := r.resolveBlockExpiryFloor()
	if err != nil {
		return err
	}
	start := uint64(0)
	if r.blockExpiryEnabled() {
		start = 1
	}
	if expiredFloor > start {
		start = expiredFloor
	}
	if hasCurrent {
		if current.BlockNum > upTo {
			return fmt.Errorf("freezer: %s stage %d is ahead of local ancient head %d", rawdb.StageChainFreezerBlockHashPrune, current.BlockNum, upTo)
		}
		if current.HasBlockHash {
			if current.BlockNum < expiredFloor {
				if current.BlockNum == upTo {
					return nil
				}
				if next := current.BlockNum + 1; next > start {
					start = next
				}
			} else {
				canonicalHash, ok, err := r.chain.ReadBlockHashByNumberStrict(current.BlockNum)
				if err != nil {
					return fmt.Errorf("freezer: read canonical hash for %s stage %d: %w", rawdb.StageChainFreezerBlockHashPrune, current.BlockNum, err)
				}
				if !ok || canonicalHash == (tcommon.Hash{}) {
					return fmt.Errorf("freezer: cannot resolve block hash for %s stage %d", rawdb.StageChainFreezerBlockHashPrune, current.BlockNum)
				}
				if current.BlockHash != canonicalHash {
					return fmt.Errorf("freezer: %s stage %d hash %x does not match canonical hash %x", rawdb.StageChainFreezerBlockHashPrune, current.BlockNum, current.BlockHash, canonicalHash)
				}
				if current.BlockNum == upTo {
					return nil
				}
				if next := current.BlockNum + 1; next > start {
					start = next
				}
			}
		} else if current.BlockNum > start {
			start = current.BlockNum
		}
	}
	if start > upTo {
		return nil
	}
	limit := frozenBlockHashPruneChunkBlocks
	if r.cfg.BatchBlocks > 0 && r.cfg.BatchBlocks < defaultBatchBlocks {
		limit = r.cfg.BatchBlocks
	}
	end := upTo
	if end-start+1 > limit {
		end = start + limit - 1
	}
	if err := r.checkStopping(); err != nil {
		return err
	}
	hasStart, err := r.freezer.HasAncient(rawdb.AncientBlocksTable, start)
	if err != nil {
		return fmt.Errorf("freezer: check ancient block %d for bh- prune: %w", start, err)
	}
	if !hasStart {
		// Local ancient tail has been pruned past start; do not remove hot
		// bh-* rows that local ancient cannot serve.
		return nil
	}
	hasEnd, err := r.freezer.HasAncient(rawdb.AncientBlocksTable, end)
	if err != nil {
		return fmt.Errorf("freezer: check ancient block %d for bh- prune: %w", end, err)
	}
	if !hasEnd {
		return fmt.Errorf("freezer: ancient block %d is missing below ChainFreezer stage", end)
	}
	deleted, usedRange, err := rawdb.DeleteFrozenBlockHashesInRange(r.chain.DB(), start, end)
	if err != nil {
		return fmt.Errorf("freezer: delete frozen block hashes [%d,%d]: %w", start, end, err)
	}
	if _, err := r.writeChainFreezerBlockHashPruneStage(end); err != nil {
		return err
	}
	if deleted > 0 {
		log.Info("Pruned frozen hot block hash index",
			"from", start, "to", end, "deleted", deleted, "rangeDelete", usedRange)
		// Do NOT call synchronous db.Compact(startKey, limitKey) here:
		// manual L0..L6 compactions over ancient bh-* SSTs cannot be canceled
		// on SIGTERM and can stall Runner.Stop() for 10+ minutes. Pebble's
		// background compaction picker automatically reclaims DeleteRange
		// tombstones via RangeDeletionsBytesEstimate (fileCompensation).
	}
	return nil
}

func (r *Runner) verifiedStageBlock(stage rawdb.StageID) (uint64, bool, error) {
	if r == nil || r.chain == nil || r.chain.DB() == nil {
		return 0, false, nil
	}
	block, ok, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(
		r.chain.DB(),
		stage,
		r.chain.ReadBlockHashByNumberStrict,
	)
	if err != nil {
		return 0, false, fmt.Errorf("freezer: %w", err)
	}
	if !ok {
		return 0, false, nil
	}
	return block, true, nil
}

func (r *Runner) verifiedFinishStageBlock() (uint64, bool, error) {
	return r.verifiedStageBlock(rawdb.StageFinish)
}

func (r *Runner) writeChainFreezerStage(blockNum uint64) (bool, error) {
	return r.writeHashBoundStage(rawdb.StageChainFreezer, blockNum)
}

func (r *Runner) writeChainFreezerStateRootPruneStage(blockNum uint64) (bool, error) {
	return r.writeHashBoundStage(rawdb.StageChainFreezerStateRootPrune, blockNum)
}

func (r *Runner) writeHashBoundStage(stage rawdb.StageID, blockNum uint64) (bool, error) {
	db := r.chain.DB()
	expiredFloor, err := r.resolveBlockExpiryFloor()
	if err != nil {
		return false, err
	}
	if blockNum < expiredFloor {
		if current, ok, err := rawdb.ReadStageProgressRow(db, stage); err != nil {
			return false, err
		} else if ok && current.BlockNum >= blockNum {
			return false, nil
		}
		return false, nil
	}
	blockHash, ok, err := r.chain.ReadBlockHashByNumberStrict(blockNum)
	if err != nil {
		return false, fmt.Errorf("freezer: read canonical hash for %s stage %d: %w", stage, blockNum, err)
	}
	if !ok || blockHash == (tcommon.Hash{}) {
		return false, fmt.Errorf("freezer: cannot resolve block hash for %s stage %d", stage, blockNum)
	}
	current, ok, err := rawdb.ReadStageProgressRow(db, stage)
	if err != nil {
		return false, err
	}
	if ok && current.BlockNum > blockNum {
		return false, fmt.Errorf("freezer: %s stage %d is ahead of local ancient head %d", stage, current.BlockNum, blockNum)
	}
	if ok && current.BlockNum == blockNum && current.HasBlockHash {
		if current.BlockHash != blockHash {
			return false, fmt.Errorf("freezer: %s stage %d hash %x does not match canonical hash %x", stage, blockNum, current.BlockHash, blockHash)
		}
		return false, nil
	}
	if err := rawdb.WriteStageProgressWithHash(db, stage, blockNum, blockHash); err != nil {
		return false, err
	}
	return true, nil
}

// pruneFrozenStateRoots incrementally removes bsr- rows left by freezer
// versions that kept hash-keyed state roots hot. The same Config.BatchBlocks
// budget bounds migration work so an upgrade cannot monopolize one freezer
// pass. Ancient state-root presence is checked before every delete; the
// hash-bound progress row makes retries and restarts idempotent.
func (r *Runner) pruneFrozenStateRoots(upTo uint64) error {
	if r == nil || r.chain == nil || r.chain.DB() == nil || r.freezer == nil {
		return nil
	}
	current, hasCurrent, err := rawdb.ReadStageProgressRow(r.chain.DB(), rawdb.StageChainFreezerStateRootPrune)
	if err != nil {
		return err
	}
	expiredFloor, err := r.resolveBlockExpiryFloor()
	if err != nil {
		return err
	}
	start := uint64(0)
	if r.blockExpiryEnabled() {
		start = 1
	}
	if expiredFloor > start {
		start = expiredFloor
	}
	if hasCurrent {
		if current.BlockNum > upTo {
			return fmt.Errorf("freezer: %s stage %d is ahead of local ancient head %d", rawdb.StageChainFreezerStateRootPrune, current.BlockNum, upTo)
		}
		if current.HasBlockHash {
			if current.BlockNum < expiredFloor {
				if current.BlockNum == upTo {
					return nil
				}
				if next := current.BlockNum + 1; next > start {
					start = next
				}
			} else {
				canonicalHash, ok, err := r.chain.ReadBlockHashByNumberStrict(current.BlockNum)
				if err != nil {
					return fmt.Errorf("freezer: read canonical hash for %s stage %d: %w", rawdb.StageChainFreezerStateRootPrune, current.BlockNum, err)
				}
				if !ok || canonicalHash == (tcommon.Hash{}) {
					return fmt.Errorf("freezer: cannot resolve block hash for %s stage %d", rawdb.StageChainFreezerStateRootPrune, current.BlockNum)
				}
				if current.BlockHash != canonicalHash {
					return fmt.Errorf("freezer: %s stage %d hash %x does not match canonical hash %x", rawdb.StageChainFreezerStateRootPrune, current.BlockNum, current.BlockHash, canonicalHash)
				}
				if current.BlockNum == upTo {
					return nil
				}
				if next := current.BlockNum + 1; next > start {
					start = next
				}
			}
		} else if current.BlockNum > start {
			// Reprocess the legacy unbound boundary so it is upgraded to a
			// hash-bound row before later blocks are skipped.
			start = current.BlockNum
		}
	}
	if start > upTo {
		return nil
	}
	end := upTo
	if limit := r.cfg.BatchBlocks; limit > 0 && end-start+1 > limit {
		end = start + limit - 1
	}
	count := end - start + 1
	blockHashes := make([]tcommon.Hash, count)
	hotRoots := make([][]byte, count)
	hasHot := make([]bool, count)
	anyHot := false
	for number := start; ; number++ {
		// No mutation occurs until the complete hash slice is validated, so an
		// interrupted migration can simply restart from its persisted stage.
		if err := r.checkStopping(); err != nil {
			return err
		}
		blockHash, ok, err := r.chain.ReadBlockHashByNumberStrict(number)
		if err != nil {
			return fmt.Errorf("freezer: read canonical hash for frozen block %d while pruning state roots: %w", number, err)
		}
		if !ok || blockHash == (tcommon.Hash{}) {
			return fmt.Errorf("freezer: cannot resolve canonical hash for frozen block %d while pruning state roots", number)
		}
		idx := number - start
		blockHashes[idx] = blockHash
		hotRoot, okHot, hotErr := rawdb.ReadHotBlockStateRootRaw(r.chain.DB(), blockHash)
		if hotErr != nil {
			return fmt.Errorf("freezer: read hot state root for frozen block %d: %w", number, hotErr)
		}
		if okHot {
			hotRoots[idx] = hotRoot
			hasHot[idx] = true
			anyHot = true
		}
		if number == end {
			break
		}
	}
	deleteMask := make([]bool, count)
	seen := make([]bool, count)
	verifiedUncached, verifyErr := r.verifyPersistentStateRoots(start, end+1, func(blockNum uint64, ancientRoot []byte) error {
		if err := validateFreezerStateRootRaw(blockNum, ancientRoot); err != nil {
			return err
		}
		idx := blockNum - start
		seen[idx] = true
		if !hasHot[idx] {
			return nil
		}
		// Compare uncached persistent replacement byte-for-byte against hot
		// bsr-* before authorizing deletion; empty (0-byte) placeholders
		// preserve hot bsr-*, and 32-byte value mismatches fail closed (R25-P1-8).
		if len(ancientRoot) == tcommon.HashLength {
			if !bytes.Equal(ancientRoot, hotRoots[idx]) {
				return fmt.Errorf("freezer: ancient state root %d value mismatch vs hot copy", blockNum)
			}
			deleteMask[idx] = true
		} else if binary.BigEndian.Uint64(blockHashes[idx][:8]) != blockNum {
			r.preservedNonCanonicalSR.Store(true)
		}
		return nil
	})
	if verifyErr != nil {
		return fmt.Errorf("freezer: verify persistent ancient state roots [%d,%d]: %w", start, end, verifyErr)
	}
	if !verifiedUncached {
		// Uncached persistent verification is unavailable: still probe ancient
		// state roots so missing, invalid-length, or mismatched values fail
		// closed, but preserve ALL hot bsr-* rows until uncached verification
		// is available (R25-P1-3).
		for number := start; ; number++ {
			if err := r.checkStopping(); err != nil {
				return err
			}
			ancientRoot, err := r.freezer.Ancient(rawdb.AncientStateRootsTable, number)
			if err != nil {
				if errors.Is(err, rawdb.ErrNotInAncient) || errors.Is(err, rawdbfreezer.ErrOutOfBounds) {
					return fmt.Errorf("freezer: ancient state root %d is missing below ChainFreezer stage", number)
				}
				return fmt.Errorf("freezer: read ancient state root %d before prune: %w", number, err)
			}
			if err := validateFreezerStateRootRaw(number, ancientRoot); err != nil {
				return err
			}
			idx := number - start
			if hasHot[idx] && len(ancientRoot) == tcommon.HashLength && !bytes.Equal(ancientRoot, hotRoots[idx]) {
				return fmt.Errorf("freezer: ancient state root %d value mismatch vs hot copy", number)
			}
			if number == end {
				break
			}
		}
		if anyHot {
			return nil
		}
		_, err = r.writeChainFreezerStateRootPruneStage(end)
		return err
	}
	hashes := make([]tcommon.Hash, 0, count)
	for i := uint64(0); i < count; i++ {
		if !seen[i] {
			return fmt.Errorf("freezer: ancient state root %d is missing below ChainFreezer stage", start+i)
		}
		if deleteMask[i] {
			hashes = append(hashes, blockHashes[i])
		}
	}
	if len(hashes) > 0 {
		if err := rawdb.DeleteFrozenBlockStateRoots(r.chain.DB(), hashes); err != nil {
			return fmt.Errorf("freezer: delete frozen state roots [%d,%d]: %w", start, end, err)
		}
	}
	_, err = r.writeChainFreezerStateRootPruneStage(end)
	return err
}

// loop is the goroutine. Fires once on Start so a fresh-install backlog
// begins draining without waiting an interval, then ticks on
// cfg.Interval until quit is signalled.
func (r *Runner) loop() {
	defer close(r.done)
	defer r.resetTransactionIndexBudget()
	defer r.clearDirectV2Retry()

	passStart := time.Now()
	if frozen, err := r.OnePass(); err != nil {
		if errors.Is(err, errRunnerStopping) {
			return
		}
		log.Warn("Initial freeze pass failed", "err", err)
	} else if frozen > 0 {
		r.logFrozenBlocks("initial", frozen, time.Since(passStart))
	}
	if _, err := r.maintainTransactionIndexScheduled(); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, errRunnerStopping) {
		log.Warn("Initial tx-index maintenance failed", "err", err)
	}

	ticker := time.NewTicker(r.cfg.Interval)
	defer ticker.Stop()
	indexTimer := time.NewTimer(time.Hour)
	indexTimer.Stop()
	defer indexTimer.Stop()
	var indexRetry <-chan time.Time
	resetIndexRetry := func() {
		if !indexTimer.Stop() {
			select {
			case <-indexTimer.C:
			default:
			}
		}
		indexRetry = nil
		if deadline := r.transactionIndexRetryDeadline(); r.cfg.TransactionIndexLoadProbe != nil && !deadline.IsZero() {
			indexTimer.Reset(transactionIndexRetryDelay(deadline, time.Now()))
			indexRetry = indexTimer.C
		}
	}
	resetIndexRetry()
	directTimer := time.NewTimer(time.Hour)
	directTimer.Stop()
	defer directTimer.Stop()
	var directRetry <-chan time.Time
	resetDirectRetry := func() {
		if !directTimer.Stop() {
			select {
			case <-directTimer.C:
			default:
			}
		}
		directRetry = nil
		if deadline := r.directV2RetryDeadline(); !deadline.IsZero() {
			directTimer.Reset(directV2RetryDelay(deadline, time.Now()))
			directRetry = directTimer.C
		}
	}
	resetDirectRetry()
	for {
		// Give shutdown priority over an already-buffered ticker or requested
		// pass. The second check inside OnePass closes the remaining select race.
		select {
		case <-r.quit:
			return
		default:
		}
		select {
		case <-r.quit:
			return
		case <-ticker.C:
			passStart := time.Now()
			if frozen, err := r.OnePass(); err != nil {
				if errors.Is(err, errRunnerStopping) {
					return
				}
				log.Warn("Freeze pass failed", "err", err)
			} else if frozen > 0 {
				r.logFrozenBlocks("scheduled", frozen, time.Since(passStart))
			}
			if _, err := r.maintainTransactionIndexScheduled(); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, errRunnerStopping) {
				log.Warn("Tx-index maintenance failed", "err", err)
			}
			resetIndexRetry()
			resetDirectRetry()
		case <-indexRetry:
			// Retry only the due index quantum. Re-running the body publisher
			// first would always give it the lease and renew its recovery window.
			if r.cfg.SyncActive != nil && r.cfg.SyncActive() {
				if _, err := r.MaintainTransactionIndexOnce(); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, errRunnerStopping) {
					log.Warn("Scheduled tx-index maintenance failed", "err", err)
				}
			} else {
				r.resetTransactionIndexBudget()
			}
			resetIndexRetry()
			resetDirectRetry()
		case <-directRetry:
			directRetry = nil
			if r.checkStopping() != nil {
				return
			}
			if r.takeDirectV2Retry(time.Now()) {
				// The independent index timer intentionally does not run the
				// body publisher first. Preserve that priority when both are due;
				// rearm/drain its old ready channel before returning to select.
				if deadline := r.transactionIndexRetryDeadline(); !deadline.IsZero() && !time.Now().Before(deadline) {
					if r.cfg.SyncActive != nil && r.cfg.SyncActive() {
						if _, err := r.MaintainTransactionIndexOnce(); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, errRunnerStopping) {
							log.Warn("Due tx-index maintenance failed", "err", err)
						}
					} else {
						r.resetTransactionIndexBudget()
					}
					resetIndexRetry()
				}
				if r.checkStopping() != nil {
					return
				}
				passStart := time.Now()
				if frozen, err := r.OnePass(); err != nil {
					if errors.Is(err, errRunnerStopping) {
						return
					}
					log.Warn("Direct admission retry failed", "err", err)
				} else if frozen > 0 {
					r.logFrozenBlocks("retry", frozen, time.Since(passStart))
				}
				resetIndexRetry()
			}
			resetDirectRetry()
		case <-r.wake:
			passStart := time.Now()
			if frozen, err := r.OnePass(); err != nil {
				if errors.Is(err, errRunnerStopping) {
					return
				}
				log.Warn("Requested freeze pass failed", "err", err)
			} else if frozen > 0 {
				r.logFrozenBlocks("requested", frozen, time.Since(passStart))
			}
			if _, err := r.maintainTransactionIndexScheduled(); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, errRunnerStopping) {
				log.Warn("Requested tx-index maintenance failed", "err", err)
			}
			resetIndexRetry()
			resetDirectRetry()
		}
	}
}

// blockNamespacePrefix is the `b-` prefix mirrored from
// core/rawdb/schema.go. Duplicated as a package-private constant so the
// freezer package doesn't have to reach into rawdb's private symbol set.
// rawdb's `blockPrefix` is package-private and the slice-1 schema is
// stable enough that mirroring is safer than exposing it. A future slice
// that changes the prefix must update both places.
var blockNamespacePrefix = []byte("b-")

// rawdbAncient* aliases rawdb's per-table ancient name constants so the
// runner, chain accessors, and snapshot installer stay on one table layout.
const (
	rawdbAncientBlocks     = rawdb.AncientBlocksTable
	rawdbAncientTxInfos    = rawdb.AncientTxInfosTable
	rawdbAncientStateRoots = rawdb.AncientStateRootsTable
)

// FreezerTableSet returns the table-name/config map the runner expects
// when opening the freezer. Used by cmd/gtron in the NewFreezer call so
// the slice 3 wiring doesn't have to coin its own list — it must stay
// synced with the runner's table-name constants above.
//
// Compression is Snappy for `bodies` (proto blobs compress well) and
// `tx_infos`; raw bytes for `state_roots` because 32-byte payloads
// already sit below Snappy's per-row overhead. All three tables are marked
// prunable so minimal-mode retention can advance the ancient virtual tail
// consistently across chain bodies, tx infos, and state roots.
func FreezerTableSet() map[string]rawdbfreezer.TableConfig {
	return map[string]rawdbfreezer.TableConfig{
		rawdbAncientBlocks:     {NoSnappy: false, Prunable: true},
		rawdbAncientTxInfos:    {NoSnappy: false, Prunable: true},
		rawdbAncientStateRoots: {NoSnappy: true, Prunable: true},
	}
}

// errMissingBlock signals a solidified block missing from Pebble — a
// hard invariant violation that should never happen in a healthy node.
// Wrapped as a typed error so test assertions can distinguish it from a
// generic freezer-write failure.
func errMissingBlock(n uint64) error {
	return &MissingBlockError{Number: n}
}

// MissingBlockError is returned by OnePass when a solidified block's
// `b-<num>` row is missing from Pebble. Surfaces an actionable detail
// (the block number) rather than a generic error string so an operator
// reading logs can correlate with the rest of their state.
type MissingBlockError struct {
	Number uint64
}

func (e *MissingBlockError) Error() string {
	return "freezer: solidified block missing from KV store (num=" + itoa(e.Number) + ")"
}

// itoa avoids pulling fmt/strconv for the one error-format call site.
// Bounded loop — block numbers fit in 20 digits.
func itoa(n uint64) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

// Compile-time assertion that *Runner satisfies node.Lifecycle. Avoids a
// dep on the node package; the interface is two methods (Start + Stop)
// and Go's structural typing catches drift at the registration call site
// in cmd/gtron.
var _ interface {
	Start() error
	Stop() error
} = (*Runner)(nil)

// ErrRunnerDisabled is a sentinel returned by callers that want to
// signal "the runner was constructed but is operating in no-op mode".
// Slice 3 doesn't surface this anywhere internally — kept exported for a
// future RPC layer that wants to differentiate "no freezer attached"
// from "freezer attached but cfg.Enabled=false".
var ErrRunnerDisabled = errors.New("freezer runner disabled")
