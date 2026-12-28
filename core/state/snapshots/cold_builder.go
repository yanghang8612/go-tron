package snapshots

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

var coldSnapshotLog = gtronlog.NewModule("state/snapshots")

// testBeforeColdPublicationHook is a test-only seam invoked immediately before
// cold-builder manifest integration so tests can force verified-stat cache
// misses and observe exact publication hashing and directory-sync counts.
var testBeforeColdPublicationHook func(dir string)

const (
	defaultColdSnapshotInterval    = time.Minute
	defaultColdSnapshotBatchBlocks = uint64(5_000)
	// Match Erigon's current default aggregation step. TRON still ends a cold
	// step on a complete block boundary and retains BatchBlocks as a second cap.
	defaultColdSnapshotBatchTxNums = uint64(390_625)
	defaultColdSnapshotMetrics     = "state/snapshot/cold/"
	coldSnapshotCatchupRateReset   = 15 * time.Minute
	coldSnapshotPublishLogInterval = 30 * time.Second
	// Preserve a material positive-progress slice after the busy liveness
	// watermark without implying that the watermark strictly bounds debt. Under
	// the production 3s/1m catch-up controls this also turns a full build into a
	// smaller duty-cycle slice.
	maxForcedBusyBatchDivisor = uint64(4)
	// A forced-busy history build targets one part work followed by four parts
	// importer-only recovery. Production's one-minute catch-up interval clamps
	// that recovery to 30s..60s; shorter test configurations scale the same
	// bounds proportionally instead of inheriting wall-clock constants.
	forcedBusyRecoveryWorkMultiplier     = int64(4)
	coldSnapshotDutyCyclePPM             = uint64(1_000_000)
	defaultSyncEventLogMinUncappedBlocks = uint64(4096)
	maxConsecutiveSyncEventOnlyPasses    = uint64(2)
)

// DefaultLatestBuildBlocks is the default latest-snapshot build cadence
// (~33h of TRON blocks). Coarse because latest builds full-scan every latest
// keyspace.
const DefaultLatestBuildBlocks = defaultColdSnapshotBatchBlocks * 8 // 40_000

// ChainSource is the narrow chain surface needed by the cold snapshot builder.
type ChainSource interface {
	DB() AggregatorDB
	LatestSolidifiedBlockNum() int64
}

// historySourceViewSource optionally pins a single canonical history-source
// generation across cutoff selection, all history scans, and publication.
// Other datasets continue to read the canonical chain database directly.
type historySourceViewSource interface {
	AcquireStateHistorySourceView(context.Context) (AggregatorDB, func() error, error)
}

type canonicalHashSource interface {
	CanonicalBlockHash(blockNum uint64) (common.Hash, bool)
}

type canonicalHashLookupSource interface {
	CanonicalBlockHashStrict(blockNum uint64) (common.Hash, bool, error)
}

type syncRemainingSource interface {
	SyncRemainingBlocks() (uint64, bool)
}

// latestSnapshotSource pins source tables and complete HEAD at one drained cut.
type latestSnapshotSource interface {
	AcquireStateLatestSnapshot(context.Context) (pointread.KeyValueSnapshot, rawdb.StateCommitmentHead, error)
}

// Config controls the cold history snapshot builder lifecycle.
type Config struct {
	Dir            string
	Enabled        bool
	HistoryDataset SegmentDataset
	Interval       time.Duration
	HistoryWindow  uint64
	BatchBlocks    uint64
	// BatchTxNums bounds one base history step by transaction-number span.
	// The selected range always includes a complete final block, so a single
	// dense block may exceed the target. BatchBlocks independently caps sparse
	// ranges whose txNum frontier advances slowly.
	BatchTxNums uint64
	// MinSteadyBatchBlocks and MinSteadyBatchTxNums coalesce tiny steady-state
	// tip publications when historical sync is idle and storage is not under
	// pressure. A steady-state batch is published once either configured floor
	// is reached (or immediately under storage pressure / active sync). Zero
	// disables coalescing, preserving immediate publication for small tests.
	MinSteadyBatchBlocks   uint64
	MinSteadyBatchTxNums   uint64
	CompactMaxSteps        uint64
	RetainObsoleteSegments bool
	// CatchupBuildMinInterval rate-limits history collation while sync is
	// active. One bounded batch may start per interval unless ready adaptive
	// catch-up below is enabled and its lag threshold is exceeded. A pass forced
	// through the busy liveness watermark uses an independently measured recovery
	// between one-half and one full interval. Once sync is inactive the backlog
	// drains immediately; zero preserves the unthrottled behavior used by offline
	// tooling and tests.
	CatchupBuildMinInterval time.Duration
	// Throughput is explicitly opted into; balanced preserves existing scheduling.
	HistoryCatchupMode HistoryCatchupMode
	// Shared read acceleration is opt-in and selected per admitted batch from
	// fresh resources. Resource fallback retains ordinary serial progress.
	HistorySharedReadWorkers int
	HistorySharedChunkCache  bool
	HistoryReadResourceProbe func() HistoryReadResources
	// HistoryLoadProbe reports fresh engine/device pressure without scanning
	// application rows. Throughput uses it to size online work by observed
	// density; hard write pressure also protects all other cold build paths.
	HistoryLoadProbe func() maintenance.StoragePressure
	// HistoryRecoveryLoadProbe is an optional metadata-only observation: cached
	// device state plus current engine pressure, without proc/device refresh.
	// It may update pressure during an existing recovery deadline, never grant
	// admission or shorten that deadline. Nil disables recovery observation.
	HistoryRecoveryLoadProbe func() maintenance.StoragePressure
	// ParallelHistoryEventReady permits two independent builders only when a
	// bounded, concurrency-safe probe observes fresh CPU and memory headroom.
	// Nil preserves serial construction. Storage, sync and shared-lease checks
	// apply independently; this callback never grants maintenance admission.
	ParallelHistoryEventReady func() bool
	// CatchupUnthrottledLagBlocks bypasses CatchupBuildMinInterval while sync is
	// active, importer admission is ready, and more than this many complete
	// hot-history blocks are ready to be published. Each build remains bounded by
	// BatchBlocks/BatchTxNums, and the ordered SnapshotLifecycle still runs
	// freezer/prune maintenance after every published batch. Zero preserves the
	// fixed-interval behavior.
	CatchupUnthrottledLagBlocks uint64
	// CatchupHeavyWorkCooldown shortens the recovery window installed after an
	// accelerated history or independent sidecar catch-up build. It does not
	// bypass a lease or cooldown already in force. Zero keeps the HeavyWorkGate
	// default, which preserves the normal recovery window near the tip and for
	// every other maintenance subsystem.
	CatchupHeavyWorkCooldown time.Duration
	// HeavyWorkGate prevents history/accessor construction from overlapping
	// optional freezer compression and index maintenance in the same process.
	// Losing non-blocking admission defers the pass to its normal cadence.
	HeavyWorkGate *maintenance.HeavyWorkGate
	// LatestBuildBlocks is the minimum number of solidified blocks that must
	// elapse between production latest-snapshot builds. 0 disables the latest
	// build pass entirely. Latest builds are full-keyspace scans, so all latest
	// datasets share this single coarse cadence rather than rebuilding every tick.
	LatestBuildBlocks uint64
	// DeferLatestBuildWhileSyncing prevents the full-keyspace latest snapshot
	// scan from competing with an active historical sync session. The regular
	// lifecycle/sync-complete wake builds it once the importer is idle.
	DeferLatestBuildWhileSyncing bool
	// DeferHistoryBuildWhileSyncing prevents state-history compression and its
	// mandatory history accessors from competing with a node that is farther
	// behind than HistoryWindow while the cold backlog remains below
	// MaxDeferredHistoryBlocks. The ordered lifecycle drains the bounded backlog
	// immediately once sync enters the recent hot window.
	DeferHistoryBuildWhileSyncing bool
	// MaxDeferredHistoryBlocks caps how much authoritative hot history may pile
	// up while deep sync defers cold construction before SyncBuildReady is
	// consulted. Once the cap is exceeded, bounded accelerated passes resume
	// while the importer has maintenance capacity. Zero uses HistoryWindow,
	// preserving the historical bounded default.
	MaxDeferredHistoryBlocks uint64
	// MaxBusyDeferredHistoryBlocks is a liveness watermark while SyncBuildReady
	// reports that the foreground importer is busy. Exceeding it forces bounded
	// positive progress so cold history cannot be starved forever; it is not a
	// strict backlog bound because the importer may create debt faster than a
	// forced-busy batch drains it. Zero (or a value below
	// MaxDeferredHistoryBlocks) collapses to MaxDeferredHistoryBlocks and
	// preserves the historical immediate-over-watermark behavior.
	MaxBusyDeferredHistoryBlocks uint64
	// SyncBuildReady is a fast, concurrency-safe admission callback for history
	// construction while sync is active and backlog exceeds the soft cap. Nil
	// preserves the historical immediate-over-cap behavior. The busy liveness
	// watermark still guarantees positive progress when it returns false, but
	// through an adaptive smaller batch and minimum importer recovery interval
	// rather than a full busy build.
	SyncBuildReady func() bool
	// BusyHistoryBuildReady reports fresh CPU, runtime and memory headroom for
	// throughput history between the soft and busy watermarks. Nil preserves
	// importer-only admission. This opportunity still requires fresh low-latency
	// storage and a shared heavy-work lease, and uses the forced-busy batch and
	// complete recovery budget; it never makes the importer ready or unthrottled.
	BusyHistoryBuildReady func() bool
	// HistoryPressureProbe must be a bounded, concurrency-safe cached probe.
	// Missing measurements do not imply zero bytes. Thresholds are scheduling
	// signals, not a bound on write amplification or a filesystem space guard.
	HistoryPressureProbe     func(context.Context) (HistoryPressure, error)
	HistoryPressureHotBytes  uint64
	HistoryPressureFreeBytes uint64
	MinHistoryBuildFreeBytes uint64
	// MaxCompactionPasses bounds merges in a lifecycle pass. Zero retains the
	// standalone runner's historical drain behavior; production sets one.
	MaxCompactionPasses uint64
	// DeferDerivedSidecarsWhileSyncing lets bounded state-history compression
	// continue during an active sync without also materializing EventLog,
	// balance-trace, or section-bloom sidecars. Those rebuildable datasets are
	// caught up independently, from their manifest coverage to the verified
	// StageSnapshotBuild boundary, once sync is idle. Their hot source rows stay
	// protected because each sidecar pruner requires matching cold coverage.
	// BuildEventLogsWhileSyncing may exempt event logs when direct V2 depends on
	// them; balance traces and section blooms remain deferred.
	DeferDerivedSidecarsWhileSyncing bool
	// BuildEventLogsWhileSyncing keeps the event-log coverage required by the
	// direct V2 freezer moving while the remaining rebuildable sidecars stay
	// deferred. This is only needed when frozen transaction receipts externalize
	// their logs into the authenticated event-log snapshot.
	BuildEventLogsWhileSyncing bool
	// EventLogIndependentFrontier lets direct V2 prepare its next required event
	// range independently of state-history publication. Its source cap is the
	// minimum of solid, hash-verified Finish and SyncEventLogTargetBlock. Missing
	// Finish/target never falls back to HEAD or SnapshotBuild.
	EventLogIndependentFrontier bool
	// SyncEventLogCatchupBlocks bounds one sync-time event-log catch-up range.
	// Production aligns this with the direct V2 freezer segment size so every
	// successful build can unblock at least one complete freezer segment. Zero
	// falls back to BatchBlocks.
	SyncEventLogCatchupBlocks uint64
	// SyncEventLogMinUncappedBlocks is the minimum forward block gap required
	// before EventLogIndependentFrontier catch-up builds an event-log segment
	// while the chain head has not yet reached SyncEventLogTargetBlock (i.e.
	// before the next V2 freezer segment can be frozen). Zero scales
	// automatically to min(4096, SyncEventLogCatchupBlocks/16) when
	// SyncEventLogCatchupBlocks >= 1024 (and 0 for smaller test configs).
	SyncEventLogMinUncappedBlocks uint64
	// SyncEventLogTargetBlock returns the inclusive event-log block required by
	// the next direct-V2 freezer segment. With EventLogIndependentFrontier,
	// the target also applies while idle. Sync-time catch-up does not run past it
	// even when state history is much farther ahead. The
	// freezer advance hook wakes the lifecycle after consuming the prepared
	// segment, producing an explicit sidecar -> freezer handoff instead of letting
	// consecutive event-log builds monopolize the shared heavy-work gate.
	// deferred means the target could not be observed without waiting for a
	// running freezer writer. It must defer the pass, rather than remove the cap.
	SyncEventLogTargetBlock func() (target uint64, valid, deferred bool)
	// BuildSectionBlooms builds full-section cold section-bloom sidecars once
	// the state-history cutoff has fully covered the source block section.
	BuildSectionBlooms bool
	// BuildBalanceTraces builds cold balance-trace sidecars for the same block
	// range as a newly published state-history segment, but only when every
	// canonical block in that range already has a matching hot BlockBalanceTrace.
	BuildBalanceTraces bool
	// BuildEventLogs builds registered cold event-log sidecars for the same
	// block range as each newly published state-history segment.
	BuildEventLogs bool
	// CompactEventLogs enables gated background merging of legacy/small
	// event-log pairs into 65k-block V6 segments + V3 compact filter indexes.
	CompactEventLogs   bool
	EventLogCompaction EventLogCompactionConfig
	// EventLogTxHashResolver resolves canonical transaction hashes from local
	// chain block bodies when reading txDict-free V8 event-log segments.
	EventLogTxHashResolver EventLogTxHashResolver
	// ColdChainVerificationCache carries the exact locally built event-log and
	// index pair into the chain-freezer lifecycle's semantic-proof cache. Only
	// outputs active in the newly published manifest are recorded; a restart
	// still authenticates their complete SHA-256 identities.
	ColdChainVerificationCache *ChainFreezerVerificationCache
	// ETL configures sorted scratch ingestion for derived cold sidecar builds
	// launched by this lifecycle pass. Zero values preserve collector defaults.
	ETL RestoreETLOptions
	// CatalogSigningKey optionally lets SnapshotLifecycle sign the final active
	// production manifest after a lifecycle pass. CatalogChain identifies the
	// chain served by that catalog.
	CatalogSigningKey ed25519.PrivateKey
	CatalogChain      *ChainIdentity
	// MetricsNamespace prefixes the cold-build production gauges. Tests may
	// override it so process-global metric registrations remain isolated.
	MetricsNamespace string
}

// PassResult describes a single cold snapshot builder pass.
type PassResult struct {
	historyPriorRecoveryDeadline int64

	HistoryPressure       HistoryPressure
	HistoryPressureActive bool
	HistorySpaceDeferred  bool
	BeforeMergeDuration   time.Duration
	// Metadata durations identify measured manifest/catalogue operations which
	// do not scale with this batch's rows. They affect density estimation only;
	// complete maintenance, including these operations, still earns recovery.
	HistoryMetadataDuration     time.Duration
	BeforeMergeMetadataDuration time.Duration
	// BeforeMergeHistoryGCDuration is the separately timed shared-chunk GC
	// portion of BeforeMergeDuration, disjoint from metadata and current-batch
	// hot-row pruning. Only row-density estimation excludes this independent
	// bucket sweep; complete maintenance/recovery still charges its full cost.
	BeforeMergeHistoryGCDuration time.Duration
	Built                        bool
	HistorySteadyCoalesced       bool
	HistoryDeferred              bool
	HistoryRateLimited           bool
	HistoryAccelerated           bool
	// HistoryForcedBusy selects bounded work and recovery despite a busy
	// importer, admitted by the liveness watermark, hot-storage pressure, or
	// throughput resource headroom. It never selects ready/unthrottled work.
	// Throughput adapts both range limits by observed density; balanced retains
	// its smaller forced batch. Atomic history publication is unchanged.
	HistoryForcedBusy bool
	// HistoryModerateL0 latches the independently admitted serial 60% lane for
	// this pass, including provisional and complete outer maintenance recovery.
	HistoryModerateL0 bool
	// HistoryBusyResourceReady identifies the resource opportunity between the
	// soft and busy watermarks. It is a policy decision, not a heavy-work lease:
	// a deadline or the shared gate can still defer this candidate.
	HistoryBusyResourceReady bool
	// HistoryBusyResourceDeferred requests only an independent resource
	// observation after BusyHistoryObservationInterval, never a full pass or a
	// replacement for an existing maintenance recovery deadline.
	HistoryBusyResourceDeferred bool
	// HistoryRecoveryObservation requests the same short timer in observation-
	// only mode. This mode cannot request a full pass, even after recovery.
	HistoryRecoveryObservation bool
	historyBusyObservationID   uint64
	// HistoryAdmissionChecked and HistoryAdmissionReady expose the importer
	// capacity decision independently from the busy-watermark override.
	HistoryAdmissionChecked bool
	HistoryAdmissionReady   bool
	HistoryGateDeferred     bool
	HistoryRetryAfter       time.Duration
	// HistoryRetryDeadline is the absolute monotonic deadline behind
	// HistoryRetryAfter. OnePassContext refreshes the relative duration after all
	// compaction/latest work so lifecycle scheduling never waits the same recovery
	// window twice.
	HistoryRetryDeadline time.Time
	// HistoryBatchBlocks/TxNums are the selected complete-block range. They are
	// populated only after rate and resource admission succeeds.
	HistoryBatchBlocks uint64
	HistoryBatchTxNums uint64
	// HistoryBuildAttempted is set only after heavy-work admission, immediately
	// before the first potentially expensive history read. It remains set when a
	// later build/publish/stage operation fails.
	HistoryBuildAttempted bool
	// HistoryEventParallel describes the last admitted build topology. Individual
	// history/event durations overlap; BuildDuration remains their actual wall time.
	HistoryEventParallel      bool
	HistorySharedReadWorkers  int
	HistorySharedChunkCache   bool
	HistoryReadFallbackReason uint8
	HistoryDebtBlocks         uint64
	HistoryDebtGrowth         int64
	// HistoryMinRecovery is the importer-only recovery window selected after a
	// forced-busy build. It is used by the next admission and for duty-cycle
	// observability.
	HistoryMinRecovery          time.Duration
	HistoryMaintenanceDuration  time.Duration
	HistoryRecoveryCost         time.Duration
	HistoryLoadDeferred         bool
	HistoryEventAttempted       bool
	historyWasSyncing           bool
	historyEventBatchBlocks     uint64
	historyEventBuiltBytes      uint64
	historyStateBuiltBytes      uint64
	historyIndependentEventPair bool
	historyCompletionPending    bool
	historyMaintenanceID        uint64
	LatestBuilt                 bool
	LatestDeferred              bool
	Compaction                  HistoryCompactionResult
	FromTxNum                   uint64
	ToTxNum                     uint64
	FromBlock                   uint64
	ToBlock                     uint64
	CutoffBlock                 uint64
	EligibleCutoffBlock         uint64
	PublishedBlock              uint64
	SolidifiedBlock             uint64
	PreviousVisibleTx           uint64
	Segment                     SegmentRef
	Segments                    []SegmentRef
	SectionBloomBuilt           bool
	BalanceTraceBuilt           bool
	EventLogBuilt               bool
	// DerivedSidecarCatchup reports that this pass published at least one
	// sidecar independently of a new state-history segment. Pending requests an
	// immediate bounded follow-up; Deferred records that sync or resource
	// admission deliberately left rebuildable sidecar debt in place.
	DerivedSidecarCatchup   bool
	DerivedSidecarsPending  bool
	DerivedSidecarsDeferred bool
	EventLogFreezerHandoff  bool
	CatalogPublished        bool
	RetiredMetadataScanned  int
	RetiredMetadataRemoved  int
	RetiredMetadataDeferred string
	Manifest                *Manifest
	HistoryDuration         time.Duration
	BalanceTraceDuration    time.Duration
	EventLogDuration        time.Duration
	SectionBloomDuration    time.Duration
	DerivedSidecarDuration  time.Duration
	PublishDuration         time.Duration
	BuildDuration           time.Duration
	yieldWaitDuration       time.Duration
	CompactionDuration      time.Duration
	LatestDuration          time.Duration
}

// HistoryNeedsCatchup reports whether a successful bounded history build
// published less than the verified cutoff that was ready when the pass began.
func (r PassResult) HistoryNeedsCatchup() bool {
	return r.Built && r.PublishedBlock < r.EligibleCutoffBlock
}

// NeedsCatchup reports whether a bounded history or independent sidecar build
// made progress while leaving more ready work. A pass that made no progress
// never requests another run, which prevents temporarily incomplete hot
// sidecar ranges from spinning.
func (r PassResult) NeedsCatchup() bool {
	return r.HistoryNeedsCatchup() || ((r.Built || r.DerivedSidecarCatchup) && r.DerivedSidecarsPending)
}

// HistoryRetryRemaining converts the absolute retry deadline into a delay at
// the point a lifecycle schedules it. An elapsed deadline returns the smallest
// positive duration so existing timer-based callers retry immediately instead
// of falling back to their coarse maintenance ticker.
func (r PassResult) HistoryRetryRemaining(now time.Time) time.Duration {
	if r.HistoryRetryDeadline.IsZero() {
		return r.HistoryRetryAfter
	}
	remaining := r.HistoryRetryDeadline.Sub(now)
	if remaining <= 0 {
		return time.Nanosecond
	}
	return remaining
}

func (r *PassResult) extendHistoryRetryDeadline(now time.Time, after time.Duration) {
	if r == nil || after <= 0 {
		return
	}
	deadline := now.Add(after)
	if r.HistoryRetryDeadline.IsZero() || deadline.After(r.HistoryRetryDeadline) {
		r.HistoryRetryDeadline = deadline
	}
	r.HistoryRetryAfter = r.HistoryRetryRemaining(now)
}

func (r *PassResult) refreshHistoryRetry(now time.Time) {
	if r == nil || r.HistoryRetryDeadline.IsZero() {
		return
	}
	r.HistoryRetryAfter = r.HistoryRetryRemaining(now)
}

// Stats is a thread-safe snapshot of lifecycle progress.
type Stats struct {
	PassesCompleted         uint64
	PassErrors              uint64
	SegmentsBuilt           uint64
	SegmentsCompacted       uint64
	CompactionMerges        uint64
	CompactionCatchupDefers uint64
	BytesBuilt              uint64
	LastSolidified          uint64
	LastCutoffBlock         uint64
	LastEligibleCutoffBlock uint64
	LastPublishedBlock      uint64
	LastLagBlocks           uint64
	LastVisibleTxEnd        uint64
	LastFromTxNum           uint64
	LastToTxNum             uint64
	LastPassDuration        time.Duration
	// LastBuildDuration is the duration of the most recent successful history
	// build, not the eligibility-check latency of a later deferred pass.
	LastBuildDuration       time.Duration
	LastMaintenanceDuration time.Duration
	LastCompactionDuration  time.Duration
	LastCompactionMerges    uint64
	// LastCompactionDeferCode is the bounded numeric reason exported by
	// lastpass/compaction/defer_reason. See coldCompactionDeferReasonCode.
	LastCompactionDeferCode  uint64
	LastLatestDuration       time.Duration
	LatestDeferredSync       uint64
	HistoryDeferredSync      uint64
	HistoryRateLimitedSync   uint64
	HistoryAcceleratedBuilds uint64
	ForcedBusyPasses         uint64
	ForcedBusyAttempts       uint64
	ForcedBusyBuilds         uint64
	AdmissionChecks          uint64
	AdmissionReady           uint64
	AdmissionBusy            uint64
	BusyResourceAttempts     uint64
	BusyResourceBuilds       uint64
	HistoryGateDeferred      uint64
	LastBatchBlocks          uint64
	LastBatchTxNums          uint64
	LastForcedBatchBlocks    uint64
	LastForcedBatchTxNums    uint64
	LastForcedRecovery       time.Duration
	LastForcedDutyPPM        uint64
	LastForcedDebtBlocks     uint64

	// LastForcedDebtGrowth and the completion/rate fields below are sampled only
	// between successful forced-busy build completions. Admission and rate-limit
	// passes never overwrite them.
	LastForcedDebtGrowth          int64
	LastForcedCompletionInterval  time.Duration
	LastForcedGrossRateMilli      uint64
	LastForcedNetCatchupRateMilli int64

	DerivedSidecarsDeferred uint64
	DerivedSidecarCatchups  uint64
	EventLogFreezerHandoffs uint64
	LastLatestBuildBlock    uint64
}

type coldRunnerMetrics struct {
	passes                   *metrics.Gauge
	errors                   *metrics.Gauge
	segmentsBuilt            *metrics.Gauge
	segmentsCompacted        *metrics.Gauge
	compactionMerges         *metrics.Gauge
	compactionCatchupDefers  *metrics.Gauge
	bytesBuilt               *metrics.Gauge
	lastSolidified           *metrics.Gauge
	lastEligibleCutoff       *metrics.Gauge
	lastSelectedCutoff       *metrics.Gauge
	lastPublishedBlock       *metrics.Gauge
	lagBlocks                *metrics.Gauge
	lastVisibleTxEnd         *metrics.Gauge
	lastFromTxNum            *metrics.Gauge
	lastToTxNum              *metrics.Gauge
	lastPassDuration         *metrics.Gauge
	lastBuildDuration        *metrics.Gauge
	lastCompactionDuration   *metrics.Gauge
	lastCompactionMerges     *metrics.Gauge
	lastCompactionDeferCode  *metrics.Gauge
	lastLatestDuration       *metrics.Gauge
	latestDeferredSync       *metrics.Gauge
	historyDeferredSync      *metrics.Gauge
	historyRateLimitedSync   *metrics.Gauge
	historyAcceleratedBuilds *metrics.Gauge
	forcedBusyPasses         *metrics.Gauge
	forcedBusyAttempts       *metrics.Gauge
	forcedBusyBuilds         *metrics.Gauge
	admissionChecks          *metrics.Gauge
	admissionReady           *metrics.Gauge
	admissionBusy            *metrics.Gauge
	busyResourceAttempts     *metrics.Gauge
	busyResourceBuilds       *metrics.Gauge
	historyGateDeferred      *metrics.Gauge
	lastBatchBlocks          *metrics.Gauge
	lastBatchTxNums          *metrics.Gauge
	lastForcedBatchBlocks    *metrics.Gauge
	lastForcedBatchTxNums    *metrics.Gauge
	lastForcedRecovery       *metrics.Gauge
	lastMaintenanceDuration  *metrics.Gauge
	lastForcedDutyPPM        *metrics.Gauge
	lastForcedDebtBlocks     *metrics.Gauge
	lastForcedDebtGrowth     *metrics.Gauge

	lastForcedCompletionInterval  *metrics.Gauge
	lastForcedGrossRateMilli      *metrics.Gauge
	lastForcedNetCatchupRateMilli *metrics.Gauge

	derivedSidecarsDeferred *metrics.Gauge
	derivedSidecarCatchups  *metrics.Gauge
	eventLogFreezerHandoffs *metrics.Gauge
	lastLatestBuildBlock    *metrics.Gauge
}

func newColdRunnerMetrics(namespace string) coldRunnerMetrics {
	namespace = normalizeColdSnapshotMetricNamespace(namespace)
	return coldRunnerMetrics{
		passes:                   metrics.GetOrRegisterGauge(namespace+"passes", nil),
		errors:                   metrics.GetOrRegisterGauge(namespace+"errors", nil),
		segmentsBuilt:            metrics.GetOrRegisterGauge(namespace+"segments/built", nil),
		segmentsCompacted:        metrics.GetOrRegisterGauge(namespace+"segments/compacted", nil),
		compactionMerges:         metrics.GetOrRegisterGauge(namespace+"compaction/merges", nil),
		compactionCatchupDefers:  metrics.GetOrRegisterGauge(namespace+"compaction/deferred/catchup", nil),
		bytesBuilt:               metrics.GetOrRegisterGauge(namespace+"bytes/built", nil),
		lastSolidified:           metrics.GetOrRegisterGauge(namespace+"last/solidified_block", nil),
		lastEligibleCutoff:       metrics.GetOrRegisterGauge(namespace+"last/eligible_cutoff_block", nil),
		lastSelectedCutoff:       metrics.GetOrRegisterGauge(namespace+"last/selected_cutoff_block", nil),
		lastPublishedBlock:       metrics.GetOrRegisterGauge(namespace+"last/published_block", nil),
		lagBlocks:                metrics.GetOrRegisterGauge(namespace+"lag/blocks", nil),
		lastVisibleTxEnd:         metrics.GetOrRegisterGauge(namespace+"last/visible_tx_end", nil),
		lastFromTxNum:            metrics.GetOrRegisterGauge(namespace+"last/from_tx", nil),
		lastToTxNum:              metrics.GetOrRegisterGauge(namespace+"last/to_tx", nil),
		lastPassDuration:         metrics.GetOrRegisterGauge(namespace+"lastpass/duration", nil),
		lastBuildDuration:        metrics.GetOrRegisterGauge(namespace+"lastpass/build/duration", nil),
		lastCompactionDuration:   metrics.GetOrRegisterGauge(namespace+"lastpass/compaction/duration", nil),
		lastCompactionMerges:     metrics.GetOrRegisterGauge(namespace+"lastpass/compaction/merges", nil),
		lastCompactionDeferCode:  metrics.GetOrRegisterGauge(namespace+"lastpass/compaction/defer_reason", nil),
		lastLatestDuration:       metrics.GetOrRegisterGauge(namespace+"lastpass/latest/duration", nil),
		latestDeferredSync:       metrics.GetOrRegisterGauge(namespace+"latest/deferred/sync", nil),
		historyDeferredSync:      metrics.GetOrRegisterGauge(namespace+"history/deferred/sync", nil),
		historyRateLimitedSync:   metrics.GetOrRegisterGauge(namespace+"history/deferred/rate_limit", nil),
		historyAcceleratedBuilds: metrics.GetOrRegisterGauge(namespace+"history/accelerated/builds", nil),
		forcedBusyPasses:         metrics.GetOrRegisterGauge(namespace+"history/forced_busy/passes", nil),
		forcedBusyAttempts:       metrics.GetOrRegisterGauge(namespace+"history/forced_busy/attempts", nil),
		forcedBusyBuilds:         metrics.GetOrRegisterGauge(namespace+"history/forced_busy/builds", nil),
		admissionChecks:          metrics.GetOrRegisterGauge(namespace+"history/admission/checks", nil),
		admissionReady:           metrics.GetOrRegisterGauge(namespace+"history/admission/ready", nil),
		admissionBusy:            metrics.GetOrRegisterGauge(namespace+"history/admission/busy", nil),
		busyResourceAttempts:     metrics.GetOrRegisterGauge(namespace+"history/admission/busy_resource/attempts", nil),
		busyResourceBuilds:       metrics.GetOrRegisterGauge(namespace+"history/admission/busy_resource/builds", nil),
		historyGateDeferred:      metrics.GetOrRegisterGauge(namespace+"history/deferred/resource", nil),
		lastBatchBlocks:          metrics.GetOrRegisterGauge(namespace+"lastpass/history/batch/blocks", nil),
		lastBatchTxNums:          metrics.GetOrRegisterGauge(namespace+"lastpass/history/batch/txnums", nil),
		lastForcedBatchBlocks:    metrics.GetOrRegisterGauge(namespace+"history/forced_busy/last/batch/blocks", nil),
		lastForcedBatchTxNums:    metrics.GetOrRegisterGauge(namespace+"history/forced_busy/last/batch/txnums", nil),
		lastForcedRecovery:       metrics.GetOrRegisterGauge(namespace+"history/forced_busy/last/recovery", nil),
		lastMaintenanceDuration:  metrics.GetOrRegisterGauge(namespace+"lastpass/maintenance/duration", nil),
		lastForcedDutyPPM:        metrics.GetOrRegisterGauge(namespace+"history/forced_busy/last/duty_cycle_ppm", nil),
		lastForcedDebtBlocks:     metrics.GetOrRegisterGauge(namespace+"history/forced_busy/last/debt_blocks", nil),
		lastForcedDebtGrowth:     metrics.GetOrRegisterGauge(namespace+"history/forced_busy/last/debt_growth_blocks", nil),

		lastForcedCompletionInterval:  metrics.GetOrRegisterGauge(namespace+"history/forced_busy/last/completion_interval", nil),
		lastForcedGrossRateMilli:      metrics.GetOrRegisterGauge(namespace+"history/forced_busy/last/gross_blocks_per_second_milli", nil),
		lastForcedNetCatchupRateMilli: metrics.GetOrRegisterGauge(namespace+"history/forced_busy/last/net_catchup_blocks_per_second_milli", nil),

		derivedSidecarsDeferred: metrics.GetOrRegisterGauge(namespace+"sidecar/deferred/sync_or_resource", nil),
		derivedSidecarCatchups:  metrics.GetOrRegisterGauge(namespace+"sidecar/catchup/builds", nil),
		eventLogFreezerHandoffs: metrics.GetOrRegisterGauge(namespace+"sidecar/event_log/freezer_handoffs", nil),
		lastLatestBuildBlock:    metrics.GetOrRegisterGauge(namespace+"last/latest_build_block", nil),
	}
}

func normalizeColdSnapshotMetricNamespace(namespace string) string {
	if namespace == "" {
		namespace = defaultColdSnapshotMetrics
	}
	if !strings.HasSuffix(namespace, "/") {
		namespace += "/"
	}
	return namespace
}

func (m coldRunnerMetrics) update(stats Stats) {
	m.passes.Update(coldSnapshotUintGauge(stats.PassesCompleted))
	m.errors.Update(coldSnapshotUintGauge(stats.PassErrors))
	m.segmentsBuilt.Update(coldSnapshotUintGauge(stats.SegmentsBuilt))
	m.segmentsCompacted.Update(coldSnapshotUintGauge(stats.SegmentsCompacted))
	m.compactionMerges.Update(coldSnapshotUintGauge(stats.CompactionMerges))
	m.compactionCatchupDefers.Update(coldSnapshotUintGauge(stats.CompactionCatchupDefers))
	m.bytesBuilt.Update(coldSnapshotUintGauge(stats.BytesBuilt))
	m.lastSolidified.Update(coldSnapshotUintGauge(stats.LastSolidified))
	m.lastEligibleCutoff.Update(coldSnapshotUintGauge(stats.LastEligibleCutoffBlock))
	m.lastSelectedCutoff.Update(coldSnapshotUintGauge(stats.LastCutoffBlock))
	m.lastPublishedBlock.Update(coldSnapshotUintGauge(stats.LastPublishedBlock))
	m.lagBlocks.Update(coldSnapshotUintGauge(stats.LastLagBlocks))
	m.lastVisibleTxEnd.Update(coldSnapshotUintGauge(stats.LastVisibleTxEnd))
	m.lastFromTxNum.Update(coldSnapshotUintGauge(stats.LastFromTxNum))
	m.lastToTxNum.Update(coldSnapshotUintGauge(stats.LastToTxNum))
	m.lastPassDuration.Update(int64(stats.LastPassDuration))
	m.lastBuildDuration.Update(int64(stats.LastBuildDuration))
	m.lastCompactionDuration.Update(int64(stats.LastCompactionDuration))
	m.lastCompactionMerges.Update(coldSnapshotUintGauge(stats.LastCompactionMerges))
	m.lastCompactionDeferCode.Update(coldSnapshotUintGauge(stats.LastCompactionDeferCode))
	m.lastLatestDuration.Update(int64(stats.LastLatestDuration))
	m.latestDeferredSync.Update(coldSnapshotUintGauge(stats.LatestDeferredSync))
	m.historyDeferredSync.Update(coldSnapshotUintGauge(stats.HistoryDeferredSync))
	m.historyRateLimitedSync.Update(coldSnapshotUintGauge(stats.HistoryRateLimitedSync))
	m.historyAcceleratedBuilds.Update(coldSnapshotUintGauge(stats.HistoryAcceleratedBuilds))
	m.forcedBusyPasses.Update(coldSnapshotUintGauge(stats.ForcedBusyPasses))
	m.forcedBusyAttempts.Update(coldSnapshotUintGauge(stats.ForcedBusyAttempts))
	m.forcedBusyBuilds.Update(coldSnapshotUintGauge(stats.ForcedBusyBuilds))
	m.admissionChecks.Update(coldSnapshotUintGauge(stats.AdmissionChecks))
	m.admissionReady.Update(coldSnapshotUintGauge(stats.AdmissionReady))
	m.admissionBusy.Update(coldSnapshotUintGauge(stats.AdmissionBusy))
	m.busyResourceAttempts.Update(coldSnapshotUintGauge(stats.BusyResourceAttempts))
	m.busyResourceBuilds.Update(coldSnapshotUintGauge(stats.BusyResourceBuilds))
	m.historyGateDeferred.Update(coldSnapshotUintGauge(stats.HistoryGateDeferred))
	m.lastBatchBlocks.Update(coldSnapshotUintGauge(stats.LastBatchBlocks))
	m.lastBatchTxNums.Update(coldSnapshotUintGauge(stats.LastBatchTxNums))
	m.lastForcedBatchBlocks.Update(coldSnapshotUintGauge(stats.LastForcedBatchBlocks))
	m.lastForcedBatchTxNums.Update(coldSnapshotUintGauge(stats.LastForcedBatchTxNums))
	m.lastForcedRecovery.Update(int64(stats.LastForcedRecovery))
	m.lastMaintenanceDuration.Update(int64(stats.LastMaintenanceDuration))
	m.lastForcedDutyPPM.Update(coldSnapshotUintGauge(stats.LastForcedDutyPPM))
	m.lastForcedDebtBlocks.Update(coldSnapshotUintGauge(stats.LastForcedDebtBlocks))
	m.lastForcedDebtGrowth.Update(stats.LastForcedDebtGrowth)
	m.lastForcedCompletionInterval.Update(int64(stats.LastForcedCompletionInterval))
	m.lastForcedGrossRateMilli.Update(coldSnapshotUintGauge(stats.LastForcedGrossRateMilli))
	m.lastForcedNetCatchupRateMilli.Update(stats.LastForcedNetCatchupRateMilli)
	m.derivedSidecarsDeferred.Update(coldSnapshotUintGauge(stats.DerivedSidecarsDeferred))
	m.derivedSidecarCatchups.Update(coldSnapshotUintGauge(stats.DerivedSidecarCatchups))
	m.eventLogFreezerHandoffs.Update(coldSnapshotUintGauge(stats.EventLogFreezerHandoffs))
	m.lastLatestBuildBlock.Update(coldSnapshotUintGauge(stats.LastLatestBuildBlock))
}

func coldSnapshotUintGauge(value uint64) int64 {
	const maxInt64GaugeValue = uint64(1<<63 - 1)
	if value > maxInt64GaugeValue {
		return int64(maxInt64GaugeValue)
	}
	return int64(value)
}

// Runner builds registered history snapshot segments in the background.
type Runner struct {
	chain   ChainSource
	cfg     Config
	metrics coldRunnerMetrics

	quit   chan struct{}
	done   chan struct{}
	ctx    context.Context
	cancel context.CancelFunc

	startOnce              sync.Once
	stopOnce               sync.Once
	prepareOnce            sync.Once
	started                atomic.Bool
	lifecycleMu            sync.Mutex // guards quit/done/started on zero-value Runner
	passMu                 sync.Mutex
	pendingLatestMu        sync.Mutex
	pendingLatestCond      *sync.Cond
	pendingLatest          *preparedLatestCut
	pendingLatestStopped   bool
	pendingLatestResetGen  uint64
	pendingLatestDisposing int
	startErr               error
	prepareErr             error

	verifiedEventLogPrefixMu    sync.Mutex
	verifiedEventLogPrefixBlock uint64
	verifiedEventLogPrefixRefs  []SegmentRef
	verifiedEventLogAnchoredSet map[SegmentRef]struct{}

	passesCompleted          atomic.Uint64
	passErrors               atomic.Uint64
	segmentsBuilt            atomic.Uint64
	segmentsCompacted        atomic.Uint64
	compactionMerges         atomic.Uint64
	compactionCatchupDefers  atomic.Uint64
	bytesBuilt               atomic.Uint64
	lastSolidified           atomic.Uint64
	lastCutoffBlock          atomic.Uint64
	lastEligibleCutoff       atomic.Uint64
	lastPublishedBlock       atomic.Uint64
	lastLagBlocks            atomic.Uint64
	lastVisibleTxEnd         atomic.Uint64
	lastFromTxNum            atomic.Uint64
	lastToTxNum              atomic.Uint64
	lastPassDuration         atomic.Int64
	lastBuildDuration        atomic.Int64
	lastCompactionDuration   atomic.Int64
	lastCompactionMerges     atomic.Uint64
	lastCompactionDeferCode  atomic.Uint64
	lastLatestDuration       atomic.Int64
	lastLatestBuildBlock     atomic.Uint64
	latestDeferredSync       atomic.Uint64
	historyDeferredSync      atomic.Uint64
	historyRateLimitedSync   atomic.Uint64
	historyAcceleratedBuilds atomic.Uint64
	forcedBusyPasses         atomic.Uint64
	forcedBusyAttempts       atomic.Uint64
	forcedBusyBuilds         atomic.Uint64
	admissionChecks          atomic.Uint64
	admissionReady           atomic.Uint64
	admissionBusy            atomic.Uint64
	busyResourceAttempts     atomic.Uint64
	busyResourceBuilds       atomic.Uint64
	historyGateDeferred      atomic.Uint64
	lastBatchBlocks          atomic.Uint64
	lastBatchTxNums          atomic.Uint64
	lastForcedBatchBlocks    atomic.Uint64
	lastForcedBatchTxNums    atomic.Uint64
	lastForcedRecovery       atomic.Int64
	lastForcedDutyPPM        atomic.Uint64
	lastForcedDebtBlocks     atomic.Uint64
	lastForcedDebtGrowth     atomic.Int64
	lastForcedBusyAttemptAt  atomic.Int64

	lastForcedAttemptRecovery      atomic.Int64
	historyNotBefore               atomic.Int64
	lastMaintenanceDuration        atomic.Int64
	maintenanceSerial              uint64 // guarded by passMu
	completedMaintenanceID         uint64 // guarded by passMu
	pendingMaintenanceID           uint64 // guarded by passMu; blocks new passes during outer work
	historyLoad                    historyLoadState
	historyEventMetrics            historyEventBuildMetrics
	historyReadMetrics             historyReadExecutionMetrics
	busyHistoryObservationPending  atomic.Uint64 // generation; zero means canceled/consumed
	busyHistoryObservationSerial   uint64        // guarded by passMu
	historyObservationRecovery     bool          // guarded by passMu
	recoveryWindow                 historyRecoveryWindow
	nextBusyHistoryObservation     time.Time // guarded by passMu; observation cadence only
	busyHistoryObservationMetrics  busyHistoryObservationMetrics
	historyRecoveryMetrics         historyRecoveryObservationMetrics
	compactionBudget               historyCompactionBudgetState
	retiredMetadataCursor          retiredMetadataSweepCursor // guarded by passMu
	consecutiveSyncEventOnlyPasses uint64                     // guarded by passMu
	yieldNextPassToSyncEvent       bool                       // guarded by passMu

	lastSuccessfulForcedAt        atomic.Int64
	lastSuccessfulForcedLag       atomic.Uint64
	lastForcedCompletionInterval  atomic.Int64
	lastForcedGrossRateMilli      atomic.Uint64
	lastForcedNetCatchupRateMilli atomic.Int64

	derivedSidecarsDeferred  atomic.Uint64
	derivedSidecarCatchups   atomic.Uint64
	eventLogFreezerHandoffs  atomic.Uint64
	lastHistoryBuildAt       atomic.Int64
	lastHistoryPublishLogAt  atomic.Int64
	historyPublishSuppressed atomic.Uint64
	// catchupRate is updated only while passMu is held and smooths the noisy
	// one-pass lag delta used for operator ETA logs.
	catchupRate float64
}

func NewRunner(chain ChainSource, cfg Config) *Runner {
	cfg = cfg.applyDefaults()
	ctx, cancel := context.WithCancel(context.Background())
	runner := &Runner{
		chain:                         chain,
		cfg:                           cfg,
		metrics:                       newColdRunnerMetrics(cfg.MetricsNamespace),
		historyEventMetrics:           newHistoryEventBuildMetrics(cfg.MetricsNamespace),
		historyReadMetrics:            newHistoryReadExecutionMetrics(cfg.MetricsNamespace),
		busyHistoryObservationMetrics: newBusyHistoryObservationMetrics(cfg.MetricsNamespace),
		historyRecoveryMetrics:        newHistoryRecoveryObservationMetrics(cfg.MetricsNamespace),
		quit:                          make(chan struct{}),
		done:                          make(chan struct{}),
		ctx:                           ctx,
		cancel:                        cancel,
	}
	runner.initHistoryLoadMetrics()
	runner.updateMetrics()
	return runner
}

func (c Config) applyDefaults() Config {
	if c.HistoryCatchupMode == "" {
		c.HistoryCatchupMode = HistoryCatchupBalanced
	}
	if c.HistoryDataset == "" {
		c.HistoryDataset = SegmentDatasetStateDomainChange
	}
	if c.Interval <= 0 {
		c.Interval = defaultColdSnapshotInterval
	}
	if c.BatchBlocks == 0 {
		c.BatchBlocks = defaultColdSnapshotBatchBlocks
	}
	if c.BatchTxNums == 0 {
		c.BatchTxNums = defaultColdSnapshotBatchTxNums
	}
	if c.CompactMaxSteps == 0 {
		c.CompactMaxSteps = defaultCompactionMaxSteps
	}
	if c.MetricsNamespace == "" {
		c.MetricsNamespace = defaultColdSnapshotMetrics
	}
	if c.CatalogSigningKey != nil {
		c.CatalogSigningKey = append(ed25519.PrivateKey(nil), c.CatalogSigningKey...)
	}
	if c.CatalogChain != nil {
		identity := *c.CatalogChain
		c.CatalogChain = &identity
	}
	return c
}

func (c Config) validate() error {
	if err := (HistoryReadOptions{Workers: c.HistorySharedReadWorkers, ChunkCache: c.HistorySharedChunkCache}).Validate(); err != nil {
		return err
	}
	if !c.Enabled {
		return nil
	}
	if _, err := ParseHistoryCatchupMode(string(c.HistoryCatchupMode)); err != nil {
		return err
	}
	if c.Dir == "" {
		return errors.New("snapshots: cold builder directory is empty")
	}
	if c.Interval <= 0 {
		return fmt.Errorf("snapshots: invalid cold builder interval %s", c.Interval)
	}
	if c.BatchBlocks == 0 {
		return errors.New("snapshots: cold builder batch blocks is zero")
	}
	if c.BuildEventLogsWhileSyncing && !c.BuildEventLogs {
		return errors.New("snapshots: sync-time event-log catch-up requires event-log builds")
	}
	if c.EventLogIndependentFrontier && (!c.BuildEventLogsWhileSyncing || c.SyncEventLogTargetBlock == nil) {
		return errors.New("snapshots: independent event frontier requires sync event builds and a freezer target")
	}
	if c.CatchupHeavyWorkCooldown < 0 {
		return fmt.Errorf("snapshots: invalid catch-up heavy-work cooldown %s", c.CatchupHeavyWorkCooldown)
	}
	if c.HistoryDataset == "" {
		c.HistoryDataset = SegmentDatasetStateDomainChange
	}
	cfg, ok := DefaultDomainRegistry().Dataset(c.HistoryDataset)
	if !ok || !cfg.HasHistory {
		return fmt.Errorf("snapshots: unknown cold builder history dataset %q", c.HistoryDataset)
	}
	if cfg.BuildHistory == nil {
		return fmt.Errorf("snapshots: history domain %s has no builder", c.HistoryDataset)
	}
	if c.CatalogChain != nil {
		identity := *c.CatalogChain
		normalizeChainIdentity(&identity)
		if err := validateChainIdentity(&identity); err != nil {
			return fmt.Errorf("snapshots: invalid catalog chain identity: %w", err)
		}
	}
	if len(c.CatalogSigningKey) != 0 {
		if len(c.CatalogSigningKey) != ed25519.PrivateKeySize {
			return fmt.Errorf("snapshots: catalog signing key length %d, want %d", len(c.CatalogSigningKey), ed25519.PrivateKeySize)
		}
		if c.CatalogChain == nil {
			return errors.New("snapshots: catalog signing requires a chain identity")
		}
	}
	return nil
}

// Start implements node.Lifecycle.
func (r *Runner) Start() error {
	if r == nil {
		return nil
	}
	r.startOnce.Do(func() {
		r.lifecycleMu.Lock()
		if r.quit == nil {
			r.quit = make(chan struct{})
		}
		if r.done == nil {
			r.done = make(chan struct{})
		}
		alreadyStopped := r.isPendingLatestStopped()
		r.started.Store(true)
		if alreadyStopped {
			close(r.done)
			r.lifecycleMu.Unlock()
			return
		}
		r.lifecycleMu.Unlock()
		if err := r.Prepare(); err != nil {
			close(r.done)
			r.startErr = err
			return
		}
		if !r.cfg.Enabled {
			close(r.done)
			return
		}
		go r.loop()
		coldSnapshotLog.Info("History cold snapshot builder started",
			"dir", r.cfg.Dir,
			"dataset", r.cfg.HistoryDataset,
			"interval", r.cfg.Interval,
			"historyWindow", r.cfg.HistoryWindow,
			"batchBlocks", r.cfg.BatchBlocks,
			"batchTxNums", r.cfg.BatchTxNums,
			"catchupBuildMinInterval", r.cfg.CatchupBuildMinInterval,
			"catchupHeavyWorkCooldown", r.cfg.CatchupHeavyWorkCooldown,
			"sharedHeavyWorkGate", r.cfg.HeavyWorkGate != nil,
			"compactMaxSteps", r.cfg.CompactMaxSteps,
			"deferDerivedSidecarsWhileSyncing", r.cfg.DeferDerivedSidecarsWhileSyncing,
			"buildEventLogsWhileSyncing", r.cfg.BuildEventLogsWhileSyncing,
			"syncEventLogCatchupBlocks", r.cfg.SyncEventLogCatchupBlocks,
			"sectionBloomBuild", r.cfg.BuildSectionBlooms,
			"balanceTraceBuild", r.cfg.BuildBalanceTraces,
			"eventLogBuild", r.cfg.BuildEventLogs)
	})
	return r.startErr
}

// Prepare validates the runner and seeds its latest-build cadence watermark.
// It is shared by the standalone Runner lifecycle and SnapshotLifecycle, which
// owns the production loop and therefore must not call Runner.Start.
func (r *Runner) Prepare() error {
	if r == nil {
		return nil
	}
	r.prepareOnce.Do(func() {
		if err := r.cfg.validate(); err != nil {
			r.prepareErr = err
			return
		}
		if !r.cfg.Enabled {
			return
		}
		if r.chain == nil || r.chain.DB() == nil {
			r.prepareErr = errors.New("snapshots: nil cold builder chain or database")
			return
		}
		// Seed operator-visible history/latest progress before the first pass. A
		// sync-critical sidecar pass may legitimately run before another history
		// eligibility pass; without this restart seed every history gauge remained
		// zero even though the persisted manifest and hash-bound stage were healthy.
		if err := r.seedHistoryProgress(); err != nil {
			r.prepareErr = err
			return
		}
		// Seed from the hash-bound persisted stage when present; a fresh node
		// uses its current solidified watermark so the first lifecycle tick does
		// not launch a redundant full-keyspace latest snapshot scan.
		r.prepareErr = r.seedLatestBuildBlock()
	})
	return r.prepareErr
}

// Stop implements node.Lifecycle.
func (r *Runner) Stop() error {
	if r == nil {
		return nil
	}
	// Latch shutdown before tearing down so a concurrent OnePass(Background)
	// on a Prepare()-only runner cannot install a new prepared latest cut after
	// Stop() returns.
	r.markPendingLatestStopped()
	r.CancelBusyHistoryObservation()
	r.lifecycleMu.Lock()
	quit := r.quit
	done := r.done
	started := r.started.Load()
	cancel := r.cancel
	r.lifecycleMu.Unlock()
	r.stopOnce.Do(func() {
		if cancel != nil {
			cancel()
		}
		if quit != nil {
			close(quit)
		}
	})
	if done != nil && started {
		<-done
	}
	r.ClearPendingLatest()
	coldSnapshotLog.Info("History cold snapshot builder stopped",
		"dataset", r.cfg.HistoryDataset,
		"passes", r.passesCompleted.Load(),
		"segments", r.segmentsBuilt.Load())
	return nil
}

// Snapshot returns a thread-safe copy of runner progress.
func (r *Runner) Snapshot() Stats {
	if r == nil {
		return Stats{}
	}
	return Stats{
		PassesCompleted:          r.passesCompleted.Load(),
		PassErrors:               r.passErrors.Load(),
		SegmentsBuilt:            r.segmentsBuilt.Load(),
		SegmentsCompacted:        r.segmentsCompacted.Load(),
		CompactionMerges:         r.compactionMerges.Load(),
		CompactionCatchupDefers:  r.compactionCatchupDefers.Load(),
		BytesBuilt:               r.bytesBuilt.Load(),
		LastSolidified:           r.lastSolidified.Load(),
		LastCutoffBlock:          r.lastCutoffBlock.Load(),
		LastEligibleCutoffBlock:  r.lastEligibleCutoff.Load(),
		LastPublishedBlock:       r.lastPublishedBlock.Load(),
		LastLagBlocks:            r.lastLagBlocks.Load(),
		LastVisibleTxEnd:         r.lastVisibleTxEnd.Load(),
		LastFromTxNum:            r.lastFromTxNum.Load(),
		LastToTxNum:              r.lastToTxNum.Load(),
		LastPassDuration:         time.Duration(r.lastPassDuration.Load()),
		LastBuildDuration:        time.Duration(r.lastBuildDuration.Load()),
		LastMaintenanceDuration:  time.Duration(r.lastMaintenanceDuration.Load()),
		LastCompactionDuration:   time.Duration(r.lastCompactionDuration.Load()),
		LastCompactionMerges:     r.lastCompactionMerges.Load(),
		LastCompactionDeferCode:  r.lastCompactionDeferCode.Load(),
		LastLatestDuration:       time.Duration(r.lastLatestDuration.Load()),
		LatestDeferredSync:       r.latestDeferredSync.Load(),
		HistoryDeferredSync:      r.historyDeferredSync.Load(),
		HistoryRateLimitedSync:   r.historyRateLimitedSync.Load(),
		HistoryAcceleratedBuilds: r.historyAcceleratedBuilds.Load(),
		ForcedBusyPasses:         r.forcedBusyPasses.Load(),
		ForcedBusyAttempts:       r.forcedBusyAttempts.Load(),
		ForcedBusyBuilds:         r.forcedBusyBuilds.Load(),
		AdmissionChecks:          r.admissionChecks.Load(),
		AdmissionReady:           r.admissionReady.Load(),
		AdmissionBusy:            r.admissionBusy.Load(),
		BusyResourceAttempts:     r.busyResourceAttempts.Load(),
		BusyResourceBuilds:       r.busyResourceBuilds.Load(),
		HistoryGateDeferred:      r.historyGateDeferred.Load(),
		LastBatchBlocks:          r.lastBatchBlocks.Load(),
		LastBatchTxNums:          r.lastBatchTxNums.Load(),
		LastForcedBatchBlocks:    r.lastForcedBatchBlocks.Load(),
		LastForcedBatchTxNums:    r.lastForcedBatchTxNums.Load(),
		LastForcedRecovery:       time.Duration(r.lastForcedRecovery.Load()),
		LastForcedDutyPPM:        r.lastForcedDutyPPM.Load(),
		LastForcedDebtBlocks:     r.lastForcedDebtBlocks.Load(),
		LastForcedDebtGrowth:     r.lastForcedDebtGrowth.Load(),

		LastForcedCompletionInterval:  time.Duration(r.lastForcedCompletionInterval.Load()),
		LastForcedGrossRateMilli:      r.lastForcedGrossRateMilli.Load(),
		LastForcedNetCatchupRateMilli: r.lastForcedNetCatchupRateMilli.Load(),

		DerivedSidecarsDeferred: r.derivedSidecarsDeferred.Load(),
		DerivedSidecarCatchups:  r.derivedSidecarCatchups.Load(),
		EventLogFreezerHandoffs: r.eventLogFreezerHandoffs.Load(),
		LastLatestBuildBlock:    r.lastLatestBuildBlock.Load(),
	}
}

// OnePass builds at most one registered history segment, compacts history with
// catch-up-aware geometric scheduling, then runs one latest-snapshot build pass
// if the cadence interval has elapsed.
func (r *Runner) OnePass() (PassResult, error) {
	return r.OnePassContext(context.Background())
}

func (r *Runner) OnePassContext(ctx context.Context) (PassResult, error) {
	return r.OnePassWithMaintenanceContext(ctx, nil)
}

// OnePassWithMaintenanceContext lets the ordered lifecycle validate and prune
// covered hot history before a potentially expensive merge or latest build.
// The callback runs once under the runner's pass lock after history work succeeds,
// or when a failed space probe permits only validation of existing coverage.
// It must not reenter this runner. A callback failure stops later work.
func (r *Runner) OnePassWithMaintenanceContext(ctx context.Context, beforeMerge func(context.Context, PassResult) error) (PassResult, error) {
	return r.onePassWithMaintenanceContext(ctx, beforeMerge, false)
}

func (r *Runner) onePassWithMaintenanceContext(ctx context.Context, beforeMerge func(context.Context, PassResult) error, deferCompletion bool) (PassResult, error) {
	if r == nil {
		return PassResult{}, nil
	}
	r.CancelBusyHistoryObservation()
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return PassResult{}, err
	}
	r.passMu.Lock()
	defer r.passMu.Unlock()
	// Another full pass may have armed a new generation while this caller
	// waited for the lock after its early cancellation.
	r.CancelBusyHistoryObservation()
	if err := ctx.Err(); err != nil {
		return PassResult{}, err
	}
	if r.pendingMaintenanceID != 0 {
		return PassResult{}, ErrHistoryMaintenancePending
	}

	start := time.Now()
	r.refreshHistoryLoad(start)
	result := PassResult{}
	var err error
	pressure, err := r.readHistoryPressure(ctx)
	if err != nil {
		// A probe failure forbids new output, but already published coverage
		// can still be validated and reclaimed by the ordered lifecycle. Never
		// start this work after parent cancellation; preserve both failures.
		result.HistoryDeferred = true
		result.HistorySpaceDeferred = true
		result.extendHistoryRetryDeadline(time.Now(), r.cfg.Interval)
		if ctx.Err() == nil && beforeMerge != nil {
			phaseStart := time.Now()
			err = errors.Join(err, beforeMerge(ctx, result))
			result.BeforeMergeDuration = coldSnapshotPhaseDuration(phaseStart)
		}
		result.refreshHistoryRetry(time.Now())
		r.recordPass(result, start, err)
		return result, err
	}
	spaceDeferred := r.historySpaceDeferred(pressure)
	prioritizeMerge := !spaceDeferred && r.shouldPrioritizePendingCompaction(time.Now())
	// Direct V2 receipt publication is hard-bound to event-log coverage. Give
	// an existing event-log gap first admission to the shared heavy-work gate,
	// except under EventLogIndependentFrontier when either:
	//  1. parallel history+event-log admission is healthy (build both disjoint
	//     ranges concurrently under one lease), or
	//  2. serial event-only catch-up has already taken maxConsecutiveSyncEventOnlyPasses
	//     consecutive passes while state-history backlog requires a fair turn.
	// In both cases, if history has nothing ready to attempt, we fall back
	// immediately to event-only catch-up in this same pass.
	wantSyncEventPreempt := err == nil && !spaceDeferred && !prioritizeMerge && !r.historyLoad.hard &&
		(r.historySyncBudgetActive() || r.cfg.EventLogIndependentFrontier) && r.syncEventLogCatchupEnabled()
	preferHistoryTurn := false
	if wantSyncEventPreempt && r.cfg.EventLogIndependentFrontier {
		if r.yieldNextPassToSyncEvent {
			// Keep yieldNextPassToSyncEvent armed until event-log actually
			// receives an admission or confirms no event gap remains, so a
			// cooldown/gate deferral never drops the promised event turn.
		} else if r.cfg.DeferDerivedSidecarsWhileSyncing && r.cfg.HistorySharedReadWorkers == 0 && r.parallelHistoryEventReady(true, false, time.Now()) {
			preferHistoryTurn = true
		} else if r.consecutiveSyncEventOnlyPasses >= maxConsecutiveSyncEventOnlyPasses && r.historyBacklogNeedsFairTurn(pressure) {
			preferHistoryTurn = true
		}
	}
	syncCriticalAttempted := false
	if wantSyncEventPreempt && !preferHistoryTurn {
		syncCriticalAttempted, err = r.derivedSidecarCatchupPass(ctx, &result, true)
		// Preserve an already admitted sidecar pass even if sync status changed
		// while planning it. A later history result must not overwrite its work.
		syncCriticalAttempted = syncCriticalAttempted || result.HistoryEventAttempted || result.DerivedSidecarCatchup
		if err == nil {
			err = ctx.Err()
		}
		if result.HistoryEventAttempted || result.EventLogBuilt || !syncCriticalAttempted {
			r.yieldNextPassToSyncEvent = false
		}
		if result.EventLogBuilt {
			r.consecutiveSyncEventOnlyPasses++
		} else if !syncCriticalAttempted {
			r.consecutiveSyncEventOnlyPasses = 0
		}
	}
	historyPassRan := false
	if err == nil && !syncCriticalAttempted {
		historyPassRan = true
		if prioritizeMerge {
			// Give one due merge a turn even when a cheap history batch would
			// win the shared gate at every three-second wake. Covered pruning
			// still runs before the merge. This is only a wake hint: the stored
			// history admission deadline remains untouched.
			result.HistoryDeferred, result.HistoryRateLimited = true, true
			result.EligibleCutoffBlock = r.lastEligibleCutoff.Load()
			result.PublishedBlock = r.lastPublishedBlock.Load()
			result.extendHistoryRetryDeadline(time.Now(), 3*time.Second)
			if deadline := r.historyNotBefore.Load(); deadline > result.HistoryRetryDeadline.UnixNano() {
				result.HistoryRetryDeadline = time.Unix(0, deadline)
				result.refreshHistoryRetry(time.Now())
			}
		} else {
			phaseStart := time.Now()
			result, err = r.onePassWithPressureContext(ctx, pressure)
			result.BuildDuration = subtractYieldWait(coldSnapshotPhaseDuration(phaseStart), result.yieldWaitDuration)
			if result.HistoryBuildAttempted {
				r.consecutiveSyncEventOnlyPasses = 0
				if preferHistoryTurn && !result.EventLogBuilt && r.cfg.EventLogIndependentFrontier {
					// History ran solo while event preemption was deferred
					// (e.g. HistoryModerateL0 disabled parallel pairing): hand
					// the next pass back to sync-critical event-log catch-up
					// so direct V2 handoff is never starved either.
					r.yieldNextPassToSyncEvent = true
				}
			} else if err != nil && preferHistoryTurn && r.cfg.EventLogIndependentFrontier && ctx.Err() == nil && !result.HistoryLoadDeferred {
				// A history preflight failure (e.g. staged history source error)
				// must not indefinitely starve an independent healthy event source.
				r.yieldNextPassToSyncEvent = true
			}
		}
		if err == nil {
			err = ctx.Err()
		}
		// Allow in-pass fallback to sync-critical event-log catch-up when
		// history did not attempt a build and is not blocked by shared heavy-
		// work/load/recovery gates. History-only rate limits (e.g. balanced-mode
		// CatchupBuildMinInterval) must not stall independent event catch-up.
		sharedRecoveryActive := result.HistoryRateLimited && r.throughputCatchup() && r.historyNotBefore.Load() > time.Now().UnixNano()
		if err == nil && preferHistoryTurn && !result.HistoryBuildAttempted && !result.HistoryGateDeferred && !result.HistoryLoadDeferred && !sharedRecoveryActive {
			fallbackResult := PassResult{}
			fallbackClaimed, fbErr := r.derivedSidecarCatchupPass(ctx, &fallbackResult, true)
			fallbackClaimed = fallbackClaimed || fallbackResult.HistoryEventAttempted || fallbackResult.DerivedSidecarCatchup
			if fbErr != nil {
				r.persistProbedHistoryWatermarks(result)
				r.cancelResultBusyHistoryObservation(&result)
				result = fallbackResult
				err = fbErr
			} else if fallbackClaimed && (!result.HistoryRateLimited || fallbackResult.HistoryEventAttempted || fallbackResult.EventLogBuilt) {
				r.persistProbedHistoryWatermarks(result)
				r.cancelResultBusyHistoryObservation(&result)
				result = fallbackResult
				historyPassRan = false
				syncCriticalAttempted = true
				if result.EventLogBuilt {
					r.consecutiveSyncEventOnlyPasses = 1
				} else {
					r.consecutiveSyncEventOnlyPasses = 0
				}
			} else if !fallbackClaimed {
				r.consecutiveSyncEventOnlyPasses = 0
			}
			if err == nil {
				err = ctx.Err()
			}
		}
	}
	result.HistoryPressure = pressure
	result.HistoryPressureActive = r.historyPressureActive(pressure)
	result.HistorySpaceDeferred = spaceDeferred
	if err == nil && beforeMerge != nil {
		phaseStart := time.Now()
		err = beforeMerge(ctx, result)
		result.BeforeMergeDuration = coldSnapshotPhaseDuration(phaseStart)
		if err == nil {
			err = ctx.Err()
		}
	}
	if err == nil && !spaceDeferred && (historyPassRan || result.HistoryRateLimited) && (!result.HistoryDeferred || result.HistoryRateLimited) && !result.HistoryLoadDeferred {
		phaseStart := time.Now()
		// A pending merge's priority pass intentionally does not build history.
		// Its verified published/eligible boundaries still describe archive debt;
		// using HistoryNeedsCatchup (which requires Built) loses that budget.
		// Sub-threshold steady-state tip blocks are not catch-up backlog and must
		// stay in idle Stage-2 compaction/routing mode.
		compactionCatchingUp := result.PublishedBlock < result.EligibleCutoffBlock && !result.HistorySteadyCoalesced
		if prioritizeMerge && compactionCatchingUp && !r.historySyncBudgetActive() &&
			r.cfg.MinSteadyBatchBlocks > 0 && result.EligibleCutoffBlock-result.PublishedBlock < r.cfg.MinSteadyBatchBlocks {
			compactionCatchingUp = false
		}
		if !historyPassRan && !compactionCatchingUp {
			published := r.lastPublishedBlock.Load()
			eligible := r.lastEligibleCutoff.Load()
			if published < eligible && (r.cfg.MinSteadyBatchBlocks == 0 || r.historySyncBudgetActive() || eligible-published >= r.cfg.MinSteadyBatchBlocks) {
				compactionCatchingUp = true
			}
		}
		result.Compaction, err = r.compactHistory(ctx, compactionCatchingUp)
		result.CompactionDuration = subtractYieldWait(coldSnapshotPhaseDuration(phaseStart), result.Compaction.yieldWaitDuration)
		r.recordCompactionBudget(result.Compaction)
		if prioritizeMerge && err == nil {
			// Refresh the non-persisted wake hint after compaction completes so a
			// long merge does not leave the pre-merge +3s hint in the past and
			// trigger an immediate 1ns wakeup while the heavy-work gate cools down.
			postNow := time.Now()
			wakeHint := max(3*time.Second, r.cfg.HeavyWorkGate.CooldownRemaining())
			postDeadline := postNow.Add(wakeHint)
			if stored := r.historyNotBefore.Load(); stored <= postDeadline.UnixNano() {
				result.HistoryRetryDeadline = postDeadline
				result.refreshHistoryRetry(postNow)
			}
		}
		if err == nil {
			err = ctx.Err()
		}
	}
	// Once history has no bounded batch to publish, independently fill the
	// remaining rebuildable sidecar gaps. Sync-critical event-log work already
	// ran above and must not execute twice in one lifecycle pass.
	if err == nil && !spaceDeferred && historyPassRan && !result.Built && !result.HistoryDeferred {
		_, err = r.derivedSidecarCatchupPass(ctx, &result, false)
		if err == nil {
			err = ctx.Err()
		}
	}
	if !r.hasPendingLatest() && r.cfg.DeferLatestBuildWhileSyncing && r.throughputCatchup() && r.historySyncBudgetActive() {
		result.LatestDeferred = true
	} else if err == nil && !spaceDeferred && !r.historyLoad.hard {
		phaseStart := time.Now()
		built, deferred, perr := r.latestPassWithStatusContext(ctx)
		result.LatestDuration = coldSnapshotPhaseDuration(phaseStart)
		result.LatestDeferred = deferred
		if perr != nil {
			err = perr
		} else {
			result.LatestBuilt = built
		}
	}
	if !r.throughputCatchup() && err == nil && result.Built && result.HistoryForcedBusy {
		// Base the next forced admission on work which actually completed. Keeping
		// this assignment after compaction prevents a slow merge from being hidden
		// behind the ordinary history-build duration.
		result.HistoryMinRecovery = r.forcedBusyHistoryRecovery(forcedBusyHistoryWorkDuration(result))
		if result.HistoryPressureActive {
			result.HistoryMinRecovery = r.pressureHistoryRecovery(forcedBusyHistoryWorkDuration(result))
		}
	}
	finishedAt := time.Now()
	if !r.throughputCatchup() && err != nil && result.HistoryForcedBusy && result.HistoryBuildAttempted {
		// Failed forced-busy work consumed the same importer resources as a
		// successful build. Start a fresh recovery window at failure completion;
		// using the admission timestamp would allow a long failed build to retry
		// immediately and recreate the original near-continuous duty cycle.
		recovery := r.forcedBusyHistoryRecovery(0)
		result.HistoryMinRecovery = recovery
		result.extendHistoryRetryDeadline(finishedAt, recovery)
	}
	if r.throughputCatchup() && (result.HistoryBuildAttempted || result.HistoryEventAttempted) {
		r.maintenanceSerial++
		result.historyMaintenanceID = r.maintenanceSerial
		result.historyPriorRecoveryDeadline = r.historyNotBefore.Load()
		result.historyCompletionPending = true
		if deferCompletion {
			r.pendingMaintenanceID = result.historyMaintenanceID
		}
		r.applyThroughputRecovery(&result, start, finishedAt, err)
	}
	result.refreshHistoryRetry(finishedAt)
	r.recordPass(result, start, err)
	if !deferCompletion {
		r.completeHistoryMaintenance(&result, start, time.Now(), err)
	}
	if err != nil {
		r.cancelResultBusyHistoryObservation(&result)
	} else {
		r.armHistoryRecoveryObservation(&result, time.Now())
	}
	return result, err
}

func coldSnapshotPhaseDuration(start time.Time) time.Duration {
	elapsed := time.Since(start)
	if elapsed <= 0 {
		return time.Nanosecond
	}
	return elapsed
}

// PreflightCatalog verifies an existing manifest identity before a lifecycle
// pass can prune hot data. New manifests are bound and signed after the pass,
// once every manifest progress update is complete.
func (r *Runner) PreflightCatalog() error {
	return r.PreflightCatalogWithCutFreezerGate(false)
}

// PreflightCatalogWithCutFreezerGate behaves like PreflightCatalog: an
// already-signed legacy catalog whose checksum matches root manifest.json is
// always frozen into immutable published-manifests/... before OnePass mutates
// manifest.json (preventing HTTPServer.Start checksum mismatches on restart if
// a later stage defers), while an uncovered root manifest whose checksum has
// already drifted from the legacy catalog is not newly signed until contiguous
// [0, cutBlock+1) chain-freezer coverage is present.
func (r *Runner) PreflightCatalogWithCutFreezerGate(requireCutChainFreezer bool) error {
	if r == nil || len(r.cfg.CatalogSigningKey) == 0 {
		return nil
	}
	if r.cfg.CatalogChain == nil {
		return errors.New("snapshots: catalog signing requires a chain identity")
	}
	if err := r.cfg.validate(); err != nil {
		return err
	}
	if _, err := loadProductionManifestReadOnly(r.cfg.Dir); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	manifest, err := EnsureProductionManifestChainIdentity(r.cfg.Dir, *r.cfg.CatalogChain)
	if err != nil {
		return err
	}
	currentManifestChecksum, err := checksumFile(filepath.Join(r.cfg.Dir, ManifestFile))
	if err != nil {
		return err
	}
	// Upgrade a valid legacy catalog before build/merge can mutate its root
	// manifest or retire referenced segments. The immutable copy becomes the
	// first downloader lease and closes the one-pass migration race.
	catalog, err := LoadSnapshotCatalog(r.cfg.Dir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if catalog.ManifestPath == ManifestFile {
		if requireCutChainFreezer && !strings.EqualFold(catalog.ManifestChecksum, currentManifestChecksum) {
			covered, covErr := ManifestHasRequiredCutChainFreezerCoverage(r.cfg.Dir, manifest, nil)
			if covErr != nil {
				return covErr
			}
			if !covered {
				return nil
			}
		}
		_, err = PublishSignedSnapshotCatalog(r.cfg.Dir, r.cfg.CatalogSigningKey)
		return err
	}
	return nil
}

// PublishCatalogIfManifestChanged signs the final manifest view after a
// lifecycle pass. It avoids rehashing every cold segment when the existing
// catalog already authenticates the same manifest for this signer and chain.
func (r *Runner) PublishCatalogIfManifestChanged() (bool, error) {
	return r.PublishCatalogIfManifestChangedWithCutFreezerGate(false)
}

// PublishCatalogIfManifestChangedWithCutFreezerGate signs the final manifest
// view after a lifecycle pass, additionally gating catalog publication on
// contiguous [0, cutBlock+1) chain-freezer coverage when requireCutChainFreezer
// is true.
func (r *Runner) PublishCatalogIfManifestChangedWithCutFreezerGate(requireCutChainFreezer bool) (bool, error) {
	if r == nil || len(r.cfg.CatalogSigningKey) == 0 {
		return false, nil
	}
	if r.cfg.CatalogChain == nil {
		return false, errors.New("snapshots: catalog signing requires a chain identity")
	}
	if err := r.cfg.validate(); err != nil {
		return false, err
	}
	if _, err := loadProductionManifestReadOnly(r.cfg.Dir); err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	manifest, err := EnsureProductionManifestChainIdentity(r.cfg.Dir, *r.cfg.CatalogChain)
	if err != nil {
		return false, err
	}
	if requireCutChainFreezer {
		covered, covErr := ManifestHasRequiredCutChainFreezerCoverage(r.cfg.Dir, manifest, nil)
		if covErr != nil {
			return false, covErr
		}
		if !covered {
			return false, nil
		}
	}
	checksum, err := checksumFile(filepath.Join(r.cfg.Dir, ManifestFile))
	if err != nil {
		return false, err
	}
	if catalog, err := LoadSnapshotCatalog(r.cfg.Dir); err == nil &&
		strings.EqualFold(catalog.ManifestChecksum, checksum) &&
		catalog.ValidateChainIdentity(*r.cfg.CatalogChain) == nil &&
		catalog.VerifySignature([]ed25519.PublicKey{r.cfg.CatalogSigningKey.Public().(ed25519.PublicKey)}) == nil {
		return false, nil
	}
	if _, err := PublishSignedSnapshotCatalog(r.cfg.Dir, r.cfg.CatalogSigningKey); err != nil {
		return false, err
	}
	return true, nil
}

func (r *Runner) onePass() (PassResult, error) {
	return r.onePassWithPressure(HistoryPressure{})
}

func (r *Runner) onePassWithPressure(pressure HistoryPressure) (PassResult, error) {
	return r.onePassWithPressureContext(context.Background(), pressure)
}

func (r *Runner) onePassWithPressureContext(ctx context.Context, pressure HistoryPressure) (result PassResult, err error) {
	if err := ctx.Err(); err != nil {
		return PassResult{}, err
	}
	if !r.cfg.Enabled {
		return PassResult{}, nil
	}
	if err := r.cfg.validate(); err != nil {
		return PassResult{}, err
	}
	if r.chain == nil {
		return PassResult{}, errors.New("snapshots: nil cold builder chain")
	}
	db := r.chain.DB()
	if db == nil {
		return PassResult{}, errors.New("snapshots: nil cold builder database")
	}
	historyCfg, ok := DefaultDomainRegistry().Dataset(r.cfg.HistoryDataset)
	if !ok || historyCfg.BuildHistory == nil {
		return PassResult{}, fmt.Errorf("snapshots: history domain %s is not registered", r.cfg.HistoryDataset)
	}

	solidified := r.chain.LatestSolidifiedBlockNum()
	if solidified <= 0 || uint64(solidified) < r.cfg.HistoryWindow {
		return PassResult{}, nil
	}
	cutoffBlock := uint64(solidified) - r.cfg.HistoryWindow
	finishStage, hasFinishStage, err := r.verifiedFinishStageBlock(db)
	if err != nil {
		return PassResult{}, err
	}
	if hasFinishStage && finishStage < cutoffBlock {
		cutoffBlock = finishStage
	}
	result = PassResult{
		SolidifiedBlock:     uint64(solidified),
		CutoffBlock:         cutoffBlock,
		EligibleCutoffBlock: cutoffBlock,
	}
	// Defer failed-output cleanup BEFORE acquiring the history source view so
	// cleanup executes AFTER both pending pins and any pinned history read lease
	// held by historyDB have been released.
	failedCleanup := &deferredFailedOutputCleanup{dir: r.cfg.Dir}
	defer failedCleanup.Run()
	ctx = withDeferredFailedOutputCleanup(ctx, failedCleanup)

	historyDB := AggregatorDB(db)
	if source, ok := r.chain.(historySourceViewSource); ok {
		view, release, openErr := source.AcquireStateHistorySourceView(ctx)
		if openErr != nil {
			return result, fmt.Errorf("snapshots: acquire history source view: %w", openErr)
		}
		if view == nil || release == nil {
			return result, errors.New("snapshots: history source view is incomplete")
		}
		historyDB = view
		defer func() { err = errors.Join(err, release()) }()
	} else if _, staged, identityErr := rawdb.ReadHistoryStagingIdentity(db); identityErr != nil {
		return result, fmt.Errorf("snapshots: inspect history-source identity: %w", identityErr)
	} else if staged {
		return result, errors.New("snapshots: staged history source lacks a routed view")
	}
	metadataStarted := time.Now()
	var productionManifest *Manifest
	if pinned, ok := historyDB.(interface{ PinnedColdManifestView() PinnedManifestView }); ok {
		productionManifest = pinned.PinnedColdManifestView().manifest
	} else if pinned, ok := historyDB.(interface{ PinnedColdManifest() *Manifest }); ok {
		productionManifest = pinned.PinnedColdManifest()
	} else {
		productionManifest, err = loadOptionalProductionManifest(r.cfg.Dir)
		if err != nil {
			return PassResult{}, err
		}
	}
	cutoffRange, ok, err := historyCfg.HotHistoryTxRangeForBlock(historyDB, cutoffBlock)
	if err != nil {
		return PassResult{}, err
	}
	if !ok && productionManifest != nil {
		cutoffRange, ok, err = stateTxRangeForBlockInManifest(ctx, r.cfg.Dir, productionManifest, cutoffBlock)
		if err != nil {
			return PassResult{}, err
		}
	}
	if !ok {
		return result, nil
	}
	if cutoffRange.EndTxNum < cutoffRange.BeginTxNum {
		return PassResult{}, fmt.Errorf("snapshots: state tx range for block %d is inverted", cutoffBlock)
	}
	visibleEnd, err := coldSnapshotVisibleTxEndFromManifest(productionManifest, r.cfg.HistoryDataset)
	result.HistoryMetadataDuration = coldSnapshotPhaseDuration(metadataStarted)
	if err != nil {
		return PassResult{}, err
	}
	result.PreviousVisibleTx = visibleEnd
	if visibleEnd == ^uint64(0) {
		return result, nil
	}
	searchFromBlock := uint64(0)
	if visibleEnd > 0 {
		previousBuildBlock, hasPreviousBuild, err := r.reconcileSnapshotBuildStageBlock(historyCfg, historyDB, db, productionManifest, visibleEnd, cutoffBlock)
		if err != nil {
			return PassResult{}, err
		}
		if hasPreviousBuild {
			if previousBuildBlock == ^uint64(0) {
				return result, nil
			}
			searchFromBlock = previousBuildBlock + 1
			result.PublishedBlock = previousBuildBlock
		}
	}
	fromTxNum := visibleEnd + 1
	if fromTxNum > cutoffRange.EndTxNum {
		return result, nil
	}

	toTxNum := cutoffRange.EndTxNum
	startBlock, ok, err := firstHotHistoryTxRangeBlockAtOrAfterTx(historyCfg, historyDB, fromTxNum, searchFromBlock, cutoffBlock)
	if err != nil {
		return PassResult{}, err
	}
	if !ok {
		return result, nil
	}
	readyBlocks := cutoffBlock - startBlock + 1
	readyTxNums := toTxNum - fromTxNum + 1
	if r.historySpaceDeferred(pressure) {
		result.HistoryDeferred = true
		result.HistorySpaceDeferred = true
		result.extendHistoryRetryDeadline(time.Now(), r.cfg.Interval)
		return result, nil
	}
	if r.deferHistoryForLoad(&result) {
		return result, nil
	}
	result.HistoryAccelerated = r.historyBuildAccelerated(readyBlocks)
	pressured := r.historyPressureActive(pressure)
	result.HistoryPressureActive = pressured
	if pressured && r.syncActive() {
		result.HistoryAccelerated = true
	}
	if r.shouldCoalesceSteadyHistoryBatch(readyBlocks, readyTxNums, pressured) {
		result.HistorySteadyCoalesced = true
		return result, nil
	}
	batchBlocks := r.cfg.BatchBlocks
	batchTxNums := r.cfg.BatchTxNums
	if r.cfg.DeferHistoryBuildWhileSyncing {
		maxDeferred := r.cfg.MaxDeferredHistoryBlocks
		if maxDeferred == 0 {
			maxDeferred = r.cfg.HistoryWindow
		}
		if source, ok := r.chain.(syncRemainingSource); ok {
			if remaining, active := source.SyncRemainingBlocks(); active && remaining > r.cfg.HistoryWindow {
				if readyBlocks <= maxDeferred && !pressured {
					result.HistoryDeferred = true
					return result, nil
				}
				maxBusyDeferred := r.cfg.MaxBusyDeferredHistoryBlocks
				if maxBusyDeferred < maxDeferred {
					maxBusyDeferred = maxDeferred
				}
				if r.cfg.SyncBuildReady != nil {
					result.HistoryAdmissionChecked = true
					result.HistoryAdmissionReady = r.cfg.SyncBuildReady()
					if !result.HistoryAdmissionReady {
						// Accelerated means an actually unthrottled ready build, not
						// merely a large lag candidate which a busy importer rejected.
						result.HistoryAccelerated = false
						if readyBlocks <= maxBusyDeferred && !pressured {
							result.HistoryBusyResourceReady, result.HistoryModerateL0 = r.busyHistoryAdmission(time.Now())
							if !result.HistoryBusyResourceReady {
								result.HistoryDeferred = true
								r.armBusyHistoryObservation(&result, time.Now())
								return result, nil
							}
						}
						// Both the liveness fallback and a resource opportunity use
						// bounded busy work. In particular, the latter must retain the
						// measured recovery instead of using ready acceleration or
						// falling back to the fixed ordinary build interval.
						result.HistoryForcedBusy = true
						// Above busy remains independently admitted even if this optional
						// tier is unavailable. Never turn that fallback into a wait.
						if !result.HistoryBusyResourceReady && r.historyLoad.moderateL0Ready(time.Now()) {
							_, result.HistoryModerateL0 = r.busyHistoryAdmission(time.Now())
						}
						result.HistoryDebtBlocks = readyBlocks
						result.HistoryDebtGrowth = coldSnapshotSignedDelta(readyBlocks, r.lastLagBlocks.Load())
						// Start conservatively. A successful build replaces this with a
						// duration-derived recovery after all history/compaction work is
						// measured; a failed attempt keeps the full configured interval.
						result.HistoryMinRecovery = r.forcedBusyHistoryRecovery(0)
						batchBlocks = r.forcedBusyHistoryBatchLimit(batchBlocks)
						batchTxNums = r.forcedBusyHistoryBatchLimit(batchTxNums)
					}
				}
			}
		}
	}
	if pressured && !r.throughputCatchup() {
		batchBlocks = min(batchBlocks, pressureHistoryBatchLimit(r.cfg.BatchBlocks))
		if batchTxNums > 0 {
			batchTxNums = min(batchTxNums, pressureHistoryBatchLimit(r.cfg.BatchTxNums))
		}
	}
	batchBlocks, batchTxNums = r.adaptiveHistoryBatchLimitsForPass(batchBlocks, batchTxNums, result.HistoryModerateL0)
	retryCheckedAt := time.Now()
	if retryAfter := r.historyBuildRetryAfter(retryCheckedAt, result.HistoryAccelerated, result.HistoryForcedBusy); retryAfter > 0 {
		result.HistoryDeferred = true
		result.HistoryRateLimited = true
		result.extendHistoryRetryDeadline(retryCheckedAt, retryAfter)
		result.extendHistoryRetryDeadline(retryCheckedAt, r.cfg.HeavyWorkGate.CooldownRemaining())
		return result, nil
	}
	if batchBlocks > 0 {
		batchCutoffBlock := startBlock + batchBlocks - 1
		if batchCutoffBlock < startBlock || batchCutoffBlock > cutoffBlock {
			batchCutoffBlock = cutoffBlock
		}
		if batchCutoffBlock != cutoffBlock {
			cutoffBlock = batchCutoffBlock
			result.CutoffBlock = cutoffBlock
			cutoffRange, ok, err = historyCfg.HotHistoryTxRangeForBlock(historyDB, cutoffBlock)
			if err != nil {
				return result, err
			}
			if !ok {
				return result, nil
			}
			if cutoffRange.EndTxNum < cutoffRange.BeginTxNum {
				return result, fmt.Errorf("snapshots: state tx range for block %d is inverted", cutoffBlock)
			}
			toTxNum = cutoffRange.EndTxNum
		}
	}
	if batchTxNums > 0 && toTxNum >= fromTxNum && toTxNum-fromTxNum >= batchTxNums {
		targetTxNum := fromTxNum + batchTxNums - 1
		if targetTxNum < fromTxNum {
			targetTxNum = ^uint64(0)
		}
		txCutoffBlock, found, err := firstHotHistoryTxRangeBlockAtOrAfterTx(historyCfg, historyDB, targetTxNum, startBlock, cutoffBlock)
		if err != nil {
			return result, err
		}
		if found && txCutoffBlock < cutoffBlock {
			cutoffBlock = txCutoffBlock
			result.CutoffBlock = cutoffBlock
			cutoffRange, ok, err = historyCfg.HotHistoryTxRangeForBlock(historyDB, cutoffBlock)
			if err != nil {
				return result, err
			}
			if !ok {
				return result, nil
			}
			if cutoffRange.EndTxNum < cutoffRange.BeginTxNum {
				return result, fmt.Errorf("snapshots: state tx range for block %d is inverted", cutoffBlock)
			}
			toTxNum = cutoffRange.EndTxNum
		}
	}
	if fromTxNum > toTxNum {
		return result, nil
	}
	if routed, ok := historyDB.(interface{ RequireHotRange(uint64, uint64) error }); ok {
		if err := routed.RequireHotRange(startBlock, cutoffBlock); err != nil {
			return result, fmt.Errorf("snapshots: source range [%d,%d] is not entirely staged-hot: %w", startBlock, cutoffBlock, err)
		}
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	var releaseHeavyWork func()
	var admitted bool
	if !r.revalidateModerateL0Pass(&result) {
		return result, nil
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	catchupBacklog := result.HistoryAccelerated || result.HistoryForcedBusy ||
		pressured || (r.cfg.CatchupUnthrottledLagBlocks > 0 && readyBlocks > r.cfg.CatchupUnthrottledLagBlocks)
	if catchupBacklog && r.cfg.CatchupHeavyWorkCooldown > 0 {
		cooldown := r.historyLeaseCooldown()
		if result.HistoryModerateL0 {
			cooldown = r.cfg.CatchupHeavyWorkCooldown
		}
		releaseHeavyWork, admitted = r.cfg.HeavyWorkGate.TryAcquireNamedWithCooldown(maintenance.HeavyWorkHistory, cooldown)
	} else {
		releaseHeavyWork, admitted = r.cfg.HeavyWorkGate.TryAcquireNamed(maintenance.HeavyWorkHistory)
	}
	if !admitted {
		r.deferHistoryForHeavyWork(&result)
		return result, nil
	}
	defer releaseHeavyWork()
	result.HistoryBuildAttempted = true
	result.historyWasSyncing = r.historySyncBudgetActive()
	result.HistoryBatchBlocks = cutoffBlock - startBlock + 1
	result.HistoryBatchTxNums = toTxNum - fromTxNum + 1
	var readOptions HistoryReadOptions
	readFallback := historyReadStoragePressure
	if !result.HistoryModerateL0 {
		readOptions, readFallback = r.selectHistoryReadOptions(result.HistoryForcedBusy, time.Now())
	}
	// A plain database may be a snapshot factory rather than a pinned view.
	// Inspect the actual acquired view, and close an owned snapshot after all
	// file builders join but before publishing any manifest or stage progress.
	var releaseReadSource func() error
	if readOptions.enabled() {
		view, release, openErr := rawdb.AcquireStateHistoryReadView(historyDB)
		if openErr != nil {
			return result, openErr
		}
		historyDB, releaseReadSource = view, release
		defer func() {
			if releaseReadSource != nil {
				err = errors.Join(err, releaseReadSource())
			}
		}()
	}
	readOptions, readFallback = historyReadOptionsForSource(historyDB, readOptions, readFallback)
	result.HistorySharedReadWorkers = readOptions.Workers
	result.HistorySharedChunkCache = readOptions.ChunkCache
	result.HistoryReadFallbackReason = uint8(readFallback)
	r.historyReadMetrics.begin(readOptions, readFallback, startBlock, cutoffBlock)
	defer func() { r.historyReadMetrics.finish(result.Built) }()

	var snapshotBuildHash common.Hash
	if _, ok := db.(ethdb.KeyValueWriter); ok {
		snapshotBuildHash, err = r.snapshotBuildStageBoundaryHash(db, rawdb.StageSnapshotBuild, cutoffBlock)
		if err != nil {
			return result, err
		}
	}

	var refs []SegmentRef
	buildDerivedSidecars, buildEventLogs := false, false
	var chainDB *rawdb.ChainDB
	var displacedEventAll []SegmentRef
	var displacedEventProofs []*eventLogMergeSourceProof
	eventRange := coldSidecarBlockRange{from: startBlock, to: cutoffBlock}
	var (
		eventAnchor          common.Hash
		eventTargetCapped    bool
		independentEventPair bool
	)
	defer func() {
		closeEventLogMergeSourceProofs(displacedEventProofs)
	}()
	planDerived := func(syncActive bool) (derived, events bool) {
		derived = !(r.cfg.DeferDerivedSidecarsWhileSyncing && syncActive && r.derivedSidecarsConfigured())
		// In serial/coupled mode, EventLogIndependentFrontier keeps event
		// ownership on its independent frontier cursor rather than slicing by
		// state-history [startBlock, cutoffBlock]. When parallel admission is
		// ready below, independent-frontier events are planned over their own
		// frontier range and built concurrently with state history.
		events = !r.cfg.EventLogIndependentFrontier && r.cfg.BuildEventLogs && (derived || (syncActive && r.syncEventLogCatchupEnabled()))
		return derived, events
	}
	prepareDerived := func(derived, events bool) error {
		buildDerivedSidecars, buildEventLogs = derived, events
		if !derived {
			result.DerivedSidecarsDeferred = true
			result.DerivedSidecarsPending = true
		}
		if (derived && r.cfg.BuildBalanceTraces) || events {
			var err error
			chainDB, err = r.derivedIndexChainDB()
			if err != nil {
				return err
			}
		}
		if events {
			closeEventLogMergeSourceProofs(displacedEventProofs)
			displacedEventProofs = nil
			displacedEventAll = eventLogRefsInRange(productionManifest, eventRange.from, eventRange.to)
			if len(displacedEventAll) > 0 {
				var prepErr error
				displacedEventProofs, prepErr = verifyEventLogSourcesBeforeV8Build(ctx, r.cfg.Dir, displacedEventAll)
				if prepErr != nil {
					return prepErr
				}
			}
		}
		return nil
	}
	ctx, releasePending := withPendingOutputScope(ctx, r.cfg.Dir)
	defer releasePending()
	pendingScope := pendingOutputScopeFromContext(ctx)
	publishedManifest := false
	postRenameUncertain := false
	// Atomically release pending pins and transfer reserved slots + ownership
	// pins to failedCleanup before releasePending() runs (LIFO). Pre-existing
	// identical files reused by this pass are excluded from ReleaseForCleanup().
	defer func() {
		if publishedManifest || postRenameUncertain {
			return
		}
		if created := pendingScope.ReleaseForCleanup(); len(created) > 0 {
			failedCleanup.AddCandidates(productionManifest, created...)
		}
	}()
	historyCtx := ctx
	eventCtx := ctx
	historyWaited := func() time.Duration { return 0 }
	eventWaited := func() time.Duration { return 0 }
	if !result.historyWasSyncing && r.cfg.HeavyWorkGate != nil {
		// Give history and event-log builds independent yield accumulators so
		// parallel execution can never double-count overlapping pauses.
		historyCtx, historyWaited = WithForegroundYield(ctx, r.cfg.HeavyWorkGate.PriorityFence())
		eventCtx, eventWaited = WithForegroundYield(ctx, r.cfg.HeavyWorkGate.PriorityFence())
	}
	buildHistory := func() ([]SegmentRef, error) {
		relPath := historyCfg.HistoryPath(fromTxNum, toTxNum)
		if historyCfg.Dataset == SegmentDatasetStateDomainChange && productionManifest != nil && productionManifest.HistoryStagingResetEpoch != 0 {
			// Reset isolation retires the old epoch's immutable trios, but
			// published catalogs and pinned readers may still reference their
			// files. A replayed SOURCE range can have identical tx numbers;
			// give its rebuilt trio a distinct on-disk path.
			relPath = filepath.Join(fmt.Sprintf("history-staging-epoch-%d", productionManifest.HistoryStagingResetEpoch), relPath)
		}
		if historyCfg.BuildHistoryBlockRangeContext != nil {
			return historyCfg.BuildHistoryBlockRangeContext(historyCtx, historyDB, r.cfg.Dir, fromTxNum, toTxNum, startBlock, cutoffBlock, relPath, readOptions)
		}
		if readOptions.enabled() {
			return nil, errors.New("snapshots: enhanced history reader requires a context-aware bounded builder")
		}
		endBuild := beginPendingSnapshotBuild(r.cfg.Dir)
		defer endBuild()
		var built []SegmentRef
		var err error
		if historyCfg.BuildHistoryBlockRange != nil {
			built, err = historyCfg.BuildHistoryBlockRange(historyDB, r.cfg.Dir, fromTxNum, toTxNum, startBlock, cutoffBlock, relPath)
		} else {
			built, err = historyCfg.BuildHistory(historyDB, r.cfg.Dir, fromTxNum, toTxNum, relPath)
		}
		if err == nil {
			pendingScope.PinRefs(built...)
		}
		return built, err
	}
	buildEvents := func() ([]SegmentRef, error) {
		workers := 0
		if result.historyWasSyncing {
			if result.HistoryEventParallel {
				workers = min(eventLogPayloadWorkers(), 3)
			} else {
				workers = min(eventLogPayloadWorkers(), 2)
			}
		}
		return buildEventLogPairFromChainContextWithScope(eventCtx, chainDB, r.cfg.Dir, eventRange.from, eventRange.to, EventLogBuildOptions{
			ETL:     r.cfg.ETL,
			Workers: workers,
		}, pendingScope)
	}
	historyBuildStarted := time.Now()
	if coldSnapshotLog.DebugEnabled() {
		buildBlocks := cutoffBlock - startBlock + 1
		buildTxs := toTxNum - fromTxNum + 1
		backlogBlocks := uint64(0)
		if result.EligibleCutoffBlock > cutoffBlock {
			backlogBlocks = result.EligibleCutoffBlock - cutoffBlock
		}
		coldSnapshotLog.Debug("History cold snapshot build started",
			"dataset", r.cfg.HistoryDataset,
			"fromTx", fromTxNum,
			"toTx", toTxNum,
			"txs", buildTxs,
			"fromBlock", startBlock,
			"toBlock", cutoffBlock,
			"blocks", buildBlocks,
			"eligibleCutoffBlock", result.EligibleCutoffBlock,
			"backlogBlocks", backlogBlocks,
			"accelerated", result.HistoryAccelerated,
			"forcedBusy", result.HistoryForcedBusy,
			"busyResourceReady", result.HistoryBusyResourceReady,
			"moderateL0", result.HistoryModerateL0,
			"historyPressure", pressured,
			"sharedReadWorkers", readOptions.Workers,
			"sharedChunkCache", readOptions.ChunkCache,
			"historyCodecWorkers", readOptions.compressionWorkers(),
			"sharedReadFallback", readFallback,
			"hotHistoryBytes", pressure.HotHistoryBytes,
			"hotHistoryBytesAvailable", pressure.HotHistoryBytesAvailable,
			"freeBytes", pressure.FreeBytes,
			"freeBytesAvailable", pressure.FreeBytesAvailable,
			"minRecovery", result.HistoryMinRecovery,
		)
	}
	buildProgress := startColdSnapshotBuildProgress(r.cfg.HistoryDataset, fromTxNum, toTxNum, startBlock, cutoffBlock, result.EligibleCutoffBlock, 0)
	defer buildProgress.Stop()
	var historyOutput, eventOutput coldSnapshotBuildOutput
	plannedDerived, plannedEvents := planDerived(r.historySyncBudgetActive())
	canParallelIndependent := !result.HistoryModerateL0 && readOptions.Workers == 0 &&
		r.cfg.EventLogIndependentFrontier && !plannedDerived && r.syncEventLogCatchupEnabled()
	runParallel := false
	if canParallelIndependent {
		if r.parallelHistoryEventReady(true, false, time.Now()) {
			planManifest := productionManifest
			if planManifest == nil {
				planManifest = &Manifest{}
			}
			if err := r.reconcileEventLogBuildStageWithHint(planManifest, true, 0); err != nil {
				return result, err
			}
			evPlan, evPlanErr := r.derivedSidecarCatchupPlan(planManifest, result.PublishedBlock, true)
			if evPlanErr != nil {
				return result, evPlanErr
			}
			if evPlan.event != nil && !evPlan.targetDeferred {
				plannedEvents = true
				independentEventPair = true
				eventRange = *evPlan.event
				eventAnchor = evPlan.eventAnchor
				eventTargetCapped = evPlan.eventTargetCapped
				runParallel = true
			}
		}
	} else if !result.HistoryModerateL0 && readOptions.Workers == 0 && r.parallelHistoryEventReady(plannedEvents, plannedDerived, time.Now()) {
		runParallel = true
	}
	// The selected cache-only reader has one consumer and one codec worker.
	// It can share the admitted pair budget; speculative read pools and the
	// reference-container codec topology still build separately.
	if runParallel {
		// Only an admitted pair plans derived work before history. Serial work
		// retains its post-history sync observation and does not require a
		// ChainDB when history fails or yields no output.
		if err := prepareDerived(plannedDerived, plannedEvents); err != nil {
			return result, err
		}
		if err := ctx.Err(); err != nil {
			return result, err
		}
		result.HistoryEventParallel = true
		result.historyIndependentEventPair = independentEventPair
		if independentEventPair && r.throughputCatchup() {
			result.HistoryEventAttempted = true
			result.historyEventBatchBlocks = eventRange.to - eventRange.from + 1
		}
		buildProgress.SetPhase("history+event-log")
		historyOutput, eventOutput, err = buildHistoryEventFiles(ctx, buildHistory, buildEvents)
	} else {
		historyOutput = buildColdSnapshotFiles(buildHistory)
		err = errors.Join(historyOutput.err, ctx.Err())
	}
	refs = historyOutput.refs
	hWaited := historyWaited()
	eWaited := eventWaited()
	if result.HistoryEventParallel {
		result.yieldWaitDuration = max(hWaited, eWaited)
	} else {
		result.yieldWaitDuration = hWaited
	}
	result.HistoryDuration = subtractYieldWait(historyOutput.duration, hWaited)
	result.EventLogDuration = subtractYieldWait(eventOutput.duration, eWaited)
	if releaseReadSource != nil {
		err = errors.Join(err, releaseReadSource())
		releaseReadSource = nil
	}
	if err != nil {
		coldSnapshotLog.Warn("History cold snapshot build failed",
			"dataset", r.cfg.HistoryDataset,
			"fromTx", fromTxNum,
			"toTx", toTxNum,
			"fromBlock", startBlock,
			"toBlock", cutoffBlock,
			"elapsed", time.Since(historyBuildStarted).Round(time.Millisecond),
			"err", err)
		return result, err
	}
	if len(refs) == 0 {
		return result, nil
	}
	historyRefs := len(refs)
	historyBytes := segmentRefsSize(refs)
	result.historyStateBuiltBytes = historyBytes
	coldSnapshotLog.Debug("History cold snapshot history files built",
		"dataset", r.cfg.HistoryDataset,
		"fromTx", fromTxNum,
		"toTx", toTxNum,
		"fromBlock", startBlock,
		"toBlock", cutoffBlock,
		"refs", historyRefs,
		"bytes", historyBytes,
		"elapsed", result.HistoryDuration.Round(time.Millisecond))
	buildProgress.SetPhase("prepare-derived")
	if !result.HistoryEventParallel {
		derived, events := planDerived(r.historySyncBudgetActive())
		if err := prepareDerived(derived, events); err != nil {
			return result, err
		}
	}
	aggregator := NewAggregator(r.cfg.Dir)
	balanceTraceBuilt := false
	if buildDerivedSidecars && r.cfg.BuildBalanceTraces {
		buildProgress.SetPhase("balance-trace")
		balanceTraceStarted := time.Now()
		traceRefs, err := func() ([]SegmentRef, error) {
			endBuild := beginPendingSnapshotBuild(r.cfg.Dir)
			defer endBuild()
			built, buildErr := r.balanceTracePassWithScope(chainDB, db, startBlock, cutoffBlock, pendingScope)
			if buildErr == nil {
				pendingScope.PinRefs(built...)
			}
			return built, buildErr
		}()
		if err != nil {
			return result, err
		}
		if len(traceRefs) > 0 {
			refs = append(refs, traceRefs...)
			balanceTraceBuilt = true
		}
		result.BalanceTraceDuration = coldSnapshotPhaseDuration(balanceTraceStarted)
	}
	eventLogBuilt := false
	var eventLogRef, eventLogIndexRef SegmentRef
	if buildEventLogs {
		if !result.HistoryEventParallel {
			if err := ctx.Err(); err != nil {
				return result, err
			}
			buildProgress.SetPhase("event-log")
			waitedBeforeEvents := eventWaited()
			eventOutput = buildColdSnapshotFiles(buildEvents)
			evWaited := eventWaited() - waitedBeforeEvents
			result.yieldWaitDuration += evWaited
			result.EventLogDuration = subtractYieldWait(eventOutput.duration, evWaited)
			if eventOutput.err != nil {
				return result, eventOutput.err
			}
		}
		eventRefs := eventOutput.refs
		eventLogRef, eventLogIndexRef, err = eventLogBuildCompanions(eventRefs)
		if err != nil {
			return result, err
		}
		result.historyEventBuiltBytes = segmentRefsSize(eventRefs)
		refs = append(refs, eventRefs...)
		// Keep the lookup sidecar aligned with this immutable event segment.
		// Existing adjacent indexes remain active in the manifest; rebuilding a
		// chain-wide index on every catch-up step makes historical sync quadratic.
		eventLogBuilt = true
	}
	sectionBloomBuilt := false
	if buildDerivedSidecars && r.cfg.BuildSectionBlooms {
		buildProgress.SetPhase("section-bloom")
		sectionBloomStarted := time.Now()
		sectionRefs, err := func() ([]SegmentRef, error) {
			endBuild := beginPendingSnapshotBuild(r.cfg.Dir)
			defer endBuild()
			built, buildErr := r.sectionBloomPassWithManifestScope(db, cutoffBlock, productionManifest, pendingScope)
			if buildErr == nil {
				pendingScope.PinRefs(built...)
			}
			return built, buildErr
		}()
		if err != nil {
			return result, err
		}
		if len(sectionRefs) > 0 {
			refs = append(refs, sectionRefs...)
			sectionBloomBuilt = true
		}
		result.SectionBloomDuration = coldSnapshotPhaseDuration(sectionBloomStarted)
	}
	if eventLogBuilt && len(displacedEventProofs) > 0 {
		if err := verifyEventLogMergeSourcesAfterBuild(ctx, displacedEventProofs); err != nil {
			return result, err
		}
	}
	if eventLogBuilt && independentEventPair {
		if err := r.verifyIndependentEventSource(db, eventRange, eventAnchor); err != nil {
			return result, err
		}
	}
	// Existing builders finish their bounded work before returning cancellation.
	// Never publish after observing parent cancellation, even if both files exist.
	if err := ctx.Err(); err != nil {
		return result, err
	}
	buildProgress.SetPhase("publish")
	publishStarted := time.Now()
	metadataStarted = time.Now()
	validate := func(current *Manifest) error {
		if eventLogBuilt {
			if err := validateEventLogRewriteTarget(current, eventRange.from, eventRange.to); err != nil {
				return err
			}
			curDisplaced := eventLogRefsInRange(current, eventRange.from, eventRange.to)
			if !slices.Equal(curDisplaced, displacedEventAll) {
				return fmt.Errorf("snapshots: active event-log refs in [%d,%d] changed concurrently before publication", eventRange.from, eventRange.to)
			}
		}
		if current != nil && historyCfg.Dataset == SegmentDatasetStateDomainChange && historyStagingColdRetentionActive(r.cfg.Dir) {
			for _, existing := range current.Segments {
				if isHistoryCoverageFamilyRef(existing) && existing.normalizedDataset() == SegmentDatasetStateDomainChange && segmentOverlapsAnyFamily(existing, refs) {
					return fmt.Errorf("snapshots: cold history build [%d,%d] overlaps active staged segment %s [%d,%d]",
						fromTxNum, toTxNum, existing.Kind, existing.FromTxNum, existing.ToTxNum)
				}
			}
		}
		return nil
	}
	if hook := testBeforeColdPublicationHook; hook != nil {
		hook(r.cfg.Dir)
	}
	manifest, retiredSweep, err := r.integrateWithRetiredMetadataSweepValidated(ctx, aggregator, fromTxNum, toTxNum, refs, productionManifest, validate)
	result.RetiredMetadataScanned = retiredSweep.Scanned
	result.RetiredMetadataRemoved = retiredSweep.Removed
	result.RetiredMetadataDeferred = retiredSweep.Deferred
	result.HistoryMetadataDuration += coldSnapshotPhaseDuration(metadataStarted)
	if err != nil {
		if isManifestPostRenameSyncError(err) {
			postRenameUncertain = true
		}
		return result, err
	}
	publishedManifest = true
	if eventLogBuilt {
		eventRefs := []SegmentRef{eventLogRef, eventLogIndexRef}
		if err := requireBuiltSegmentsActive(manifest, eventRefs); err != nil {
			return result, fmt.Errorf("snapshots: authenticate cold-builder event-log range [%d,%d]: %w", eventRange.from, eventRange.to, err)
		}
		if err := r.cfg.ColdChainVerificationCache.recordTrustedEventLogs(r.cfg.Dir, eventLogIndexRef, []SegmentRef{eventLogRef}); err != nil {
			return result, fmt.Errorf("snapshots: record trusted cold-builder event-log range [%d,%d]: %w", eventRange.from, eventRange.to, err)
		}
	}
	eventStageCurrent := !eventLogBuilt
	if writer, ok := db.(ethdb.KeyValueWriter); ok {
		if err := func() error {
			manifestProgressStageWriteMu.Lock()
			defer manifestProgressStageWriteMu.Unlock()
			manifestPublicationMu.Lock()
			defer manifestPublicationMu.Unlock()
			current, loadErr := loadProductionManifestReadOnly(r.cfg.Dir)
			if loadErr != nil {
				return loadErr
			}
			if current.HistoryStagingResetEpoch > manifest.HistoryStagingResetEpoch {
				// Superseded by a newer history-staging reset epoch: skip
				// writing cleared pre-reset history/build progress rows.
				return nil
			}
			if current.HistoryStagingResetEpoch < manifest.HistoryStagingResetEpoch {
				return fmt.Errorf("snapshots: on-disk history staging reset epoch %d regressed below committed epoch %d",
					current.HistoryStagingResetEpoch, manifest.HistoryStagingResetEpoch)
			}
			if err := checkDBHistoryStagingResetEpoch(db, current); err != nil {
				return err
			}
			liveVisibleEnd, visErr := coldSnapshotVisibleTxEndFromManifestFrom(current, r.cfg.HistoryDataset, manifestHistoryCoverageOrigin(manifest))
			if visErr != nil {
				return visErr
			}
			if liveVisibleEnd >= toTxNum {
				if err := writeSnapshotBuildStageMonotonicLocked(writer, rawdb.StageSnapshotBuild, cutoffBlock, snapshotBuildHash); err != nil {
					return err
				}
			}
			if eventLogBuilt && chainDB != nil {
				evSourceCap := ^uint64(0)
				if r.cfg.EventLogIndependentFrontier {
					if capNow, capErr := r.independentEventSourceCap(chainDB); capErr != nil {
						return capErr
					} else {
						evSourceCap = capNow
					}
				}
				if proposedEvBlock, ok := eventLogBuildBlockFromManifestUpTo(manifest, evSourceCap); ok {
					eventRow, hasEventRow, evErr := eventLogBuildStageProgressClamped(chainDB, current, evSourceCap, proposedEvBlock)
					if evErr != nil {
						return evErr
					}
					if hasEventRow {
						existingEv, hasExistingEv, readEvErr := rawdb.ReadStageProgressRow(chainDB, eventRow.Stage)
						if readEvErr != nil {
							return readEvErr
						}
						isNoOpEv := hasExistingEv && (existingEv.BlockNum > eventRow.BlockNum ||
							(existingEv.BlockNum == eventRow.BlockNum && existingEv.HasBlockHash == eventRow.HasBlockHash && existingEv.BlockHash == eventRow.BlockHash))
						if isNoOpEv {
							eventStageCurrent = true
						} else {
							// Authenticate ALL supporting event refs covering
							// [1..eventRow.BlockNum] on current, reusing exact
							// previously authenticated anchored refs at or below
							// the canonical stage-hash-bound authBlock (across
							// both forward and descending backlog compaction)
							// while always authenticating replacement/new/wider
							// refs and revalidating revocable StageSnapshotBuild
							// authority for every unanchored ref.
							var eventVerified bool
							authCache := r.verifiedEventLogAuthCache(chainDB, eventRow.BlockNum, 0)
							if r.cfg.EventLogIndependentFrontier {
								evPolicy := eventCanonicalScopePolicy{
									verify:              canonicalEventLogTerminalVerifier(r.chain, evSourceCap),
									legacyStateBoundary: newLazyLegacyEventStateBoundary(r.chain, evSourceCap),
								}
								eventVerified, evErr = verifyManifestEventSourceRefsWithPolicyAndCache(current, 1, eventRow.BlockNum, evPolicy, authCache)
							} else {
								eventVerified, evErr = verifyLiveEventSourceHashesFromDBWithCache(chainDB, current, eventRow.BlockNum, authCache)
							}
							if evErr != nil {
								return evErr
							}
							if eventVerified {
								sameEvRefs := sameEventLogRefsUpTo(manifest, current, eventRow.BlockNum)
								// Sync root directory on ANY manifest replacement (even
								// same-generation replacements with altered refs) before
								// advancing the monotonic event-log build stage row.
								if current.Generation != manifest.Generation || !sameEvRefs || !segmentRefSlicesEqual(current.Segments, manifest.Segments) {
									if err := syncSnapshotOutputDirWithSync(r.cfg.Dir, filepath.Join(r.cfg.Dir, ManifestFile), nil); err != nil {
										return err
									}
								}
								if err := writeEventLogBuildStageRowMonotonicLocked(chainDB, eventRow); err != nil {
									return err
								}
								r.recordVerifiedEventLogPrefix(eventRow.BlockNum, collectEventLogRefsUpTo(current, eventRow.BlockNum))
								eventStageCurrent = true
							}
						}
					}
				}
			}
			progressToWrite := clampProgressToManifestFrom(manifest.Progress, current, manifestHistoryCoverageOrigin(manifest))
			return writeManifestProgressStagesLocked(writer, progressToWrite)
		}(); err != nil {
			return result, err
		}
	} else {
		eventStageCurrent = true
	}
	if r.derivedSidecarsConfigured() {
		plan, planErr := r.derivedSidecarCatchupPlan(manifest, cutoffBlock, false)
		if planErr != nil {
			return result, planErr
		}
		result.DerivedSidecarsPending = plan.pending()
		if independentEventPair && eventLogBuilt && eventStageCurrent && eventTargetCapped && !plan.targetDeferred && plan.event == nil {
			result.EventLogFreezerHandoff = true
		}
	}
	result.Built = true
	result.FromTxNum = fromTxNum
	result.ToTxNum = toTxNum
	result.FromBlock = startBlock
	result.ToBlock = cutoffBlock
	result.PublishedBlock = cutoffBlock
	result.Segment = refs[0]
	result.Segments = append([]SegmentRef(nil), refs...)
	result.SectionBloomBuilt = sectionBloomBuilt
	result.BalanceTraceBuilt = balanceTraceBuilt
	result.EventLogBuilt = eventLogBuilt
	result.Manifest = manifest
	result.PublishDuration = coldSnapshotPhaseDuration(publishStarted)
	buildProgress.Stop()
	logColdSnapshotPublished(r, result, historyBuildStarted, historyRefs, historyBytes)
	return result, nil
}

func logColdSnapshotPublished(r *Runner, result PassResult, started time.Time, historyRefs int, historyBytes uint64) {
	if r == nil || !result.Built {
		return
	}
	elapsed := time.Since(started)
	if result.HistoryForcedBusy {
		// The outer pass will refine this with its measured build plus compaction
		// duration. Most catch-up passes do not compact, so report the adaptive
		// recovery immediately instead of the conservative pre-build placeholder.
		result.HistoryMinRecovery = r.forcedBusyHistoryRecovery(elapsed)
		if r.throughputCatchup() {
			result.HistoryMinRecovery = r.throughputRecovery(elapsed, false)
			if result.HistoryModerateL0 {
				result.HistoryMinRecovery = r.moderateL0Recovery(elapsed, false)
			}
		} else if result.HistoryPressureActive {
			result.HistoryMinRecovery = r.pressureHistoryRecovery(elapsed)
		}
	}
	blocks := result.ToBlock - result.FromBlock + 1
	txs := result.ToTxNum - result.FromTxNum + 1
	backlogBlocks := uint64(0)
	if result.EligibleCutoffBlock > result.PublishedBlock {
		backlogBlocks = result.EligibleCutoffBlock - result.PublishedBlock
	}
	totalBytes := segmentRefsSize(result.Segments)
	if coldSnapshotLog.DebugEnabled() {
		debugFields := []any{
			"dataset", r.cfg.HistoryDataset,
			"fromTx", result.FromTxNum,
			"toTx", result.ToTxNum,
			"historyRefs", historyRefs,
			"totalRefs", len(result.Segments),
			"historyBytes", gtronlog.Bytes(historyBytes),
			"totalBytes", gtronlog.Bytes(totalBytes),
			"historyElapsed", gtronlog.Duration(result.HistoryDuration),
			"eventLogElapsed", gtronlog.Duration(result.EventLogDuration),
			"publishElapsed", gtronlog.Duration(result.PublishDuration),
			"balanceTraceElapsed", gtronlog.Duration(result.BalanceTraceDuration),
			"sectionBloomElapsed", gtronlog.Duration(result.SectionBloomDuration),
			"historyEventParallel", result.HistoryEventParallel,
			"sharedReadWorkers", result.HistorySharedReadWorkers,
			"sharedChunkCache", result.HistorySharedChunkCache,
			"historyCodecWorkers", (HistoryReadOptions{Workers: result.HistorySharedReadWorkers, ChunkCache: result.HistorySharedChunkCache}).compressionWorkers(),
			"retiredMetadataScanned", result.RetiredMetadataScanned,
			"retiredMetadataRemoved", result.RetiredMetadataRemoved,
			"eligibleCutoffBlock", result.EligibleCutoffBlock,
			"accelerated", result.HistoryAccelerated,
			"forcedBusy", result.HistoryForcedBusy,
			"busyResourceReady", result.HistoryBusyResourceReady,
			"moderateL0", result.HistoryModerateL0,
			"minRecovery", gtronlog.Duration(result.HistoryMinRecovery),
		}
		if result.HistoryReadFallbackReason != 0 {
			debugFields = append(debugFields, "sharedReadFallback", result.HistoryReadFallbackReason)
		}
		if result.RetiredMetadataDeferred != "" {
			debugFields = append(debugFields, "retiredMetadataDeferred", result.RetiredMetadataDeferred)
		}
		if result.HistoryForcedBusy {
			debugFields = append(debugFields, "dutyCyclePPM", coldSnapshotDutyPPM(elapsed, result.HistoryMinRecovery))
			if r.throughputCatchup() {
				debugFields = append(debugFields, "recoveryProvisional", true)
			}
		}
		coldSnapshotLog.Debug("Published cold history details", debugFields...)
	}

	ctx := []any{
		"from", result.FromBlock,
		"to", result.ToBlock,
		"blocks", blocks,
		"txs", txs,
		"size", gtronlog.Bytes(totalBytes),
		"blk/s", gtronlog.Rate(coldSnapshotRawRate(blocks, elapsed)),
		"backlog", backlogBlocks,
	}
	if r.cfg.HistoryDataset != "" && r.cfg.HistoryDataset != SegmentDatasetStateDomainChange {
		ctx = append(ctx, "dataset", r.cfg.HistoryDataset)
	}
	previousLag := r.lastLagBlocks.Load()
	previousAt := r.lastHistoryBuildAt.Load()
	if previousAt > 0 {
		window := time.Since(time.Unix(0, previousAt))
		if window >= coldSnapshotCatchupRateReset {
			// Do not let a pre-pause EWMA leak into the next short build when
			// the first post-pause pass merely holds or increases the backlog.
			r.catchupRate = 0
		}
		if previousLag > backlogBlocks {
			instantRate := coldSnapshotRawRate(previousLag-backlogBlocks, window)
			if instantRate > 0 {
				r.catchupRate = smoothColdSnapshotCatchupRate(r.catchupRate, instantRate, window)
				ctx = append(ctx, "catchup", gtronlog.Rate(r.catchupRate))
				if eta, ok := coldSnapshotETA(backlogBlocks, r.catchupRate); ok {
					ctx = append(ctx, "eta", gtronlog.ETA(eta))
				}
			}
		}
	}
	info, suppressed := coldSnapshotPublishLogDecision(r, result, time.Now())
	if info && suppressed > 0 {
		ctx = append(ctx, "suppressed", suppressed)
	}
	ctx = append(ctx, "elapsed", gtronlog.Duration(elapsed))
	if info {
		coldSnapshotLog.Info("Published cold history", ctx...)
	} else {
		coldSnapshotLog.Debug("Published cold history", ctx...)
	}
}

func coldSnapshotPublishLogDecision(r *Runner, result PassResult, now time.Time) (info bool, suppressed uint64) {
	if r == nil {
		return true, 0
	}
	// Both idle acceleration and busy throughput can publish every few seconds.
	// Keep normal cadence and the final catch-up publication visible immediately.
	if (!result.HistoryAccelerated && !result.HistoryForcedBusy) || result.EligibleCutoffBlock <= result.PublishedBlock {
		r.lastHistoryPublishLogAt.Store(now.UnixNano())
		return true, r.historyPublishSuppressed.Swap(0)
	}

	// Genesis catch-up can publish a bounded segment every few seconds. Keep
	// every durable boundary at Debug, but sample the Info cursor at 30s and
	// report how many successful publications were suppressed in between.
	r.historyPublishSuppressed.Add(1)
	last := r.lastHistoryPublishLogAt.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < coldSnapshotPublishLogInterval {
		return false, 0
	}
	if !r.lastHistoryPublishLogAt.CompareAndSwap(last, now.UnixNano()) {
		return false, 0
	}
	count := r.historyPublishSuppressed.Swap(0)
	if count > 0 {
		count-- // The current publication is represented by the Info record.
	}
	return true, count
}

func coldSnapshotRate(items uint64, elapsed time.Duration) float64 {
	return coldSnapshotDisplayRate(coldSnapshotRawRate(items, elapsed))
}

func coldSnapshotRawRate(items uint64, elapsed time.Duration) float64 {
	if items == 0 || elapsed <= 0 {
		return 0
	}
	return float64(items) / elapsed.Seconds()
}

func coldSnapshotDisplayRate(rate float64) float64 {
	if rate <= 0 || math.IsNaN(rate) || math.IsInf(rate, 0) {
		return 0
	}
	precision := 100.0
	if rate < 0.01 {
		precision = 10_000
	}
	return math.Round(rate*precision) / precision
}

func smoothColdSnapshotCatchupRate(previous, instant float64, window time.Duration) float64 {
	if instant <= 0 {
		return previous
	}
	if previous <= 0 || window >= coldSnapshotCatchupRateReset {
		return instant
	}
	return previous*0.8 + instant*0.2
}

func coldSnapshotETA(items uint64, rate float64) (time.Duration, bool) {
	if items == 0 || rate <= 0 || math.IsNaN(rate) || math.IsInf(rate, 0) {
		return 0, false
	}
	seconds := float64(items) / rate
	maxSeconds := float64(math.MaxInt64) / float64(time.Second)
	if math.IsNaN(seconds) || math.IsInf(seconds, 0) || seconds > maxSeconds {
		return 0, false
	}
	return time.Duration(seconds * float64(time.Second)).Round(time.Second), true
}

func segmentRefsSize(refs []SegmentRef) uint64 {
	var total uint64
	for _, ref := range refs {
		if ^uint64(0)-total < ref.Size {
			return ^uint64(0)
		}
		total += ref.Size
	}
	return total
}

func (r *Runner) shouldCoalesceSteadyHistoryBatch(readyBlocks, readyTxNums uint64, pressured bool) bool {
	if r == nil || pressured || r.historySyncBudgetActive() {
		return false
	}
	minBlocks := r.cfg.MinSteadyBatchBlocks
	minTxNums := r.cfg.MinSteadyBatchTxNums
	if minBlocks == 0 && minTxNums == 0 {
		return false
	}
	if minBlocks > 0 && readyBlocks >= minBlocks {
		return false
	}
	if minTxNums > 0 && readyTxNums >= minTxNums {
		return false
	}
	return true
}

func (r *Runner) historyBuildAccelerated(readyBlocks uint64) bool {
	if r == nil || r.cfg.CatchupUnthrottledLagBlocks == 0 || readyBlocks <= r.cfg.CatchupUnthrottledLagBlocks {
		return false
	}
	source, ok := r.chain.(syncRemainingSource)
	if !ok {
		return false
	}
	_, active := source.SyncRemainingBlocks()
	return active
}

func (r *Runner) historyBuildRetryAfter(now time.Time, accelerated, forcedBusy bool) time.Duration {
	if r.throughputCatchup() {
		if deadline := r.historyNotBefore.Load(); deadline > now.UnixNano() {
			return time.Unix(0, deadline).Sub(now)
		}
	}
	if r == nil || r.cfg.CatchupBuildMinInterval <= 0 {
		return 0
	}
	source, ok := r.chain.(syncRemainingSource)
	if !ok {
		return 0
	}
	if _, active := source.SyncRemainingBlocks(); !active {
		return 0
	}
	// Ready accelerated catch-up retains the existing unthrottled behavior.
	// Only an accelerated pass which overrides a busy importer is rate-limited.
	if accelerated && !forcedBusy {
		return 0
	}
	interval := r.cfg.CatchupBuildMinInterval
	last := r.lastHistoryBuildAt.Load()
	if forcedBusy {
		if attempted := r.lastForcedBusyAttemptAt.Load(); attempted >= last && attempted > 0 {
			last = attempted
			if recovery := time.Duration(r.lastForcedAttemptRecovery.Load()); recovery > 0 {
				interval = recovery
			}
		}
	}
	if last <= 0 {
		return 0
	}
	elapsed := now.Sub(time.Unix(0, last))
	if elapsed >= interval {
		return 0
	}
	retryAfter := interval - elapsed
	// A wall-clock correction must not turn a bounded recovery window into an
	// arbitrarily long defer.
	if retryAfter > interval {
		return interval
	}
	return retryAfter
}

func (r *Runner) forcedBusyHistoryBatchLimit(configured uint64) uint64 {
	if r.throughputCatchup() {
		return configured
	}
	if r == nil || configured <= 1 || r.cfg.CatchupBuildMinInterval <= 0 || r.cfg.CatchupHeavyWorkCooldown <= 0 {
		return configured
	}
	divisor := uint64(r.cfg.CatchupBuildMinInterval / r.cfg.CatchupHeavyWorkCooldown)
	if divisor <= 1 {
		return configured
	}
	if divisor > maxForcedBusyBatchDivisor {
		divisor = maxForcedBusyBatchDivisor
	}
	limited := configured / divisor
	if limited == 0 {
		return 1
	}
	return limited
}

func (r *Runner) forcedBusyHistoryRecovery(work time.Duration) time.Duration {
	if r == nil {
		return 0
	}
	maxRecovery := r.cfg.CatchupBuildMinInterval
	if r.cfg.HeavyWorkGate != nil && r.cfg.CatchupHeavyWorkCooldown > maxRecovery {
		maxRecovery = r.cfg.CatchupHeavyWorkCooldown
	}
	if maxRecovery <= 0 {
		return 0
	}
	minRecovery := maxRecovery / 2
	if minRecovery <= 0 {
		minRecovery = maxRecovery
	}
	if work <= 0 {
		return maxRecovery
	}
	recovery := maxRecovery
	if work <= time.Duration(math.MaxInt64/forcedBusyRecoveryWorkMultiplier) {
		recovery = work * time.Duration(forcedBusyRecoveryWorkMultiplier)
	}
	if recovery < minRecovery {
		return minRecovery
	}
	if recovery > maxRecovery {
		return maxRecovery
	}
	return recovery
}

func forcedBusyHistoryWorkDuration(result PassResult) time.Duration {
	var total time.Duration
	for _, duration := range []time.Duration{result.BuildDuration, result.BeforeMergeDuration, result.CompactionDuration} {
		if duration > time.Duration(math.MaxInt64)-total {
			return time.Duration(math.MaxInt64)
		}
		total += duration
	}
	return total
}

func coldSnapshotDutyPPM(work, recovery time.Duration) uint64 {
	if work <= 0 {
		return 0
	}
	if recovery <= 0 {
		return coldSnapshotDutyCyclePPM
	}
	duty := uint64(math.Round(float64(coldSnapshotDutyCyclePPM) * float64(work) / (float64(work) + float64(recovery))))
	if duty == 0 {
		return 1
	}
	if duty > coldSnapshotDutyCyclePPM {
		return coldSnapshotDutyCyclePPM
	}
	return duty
}

func coldSnapshotSignedDelta(current, previous uint64) int64 {
	const max = uint64(math.MaxInt64)
	if current >= previous {
		delta := current - previous
		if delta > max {
			return math.MaxInt64
		}
		return int64(delta)
	}
	delta := previous - current
	if delta > max {
		return -math.MaxInt64
	}
	return -int64(delta)
}

func writeSnapshotBuildStage(writer ethdb.KeyValueWriter, stage rawdb.StageID, block uint64, hash common.Hash) error {
	if writer == nil {
		return errNilStageProgressStore
	}
	if hash == (common.Hash{}) {
		return fmt.Errorf("snapshots: missing canonical hash for %s stage block %d", stage, block)
	}
	return rawdb.WriteStageProgressWithHash(writer, stage, block, hash)
}

func (r *Runner) snapshotBuildStageBoundaryHash(db AggregatorDB, stage rawdb.StageID, block uint64) (common.Hash, error) {
	hash, ok, err := r.snapshotBuildStageCanonicalHash(db, stage, block)
	if err != nil {
		return common.Hash{}, err
	}
	if !ok {
		return common.Hash{}, fmt.Errorf("snapshots: missing canonical hash for %s stage block %d", stage, block)
	}
	return hash, nil
}

func (r *Runner) snapshotBuildStageCanonicalHash(db AggregatorDB, stage rawdb.StageID, block uint64) (common.Hash, bool, error) {
	if db == nil {
		return common.Hash{}, false, fmt.Errorf("snapshots: %s stage block %d requires readable database", stage, block)
	}
	hash, ok, err := r.canonicalHashLookup(db)(block)
	if err != nil {
		return common.Hash{}, false, fmt.Errorf("snapshots: read %s stage block %d canonical hash: %w", stage, block, err)
	}
	if ok && hash != (common.Hash{}) {
		return hash, true, nil
	}
	return common.Hash{}, false, nil
}

func (r *Runner) verifiedFinishStageBlock(db AggregatorDB) (uint64, bool, error) {
	block, ok, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(db, rawdb.StageFinish, r.canonicalHashLookup(db))
	if err != nil {
		return 0, ok, fmt.Errorf("snapshots: %w", err)
	}
	return block, ok, nil
}

func (r *Runner) verifiedSnapshotBuildStageBlock(db AggregatorDB) (uint64, bool, error) {
	block, ok, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(db, rawdb.StageSnapshotBuild, r.canonicalHashLookup(db))
	if err != nil {
		return 0, ok, fmt.Errorf("snapshots: %w", err)
	}
	return block, ok, nil
}

// reconcileSnapshotBuildStageBlock repairs the filesystem-manifest/DB-stage
// crash boundary. Snap history always publishes complete blocks, so the
// manifest's contiguous visible tx end maps back to exactly one block via hot
// or cold StateTxRange metadata even if the hash-bound stage write was lost or
// stale or the hot StateTxRange row was already pruned.
func (r *Runner) reconcileSnapshotBuildStageBlock(cfg DomainCfg, historyDB, stageDB AggregatorDB, manifest *Manifest, visibleEnd, cutoffBlock uint64) (uint64, bool, error) {
	stageBlock, hasStage, err := r.verifiedSnapshotBuildStageBlock(stageDB)
	if err != nil {
		return 0, false, err
	}
	recoveryFromBlock := uint64(0)
	if hasStage && cfg.ReadHotHistoryTxRange != nil {
		row, ok, readErr := cfg.ReadHotHistoryTxRange(historyDB, stageBlock)
		if readErr != nil {
			return 0, false, readErr
		}
		if !ok && manifest != nil {
			row, ok, readErr = stateTxRangeForBlockInManifest(context.Background(), r.cfg.Dir, manifest, stageBlock)
			if readErr != nil {
				return 0, false, readErr
			}
		}
		if ok && row != nil && row.EndTxNum == visibleEnd {
			return stageBlock, true, nil
		}
		if ok && row != nil && row.EndTxNum < visibleEnd && stageBlock != ^uint64(0) {
			recoveryFromBlock = stageBlock + 1
		}
	}
	if cfg.ReadHotHistoryTxRange == nil {
		return stageBlock, hasStage, nil
	}
	recovered, ok, err := firstHotHistoryTxRangeBlockAtOrAfterTx(cfg, historyDB, visibleEnd, recoveryFromBlock, cutoffBlock)
	if err != nil {
		return 0, false, err
	}
	var resolved bool
	if ok {
		row, hotOK, err := cfg.ReadHotHistoryTxRange(historyDB, recovered)
		if err != nil {
			return 0, false, err
		}
		if hotOK && row != nil && row.BeginTxNum <= visibleEnd && row.EndTxNum == visibleEnd {
			resolved = true
		}
	}
	if !resolved && manifest != nil {
		coldRow, coldOK, coldErr := stateTxRangeForTxNumInManifest(context.Background(), r.cfg.Dir, manifest, visibleEnd)
		if coldErr != nil {
			return 0, false, coldErr
		}
		if coldOK && coldRow != nil && coldRow.BeginTxNum <= visibleEnd && coldRow.EndTxNum == visibleEnd {
			recovered = coldRow.BlockNum
			resolved = true
		}
	}
	if !resolved {
		if !ok {
			return stageBlock, hasStage, nil
		}
		return 0, false, fmt.Errorf("snapshots: visible history tx %d does not end recovered block %d", visibleEnd, recovered)
	}
	hash, err := r.snapshotBuildStageBoundaryHash(stageDB, rawdb.StageSnapshotBuild, recovered)
	if err != nil {
		return 0, false, err
	}
	if writer, ok := stageDB.(ethdb.KeyValueWriter); ok {
		reconciledBlock, reconciledOK, writeErr := func() (uint64, bool, error) {
			manifestProgressStageWriteMu.Lock()
			defer manifestProgressStageWriteMu.Unlock()
			manifestPublicationMu.Lock()
			defer manifestPublicationMu.Unlock()
			current, loadErr := loadProductionManifestReadOnly(r.cfg.Dir)
			if loadErr != nil && !os.IsNotExist(loadErr) {
				return 0, false, loadErr
			}
			if manifest != nil && current != nil {
				if current.HistoryStagingResetEpoch > manifest.HistoryStagingResetEpoch {
					// Superseded by a newer history-staging reset epoch: skip
					// writing a pre-reset SnapshotBuild boundary.
					return 0, false, nil
				}
				if current.HistoryStagingResetEpoch < manifest.HistoryStagingResetEpoch {
					return 0, false, fmt.Errorf("snapshots: on-disk history staging reset epoch %d regressed below pinned epoch %d",
						current.HistoryStagingResetEpoch, manifest.HistoryStagingResetEpoch)
				}
			}
			liveVisibleEnd, visErr := coldSnapshotVisibleTxEndFromManifestFrom(current, r.cfg.HistoryDataset, manifestHistoryCoverageOrigin(manifest))
			if visErr != nil {
				return 0, false, visErr
			}
			if liveVisibleEnd != visibleEnd {
				if liveVisibleEnd > visibleEnd {
					return r.verifiedSnapshotBuildStageBlock(stageDB)
				}
				return 0, false, nil
			}
			if err := checkDBHistoryStagingResetEpoch(stageDB, current); err != nil {
				return 0, false, err
			}
			// Reconfirm manifest root directory durability before committing
			// recovered SnapshotBuild stage progress so a crash cannot restore
			// an older manifest while retaining a newer DB stage boundary.
			if err := syncSnapshotOutputDirWithSync(r.cfg.Dir, filepath.Join(r.cfg.Dir, ManifestFile), nil); err != nil {
				return 0, false, err
			}
			existing, exists, readErr := rawdb.ReadStageProgressRow(stageDB, rawdb.StageSnapshotBuild)
			if readErr != nil {
				return 0, false, readErr
			}
			// Under manifestProgressStageWriteMu -> manifestPublicationMu with
			// liveVisibleEnd == visibleEnd, recovered is the exact live
			// authoritative boundary; writing even when existing.BlockNum >
			// recovered repairs an invalid/orphaned higher DB stage row.
			if exists && existing.BlockNum == recovered && existing.HasBlockHash && existing.BlockHash == hash {
				return recovered, true, nil
			}
			if err := writeSnapshotBuildStage(writer, rawdb.StageSnapshotBuild, recovered, hash); err != nil {
				return 0, false, err
			}
			return recovered, true, nil
		}()
		if writeErr != nil {
			return 0, false, writeErr
		}
		return reconciledBlock, reconciledOK, nil
	}
	return recovered, true, nil
}

func (r *Runner) canonicalHashLookup(db AggregatorDB) func(uint64) (common.Hash, bool, error) {
	return func(blockNum uint64) (common.Hash, bool, error) {
		if r != nil && r.chain != nil {
			if source, ok := r.chain.(canonicalHashLookupSource); ok {
				return source.CanonicalBlockHashStrict(blockNum)
			}
			if source, ok := r.chain.(canonicalHashSource); ok {
				hash, ok := source.CanonicalBlockHash(blockNum)
				return hash, ok, nil
			}
		}
		return rawdb.ReadBlockHashByNumberStrict(db, blockNum)
	}
}

func (r *Runner) balanceTracePass(chain *rawdb.ChainDB, db AggregatorDB, fromBlock, toBlock uint64) ([]SegmentRef, error) {
	return r.balanceTracePassWithScope(chain, db, fromBlock, toBlock, nil)
}

func (r *Runner) balanceTracePassWithScope(chain *rawdb.ChainDB, db AggregatorDB, fromBlock, toBlock uint64, ownerScope *pendingOutputScope) ([]SegmentRef, error) {
	if r == nil || !r.cfg.BuildBalanceTraces {
		return nil, nil
	}
	if chain == nil {
		return nil, errors.New("snapshots: nil balance trace chain database")
	}
	if db == nil {
		return nil, errors.New("snapshots: nil balance trace build database")
	}
	// Fast precheck: BuildBalanceTraceSegmentFromDBWithOptions only freezes hot
	// BlockBalanceTrace rows from db. When no hot BlockBalanceTrace row exists
	// anywhere in [fromBlock, toBlock], coverage is necessarily missing (and
	// cannot have a hot-row mismatch), avoiding reading and decoding hundreds
	// of full canonical blocks from the ancient freezer on every history batch.
	if fromBlock <= toBlock && toBlock <= math.MaxInt64 {
		hasHotTrace := false
		if err := rawdb.IterateBlockBalanceTraceRows(db, int64(fromBlock), int64(toBlock), func(_ int64, _ []byte) (bool, error) {
			hasHotTrace = true
			return false, nil
		}); err == nil && !hasHotTrace {
			return nil, nil
		}
	}
	coverage, err := rawdb.AuditBlockBalanceTraceCoverage(chain, db, fromBlock, toBlock, 1)
	if err != nil {
		return nil, err
	}
	if coverage.MismatchedBlockBalanceTrace > 0 {
		detail := ""
		if len(coverage.Issues) > 0 {
			detail = ": " + coverage.Issues[0].Detail
		}
		return nil, fmt.Errorf("snapshots: balance trace coverage mismatch over [%d,%d]%s", fromBlock, toBlock, detail)
	}
	if coverage.MissingBlockBalanceTrace > 0 || coverage.MissingAccountTrace > 0 {
		return nil, nil
	}
	ref, err := buildBalanceTraceSegmentFromDBWithScope(db, r.cfg.Dir, BalanceTraceSegmentPath(fromBlock, toBlock), fromBlock, toBlock, r.cfg.ETL, ownerScope)
	if err != nil {
		if ref.Path != "" {
			return []SegmentRef{ref}, err
		}
		return nil, err
	}
	return []SegmentRef{ref}, nil
}

func (r *Runner) sectionBloomPass(db AggregatorDB, cutoffBlock uint64) ([]SegmentRef, error) {
	manifest, err := loadOptionalProductionManifest(r.cfg.Dir)
	if err != nil {
		return nil, err
	}
	return r.sectionBloomPassWithManifest(db, cutoffBlock, manifest)
}

func (r *Runner) sectionBloomPassWithManifest(db AggregatorDB, cutoffBlock uint64, manifest *Manifest) ([]SegmentRef, error) {
	return r.sectionBloomPassWithManifestScope(db, cutoffBlock, manifest, nil)
}

func (r *Runner) sectionBloomPassWithManifestScope(db AggregatorDB, cutoffBlock uint64, manifest *Manifest, ownerScope *pendingOutputScope) ([]SegmentRef, error) {
	if r == nil || !r.cfg.BuildSectionBlooms {
		return nil, nil
	}
	if db == nil {
		return nil, errors.New("snapshots: nil section bloom build database")
	}
	next, ok, err := nextSectionBloomCatchupRange(manifest, cutoffBlock)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	ref, err := buildSectionBloomSegmentFromDBWithScope(db, r.cfg.Dir, SectionBloomSegmentPath(next.from, next.to), next.from, next.to, r.cfg.ETL, ownerScope)
	if err != nil {
		return nil, err
	}
	return []SegmentRef{ref}, nil
}

// sectionBloomFullSectionCoverage reduces the manifest to one compact coverage
// vector in O(manifest segments + chain sections). The old hot path called
// sectionBloomRefs for every section, rescanning and sorting the complete
// manifest thousands of times on mainnet.
func sectionBloomFullSectionCoverage(manifest *Manifest, maxSection uint64) ([]bool, error) {
	maxInt := uint64(^uint(0) >> 1)
	if maxSection > maxInt-2 {
		return nil, fmt.Errorf("snapshots: section bloom coverage %d exceeds addressable memory", maxSection)
	}
	delta := make([]int64, int(maxSection)+2)
	blocksPerSection := uint64(rawdb.SectionBloomBlockPerSection)
	if manifest != nil {
		for _, ref := range manifest.Segments {
			if ref.Kind != SegmentSectionBloom || ref.normalizedDataset() != SegmentDatasetSectionBloom {
				continue
			}
			first := ref.FromTxNum / blocksPerSection
			if ref.FromTxNum%blocksPerSection != 0 {
				first++
			}
			last := ref.ToTxNum / blocksPerSection
			if ref.ToTxNum%blocksPerSection != blocksPerSection-1 {
				if last == 0 {
					continue
				}
				last--
			}
			if first > last || first > maxSection {
				continue
			}
			if last > maxSection {
				last = maxSection
			}
			delta[int(first)]++
			delta[int(last)+1]--
		}
	}
	covered := make([]bool, int(maxSection)+1)
	var active int64
	for section := range covered {
		active += delta[section]
		covered[section] = active > 0
	}
	return covered, nil
}

func sectionBloomManifestCoversFullSection(manifest *Manifest, section uint64) bool {
	if manifest == nil {
		return false
	}
	fromBlock := section * rawdb.SectionBloomBlockPerSection
	toBlock := sectionBloomSectionEndBlock(section)
	for _, ref := range sectionBloomRefs(manifest) {
		if ref.FromTxNum <= fromBlock && ref.ToTxNum >= toBlock {
			return true
		}
	}
	return false
}

type eventLogChainSource interface {
	EventLogDB() *rawdb.ChainDB
}

func (r *Runner) eventLogTxHashResolverForChain(chainDB *rawdb.ChainDB) EventLogTxHashResolver {
	if r != nil && r.cfg.EventLogTxHashResolver != nil {
		return r.cfg.EventLogTxHashResolver
	}
	if chainDB != nil {
		return NewChainDBEventLogTxHashResolver(chainDB)
	}
	return nil
}

func (r *Runner) derivedIndexChainDB() (*rawdb.ChainDB, error) {
	if r == nil || r.chain == nil {
		return nil, errors.New("snapshots: nil derived index chain source")
	}
	if source, ok := r.chain.(eventLogChainSource); ok {
		if db := source.EventLogDB(); db != nil {
			return db, nil
		}
	}
	if db, ok := r.chain.DB().(*rawdb.ChainDB); ok && db != nil {
		return db, nil
	}
	return nil, errors.New("snapshots: derived index build requires rawdb.ChainDB")
}

type coldSidecarBlockRange struct {
	from uint64
	to   uint64
}

func (r *Runner) syncActive() bool {
	if r == nil || r.chain == nil {
		return false
	}
	source, ok := r.chain.(syncRemainingSource)
	if !ok {
		return false
	}
	_, active := source.SyncRemainingBlocks()
	return active
}

func (r *Runner) derivedSidecarsConfigured() bool {
	return r != nil && (r.cfg.BuildBalanceTraces || r.cfg.BuildSectionBlooms || r.cfg.BuildEventLogs)
}

func (r *Runner) syncEventLogCatchupEnabled() bool {
	return r != nil && r.cfg.BuildEventLogs && r.cfg.BuildEventLogsWhileSyncing
}

func (r *Runner) syncEventLogMinUncappedBlocks() uint64 {
	if r == nil || !r.cfg.EventLogIndependentFrontier {
		return 0
	}
	if r.cfg.SyncEventLogMinUncappedBlocks > 0 {
		return r.cfg.SyncEventLogMinUncappedBlocks
	}
	if r.cfg.SyncEventLogCatchupBlocks < 1024 {
		return 0
	}
	return min(defaultSyncEventLogMinUncappedBlocks, r.cfg.SyncEventLogCatchupBlocks/16)
}

func (r *Runner) persistProbedHistoryWatermarks(probed PassResult) {
	if r == nil || probed.SolidifiedBlock == 0 {
		return
	}
	r.lastSolidified.Store(probed.SolidifiedBlock)
	r.lastCutoffBlock.Store(probed.CutoffBlock)
	r.lastEligibleCutoff.Store(probed.EligibleCutoffBlock)
	published := r.lastPublishedBlock.Load()
	if probed.PublishedBlock > 0 {
		published = probed.PublishedBlock
		r.lastPublishedBlock.Store(published)
	}
	var lag uint64
	if probed.EligibleCutoffBlock > published {
		lag = probed.EligibleCutoffBlock - published
	}
	r.lastLagBlocks.Store(lag)
}

func (r *Runner) syncEventLogWorkers(now time.Time) int {
	maxWorkers := 2
	if r != nil && runtime.GOMAXPROCS(0) >= 8 && r.historyLoad.cpuBurstReady(now) &&
		r.cfg.ParallelHistoryEventReady != nil && r.cfg.ParallelHistoryEventReady() {
		maxWorkers = 4
	}
	return min(eventLogPayloadWorkers(), maxWorkers)
}

func (r *Runner) historyBacklogNeedsFairTurn(pressure HistoryPressure) bool {
	if r == nil {
		return false
	}
	if r.historyPressureActive(pressure) {
		return true
	}
	maxDeferred := r.cfg.MaxDeferredHistoryBlocks
	if maxDeferred == 0 {
		maxDeferred = r.cfg.HistoryWindow
	}
	if r.lastLagBlocks.Load() > maxDeferred {
		return true
	}
	// Before the first history pass updates lastLagBlocks (e.g. immediately
	// after node restart), estimate lag from solidified - HistoryWindow -
	// lastPublishedBlock so a large cold-history backlog cannot remain starved
	// behind event-log catch-up.
	if r.chain != nil {
		if solid := r.chain.LatestSolidifiedBlockNum(); solid > 0 && uint64(solid) > r.cfg.HistoryWindow {
			cutoff := uint64(solid) - r.cfg.HistoryWindow
			published := r.lastPublishedBlock.Load()
			if cutoff > published && cutoff-published > maxDeferred {
				return true
			}
		}
	}
	return false
}

// derivedSidecarCatchupPass publishes at most one bounded missing range per
// configured sidecar family. State-derived sidecars use hash-bound
// StageSnapshotBuild; opted-in freezer event work instead uses solid/Finish and
// the next ancient segment. Each family's active manifest is its restart cursor.
// When eventOnly is true (the pre-history admission slot), only sync-critical
// event-log work is planned and executed so optional balance-trace and
// section-bloom backlogs cannot preempt cold history cutting or compaction.
// The boolean reports that a sync-critical event-log gap claimed this lifecycle
// pass, including a gate deferral, so the caller does not let history take the
// same admission.
func (r *Runner) derivedSidecarCatchupPass(ctx context.Context, result *PassResult, eventOnly bool) (claimed bool, passErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if r == nil || result == nil || !r.cfg.Enabled || !r.derivedSidecarsConfigured() {
		return false, nil
	}
	db := r.chain.DB()
	if db == nil {
		return false, errors.New("snapshots: nil derived sidecar catch-up database")
	}
	publishedBlock, ok, err := r.verifiedSnapshotBuildStageBlock(db)
	if err != nil || ((!ok || publishedBlock == 0) && !r.cfg.EventLogIndependentFrontier) {
		return false, err
	}
	manifest, err := loadOptionalProductionManifest(r.cfg.Dir)
	if err != nil {
		return false, err
	}
	baseManifest := manifest
	if manifest == nil {
		if !r.cfg.EventLogIndependentFrontier {
			return false, nil
		}
		// An event-only first publication must not manufacture state coverage.
		manifest = &Manifest{}
	}

	plan, err := r.derivedSidecarCatchupPlan(manifest, publishedBlock, eventOnly)
	if err != nil {
		return false, err
	}
	result.DerivedSidecarsPending = plan.pending()
	if plan.targetDeferred {
		result.DerivedSidecarsDeferred = true
		r.deferHistoryForHeavyWork(result)
		return true, nil
	}
	// Reconcile the manifest-first/stage-second publication boundary even when
	// another sidecar family is still blocked on incomplete hot source rows.
	if err := r.reconcileEventLogBuildStageWithHint(manifest, true, 0); err != nil {
		return false, err
	}
	if !result.DerivedSidecarsPending {
		return false, nil
	}
	syncActive := r.historySyncBudgetActive()
	syncCriticalEventLog := (syncActive || r.cfg.EventLogIndependentFrontier) && r.syncEventLogCatchupEnabled() && plan.event != nil
	if eventOnly {
		if !syncCriticalEventLog {
			result.DerivedSidecarsPending = false
			return false, nil
		}
		plan.balance = nil
		plan.section = nil
	} else if syncActive {
		// Balance traces and section blooms are optional for direct V2 receipt
		// publication and remain deferred during import. Event logs are different:
		// externalized V2 receipts cannot be published without their authenticated
		// cold coverage, so allow only that bounded family through the gate.
		if !syncCriticalEventLog {
			result.DerivedSidecarsDeferred = true
			return false, nil
		}
		if plan.balance != nil || plan.section != nil {
			result.DerivedSidecarsDeferred = true
		}
		plan.balance = nil
		plan.section = nil
	}
	if r.deferHistoryForLoad(result) {
		result.DerivedSidecarsDeferred = true
		return syncCriticalEventLog, nil
	}
	if r.throughputCatchup() {
		if deadline := r.historyNotBefore.Load(); deadline > time.Now().UnixNano() {
			result.HistoryDeferred, result.HistoryRateLimited, result.DerivedSidecarsDeferred = true, true, true
			result.extendHistoryRetryDeadline(time.Now(), time.Until(time.Unix(0, deadline)))
			return syncCriticalEventLog, nil
		}
	}
	var release func()
	var admitted bool
	if r.cfg.CatchupHeavyWorkCooldown > 0 {
		release, admitted = r.cfg.HeavyWorkGate.TryAcquireNamedWithCooldown(maintenance.HeavyWorkHistory, r.historyLeaseCooldown())
	} else {
		release, admitted = r.cfg.HeavyWorkGate.TryAcquireNamed(maintenance.HeavyWorkHistory)
	}
	if !admitted {
		result.DerivedSidecarsDeferred = true
		r.deferHistoryForHeavyWork(result)
		return syncCriticalEventLog, nil
	}
	defer release()

	started := time.Now()
	eventCtx := ctx
	eventWaited := func() time.Duration { return 0 }
	eventWorkers := 0
	if syncActive {
		// Scale background Zstd payload concurrency with proven CPU/storage
		// headroom during bulk sync so sync-critical EventLog V8 keeps pace
		// with segment arrival without starving foreground import.
		eventWorkers = r.syncEventLogWorkers(time.Now())
	} else if r.cfg.HeavyWorkGate != nil {
		eventCtx, eventWaited = WithForegroundYield(ctx, r.cfg.HeavyWorkGate.PriorityFence())
	}
	if plan.event != nil && r.throughputCatchup() {
		result.HistoryEventAttempted = true
		result.historyWasSyncing = syncActive
		result.historyEventBatchBlocks = plan.event.to - plan.event.from + 1
		defer func() {
			result.DerivedSidecarDuration = subtractYieldWait(coldSnapshotPhaseDuration(started), eventWaited())
		}()
	}
	if syncCriticalEventLog {
		coldSnapshotLog.Info("Sync-critical event-log catch-up started",
			"fromBlock", plan.event.from,
			"toBlock", plan.event.to,
			"blocks", plan.event.to-plan.event.from+1,
			"publishedHistoryBlock", publishedBlock)
	}
	refs := make([]SegmentRef, 0, 4)
	var chainDB *rawdb.ChainDB
	if plan.balance != nil || plan.event != nil {
		chainDB, err = r.derivedIndexChainDB()
		if err != nil {
			return syncCriticalEventLog, err
		}
	}
	sidecarPending := newPendingOutputScope(r.cfg.Dir)
	sidecarPublished := false
	sidecarPostRenameUncertain := false
	defer func() {
		if sidecarPublished || sidecarPostRenameUncertain {
			sidecarPending.Release()
			return
		}
		created := sidecarPending.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(r.cfg.Dir, baseManifest, created...)
	}()
	if plan.balance != nil {
		phaseStarted := time.Now()
		traceRefs, buildErr := func() ([]SegmentRef, error) {
			endBuild := beginPendingSnapshotBuild(r.cfg.Dir)
			defer endBuild()
			built, err := r.balanceTracePassWithScope(chainDB, db, plan.balance.from, plan.balance.to, sidecarPending)
			if err == nil {
				sidecarPending.PinRefs(built...)
			}
			return built, err
		}()
		if buildErr != nil {
			return syncCriticalEventLog, buildErr
		}
		if len(traceRefs) > 0 {
			refs = append(refs, traceRefs...)
			result.BalanceTraceBuilt = true
		}
		result.BalanceTraceDuration = coldSnapshotPhaseDuration(phaseStarted)
	}
	var eventLogRef, eventLogIndexRef SegmentRef
	var displacedEventAll []SegmentRef
	var displacedEventProofs []*eventLogMergeSourceProof
	defer func() {
		closeEventLogMergeSourceProofs(displacedEventProofs)
	}()
	if plan.event != nil {
		phaseStarted := time.Now()
		waitedBefore := eventWaited()
		displacedEventAll = eventLogRefsInRange(baseManifest, plan.event.from, plan.event.to)
		if len(displacedEventAll) > 0 {
			var prepErr error
			displacedEventProofs, prepErr = verifyEventLogSourcesBeforeV8Build(eventCtx, r.cfg.Dir, displacedEventAll)
			if prepErr != nil {
				return syncCriticalEventLog, prepErr
			}
		}
		eventRefs, buildErr := buildEventLogPairFromChainContextWithScope(eventCtx, chainDB, r.cfg.Dir, plan.event.from, plan.event.to, EventLogBuildOptions{
			ETL:     r.cfg.ETL,
			Workers: eventWorkers,
		}, sidecarPending)
		if buildErr != nil {
			return syncCriticalEventLog, buildErr
		}
		if len(displacedEventProofs) > 0 {
			if postErr := verifyEventLogMergeSourcesAfterBuild(eventCtx, displacedEventProofs); postErr != nil {
				return syncCriticalEventLog, postErr
			}
		}
		eventLogRef, eventLogIndexRef, buildErr = eventLogBuildCompanions(eventRefs)
		if buildErr != nil {
			return syncCriticalEventLog, buildErr
		}
		refs = append(refs, eventRefs...)
		result.EventLogBuilt = true
		result.EventLogDuration = subtractYieldWait(coldSnapshotPhaseDuration(phaseStarted), eventWaited()-waitedBefore)
	}
	if plan.section != nil {
		phaseStarted := time.Now()
		ref, buildErr := func() (SegmentRef, error) {
			endBuild := beginPendingSnapshotBuild(r.cfg.Dir)
			defer endBuild()
			built, err := buildSectionBloomSegmentFromDBWithScope(db, r.cfg.Dir,
				SectionBloomSegmentPath(plan.section.from, plan.section.to), plan.section.from, plan.section.to, r.cfg.ETL, sidecarPending)
			if err == nil {
				sidecarPending.PinRefs(built)
			}
			return built, err
		}()
		if buildErr != nil {
			return syncCriticalEventLog, buildErr
		}
		refs = append(refs, ref)
		result.SectionBloomBuilt = true
		result.SectionBloomDuration = coldSnapshotPhaseDuration(phaseStarted)
	}
	if len(refs) == 0 {
		// Balance-trace source coverage can be temporarily incomplete. Leave its
		// hot rows and debt intact, but do not spin immediate catch-up passes.
		result.DerivedSidecarDuration = subtractYieldWait(coldSnapshotPhaseDuration(started), eventWaited())
		return syncCriticalEventLog, nil
	}

	// Files remain inactive until the original canonical source cut is rechecked.
	// A rollback or source replacement must leave both manifest and stage intact.
	if plan.event != nil && r.cfg.EventLogIndependentFrontier {
		if err := r.verifyIndependentEventSource(db, *plan.event, plan.eventAnchor); err != nil {
			return syncCriticalEventLog, err
		}
	}
	var preEventBlock uint64
	var preEventOK bool
	if result.EventLogBuilt && r.cfg.EventLogIndependentFrontier {
		preEventBlock, preEventOK = eventLogBuildBlockFromManifest(manifest)
	}
	publishStarted := time.Now()
	validate := func(current *Manifest) error {
		if plan.event != nil {
			if err := validateEventLogRewriteTarget(current, plan.event.from, plan.event.to); err != nil {
				return err
			}
			curDisplaced := eventLogRefsInRange(current, plan.event.from, plan.event.to)
			if !slices.Equal(curDisplaced, displacedEventAll) {
				return fmt.Errorf("snapshots: active event-log refs in [%d,%d] changed concurrently before publication", plan.event.from, plan.event.to)
			}
		}
		return nil
	}
	updated, err := NewAggregator(r.cfg.Dir).integrateWithManifestValidatedAndAfterPublish(manifest.VisibleTxStart, manifest.VisibleTxEnd, refs, baseManifest, validate, nil)
	if err != nil {
		if updated != nil {
			sidecarPublished = true
		} else if isManifestPostRenameSyncError(err) {
			sidecarPostRenameUncertain = true
		}
		return syncCriticalEventLog, err
	}
	sidecarPublished = true
	if result.EventLogBuilt {
		eventRefs := []SegmentRef{eventLogRef, eventLogIndexRef}
		if err := requireBuiltSegmentsActive(updated, eventRefs); err != nil {
			return syncCriticalEventLog, fmt.Errorf("snapshots: authenticate sidecar catch-up event-log range [%d,%d]: %w", plan.event.from, plan.event.to, err)
		}
		if err := r.cfg.ColdChainVerificationCache.recordTrustedEventLogs(r.cfg.Dir, eventLogIndexRef, []SegmentRef{eventLogRef}); err != nil {
			return syncCriticalEventLog, fmt.Errorf("snapshots: record trusted sidecar catch-up event-log range [%d,%d]: %w", plan.event.from, plan.event.to, err)
		}
		verifiedPrefix := uint64(0)
		// Bind prefix-verification reuse to exact unchanged supporting refs:
		// if reconcileIntegrateBaseManifest adopted a replacement manifest with
		// changed event refs in [1, preEventBlock], discard the prefix hint so
		// the full supporting prefix is re-authenticated against canonical hashes.
		if preEventOK && preEventBlock > 0 && plan.event != nil && plan.event.from == preEventBlock+1 &&
			sameEventLogRefsUpTo(manifest, updated, preEventBlock) {
			verifiedPrefix = preEventBlock
		}
		if err := r.reconcileEventLogBuildStageWithHint(updated, false, verifiedPrefix); err != nil {
			return syncCriticalEventLog, err
		}
	}
	result.PublishDuration += coldSnapshotPhaseDuration(publishStarted)
	result.DerivedSidecarCatchup = true
	result.DerivedSidecarDuration = subtractYieldWait(coldSnapshotPhaseDuration(started), eventWaited())
	result.Segments = append(result.Segments, refs...)
	result.Manifest = updated
	nextPlan, err := r.derivedSidecarCatchupPlan(updated, publishedBlock, eventOnly)
	if err != nil {
		return syncCriticalEventLog, err
	}
	result.DerivedSidecarsPending = nextPlan.pending()
	result.EventLogFreezerHandoff = syncCriticalEventLog && result.EventLogBuilt &&
		plan.eventTargetCapped && !nextPlan.targetDeferred && nextPlan.event == nil
	coldSnapshotLog.Info("Derived cold sidecar catch-up published",
		"publishedHistoryBlock", publishedBlock,
		"syncCriticalEventLog", syncCriticalEventLog,
		"freezerHandoff", result.EventLogFreezerHandoff,
		"refs", len(refs),
		"bytes", segmentRefsSize(refs),
		"balanceTraceBuilt", result.BalanceTraceBuilt,
		"eventLogBuilt", result.EventLogBuilt,
		"sectionBloomBuilt", result.SectionBloomBuilt,
		"pending", result.DerivedSidecarsPending,
		"elapsed", result.DerivedSidecarDuration.Round(time.Millisecond))
	return syncCriticalEventLog, nil
}

type coldSidecarCatchupPlan struct {
	balance           *coldSidecarBlockRange
	event             *coldSidecarBlockRange
	section           *coldSidecarBlockRange
	eventTargetCapped bool
	targetDeferred    bool
	eventAnchor       common.Hash
}

func (p coldSidecarCatchupPlan) pending() bool {
	return p.targetDeferred || p.balance != nil || p.event != nil || p.section != nil
}

func (r *Runner) derivedSidecarCatchupPlan(manifest *Manifest, publishedBlock uint64, eventOnly bool) (coldSidecarCatchupPlan, error) {
	var plan coldSidecarCatchupPlan
	if r == nil || manifest == nil {
		return plan, nil
	}
	if !eventOnly && r.cfg.BuildBalanceTraces {
		if next, ok := nextColdSidecarManifestGap(balanceTraceRefs(manifest), 1, publishedBlock, r.cfg.BatchBlocks); ok {
			plan.balance = &next
		}
	}
	if r.cfg.BuildEventLogs {
		batchBlocks := r.cfg.BatchBlocks
		eventTargetBlock := publishedBlock
		eventDemandBlock := publishedBlock
		if (r.historySyncBudgetActive() || r.cfg.EventLogIndependentFrontier) && r.syncEventLogCatchupEnabled() {
			if r.cfg.SyncEventLogCatchupBlocks > 0 {
				batchBlocks = r.cfg.SyncEventLogCatchupBlocks
			}
			batchBlocks = r.adaptiveEventBatchLimit(batchBlocks)
			if r.cfg.SyncEventLogTargetBlock != nil {
				target, ok, deferred := r.cfg.SyncEventLogTargetBlock()
				if deferred {
					plan.targetDeferred = true
					return plan, nil
				}
				if r.cfg.EventLogIndependentFrontier {
					eventTargetBlock = 0
					eventDemandBlock = target
					if ok {
						cap, err := r.independentEventSourceCap(r.chain.DB())
						if err != nil {
							return plan, err
						}
						eventTargetBlock = min(target, cap)
						plan.eventTargetCapped = target <= cap
					}
				} else if ok && target < eventTargetBlock {
					eventTargetBlock = target
					plan.eventTargetCapped = true
				}
			}
		}
		if next, ok := nextEventLogCatchupRange(manifest, eventTargetBlock, batchBlocks); ok {
			throttledUncapped := false
			if minUncapped := r.syncEventLogMinUncappedBlocks(); minUncapped > 0 && !plan.eventTargetCapped {
				covered := uint64(0)
				if c, ok := eventLogBuildBlockFromManifest(manifest); ok {
					covered = c
				}
				// Only throttle forward uncapped catch-up (never a connected overlap
				// repair where next.from <= covered). Once cap reaches the next V2
				// freezer target (plan.eventTargetCapped == true), any tail runs at once.
				if next.from > covered && eventTargetBlock >= covered && eventTargetBlock-covered < minUncapped {
					throttledUncapped = true
				}
			}
			if !throttledUncapped {
				if r.cfg.EventLogIndependentFrontier {
					// Repairing an interrupted companion can expand the overlap
					// component. It cannot escape the next segment's demand or the
					// authenticated source cap; truncating would retire a wider ref.
					if next.to > eventDemandBlock {
						requestedFrom := uint64(1)
						if covered, ok := eventLogBuildBlockFromManifest(manifest); ok && covered < ^uint64(0) {
							requestedFrom = covered + 1
						}
						return plan, fmt.Errorf("%w: requested [%d,%d], connected repair [%d,%d]; rebuild the complete companion offline before resuming", ErrEventLogCompanionRepairRequired, requestedFrom, eventDemandBlock, next.from, next.to)
					}
					cap, err := r.independentEventSourceCap(r.chain.DB())
					if err != nil {
						return plan, err
					}
					if next.to > cap {
						return plan, fmt.Errorf("snapshots: event repair range end %d exceeds solid/Finish %d", next.to, cap)
					}
					plan.eventAnchor, err = r.snapshotBuildStageBoundaryHash(r.chain.DB(), rawdb.StageSnapshotEventLogBuild, next.to)
					if err != nil {
						return plan, err
					}
				}
				plan.event = &next
			}
		}
	}
	if !eventOnly && r.cfg.BuildSectionBlooms {
		next, ok, err := nextSectionBloomCatchupRange(manifest, publishedBlock)
		if err != nil {
			return coldSidecarCatchupPlan{}, err
		}
		if ok {
			plan.section = &next
		}
	}
	return plan, nil
}

func (r *Runner) recordVerifiedEventLogPrefix(block uint64, refs []SegmentRef) {
	if r == nil || block == 0 {
		return
	}
	copied := make([]SegmentRef, len(refs))
	var anchored map[SegmentRef]struct{}
	for i, ref := range refs {
		norm := normalizeEventLogAuthRef(ref)
		copied[i] = norm
		if norm.SourceBlockHash != "" && norm.ToTxNum > 0 && norm.ToTxNum <= block {
			if anchored == nil {
				anchored = make(map[SegmentRef]struct{}, len(refs))
			}
			anchored[norm] = struct{}{}
		}
	}
	sortSegmentRefsAscending(copied)
	r.verifiedEventLogPrefixMu.Lock()
	r.verifiedEventLogPrefixBlock = block
	r.verifiedEventLogPrefixRefs = copied
	r.verifiedEventLogAnchoredSet = anchored
	r.verifiedEventLogPrefixMu.Unlock()
}

func (r *Runner) matchesVerifiedEventLogPrefix(manifest *Manifest, prefixBlock uint64) bool {
	if r == nil || manifest == nil || prefixBlock == 0 {
		return false
	}
	r.verifiedEventLogPrefixMu.Lock()
	authBlock := r.verifiedEventLogPrefixBlock
	authRefs := r.verifiedEventLogPrefixRefs
	r.verifiedEventLogPrefixMu.Unlock()
	if authBlock < prefixBlock || len(authRefs) == 0 {
		return false
	}
	want := collectEventLogRefsUpTo(manifest, prefixBlock)
	have := filterEventLogRefsUpTo(authRefs, prefixBlock)
	if len(want) == 0 || len(want) != len(have) {
		return false
	}
	for i := range want {
		if want[i] != have[i] {
			return false
		}
	}
	return true
}

func (r *Runner) reconcileEventLogBuildStage(manifest *Manifest) error {
	return r.reconcileEventLogBuildStageWithHint(manifest, false, 0)
}

func (r *Runner) verifiedEventLogAuthCache(chainDB ethdb.KeyValueReader, targetBlock, hint uint64) verifiedEventLogAuthCache {
	if r == nil || r.chain == nil || chainDB == nil || targetBlock == 0 {
		return verifiedEventLogAuthCache{}
	}
	r.verifiedEventLogPrefixMu.Lock()
	authBlock := r.verifiedEventLogPrefixBlock
	anchored := r.verifiedEventLogAnchoredSet
	r.verifiedEventLogPrefixMu.Unlock()
	if authBlock == 0 || len(anchored) == 0 {
		return verifiedEventLogAuthCache{}
	}
	// Bind cached anchored-ref reuse to canonical stage-hash continuity at
	// authBlock: if StageSnapshotEventLogBuild was removed, rewound, replaced,
	// or its canonical chain hash changed, discard the cached set and
	// authenticate every intersecting payload against canonical storage.
	existing, exists, readErr := rawdb.ReadStageProgressRow(chainDB, rawdb.StageSnapshotEventLogBuild)
	if readErr != nil || !exists || !existing.HasBlockHash || existing.BlockNum != authBlock {
		return verifiedEventLogAuthCache{}
	}
	curHash, present, hashErr := canonicalEventSourceHash(r.chain, authBlock)
	if hashErr != nil || !present || curHash != existing.BlockHash {
		return verifiedEventLogAuthCache{}
	}
	maxSkip := min(authBlock, targetBlock)
	if hint > 0 && hint < maxSkip {
		maxSkip = hint
	}
	if maxSkip == 0 {
		return verifiedEventLogAuthCache{}
	}
	return verifiedEventLogAuthCache{
		maxBlock: maxSkip,
		anchored: anchored,
	}
}

func (r *Runner) reconcileEventLogBuildStageWithHint(manifest *Manifest, skipIfStageMatches bool, verifiedPrefix uint64) error {
	if r == nil || !r.cfg.BuildEventLogs || manifest == nil {
		return nil
	}
	chainDB, err := r.derivedIndexChainDB()
	if err != nil {
		return err
	}
	if r.cfg.EventLogIndependentFrontier {
		cap, err := r.independentEventSourceCap(r.chain.DB())
		if err != nil {
			return err
		}
		if skipIfStageMatches {
			row, ok, err := eventLogBuildStageProgressUpTo(chainDB, manifest, cap)
			if err == nil && ok {
				existing, exists, readErr := rawdb.ReadStageProgressRow(chainDB, rawdb.StageSnapshotEventLogBuild)
				if readErr == nil && exists && existing.BlockNum == row.BlockNum && existing.HasBlockHash && existing.BlockHash == row.BlockHash {
					return nil
				}
			}
		}
		targetBlock, hasTarget := eventLogBuildBlockFromManifestUpTo(manifest, cap)
		if !hasTarget {
			return nil
		}
		policy := eventCanonicalScopePolicy{
			verify:              canonicalEventLogTerminalVerifier(r.chain, cap),
			legacyStateBoundary: newLazyLegacyEventStateBoundary(r.chain, cap),
		}
		authCache := r.verifiedEventLogAuthCache(chainDB, targetBlock, verifiedPrefix)
		verified, err := verifyManifestEventSourceRefsWithPolicyAndCache(manifest, 1, targetBlock, policy, authCache)
		if err != nil || !verified {
			return err
		}
		writtenBlock, liveAuth, err := writeEventLogBuildStageUpToMonotonicForDirValidatedObservedMode(chainDB, r.cfg.Dir, manifest, cap, true, func(live *Manifest, liveTarget uint64) (bool, error) {
			livePolicy := eventCanonicalScopePolicy{
				verify:              canonicalEventLogTerminalVerifier(r.chain, cap),
				legacyStateBoundary: newLazyLegacyEventStateBoundary(r.chain, cap),
			}
			liveCache := r.verifiedEventLogAuthCache(chainDB, liveTarget, verifiedPrefix)
			return verifyManifestEventSourceRefsWithPolicyAndCache(live, 1, liveTarget, livePolicy, liveCache)
		})
		if err != nil {
			return err
		}
		if writtenBlock > 0 && liveAuth != nil {
			r.recordVerifiedEventLogPrefix(writtenBlock, collectEventLogRefsUpTo(liveAuth, writtenBlock))
		}
		return nil
	}
	if skipIfStageMatches {
		row, ok, err := eventLogBuildStageProgress(chainDB, manifest)
		if err == nil && ok {
			existing, exists, readErr := rawdb.ReadStageProgressRow(chainDB, rawdb.StageSnapshotEventLogBuild)
			if readErr == nil && exists && existing.BlockNum == row.BlockNum && existing.HasBlockHash && existing.BlockHash == row.BlockHash {
				return nil
			}
		}
	}
	targetBlock, hasTarget := eventLogBuildBlockFromManifestUpTo(manifest, ^uint64(0))
	if !hasTarget {
		return nil
	}
	authCache := r.verifiedEventLogAuthCache(chainDB, targetBlock, verifiedPrefix)
	verified, err := verifyLiveEventSourceHashesFromDBWithCache(chainDB, manifest, targetBlock, authCache)
	if err != nil || !verified {
		return err
	}
	writtenBlock, liveAuth, err := writeEventLogBuildStageUpToMonotonicForDirValidatedObservedMode(chainDB, r.cfg.Dir, manifest, ^uint64(0), true, func(live *Manifest, liveTarget uint64) (bool, error) {
		liveCache := r.verifiedEventLogAuthCache(chainDB, liveTarget, verifiedPrefix)
		return verifyLiveEventSourceHashesFromDBWithCache(chainDB, live, liveTarget, liveCache)
	})
	if err != nil {
		return err
	}
	if writtenBlock > 0 && liveAuth != nil {
		r.recordVerifiedEventLogPrefix(writtenBlock, collectEventLogRefsUpTo(liveAuth, writtenBlock))
	}
	return nil
}

func nextColdSidecarManifestGap(refs []SegmentRef, fromBlock, toBlock, batchBlocks uint64) (coldSidecarBlockRange, bool) {
	if toBlock < fromBlock {
		return coldSidecarBlockRange{}, false
	}
	refs = append([]SegmentRef(nil), refs...)
	sortSegmentRefsAscending(refs)
	next := fromBlock
	for _, ref := range refs {
		if ref.ToTxNum < next {
			continue
		}
		if ref.FromTxNum > next {
			return boundedColdSidecarRange(next, min(toBlock, ref.FromTxNum-1), batchBlocks)
		}
		if ref.ToTxNum >= toBlock {
			return coldSidecarBlockRange{}, false
		}
		if ref.ToTxNum == ^uint64(0) {
			return coldSidecarBlockRange{}, false
		}
		next = ref.ToTxNum + 1
	}
	if next > toBlock {
		return coldSidecarBlockRange{}, false
	}
	return boundedColdSidecarRange(next, toBlock, batchBlocks)
}

func boundedColdSidecarRange(fromBlock, toBlock, batchBlocks uint64) (coldSidecarBlockRange, bool) {
	if toBlock < fromBlock {
		return coldSidecarBlockRange{}, false
	}
	if batchBlocks > 0 {
		batchEnd := fromBlock + batchBlocks - 1
		if batchEnd < fromBlock || batchEnd > toBlock {
			batchEnd = toBlock
		}
		toBlock = batchEnd
	}
	return coldSidecarBlockRange{from: fromBlock, to: toBlock}, true
}

// nextEventLogCatchupRange uses the jointly indexed continuous head as the
// cursor. If a legacy or interrupted manifest has only one companion covering
// that cursor, rebuild the whole connected overlap component so integration
// cannot retire a wider old ref and accidentally create a coverage regression.
func nextEventLogCatchupRange(manifest *Manifest, toBlock, batchBlocks uint64) (coldSidecarBlockRange, bool) {
	if manifest == nil || toBlock < 1 {
		return coldSidecarBlockRange{}, false
	}
	next := uint64(1)
	if covered, ok := eventLogBuildBlockFromManifest(manifest); ok {
		if covered == ^uint64(0) || covered >= toBlock {
			return coldSidecarBlockRange{}, false
		}
		next = covered + 1
	}
	start, end := next, next
	foundOverlap := false
	for {
		changed := false
		for i := range manifest.Segments {
			ref := &manifest.Segments[i]
			if ref.normalizedDataset() != SegmentDatasetEventLog || (ref.Kind != SegmentEventLog && ref.Kind != SegmentEventLogIndex) {
				continue
			}
			if ref.FromTxNum > end || ref.ToTxNum < start {
				continue
			}
			foundOverlap = true
			if ref.FromTxNum < start {
				start = ref.FromTxNum
				changed = true
			}
			if ref.ToTxNum > end {
				end = ref.ToTxNum
				changed = true
			}
		}
		if !changed {
			break
		}
	}
	if foundOverlap {
		return coldSidecarBlockRange{from: start, to: end}, true
	}
	end = toBlock
	for i := range manifest.Segments {
		ref := &manifest.Segments[i]
		if ref.normalizedDataset() != SegmentDatasetEventLog || (ref.Kind != SegmentEventLog && ref.Kind != SegmentEventLogIndex) {
			continue
		}
		if ref.FromTxNum > start && ref.FromTxNum-1 < end {
			end = ref.FromTxNum - 1
		}
	}
	return boundedColdSidecarRange(start, end, batchBlocks)
}

const sectionBloomCatchupMaxSections = uint64(256) // 524,288 blocks per catch-up segment

func nextSectionBloomCatchupRange(manifest *Manifest, cutoffBlock uint64) (coldSidecarBlockRange, bool, error) {
	if cutoffBlock < rawdb.SectionBloomBlockPerSection-1 {
		return coldSidecarBlockRange{}, false, nil
	}
	maxSection := cutoffBlock / rawdb.SectionBloomBlockPerSection
	covered, err := sectionBloomFullSectionCoverage(manifest, maxSection)
	if err != nil {
		return coldSidecarBlockRange{}, false, err
	}
	for section := uint64(0); section <= maxSection; section++ {
		toBlock := sectionBloomSectionEndBlock(section)
		if toBlock > cutoffBlock {
			break
		}
		if !covered[section] {
			endSection := section
			endToBlock := toBlock
			for endSection+1 <= maxSection && endSection-section+1 < sectionBloomCatchupMaxSections {
				nextTo := sectionBloomSectionEndBlock(endSection + 1)
				if nextTo > cutoffBlock || covered[endSection+1] {
					break
				}
				endSection++
				endToBlock = nextTo
			}
			return coldSidecarBlockRange{
				from: section * rawdb.SectionBloomBlockPerSection,
				to:   endToBlock,
			}, true, nil
		}
	}
	return coldSidecarBlockRange{}, false, nil
}

func (r *Runner) recordPass(result PassResult, start time.Time, passErr error) {
	r.historyEventMetrics.record(result)
	r.historyLoad.recordModerateL0Pass(result)
	completedAt := time.Now()
	r.passesCompleted.Add(1)
	if passErr != nil {
		r.passErrors.Add(1)
	}
	publishedBlock := r.lastPublishedBlock.Load()
	if result.PublishedBlock > 0 {
		publishedBlock = result.PublishedBlock
	}
	if result.Built {
		publishedBlock = result.ToBlock
	}
	lagBlocks := uint64(0)
	if result.EligibleCutoffBlock > publishedBlock {
		lagBlocks = result.EligibleCutoffBlock - publishedBlock
	}
	if result.HistoryAdmissionChecked {
		r.admissionChecks.Add(1)
		if result.HistoryAdmissionReady {
			r.admissionReady.Add(1)
		} else {
			r.admissionBusy.Add(1)
		}
	}
	if result.HistoryForcedBusy {
		r.forcedBusyPasses.Add(1)
		if result.HistoryBuildAttempted {
			r.forcedBusyAttempts.Add(1)
			r.lastForcedBusyAttemptAt.Store(completedAt.UnixNano())
			r.lastForcedAttemptRecovery.Store(int64(result.HistoryMinRecovery))
		}
	}
	if result.HistoryBusyResourceReady && result.HistoryBuildAttempted {
		r.busyResourceAttempts.Add(1)
		if result.Built {
			r.busyResourceBuilds.Add(1)
		}
	}
	if result.Built {
		r.segmentsBuilt.Add(1)
		r.lastHistoryBuildAt.Store(completedAt.UnixNano())
		r.lastBatchBlocks.Store(result.HistoryBatchBlocks)
		r.lastBatchTxNums.Store(result.HistoryBatchTxNums)
		if result.HistoryAccelerated && !result.HistoryForcedBusy {
			r.historyAcceleratedBuilds.Add(1)
		}
		if result.HistoryForcedBusy {
			r.forcedBusyBuilds.Add(1)
			r.lastForcedBatchBlocks.Store(result.HistoryBatchBlocks)
			r.lastForcedBatchTxNums.Store(result.HistoryBatchTxNums)
			r.lastForcedRecovery.Store(int64(result.HistoryMinRecovery))
			r.lastForcedDutyPPM.Store(coldSnapshotDutyPPM(forcedBusyHistoryWorkDuration(result), result.HistoryMinRecovery))
			if !r.throughputCatchup() {
				r.recordSuccessfulForcedBuild(result.HistoryBatchBlocks, lagBlocks, completedAt)
			}
		} else {
			// A ready or ordinary build may retire substantial debt between two
			// forced passes. Invalidate the completion anchor so that work is not
			// incorrectly attributed to the next forced batch's gross/net rates.
			r.lastSuccessfulForcedAt.Store(0)
			r.lastSuccessfulForcedLag.Store(0)
		}
	}
	if result.Compaction.Merged {
		r.segmentsCompacted.Add(uint64(result.Compaction.SegmentsMerged))
		r.compactionMerges.Add(uint64(result.Compaction.MergePasses))
	}
	if result.HistoryNeedsCatchup() && !result.Compaction.Merged && !result.Compaction.RoutingBuilt && !result.Compaction.EventLogsCompacted && !result.Compaction.SectionBloomsCompacted {
		r.compactionCatchupDefers.Add(1)
	}
	if result.DerivedSidecarsDeferred {
		r.derivedSidecarsDeferred.Add(1)
	}
	if result.DerivedSidecarCatchup {
		r.derivedSidecarCatchups.Add(1)
	}
	if passErr == nil && result.EventLogFreezerHandoff {
		r.eventLogFreezerHandoffs.Add(1)
	}
	if result.LatestDeferred {
		r.latestDeferredSync.Add(1)
	}
	if result.HistoryRateLimited {
		r.historyRateLimitedSync.Add(1)
	} else if result.HistoryGateDeferred {
		r.historyGateDeferred.Add(1)
	} else if result.HistoryDeferred {
		r.historyDeferredSync.Add(1)
	}
	builtRefs := append(append([]SegmentRef(nil), result.Segments...), result.Compaction.Segments...)
	builtBytes := segmentRefsSize(builtRefs)
	if builtBytes > 0 {
		r.bytesBuilt.Add(builtBytes)
	}
	visibleTxEnd := r.lastVisibleTxEnd.Load()
	if result.PreviousVisibleTx > 0 {
		visibleTxEnd = result.PreviousVisibleTx
	}
	if result.Built {
		visibleTxEnd = result.ToTxNum
	}
	if result.SolidifiedBlock > 0 {
		r.lastSolidified.Store(result.SolidifiedBlock)
		r.lastCutoffBlock.Store(result.CutoffBlock)
		r.lastEligibleCutoff.Store(result.EligibleCutoffBlock)
		r.lastPublishedBlock.Store(publishedBlock)
		r.lastLagBlocks.Store(lagBlocks)
		r.lastVisibleTxEnd.Store(visibleTxEnd)
	}
	if result.Built {
		r.lastFromTxNum.Store(result.FromTxNum)
		r.lastToTxNum.Store(result.ToTxNum)
	}
	r.lastPassDuration.Store(int64(time.Since(start)))
	// A rate/resource-deferred pass only measured a cheap eligibility check.
	// Preserve the duration of the last successful history build instead of
	// overwriting it with that no-op latency, which made the production metric
	// look three orders of magnitude faster than the actual cold build.
	if result.Built {
		r.lastBuildDuration.Store(int64(result.BuildDuration))
	}
	r.lastCompactionDuration.Store(int64(result.CompactionDuration))
	r.lastCompactionMerges.Store(uint64(result.Compaction.MergePasses))
	r.lastCompactionDeferCode.Store(coldCompactionDeferReasonCode(result.Compaction))
	r.lastLatestDuration.Store(int64(result.LatestDuration))
	r.updateMetrics()
}

// coldCompactionDeferReasonCode is deliberately finite so production metrics
// never derive names or labels from error/reason strings. Values are:
// 0 none, 1 import load, 2 merge recovery, 3 heavy-work gate, 4 leaf target,
// 5 input budget, 6 reference-container limit, 7 other deferred reason.
func coldCompactionDeferReasonCode(result HistoryCompactionResult) uint64 {
	if !result.Deferred {
		return 0
	}
	switch result.DeferReason {
	case "import-load":
		return 1
	case "merge-recovery":
		return 2
	case "heavy-work-gate":
		return 3
	case "leaf-target", "leaf-target-or-budget":
		return 4
	case "input-budget":
		return 5
	default:
		if strings.HasPrefix(result.DeferReason, "reference-") {
			return 6
		}
		return 7
	}
}

func (r *Runner) recordSuccessfulForcedBuild(batchBlocks, lagBlocks uint64, completedAt time.Time) {
	if r == nil {
		return
	}
	previousAt := r.lastSuccessfulForcedAt.Load()
	previousLag := r.lastSuccessfulForcedLag.Load()
	r.lastForcedDebtBlocks.Store(lagBlocks)
	if previousAt <= 0 {
		r.lastForcedDebtGrowth.Store(0)
		r.lastForcedCompletionInterval.Store(0)
		r.lastForcedGrossRateMilli.Store(0)
		r.lastForcedNetCatchupRateMilli.Store(0)
	}
	if previousAt > 0 {
		interval := completedAt.Sub(time.Unix(0, previousAt))
		if interval > 0 {
			lagDelta := coldSnapshotSignedDelta(lagBlocks, previousLag)
			r.lastForcedDebtGrowth.Store(lagDelta)
			r.lastForcedCompletionInterval.Store(int64(interval))
			r.lastForcedGrossRateMilli.Store(coldSnapshotUnsignedRateMilli(batchBlocks, interval))
			r.lastForcedNetCatchupRateMilli.Store(coldSnapshotSignedRateMilli(-lagDelta, interval))
		}
	}
	r.lastSuccessfulForcedLag.Store(lagBlocks)
	r.lastSuccessfulForcedAt.Store(completedAt.UnixNano())
}

func coldSnapshotUnsignedRateMilli(items uint64, elapsed time.Duration) uint64 {
	if items == 0 || elapsed <= 0 {
		return 0
	}
	rate := float64(items) * 1_000 / elapsed.Seconds()
	if math.IsNaN(rate) || rate <= 0 {
		return 0
	}
	if math.IsInf(rate, 1) || rate >= float64(math.MaxUint64) {
		return math.MaxUint64
	}
	return uint64(math.Round(rate))
}

func coldSnapshotSignedRateMilli(items int64, elapsed time.Duration) int64 {
	if items == 0 || elapsed <= 0 {
		return 0
	}
	rate := float64(items) * 1_000 / elapsed.Seconds()
	if math.IsNaN(rate) {
		return 0
	}
	if math.IsInf(rate, 1) || rate >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	if math.IsInf(rate, -1) || rate <= float64(math.MinInt64) {
		return math.MinInt64
	}
	return int64(math.Round(rate))
}

func (r *Runner) updateMetrics() {
	if r == nil {
		return
	}
	r.metrics.update(r.Snapshot())
}

func mergeHistoryCompactionResult(total *HistoryCompactionResult, next HistoryCompactionResult) {
	if total == nil || !next.Merged {
		return
	}
	if !total.Merged {
		*total = next
		total.Segments = append([]SegmentRef(nil), next.Segments...)
		return
	}
	total.MergePasses += next.MergePasses
	total.FromTxNum = min(total.FromTxNum, next.FromTxNum)
	total.ToTxNum = max(total.ToTxNum, next.ToTxNum)
	if ^uint64(0)-total.AggregationSteps < next.AggregationSteps {
		total.AggregationSteps = ^uint64(0)
	} else {
		total.AggregationSteps += next.AggregationSteps
	}
	total.SegmentsMerged += next.SegmentsMerged
	total.InputBytes = saturatingHistoryBudgetSum(total.InputBytes, next.InputBytes)
	total.InputLogicalBytes = saturatingHistoryBudgetSum(total.InputLogicalBytes, next.InputLogicalBytes)
	total.InputRecords = saturatingHistoryBudgetSum(total.InputRecords, next.InputRecords)
	total.InputSources = saturatingHistoryBudgetSum(total.InputSources, next.InputSources)
	total.Segments = append(total.Segments, next.Segments...)
}

func (r *Runner) seedLatestBuildBlock() error {
	if r == nil || !r.cfg.Enabled || r.cfg.LatestBuildBlocks == 0 {
		return nil
	}
	block, ok, hadStage, err := r.latestBuildStageSeed()
	if err != nil {
		return err
	}
	if ok {
		r.lastLatestBuildBlock.Store(block)
		return nil
	}
	if hadStage {
		return nil
	}
	block, _, ok, err = r.latestBuildWatermark()
	if err != nil {
		return err
	}
	if ok {
		r.lastLatestBuildBlock.Store(block)
	}
	return nil
}

// seedHistoryProgress restores the durable history position into the
// process-local gauges. It is read-only: crash-boundary stage reconciliation
// remains owned by the normal history pass, while startup metrics only accept a
// hash-verified SnapshotBuild row.
func (r *Runner) seedHistoryProgress() error {
	if r == nil || !r.cfg.Enabled || r.chain == nil || r.chain.DB() == nil {
		return nil
	}
	solidified := r.chain.LatestSolidifiedBlockNum()
	if solidified <= 0 {
		return nil
	}
	db := r.chain.DB()
	cutoffBlock := uint64(0)
	if uint64(solidified) >= r.cfg.HistoryWindow {
		cutoffBlock = uint64(solidified) - r.cfg.HistoryWindow
		finishStage, ok, err := r.verifiedFinishStageBlock(db)
		if err != nil {
			return err
		}
		if ok && finishStage < cutoffBlock {
			cutoffBlock = finishStage
		}
	}
	publishedBlock, _, err := r.verifiedSnapshotBuildStageBlock(db)
	if err != nil {
		return err
	}
	manifest, err := loadOptionalProductionManifest(r.cfg.Dir)
	if err != nil {
		return err
	}
	visibleTxEnd, err := coldSnapshotVisibleTxEndFromManifest(manifest, r.cfg.HistoryDataset)
	if err != nil {
		return err
	}
	lagBlocks := uint64(0)
	if cutoffBlock > publishedBlock {
		lagBlocks = cutoffBlock - publishedBlock
	}
	r.lastSolidified.Store(uint64(solidified))
	r.lastCutoffBlock.Store(cutoffBlock)
	r.lastEligibleCutoff.Store(cutoffBlock)
	r.lastPublishedBlock.Store(publishedBlock)
	r.lastLagBlocks.Store(lagBlocks)
	r.lastVisibleTxEnd.Store(visibleTxEnd)
	r.updateMetrics()
	return nil
}

func (r *Runner) latestBuildStageSeed() (block uint64, ok bool, hadStage bool, err error) {
	if r == nil || r.chain == nil || r.chain.DB() == nil {
		return 0, false, false, errors.New("snapshots: nil cold builder chain or database")
	}
	db := r.chain.DB()
	row, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotLatestBuild)
	if err != nil || !exists {
		return 0, false, exists, err
	}
	if !row.HasBlockHash {
		return 0, false, true, nil
	}
	hash, hasHash, err := r.snapshotBuildStageCanonicalHash(db, rawdb.StageSnapshotLatestBuild, row.BlockNum)
	if err != nil {
		return 0, false, true, err
	}
	if !hasHash || hash != row.BlockHash {
		return 0, false, true, nil
	}
	manifest, mErr := loadOptionalProductionManifest(r.cfg.Dir)
	if mErr != nil {
		return 0, false, true, mErr
	}
	if manifest == nil || manifest.LatestStateTxNum == 0 {
		return 0, false, true, nil
	}
	txRange, hasRange, rangeErr := rawdb.ReadStateTxRange(db, row.BlockNum)
	if rangeErr != nil {
		return 0, false, true, rangeErr
	}
	if hasRange && (txRange == nil || txRange.BlockHash != row.BlockHash) {
		hasRange = false
		txRange = nil
	}
	if !hasRange {
		txRange, hasRange, rangeErr = stateTxRangeForBlockInManifest(context.Background(), r.cfg.Dir, manifest, row.BlockNum)
		if rangeErr != nil {
			return 0, false, true, rangeErr
		}
		if hasRange && (txRange == nil || txRange.BlockHash != row.BlockHash) {
			hasRange = false
			txRange = nil
		}
	}
	if !hasRange || txRange == nil || txRange.BlockHash != row.BlockHash || manifest.LatestStateTxNum < txRange.EndTxNum {
		return 0, false, true, nil
	}
	return row.BlockNum, true, true, nil
}

func (r *Runner) latestBuildWatermark() (block uint64, txNum uint64, ok bool, err error) {
	solidified := r.chain.LatestSolidifiedBlockNum()
	if solidified <= 0 {
		return 0, 0, false, nil
	}
	db := r.chain.DB()
	block = uint64(solidified)
	finishStage, hasFinishStage, err := r.verifiedFinishStageBlock(db)
	if err != nil {
		return 0, 0, false, err
	}
	if hasFinishStage && finishStage < block {
		block = finishStage
	}
	tx, err := StateDomainHistoryTxNumAtBlockEnd(db, block)
	if err != nil {
		return 0, 0, false, err
	}
	return block, tx, tx > 0, nil
}

func (r *Runner) latestPass() (bool, error) {
	built, _, err := r.latestPassWithStatusContext(context.Background())
	return built, err
}

func (r *Runner) latestPassWithStatus() (built bool, deferred bool, err error) {
	return r.latestPassWithStatusContext(context.Background())
}

func (r *Runner) loop() {
	defer close(r.done)
	catchup := make(chan struct{}, 1)
	var observationTimer *time.Timer
	var observation <-chan time.Time
	cancelObservation := func() {
		if observationTimer != nil && !observationTimer.Stop() {
			select {
			case <-observationTimer.C:
			default:
			}
		}
		observation = nil
	}
	scheduleObservation := func(after time.Duration) {
		cancelObservation()
		if after <= 0 {
			return
		}
		if observationTimer == nil {
			observationTimer = time.NewTimer(after)
		} else {
			observationTimer.Reset(after)
		}
		observation = observationTimer.C
	}
	defer func() {
		cancelObservation()
		r.CancelBusyHistoryObservation()
	}()
	var retryTimer *time.Timer
	var retry <-chan time.Time
	cancelRetry := func() {
		if retryTimer != nil && !retryTimer.Stop() {
			select {
			case <-retryTimer.C:
			default:
			}
		}
		retry = nil
	}
	scheduleRetry := func(after time.Duration) {
		if after <= 0 {
			return
		}
		if retryTimer == nil {
			retryTimer = time.NewTimer(after)
		} else {
			if !retryTimer.Stop() {
				select {
				case <-retryTimer.C:
				default:
				}
			}
			retryTimer.Reset(after)
		}
		retry = retryTimer.C
	}
	defer func() {
		if retryTimer != nil {
			retryTimer.Stop()
		}
	}()
	scheduleCatchup := func(result PassResult, err error) {
		if err == nil && (result.HistoryBusyResourceDeferred || result.HistoryRecoveryObservation) {
			scheduleObservation(BusyHistoryObservationInterval)
		}
		if err == nil && result.NeedsCatchup() {
			cancelRetry()
			select {
			case catchup <- struct{}{}:
			default:
			}
			return
		}
		if after := result.MaintenanceRetryRemaining(time.Now()); after > 0 {
			scheduleRetry(after)
		}
	}

	result, err := r.OnePassContext(r.ctx)
	if err != nil {
		coldSnapshotLog.Warn("History cold snapshot initial pass failed", "dataset", r.cfg.HistoryDataset, "err", err)
	} else if result.Built {
		coldSnapshotLog.Debug("History cold snapshot initial pass completed",
			"dataset", r.cfg.HistoryDataset,
			"fromTx", result.FromTxNum,
			"toTx", result.ToTxNum,
			"fromBlock", result.FromBlock,
			"toBlock", result.ToBlock,
			"cutoffBlock", result.CutoffBlock,
			"compactionMergePasses", result.Compaction.MergePasses,
			"compactionSteps", result.Compaction.AggregationSteps,
			"compactionSegments", result.Compaction.SegmentsMerged,
			"compactionDeferred", result.Compaction.Deferred,
			"historyRoutingBuilt", result.Compaction.RoutingBuilt,
			"compactionDeferReason", result.Compaction.DeferReason,
			"compactionInputLogicalBytes", result.Compaction.InputLogicalBytes,
			"compactionInputSources", result.Compaction.InputSources,
			"sectionBloomBuilt", result.SectionBloomBuilt,
			"balanceTraceBuilt", result.BalanceTraceBuilt,
			"eventLogBuilt", result.EventLogBuilt)
	} else if result.Compaction.Merged {
		coldSnapshotLog.Debug("History cold snapshot initial pass compacted",
			"dataset", result.Compaction.Dataset,
			"fromTx", result.Compaction.FromTxNum,
			"toTx", result.Compaction.ToTxNum,
			"mergePasses", result.Compaction.MergePasses,
			"aggregationSteps", result.Compaction.AggregationSteps,
			"segments", result.Compaction.SegmentsMerged,
			"compactionDeferred", result.Compaction.Deferred,
			"compactionDeferReason", result.Compaction.DeferReason,
			"compactionInputLogicalBytes", result.Compaction.InputLogicalBytes,
			"compactionInputSources", result.Compaction.InputSources)
	} else if result.Compaction.RoutingBuilt {
		coldSnapshotLog.Debug("History lookup routing index refreshed", "dataset", result.Compaction.Dataset)
	} else if result.LatestBuilt {
		coldSnapshotLog.Info("Latest cold snapshot pass built", "dataset", "all-latest", "toBlock", r.lastLatestBuildBlock.Load())
	}
	scheduleCatchup(result, err)

	ticker := time.NewTicker(r.cfg.Interval)
	defer ticker.Stop()
	for {
		// Prefer shutdown over an already queued catch-up request after a long
		// build. This keeps Stop bounded to the pass that was in flight when it
		// was called.
		select {
		case <-r.quit:
			return
		default:
		}
		select {
		case <-ticker.C:
		case <-catchup:
		case <-retry:
			retry = nil
		case <-observation:
			observation = nil
			wake, after := r.ObserveBusyHistoryResources(r.ctx)
			if wake {
				select {
				case catchup <- struct{}{}:
				default:
				}
			} else if after > 0 {
				scheduleObservation(after)
			}
			continue
		case <-r.quit:
			return
		}
		cancelObservation()
		// A normal tick and a queued observation wake share this full pass.
		coalesceColdHistoryWakeups(catchup, ticker.C)
		cancelRetry()
		result, err := r.OnePassContext(r.ctx)
		if err != nil {
			coldSnapshotLog.Warn("History cold snapshot pass failed", "dataset", r.cfg.HistoryDataset, "err", err)
		} else if result.Built {
			coldSnapshotLog.Debug("History cold snapshot pass completed",
				"dataset", r.cfg.HistoryDataset,
				"fromTx", result.FromTxNum,
				"toTx", result.ToTxNum,
				"fromBlock", result.FromBlock,
				"toBlock", result.ToBlock,
				"cutoffBlock", result.CutoffBlock,
				"compactionMergePasses", result.Compaction.MergePasses,
				"compactionSteps", result.Compaction.AggregationSteps,
				"compactionSegments", result.Compaction.SegmentsMerged,
				"compactionDeferred", result.Compaction.Deferred,
				"compactionDeferReason", result.Compaction.DeferReason,
				"compactionInputLogicalBytes", result.Compaction.InputLogicalBytes,
				"compactionInputSources", result.Compaction.InputSources,
				"sectionBloomBuilt", result.SectionBloomBuilt,
				"balanceTraceBuilt", result.BalanceTraceBuilt,
				"eventLogBuilt", result.EventLogBuilt)
		} else if result.Compaction.Merged {
			coldSnapshotLog.Debug("History cold snapshot pass compacted",
				"dataset", result.Compaction.Dataset,
				"fromTx", result.Compaction.FromTxNum,
				"toTx", result.Compaction.ToTxNum,
				"mergePasses", result.Compaction.MergePasses,
				"aggregationSteps", result.Compaction.AggregationSteps,
				"segments", result.Compaction.SegmentsMerged,
				"compactionDeferred", result.Compaction.Deferred,
				"compactionDeferReason", result.Compaction.DeferReason,
				"compactionInputLogicalBytes", result.Compaction.InputLogicalBytes,
				"compactionInputSources", result.Compaction.InputSources)
		} else if result.LatestBuilt {
			coldSnapshotLog.Info("Latest cold snapshot pass built", "dataset", "all-latest", "toBlock", r.lastLatestBuildBlock.Load())
		}
		scheduleCatchup(result, err)
	}
}

// Consume only wakeups already due when a full pass begins. A tick which
// arrives during the pass remains available for the next admission check.
func coalesceColdHistoryWakeups(catchup <-chan struct{}, ticks <-chan time.Time) {
	select {
	case <-catchup:
	default:
	}
	select {
	case <-ticks:
	default:
	}
}

func coldSnapshotVisibleTxEnd(dir string, dataset SegmentDataset) (uint64, error) {
	manifest, err := loadOptionalProductionManifest(dir)
	if err != nil {
		return 0, err
	}
	return coldSnapshotVisibleTxEndFromManifest(manifest, dataset)
}

func loadOptionalProductionManifest(dir string) (*Manifest, error) {
	// Every builder use is a read-only coverage/planning input. Integration
	// allocates its own containers and progress before publishing a successor.
	manifest, err := loadProductionManifestReadOnly(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	return manifest, nil
}

// HistoryCoverageError means the manifest's durable history cursor is ahead
// of the continuously visible files for one dataset. Keeping the values typed
// lets lifecycle logs and metrics expose the gap as structured fields while
// preserving the existing human-readable error text.
type HistoryCoverageError struct {
	Progress   uint64
	Dataset    SegmentDataset
	VisibleEnd uint64
}

func (e *HistoryCoverageError) Error() string {
	return fmt.Sprintf("snapshots: history progress %d exceeds visible %s coverage %d", e.Progress, e.Dataset, e.VisibleEnd)
}

func (e *HistoryCoverageError) Gap() uint64 {
	if e == nil || e.Progress <= e.VisibleEnd {
		return 0
	}
	return e.Progress - e.VisibleEnd
}

func coldSnapshotVisibleTxEndFromManifest(manifest *Manifest, dataset SegmentDataset) (uint64, error) {
	return coldSnapshotVisibleTxEndFromManifestFrom(manifest, dataset, manifestHistoryCoverageOrigin(manifest))
}

func coldSnapshotVisibleTxEndFromManifestFrom(manifest *Manifest, dataset SegmentDataset, requiredStart uint64) (uint64, error) {
	if manifest == nil {
		return 0, nil
	}
	startTx := manifestHistoryCoverageOrigin(manifest)
	if requiredStart > 0 && requiredStart < startTx {
		startTx = requiredStart
	}
	visibleEnd := ContiguousHistoryVisibleTxEnd(manifest, dataset, startTx)
	if manifest.Progress != nil && manifest.Progress.HistoryBuildTxNum > visibleEnd {
		return 0, &HistoryCoverageError{
			Progress:   manifest.Progress.HistoryBuildTxNum,
			Dataset:    dataset,
			VisibleEnd: visibleEnd,
		}
	}
	return visibleEnd, nil
}

func firstHotHistoryTxRangeBlockAtOrAfterTx(cfg DomainCfg, db AggregatorDB, txNum, fromBlock, cutoffBlock uint64) (uint64, bool, error) {
	if cfg.IterateHotHistoryTxRanges == nil {
		return 0, false, fmt.Errorf("snapshots: %s missing hot history tx-range iterator", cfg.Dataset)
	}
	if fromBlock > cutoffBlock {
		return 0, false, nil
	}
	var block uint64
	var found bool
	visit := func(row *rawdb.StateTxRange) (bool, error) {
		if row.EndTxNum < row.BeginTxNum {
			return false, fmt.Errorf("snapshots: state tx range for block %d is inverted", row.BlockNum)
		}
		if row.BlockNum < fromBlock {
			return true, nil
		}
		if row.BlockNum > cutoffBlock {
			return false, nil
		}
		if row.EndTxNum < txNum {
			return true, nil
		}
		block = row.BlockNum
		found = true
		return false, nil
	}
	var err error
	if cfg.IterateHotHistoryTxRangeBlocks != nil {
		err = cfg.IterateHotHistoryTxRangeBlocks(db, fromBlock, cutoffBlock, visit)
	} else {
		err = cfg.IterateHotHistoryTxRanges(db, visit)
	}
	if err != nil {
		return 0, false, err
	}
	return block, found, nil
}

func stateDomainChangeHistorySegmentPath(fromTxNum, toTxNum uint64) string {
	if cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange); ok {
		return cfg.HistoryPath(fromTxNum, toTxNum)
	}
	return fmt.Sprintf("history/state-domain-change-%d-%d.seg", fromTxNum, toTxNum)
}

type preparedLatestCut struct {
	dir                   string
	head                  rawdb.StateCommitmentHead
	refs                  []SegmentRef
	pending               *pendingOutputScope
	ctx                   context.Context
	stopCtxWatch          func() bool
	published             *Manifest
	publishUncertain      bool
	progressStagesWritten bool
	inUse                 bool
	clearWhenIdle         bool
}

var (
	testBeforeSetPendingLatestHook          func(dir string)
	testBeforeDisposePendingLatestHook      func(dir string)
	testBeforeWaitPendingLatestDisposalHook func(dir string)
)

func disposePreparedLatestCut(cut *preparedLatestCut) {
	if cut == nil {
		return
	}
	if cut.stopCtxWatch != nil {
		cut.stopCtxWatch()
		cut.stopCtxWatch = nil
	}
	pending := cut.pending
	cut.pending = nil
	if cut.published == nil && !cut.publishUncertain && cut.dir != "" && pending != nil {
		created := pending.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(cut.dir, nil, created...)
		return
	}
	if pending != nil {
		pending.Release()
	}
}

func (r *Runner) pendingLatestCondLocked() *sync.Cond {
	if r.pendingLatestCond == nil {
		r.pendingLatestCond = sync.NewCond(&r.pendingLatestMu)
	}
	return r.pendingLatestCond
}

func (r *Runner) waitPendingLatestDisposalsLocked() {
	for r.pendingLatestDisposing > 0 {
		if hook := testBeforeWaitPendingLatestDisposalHook; hook != nil {
			hook(r.cfg.Dir)
		}
		r.pendingLatestCondLocked().Wait()
	}
}

func (r *Runner) finishDisposePreparedLatestCut(cut *preparedLatestCut) {
	if hook := testBeforeDisposePendingLatestHook; hook != nil {
		hook(r.cfg.Dir)
	}
	defer func() {
		r.pendingLatestMu.Lock()
		r.pendingLatestDisposing--
		if r.pendingLatestDisposing == 0 && r.pendingLatestCond != nil {
			r.pendingLatestCond.Broadcast()
		}
		r.pendingLatestMu.Unlock()
	}()
	disposePreparedLatestCut(cut)
}

func (r *Runner) markPendingLatestStopped() {
	if r == nil {
		return
	}
	r.pendingLatestMu.Lock()
	r.pendingLatestStopped = true
	r.pendingLatestResetGen++
	r.pendingLatestMu.Unlock()
}

func (r *Runner) isPendingLatestStopped() bool {
	if r == nil {
		return false
	}
	r.pendingLatestMu.Lock()
	stopped := r.pendingLatestStopped
	r.pendingLatestMu.Unlock()
	return stopped
}

func (r *Runner) currentPendingLatestBuildGen() (uint64, bool) {
	r.pendingLatestMu.Lock()
	gen := r.pendingLatestResetGen
	stopped := r.pendingLatestStopped
	r.pendingLatestMu.Unlock()
	return gen, stopped
}

// ClearPendingLatest releases any waiting prepared latest-snapshot cut and its
// pending output reservations without waiting on a standalone Runner loop.
func (r *Runner) ClearPendingLatest() {
	if r == nil {
		return
	}
	r.clearPendingLatest()
}

func (r *Runner) hasPendingLatest() bool {
	if r == nil {
		return false
	}
	r.pendingLatestMu.Lock()
	present := r.pendingLatest != nil
	r.pendingLatestMu.Unlock()
	return present
}

func (r *Runner) clearPendingLatest() {
	if r == nil {
		return
	}
	r.pendingLatestMu.Lock()
	r.pendingLatestResetGen++
	cut := r.pendingLatest
	var toDispose *preparedLatestCut
	if cut != nil {
		if cut.inUse {
			cut.clearWhenIdle = true
		} else {
			r.pendingLatest = nil
			r.pendingLatestDisposing++
			toDispose = cut
		}
	}
	r.pendingLatestMu.Unlock()
	if toDispose != nil {
		r.finishDisposePreparedLatestCut(toDispose)
	}
	r.pendingLatestMu.Lock()
	r.waitPendingLatestDisposalsLocked()
	r.pendingLatestMu.Unlock()
}

func (r *Runner) clearPendingLatestIf(target *preparedLatestCut) {
	if r == nil || target == nil {
		return
	}
	r.pendingLatestMu.Lock()
	if r.pendingLatest != target {
		r.pendingLatestMu.Unlock()
		return
	}
	if target.inUse {
		target.clearWhenIdle = true
		r.pendingLatestMu.Unlock()
		return
	}
	r.pendingLatest = nil
	r.pendingLatestDisposing++
	r.pendingLatestMu.Unlock()
	r.finishDisposePreparedLatestCut(target)
}

func (r *Runner) clearCancelledPendingLatest() {
	if r == nil {
		return
	}
	r.pendingLatestMu.Lock()
	cut := r.pendingLatest
	var toDispose *preparedLatestCut
	if cut != nil && (r.pendingLatestStopped || (cut.ctx != nil && cut.ctx.Err() != nil)) {
		if cut.inUse {
			cut.clearWhenIdle = true
		} else {
			r.pendingLatest = nil
			r.pendingLatestDisposing++
			toDispose = cut
		}
	}
	r.pendingLatestMu.Unlock()
	if toDispose != nil {
		r.finishDisposePreparedLatestCut(toDispose)
	}
	r.pendingLatestMu.Lock()
	r.waitPendingLatestDisposalsLocked()
	r.pendingLatestMu.Unlock()
}

func (r *Runner) setPendingLatest(cut *preparedLatestCut, buildGen uint64) bool {
	r.pendingLatestMu.Lock()
	if r.pendingLatestStopped || r.pendingLatestResetGen != buildGen || (cut != nil && cut.ctx != nil && cut.ctx.Err() != nil) {
		r.pendingLatestDisposing++
		r.pendingLatestMu.Unlock()
		r.finishDisposePreparedLatestCut(cut)
		return false
	}
	prev := r.pendingLatest
	r.pendingLatest = cut
	if prev != nil && prev != cut {
		r.pendingLatestDisposing++
	}
	r.pendingLatestMu.Unlock()
	if prev != nil && prev != cut {
		r.finishDisposePreparedLatestCut(prev)
	}
	return true
}

func (r *Runner) acquirePendingLatestForPublish() *preparedLatestCut {
	r.pendingLatestMu.Lock()
	if r.pendingLatestStopped {
		r.pendingLatestMu.Unlock()
		return nil
	}
	cut := r.pendingLatest
	if cut != nil {
		cut.inUse = true
	}
	r.pendingLatestMu.Unlock()
	return cut
}

func (r *Runner) pendingLatestPublishState(cut *preparedLatestCut) (*Manifest, bool) {
	r.pendingLatestMu.Lock()
	defer r.pendingLatestMu.Unlock()
	if cut == nil {
		return nil, false
	}
	return cut.published, cut.progressStagesWritten
}

func (r *Runner) markPendingLatestPublished(cut *preparedLatestCut, manifest *Manifest) {
	var pending *pendingOutputScope
	r.pendingLatestMu.Lock()
	if cut != nil {
		cut.published = manifest
		pending = cut.pending
		cut.pending = nil
	}
	r.pendingLatestMu.Unlock()
	if pending != nil {
		pending.Release()
	}
}

func (r *Runner) markPendingLatestPublishUncertain(cut *preparedLatestCut) {
	var pending *pendingOutputScope
	r.pendingLatestMu.Lock()
	if cut != nil {
		cut.publishUncertain = true
		pending = cut.pending
		cut.pending = nil
	}
	r.pendingLatestMu.Unlock()
	if pending != nil {
		pending.Release()
	}
}

func (r *Runner) markPendingLatestProgressStagesWritten(cut *preparedLatestCut) {
	r.pendingLatestMu.Lock()
	if cut != nil {
		cut.progressStagesWritten = true
	}
	r.pendingLatestMu.Unlock()
}

func (r *Runner) finishPendingLatestUse(cut *preparedLatestCut) {
	if cut == nil {
		return
	}
	var dispose *preparedLatestCut
	r.pendingLatestMu.Lock()
	cut.inUse = false
	if r.pendingLatest == cut && (cut.clearWhenIdle || r.pendingLatestStopped || (cut.ctx != nil && cut.ctx.Err() != nil)) {
		r.pendingLatest = nil
		r.pendingLatestDisposing++
		dispose = cut
	}
	r.pendingLatestMu.Unlock()
	if dispose != nil {
		r.finishDisposePreparedLatestCut(dispose)
	}
}

func (r *Runner) latestPassWithStatusContext(ctx context.Context) (built bool, deferred bool, err error) {
	if r == nil || !r.cfg.Enabled || r.cfg.LatestBuildBlocks == 0 {
		return false, false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err = ctx.Err(); err != nil {
		r.clearPendingLatest()
		return
	}
	buildGen, stopped := r.currentPendingLatestBuildGen()
	if stopped {
		return false, false, context.Canceled
	}
	if r.hasPendingLatest() {
		return r.publishPreparedLatest(ctx)
	}
	if r.cfg.DeferLatestBuildWhileSyncing && r.syncActive() {
		return false, true, nil
	}
	block, _, ok, err := r.latestBuildWatermark()
	if err != nil || !ok {
		return false, false, err
	}
	prev := r.lastLatestBuildBlock.Load()
	if prev != 0 && (block < prev || block-prev < r.cfg.LatestBuildBlocks) {
		return false, false, nil
	}
	source, ok := r.chain.(latestSnapshotSource)
	if !ok {
		return false, false, errors.New("snapshots: latest build requires coherent source/HEAD snapshot")
	}
	view, head, err := source.AcquireStateLatestSnapshot(ctx)
	if err != nil {
		return false, false, err
	}
	if view == nil {
		return false, false, errors.New("snapshots: nil latest snapshot")
	}
	defer func() { err = errors.Join(err, view.Close()) }()
	if err = rawdb.ValidateStateCommitmentHead(head); err != nil {
		return false, false, err
	}
	// The bound is the actual pinned HEAD, never a solid tx label on newer rows.
	agg := NewAggregator(r.cfg.Dir)
	pending := newPendingOutputScope(r.cfg.Dir)
	transferred := false
	defer func() {
		if !transferred {
			created := pending.ReleaseForCleanup()
			reclaimUnreferencedBuiltOutputs(r.cfg.Dir, nil, created...)
		}
	}()
	buildCtx := withExistingPendingOutputScope(ctx, pending)
	endBuild := beginPendingSnapshotBuild(r.cfg.Dir)
	defer endBuild()
	refs, err := agg.buildLatestSegmentsContext(buildCtx, view, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: head.TxNum})
	if err == nil {
		pending.PinRefs(refs...)
	}
	endBuild()
	if err != nil {
		return false, false, err
	}
	if err = ctx.Err(); err != nil {
		return false, false, err
	}
	cut := &preparedLatestCut{
		dir:     r.cfg.Dir,
		head:    head,
		refs:    refs,
		pending: pending,
		ctx:     ctx,
	}
	if ctx.Done() != nil {
		cut.stopCtxWatch = context.AfterFunc(ctx, func() {
			r.clearPendingLatestIf(cut)
		})
	}
	if hook := testBeforeSetPendingLatestHook; hook != nil {
		hook(r.cfg.Dir)
	}
	transferred = true
	if !r.setPendingLatest(cut, buildGen) {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return false, false, ctxErr
		}
		return false, false, context.Canceled
	}
	return r.publishPreparedLatest(ctx)
}

// Materialized immutable files retain the pinned cut after the source snapshot
// closes. A waiting cut is rechecked without opening a newer snapshot or scan.
func (r *Runner) publishPreparedLatest(ctx context.Context) (bool, bool, error) {
	prepared := r.acquirePendingLatestForPublish()
	if prepared == nil {
		return false, false, nil
	}
	defer r.finishPendingLatestUse(prepared)
	if err := ctx.Err(); err != nil {
		r.clearPendingLatestIf(prepared)
		return false, false, err
	}
	head, refs := prepared.head, prepared.refs
	agg := NewAggregator(r.cfg.Dir)
	solid := r.chain.LatestSolidifiedBlockNum()
	if solid < 0 || uint64(solid) < head.BlockNum {
		return false, true, nil
	}
	canonical, ok := r.chain.(canonicalHashLookupSource)
	if !ok {
		return false, false, errors.New("snapshots: latest publication requires strict canonical identity")
	}
	hash, present, err := canonical.CanonicalBlockHashStrict(head.BlockNum)
	if err != nil {
		return false, false, err
	}
	if !present || hash != head.BlockHash {
		r.clearPendingLatestIf(prepared)
		return false, false, errors.New("snapshots: latest source cut is no longer canonical")
	}
	if len(refs) == 0 {
		r.clearPendingLatestIf(prepared)
		return false, false, errors.New("snapshots: latest source cut built no segments")
	}
	manifest, progressStagesWritten := r.pendingLatestPublishState(prepared)
	if manifest == nil {
		pagedCertified := false
		if reader, ok := r.chain.DB().(ethdb.KeyValueReader); ok {
			if certified, certErr := rawdb.ReadPagedDelegationLayout(reader); certErr == nil {
				pagedCertified = certified
			}
		}
		manifest, err = agg.integrateWithOptionsPhysicalCheck(1, head.TxNum, refs, &pagedCertified)
		if err != nil {
			if isManifestPostRenameSyncError(err) {
				r.markPendingLatestPublishUncertain(prepared)
			} else if errors.Is(err, errPendingOutputPhysicalCheck) || errors.Is(err, errStaleLatestCut) {
				// Terminal physical failure or stale latest cut: clear so the
				// next pass can rebuild cleanly and reclaim abandoned outputs.
				r.clearPendingLatestIf(prepared)
			}
			return false, false, err
		}
		// Manifest is now durably committed: release pending output pins
		// immediately and retain manifest so any transient stage-write retry
		// completes stage bookkeeping without re-integrating the manifest.
		r.markPendingLatestPublished(prepared, manifest)
	}
	if writer, ok := r.chain.DB().(ethdb.KeyValueWriter); ok {
		superseded, wroteProgress, stageErr := func() (bool, bool, error) {
			manifestProgressStageWriteMu.Lock()
			defer manifestProgressStageWriteMu.Unlock()
			manifestPublicationMu.Lock()
			defer manifestPublicationMu.Unlock()
			current, loadErr := loadProductionManifestReadOnly(r.cfg.Dir)
			if loadErr != nil {
				return false, progressStagesWritten, loadErr
			}
			if current.Generation < manifest.Generation {
				return false, progressStagesWritten, fmt.Errorf("snapshots: production manifest generation %d regressed below committed latest generation %d", current.Generation, manifest.Generation)
			}
			if current.HistoryStagingResetEpoch != manifest.HistoryStagingResetEpoch || !preparedLatestCutMatchesManifest(current, manifest, refs) {
				return true, progressStagesWritten, nil
			}
			if err := checkDBHistoryStagingResetEpoch(r.chain.DB(), current); err != nil {
				return false, progressStagesWritten, err
			}
			wrote := progressStagesWritten
			if !wrote {
				progressToWrite := clampProgressToManifestFrom(manifest.Progress, current, manifestHistoryCoverageOrigin(manifest))
				if err := writeManifestProgressStagesLocked(writer, progressToWrite); err != nil {
					return false, false, err
				}
				wrote = true
			}
			if err := writeSnapshotBuildStageMonotonicLocked(writer, rawdb.StageSnapshotLatestBuild, head.BlockNum, head.BlockHash); err != nil {
				return false, wrote, err
			}
			return false, wrote, nil
		}()
		if wroteProgress && !progressStagesWritten {
			r.markPendingLatestProgressStagesWritten(prepared)
		}
		if stageErr != nil {
			return false, false, stageErr
		}
		if superseded {
			r.clearPendingLatestIf(prepared)
			return false, false, nil
		}
	} else {
		superseded, loadErr := func() (bool, error) {
			manifestPublicationMu.Lock()
			defer manifestPublicationMu.Unlock()
			current, err := loadProductionManifestReadOnly(r.cfg.Dir)
			if err != nil {
				return false, err
			}
			if current.Generation < manifest.Generation {
				return false, fmt.Errorf("snapshots: production manifest generation %d regressed below committed latest generation %d", current.Generation, manifest.Generation)
			}
			if current.HistoryStagingResetEpoch != manifest.HistoryStagingResetEpoch || !preparedLatestCutMatchesManifest(current, manifest, refs) {
				return true, nil
			}
			return false, nil
		}()
		if loadErr != nil {
			return false, false, loadErr
		}
		if superseded {
			r.clearPendingLatestIf(prepared)
			return false, false, nil
		}
	}
	r.advanceLastLatestBuildBlock(head.BlockNum)
	r.clearPendingLatestIf(prepared)
	return true, false, nil
}

func preparedLatestCutMatchesManifest(current, committed *Manifest, refs []SegmentRef) bool {
	if current == nil || committed == nil {
		return false
	}
	if current.LatestStateTxNum != committed.LatestStateTxNum {
		return false
	}
	if committed.Progress != nil && current.Progress != nil && current.Progress.LatestBuildTxNum != committed.Progress.LatestBuildTxNum {
		return false
	}
	active := make(map[string]SegmentRef, len(current.Segments))
	for _, seg := range current.Segments {
		active[seg.Path] = seg
	}
	for _, ref := range refs {
		got, ok := active[ref.Path]
		if !ok {
			return false
		}
		if got.Kind != ref.Kind ||
			got.normalizedDataset() != ref.normalizedDataset() ||
			got.Domain != ref.Domain ||
			got.FromTxNum != ref.FromTxNum ||
			got.ToTxNum != ref.ToTxNum ||
			got.Checksum != ref.Checksum {
			return false
		}
	}
	return true
}

func (r *Runner) advanceLastLatestBuildBlock(blockNum uint64) {
	if r == nil {
		return
	}
	for {
		cur := r.lastLatestBuildBlock.Load()
		if cur >= blockNum {
			return
		}
		if r.lastLatestBuildBlock.CompareAndSwap(cur, blockNum) {
			return
		}
	}
}
