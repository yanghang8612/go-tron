package snapshots

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/core/maintenance"
)

const (
	// DefaultManifestCoalesceWindow groups concurrent ready publications from
	// parallel Tier-0 lanes during bulk sync into one manifest.json rename +
	// directory fsync.
	DefaultManifestCoalesceWindow = 250 * time.Millisecond

	// DefaultManifestMaxBatchSize caps mutations grouped into a single commit.
	DefaultManifestMaxBatchSize = 8

	defaultManifestPublisherMetricsNamespace = "state/snapshot/manifest/"
)

var (
	// ErrManifestPublisherClosed is returned by Publish/Flush after Close.
	ErrManifestPublisherClosed = errors.New("snapshots: manifest publisher closed")
	// ErrEmptyManifestMutation rejects no-op mutations with neither Apply,
	// NewSegments, nor VisibleTxEnd.
	ErrEmptyManifestMutation = errors.New("snapshots: empty manifest mutation")
)

// PublishPriority controls whether a ManifestMutation may coalesce within
// CoalesceWindow during bulk sync or must commit immediately.
type PublishPriority uint8

const (
	// PublishCoalesce permits batching within CoalesceWindow while SyncActive.
	PublishCoalesce PublishPriority = iota
	// PublishImmediate forces immediate publication without coalescing delay.
	PublishImmediate
)

// ManifestMutationKind identifies the logical operation for diagnostics.
type ManifestMutationKind string

const (
	MutationAddHistory       ManifestMutationKind = "add-history"
	MutationExpireHistory    ManifestMutationKind = "expire-history"
	MutationAddCallTrace     ManifestMutationKind = "add-calltrace"
	MutationAddEventLog      ManifestMutationKind = "add-eventlog"
	MutationCompactHistory   ManifestMutationKind = "compact-history"
	MutationCompactCallTrace ManifestMutationKind = "compact-calltrace"
	MutationUpdateRouting    ManifestMutationKind = "update-routing"
	MutationTrimRetired      ManifestMutationKind = "trim-retired"
	MutationLatestCut        ManifestMutationKind = "latest-cut"
	MutationCustom           ManifestMutationKind = "custom"
)

// ManifestMutation is a self-contained delta submitted to ManifestPublisher.
//
// Contract:
//   - NewSegments MUST already be written and fsynced on disk by the caller
//     before calling Publish. ManifestPublisher verifies physical presence,
//     size, checksum, and nested directory fsyncs prior to commit.
//   - Validate, if non-nil, executes under manifestPublicationMu against the
//     live reconciled manifest BEFORE Apply. Returning an error rejects ONLY
//     this mutation without affecting other mutations in the same batch.
//   - Apply, if non-nil, mutates a private clone (next) of the live manifest
//     (e.g., adding NewSegments, replacing/retiring overlapping refs, or
//     advancing VisibleTxStart + moving expired V7/V13 refs to Retired in
//     rolling prune modes). If Apply is nil, ManifestPublisher appends
//     NewSegments to next.Segments automatically.
//   - VisibleTxEnd, when non-zero, monotonically floors next.VisibleTxEnd.
//   - AfterPublish, if non-nil, executes strictly AFTER atomic manifest.json
//     rename + directory fsync durability (outside manifestPublicationMu) and
//     before Publish returns.
type ManifestMutation struct {
	Lane            maintenance.LaneID
	Kind            ManifestMutationKind
	Priority        PublishPriority
	NewSegments     []SegmentRef
	VisibleTxEnd    uint64
	RequireExisting bool
	Validate        func(current *Manifest) error
	Apply           func(next *Manifest) error
	AfterPublish    func(published *Manifest)
}

// ManifestPublisherConfig configures a per-directory ManifestPublisher.
type ManifestPublisherConfig struct {
	Dir        string
	SyncActive func() bool
	// BackpressureActive, when non-nil and returning true, bypasses the
	// CoalesceWindow so Tier-0 lanes flush immediately and release foreground
	// backpressure without sleeping 250ms.
	BackpressureActive func() bool
	// CompetingPublishersActive, when non-nil and returning false while a single
	// mutation is queued, bypasses the CoalesceWindow so a lone active lane does
	// not wait 250ms for siblings that are idle.
	CompetingPublishersActive func() bool
	CoalesceWindow            time.Duration // 0 -> DefaultManifestCoalesceWindow; <0 disables coalescing
	MaxBatchSize              int           // <=0 -> DefaultManifestMaxBatchSize
	Chain                     *ChainIdentity
	SyncDir                   func(string) error // optional test seam; defaults to syncSnapshotDir
	MetricsNamespace          string             // defaults to "state/snapshot/manifest/"
}

type manifestPublisherMetrics struct {
	publishes          *metrics.Counter
	coalescedMutations *metrics.Counter
	batchSizeLast      *metrics.Gauge
	publishDurationNs  *metrics.Gauge
	writeBytes         *metrics.Gauge
	activeSegments     *metrics.Gauge
}

func newManifestPublisherMetrics(namespace string) manifestPublisherMetrics {
	if namespace == "" {
		namespace = defaultManifestPublisherMetricsNamespace
	}
	if !strings.HasSuffix(namespace, "/") {
		namespace += "/"
	}
	return manifestPublisherMetrics{
		publishes:          metrics.GetOrRegisterCounter(namespace+"publishes", nil),
		coalescedMutations: metrics.GetOrRegisterCounter(namespace+"coalesced_mutations", nil),
		batchSizeLast:      metrics.GetOrRegisterGauge(namespace+"batch_size_last", nil),
		publishDurationNs:  metrics.GetOrRegisterGauge(namespace+"publish_duration_ns", nil),
		writeBytes:         metrics.GetOrRegisterGauge(namespace+"write_bytes", nil),
		activeSegments:     metrics.GetOrRegisterGauge(namespace+"active_segments", nil),
	}
}

const (
	pubReqQueued int32 = iota
	pubReqCommitting
	pubReqCanceled
)

type manifestPublishResult struct {
	manifest *Manifest
	err      error
}

type manifestPublishReq struct {
	mut   ManifestMutation
	guard *verifiedManifestPublicationGuard
	state atomic.Int32
	done  chan manifestPublishResult
}

type manifestFlushReq struct {
	done chan error
}

// ManifestPublisher serializes and optionally group-commits concurrent
// manifest.json v4 mutations for a single snapshot directory. It preserves
// exact manifestPublicationMu serialization and on-disk durability guarantees
// while isolating per-mutation validation/apply failures.
type ManifestPublisher struct {
	cfg     ManifestPublisherConfig
	syncDir func(string) error
	metrics manifestPublisherMetrics

	mu        sync.Mutex
	started   bool
	closing   bool
	closed    bool
	queue     []*manifestPublishReq
	flushes   []*manifestFlushReq
	signalCh  chan struct{}
	writerEnd chan struct{}
}

// NewManifestPublisher constructs a ManifestPublisher for cfg.Dir. The writer
// goroutine starts lazily on the first Publish/Start call so unused instances
// do not leak goroutines.
func NewManifestPublisher(cfg ManifestPublisherConfig) *ManifestPublisher {
	if cfg.CoalesceWindow == 0 {
		cfg.CoalesceWindow = DefaultManifestCoalesceWindow
	} else if cfg.CoalesceWindow < 0 {
		cfg.CoalesceWindow = 0
	}
	if cfg.MaxBatchSize <= 0 {
		cfg.MaxBatchSize = DefaultManifestMaxBatchSize
	}
	syncDir := cfg.SyncDir
	if syncDir == nil {
		syncDir = syncSnapshotDir
	}
	return &ManifestPublisher{
		cfg:      cfg,
		syncDir:  syncDir,
		metrics:  newManifestPublisherMetrics(cfg.MetricsNamespace),
		signalCh: make(chan struct{}, 1),
	}
}

// Start launches the serialized publisher goroutine (idempotent; implements
// node.Lifecycle).
func (p *ManifestPublisher) Start() error {
	if p == nil {
		return nil
	}
	if p.cfg.Dir == "" {
		return errors.New("snapshots: manifest publisher requires non-empty Dir")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.closing {
		return ErrManifestPublisherClosed
	}
	p.ensureStartedLocked()
	return nil
}

// Stop implements node.Lifecycle by delegating to Close.
func (p *ManifestPublisher) Stop() error {
	return p.Close()
}

// Close stops accepting new publications, immediately flushes all already-queued
// mutations, and waits for the writer goroutine to terminate cleanly.
func (p *ManifestPublisher) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closing = true
	started := p.started
	doneCh := p.writerEnd
	p.signalLocked()
	p.mu.Unlock()

	if started && doneCh != nil {
		<-doneCh
	}

	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	return nil
}

func (p *ManifestPublisher) ensureStartedLocked() {
	if p.started {
		return
	}
	p.started = true
	p.writerEnd = make(chan struct{})
	go p.loop(p.writerEnd)
}

func (p *ManifestPublisher) signalLocked() {
	select {
	case p.signalCh <- struct{}{}:
	default:
	}
}

func (p *ManifestPublisher) isSyncActive() bool {
	return p.cfg.SyncActive != nil && p.cfg.SyncActive()
}

// Publish verifies and fsyncs mut.NewSegments (in parallel outside the publish
// lock), enqueues mut on the serialized ManifestPublisher, and blocks until the
// resulting manifest.json rename + directory fsync + AfterPublish have completed.
//
// Cancellation safety: if ctx cancels while mut is still queued (before commit
// starts), Publish cancels mut and returns ctx.Err() without mutating disk.
// Once mut enters active commit, Publish waits for the durable result so a
// caller can never observe ctx.Err() for a mutation that actually published.
func (p *ManifestPublisher) Publish(ctx context.Context, mut ManifestMutation) (*Manifest, error) {
	if p == nil {
		return nil, errors.New("snapshots: nil manifest publisher")
	}
	if p.cfg.Dir == "" {
		return nil, errors.New("snapshots: manifest publisher requires non-empty Dir")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if mut.Apply == nil && len(mut.NewSegments) == 0 && mut.VisibleTxEnd == 0 {
		return nil, ErrEmptyManifestMutation
	}

	// Ensure snapshot root exists before capturing physical root/file bindings
	// when first-manifest creation is permitted.
	if !mut.RequireExisting {
		if err := os.MkdirAll(p.cfg.Dir, 0o755); err != nil {
			return nil, err
		}
	}

	// Perform expensive physical file verification, SHA-256 checks, and nested
	// directory fsyncs on the caller goroutine outside manifestPublicationMu.
	guard, err := p.verifySegmentsBeforeQueue(mut.NewSegments)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	req := &manifestPublishReq{
		mut:   mut,
		guard: guard,
		done:  make(chan manifestPublishResult, 1),
	}

	p.mu.Lock()
	if p.closing || p.closed {
		p.mu.Unlock()
		return nil, ErrManifestPublisherClosed
	}
	p.ensureStartedLocked()
	p.queue = append(p.queue, req)
	p.signalLocked()
	p.mu.Unlock()

	select {
	case res := <-req.done:
		return res.manifest, res.err
	case <-ctx.Done():
		// Atomically claim cancellation ONLY if the writer has not started
		// committing this request yet.
		if req.state.CompareAndSwap(pubReqQueued, pubReqCanceled) {
			p.mu.Lock()
			p.signalLocked()
			p.mu.Unlock()
			return nil, ctx.Err()
		}
		// Already committing: wait for the authoritative commit result so the
		// caller knows definitively whether its segments are live in manifest.json.
		res := <-req.done
		return res.manifest, res.err
	}
}

// EnsureDirSynced serializes against ManifestPublisher commits under
// manifestPublicationMu and guarantees that any prior post-rename directory
// sync failure in Dir has now succeeded durably before a caller trusts on-disk
// manifest coverage to advance stages or reclaim journal extents.
func (p *ManifestPublisher) EnsureDirSynced(ctx context.Context) error {
	_, err := p.ensureDirSyncedWithForce(ctx, false)
	return err
}

func (p *ManifestPublisher) ensureDirSyncedWithForce(ctx context.Context, force bool) (bool, error) {
	if p == nil || p.cfg.Dir == "" {
		return false, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}

	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()

	targetDir := canonicalSnapshotPath(p.cfg.Dir)
	pendingManifestSyncMu.Lock()
	latest := pendingManifestSyncLatest[targetDir]
	synced := pendingManifestSyncedSeq[targetDir]
	pendingManifestSyncMu.Unlock()

	if latest <= synced && !force {
		return false, nil
	}
	if err := runManifestPostRenameDirSync(targetDir, p.syncDir); err != nil {
		return false, &manifestPostRenameSyncError{err: err}
	}
	if latest > synced {
		completeManifestDirPendingSync(targetDir, latest)
	}
	return true, nil
}

// Flush immediately commits all mutations queued prior to the Flush call and
// blocks until they finish (or ctx cancels).
func (p *ManifestPublisher) Flush(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	p.mu.Lock()
	if p.closing || p.closed {
		p.mu.Unlock()
		return ErrManifestPublisherClosed
	}
	if !p.started {
		p.mu.Unlock()
		return nil
	}
	fr := &manifestFlushReq{done: make(chan error, 1)}
	p.flushes = append(p.flushes, fr)
	p.signalLocked()
	p.mu.Unlock()

	select {
	case err := <-fr.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *ManifestPublisher) verifySegmentsBeforeQueue(refs []SegmentRef) (*verifiedManifestPublicationGuard, error) {
	var present []SegmentRef
	for _, ref := range refs {
		if ref.Path != "" {
			present = append(present, ref)
		}
	}
	if len(present) == 0 {
		return captureManifestRootBindingGuard(p.cfg.Dir)
	}
	return verifyAndSyncPhysicalSegmentRefsWithGuard(p.cfg.Dir, present, p.syncDir)
}

func (p *ManifestPublisher) loop(done chan struct{}) {
	defer close(done)
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		batch, flushes, exit := p.dequeueBatch(&timer)
		if len(batch) > 0 {
			p.commitBatch(batch)
		}
		for _, fr := range flushes {
			fr.done <- nil
		}
		if exit {
			return
		}
	}
}

func (p *ManifestPublisher) dequeueBatch(timer **time.Timer) ([]*manifestPublishReq, []*manifestFlushReq, bool) {
	// Wait until at least one request, flush barrier, or Close arrives.
	for {
		p.mu.Lock()
		p.compactCanceledLocked()
		if len(p.queue) > 0 || len(p.flushes) > 0 {
			break
		}
		if p.closing {
			p.mu.Unlock()
			return nil, nil, true
		}
		p.mu.Unlock()
		<-p.signalCh
	}

	// If only flush barriers arrived with an empty queue, release them right away.
	if len(p.queue) == 0 {
		flushes := p.flushes
		p.flushes = nil
		exit := p.closing
		p.mu.Unlock()
		return nil, flushes, exit
	}

	// Decide whether to hold briefly for coalescing concurrent ready mutations.
	shouldWait := func() bool {
		if p.closing || len(p.flushes) > 0 || p.cfg.CoalesceWindow <= 0 || !p.isSyncActive() {
			return false
		}
		if p.cfg.BackpressureActive != nil && p.cfg.BackpressureActive() {
			return false
		}
		if p.cfg.CompetingPublishersActive != nil && len(p.queue) <= 1 && !p.cfg.CompetingPublishersActive() {
			return false
		}
		if len(p.queue) >= p.cfg.MaxBatchSize {
			return false
		}
		for _, r := range p.queue {
			if r.state.Load() == pubReqQueued && r.mut.Priority == PublishImmediate {
				return false
			}
		}
		return true
	}

	if shouldWait() {
		deadline := time.Now().Add(p.cfg.CoalesceWindow)
		if *timer == nil {
			*timer = time.NewTimer(p.cfg.CoalesceWindow)
		} else {
			(*timer).Reset(p.cfg.CoalesceWindow)
		}
		p.mu.Unlock()

		waitDone := false
		for !waitDone {
			select {
			case <-(*timer).C:
				waitDone = true
			case <-p.signalCh:
				p.mu.Lock()
				p.compactCanceledLocked()
				if len(p.queue) == 0 || !shouldWait() || !time.Now().Before(deadline) {
					if !(*timer).Stop() {
						select {
						case <-(*timer).C:
						default:
						}
					}
					waitDone = true
					p.mu.Unlock()
					break
				}
				p.mu.Unlock()
			}
		}
		p.mu.Lock()
		p.compactCanceledLocked()
	}

	// Pop live queued requests and claim pubReqCommitting. Ordinary sync
	// commits cap batch size at MaxBatchSize; Flush/Close drain the entire
	// currently queued backlog before releasing flush barriers or exiting.
	maxTake := p.cfg.MaxBatchSize
	if p.closing || len(p.flushes) > 0 {
		maxTake = max(maxTake, len(p.queue))
	}

	batch := make([]*manifestPublishReq, 0, min(len(p.queue), maxTake))
	consumed := 0
	for consumed < len(p.queue) && len(batch) < maxTake {
		req := p.queue[consumed]
		consumed++
		if req.state.CompareAndSwap(pubReqQueued, pubReqCommitting) {
			batch = append(batch, req)
		}
	}
	remaining := len(p.queue) - consumed
	if remaining == 0 {
		clear(p.queue)
		p.queue = p.queue[:0]
	} else {
		copy(p.queue, p.queue[consumed:])
		for i := remaining; i < len(p.queue); i++ {
			p.queue[i] = nil
		}
		p.queue = p.queue[:remaining]
	}

	var flushes []*manifestFlushReq
	if len(p.queue) == 0 && len(p.flushes) > 0 {
		flushes = p.flushes
		p.flushes = nil
	}
	exit := p.closing && len(p.queue) == 0
	p.mu.Unlock()
	return batch, flushes, exit
}

func (p *ManifestPublisher) compactCanceledLocked() {
	if len(p.queue) == 0 {
		return
	}
	kept := p.queue[:0]
	for _, req := range p.queue {
		if req.state.Load() == pubReqCanceled {
			continue
		}
		kept = append(kept, req)
	}
	for i := len(kept); i < len(p.queue); i++ {
		p.queue[i] = nil
	}
	p.queue = kept
}

func (p *ManifestPublisher) commitBatch(batch []*manifestPublishReq) {
	started := time.Now()

	type acceptedItem struct {
		req *manifestPublishReq
	}

	var (
		accepted      []acceptedItem
		published     *Manifest
		publishErr    error
		writtenBytes  int
		activeSegs    int
		rejectedItems = make(map[*manifestPublishReq]error)
	)

	func() {
		manifestPublicationMu.Lock()
		defer manifestPublicationMu.Unlock()

		baseGuard, guardErr := captureManifestRootBindingGuard(p.cfg.Dir)
		if guardErr != nil {
			publishErr = guardErr
			return
		}
		loadDir := p.cfg.Dir
		if baseGuard != nil && baseGuard.canonRoot != "" {
			loadDir = baseGuard.canonRoot
		}

		var disk *Manifest
		loaded, loadErr := loadProductionManifestReadOnly(loadDir)
		switch {
		case loadErr == nil:
			disk = loaded
		case os.IsNotExist(loadErr):
			disk = nil
		default:
			publishErr = loadErr
			return
		}

		var expectedChain *ChainIdentity
		if p.cfg.Chain != nil {
			chainCopy := *p.cfg.Chain
			normalizeChainIdentity(&chainCopy)
			if err := validateChainIdentity(&chainCopy); err != nil {
				publishErr = fmt.Errorf("snapshots: invalid manifest publisher chain identity: %w", err)
				return
			}
			expectedChain = &chainCopy
		}

		var working *Manifest
		if disk != nil {
			if expectedChain != nil && disk.Chain != nil {
				if err := disk.ValidateChainIdentity(*expectedChain); err != nil {
					publishErr = fmt.Errorf("snapshots: refusing publication against mismatched on-disk chain identity: %w", err)
					return
				}
			}
			working = cloneManifest(disk)
			if expectedChain != nil && working.Chain == nil {
				chainCopy := *expectedChain
				working.Chain = &chainCopy
			}
		}

		combinedGuard := &verifiedManifestPublicationGuard{
			suppliedDir: baseGuard.suppliedDir,
			canonRoot:   baseGuard.canonRoot,
			rootInfo:    baseGuard.rootInfo,
		}

		for _, req := range batch {
			if req.mut.RequireExisting && working == nil {
				rejectedItems[req] = fmt.Errorf("snapshots: on-disk manifest missing for required-existing %s mutation: %w", req.mut.Kind, os.ErrNotExist)
				continue
			}

			// Verify the caller's pre-verified guard matches the live canonical root
			// and that its physical files are still intact before accepting into this
			// batch, so one missing/corrupt file cannot abort unrelated mutations.
			if req.guard != nil {
				if combinedGuard.canonRoot != "" && req.guard.canonRoot != "" && req.guard.canonRoot != combinedGuard.canonRoot {
					rejectedItems[req] = fmt.Errorf("%w: snapshot root changed between verification and commit (%q -> %q)",
						errPendingOutputPhysicalCheck, req.guard.canonRoot, combinedGuard.canonRoot)
					continue
				}
				if err := req.guard.revalidate(); err != nil {
					rejectedItems[req] = err
					continue
				}
			}

			// Pass an immutable snapshot of the current reconciled manifest to Validate.
			var currentView *Manifest
			if working != nil {
				currentView = cloneManifest(working)
			}
			if req.mut.Validate != nil {
				if err := req.mut.Validate(currentView); err != nil {
					rejectedItems[req] = err
					continue
				}
			}

			// Build candidate checkpoint so a failed Apply or Validate rolls back
			// cleanly without poisoning earlier accepted mutations in this batch.
			var candidate *Manifest
			if working != nil {
				candidate = cloneManifest(working)
			} else {
				candidate = NewManifest(0, 0, nil)
				if expectedChain != nil {
					chainCopy := *expectedChain
					candidate.Chain = &chainCopy
				}
			}

			if req.mut.Apply != nil {
				if err := req.mut.Apply(candidate); err != nil {
					rejectedItems[req] = err
					continue
				}
				if req.mut.VisibleTxEnd > candidate.VisibleTxEnd {
					candidate.VisibleTxEnd = req.mut.VisibleTxEnd
				}
			} else {
				if len(req.mut.NewSegments) > 0 {
					candidate.Segments = append(candidate.Segments, req.mut.NewSegments...)
				}
				if req.mut.VisibleTxEnd > candidate.VisibleTxEnd {
					candidate.VisibleTxEnd = req.mut.VisibleTxEnd
				}
			}

			normalizeManifest(candidate)
			if candidate.Version == 0 {
				candidate.Version = CurrentManifestVersion
			}
			// Enforce immutable chain identity: no mutation may drop or relabel
			// an established chain identity (from publisher config or on-disk).
			requiredChain := expectedChain
			if requiredChain == nil && working != nil && working.Chain != nil {
				requiredChain = working.Chain
			}
			if requiredChain != nil {
				if candidate.Chain == nil {
					rejectedItems[req] = errors.New("snapshots: refusing mutation that drops manifest chain identity")
					continue
				}
				if err := candidate.ValidateChainIdentity(*requiredChain); err != nil {
					rejectedItems[req] = fmt.Errorf("snapshots: refusing mutation with conflicting chain identity: %w", err)
					continue
				}
			}
			sortSegments(candidate.Segments)
			sortSegments(candidate.Retired)
			if err := candidate.validate(true); err != nil {
				rejectedItems[req] = err
				continue
			}
			if err := candidate.ValidateProduction(); err != nil {
				rejectedItems[req] = err
				continue
			}

			working = candidate
			accepted = append(accepted, acceptedItem{req: req})
			if req.guard != nil && len(req.guard.bindings) > 0 {
				combinedGuard.bindings = append(combinedGuard.bindings, req.guard.bindings...)
			}
		}

		if len(accepted) == 0 {
			return
		}

		if disk != nil {
			working.Generation = disk.Generation + 1
		} else {
			working.Generation = 1
		}
		working.PublishedUnix = time.Now().Unix()

		if err := publishManifestLockedWithSyncModeAndGuard(p.cfg.Dir, working, p.syncDir, false, combinedGuard); err != nil {
			publishErr = err
			return
		}
		published = cloneManifest(working)
		activeSegs = len(working.Segments)
		writtenBytes = estimateManifestJSONSize(working)
	}()

	// Deliver individual validation/apply rejections immediately.
	for req, err := range rejectedItems {
		req.done <- manifestPublishResult{err: err}
	}

	// If setup/load failed before individual evaluation, fail every remaining request.
	if publishErr != nil && len(accepted) == 0 {
		for _, req := range batch {
			if _, already := rejectedItems[req]; !already {
				req.done <- manifestPublishResult{err: publishErr}
			}
		}
		return
	}
	if len(accepted) == 0 {
		return
	}

	if publishErr != nil {
		for _, item := range accepted {
			item.req.done <- manifestPublishResult{err: publishErr}
		}
		return
	}

	// Record metrics for the single durable group-commit.
	p.metrics.publishes.Inc(1)
	if len(accepted) > 1 {
		p.metrics.coalescedMutations.Inc(int64(len(accepted) - 1))
	}
	p.metrics.batchSizeLast.Update(int64(len(accepted)))
	p.metrics.publishDurationNs.Update(time.Since(started).Nanoseconds())
	p.metrics.writeBytes.Update(int64(writtenBytes))
	p.metrics.activeSegments.Update(int64(activeSegs))

	// Run AfterPublish hooks outside manifestPublicationMu in exact commit order
	// strictly after rename+dirsync durability, before unblocking callers.
	for _, item := range accepted {
		callerView := cloneManifest(published)
		if item.req.mut.AfterPublish != nil {
			item.req.mut.AfterPublish(callerView)
		}
		item.req.done <- manifestPublishResult{manifest: callerView}
	}
}
