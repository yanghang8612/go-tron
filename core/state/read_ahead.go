package state

import (
	"errors"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/metrics"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

const (
	defaultStateReadAheadQueueBlocks = 64
	defaultStateReadAheadQueueBytes  = 16 << 20
	maxTransferAssetPrefetchRows     = 1024
	maxWithdrawRewardPrefetchOwners  = 32
	maxVoteTargetPrefetchAccounts    = 512
	maxStateReadAheadWorkers         = 8
	maxStateReadAheadPlanRows        = 8192
)

var (
	stateReadAheadEnqueuedBlocksCounter       = metrics.NewRegisteredCounter("core/state_read_ahead/enqueued/blocks", nil)
	stateReadAheadEnqueuedBytesCounter        = metrics.NewRegisteredCounter("core/state_read_ahead/enqueued/bytes", nil)
	stateReadAheadQueuedBytesGauge            = metrics.NewRegisteredGauge("core/state_read_ahead/queue/bytes", nil)
	stateReadAheadDroppedBlocksCounter        = metrics.NewRegisteredCounter("core/state_read_ahead/dropped/blocks", nil)
	stateReadAheadDroppedBytesCounter         = metrics.NewRegisteredCounter("core/state_read_ahead/dropped/bytes", nil)
	stateReadAheadProcessedCounter            = metrics.NewRegisteredCounter("core/state_read_ahead/processed/blocks", nil)
	stateReadAheadStaleCounter                = metrics.NewRegisteredCounter("core/state_read_ahead/stale/blocks", nil)
	stateReadAheadRowsCounter                 = metrics.NewRegisteredCounter("core/state_read_ahead/rows", nil)
	stateReadAheadPresentCounter              = metrics.NewRegisteredCounter("core/state_read_ahead/present", nil)
	stateReadAheadMissingCounter              = metrics.NewRegisteredCounter("core/state_read_ahead/missing", nil)
	stateReadAheadErrorsCounter               = metrics.NewRegisteredCounter("core/state_read_ahead/errors", nil)
	stateReadAheadBeforeApplyCounter          = metrics.NewRegisteredCounter("core/state_read_ahead/completed_before_apply/blocks", nil)
	stateReadAheadAfterApplyCounter           = metrics.NewRegisteredCounter("core/state_read_ahead/completed_after_apply/blocks", nil)
	stateReadAheadAssetCapBlocksCounter       = metrics.NewRegisteredCounter("core/state_read_ahead/asset/cap/blocks", nil)
	stateReadAheadAssetCappedCounter          = metrics.NewRegisteredCounter("core/state_read_ahead/asset/cap/rejected_attempts", nil)
	stateReadAheadAssetLegacyCounter          = metrics.NewRegisteredCounter("core/state_read_ahead/asset/legacy/rows", nil)
	stateReadAheadAssetV2Counter              = metrics.NewRegisteredCounter("core/state_read_ahead/asset/v2/rows", nil)
	stateReadAheadAssetBalanceCounter         = metrics.NewRegisteredCounter("core/state_read_ahead/asset/balance/rows", nil)
	stateReadAheadAssetPlanFullCounter        = metrics.NewRegisteredCounter("core/state_read_ahead/asset/plan_full/rows", nil)
	stateReadAheadStorageLearnedCounter       = metrics.NewRegisteredCounter("core/state_read_ahead/storage/learned/contracts", nil)
	stateReadAheadStorageRowsCounter          = metrics.NewRegisteredCounter("core/state_read_ahead/storage/rows", nil)
	stateReadAheadStoragePresentCounter       = metrics.NewRegisteredCounter("core/state_read_ahead/storage/present", nil)
	stateReadAheadStorageMissingCounter       = metrics.NewRegisteredCounter("core/state_read_ahead/storage/missing", nil)
	stateReadAheadStorageCappedCounter        = metrics.NewRegisteredCounter("core/state_read_ahead/storage/capped_attempts", nil)
	stateReadAheadStorageLayoutSkippedCounter = metrics.NewRegisteredCounter("core/state_read_ahead/storage/layout_skipped", nil)
	stateReadAheadStorageFilterSkippedCounter = metrics.NewRegisteredCounter("core/state_read_ahead/storage/filter_skipped", nil)
)

// StateReadAheadConfig bounds the non-consensus bulk-sync warmup pipeline.
type StateReadAheadConfig struct {
	Workers                 int
	QueueBlocks             int
	QueueBytes              int64
	SkipLegacyAssetPrefetch func() bool
	UseOptimizedStorage     func() bool
	AllowStakeV2            func() bool
	SharedCaches            *ReadAheadSharedCaches
}

// StateReadAheadStats is a point-in-time view of one session's warmup work.
// Asset row counts describe planned reads, not cache admission or later hits.
// AssetCappedAttempts counts rejected hint attempts, including repeats of a
// key rejected earlier in the same block.
type StateReadAheadStats struct {
	EnqueuedBlocks          uint64
	EnqueuedBytes           uint64
	QueuedBytes             int64
	DroppedBlocks           uint64
	DroppedBytes            uint64
	ProcessedBlocks         uint64
	StaleBlocks             uint64
	Rows                    uint64
	Present                 uint64
	Missing                 uint64
	Errors                  uint64
	CompletedBeforeApply    uint64
	CompletedAfterApply     uint64
	AssetCapBlocks          uint64
	AssetCappedAttempts     uint64
	AssetLegacyRows         uint64
	AssetV2Rows             uint64
	AssetBalanceRows        uint64
	AssetPlanFullRows       uint64
	StorageLearnedContracts uint64
	StorageRows             uint64
	StoragePresent          uint64
	StorageMissing          uint64
	StorageCappedAttempts   uint64
	StorageLayoutSkipped    uint64
	StorageFilterSkipped    uint64
}

type stateReadAheadJob struct {
	block *types.Block
	bytes int64
	epoch uint64
}

// StateReadAhead overlaps deterministic latest-state reads from decoded future
// blocks with ordered canonical execution. It never validates or mutates state.
type StateReadAhead struct {
	db                      ethdb.KeyValueReader
	workers                 int
	queueBytes              int64
	work                    chan stateReadAheadJob
	skipLegacyAssetPrefetch func() bool
	useOptimizedStorage     func() bool
	allowStakeV2            func() bool
	layoutCache             *contractStorageLayoutCache
	slotLearner             *contractSlotLearner
	assetFreeNet            *assetPublicFreeNetCache

	mu        sync.RWMutex
	stopped   bool
	startOnce sync.Once
	closeOnce sync.Once
	workersWG sync.WaitGroup
	pendingWG sync.WaitGroup

	epoch         atomic.Uint64
	applyingBlock atomic.Uint64
	queuedBytes   atomic.Int64

	enqueuedBlocks          atomic.Uint64
	enqueuedBytes           atomic.Uint64
	droppedBlocks           atomic.Uint64
	droppedBytes            atomic.Uint64
	processed               atomic.Uint64
	stale                   atomic.Uint64
	rows                    atomic.Uint64
	present                 atomic.Uint64
	missing                 atomic.Uint64
	errors                  atomic.Uint64
	completedBeforeApply    atomic.Uint64
	completedAfterApply     atomic.Uint64
	assetCapBlocks          atomic.Uint64
	assetCappedAttempts     atomic.Uint64
	assetLegacyRows         atomic.Uint64
	assetV2Rows             atomic.Uint64
	assetBalanceRows        atomic.Uint64
	assetPlanFullRows       atomic.Uint64
	storageLearnedContracts atomic.Uint64
	storageRows             atomic.Uint64
	storagePresent          atomic.Uint64
	storageMissing          atomic.Uint64
	storageCappedAttempts   atomic.Uint64
	storageLayoutSkipped    atomic.Uint64
	storageFilterSkipped    atomic.Uint64
}

// NewStateReadAhead builds a bounded session-level read-ahead pipeline.
func NewStateReadAhead(db ethdb.KeyValueReader, cfg StateReadAheadConfig) *StateReadAhead {
	if db == nil {
		return nil
	}
	workers := cfg.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0) / 2
		if workers < 1 {
			workers = 1
		}
	}
	if workers > maxStateReadAheadWorkers {
		workers = maxStateReadAheadWorkers
	}
	queueBlocks := cfg.QueueBlocks
	if queueBlocks <= 0 {
		queueBlocks = defaultStateReadAheadQueueBlocks
	}
	queueBytes := cfg.QueueBytes
	if queueBytes <= 0 {
		queueBytes = defaultStateReadAheadQueueBytes
	}
	var (
		layoutCache  *contractStorageLayoutCache
		slotLearner  *contractSlotLearner
		assetFreeNet *assetPublicFreeNetCache
	)
	if cfg.SharedCaches != nil {
		layoutCache = cfg.SharedCaches.layoutCache
		slotLearner = cfg.SharedCaches.slotLearner
		assetFreeNet = cfg.SharedCaches.assetFreeNet
	}
	if layoutCache == nil {
		layoutCache = newContractStorageLayoutCache()
	}
	if slotLearner == nil {
		slotLearner = newContractSlotLearner()
	}
	if assetFreeNet == nil {
		assetFreeNet = newAssetPublicFreeNetCache()
	}
	return &StateReadAhead{
		db:                      db,
		workers:                 workers,
		queueBytes:              queueBytes,
		work:                    make(chan stateReadAheadJob, queueBlocks),
		skipLegacyAssetPrefetch: cfg.SkipLegacyAssetPrefetch,
		useOptimizedStorage:     cfg.UseOptimizedStorage,
		allowStakeV2:            cfg.AllowStakeV2,
		layoutCache:             layoutCache,
		slotLearner:             slotLearner,
		assetFreeNet:            assetFreeNet,
	}
}

// Start launches the configured workers once.
func (p *StateReadAhead) Start() {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		return
	}
	p.startOnce.Do(func() {
		for range p.workers {
			p.workersWG.Add(1)
			go p.worker()
		}
	})
}

// EnqueueBlocks submits blocks when their retained wire sizes are unavailable.
func (p *StateReadAhead) EnqueueBlocks(blocks []*types.Block) int {
	if p == nil || len(blocks) == 0 {
		return 0
	}
	p.Start()
	accepted := 0
	for _, block := range blocks {
		if p.enqueueBlock(block, 0) {
			accepted++
		}
	}
	return accepted
}

// EnqueueBlock submits one decoded block. encodedBytes should be the retained
// wire payload length when the caller already owns it; zero falls back to a
// protobuf size walk for non-downloader callers.
func (p *StateReadAhead) EnqueueBlock(block *types.Block, encodedBytes int) bool {
	if p == nil {
		return false
	}
	p.Start()
	return p.enqueueBlock(block, int64(encodedBytes))
}

func (p *StateReadAhead) enqueueBlock(block *types.Block, bytes int64) bool {
	if block == nil || block.Proto() == nil {
		return false
	}
	if bytes <= 0 {
		bytes = int64(proto.Size(block.Proto()))
	}
	if bytes < 1 {
		bytes = 1
	}
	if !p.reserveBytes(bytes) {
		p.recordDrop(bytes)
		return false
	}

	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.stopped {
		p.releaseBytes(bytes)
		p.recordDrop(bytes)
		return false
	}
	job := stateReadAheadJob{block: block, bytes: bytes, epoch: p.epoch.Load()}
	p.pendingWG.Add(1)
	select {
	case p.work <- job:
		p.enqueuedBlocks.Add(1)
		p.enqueuedBytes.Add(uint64(bytes))
		stateReadAheadEnqueuedBlocksCounter.Inc(1)
		stateReadAheadEnqueuedBytesCounter.Inc(bytes)
		return true
	default:
		p.pendingWG.Done()
		p.releaseBytes(bytes)
		p.recordDrop(bytes)
		return false
	}
}

func (p *StateReadAhead) reserveBytes(bytes int64) bool {
	if bytes > p.queueBytes {
		return false
	}
	for {
		current := p.queuedBytes.Load()
		if current+bytes > p.queueBytes {
			return false
		}
		if p.queuedBytes.CompareAndSwap(current, current+bytes) {
			stateReadAheadQueuedBytesGauge.Update(current + bytes)
			return true
		}
	}
}

func (p *StateReadAhead) releaseBytes(bytes int64) {
	stateReadAheadQueuedBytesGauge.Update(p.queuedBytes.Add(-bytes))
}

func (p *StateReadAhead) recordDrop(bytes int64) {
	p.droppedBlocks.Add(1)
	p.droppedBytes.Add(uint64(bytes))
	stateReadAheadDroppedBlocksCounter.Inc(1)
	stateReadAheadDroppedBytesCounter.Inc(bytes)
}

// Reset invalidates queued and in-flight work from the previous canonical fork.
func (p *StateReadAhead) Reset() {
	if p != nil {
		p.epoch.Add(1)
		p.applyingBlock.Store(0)
	}
}

// MarkApplying records when canonical execution begins a block. The canonical
// executor calls this and Reset serially. Workers use the height only for
// timing diagnostics; it never waits for or consumes warmup data.
func (p *StateReadAhead) MarkApplying(blockNumber uint64) {
	if p != nil {
		p.applyingBlock.Store(blockNumber)
	}
}

// Wait joins every block accepted before the call.
func (p *StateReadAhead) Wait() {
	if p != nil {
		// Exclude enqueueBlock's first Add of the next group until Wait returns.
		p.mu.Lock()
		p.pendingWG.Wait()
		p.mu.Unlock()
	}
}

// Close invalidates pending work, drains workers, and prevents new submissions.
func (p *StateReadAhead) Close() {
	if p == nil {
		return
	}
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.stopped = true
		p.epoch.Add(1)
		close(p.work)
		p.mu.Unlock()
	})
	p.workersWG.Wait()
}

// Stats returns lock-free cumulative counters for this pipeline.
func (p *StateReadAhead) Stats() StateReadAheadStats {
	if p == nil {
		return StateReadAheadStats{}
	}
	return StateReadAheadStats{
		EnqueuedBlocks:          p.enqueuedBlocks.Load(),
		EnqueuedBytes:           p.enqueuedBytes.Load(),
		QueuedBytes:             p.queuedBytes.Load(),
		DroppedBlocks:           p.droppedBlocks.Load(),
		DroppedBytes:            p.droppedBytes.Load(),
		ProcessedBlocks:         p.processed.Load(),
		StaleBlocks:             p.stale.Load(),
		Rows:                    p.rows.Load(),
		Present:                 p.present.Load(),
		Missing:                 p.missing.Load(),
		Errors:                  p.errors.Load(),
		CompletedBeforeApply:    p.completedBeforeApply.Load(),
		CompletedAfterApply:     p.completedAfterApply.Load(),
		AssetCapBlocks:          p.assetCapBlocks.Load(),
		AssetCappedAttempts:     p.assetCappedAttempts.Load(),
		AssetLegacyRows:         p.assetLegacyRows.Load(),
		AssetV2Rows:             p.assetV2Rows.Load(),
		AssetBalanceRows:        p.assetBalanceRows.Load(),
		AssetPlanFullRows:       p.assetPlanFullRows.Load(),
		StorageLearnedContracts: p.storageLearnedContracts.Load(),
		StorageRows:             p.storageRows.Load(),
		StoragePresent:          p.storagePresent.Load(),
		StorageMissing:          p.storageMissing.Load(),
		StorageCappedAttempts:   p.storageCappedAttempts.Load(),
		StorageLayoutSkipped:    p.storageLayoutSkipped.Load(),
		StorageFilterSkipped:    p.storageFilterSkipped.Load(),
	}
}

// NeedsStorageObservation reports whether canonical execution should sample
// ContractStorage slot reads for (contract, generation, selector).
func (p *StateReadAhead) NeedsStorageObservation(contract tcommon.Address, generation uint64, selector [4]byte) bool {
	if p == nil {
		return false
	}
	return p.slotLearner.needsObservation(contract, generation, selector)
}

// ObserveContractSlots records observed ContractStorage slots from a successful
// standard-ABI TriggerSmartContract transaction so future blocks can prefetch them.
func (p *StateReadAhead) ObserveContractSlots(contract tcommon.Address, generation uint64, selector [4]byte, caller20, arg0, arg1 [20]byte, observed []tcommon.Hash) {
	if p == nil {
		return
	}
	if p.slotLearner.observe(contract, generation, selector, caller20, arg0, arg1, observed) {
		p.storageLearnedContracts.Add(1)
		stateReadAheadStorageLearnedCounter.Inc(1)
	}
}

// ObserveContractSlotWords records observed ContractStorage slots from a
// successful TriggerSmartContract transaction against its full 32-byte calldata
// argument words so future blocks can prefetch single/nested mapping and struct slots.
func (p *StateReadAhead) ObserveContractSlotWords(contract tcommon.Address, generation uint64, call TriggerStorageCallWords, observed []tcommon.Hash) {
	if p == nil {
		return
	}
	if p.slotLearner.observeWords(contract, generation, call, observed) {
		p.storageLearnedContracts.Add(1)
		stateReadAheadStorageLearnedCounter.Inc(1)
	}
}

func (p *StateReadAhead) blockAlreadyPassed(blockNumber uint64) bool {
	applying := p.applyingBlock.Load()
	return applying > 0 && blockNumber < applying
}

func (p *StateReadAhead) worker() {
	defer p.workersWG.Done()
	var scratch stateReadAheadWorkerScratch
	for job := range p.work {
		p.releaseBytes(job.bytes)
		if job.epoch != p.epoch.Load() || p.blockAlreadyPassed(job.block.Number()) {
			p.stale.Add(1)
			stateReadAheadStaleCounter.Inc(1)
			p.pendingWG.Done()
			continue
		}
		if p.warmBlockWithScratch(job, &scratch) {
			if job.epoch != p.epoch.Load() {
				p.stale.Add(1)
				stateReadAheadStaleCounter.Inc(1)
				p.pendingWG.Done()
				continue
			}
			p.processed.Add(1)
			stateReadAheadProcessedCounter.Inc(1)
			if job.block.Number() <= p.applyingBlock.Load() {
				p.completedAfterApply.Add(1)
				stateReadAheadAfterApplyCounter.Inc(1)
			} else {
				p.completedBeforeApply.Add(1)
				stateReadAheadBeforeApplyCounter.Inc(1)
			}
		} else {
			p.stale.Add(1)
			stateReadAheadStaleCounter.Inc(1)
		}
		p.pendingWG.Done()
	}
}

type stateReadAheadTarget struct {
	address            tcommon.Address
	contract           bool
	owner              bool
	delegationReceiver bool
	rewardVotes        bool
	mayCreate          bool
	needsResourceAux   bool
	needsBandwidthV1   bool
	needsBandwidthV2   bool
	needsEnergyV2      bool
	permMask           uint8
	permInlineLen      uint8
	permInline         [4]int32
	extraPermissions   []int32
}

func (t *stateReadAheadTarget) addPermission(id int32) {
	if id >= 0 && id < 8 {
		bit := uint8(1) << uint(id)
		if t.permMask&bit != 0 {
			return
		}
		t.permMask |= bit
	} else {
		for i := uint8(0); i < t.permInlineLen; i++ {
			if t.permInline[i] == id {
				return
			}
		}
		for _, existing := range t.extraPermissions {
			if existing == id {
				return
			}
		}
	}
	if int(t.permInlineLen) < len(t.permInline) {
		t.permInline[t.permInlineLen] = id
		t.permInlineLen++
		return
	}
	t.extraPermissions = append(t.extraPermissions, id)
}

func (t *stateReadAheadTarget) hasPermissions() bool {
	return t.permInlineLen > 0
}

func (t *stateReadAheadTarget) forEachPermission(fn func(int32)) {
	for i := uint8(0); i < t.permInlineLen; i++ {
		fn(t.permInline[i])
	}
	for _, id := range t.extraPermissions {
		fn(id)
	}
}

const (
	stateReadAheadScratchMaxMapEntries = 4096
	stateReadAheadScratchMaxSliceCap   = 2048
)

type stateReadAheadStorageProbeMeta struct {
	key   contractGenKey
	isOpt bool
	track bool
}

// stateReadAheadWorkerScratch holds per-worker reusable collections for
// StateReadAhead.warmBlockWithScratch. Each worker goroutine owns a private
// instance, eliminating per-block map/slice allocations without locking.
type stateReadAheadWorkerScratch struct {
	index             map[tcommon.Address]int
	targets           []stateReadAheadTarget
	assetTransfers    []stateReadAheadTransferAsset
	vmTokens          []stateReadAheadVMToken
	delegations       []stateReadAheadDelegation
	legacyDelegations []stateReadAheadDelegation
	rewardOwners      []stateReadAheadRewardOwner
	storageTriggers   []stateReadAheadStorageTrigger
	voteTargets       []tcommon.Address
	voteTargetSeen    map[tcommon.Address]struct{}

	assetAccounts    map[tcommon.Address]struct{}
	byID             map[int]int
	generations      map[tcommon.Address]uint64
	metaIDs          map[int]tcommon.Address
	assetMetaIDs     map[int]int64
	seenDelegations  map[[tcommon.AddressLength * 2]byte]struct{}
	seenPairs        map[[tcommon.AddressLength * 2]byte]struct{}
	seenAccounts     map[tcommon.Address]struct{}
	seenReward       map[tcommon.Address]bool
	seenPendingVotes map[tcommon.Address]struct{}
	seenKV           map[stateReadAheadKVTarget]struct{}
	storageProbeMeta []stateReadAheadStorageProbeMeta
	storageProbeHits map[contractGenKey]storageLayoutProbeStats
}

func (s *stateReadAheadWorkerScratch) resetTargets() {
	s.index = resetMapForReuse(s.index, stateReadAheadScratchMaxMapEntries)
	s.targets = resetSliceForReuse(s.targets, stateReadAheadScratchMaxSliceCap)
	s.assetTransfers = resetSliceForReuse(s.assetTransfers, stateReadAheadScratchMaxSliceCap)
	s.vmTokens = resetSliceForReuse(s.vmTokens, stateReadAheadScratchMaxSliceCap)
	s.delegations = resetSliceForReuse(s.delegations, stateReadAheadScratchMaxSliceCap)
	s.legacyDelegations = resetSliceForReuse(s.legacyDelegations, stateReadAheadScratchMaxSliceCap)
	s.rewardOwners = resetSliceForReuse(s.rewardOwners, stateReadAheadScratchMaxSliceCap)
	s.storageTriggers = resetSliceForReuse(s.storageTriggers, stateReadAheadScratchMaxSliceCap)
	s.voteTargets = resetSliceForReuse(s.voteTargets, stateReadAheadScratchMaxSliceCap)
	s.voteTargetSeen = resetMapForReuse(s.voteTargetSeen, stateReadAheadScratchMaxMapEntries)
}

func (s *stateReadAheadWorkerScratch) reset() {
	s.resetTargets()
	s.assetAccounts = resetMapForReuse(s.assetAccounts, stateReadAheadScratchMaxMapEntries)
	s.byID = resetMapForReuse(s.byID, stateReadAheadScratchMaxMapEntries)
	s.generations = resetMapForReuse(s.generations, stateReadAheadScratchMaxMapEntries)
	s.metaIDs = resetMapForReuse(s.metaIDs, stateReadAheadScratchMaxMapEntries)
	s.assetMetaIDs = resetMapForReuse(s.assetMetaIDs, stateReadAheadScratchMaxMapEntries)
	s.seenDelegations = resetMapForReuse(s.seenDelegations, stateReadAheadScratchMaxMapEntries)
	s.seenPairs = resetMapForReuse(s.seenPairs, stateReadAheadScratchMaxMapEntries)
	s.seenAccounts = resetMapForReuse(s.seenAccounts, stateReadAheadScratchMaxMapEntries)
	s.seenReward = resetMapForReuse(s.seenReward, stateReadAheadScratchMaxMapEntries)
	s.seenPendingVotes = resetMapForReuse(s.seenPendingVotes, stateReadAheadScratchMaxMapEntries)
	s.seenKV = resetMapForReuse(s.seenKV, stateReadAheadScratchMaxMapEntries)
	s.storageProbeMeta = resetSliceForReuse(s.storageProbeMeta, maxStoragePrefetchRows)
	s.storageProbeHits = resetMapForReuse(s.storageProbeHits, stateReadAheadScratchMaxMapEntries)
}

type stateReadAheadRewardOwner struct {
	owner            tcommon.Address
	withVotes        bool
	withPendingVotes bool
}

type stateReadAheadTransferAsset struct {
	owner     tcommon.Address
	to        tcommon.Address
	assetName []byte
}

type stateReadAheadVMToken struct {
	owner       tcommon.Address
	contract    tcommon.Address
	hasContract bool
	tokenID     int64
}

type stateReadAheadDelegation struct {
	owner    tcommon.Address
	receiver tcommon.Address
}

type stateReadAheadPlanTargets struct {
	targets           []stateReadAheadTarget
	assetTransfers    []stateReadAheadTransferAsset
	vmTokens          []stateReadAheadVMToken
	delegations       []stateReadAheadDelegation
	legacyDelegations []stateReadAheadDelegation
	rewardOwners      []stateReadAheadRewardOwner
	storageTriggers   []stateReadAheadStorageTrigger
	hasUpdateAsset    bool
}

type stateReadAheadKVTarget struct {
	address    tcommon.Address
	generation uint64
	domain     kvdomains.KVDomain
	key        string
}

type stateReadAheadStorageTrigger struct {
	contract tcommon.Address
	call     TriggerStorageCallWords
}

func (p *StateReadAhead) warmBlock(job stateReadAheadJob) bool {
	var scratch stateReadAheadWorkerScratch
	return p.warmBlockWithScratch(job, &scratch)
}

func (p *StateReadAhead) warmBlockWithScratch(job stateReadAheadJob, scratch *stateReadAheadWorkerScratch) bool {
	if scratch == nil {
		scratch = &stateReadAheadWorkerScratch{}
	}
	defer scratch.reset()

	plan := stateReadAheadTargetsInto(scratch, job.block)
	layoutCacheEpoch := p.layoutCache.currentEpoch()
	assetFreeNetEpoch := p.assetFreeNet.currentEpoch()
	allowStakeV2 := p.allowStakeV2 == nil || p.allowStakeV2()
	targets := plan.targets
	assetTransfers := plan.assetTransfers
	vmTokens := plan.vmTokens
	delegations := plan.delegations
	legacyDelegations := plan.legacyDelegations
	rewardOwners := plan.rewardOwners
	storageTriggers := plan.storageTriggers
	var assetAccounts map[tcommon.Address]struct{}
	if len(assetTransfers) > 0 || len(vmTokens) > 0 {
		if scratch.assetAccounts == nil {
			assetAccountsCap := min(len(assetTransfers)*2+len(vmTokens)*2+1, stateReadAheadScratchMaxMapEntries)
			scratch.assetAccounts = make(map[tcommon.Address]struct{}, assetAccountsCap)
		}
		assetAccounts = scratch.assetAccounts
		assetAccounts[tcommon.SystemAccountAddress] = struct{}{}
		for _, transfer := range assetTransfers {
			assetAccounts[transfer.owner] = struct{}{}
			assetAccounts[transfer.to] = struct{}{}
		}
		for _, vt := range vmTokens {
			assetAccounts[vt.owner] = struct{}{}
			if vt.hasContract {
				assetAccounts[vt.contract] = struct{}{}
			}
		}
	}
	delegationSystem := len(delegations) > 0 || len(legacyDelegations) > 0
	rewardSystem := len(rewardOwners) > 0
	// Stage one resolves account generations. Stage two groups all predictable
	// subrows into a deduplicated physical read plan. Hints may observe an old
	// generation, but canonical access still reopens the current envelope.
	accounts := rawdb.AcquireStatePrefetchPlan(maxStateReadAheadPlanRows)
	defer accounts.Release()
	targetMapCap := min(len(targets), stateReadAheadScratchMaxMapEntries)
	if scratch.byID == nil {
		scratch.byID = make(map[int]int, targetMapCap)
	}
	byID := scratch.byID
	for idx := range targets {
		if id := accounts.AddAccount(targets[idx].address); id >= 0 {
			byID[id] = idx
		}
	}
	if scratch.generations == nil {
		scratch.generations = make(map[tcommon.Address]uint64, targetMapCap)
	}
	generations := scratch.generations
	rows := rawdb.AcquireStatePrefetchPlan(maxStateReadAheadPlanRows)
	defer rows.Release()
	var metaIDs map[int]tcommon.Address
	var assetMetaIDs map[int]int64
	stale := errors.New("state read-ahead epoch changed")
	err := accounts.Execute(p.db, func(id int, encoded []byte, ok bool, err error) error {
		if job.epoch != p.epoch.Load() || p.blockAlreadyPassed(job.block.Number()) {
			return stale
		}
		p.recordRow(ok, err)
		targetIdx, hasTarget := byID[id]
		if !hasTarget {
			return nil
		}
		target := &targets[targetIdx]
		if err != nil {
			return nil
		}
		if !ok {
			if target.mayCreate {
				rows.AddKVGeneration(target.address)
			}
			return nil
		}
		_, assetAccount := assetAccounts[target.address]
		isDelegationSystem := delegationSystem && target.address == tcommon.SystemAccountAddress
		isRewardSystem := rewardSystem && target.address == tcommon.SystemAccountAddress
		if !target.contract && !target.owner && !target.delegationReceiver && !target.rewardVotes && !target.hasPermissions() && !assetAccount && !isDelegationSystem && !isRewardSystem {
			return nil
		}
		envelope, err := splitStateAccountV3(encoded)
		if err != nil {
			p.recordError()
			return nil
		}
		generation := envelope.accountKVGeneration
		generations[target.address] = generation
		target.forEachPermission(func(permission int32) {
			var key []byte
			switch permission {
			case 0:
				key = accountOwnerPermissionKey
			case 1:
				key = accountWitnessPermissionKey
			default:
				if permission < 2 {
					return
				}
				key = accountActivePermissionKey(permission)
			}
			rows.AddKV(target.address, generation, kvdomains.AccountPermissionAux, key)
		})
		if target.owner || target.delegationReceiver {
			if target.needsResourceAux {
				rows.AddKV(target.address, generation, kvdomains.AccountResourceAux, accountResourceKey)
			}
			if target.needsBandwidthV1 {
				rows.AddKV(target.address, generation, kvdomains.AccountFrozenBandwidthAux, accountFrozenBandwidthKey(0))
			}
			if allowStakeV2 && target.needsBandwidthV2 {
				rows.AddKV(target.address, generation, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_BANDWIDTH))
			}
			if allowStakeV2 && target.needsEnergyV2 {
				rows.AddKV(target.address, generation, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_ENERGY))
			}
		}
		if target.contract {
			if metaID := rows.AddKV(target.address, generation, kvdomains.ContractMetadata, contractMetaKVKey); metaID >= 0 {
				if metaIDs == nil {
					if scratch.metaIDs == nil {
						scratch.metaIDs = make(map[int]tcommon.Address, 4)
					}
					metaIDs = scratch.metaIDs
				}
				metaIDs[metaID] = target.address
			}
			rows.AddKV(target.address, generation, kvdomains.ContractRuntimeState, contractStateKVKey)
			rows.AddCode(tcommon.BytesToHash(envelope.codeHash))
		}
		return nil
	})
	if errors.Is(err, stale) {
		return false
	}
	if err != nil {
		p.recordError()
	}
	if sysGen, ok := generations[tcommon.SystemAccountAddress]; ok && len(delegations) > 0 {
		if scratch.seenDelegations == nil {
			scratch.seenDelegations = make(map[[tcommon.AddressLength * 2]byte]struct{}, min(len(delegations), stateReadAheadScratchMaxMapEntries))
		}
		seenDelegations := scratch.seenDelegations
		var delegKeyBuf [64]byte
		for _, d := range delegations {
			var pair [tcommon.AddressLength * 2]byte
			copy(pair[:tcommon.AddressLength], d.owner[:])
			copy(pair[tcommon.AddressLength:], d.receiver[:])
			if _, seen := seenDelegations[pair]; seen {
				continue
			}
			seenDelegations[pair] = struct{}{}
			rows.AddKV(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.AppendDelegatedResourceV2StateKey(delegKeyBuf[:0], d.owner, d.receiver, false))
			rows.AddKV(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.AppendDelegatedResourceV2StateKey(delegKeyBuf[:0], d.owner, d.receiver, true))
			rows.AddKV(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.AppendDrAccountIndexStateKey(delegKeyBuf[:0], rawdb.DrAccIdxV2From, d.owner[:], d.receiver[:]))
			rows.AddKV(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.AppendDrAccountIndexStateKey(delegKeyBuf[:0], rawdb.DrAccIdxV2To, d.receiver[:], d.owner[:]))
		}
	}
	if sysGen, ok := generations[tcommon.SystemAccountAddress]; ok && len(legacyDelegations) > 0 {
		if scratch.seenPairs == nil {
			scratch.seenPairs = make(map[[tcommon.AddressLength * 2]byte]struct{}, min(len(legacyDelegations), stateReadAheadScratchMaxMapEntries))
		}
		if scratch.seenAccounts == nil {
			scratch.seenAccounts = make(map[tcommon.Address]struct{}, min(len(legacyDelegations)*2, stateReadAheadScratchMaxMapEntries))
		}
		seenPairs := scratch.seenPairs
		seenAccounts := scratch.seenAccounts
		for _, d := range legacyDelegations {
			var pair [tcommon.AddressLength * 2]byte
			copy(pair[:tcommon.AddressLength], d.owner[:])
			copy(pair[tcommon.AddressLength:], d.receiver[:])
			if _, seen := seenPairs[pair]; !seen {
				seenPairs[pair] = struct{}{}
				rows.AddKV(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DelegatedResourceStateKey(d.owner, d.receiver))
			}
			if _, seen := seenAccounts[d.owner]; !seen {
				seenAccounts[d.owner] = struct{}{}
				rows.AddKV(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DrAccountIndexLegacyStateKey(d.owner[:]))
			}
			if _, seen := seenAccounts[d.receiver]; !seen {
				seenAccounts[d.receiver] = struct{}{}
				rows.AddKV(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DrAccountIndexLegacyStateKey(d.receiver[:]))
			}
		}
	}
	if sysGen, ok := generations[tcommon.SystemAccountAddress]; ok && len(rewardOwners) > 0 {
		if scratch.seenReward == nil {
			scratch.seenReward = make(map[tcommon.Address]bool, min(len(rewardOwners), stateReadAheadScratchMaxMapEntries))
		}
		if scratch.seenPendingVotes == nil {
			scratch.seenPendingVotes = make(map[tcommon.Address]struct{}, 4)
		}
		seenReward := scratch.seenReward
		seenPendingVotes := scratch.seenPendingVotes
		for _, ro := range rewardOwners {
			if _, exists := seenReward[ro.owner]; !exists {
				rows.AddKV(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemReward, rawdb.BeginCycleStateKey(ro.owner[:]))
				rows.AddKV(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemReward, rawdb.EndCycleStateKey(ro.owner[:]))
			}
			seenReward[ro.owner] = seenReward[ro.owner] || ro.withVotes
			if ro.withPendingVotes {
				if _, seen := seenPendingVotes[ro.owner]; !seen {
					seenPendingVotes[ro.owner] = struct{}{}
					rows.AddKV(tcommon.SystemAccountAddress, sysGen, kvdomains.WitnessVoteState, votesStoreKey(ro.owner))
					rows.AddKV(tcommon.SystemAccountAddress, sysGen, kvdomains.WitnessVoteState, rawdb.VotesIndexMemberStateKey(ro.owner))
				}
			}
		}
		voteOwners := 0
		for _, ro := range rewardOwners {
			if !ro.withVotes || !seenReward[ro.owner] {
				continue
			}
			seenReward[ro.owner] = false
			if voteOwners >= maxWithdrawRewardPrefetchOwners {
				break
			}
			ownerGen, exists := generations[ro.owner]
			if !exists {
				continue
			}
			voteOwners++
			for index := uint32(0); index < uint32(params.MaxVoteNumber); index++ {
				rows.AddKV(ro.owner, ownerGen, kvdomains.AccountVotesAux, accountVoteKey(index))
			}
		}
	}
	// Prioritize the balance rows used by Validate across the whole block before
	// bandwidth, operation time, and metadata rows. Numeric names may mean a
	// literal pre-fork name or a post-fork V2 ID, so retain both balance forms;
	// putting all V2 balances first ensures a dense modern block does not spend
	// its bounded asset-row budget on less useful ancillary or legacy rows.
	if len(assetTransfers) > 0 || len(vmTokens) > 0 {
		if scratch.seenKV == nil {
			seenCapacity := len(assetTransfers)*8 + len(vmTokens)*3
			if seenCapacity > maxTransferAssetPrefetchRows {
				seenCapacity = maxTransferAssetPrefetchRows
			}
			scratch.seenKV = make(map[stateReadAheadKVTarget]struct{}, seenCapacity)
		}
		seenKV := scratch.seenKV
		var cappedAttempts uint64
		var legacyRows, v2Rows, balanceRows, planFullRows uint64
		var numBuf [24]byte
		prefetchKV := func(address tcommon.Address, domain kvdomains.KVDomain, key []byte, v2, balance bool) int {
			generation, ok := generations[address]
			if !ok {
				return -1
			}
			target := stateReadAheadKVTarget{address: address, generation: generation, domain: domain, key: string(key)}
			if _, exists := seenKV[target]; exists {
				return -1
			}
			if len(seenKV) >= maxTransferAssetPrefetchRows {
				// Rejected hints are not retained; repeated rejected keys count
				// again. This keeps the tracking set bounded at the asset-row limit.
				cappedAttempts++
				return -1
			}
			seenKV[target] = struct{}{}
			id := rows.AddKV(address, generation, domain, key)
			if id < 0 {
				planFullRows++
				return -1
			}
			if v2 {
				v2Rows++
			} else {
				legacyRows++
			}
			if balance {
				balanceRows++
			}
			return id
		}
		skipLegacyAsset := p.skipLegacyAssetPrefetch != nil && p.skipLegacyAssetPrefetch()
		for _, transfer := range assetTransfers {
			tokenID, err := strconv.ParseInt(string(transfer.assetName), 10, 64)
			if err != nil {
				continue
			}
			tokenKey := strconv.AppendInt(numBuf[:0], tokenID, 10)
			prefetchKV(transfer.owner, kvdomains.AccountAssetV2, tokenKey, true, true)
			prefetchKV(transfer.to, kvdomains.AccountAssetV2, tokenKey, true, true)
		}
		for _, vt := range vmTokens {
			tokenKey := strconv.AppendInt(numBuf[:0], vt.tokenID, 10)
			prefetchKV(vt.owner, kvdomains.AccountAssetV2, tokenKey, true, true)
			if vt.hasContract {
				prefetchKV(vt.contract, kvdomains.AccountAssetV2, tokenKey, true, true)
			}
			prefetchKV(tcommon.SystemAccountAddress, kvdomains.SystemAsset, assetIDKey(assetV2Tag, vt.tokenID), true, false)
		}
		if !skipLegacyAsset {
			for _, transfer := range assetTransfers {
				prefetchKV(transfer.owner, kvdomains.AccountAsset, transfer.assetName, false, true)
				prefetchKV(transfer.to, kvdomains.AccountAsset, transfer.assetName, false, true)
			}
		}
		for _, transfer := range assetTransfers {
			if !skipLegacyAsset {
				legacyMeta := assetBytesKey(assetLegacyTag, transfer.assetName)
				prefetchKV(tcommon.SystemAccountAddress, kvdomains.SystemAsset, legacyMeta, false, false)
				prefetchKV(tcommon.SystemAccountAddress, kvdomains.SystemAsset, assetBandwidthKey(legacyMeta), false, false)
				prefetchKV(transfer.owner, kvdomains.AccountFreeAssetNetUsage, transfer.assetName, false, false)
				prefetchKV(transfer.owner, kvdomains.AccountAssetOperationTime, transfer.assetName, false, false)
			}

			tokenID, err := strconv.ParseInt(string(transfer.assetName), 10, 64)
			if err != nil {
				continue
			}
			v2Meta := assetIDKey(assetV2Tag, tokenID)
			if id := prefetchKV(tcommon.SystemAccountAddress, kvdomains.SystemAsset, v2Meta, true, false); id >= 0 && !plan.hasUpdateAsset && p.assetFreeNet != nil && !p.assetFreeNet.has(tokenID) {
				if assetMetaIDs == nil {
					if scratch.assetMetaIDs == nil {
						scratch.assetMetaIDs = make(map[int]int64, 4)
					}
					assetMetaIDs = scratch.assetMetaIDs
				}
				assetMetaIDs[id] = tokenID
			}
			prefetchKV(tcommon.SystemAccountAddress, kvdomains.SystemAsset, assetBandwidthKey(v2Meta), true, false)
			// core/bandwidth.go:useAssetAccountNet returns early before reading
			// AccountFreeAssetNetUsageV2 / AccountAssetOperationTimeV2 whenever
			// PublicFreeAssetNetLimit <= 0. Skip both per-sender rows for tokens
			// already observed to have no public free-net budget.
			if plan.hasUpdateAsset || p.assetFreeNet == nil || !p.assetFreeNet.knownNoPublicFreeNet(tokenID) {
				tokenKey := strconv.AppendInt(numBuf[:0], tokenID, 10)
				prefetchKV(transfer.owner, kvdomains.AccountFreeAssetNetUsageV2, tokenKey, true, false)
				prefetchKV(transfer.owner, kvdomains.AccountAssetOperationTimeV2, tokenKey, true, false)
			}
		}
		if cappedAttempts > 0 {
			p.assetCapBlocks.Add(1)
			p.assetCappedAttempts.Add(cappedAttempts)
			stateReadAheadAssetCapBlocksCounter.Inc(1)
			stateReadAheadAssetCappedCounter.Inc(int64(cappedAttempts))
		}
		if legacyRows > 0 {
			p.assetLegacyRows.Add(legacyRows)
			stateReadAheadAssetLegacyCounter.Inc(int64(legacyRows))
		}
		if v2Rows > 0 {
			p.assetV2Rows.Add(v2Rows)
			stateReadAheadAssetV2Counter.Inc(int64(v2Rows))
		}
		if balanceRows > 0 {
			p.assetBalanceRows.Add(balanceRows)
			stateReadAheadAssetBalanceCounter.Inc(int64(balanceRows))
		}
		if planFullRows > 0 {
			p.assetPlanFullRows.Add(planFullRows)
			stateReadAheadAssetPlanFullCounter.Inc(int64(planFullRows))
		}
	}
	err = rows.Execute(p.db, func(id int, value []byte, present bool, err error) error {
		if job.epoch != p.epoch.Load() || p.blockAlreadyPassed(job.block.Number()) {
			return stale
		}
		p.recordRow(present, err)
		if err == nil && present {
			if addr, isMeta := metaIDs[id]; isMeta {
				if gen, hasGen := generations[addr]; hasGen {
					p.layoutCache.setEncodedWithEpoch(addr, gen, value, layoutCacheEpoch)
				}
			} else if tokenID, isAssetMeta := assetMetaIDs[id]; isAssetMeta {
				p.assetFreeNet.setEncoded(tokenID, value, assetFreeNetEpoch)
			}
		}
		return nil
	})
	if errors.Is(err, stale) {
		return false
	}
	if err != nil {
		p.recordError()
	}

	// Stage 2B executes speculative TRC20 storage prefetches only after all
	// deterministic account/permission/resource/asset rows are already warm, and
	// sheds storage work once canonical execution catches up within one block so
	// speculative storage reads never starve foreground permission/resource I/O.
	applying := p.applyingBlock.Load()
	if len(storageTriggers) > 0 && p.slotLearner != nil && p.layoutCache != nil &&
		p.slotLearner.learnedCountFast() > 0 && (applying == 0 || job.block.Number() > applying+1) {
		useOptimized := p.useOptimizedStorage != nil && p.useOptimizedStorage()
		blockNum := job.block.Number()
		storageFilter := rawdb.StorageFilterTrackerFor(p.db)
		if storageFilter != nil && !storageFilter.IsSafeForNegativeReads() {
			storageFilter = nil
		}
		storageRows := rawdb.AcquireStatePrefetchPlan(maxStoragePrefetchRows)
		defer storageRows.Release()
		var (
			storagePlanned       uint64
			storageCapped        uint64
			storageLayoutSkipped uint64
			storageFilterSkipped uint64
		)
		nextStorageID := 0
		if useOptimized && cap(scratch.storageProbeMeta) < maxStoragePrefetchRows {
			scratch.storageProbeMeta = make([]stateReadAheadStorageProbeMeta, 0, maxStoragePrefetchRows)
		}
		probeMeta := scratch.storageProbeMeta[:0]
		var predicted [24]tcommon.Hash
		var optKeyBuf [OptimizedStorageRowKeyLength]byte
		var (
			lastSelKey         slotLearnerKey
			lastTpl            storageSlotTemplate
			lastHasTpl         bool
			lastSelValid       bool
			lastLayoutKey      contractGenKey
			lastLayout         contractStorageLayout
			lastHasLayout      bool
			lastLayValid       bool
			lastProbeLegacy    bool
			lastProbeOpt       bool
			lastProbeBoth      bool
			lastAcctID         tcommon.AccountID
			lastFilterEnrolled bool
		)
		for i := range storageTriggers {
			trig := &storageTriggers[i]
			gen, hasGen := generations[trig.contract]
			if !hasGen {
				continue
			}
			selKey := slotLearnerKey{address: trig.contract, generation: gen, selector: trig.call.Selector}
			var (
				tpl         storageSlotTemplate
				hasTemplate bool
			)
			if lastSelValid && selKey == lastSelKey {
				tpl, hasTemplate = lastTpl, lastHasTpl
			} else {
				tpl, hasTemplate = p.slotLearner.learnedTemplate(trig.contract, gen, trig.call.Selector)
				lastSelKey, lastTpl, lastHasTpl, lastSelValid = selKey, tpl, hasTemplate, true
			}
			if !hasTemplate {
				continue
			}
			layKey := contractGenKey{address: trig.contract, generation: gen}
			var (
				layout    contractStorageLayout
				hasLayout bool
			)
			if lastLayValid && layKey == lastLayoutKey {
				layout, hasLayout = lastLayout, lastHasLayout
			} else {
				layout, hasLayout = p.layoutCache.get(trig.contract, gen)
				lastLayoutKey, lastLayout, lastHasLayout, lastLayValid = layKey, layout, hasLayout, true
				if hasLayout {
					lastProbeLegacy, lastProbeOpt = p.layoutCache.storageProbeKinds(trig.contract, gen, useOptimized, blockNum)
					lastProbeBoth = useOptimized && lastProbeLegacy && lastProbeOpt
					if storageFilter != nil {
						lastAcctID = trig.contract.AccountID()
						lastFilterEnrolled = storageFilter.IsEnrolled(lastAcctID, gen)
					} else {
						lastFilterEnrolled = false
					}
				} else {
					lastProbeLegacy, lastProbeOpt, lastProbeBoth, lastFilterEnrolled = false, false, false, false
				}
			}
			if !hasLayout {
				continue
			}
			if storagePlanned >= maxStoragePrefetchRows {
				storageCapped += countPredictedStorageSlotWords(tpl, &trig.call)
				continue
			}
			slots := appendPredictedStorageSlotWords(predicted[:0], tpl, &trig.call)
			for i, slot := range slots {
				if storagePlanned >= maxStoragePrefetchRows {
					storageCapped += uint64(len(slots) - i)
					break
				}
				if lastProbeLegacy {
					legacyKey := storageRowKeyWithLayout(slot, layout.prefix, layout.hashSlot)
					if lastFilterEnrolled && storageFilter.DefinitelyAbsentInSolidified(lastAcctID, gen, legacyKey[:]) {
						storageFilterSkipped++
					} else if id := storageRows.AddKV(trig.contract, gen, kvdomains.ContractStorage, legacyKey[:]); id == nextStorageID {
						nextStorageID++
						storagePlanned++
						if useOptimized {
							probeMeta = append(probeMeta, stateReadAheadStorageProbeMeta{
								key:   layKey,
								isOpt: false,
								track: lastProbeBoth,
							})
						}
					}
				} else if useOptimized {
					storageLayoutSkipped++
				}
				if lastProbeOpt {
					if storagePlanned >= maxStoragePrefetchRows {
						storageCapped++
						continue
					}
					optKey := appendOptimizedStorageRowKeyWithAddrHash(optKeyBuf[:0], layout.addrHash, slot)
					if lastFilterEnrolled && storageFilter.DefinitelyAbsentInSolidified(lastAcctID, gen, optKey) {
						storageFilterSkipped++
					} else if id := storageRows.AddKV(trig.contract, gen, kvdomains.ContractStorage, optKey); id == nextStorageID {
						nextStorageID++
						storagePlanned++
						probeMeta = append(probeMeta, stateReadAheadStorageProbeMeta{
							key:   layKey,
							isOpt: true,
							track: lastProbeBoth,
						})
					}
				} else if useOptimized {
					storageLayoutSkipped++
				}
			}
		}
		scratch.storageProbeMeta = probeMeta
		if storageLayoutSkipped > 0 {
			p.storageLayoutSkipped.Add(storageLayoutSkipped)
			stateReadAheadStorageLayoutSkippedCounter.Inc(int64(storageLayoutSkipped))
		}
		if storageFilterSkipped > 0 {
			p.storageFilterSkipped.Add(storageFilterSkipped)
			stateReadAheadStorageFilterSkippedCounter.Inc(int64(storageFilterSkipped))
		}
		if storagePlanned > 0 {
			p.storageRows.Add(storagePlanned)
			stateReadAheadStorageRowsCounter.Inc(int64(storagePlanned))
		}
		if storageCapped > 0 {
			p.storageCappedAttempts.Add(storageCapped)
			stateReadAheadStorageCappedCounter.Inc(int64(storageCapped))
		}
		if storagePlanned > 0 {
			var (
				storagePresent uint64
				storageMissing uint64
				blockProbeHits map[contractGenKey]storageLayoutProbeStats
			)
			errStorageBehind := errors.New("state read-ahead storage behind apply")
			err = storageRows.Execute(p.db, func(id int, _ []byte, present bool, err error) error {
				if job.epoch != p.epoch.Load() {
					return stale
				}
				if curApplying := p.applyingBlock.Load(); curApplying > 0 && job.block.Number() <= curApplying {
					return errStorageBehind
				}
				p.recordRow(present, err)
				if err == nil {
					if present {
						storagePresent++
						if id >= 0 && id < len(probeMeta) && probeMeta[id].track {
							if blockProbeHits == nil {
								if scratch.storageProbeHits == nil {
									scratch.storageProbeHits = make(map[contractGenKey]storageLayoutProbeStats, 8)
								}
								blockProbeHits = scratch.storageProbeHits
							}
							meta := probeMeta[id]
							st := blockProbeHits[meta.key]
							if meta.isOpt {
								st.optHits++
							} else {
								st.legacyHits++
							}
							blockProbeHits[meta.key] = st
						}
					} else {
						storageMissing++
					}
				}
				return nil
			})
			// Only feed unbiased, complete dual-probe batches into optStats;
			// partial aborts (errStorageBehind/stale) can skew sorted 32B vs 48B
			// row counts.
			if err == nil && len(blockProbeHits) > 0 {
				p.layoutCache.recordStorageProbeHitsWithEpoch(blockProbeHits, layoutCacheEpoch)
			}
			if storagePresent > 0 {
				p.storagePresent.Add(storagePresent)
				stateReadAheadStoragePresentCounter.Inc(int64(storagePresent))
			}
			if storageMissing > 0 {
				p.storageMissing.Add(storageMissing)
				stateReadAheadStorageMissingCounter.Inc(int64(storageMissing))
			}
			if errors.Is(err, stale) {
				return false
			}
			if err != nil && !errors.Is(err, errStorageBehind) {
				p.recordError()
			}
		}
	}
	return job.epoch == p.epoch.Load()
}

func (p *StateReadAhead) recordRow(present bool, err error) {
	p.rows.Add(1)
	stateReadAheadRowsCounter.Inc(1)
	if err != nil {
		p.recordError()
		return
	}
	if present {
		p.present.Add(1)
		stateReadAheadPresentCounter.Inc(1)
		return
	}
	p.missing.Add(1)
	stateReadAheadMissingCounter.Inc(1)
}

func (p *StateReadAhead) recordError() {
	p.errors.Add(1)
	stateReadAheadErrorsCounter.Inc(1)
}

func stateReadAheadTargets(block *types.Block) stateReadAheadPlanTargets {
	var scratch stateReadAheadWorkerScratch
	return stateReadAheadTargetsInto(&scratch, block)
}

func stateReadAheadTargetsInto(scratch *stateReadAheadWorkerScratch, block *types.Block) stateReadAheadPlanTargets {
	if block == nil {
		return stateReadAheadPlanTargets{}
	}
	return stateReadAheadTargetsForTxsInto(scratch, block.WitnessAddress(), block.Transactions())
}

func stateReadAheadTargetsForTxs(witness tcommon.Address, transactions []*types.Transaction) stateReadAheadPlanTargets {
	var scratch stateReadAheadWorkerScratch
	return stateReadAheadTargetsForTxsInto(&scratch, witness, transactions)
}

func stateReadAheadTargetsForTxsInto(scratch *stateReadAheadWorkerScratch, witness tcommon.Address, transactions []*types.Transaction) stateReadAheadPlanTargets {
	if scratch == nil {
		scratch = &stateReadAheadWorkerScratch{}
	}
	scratch.resetTargets()
	if scratch.index == nil {
		scratch.index = make(map[tcommon.Address]int, min(len(transactions)*2+1, stateReadAheadScratchMaxMapEntries))
	}
	index := scratch.index
	if cap(scratch.targets) == 0 {
		scratch.targets = make([]stateReadAheadTarget, 0, min(len(transactions)*2+1, stateReadAheadScratchMaxSliceCap))
	}
	targets := scratch.targets[:0]
	assetTransfers := scratch.assetTransfers[:0]
	vmTokens := scratch.vmTokens[:0]
	delegations := scratch.delegations[:0]
	legacyDelegations := scratch.legacyDelegations[:0]
	rewardOwners := scratch.rewardOwners[:0]
	storageTriggers := scratch.storageTriggers[:0]
	var hasUpdateAsset bool
	voteTargets := scratch.voteTargets[:0]
	voteTargetSeen := scratch.voteTargetSeen
	add := func(raw []byte, contract bool) int {
		if len(raw) != tcommon.AddressLength {
			return -1
		}
		address := tcommon.BytesToAddress(raw)
		if !address.ValidPrefix() {
			return -1
		}
		if i, ok := index[address]; ok {
			targets[i].contract = targets[i].contract || contract
			return i
		}
		idx := len(targets)
		index[address] = idx
		targets = append(targets, stateReadAheadTarget{address: address, contract: contract})
		return idx
	}
	addVoteTarget := func(raw []byte) {
		if len(voteTargets) >= maxVoteTargetPrefetchAccounts || len(raw) != tcommon.AddressLength {
			return
		}
		address := tcommon.BytesToAddress(raw)
		if !address.ValidPrefix() {
			return
		}
		if voteTargetSeen == nil {
			voteTargetSeen = make(map[tcommon.Address]struct{}, 16)
			scratch.voteTargetSeen = voteTargetSeen
		}
		if _, seen := voteTargetSeen[address]; seen {
			return
		}
		voteTargetSeen[address] = struct{}{}
		voteTargets = append(voteTargets, address)
	}
	addRewardOwner := func(raw []byte, withVotes, withPendingVotes bool) {
		if len(raw) != tcommon.AddressLength {
			return
		}
		owner := tcommon.BytesToAddress(raw)
		if !owner.ValidPrefix() {
			return
		}
		rewardOwners = append(rewardOwners, stateReadAheadRewardOwner{owner: owner, withVotes: withVotes, withPendingVotes: withPendingVotes})
		if withVotes {
			if idx := add(owner[:], false); idx >= 0 {
				targets[idx].rewardVotes = true
			}
		}
		add(tcommon.SystemAccountAddress[:], false)
	}
	recordLegacyDelegation := func(ownerRaw, receiverRaw []byte, resource corepb.ResourceCode) {
		if resource == corepb.ResourceCode_TRON_POWER {
			return
		}
		if len(ownerRaw) != tcommon.AddressLength || len(receiverRaw) != tcommon.AddressLength {
			return
		}
		owner := tcommon.BytesToAddress(ownerRaw)
		receiver := tcommon.BytesToAddress(receiverRaw)
		if !owner.ValidPrefix() || !receiver.ValidPrefix() || owner == receiver {
			return
		}
		// Only V1 ENERGY delegation reads/writes receiver's AccountResourceAux;
		// BANDWIDTH delegation mutates only the compact account envelope scalar,
		// and neither path reads receiver's AccountFrozenBandwidthAux(0).
		if resource == corepb.ResourceCode_ENERGY {
			if ri := add(receiver[:], false); ri >= 0 {
				targets[ri].delegationReceiver = true
				targets[ri].needsResourceAux = true
			}
		}
		legacyDelegations = append(legacyDelegations, stateReadAheadDelegation{owner: owner, receiver: receiver})
		add(tcommon.SystemAccountAddress[:], false)
	}

	if i := add(witness[:], false); i >= 0 {
		targets[i].addPermission(1)
	}
	recordDelegation := func(ownerRaw, receiverRaw []byte, resource corepb.ResourceCode) {
		if len(ownerRaw) != tcommon.AddressLength || len(receiverRaw) != tcommon.AddressLength {
			return
		}
		owner := tcommon.BytesToAddress(ownerRaw)
		receiver := tcommon.BytesToAddress(receiverRaw)
		if !owner.ValidPrefix() || !receiver.ValidPrefix() {
			return
		}
		if oi := add(owner[:], false); oi >= 0 {
			switch resource {
			case corepb.ResourceCode_ENERGY:
				targets[oi].needsResourceAux = true
				targets[oi].needsEnergyV2 = true
			default:
				targets[oi].needsBandwidthV2 = true
			}
		}
		if ri := add(receiver[:], false); ri >= 0 {
			targets[ri].delegationReceiver = true
			switch resource {
			case corepb.ResourceCode_ENERGY:
				targets[ri].needsResourceAux = true
				targets[ri].needsEnergyV2 = true
			default:
				targets[ri].needsBandwidthV1 = true
				targets[ri].needsBandwidthV2 = true
			}
		}
		delegations = append(delegations, stateReadAheadDelegation{owner: owner, receiver: receiver})
		add(tcommon.SystemAccountAddress[:], false)
	}
	for _, tx := range transactions {
		message, err := tx.DecodedContract()
		if err != nil || message == nil {
			continue
		}
		ownerIdx := -1
		if owner, _, err := tx.ContractOwnerAddress(); err == nil {
			ownerIdx = add(owner, false)
			if ownerIdx >= 0 {
				targets[ownerIdx].owner = true
				targets[ownerIdx].needsBandwidthV1 = true
				targets[ownerIdx].needsBandwidthV2 = true
				targets[ownerIdx].addPermission(tx.Contract().GetPermissionId())
			}
		}
		if value, ok := message.(interface{ GetToAddress() []byte }); ok {
			add(value.GetToAddress(), false)
		}
		if value, ok := message.(interface{ GetContractAddress() []byte }); ok {
			add(value.GetContractAddress(), true)
		}
		if value, ok := message.(interface{ GetReceiverAddress() []byte }); ok {
			add(value.GetReceiverAddress(), false)
		}
		if value, ok := message.(interface{ GetAccountAddress() []byte }); ok {
			add(value.GetAccountAddress(), false)
		}
		if value, ok := message.(interface{ GetTransparentFromAddress() []byte }); ok {
			add(value.GetTransparentFromAddress(), false)
		}
		if value, ok := message.(interface{ GetTransparentToAddress() []byte }); ok {
			add(value.GetTransparentToAddress(), false)
		}
		switch c := message.(type) {
		case *contractpb.TransferContract:
			if toIdx := add(c.ToAddress, false); toIdx >= 0 {
				targets[toIdx].mayCreate = true
			}
		case *contractpb.AccountCreateContract:
			if idx := add(c.AccountAddress, false); idx >= 0 {
				targets[idx].mayCreate = true
			}
		case *contractpb.ShieldedTransferContract:
			if toIdx := add(c.TransparentToAddress, false); toIdx >= 0 {
				targets[toIdx].mayCreate = true
			}
		case *contractpb.CreateSmartContract:
			if ownerIdx >= 0 {
				targets[ownerIdx].needsResourceAux = true
				targets[ownerIdx].needsEnergyV2 = true
			}
			if c.CallTokenValue > 0 && c.TokenId > 0 && len(c.OwnerAddress) == tcommon.AddressLength {
				owner := tcommon.BytesToAddress(c.OwnerAddress)
				if owner.ValidPrefix() {
					vmTokens = append(vmTokens, stateReadAheadVMToken{owner: owner, tokenID: c.TokenId})
					add(tcommon.SystemAccountAddress[:], false)
				}
			}
		case *contractpb.TriggerSmartContract:
			if ownerIdx >= 0 {
				targets[ownerIdx].needsResourceAux = true
				targets[ownerIdx].needsEnergyV2 = true
			}
			if len(c.ContractAddress) == tcommon.AddressLength {
				contractAddr := tcommon.BytesToAddress(c.ContractAddress)
				if contractAddr.ValidPrefix() {
					if c.CallTokenValue > 0 && c.TokenId > 0 && len(c.OwnerAddress) == tcommon.AddressLength {
						owner := tcommon.BytesToAddress(c.OwnerAddress)
						if owner.ValidPrefix() {
							vmTokens = append(vmTokens, stateReadAheadVMToken{
								owner:       owner,
								contract:    contractAddr,
								hasContract: true,
								tokenID:     c.TokenId,
							})
							add(tcommon.SystemAccountAddress[:], false)
						}
					}
					if callWords, ok := ExtractTriggerStorageWords(c.OwnerAddress, c.Data); ok {
						storageTriggers = append(storageTriggers, stateReadAheadStorageTrigger{
							contract: contractAddr,
							call:     callWords,
						})
					}
				}
			}
		case *contractpb.FreezeBalanceContract:
			if ownerIdx >= 0 {
				targets[ownerIdx].needsResourceAux = true
			}
			if len(c.ReceiverAddress) > 0 {
				recordLegacyDelegation(c.GetOwnerAddress(), c.GetReceiverAddress(), c.GetResource())
			}
		case *contractpb.UnfreezeBalanceContract:
			if ownerIdx >= 0 {
				targets[ownerIdx].needsResourceAux = true
			}
			addRewardOwner(c.GetOwnerAddress(), true, false)
			if len(c.ReceiverAddress) > 0 {
				recordLegacyDelegation(c.GetOwnerAddress(), c.GetReceiverAddress(), c.GetResource())
			}
		case *contractpb.DelegateResourceContract:
			recordDelegation(c.GetOwnerAddress(), c.GetReceiverAddress(), c.GetResource())
		case *contractpb.UnDelegateResourceContract:
			recordDelegation(c.GetOwnerAddress(), c.GetReceiverAddress(), c.GetResource())
		case *contractpb.WithdrawBalanceContract:
			if ownerIdx >= 0 {
				targets[ownerIdx].needsResourceAux = true
			}
			addRewardOwner(c.GetOwnerAddress(), true, false)
		case *contractpb.VoteWitnessContract:
			if ownerIdx >= 0 {
				targets[ownerIdx].needsResourceAux = true
			}
			addRewardOwner(c.GetOwnerAddress(), true, true)
			for i, vote := range c.Votes {
				if i >= params.MaxVoteNumber {
					break
				}
				if vote != nil {
					addVoteTarget(vote.GetVoteAddress())
				}
			}
		case *contractpb.FreezeBalanceV2Contract:
			if ownerIdx >= 0 {
				targets[ownerIdx].needsResourceAux = true
				if c.GetResource() == corepb.ResourceCode_ENERGY {
					targets[ownerIdx].needsEnergyV2 = true
				}
			}
		case *contractpb.UnfreezeBalanceV2Contract:
			if ownerIdx >= 0 {
				targets[ownerIdx].needsResourceAux = true
				if c.GetResource() == corepb.ResourceCode_ENERGY {
					targets[ownerIdx].needsEnergyV2 = true
				}
			}
			addRewardOwner(c.GetOwnerAddress(), true, false)
		case *contractpb.WithdrawExpireUnfreezeContract, *contractpb.CancelAllUnfreezeV2Contract:
			if ownerIdx >= 0 {
				targets[ownerIdx].needsResourceAux = true
			}
		case *contractpb.UpdateAssetContract:
			hasUpdateAsset = true
		case *contractpb.TransferAssetContract:
			if toIdx := add(c.ToAddress, false); toIdx >= 0 {
				targets[toIdx].mayCreate = true
			}
			if len(c.OwnerAddress) == tcommon.AddressLength && len(c.ToAddress) == tcommon.AddressLength {
				owner := tcommon.BytesToAddress(c.OwnerAddress)
				to := tcommon.BytesToAddress(c.ToAddress)
				if owner.ValidPrefix() && to.ValidPrefix() {
					assetTransfers = append(assetTransfers, stateReadAheadTransferAsset{owner: owner, to: to, assetName: c.AssetName})
					add(tcommon.SystemAccountAddress[:], false)
				}
			}
		}
	}
	// Append bounded VoteWitness target accounts after all primary tx actors so
	// 30-vote fan-out can never crowd out contracts/owners/receivers from Stage 1.
	for _, voteTarget := range voteTargets {
		add(voteTarget[:], false)
	}
	scratch.targets = targets
	scratch.assetTransfers = assetTransfers
	scratch.vmTokens = vmTokens
	scratch.delegations = delegations
	scratch.legacyDelegations = legacyDelegations
	scratch.rewardOwners = rewardOwners
	scratch.storageTriggers = storageTriggers
	scratch.voteTargets = voteTargets
	return stateReadAheadPlanTargets{
		targets:           targets,
		assetTransfers:    assetTransfers,
		vmTokens:          vmTokens,
		delegations:       delegations,
		legacyDelegations: legacyDelegations,
		rewardOwners:      rewardOwners,
		storageTriggers:   storageTriggers,
		hasUpdateAsset:    hasUpdateAsset,
	}
}
