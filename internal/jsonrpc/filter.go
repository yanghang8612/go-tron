package jsonrpc

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

const (
	filterIdleTimeout               = 5 * time.Minute
	filterGCInterval                = 30 * time.Second
	defaultMaxFilters               = 1000
	defaultMaxPendingItemsPerFilter = 10000

	// DefaultMaxFilters is the default maximum number of concurrent poll filters.
	DefaultMaxFilters = defaultMaxFilters
	// DefaultMaxFilterItems is the default maximum buffered items per poll filter.
	DefaultMaxFilterItems = defaultMaxPendingItemsPerFilter
)

type limitExceededRPCError struct {
	message string
}

func (e *limitExceededRPCError) Error() string  { return e.message }
func (e *limitExceededRPCError) ErrorCode() int { return codeRateLimited }

type filterKind int

const (
	filterKindLog   filterKind = iota
	filterKindBlock            // eth_newBlockFilter
)

type filter struct {
	kind          filterKind
	createdEpoch  uint64
	logFilter     *LogFilter // non-nil for filterKindLog
	compiled      *compiledLogFilter
	lastPoll      time.Time
	pendingLogs   []*RPCLog
	pendingHashes []string
	overflowed    bool
	overflowLimit int
}

// FilterManager tracks active eth_newFilter / eth_newBlockFilter subscriptions.
// It subscribes to new blocks from the backend and fans out to registered filters.
type FilterManager struct {
	mu              sync.Mutex
	lifecycleMu     sync.Mutex
	filters         map[string]*filter
	backend         Backend
	subMgr          *SubscriptionManager // optional; notified after poll filters on each block
	logLimits       LogQueryLimits
	maxFilters      int
	maxPendingItems int
	blockCh         chan *types.Block
	eventCh         chan []FilterBlockEvent
	eventOverflow   *atomic.Bool
	dropEpoch       atomic.Uint64
	syncDrainCh     chan chan struct{}
	running         atomic.Bool
	quit            chan struct{}
	wg              sync.WaitGroup
	started         bool
	stopped         bool
}

// NewFilterManager creates a FilterManager backed by the given backend.
func NewFilterManager(backend Backend) *FilterManager {
	return NewFilterManagerWithLimits(backend, DefaultLogQueryLimits())
}

// NewFilterManagerWithLimits creates a FilterManager with explicit log query limits.
func NewFilterManagerWithLimits(backend Backend, limits LogQueryLimits) *FilterManager {
	return &FilterManager{
		filters:         make(map[string]*filter),
		backend:         backend,
		logLimits:       limits.normalized(),
		maxFilters:      defaultMaxFilters,
		maxPendingItems: defaultMaxPendingItemsPerFilter,
		blockCh:         make(chan *types.Block, 64),
		syncDrainCh:     make(chan chan struct{}),
		quit:            make(chan struct{}),
	}
}

// SetLimits configures maximum active filters and maximum buffered pending items
// per filter. Non-positive values keep the existing setting.
func (fm *FilterManager) SetLimits(maxFilters, maxPendingItems int) {
	fm.mu.Lock()
	if maxFilters > 0 {
		fm.maxFilters = maxFilters
	}
	if maxPendingItems > 0 {
		fm.maxPendingItems = maxPendingItems
	}
	fm.mu.Unlock()
}

// FilterEventOverflowBackend is an optional extension of FilterEventBackend
// returning a sticky channel-drop loss indicator when the subscriber falls behind.
type FilterEventOverflowBackend interface {
	FilterEventBackend
	SubscribeFilterEventsWithOverflow(chan<- []FilterBlockEvent, func() bool) *atomic.Bool
}

// Start subscribes to new blocks and begins the GC loop.
// Calling Start after Stop is a no-op.
func (fm *FilterManager) Start() {
	fm.lifecycleMu.Lock()
	defer fm.lifecycleMu.Unlock()
	if fm.started || fm.stopped {
		return
	}
	if backend, ok := fm.backend.(FilterEventOverflowBackend); ok {
		fm.eventCh = make(chan []FilterBlockEvent, 64)
		fm.eventOverflow = backend.SubscribeFilterEventsWithOverflow(fm.eventCh, func() bool {
			_, logs := fm.eventDemand()
			return logs
		})
	} else if backend, ok := fm.backend.(FilterEventBackend); ok {
		fm.eventCh = make(chan []FilterBlockEvent, 64)
		backend.SubscribeFilterEvents(fm.eventCh, func() bool {
			_, logs := fm.eventDemand()
			return logs
		})
	} else {
		fm.backend.SubscribeBlocks(fm.blockCh)
	}
	fm.wg.Add(1)
	fm.started = true
	fm.running.Store(true)
	go fm.run()
}

// Stop unsubscribes and waits for the background goroutine to finish.
// It is idempotent and safe to call concurrently or even if Start never ran.
func (fm *FilterManager) Stop() {
	if fm == nil {
		return
	}
	fm.lifecycleMu.Lock()
	defer fm.lifecycleMu.Unlock()
	if fm.stopped {
		return
	}
	fm.stopped = true
	if !fm.started {
		return
	}
	close(fm.quit)
	fm.wg.Wait()
	if backend, ok := fm.backend.(FilterEventBackend); ok {
		backend.UnsubscribeFilterEvents(fm.eventCh)
	} else {
		fm.backend.UnsubscribeBlocks(fm.blockCh)
	}
}

func (fm *FilterManager) run() {
	defer fm.wg.Done()
	defer fm.running.Store(false)
	gc := time.NewTicker(filterGCInterval)
	defer gc.Stop()
	for {
		select {
		case <-fm.quit:
			return
		case ack := <-fm.syncDrainCh:
			fm.latchDroppedEventStream()
			close(ack)
		case block, ok := <-fm.blockCh:
			if ok {
				fm.fanOut(block)
			}
		case batch := <-fm.eventCh:
			if fm.eventOverflow != nil && fm.eventOverflow.Load() {
				fm.latchDroppedEventStream()
				continue
			}
			batchEpoch := fm.dropEpoch.Load()
			for _, event := range batch {
				fm.publishAtEpoch(event, batchEpoch)
			}
		case <-gc.C:
			fm.latchDroppedEventStream()
			fm.gc()
		}
	}
}

func (fm *FilterManager) fanOut(block *types.Block) {
	blockDemand, logDemand := fm.eventDemand()
	if !blockDemand && !logDemand {
		return
	}

	// Receipts are persisted protobuf objects and expensive to read/decode. Only
	// touch them when at least one poll or WebSocket log consumer exists; block
	// filters and newHeads subscriptions need the header alone.
	var logs []*RPCLog
	if logDemand {
		for i, tx := range block.Transactions() {
			info, err := fm.backend.GetTransactionInfo(types.CanonicalJavaTransactionHash(tx))
			if err == nil {
				logs = AppendFilterBlockLogs(logs, block, i, info, false)
			}
		}
	}

	fm.publish(FilterBlockEvent{Block: block, Logs: logs})
}

// AppendFilterBlockLogs formats one transaction's logs in the live filter stream.
func AppendFilterBlockLogs(logs []*RPCLog, block *types.Block, index int, info *corepb.TransactionInfo, removed bool) []*RPCLog {
	if len(info.GetLog()) == 0 {
		return logs
	}
	txHash := hexHash(types.CanonicalJavaTransactionHash(block.Transactions()[index]))
	blockHash := hexHash(types.CanonicalJavaBlockHash(block))
	for _, entry := range info.GetLog() {
		topics := make([]string, len(entry.GetTopics()))
		for i, topic := range entry.GetTopics() {
			topics[i] = hexTopic32(topic)
		}
		logs = append(logs, &RPCLog{
			Address:          hex20(entry.GetAddress()),
			Topics:           topics,
			Data:             hexBytes(entry.GetData()),
			BlockNumber:      hexUint64(block.Number()),
			BlockTimestamp:   hexUint64(uint64(block.Timestamp() / 1000)),
			TransactionHash:  txHash,
			TransactionIndex: hexUint64(uint64(index)),
			BlockHash:        blockHash,
			LogIndex:         hexUint64(uint64(len(logs))),
			Removed:          removed,
		})
	}
	return logs
}

func (fm *FilterManager) publish(event FilterBlockEvent) {
	fm.publishAtEpoch(event, fm.dropEpoch.Load())
}

func (fm *FilterManager) publishAtEpoch(event FilterBlockEvent, epoch uint64) {
	var hashHex string
	if !event.Removed && event.Block != nil {
		hashHex = hexHash(types.CanonicalJavaBlockHash(event.Block))
	}
	fm.mu.Lock()
	maxPending := fm.maxPendingItems
	for _, f := range fm.filters {
		if f.overflowed || f.createdEpoch > epoch {
			continue
		}
		switch f.kind {
		case filterKindBlock:
			if !event.Removed && event.Block != nil {
				if maxPending > 0 && len(f.pendingHashes) >= maxPending {
					f.overflowed = true
					f.overflowLimit = maxPending
					f.pendingHashes = nil
				} else {
					f.pendingHashes = append(f.pendingHashes, hashHex)
				}
			}
		case filterKindLog:
			if len(event.Logs) == 0 {
				continue
			}
			if !f.compiled.matchesBlock(event.Block) {
				continue
			}
			for _, log := range event.Logs {
				if !f.compiled.matchesLog(log) {
					continue
				}
				if maxPending > 0 && len(f.pendingLogs) >= maxPending {
					f.overflowed = true
					f.overflowLimit = maxPending
					f.pendingLogs = nil
					break
				}
				f.pendingLogs = append(f.pendingLogs, log)
			}
		}
	}
	fm.mu.Unlock()

	if fm.subMgr != nil {
		fm.subMgr.notifyAtEpoch(event.Block, event.Logs, event.Removed, epoch)
	}
}

// eventDemand snapshots whether the next block has header and/or log
// consumers. Each map is inspected under its owning mutex. A filter or
// subscription created concurrently after this snapshot is linearized after
// the current block; once creation returns, every later fanOut observes it.
func (fm *FilterManager) eventDemand() (block, logs bool) {
	fm.mu.Lock()
	for _, f := range fm.filters {
		if f.overflowed {
			continue
		}
		switch f.kind {
		case filterKindBlock:
			block = true
		case filterKindLog:
			logs = true
		}
		if block && logs {
			break
		}
	}
	fm.mu.Unlock()

	if fm.subMgr != nil {
		subBlock, subLogs := fm.subMgr.eventDemand()
		block = block || subBlock
		logs = logs || subLogs
	}
	return block, logs
}

func (fm *FilterManager) evictExpiredLocked(now time.Time) {
	for id, f := range fm.filters {
		if now.Sub(f.lastPoll) > filterIdleTimeout {
			delete(fm.filters, id)
		}
	}
}

func (fm *FilterManager) gc() {
	now := time.Now()
	fm.mu.Lock()
	fm.evictExpiredLocked(now)
	fm.mu.Unlock()
}

func generateFilterID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return "0x" + hex.EncodeToString(b), nil
}

// NewLogFilter creates an eth_newFilter subscription.
func (fm *FilterManager) NewLogFilter(lf LogFilter) (string, error) {
	id, err := generateFilterID()
	if err != nil {
		return "", err
	}
	compiled := compileLogFilter(&lf)
	now := time.Now()
	fm.syncUpstreamOverflow()
	fm.mu.Lock()
	for fm.running.Load() && fm.eventOverflow != nil && fm.eventOverflow.Load() {
		fm.mu.Unlock()
		fm.syncUpstreamOverflow()
		fm.mu.Lock()
	}
	dropped, cutoff := fm.latchDroppedEventStreamLocked()
	if fm.maxFilters > 0 && len(fm.filters) >= fm.maxFilters {
		fm.evictExpiredLocked(now)
		if len(fm.filters) >= fm.maxFilters {
			maxF := fm.maxFilters
			fm.mu.Unlock()
			if dropped && fm.subMgr != nil {
				fm.subMgr.closeOnUpstreamOverflow(cutoff)
			}
			return "", &limitExceededRPCError{message: fmt.Sprintf("filter limit reached: max %d active filters", maxF)}
		}
	}
	fm.filters[id] = &filter{
		kind:         filterKindLog,
		createdEpoch: fm.dropEpoch.Load(),
		logFilter:    &lf,
		compiled:     compiled,
		lastPoll:     now,
	}
	fm.mu.Unlock()
	if dropped && fm.subMgr != nil {
		fm.subMgr.closeOnUpstreamOverflow(cutoff)
	}
	return id, nil
}

// NewBlockFilter creates an eth_newBlockFilter subscription.
func (fm *FilterManager) NewBlockFilter() (string, error) {
	id, err := generateFilterID()
	if err != nil {
		return "", err
	}
	now := time.Now()
	fm.syncUpstreamOverflow()
	fm.mu.Lock()
	for fm.running.Load() && fm.eventOverflow != nil && fm.eventOverflow.Load() {
		fm.mu.Unlock()
		fm.syncUpstreamOverflow()
		fm.mu.Lock()
	}
	dropped, cutoff := fm.latchDroppedEventStreamLocked()
	if fm.maxFilters > 0 && len(fm.filters) >= fm.maxFilters {
		fm.evictExpiredLocked(now)
		if len(fm.filters) >= fm.maxFilters {
			maxF := fm.maxFilters
			fm.mu.Unlock()
			if dropped && fm.subMgr != nil {
				fm.subMgr.closeOnUpstreamOverflow(cutoff)
			}
			return "", &limitExceededRPCError{message: fmt.Sprintf("filter limit reached: max %d active filters", maxF)}
		}
	}
	fm.filters[id] = &filter{
		kind:         filterKindBlock,
		createdEpoch: fm.dropEpoch.Load(),
		lastPoll:     now,
	}
	fm.mu.Unlock()
	if dropped && fm.subMgr != nil {
		fm.subMgr.closeOnUpstreamOverflow(cutoff)
	}
	return id, nil
}

func normalizeFilterID(id string) string {
	if len(id) == 34 && strings.EqualFold(id[:2], "0x") {
		id = id[2:]
	}
	if len(id) == 32 {
		return "0x" + strings.ToLower(id)
	}
	return id
}

// UninstallFilter removes a filter. Returns false if not found.
func (fm *FilterManager) UninstallFilter(id string) bool {
	id = normalizeFilterID(id)
	fm.mu.Lock()
	defer fm.mu.Unlock()
	if _, ok := fm.filters[id]; !ok {
		return false
	}
	delete(fm.filters, id)
	return true
}

func (fm *FilterManager) drainBufferedEventStream() {
	if fm.eventCh == nil {
		return
	}
	for {
		select {
		case <-fm.eventCh:
			if fm.eventOverflow != nil && fm.eventOverflow.Swap(false) {
				fm.dropEpoch.Add(1)
			}
		default:
			return
		}
	}
}

func (fm *FilterManager) latchDroppedEventStreamLocked() (bool, uint64) {
	if fm.subMgr != nil {
		fm.subMgr.filterMgr.Store(fm)
	}
	if fm.eventOverflow == nil {
		return false, 0
	}
	var (
		swapped bool
		cutoff  uint64
	)
	if sm := fm.subMgr; sm != nil {
		sm.overflowMu.Lock()
		swapped = fm.eventOverflow.Swap(false)
		if swapped {
			fm.dropEpoch.Add(1)
			fm.drainBufferedEventStream()
			cutoff = sm.nextSubSeq.Load()
		}
		sm.overflowMu.Unlock()
	} else {
		swapped = fm.eventOverflow.Swap(false)
		if swapped {
			fm.dropEpoch.Add(1)
			fm.drainBufferedEventStream()
		}
	}
	if !swapped {
		return false, 0
	}
	limit := fm.maxPendingItems
	for _, f := range fm.filters {
		if f.overflowed {
			continue
		}
		f.overflowed = true
		f.overflowLimit = limit
		f.pendingHashes = nil
		f.pendingLogs = nil
	}
	return true, cutoff
}

func (fm *FilterManager) latchDroppedEventStream() {
	if fm.subMgr != nil {
		fm.subMgr.filterMgr.Store(fm)
	}
	if fm.eventOverflow == nil || !fm.eventOverflow.Load() {
		return
	}
	fm.mu.Lock()
	dropped, cutoff := fm.latchDroppedEventStreamLocked()
	fm.mu.Unlock()
	if dropped && fm.subMgr != nil {
		fm.subMgr.closeOnUpstreamOverflow(cutoff)
	}
}

func (fm *FilterManager) syncUpstreamOverflow() {
	if fm == nil {
		return
	}
	if fm.subMgr != nil {
		fm.subMgr.filterMgr.Store(fm)
	}
	if fm.eventOverflow == nil || !fm.eventOverflow.Load() {
		return
	}
	if fm.running.Load() && fm.syncDrainCh != nil {
		ack := make(chan struct{})
		select {
		case fm.syncDrainCh <- ack:
			select {
			case <-ack:
				return
			case <-fm.quit:
			}
		case <-fm.quit:
		}
	}
	fm.latchDroppedEventStream()
}

// GetFilterChangesChecked returns and clears accumulated changes since last
// poll. If the filter exceeded maxPendingItems, it deletes the filter and
// returns a -32005 overflow error rather than silently truncated data.
func (fm *FilterManager) GetFilterChangesChecked(id string) (interface{}, error) {
	id = normalizeFilterID(id)
	fm.syncUpstreamOverflow()
	fm.mu.Lock()
	for fm.running.Load() && fm.eventOverflow != nil && fm.eventOverflow.Load() {
		fm.mu.Unlock()
		fm.syncUpstreamOverflow()
		fm.mu.Lock()
	}
	dropped, cutoff := fm.latchDroppedEventStreamLocked()
	notifyDrop := func() {
		if dropped && fm.subMgr != nil {
			fm.subMgr.closeOnUpstreamOverflow(cutoff)
		}
	}
	f, ok := fm.filters[id]
	if !ok {
		fm.mu.Unlock()
		notifyDrop()
		return nil, fmt.Errorf("filter not found")
	}
	if f.overflowed {
		limit := f.overflowLimit
		delete(fm.filters, id)
		fm.mu.Unlock()
		notifyDrop()
		return nil, &limitExceededRPCError{
			message: fmt.Sprintf("filter %s exceeded max pending items (%d); recreate filter", id, limit),
		}
	}
	f.lastPoll = time.Now()
	switch f.kind {
	case filterKindBlock:
		hashes := f.pendingHashes
		f.pendingHashes = nil
		fm.mu.Unlock()
		notifyDrop()
		if hashes == nil {
			hashes = []string{}
		}
		return hashes, nil
	case filterKindLog:
		logs := f.pendingLogs
		f.pendingLogs = nil
		fm.mu.Unlock()
		notifyDrop()
		if logs == nil {
			logs = []*RPCLog{}
		}
		return logs, nil
	}
	fm.mu.Unlock()
	notifyDrop()
	return nil, fmt.Errorf("filter not found")
}

// GetFilterChanges returns and clears accumulated changes since last poll.
// Returns (nil, false) if the filter is unknown or overflowed (deleting the
// overflowed filter so callers never observe silently truncated data).
func (fm *FilterManager) GetFilterChanges(id string) (interface{}, bool) {
	res, err := fm.GetFilterChangesChecked(id)
	if err != nil {
		return nil, false
	}
	return res, true
}

// GetFilterLogs returns all current logs matching a log filter (ignores accumulated).
func (fm *FilterManager) GetFilterLogs(id string) ([]*RPCLog, error) {
	return fm.GetFilterLogsContext(context.Background(), id, 0)
}

// GetFilterLogsContext returns all current logs matching a log filter while
// honoring request cancellation and early response-size cutoff.
func (fm *FilterManager) GetFilterLogsContext(ctx context.Context, id string, maxResponseBytes int) ([]*RPCLog, error) {
	id = normalizeFilterID(id)
	fm.mu.Lock()
	f, ok := fm.filters[id]
	if !ok || f.kind != filterKindLog {
		fm.mu.Unlock()
		return nil, fmt.Errorf("filter not found")
	}
	lf := *f.logFilter
	fm.mu.Unlock()

	if err := validateLogBlockRangeWithLimit(lf, fm.backend.BlockNumber(), fm.logLimits.normalized().MaxBlockRange); err != nil {
		return nil, err
	}
	if maxResponseBytes > 0 {
		lf.MaxResponseBytes = maxResponseBytes
	}
	var (
		logs []*RPCLog
		err  error
	)
	if lcb, ok := fm.backend.(LogsContextBackend); ok {
		logs, err = lcb.GetLogsContext(ctx, lf)
	} else {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		logs, err = fm.backend.GetLogs(lf)
	}
	if err != nil {
		return nil, err
	}
	if logs == nil {
		return []*RPCLog{}, nil
	}
	return logs, nil
}

// compiledLogFilter holds pre-formatted address and topic matchers plus block
// bounds so live log delivery performs zero heap allocations per check.
type compiledLogFilter struct {
	hasFromBlock bool
	fromBlock    uint64
	hasToBlock   bool
	toBlock      uint64
	hasBlockHash bool
	blockHash    common.Hash

	addrSlice []string
	addrSet   map[string]struct{}

	topics    [][]string
	topicSets []map[string]struct{}
}

func compileLogFilter(lf *LogFilter) *compiledLogFilter {
	if lf == nil {
		return nil
	}
	cf := &compiledLogFilter{}
	if lf.BlockHash != nil {
		cf.hasBlockHash = true
		cf.blockHash = *lf.BlockHash
	} else {
		if lf.FromBlock != nil {
			cf.hasFromBlock = true
			cf.fromBlock = *lf.FromBlock
		}
		if lf.ToBlock != nil {
			cf.hasToBlock = true
			cf.toBlock = *lf.ToBlock
		}
	}
	if len(lf.Addresses) > 4 {
		cf.addrSet = make(map[string]struct{}, len(lf.Addresses))
		for _, addr := range lf.Addresses {
			cf.addrSet[hex20(addr[:])] = struct{}{}
		}
	} else if len(lf.Addresses) > 0 {
		cf.addrSlice = make([]string, len(lf.Addresses))
		for i, addr := range lf.Addresses {
			cf.addrSlice[i] = hex20(addr[:])
		}
	}
	if len(lf.Topics) > 0 {
		cf.topics = make([][]string, len(lf.Topics))
		for i, req := range lf.Topics {
			if len(req) == 0 {
				continue
			}
			if len(req) > 8 {
				if cf.topicSets == nil {
					cf.topicSets = make([]map[string]struct{}, len(lf.Topics))
				}
				set := make(map[string]struct{}, len(req))
				for _, h := range req {
					set[hexHash(h)] = struct{}{}
				}
				cf.topicSets[i] = set
				// Non-empty sentinel slice not needed because topicSets[i] != nil.
				continue
			}
			slot := make([]string, len(req))
			for j, h := range req {
				slot[j] = hexHash(h)
			}
			cf.topics[i] = slot
		}
	}
	return cf
}

func (cf *compiledLogFilter) matchesBlock(block *types.Block) bool {
	if cf == nil || block == nil {
		return true
	}
	if cf.hasBlockHash {
		return types.CanonicalJavaBlockHash(block) == cf.blockHash
	}
	num := block.Number()
	if cf.hasFromBlock && num < cf.fromBlock {
		return false
	}
	if cf.hasToBlock && num > cf.toBlock {
		return false
	}
	return true
}

func (cf *compiledLogFilter) matchesLog(log *RPCLog) bool {
	if cf == nil {
		return true
	}
	if cf.addrSet != nil {
		if _, ok := cf.addrSet[log.Address]; !ok {
			return false
		}
	} else if len(cf.addrSlice) > 0 {
		found := false
		for _, a := range cf.addrSlice {
			if a == log.Address {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	for i := range cf.topics {
		if i >= len(log.Topics) {
			return false
		}
		var set map[string]struct{}
		if cf.topicSets != nil {
			set = cf.topicSets[i]
		}
		req := cf.topics[i]
		if len(req) == 0 && len(set) == 0 {
			continue
		}
		if set != nil {
			if _, ok := set[log.Topics[i]]; !ok {
				return false
			}
			continue
		}
		matched := false
		for _, h := range req {
			if h == log.Topics[i] {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func matchesLogFilterBlock(block *types.Block, lf *LogFilter) bool {
	if lf == nil || block == nil {
		return true
	}
	if lf.BlockHash != nil {
		return types.CanonicalJavaBlockHash(block) == *lf.BlockHash
	}
	num := block.Number()
	if lf.FromBlock != nil && num < *lf.FromBlock {
		return false
	}
	if lf.ToBlock != nil && num > *lf.ToBlock {
		return false
	}
	return true
}

// matchesLogFilter checks whether a single RPCLog matches a LogFilter.
func matchesLogFilter(log *RPCLog, lf *LogFilter) bool {
	if lf == nil {
		return true
	}
	if len(lf.Addresses) > 0 {
		found := false
		for _, addr := range lf.Addresses {
			if hex20(addr[:]) == log.Address {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	for i, required := range lf.Topics {
		if i >= len(log.Topics) {
			return false
		}
		if len(required) == 0 {
			continue
		}
		matched := false
		for _, h := range required {
			if hexHash(h) == log.Topics[i] {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}
