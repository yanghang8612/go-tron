package net

import (
	"bytes"
	"container/list"
	"crypto/sha256"

	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

const (
	pbftDedupTTL             = 10 * time.Minute
	pbftDedupMaxSize         = 10000
	pbftDedupVariantsPerSlot = 2 // allow at most 2 distinct data payloads per (viewN, dt, srAddr, msgType)
	pbftRawDedupTTL          = 30 * time.Second
	pbftRawDedupMaxSize      = 10000
	pbftCompletedMaxSize     = 1024
	pbftBlockExpiry          = 20 // drop if headNum - viewN > this
	pbftBlockFutureWindow    = 20 // drop if viewN - headNum > this
	maxPbftMsgSize           = 16 << 10
	maxPbftDataSize          = 4 << 10
	pbftGCInterval           = 1 * time.Second
	pbftSMTimeout            = 60 * time.Second
	pbftSRLRetryDelay        = 100 * time.Millisecond
	pbftCacheTTL             = 2 * time.Minute
	pbftCacheMaxSize         = 10000
	pbftAgreeCount           = 19 // 27 * 2/3 + 1
	pbftMaxAgreeCount        = 27
)

type pbftCompletedSlot struct {
	dataHash [32]byte
	epoch    int64
	at       time.Time
}

// pbftCachedMsg holds a PBFT message that arrived out of order.
type pbftCachedMsg struct {
	no       string
	smKey    string
	raw      *corepb.PBFTMessage_Raw
	rawBytes []byte
	sig      []byte
	srAddr   tcommon.Address
	added    time.Time
}

// pbftMsgLRU is an smKey-deduplicated bounded LRU cache indexed by slot `no`
// for O(k) replay. Mirrors java-tron's Guava Cache<String, PbftMessage>
// (PbftMessageHandle.java:44-50) so a single faulty/Byzantine SR can hold at
// most pbftDedupVariantsPerSlot entries per (viewN, dataType) and cannot flood out honest SRs.
type pbftMsgLRU struct {
	maxSize int
	order   *list.List
	bySMKey map[string]*list.Element
	byNo    map[string]map[string]struct{}
}

func newPbftMsgLRU(maxSize int) *pbftMsgLRU {
	return &pbftMsgLRU{
		maxSize: maxSize,
		order:   list.New(),
		bySMKey: make(map[string]*list.Element),
		byNo:    make(map[string]map[string]struct{}),
	}
}

func (c *pbftMsgLRU) put(m pbftCachedMsg) {
	if elem := c.bySMKey[m.smKey]; elem != nil {
		elem.Value = m
		c.order.MoveToBack(elem)
		return
	}
	for c.order.Len() >= c.maxSize {
		front := c.order.Front()
		if front == nil {
			break
		}
		c.removeElem(front)
	}
	elem := c.order.PushBack(m)
	c.bySMKey[m.smKey] = elem
	if c.byNo[m.no] == nil {
		c.byNo[m.no] = make(map[string]struct{})
	}
	c.byNo[m.no][m.smKey] = struct{}{}
}

func (c *pbftMsgLRU) removeElem(elem *list.Element) {
	m := elem.Value.(pbftCachedMsg)
	c.order.Remove(elem)
	delete(c.bySMKey, m.smKey)
	if set := c.byNo[m.no]; set != nil {
		delete(set, m.smKey)
		if len(set) == 0 {
			delete(c.byNo, m.no)
		}
	}
}

func (c *pbftMsgLRU) popByNo(no string) []pbftCachedMsg {
	set := c.byNo[no]
	if len(set) == 0 {
		return nil
	}
	matched := make([]pbftCachedMsg, 0, len(set))
	for sk := range set {
		if elem, ok := c.bySMKey[sk]; ok {
			matched = append(matched, elem.Value.(pbftCachedMsg))
			c.order.Remove(elem)
			delete(c.bySMKey, sk)
		}
	}
	delete(c.byNo, no)
	return matched
}

func (c *pbftMsgLRU) popBySMKey(sk string) []pbftCachedMsg {
	elem, ok := c.bySMKey[sk]
	if !ok {
		return nil
	}
	m := elem.Value.(pbftCachedMsg)
	c.removeElem(elem)
	return []pbftCachedMsg{m}
}

func (c *pbftMsgLRU) evictTTL(now time.Time, ttl time.Duration) {
	for elem := c.order.Front(); elem != nil; {
		next := elem.Next()
		m := elem.Value.(pbftCachedMsg)
		if now.Sub(m.added) >= ttl {
			c.removeElem(elem)
		}
		elem = next
	}
}

func (c *pbftMsgLRU) len() int {
	if c == nil {
		return 0
	}
	return c.order.Len()
}

// PbftHandler processes PBFT_MSG (0x34) messages: verify, dedup, forward,
// and run the local three-phase PBFT state machine for a full node.
type PbftHandler struct {
	mu   sync.Mutex // protects dedup and peer/sync dependencies
	smMu sync.Mutex // protects all state machine maps

	chain         *core.BlockChain
	db            ethdb.KeyValueStore
	server        *p2p.Server
	sync          *SyncService
	producer      atomic.Pointer[PbftProducer] // optional: when set, SR-side PREPARE/COMMIT emit fires in onPrePrepare/onPrepare
	peersFunc     func() []*p2p.Peer
	shared        *pbftChain
	window        atomic.Pointer[pbftWindow]
	emitMu        sync.RWMutex
	slotWitnesses map[string][]tcommon.Address
	emitting      map[string]bool
	retryGen      uint64

	// dedup: global per-message dedup (key = dedupKey including msgType)
	dedup             map[string]time.Time
	dedupSlotVariants map[string]int // (viewN, dt, srAddr, msgType) → distinct data count (capped at pbftDedupVariantsPerSlot)

	// rawDedup: short-TTL pre-ecrecover SHA-256 dedup of raw wire payloads.
	rawDedupMu sync.Mutex
	rawDedup   map[[32]byte]time.Time

	// slotPersistMu serializes generation-bound quorum DB writes against
	// fork-switch / replacement slot supersession per slot without holding
	// smMu across Pebble I/O. Lock order: slotPersistMu[stripe] -> smMu -> mu (leaf).
	slotPersistMu [64]sync.Mutex

	// State machine (protected by smMu):
	preVotes           map[string][]byte            // key = no (viewN_dataType) → data hash/payload
	preEpochs          map[string]int64             // key = no (viewN_dataType) → active proposal epoch
	pareVoteMap        map[string]struct{}          // key = proposal identity + recovered SR
	commitVoteMap      map[string]struct{}          // key = smKey
	agreePare          map[string]int               // key = dataKey
	agreeCommit        map[string]int               // key = dataKey
	dataSignCache      map[string][][]byte          // key = dataKey → collected sigs
	slotSMKeys         map[string][]string          // key = no → smKeys recorded in pareVoteMap/commitVoteMap (O(1) cleanup)
	slotDataKeys       map[string][]string          // key = no → dataKeys recorded in agreePare/agreeCommit/dataSignCache
	pareMsgCache       *pbftMsgLRU                  // PREPARE msgs before PREPREPARE (smKey LRU + TTL)
	commitMsgCache     *pbftMsgLRU                  // COMMIT msgs before PREPARE (smKey LRU + TTL)
	timeOuts           map[string]time.Time         // key = no → first PREPREPARE time
	lastSRLPrePrepare  *corepb.PBFTMessage_Raw      // latest local SRL PREPREPARE for single 60s timeout retry
	srlRetried         map[string]bool              // key = no → already performed 100ms timeout retry (PbftMessageHandle.java:286-295)
	doneMsg            map[string]struct{}          // key = proposal identity with locally sent COMMIT
	slotGen            map[string]uint64            // key = no → monotonic active slot incarnation
	nextSlotGen        uint64                       // monotonic counter for slotGen
	persistingSlots    map[string]uint64            // key = no → slotGen currently persisting off-lock
	persistRetryNeeded map[string]uint64            // key = no → slotGen with concurrent commit needing retry if in-flight persist is retryable
	completedSlots     map[string]pbftCompletedSlot // key = no → recently committed proposal digest

	// Optional test hooks for deterministic concurrency/fault verification.
	testBeforePersist      func(viewN int64)
	testBeforeReplayPre    func(no string)
	testBeforeReplayPrep   func(no string)
	testBeforeSelfDispatch atomic.Pointer[func(no string)]
	testBeforeSelfDedup    atomic.Pointer[func(no string)]
	testAfterSelfDispatch  atomic.Pointer[func(no string)]

	pbftLifecycle

	// pbftActive sticks at true once AllowPbft is solidified (solid >= head).
	pbftActive      atomic.Bool
	agreeCount      atomic.Int32
	sigRecoverCalls atomic.Uint64
}

// SetAgreeNodeCount configures the PBFT signature quorum count (0 → default 19,
// clamped at pbftMaxAgreeCount). Mirrors java-tron node.agreeNodeCount.
func (h *PbftHandler) SetAgreeNodeCount(n int) {
	if h == nil {
		return
	}
	if n <= 0 {
		n = pbftAgreeCount
	} else if n > pbftMaxAgreeCount {
		n = pbftMaxAgreeCount
	}
	h.agreeCount.Store(int32(n))
}

func (h *PbftHandler) agreeNodeCount() int {
	if h == nil {
		return pbftAgreeCount
	}
	if n := int(h.agreeCount.Load()); n > 0 {
		return n
	}
	return pbftAgreeCount
}

// SetProducer wires the SR-side producer; once set, this handler will trigger
// PREPARE / COMMIT emits at the appropriate state-machine transitions.
func (h *PbftHandler) SetProducer(p *PbftProducer) {
	if p != nil {
		p.mu.Lock()
		p.owner = h
		p.mu.Unlock()
	}
	h.producer.Store(p)
}

// SetSyncService is safe during operation. TronHandler's legacy direct
// field assignment is restricted to initial wiring before Start.
func (h *PbftHandler) SetSyncService(ss *SyncService) {
	h.mu.Lock()
	h.sync = ss
	h.mu.Unlock()
	if p := h.producer.Load(); p != nil {
		p.SetSyncService(ss)
	}
}

func (h *PbftHandler) syncing() bool {
	h.mu.Lock()
	ss := h.sync
	h.mu.Unlock()
	return ss != nil && (ss.IsSyncing() || ss.IsPaused())
}

func (h *PbftHandler) SetServer(server *p2p.Server) {
	h.mu.Lock()
	h.server = server
	h.mu.Unlock()
}

// SetPeersFunc configures the peer selector used when forwarding PBFT messages
// (e.g. TronHandler.HandshakedPeers). Falls back to server.Peers() when unset.
func (h *PbftHandler) SetPeersFunc(fn func() []*p2p.Peer) {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.peersFunc = fn
	h.mu.Unlock()
}

func (h *PbftHandler) getPeers() []*p2p.Peer {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	fn, server := h.peersFunc, h.server
	h.mu.Unlock()
	if fn != nil {
		return fn()
	}
	if server != nil {
		return server.Peers()
	}
	return nil
}

// OnBlockApplied generates a local-only BLOCK PREPREPARE when a block applies
// cleanly on this node (matching java-tron PbftManager.blockPrePrepare).
// PREPREPARE is never sent on the wire; if a local SR producer is wired, it
// responds via onPrePrepare by emitting signed PREPARE messages.
func (h *PbftHandler) OnBlockApplied(block *types.Block) {
	h.OnBlockAppliedWithEpoch(block, 0, false)
}

// OnBlockAppliedWithEpoch is the epoch- and switch-aware PBFT block hook wired
// from BlockChain.AddPBFTBlockHook. On a maintenance boundary block (!= #1),
// epoch carries the pre-maintenance next_maintenance_time (matching java-tron
// MaintenanceManager.applyBlock lines 61-82); when isSwitch is true (re-applied
// during switchFork), prior state for the slot is cleared without emitting a
// PREPARE (matching PbftMessageHandle.onPrePrepare lines 108-113).
func (h *PbftHandler) OnBlockAppliedWithEpoch(block *types.Block, epoch int64, isSwitch bool) {
	if h == nil || block == nil || h.chain == nil || !h.enter() {
		return
	}
	defer h.wg.Done()

	if epoch <= 0 && !isSwitch {
		s, ok := readPbftSnapshot(h.chain, h.db)
		if !ok {
			return
		}
		epoch = s.next
		if want, known := s.blockEpoch(block.Number()); known {
			epoch = want
		}
	}
	id := block.ID()
	raw := &corepb.PBFTMessage_Raw{
		MsgType:  corepb.PBFTMessage_PREPREPARE,
		DataType: corepb.PBFTMessage_BLOCK,
		ViewN:    int64(block.Number()),
		Epoch:    epoch,
		Data:     id.Hash[:],
	}
	rawBytes, err := proto.Marshal(raw)
	if err != nil {
		return
	}
	h.onPrePrepare(raw, rawBytes, nil, tcommon.Address{}, isSwitch)
}

// OnMaintenance generates a local-only SRL PREPREPARE at a maintenance boundary
// (matching java-tron PbftManager.srPrePrepare). PREPREPARE stays local; SRs
// respond via onPrePrepare with signed SRL PREPARE messages.
func (h *PbftHandler) OnMaintenance(block *types.Block, newWitnesses []tcommon.Address) {
	h.OnMaintenanceWithEpoch(block, newWitnesses, 0, false)
}

// OnMaintenanceWithEpoch is the epoch- and switch-aware SRL PBFT hook wired
// from BlockChain.AddPBFTMaintenanceHook.
func (h *PbftHandler) OnMaintenanceWithEpoch(block *types.Block, newWitnesses []tcommon.Address, epoch int64, isSwitch bool) {
	if h == nil || block == nil || h.chain == nil || !h.enter() {
		return
	}
	defer h.wg.Done()

	srlBytes := pbftSRLBytes(newWitnesses)
	if epoch <= 0 && isSwitch {
		epoch = h.chain.BufferedDPInt64("next_maintenance_time")
	}
	if epoch <= 0 && !isSwitch {
		s, ok := readPbftSnapshot(h.chain, h.db)
		if !ok {
			return
		}
		epoch = s.next
	}
	raw := &corepb.PBFTMessage_Raw{
		MsgType:  corepb.PBFTMessage_PREPREPARE,
		DataType: corepb.PBFTMessage_SRL,
		ViewN:    epoch,
		Epoch:    epoch,
		Data:     srlBytes,
	}
	rawBytes, err := proto.Marshal(raw)
	if err != nil {
		return
	}
	// Clear rawDedup on maintenance witness rotation so early PREPAREs from
	// newly elected SRs that arrived just before the maintenance block are
	// never suppressed during the 30s rawDedup window.
	h.clearRawDedup()
	h.smMu.Lock()
	if isSwitch || h.lastSRLPrePrepare != nil && (h.lastSRLPrePrepare.Epoch != epoch || !bytes.Equal(h.lastSRLPrePrepare.Data, srlBytes)) {
		h.retryGen++
		h.lastSRLPrePrepare = nil
		clear(h.srlRetried)
	}
	h.smMu.Unlock()
	h.onPrePrepare(raw, rawBytes, nil, tcommon.Address{}, isSwitch)
}

func (h *PbftHandler) clearRawDedup() {
	h.rawDedupMu.Lock()
	clear(h.rawDedup)
	h.rawDedupMu.Unlock()
}

// NewPbftHandler creates a PbftHandler. Call Start() to activate the GC loop.
func NewPbftHandler(chain *core.BlockChain, db ethdb.KeyValueStore, server *p2p.Server, sync *SyncService) *PbftHandler {
	h := &PbftHandler{
		chain:             chain,
		db:                db,
		server:            server,
		sync:              sync,
		dedup:             make(map[string]time.Time),
		dedupSlotVariants: make(map[string]int),
		rawDedup:          make(map[[32]byte]time.Time),
		preVotes:          make(map[string][]byte),
		preEpochs:         make(map[string]int64),
		pareVoteMap:       make(map[string]struct{}),
		commitVoteMap:     make(map[string]struct{}),
		agreePare:         make(map[string]int),
		agreeCommit:       make(map[string]int),
		dataSignCache:     make(map[string][][]byte),
		pareMsgCache:      newPbftMsgLRU(pbftCacheMaxSize),
		commitMsgCache:    newPbftMsgLRU(pbftCacheMaxSize),
		timeOuts:          make(map[string]time.Time),
		srlRetried:        make(map[string]bool),
		doneMsg:           make(map[string]struct{}),
		slotGen:           make(map[string]uint64),
		persistingSlots:   make(map[string]uint64),
		completedSlots:    make(map[string]pbftCompletedSlot),
		pbftLifecycle:     pbftLifecycle{quit: make(chan struct{})},
		shared:            pbftChainFor(chain),
		slotWitnesses:     make(map[string][]tcommon.Address),
		emitting:          make(map[string]bool),
	}
	h.agreeCount.Store(pbftAgreeCount)
	h.SetBlockWindow(pbftBlockExpiry, pbftBlockFutureWindow)
	h.shared.register(h.onRewind)
	return h
}

// Start launches the background GC goroutine. Satisfies node.Lifecycle.
func (h *PbftHandler) Start() error {
	return h.start(h.gcLoop)
}

func (h *PbftHandler) enqueueSelfForSlot(payload []byte, no string, expectedGen uint64, expectedDataHash [32]byte, checkDataHash bool) {
	if h == nil {
		return
	}
	if !h.enter() {
		return
	}
	go func() {
		defer h.wg.Done()
		if hook := h.testBeforeSelfDispatch.Load(); hook != nil && *hook != nil {
			(*hook)(no)
		}
		select {
		case <-h.quit:
			return
		default:
		}
		h.handleSelfPbftMsgForSlot(payload, no, expectedGen, expectedDataHash, checkDataHash)
		if hook := h.testAfterSelfDispatch.Load(); hook != nil && *hook != nil {
			(*hook)(no)
		}
	}()
}

func (h *PbftHandler) isSlotActive(no string, expectedGen uint64, expectedDataHash [32]byte, checkDataHash bool) bool {
	if h == nil || expectedGen == 0 {
		return true
	}
	h.smMu.Lock()
	defer h.smMu.Unlock()
	if h.slotGen[no] != expectedGen {
		return false
	}
	if checkDataHash {
		preData, ok := h.preVotes[no]
		if !ok || sha256.Sum256(preData) != expectedDataHash {
			return false
		}
	}
	return true
}

func (h *PbftHandler) gcLoop() {
	ticker := time.NewTicker(pbftGCInterval)
	defer ticker.Stop()
	for {
		select {
		case <-h.quit:
			return
		case <-ticker.C:
			h.gcDedup()
			h.gcSMTimeout()
		}
	}
}

func (h *PbftHandler) gcDedup() {
	now := time.Now()
	h.mu.Lock()
	for k, expiry := range h.dedup {
		if now.After(expiry) {
			h.deleteDedupEntryLocked(k)
		}
	}
	if len(h.dedup) == 0 {
		clear(h.dedupSlotVariants)
	}
	h.mu.Unlock()

	h.rawDedupMu.Lock()
	for k, expiry := range h.rawDedup {
		if !now.Before(expiry) {
			delete(h.rawDedup, k)
		}
	}
	h.rawDedupMu.Unlock()
}

func (h *PbftHandler) gcSMTimeout() {
	now := time.Now()
	h.emitMu.Lock()
	h.smMu.Lock()
	for no, start := range h.timeOuts {
		if now.Sub(start) <= pbftSMTimeout {
			continue
		}
		if _, ok := h.persistingSlots[no]; ok {
			continue
		}
		raw := h.lastSRLPrePrepare
		if raw != nil && no == pbftNo(raw.ViewN, raw.DataType) && !h.srlRetried[no] {
			// Keep the votes and dedup state. Only rebroadcast our PREPARE
			// for this same incarnation, never recreate a timed-out slot.
			h.srlRetried[no] = true
			h.timeOuts[no] = now
			token, gen, branch := h.retryGen, h.slotGen[no], h.shared.generation.Load()
			h.after(pbftSRLRetryDelay, func() {
				h.smMu.Lock()
				valid := h.retryGen == token && h.lastSRLPrePrepare == raw && h.slotGen[no] == gen && h.shared.generation.Load() == branch
				h.smMu.Unlock()
				if valid {
					h.producer.Load().emitPrepareForSlot(raw, no, gen, sha256.Sum256(raw.Data))
				}
			})
			continue
		}
		h.removeNoLock(no)
	}
	for no, done := range h.completedSlots {
		if now.Sub(done.at) > pbftSMTimeout {
			delete(h.completedSlots, no)
		}
	}
	h.pareMsgCache.evictTTL(now, pbftCacheTTL)
	h.commitMsgCache.evictTTL(now, pbftCacheTTL)
	h.smMu.Unlock()
	h.emitMu.Unlock()
}

func (h *PbftHandler) onRewind(lca uint64, removed []int64) {
	next := h.chain.BufferedDPInt64("next_maintenance_time")
	obsolete := func(no string) bool {
		v, kind, _ := strings.Cut(no, "_")
		num, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return true
		}
		if kind == "BLOCK" {
			return uint64(num) > lca
		}
		return num > next || slices.Contains(removed, num)
	}
	h.smMu.Lock()
	defer h.smMu.Unlock()
	h.retryGen++
	h.lastSRLPrePrepare = nil
	clear(h.srlRetried)
	for no := range h.preVotes {
		if obsolete(no) {
			h.removeNoLock(no)
		}
	}
	for no := range h.completedSlots {
		if obsolete(no) {
			delete(h.completedSlots, no)
		}
	}
	for _, cache := range []*pbftMsgLRU{h.pareMsgCache, h.commitMsgCache} {
		for no := range cache.byNo {
			if obsolete(no) {
				cache.popByNo(no)
			}
		}
	}
	h.mu.Lock()
	clear(h.dedup)
	clear(h.dedupSlotVariants)
	h.mu.Unlock()
	h.clearRawDedup()
}

func pbftSlotVariantKeyFromDedupKey(dk string) string {
	if idx := strings.LastIndexByte(dk, '_'); idx > 0 {
		return dk[:idx]
	}
	return ""
}

func (h *PbftHandler) deleteDedupEntryLocked(dk string) {
	if _, existed := h.dedup[dk]; !existed {
		return
	}
	delete(h.dedup, dk)
	if vk := pbftSlotVariantKeyFromDedupKey(dk); vk != "" {
		if cnt := h.dedupSlotVariants[vk]; cnt <= 1 {
			delete(h.dedupSlotVariants, vk)
		} else {
			h.dedupSlotVariants[vk] = cnt - 1
		}
	}
}

func (h *PbftHandler) evictDedupLocked(now time.Time) {
	if len(h.dedup) < pbftDedupMaxSize {
		return
	}
	for k, expiry := range h.dedup {
		if now.After(expiry) {
			h.deleteDedupEntryLocked(k)
		}
	}
	if len(h.dedup) < pbftDedupMaxSize {
		return
	}
	var oldestKey string
	var oldestExp time.Time
	for k, exp := range h.dedup {
		if oldestKey == "" || exp.Before(oldestExp) {
			oldestKey = k
			oldestExp = exp
		}
	}
	if oldestKey != "" {
		h.deleteDedupEntryLocked(oldestKey)
	}
}

func allowPBFTWithSticky(chain *core.BlockChain, sticky *atomic.Bool) bool {
	if sticky != nil && sticky.Load() {
		return true
	}
	s, ok := readPbftSnapshot(chain, nil)
	return ok && s.active(sticky)
}

func (h *PbftHandler) allowPBFT() bool {
	return allowPBFTWithSticky(h.chain, &h.pbftActive)
}

func (h *PbftHandler) isRawDuplicate(payloadHash [32]byte, now time.Time) bool {
	h.rawDedupMu.Lock()
	defer h.rawDedupMu.Unlock()
	if exp, ok := h.rawDedup[payloadHash]; ok && now.Before(exp) {
		return true
	}
	return false
}

func (h *PbftHandler) recordRawDedup(payloadHash [32]byte, now time.Time) {
	h.rawDedupMu.Lock()
	defer h.rawDedupMu.Unlock()
	if h.rawDedup == nil {
		h.rawDedup = make(map[[32]byte]time.Time)
	}
	if _, exists := h.rawDedup[payloadHash]; !exists && len(h.rawDedup) >= pbftRawDedupMaxSize {
		for k, exp := range h.rawDedup {
			if !now.Before(exp) {
				delete(h.rawDedup, k)
			}
		}
		if len(h.rawDedup) >= pbftRawDedupMaxSize {
			var oldestKey [32]byte
			var oldestExp time.Time
			first := true
			for k, exp := range h.rawDedup {
				if first || exp.Before(oldestExp) {
					oldestKey = k
					oldestExp = exp
					first = false
				}
			}
			if !first {
				delete(h.rawDedup, oldestKey)
			}
		}
	}
	h.rawDedup[payloadHash] = now.Add(pbftRawDedupTTL)
}

// Rsv.fromSignature reads the first 65 bytes. ECKey.signatureToAddress
// accepts both raw and offset headers, including the compressed-key bit.
// Normalize before calling either backend so their header policies agree.
func pbftRecoveryID(v byte) (byte, bool) {
	if v >= 27 && v <= 34 {
		v -= 27
	}
	return v & 3, v <= 7
}

func pbftDigestToAddress(digest, sig []byte) (tcommon.Address, error) {
	if len(sig) < 65 {
		return tcommon.Address{}, fmt.Errorf("short PBFT signature: %d", len(sig))
	}
	norm := [65]byte(sig[:65])
	v, ok := pbftRecoveryID(norm[64])
	if !ok {
		return tcommon.Address{}, fmt.Errorf("invalid PBFT recovery header %d", norm[64])
	}
	norm[64] = v
	return crypto.SigToAddressJavaCompat(digest, norm[:])
}

func pbftSigToAddress(rawDataBytes, sig []byte) (tcommon.Address, error) {
	hash := sha256.Sum256(rawDataBytes)
	return pbftDigestToAddress(hash[:], sig)
}

func pbftWitnessSignersForEpoch(chain *core.BlockChain, db ethdb.KeyValueReader, epoch int64) []tcommon.Address {
	s, ok := readPbftSnapshot(chain, db)
	if !ok {
		return nil
	}
	return s.witnesses(epoch)
}

func (h *PbftHandler) isSRMember(addr tcommon.Address) bool {
	return h.isSRMemberForEpoch(addr, 0)
}

func (h *PbftHandler) isSRMemberForEpoch(addr tcommon.Address, epoch int64) bool {
	for _, w := range pbftWitnessSignersForEpoch(h.chain, h.db, epoch) {
		if w == addr {
			return true
		}
	}
	return false
}

// Keep the epoch and full digest in the last component so variant
// accounting can recover its signer/phase prefix without parsing the data.
func pbftDedupKeyWithEpoch(viewN, epoch int64, dt corepb.PBFTMessage_DataType, srAddr tcommon.Address, msgType corepb.PBFTMessage_MsgType, data []byte) string {
	return fmt.Sprintf("%s_%d:%x", pbftSlotVariantKey(viewN, dt, srAddr, msgType), epoch, sha256.Sum256(data))
}

// pbftSlotVariantKey identifies (viewN, dt, srAddr, msgType) independent of data
// so a single Byzantine SR cannot flood distinct data payloads into dedup/relay.
func pbftSlotVariantKey(viewN int64, dt corepb.PBFTMessage_DataType, srAddr tcommon.Address, msgType corepb.PBFTMessage_MsgType) string {
	return fmt.Sprintf("%d_%v_%x_%v", viewN, dt, srAddr, msgType)
}

// The phase is implicit in the separate PREPARE and COMMIT maps.
// Both phases use the same proposal identity for their signer prerequisite.
func pbftVoteDataKey(viewN, epoch int64, dt corepb.PBFTMessage_DataType, data []byte) string {
	return fmt.Sprintf("%d_%v_%d_%x", viewN, dt, epoch, sha256.Sum256(data))
}

func pbftDataKey(viewN, epoch int64, dt corepb.PBFTMessage_DataType, data []byte) string {
	return pbftVoteDataKey(viewN, epoch, dt, data)
}

func pbftSignerKey(dk string, signer tcommon.Address) string { return fmt.Sprintf("%s_%x", dk, signer) }

// pbftNo identifies a consensus slot (viewN + dataType).
func pbftNo(viewN int64, dt corepb.PBFTMessage_DataType) string {
	return fmt.Sprintf("%d_%v", viewN, dt)
}

// HandleSelfPbftMsg verifies local signatures and applies them without
// forwarding again. Slot admission checks the recovered SR like any vote.
func (h *PbftHandler) HandleSelfPbftMsg(payload []byte) {
	if h == nil || !h.enter() {
		return
	}
	defer h.wg.Done()
	h.handleSelfPbftMsgForSlot(payload, "", 0, [32]byte{}, false)
}

func (h *PbftHandler) handleSelfPbftMsgForSlot(payload []byte, expectedNo string, expectedGen uint64, expectedDataHash [32]byte, checkDataHash bool) {
	if h.stopped.Load() || !h.allowPBFT() {
		return
	}
	if expectedGen != 0 && !h.isSlotActive(expectedNo, expectedGen, expectedDataHash, checkDataHash) {
		return
	}
	var msg corepb.PBFTMessage
	if err := proto.Unmarshal(payload, &msg); err != nil {
		return
	}
	raw := msg.GetRawData()
	if raw == nil || expectedGen != 0 && expectedNo != pbftNo(raw.ViewN, raw.DataType) {
		return
	}
	rawBytes, err := canonicalPbftRaw(raw)
	if err != nil || raw.Epoch <= 0 {
		return
	}
	sig := msg.GetSignature()
	if len(sig) < 65 {
		return
	}
	sig = sig[:65]
	srAddr, err := pbftSigToAddress(rawBytes, sig)
	if err != nil {
		return
	}
	dk := pbftDedupKeyWithEpoch(raw.GetViewN(), raw.GetEpoch(), raw.GetDataType(), srAddr, raw.GetMsgType(), raw.GetData())
	if hook := h.testBeforeSelfDedup.Load(); hook != nil && *hook != nil {
		(*hook)(pbftNo(raw.GetViewN(), raw.GetDataType()))
	}
	// Publish self-dispatch dedup ONLY inside h.smMu after generation/admission
	// validation succeeds so a concurrent fork switch during sig recovery never
	// poisons h.dedup with a stale 10-minute entry.
	switch raw.GetMsgType() {
	case corepb.PBFTMessage_PREPREPARE:
		h.onPrePrepareWithDedup(raw, rawBytes, sig, srAddr, false, dk, h.shared.generation.Load())
	case corepb.PBFTMessage_PREPARE:
		h.onPrepareForSlotWithDedup(raw, rawBytes, sig, srAddr, expectedGen, expectedDataHash, checkDataHash, dk, h.shared.generation.Load())
	case corepb.PBFTMessage_COMMIT:
		h.onCommitForSlotWithDedup(raw, rawBytes, sig, srAddr, expectedGen, dk, h.shared.generation.Load())
	}
}

func (h *PbftHandler) recordSelfDedup(dk string, now time.Time) {
	if dk == "" {
		return
	}
	// Publish before fanout to suppress peer echoes, and on direct self admission.
	h.mu.Lock()
	_, existed := h.dedup[dk]
	if !existed {
		h.evictDedupLocked(now)
		if vk := pbftSlotVariantKeyFromDedupKey(dk); vk != "" {
			h.dedupSlotVariants[vk]++
		}
	}
	h.dedup[dk] = now.Add(pbftDedupTTL)
	h.mu.Unlock()
}

type pbftWindow struct{ past, future uint64 }

const maxPbftUnknownBytes = 1024

func pbftCommitCacheKey(dk string, raw *corepb.PBFTMessage_Raw) string {
	if raw != nil {
		if uk := raw.ProtoReflect().GetUnknown(); len(uk) > 0 {
			return fmt.Sprintf("%s:uk=%x", dk, sha256.Sum256(uk))
		}
	}
	return dk
}

// SetExpireNum configures Java's pBFTExpireNum block past window (0 -> default 20).
func (h *PbftHandler) SetExpireNum(n int) {
	if h == nil {
		return
	}
	past := uint64(pbftBlockExpiry)
	if n > 0 {
		past = uint64(n)
	}
	h.SetBlockWindow(past, pbftBlockFutureWindow)
}

// SetBlockWindow sets Java's PBFTExpireNum and the local lookahead limit.
func (h *PbftHandler) SetBlockWindow(past, future uint64) { h.window.Store(&pbftWindow{past, future}) }

func pbftInEpochWindow(next, epoch, span int64) bool {
	return next <= 0 || epoch >= next && epoch-next <= span || epoch < next && next-epoch <= span
}

func canonicalPbftRaw(raw *corepb.PBFTMessage_Raw) ([]byte, error) {
	raw.ProtoReflect().SetUnknown(nil)
	return proto.Marshal(raw)
}

func canonicalPbftRawWithBoundedUnknown(raw *corepb.PBFTMessage_Raw, origUnknown []byte) (*corepb.PBFTMessage_Raw, []byte, bool) {
	if raw == nil || len(origUnknown) == 0 || len(origUnknown) > maxPbftUnknownBytes {
		return nil, nil, false
	}
	ext := proto.Clone(raw).(*corepb.PBFTMessage_Raw)
	ext.ProtoReflect().SetUnknown(slices.Clone(origUnknown))
	extBytes, err := types.CanonicalJavaProtoBytes(ext)
	if err != nil {
		return nil, nil, false
	}
	normalized := new(corepb.PBFTMessage_Raw)
	if err := proto.Unmarshal(extBytes, normalized); err != nil {
		return nil, nil, false
	}
	return normalized, extBytes, true
}

// HandlePbftMsg returns an error only for illegal messages. TronHandler's
// current dispatch ignores the return value, so also signal BAD_PROTOCOL
// directly on the source peer. Stale or not-yet-verifiable votes are benign.
func (h *PbftHandler) HandlePbftMsg(peer *p2p.Peer, payload []byte) error {
	if h == nil || !h.enter() {
		return nil
	}
	defer h.wg.Done()
	err := h.handleWire(payload, peer)
	if err != nil && peer != nil {
		peer.RecordDisconnectCause("local disconnect: BAD_PROTOCOL")
		data, _ := proto.Marshal(&corepb.DisconnectMessage{Reason: corepb.ReasonCode_BAD_PROTOCOL})
		peer.Send(p2p.MsgDisconnect, data)
		time.AfterFunc(100*time.Millisecond, peer.Close)
	}
	return err
}

func (h *PbftHandler) handleWire(payload []byte, peer *p2p.Peer) error {
	s, ok := readPbftSnapshot(h.chain, h.db)
	if !ok || !s.active(&h.pbftActive) || h.syncing() {
		return nil
	}
	if len(payload) == 0 || len(payload) > maxPbftMsgSize {
		return fmt.Errorf("invalid PBFT message size %d", len(payload))
	}
	now := time.Now()
	hash := s.rawKey(payload)
	if h.isRawDuplicate(hash, now) {
		return nil
	}
	var msg corepb.PBFTMessage
	if err := proto.Unmarshal(payload, &msg); err != nil {
		return fmt.Errorf("decode PBFT: %w", err)
	}
	raw := msg.RawData
	if raw == nil || len(raw.Data) > maxPbftDataSize {
		return fmt.Errorf("invalid PBFT raw data")
	}
	if s.filter && (messageHasUnknownFields(msg.ProtoReflect()) || proto.Size(&msg) != len(payload)) {
		return fmt.Errorf("PBFT protobuf filter")
	}
	mt, dt, view, epoch := raw.MsgType, raw.DataType, raw.ViewN, raw.Epoch
	if _, known := corepb.PBFTMessage_MsgType_name[int32(mt)]; !known || epoch <= 0 || view < 0 {
		return fmt.Errorf("invalid PBFT phase, view or epoch")
	}
	switch dt {
	case corepb.PBFTMessage_BLOCK:
		if len(raw.Data) != tcommon.HashLength {
			return fmt.Errorf("invalid PBFT BLOCK hash")
		}
		window, head := h.window.Load(), s.head.Number()
		if (head > uint64(view) && head-uint64(view) > window.past) || (uint64(view) > head && uint64(view)-head > window.future) {
			return nil
		}
	case corepb.PBFTMessage_SRL:
		if view != epoch {
			return fmt.Errorf("invalid PBFT SRL view")
		}
		if s.interval > 0 && s.interval <= math.MaxInt64/2 && !pbftInEpochWindow(s.next, epoch, 2*s.interval) {
			return nil
		}
	default:
		return fmt.Errorf("invalid PBFT data type %d", dt)
	}
	if len(msg.Signature) < 65 {
		return fmt.Errorf("short PBFT signature")
	}
	origUnknown := slices.Clone(raw.ProtoReflect().GetUnknown())
	rawBytes, err := canonicalPbftRaw(raw)
	if err != nil {
		return err
	}
	sig := msg.Signature[:65]
	h.sigRecoverCalls.Add(1)
	signer, err := pbftSigToAddress(rawBytes, sig)
	witnesses := s.witnesses(epoch)
	if (err != nil || !slices.Contains(witnesses, signer)) && !s.filter {
		if extRaw, extBytes, ok := canonicalPbftRawWithBoundedUnknown(raw, origUnknown); ok {
			h.sigRecoverCalls.Add(1)
			if extSigner, extErr := pbftSigToAddress(extBytes, sig); extErr == nil && slices.Contains(witnesses, extSigner) {
				raw, rawBytes, signer, err = extRaw, extBytes, extSigner, nil
				msg.RawData = extRaw
			}
		}
	}
	if err != nil {
		return fmt.Errorf("invalid PBFT signature: %w", err)
	}
	if h.chain.HeadStateSeq() != s.seq {
		return nil
	}
	if !slices.Contains(witnesses, signer) {
		h.recordRawDedup(hash, now)
		if epoch > s.next {
			return nil
		}
		return fmt.Errorf("ineligible PBFT signer at epoch %d", epoch)
	}
	h.recordRawDedup(hash, now)
	dk := pbftDedupKeyWithEpoch(view, epoch, dt, signer, mt, raw.Data)
	vk := pbftSlotVariantKey(view, dt, signer, mt)
	h.mu.Lock()
	if s.generation != h.shared.generation.Load() {
		h.mu.Unlock()
		return nil
	}
	if exp, seen := h.dedup[dk]; seen {
		if now.Before(exp) {
			h.mu.Unlock()
			return nil
		}
		h.deleteDedupEntryLocked(dk)
	}
	if h.dedupSlotVariants[vk] >= pbftDedupVariantsPerSlot {
		h.mu.Unlock()
		return nil
	}
	h.evictDedupLocked(now)
	h.dedup[dk] = now.Add(pbftDedupTTL)
	h.dedupSlotVariants[vk]++
	h.mu.Unlock()

	// Never relay stripped unknown fields or signature padding.
	msg.ProtoReflect().SetUnknown(nil)
	msg.Signature = sig
	wire, err := proto.Marshal(&msg)
	if err != nil {
		return err
	}
	var prepared *p2p.PreparedMsg
	for _, p := range h.getPeers() {
		if p != nil && p != peer {
			if prepared == nil {
				prepared = p2p.NewPreparedMsg(p2p.MsgPbftMsg, wire)
			}
			peerTrySendPrepared(p, prepared)
		}
	}
	if h.shared.generation.Load() != s.generation {
		return nil
	}
	switch mt {
	case corepb.PBFTMessage_PREPREPARE:
		// A remote proposal may initiate the local round only for the
		// applied head or its actual witness schedule. Never displace the
		// authoritative block hook with an arbitrary signed proposal.
		if dt == corepb.PBFTMessage_BLOCK {
			id := s.head.ID()
			want, _ := s.blockEpoch(s.head.Number())
			if uint64(view) != s.head.Number() || !bytes.Equal(raw.Data, id.Hash[:]) || epoch != want {
				return nil
			}
		} else if epoch != s.next || !bytes.Equal(raw.Data, pbftSRLBytes(s.current)) {
			return nil
		}
		h.onPrePrepareWithDedup(raw, rawBytes, sig, signer, false, "", s.generation)
	case corepb.PBFTMessage_PREPARE:
		h.onPrepareForSlotWithDedup(raw, rawBytes, sig, signer, 0, [32]byte{}, false, "", s.generation)
	case corepb.PBFTMessage_COMMIT:
		h.onCommitForSlotWithDedup(raw, rawBytes, sig, signer, 0, "", s.generation)
	case corepb.PBFTMessage_VIEW_CHANGE, corepb.PBFTMessage_REQUEST:
		// PbftMessageHandle forwards both without a voting transition.
	}
	return nil
}

func pbftSRLBytes(witnesses []tcommon.Address) []byte {
	srl := &corepb.SRL{}
	for i := range witnesses {
		srl.SrAddress = append(srl.SrAddress, witnesses[i][:])
	}
	data, _ := proto.Marshal(srl)
	return data
}

func (h *PbftHandler) openSlotGenNoLock(no string) uint64 {
	if h.slotGen == nil {
		h.slotGen = make(map[string]uint64)
	}
	h.nextSlotGen++
	h.slotGen[no] = h.nextSlotGen
	return h.nextSlotGen
}

func pbftEpochMatchesProposal(_ corepb.PBFTMessage_DataType, preEpoch int64, hasEpoch bool, msgEpoch int64) bool {
	return hasEpoch && msgEpoch > 0 && preEpoch == msgEpoch
}

func (h *PbftHandler) isSlotCompletedNoLock(no string, dt corepb.PBFTMessage_DataType, data []byte, epoch int64, now time.Time) bool {
	done, ok := h.completedSlots[no]
	if !ok {
		return false
	}
	if now.Sub(done.at) > pbftSMTimeout {
		delete(h.completedSlots, no)
		return false
	}
	return done.dataHash == sha256.Sum256(data) && pbftEpochMatchesProposal(dt, done.epoch, true, epoch)
}

func (h *PbftHandler) markCompletedNoLock(no string, data []byte, epoch int64, now time.Time) {
	if h.completedSlots == nil {
		h.completedSlots = make(map[string]pbftCompletedSlot)
	}
	if _, exists := h.completedSlots[no]; !exists && len(h.completedSlots) >= pbftCompletedMaxSize {
		for k, v := range h.completedSlots {
			if now.Sub(v.at) > pbftSMTimeout {
				delete(h.completedSlots, k)
			}
		}
		if len(h.completedSlots) >= pbftCompletedMaxSize {
			var oldestKey string
			var oldestAt time.Time
			first := true
			for k, v := range h.completedSlots {
				if first || v.at.Before(oldestAt) {
					oldestKey = k
					oldestAt = v.at
					first = false
				}
			}
			if !first {
				delete(h.completedSlots, oldestKey)
			}
		}
	}
	h.completedSlots[no] = pbftCompletedSlot{
		dataHash: sha256.Sum256(data),
		epoch:    epoch,
		at:       now,
	}
}

func (h *PbftHandler) slotPersistLock(no string) *sync.Mutex {
	var hash uint32 = 2166136261
	for i := 0; i < len(no); i++ {
		hash ^= uint32(no[i])
		hash *= 16777619
	}
	return &h.slotPersistMu[hash%uint32(len(h.slotPersistMu))]
}

func (h *PbftHandler) onPrePrepare(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address, isSwitch bool) {
	h.onPrePrepareWithDedup(raw, rawBytes, sig, srAddr, isSwitch, "", h.shared.generation.Load())
}

func (h *PbftHandler) onPrePrepareWithDedup(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address, isSwitch bool, selfDedupKey string, branch uint64) {
	viewN := raw.GetViewN()
	dt := raw.GetDataType()
	no := pbftNo(viewN, dt)
	dataHash := sha256.Sum256(raw.GetData())
	var snap pbftSnapshot
	if !isSwitch {
		var ok bool
		snap, ok = readPbftSnapshot(h.chain, h.db)
		if !ok || raw.Epoch <= 0 || !snap.active(&h.pbftActive) || h.syncing() {
			return
		}
		if p := h.producer.Load(); p != nil {
			if _, ok := p.canSendSnapshot(snap, raw.Epoch); !ok {
				return
			}
		}
	}
	// Lock order: fork fence -> slot stripe -> smMu -> mu.
	// Release stripe BEFORE replaying PREPAREs to avoid any reentrancy into persist.
	stripe := h.slotPersistLock(no)
	h.shared.fence.RLock()
	stripe.Lock()
	h.smMu.Lock()

	if !isSwitch && (branch != h.shared.generation.Load() || h.stopped.Load()) {
		h.smMu.Unlock()
		stripe.Unlock()
		h.shared.fence.RUnlock()
		return
	}
	if isSwitch {
		// Match java-tron PbftMessageHandle.onPrePrepare (lines 108-113):
		// when a block is applied during a fork switch, clear prior PBFT state
		// for this slot and return without recording preVotes or emitting PREPARE.
		delete(h.completedSlots, no)
		h.resetSlotNoLock(no)
		h.smMu.Unlock()
		stripe.Unlock()
		h.shared.fence.RUnlock()
		return
	}

	now := time.Now()
	if prevData, ok := h.preVotes[no]; ok {
		prevEpoch, hasEpoch := h.preEpochs[no]
		if bytes.Equal(prevData, raw.GetData()) && (!hasEpoch || prevEpoch == raw.GetEpoch()) {
			h.smMu.Unlock()
			stripe.Unlock()
			h.shared.fence.RUnlock()
			return // already seen PREPREPARE with same (data, epoch) for this slot
		}
		// Fork switch on the same slot: reset state before recording the new branch.
		delete(h.completedSlots, no)
		h.resetSlotNoLock(no)
	} else if done, completed := h.completedSlots[no]; completed {
		if now.Sub(done.at) <= pbftSMTimeout && done.dataHash == dataHash && done.epoch == raw.GetEpoch() {
			h.smMu.Unlock()
			stripe.Unlock()
			h.shared.fence.RUnlock()
			return
		}
		delete(h.completedSlots, no)
	}
	if h.preEpochs == nil {
		h.preEpochs = make(map[string]int64)
	}
	h.preVotes[no] = append([]byte(nil), raw.GetData()...)
	h.preEpochs[no] = raw.GetEpoch()
	h.slotWitnesses[no] = snap.witnesses(raw.Epoch)
	// Keep only COMMITs eligible for this exact proposal, even for SRs
	// whose PREPARE never arrives after rotation.
	for sk := range h.commitMsgCache.byNo[no] {
		elem := h.commitMsgCache.bySMKey[sk]
		m := elem.Value.(pbftCachedMsg)
		if m.raw.Epoch != raw.Epoch || !bytes.Equal(m.raw.Data, raw.Data) || !slices.Contains(h.slotWitnesses[no], m.srAddr) {
			h.commitMsgCache.removeElem(elem)
		}
	}
	if dt == corepb.PBFTMessage_SRL && h.producer.Load() != nil {
		h.lastSRLPrePrepare = raw
		h.retryGen++
		clear(h.srlRetried)
	}
	h.timeOuts[no] = now
	h.recordSelfDedup(selfDedupKey, now)
	gen := h.openSlotGenNoLock(no)
	replayed := h.checkPrepareMsgCacheNoLock(no)
	beforeReplay := h.testBeforeReplayPre
	h.smMu.Unlock()
	stripe.Unlock()
	h.shared.fence.RUnlock()

	if beforeReplay != nil {
		beforeReplay(no)
	}

	for _, m := range replayed {
		h.onPrepareForSlot(m.raw, m.rawBytes, m.sig, m.srAddr, gen, dataHash, true)
	}

	// SR-side: emit PREPARE for every local SR. Mirrors java-tron's
	// PbftMessageHandle.onPrePrepare loop at line 128 which iterates
	// `getSrMinerList(epoch)` and forwards a PREPARE per miner.
	if p := h.producer.Load(); p != nil {
		p.emitPrepareForSlot(raw, no, gen, dataHash)
	}
}

func (h *PbftHandler) onPrepareForSlot(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address, expectedGen uint64, expectedDataHash [32]byte, checkDataHash bool) {
	h.onPrepareForSlotWithDedup(raw, rawBytes, sig, srAddr, expectedGen, expectedDataHash, checkDataHash, "", h.shared.generation.Load())
}

func (h *PbftHandler) onPrepareForSlotWithDedup(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address, expectedGen uint64, expectedDataHash [32]byte, checkDataHash bool, selfDedupKey string, branch uint64) {
	viewN := raw.GetViewN()
	epoch := raw.GetEpoch()
	dt := raw.GetDataType()
	no := pbftNo(viewN, dt)
	dk := pbftVoteDataKey(viewN, epoch, dt, raw.GetData())
	sk := pbftSignerKey(dk, srAddr)
	if epoch <= 0 || h.stopped.Load() {
		return
	}

	h.smMu.Lock()
	if branch != h.shared.generation.Load() {
		h.smMu.Unlock()
		return
	}
	if expectedGen != 0 {
		if h.slotGen[no] != expectedGen {
			h.smMu.Unlock()
			return
		}
		if checkDataHash {
			preData, ok := h.preVotes[no]
			if !ok || sha256.Sum256(preData) != expectedDataHash {
				h.smMu.Unlock()
				return
			}
		}
	}

	now := time.Now()
	preData, ok := h.preVotes[no]
	if !ok {
		// Drop late post-quorum PREPAREs for an already committed proposal in O(1)
		// without polluting pareMsgCache.
		if h.isSlotCompletedNoLock(no, dt, raw.GetData(), epoch, now) {
			h.smMu.Unlock()
			return
		}
		// PREPREPARE hasn't arrived yet; cache this PREPARE (smKey LRU: bounded proposal variants per signer).
		h.pareMsgCache.put(pbftCachedMsg{no: no, smKey: sk, raw: raw, rawBytes: rawBytes, sig: sig, srAddr: srAddr, added: now})
		h.recordSelfDedup(selfDedupKey, now)
		h.smMu.Unlock()
		return
	}
	if !bytes.Equal(preData, raw.GetData()) || !slices.Contains(h.slotWitnesses[no], srAddr) {
		h.smMu.Unlock()
		return
	}
	preEpoch, hasEpoch := h.preEpochs[no]
	if !pbftEpochMatchesProposal(dt, preEpoch, hasEpoch, epoch) {
		h.smMu.Unlock()
		return
	}
	if _, ok := h.pareVoteMap[sk]; ok {
		h.smMu.Unlock()
		return // already counted this SR's PREPARE
	}
	h.pareVoteMap[sk] = struct{}{}
	h.recordSlotSMKeyLocked(no, sk)
	h.recordSelfDedup(selfDedupKey, now)
	gen := h.slotGen[no]
	proposalHash := sha256.Sum256(preData)
	replayedCommits := h.checkCommitMsgCacheNoLock(sk)

	// Track whether this PREPARE pushed us over the agreement threshold,
	// so we can emit COMMIT after releasing smMu.
	emitCommit := false
	agreeThreshold := h.agreeNodeCount()
	producer := h.producer.Load()
	if _, done := h.doneMsg[dk]; !done {
		if h.agreePare[dk] == 0 {
			h.recordSlotDataKeyLocked(no, dk)
		}
		h.agreePare[dk]++
		if h.agreePare[dk] >= agreeThreshold && !h.emitting[dk] && producer != nil {
			h.emitting[dk] = true
			emitCommit = true
		}
	}
	beforeReplay := h.testBeforeReplayPrep
	h.smMu.Unlock()

	if beforeReplay != nil {
		beforeReplay(no)
	}

	for _, m := range replayedCommits {
		h.onCommitForSlot(m.raw, m.rawBytes, m.sig, m.srAddr, gen)
	}

	// Reserve only the in-flight emission. A paused or disconnected
	// producer leaves the quorum available to the next distinct vote.
	if emitCommit {
		sent := producer.emitCommitForSlot(raw, no, gen, proposalHash)
		h.smMu.Lock()
		if h.slotGen[no] == gen {
			delete(h.emitting, dk)
			if sent {
				h.doneMsg[dk] = struct{}{}
				delete(h.agreePare, dk)
			}
		}
		h.smMu.Unlock()
	}
}

func (h *PbftHandler) onCommitForSlot(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address, expectedGen uint64) {
	h.onCommitForSlotWithDedup(raw, rawBytes, sig, srAddr, expectedGen, "", h.shared.generation.Load())
}

func (h *PbftHandler) onCommitForSlotWithDedup(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address, expectedGen uint64, selfDedupKey string, branch uint64) {
	viewN := raw.GetViewN()
	epoch := raw.GetEpoch()
	dt := raw.GetDataType()
	no := pbftNo(viewN, dt)
	dk := pbftVoteDataKey(viewN, epoch, dt, raw.GetData())
	pareSk := pbftSignerKey(dk, srAddr)
	ck := pbftCommitCacheKey(dk, raw)
	sk := pbftSignerKey(ck, srAddr)
	if epoch <= 0 || h.stopped.Load() {
		return
	}

	h.smMu.Lock()
	if branch != h.shared.generation.Load() || expectedGen != 0 && h.slotGen[no] != expectedGen {
		h.smMu.Unlock()
		return
	}

	now := time.Now()
	if data, exists := h.preVotes[no]; exists && (!bytes.Equal(data, raw.Data) || h.preEpochs[no] != epoch || !slices.Contains(h.slotWitnesses[no], srAddr)) {
		h.smMu.Unlock()
		return
	}
	if _, ok := h.pareVoteMap[pareSk]; !ok {
		// Drop late 20th..27th SR COMMITs for an already committed proposal in O(1)
		// without polluting commitMsgCache.
		if h.isSlotCompletedNoLock(no, dt, raw.GetData(), epoch, now) {
			h.smMu.Unlock()
			return
		}
		// PREPARE from this SR hasn't arrived yet; cache this COMMIT (smKey LRU: bounded proposal variants per signer).
		h.commitMsgCache.put(pbftCachedMsg{no: no, smKey: pareSk, raw: raw, rawBytes: rawBytes, sig: sig, srAddr: srAddr, added: now})
		h.recordSelfDedup(selfDedupKey, now)
		h.smMu.Unlock()
		return
	}
	if preData, hasPre := h.preVotes[no]; !hasPre || !bytes.Equal(preData, raw.GetData()) {
		h.smMu.Unlock()
		return
	}
	if preEpoch, hasEpoch := h.preEpochs[no]; !pbftEpochMatchesProposal(dt, preEpoch, hasEpoch, epoch) {
		h.smMu.Unlock()
		return
	}
	if _, ok := h.commitVoteMap[sk]; ok {
		h.smMu.Unlock()
		return // already counted this SR's COMMIT
	}
	h.commitVoteMap[sk] = struct{}{}
	h.recordSlotSMKeyLocked(no, sk)
	h.recordSelfDedup(selfDedupKey, now)

	if h.agreeCommit[ck] == 0 {
		h.recordSlotDataKeyLocked(no, ck)
	}
	h.agreeCommit[ck]++
	h.dataSignCache[ck] = append(h.dataSignCache[ck], sig)

	curGen := h.slotGen[no]
	shouldPersist := false
	if h.agreeCommit[ck] >= h.agreeNodeCount() {
		if h.persistingSlots == nil {
			h.persistingSlots = make(map[string]uint64)
		}
		if existingGen, busy := h.persistingSlots[no]; !busy || existingGen != curGen {
			h.persistingSlots[no] = curGen

			shouldPersist = true
		} else {
			if h.persistRetryNeeded == nil {
				h.persistRetryNeeded = make(map[string]uint64)
			}
			h.persistRetryNeeded[no] = curGen
		}
	}
	h.smMu.Unlock()
	if shouldPersist {
		h.persistQuorum(raw, curGen, 0)
	}
}

// Recheck the generation after acquiring the fork fence, then keep it
// through canonical validation, batch.Write and publication of completion.
// No state-machine mutex is held during database I/O.
func (h *PbftHandler) persistQuorum(raw *corepb.PBFTMessage_Raw, gen uint64, attempt int) {
	no := pbftNo(raw.ViewN, raw.DataType)
	dk := pbftCommitCacheKey(pbftVoteDataKey(raw.ViewN, raw.Epoch, raw.DataType, raw.Data), raw)
	stripe := h.slotPersistLock(no)
	for {
		h.smMu.Lock()
		before := h.testBeforePersist
		h.smMu.Unlock()
		if before != nil {
			before(raw.ViewN)
		}
		h.shared.fence.RLock()
		stripe.Lock()
		h.smMu.Lock()
		if h.stopped.Load() || h.slotGen[no] != gen || h.persistingSlots[no] != gen || h.preEpochs[no] != raw.Epoch || !bytes.Equal(h.preVotes[no], raw.Data) {
			h.smMu.Unlock()
			stripe.Unlock()
			h.shared.fence.RUnlock()
			return
		}
		if h.syncing() {
			h.removeNoLock(no)
			h.smMu.Unlock()
			stripe.Unlock()
			h.shared.fence.RUnlock()
			return
		}
		sigs := slices.Clone(h.dataSignCache[dk])
		h.smMu.Unlock()
		h.shared.proofs.Lock()
		outcome, _ := h.writeQuorumResult(raw, sigs)
		h.shared.proofs.Unlock()
		h.smMu.Lock()
		retryNow := outcome == pbftPersistRetryable && h.persistRetryNeeded[no] == gen
		delete(h.persistRetryNeeded, no)
		if !retryNow {
			delete(h.persistingSlots, no)
			switch outcome {
			case pbftPersistSuccess:
				h.markCompletedNoLock(no, raw.Data, raw.Epoch, time.Now())
				h.removeNoLock(no)
			case pbftPersistObsolete:
				h.removeNoLock(no)
			case pbftPersistRetryable:
				if attempt < pbftRetryLimit {
					h.after(pbftSRLRetryDelay<<attempt, func() {
						h.smMu.Lock()
						if h.slotGen[no] != gen || h.persistingSlots[no] != 0 || h.agreeCommit[dk] < h.agreeNodeCount() {
							h.smMu.Unlock()
							return
						}
						h.persistingSlots[no] = gen
						h.smMu.Unlock()
						h.persistQuorum(raw, gen, attempt+1)
					})
				}
			}
		}
		h.smMu.Unlock()
		stripe.Unlock()
		h.shared.fence.RUnlock()
		if !retryNow {
			return
		}
	}
}

func (h *PbftHandler) checkPrepareMsgCacheNoLock(no string) []pbftCachedMsg {
	return h.pareMsgCache.popByNo(no)
}

func (h *PbftHandler) checkCommitMsgCacheNoLock(sk string) []pbftCachedMsg {
	return h.commitMsgCache.popBySMKey(sk)
}

func (h *PbftHandler) recordSlotSMKeyLocked(no, sk string) {
	if h.slotSMKeys == nil {
		h.slotSMKeys = make(map[string][]string)
	}
	h.slotSMKeys[no] = append(h.slotSMKeys[no], sk)
}

func (h *PbftHandler) recordSlotDataKeyLocked(no, dk string) {
	if h.slotDataKeys == nil {
		h.slotDataKeys = make(map[string][]string)
	}
	h.slotDataKeys[no] = append(h.slotDataKeys[no], dk)
}

// Release relay suppression when a discarded round can be proposed again.
func (h *PbftHandler) resetSlotNoLock(no string) {
	h.removeNoLock(no)
	h.mu.Lock()
	for k := range h.dedup {
		if strings.HasPrefix(k, no+"_") {
			h.deleteDedupEntryLocked(k)
		}
	}
	h.mu.Unlock()
	h.clearRawDedup()
}

// removeNoLock cleans all state for the given slot in O(k) time (caller holds smMu).
func (h *PbftHandler) removeNoLock(no string) {
	delete(h.preVotes, no)
	delete(h.preEpochs, no)
	delete(h.timeOuts, no)
	delete(h.slotWitnesses, no)
	h.pareMsgCache.popByNo(no)
	h.commitMsgCache.popByNo(no)
	delete(h.srlRetried, no)
	if raw := h.lastSRLPrePrepare; raw != nil && pbftNo(raw.ViewN, raw.DataType) == no {
		h.lastSRLPrePrepare = nil
		h.retryGen++
	}
	delete(h.slotGen, no)
	delete(h.persistingSlots, no)
	delete(h.persistRetryNeeded, no)

	var hadTracked bool
	if smKeys, ok := h.slotSMKeys[no]; ok {
		hadTracked = true
		for _, k := range smKeys {
			delete(h.pareVoteMap, k)
			delete(h.commitVoteMap, k)
		}
		delete(h.slotSMKeys, no)
	}
	if dataKeys, ok := h.slotDataKeys[no]; ok {
		hadTracked = true
		for _, k := range dataKeys {
			delete(h.doneMsg, k)
			delete(h.emitting, k)
			delete(h.agreePare, k)
			delete(h.agreeCommit, k)
			delete(h.dataSignCache, k)
		}
		delete(h.slotDataKeys, no)
	}
	// Defensive fallback only when entries were injected directly without
	// recordSlot*KeyLocked (e.g. white-box unit tests); production slots clean
	// in O(k) without scanning maps under smMu.
	if !hadTracked {
		pre := no + "_"
		for k := range h.pareVoteMap {
			if strings.HasPrefix(k, pre) {
				delete(h.pareVoteMap, k)
			}
		}
		for k := range h.commitVoteMap {
			if strings.HasPrefix(k, pre) {
				delete(h.commitVoteMap, k)
			}
		}
		for k := range h.agreePare {
			if strings.HasPrefix(k, pre) {
				delete(h.doneMsg, k)
				delete(h.emitting, k)
				delete(h.agreePare, k)
			}
		}
		for k := range h.agreeCommit {
			if strings.HasPrefix(k, pre) {
				delete(h.agreeCommit, k)
			}
		}
		for k := range h.dataSignCache {
			if strings.HasPrefix(k, pre) {
				delete(h.dataSignCache, k)
			}
		}
	}
}

var pbftLatestBlockNumMu sync.Mutex

// pbftLatestNumBatchAdapter routes Put calls from rawdb.WriteLatestPbftBlockNum
// into an ethdb.Batch while reading current state from the backing store so
// BlockSignData and LATEST_PBFT_BLOCK_NUM commit in one atomic batch without
// duplicating schema keys outside core/rawdb.
type pbftLatestNumBatchAdapter struct {
	ethdb.KeyValueStore
	batch  ethdb.Batch
	putErr error
}

func (a *pbftLatestNumBatchAdapter) Put(key, value []byte) error {
	if err := a.batch.Put(key, value); err != nil {
		a.putErr = err
		return err
	}
	return nil
}

func writeBlockSignDataAndLatestNum(db ethdb.KeyValueStore, blockNum int64, result *corepb.PBFTCommitResult) error {
	if db == nil {
		return fmt.Errorf("pbft sign data: nil db")
	}
	pbftLatestBlockNumMu.Lock()
	defer pbftLatestBlockNumMu.Unlock()

	cur, _, err := rawdb.ReadLatestPbftBlockNumStrict(db)
	if err != nil {
		return fmt.Errorf("pbft latest block num read: %w", err)
	}

	batch := db.NewBatch()
	defer batch.Close()

	if err := rawdb.WriteBlockSignData(batch, blockNum, result); err != nil {
		return err
	}
	if blockNum > cur {
		adapter := &pbftLatestNumBatchAdapter{
			KeyValueStore: db,
			batch:         batch,
		}
		rawdb.WriteLatestPbftBlockNum(adapter, blockNum)
		if adapter.putErr != nil {
			return adapter.putErr
		}
	}
	return batch.Write()
}

type pbftPersistOutcome uint8

const (
	pbftPersistSuccess pbftPersistOutcome = iota
	pbftPersistObsolete
	pbftPersistRetryable
)

// A verified live quorum is authoritative over historical evidence. Historical
// ingestion never advances finality and preserves an existing valid proof.
func (h *PbftHandler) writeQuorumResult(raw *corepb.PBFTMessage_Raw, sigs [][]byte) (pbftPersistOutcome, error) {
	if raw.MsgType != corepb.PBFTMessage_COMMIT || raw.Epoch <= 0 || len(sigs) < h.agreeNodeCount() {
		return pbftPersistObsolete, nil
	}
	rawBytes, err := proto.Marshal(raw)
	if err != nil {
		return pbftPersistObsolete, err
	}
	result := &corepb.PBFTCommitResult{
		Data:      rawBytes,
		Signature: sigs,
	}
	viewN := raw.GetViewN()
	switch raw.GetDataType() {
	case corepb.PBFTMessage_BLOCK:
		if viewN < 0 {
			return pbftPersistObsolete, nil
		}
		if h.chain == nil || h.db == nil {
			return pbftPersistRetryable, fmt.Errorf("pbft quorum persist: chain or db unavailable")
		}
		head := h.chain.CurrentBlock()
		if head == nil || uint64(viewN) > head.Number() {
			return pbftPersistRetryable, nil
		}
		bid, ok := h.chain.BlockIDByNumber(uint64(viewN))
		if !ok {
			return pbftPersistRetryable, nil
		}
		if !bytes.Equal(bid.Hash[:], raw.GetData()) {
			return pbftPersistObsolete, nil
		}
		if err := writeBlockSignDataAndLatestNum(h.db, viewN, result); err != nil {
			pbftLog.Warn("PBFT quorum persist failed", "type", "BLOCK", "viewN", viewN, "sigs", len(sigs), "err", err)
			return pbftPersistRetryable, err
		}
		pbftLog.Debug("PBFT quorum persisted", "type", "BLOCK", "viewN", viewN, "sigs", len(sigs))
		return pbftPersistSuccess, nil
	case corepb.PBFTMessage_SRL:
		if h.chain == nil || h.chain.CurrentBlock() == nil || raw.ViewN != raw.Epoch || raw.Epoch > h.chain.BufferedDPInt64("next_maintenance_time") {
			return pbftPersistObsolete, nil
		}
		if h.db == nil {
			return pbftPersistRetryable, fmt.Errorf("pbft quorum persist: nil db")
		}
		if err := rawdb.WriteSrSignData(h.db, raw.GetEpoch(), result); err != nil {
			pbftLog.Warn("PBFT quorum persist failed", "type", "SRL", "epoch", raw.GetEpoch(), "sigs", len(sigs), "err", err)
			return pbftPersistRetryable, err
		}
		pbftLog.Debug("PBFT quorum persisted", "type", "SRL", "epoch", raw.GetEpoch(), "sigs", len(sigs))
		return pbftPersistSuccess, nil
	}
	return pbftPersistObsolete, nil
}
