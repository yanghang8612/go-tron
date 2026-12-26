package net

import (
	"bytes"
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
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
// most one entry per (viewN, dataType) and cannot flood out honest SRs.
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
	if _, ok := c.bySMKey[m.smKey]; ok {
		// Retain first-seen variant per smKey, matching java-tron PbftMsgCache.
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
	mu   sync.Mutex // protects dedup map
	smMu sync.Mutex // protects all state machine maps

	chain     *core.BlockChain
	db        ethdb.KeyValueStore
	server    *p2p.Server
	sync      *SyncService
	producer  *PbftProducer // optional: when set, SR-side PREPARE/COMMIT emit fires in onPrePrepare/onPrepare
	peersFunc func() []*p2p.Peer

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
	pareVoteMap        map[string]struct{}          // key = smKey (viewN_dataType_srAddrHex)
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
	doneMsg            map[string]struct{}          // key = no → slot has entered commit phase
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

	dispatchMu sync.RWMutex
	stopped    atomic.Bool
	stopOnce   sync.Once
	quit       chan struct{}
	wg         sync.WaitGroup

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
	h.producer = p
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
	fn := h.peersFunc
	h.mu.Unlock()
	if fn != nil {
		return fn()
	}
	if h.server != nil {
		return h.server.Peers()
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
	if h == nil || block == nil || h.chain == nil {
		return
	}
	if !isSwitch && !h.allowPBFT() {
		return
	}
	if !isSwitch && h.sync != nil && (h.sync.IsSyncing() || h.sync.IsPaused()) {
		return
	}
	if epoch <= 0 {
		epoch = h.chain.NextMaintenanceTime()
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
	if h == nil || block == nil || h.chain == nil {
		return
	}
	if !isSwitch && !h.allowPBFT() {
		return
	}
	if !isSwitch && h.sync != nil && (h.sync.IsSyncing() || h.sync.IsPaused()) {
		return
	}
	srl := &corepb.SRL{}
	for _, w := range newWitnesses {
		addr := w
		srl.SrAddress = append(srl.SrAddress, addr[:])
	}
	srlBytes, err := proto.Marshal(srl)
	if err != nil {
		return
	}
	if epoch <= 0 {
		epoch = h.chain.NextMaintenanceTime()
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
	h.lastSRLPrePrepare = raw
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
		quit:              make(chan struct{}),
	}
	h.agreeCount.Store(pbftAgreeCount)
	return h
}

// Start launches the background GC goroutine. Satisfies node.Lifecycle.
func (h *PbftHandler) Start() error {
	h.dispatchMu.Lock()
	h.stopped.Store(false)
	h.wg.Add(1)
	h.dispatchMu.Unlock()
	go h.gcLoop()
	return nil
}

// Stop signals the GC goroutine and any self-dispatch workers to exit and waits.
// Satisfies node.Lifecycle and is safe to call multiple times.
func (h *PbftHandler) Stop() error {
	h.dispatchMu.Lock()
	h.stopped.Store(true)
	h.stopOnce.Do(func() {
		close(h.quit)
	})
	h.dispatchMu.Unlock()
	h.wg.Wait()
	return nil
}

func (h *PbftHandler) enqueueSelf(payload []byte) {
	h.enqueueSelfForSlot(payload, "", 0, [32]byte{}, false)
}

func (h *PbftHandler) enqueueSelfForSlot(payload []byte, no string, expectedGen uint64, expectedDataHash [32]byte, checkDataHash bool) {
	if h == nil {
		return
	}
	h.dispatchMu.RLock()
	if h.stopped.Load() {
		h.dispatchMu.RUnlock()
		return
	}
	h.wg.Add(1)
	h.dispatchMu.RUnlock()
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
	defer h.wg.Done()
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
	var srlRetryRaw *corepb.PBFTMessage_Raw
	h.smMu.Lock()
	for no, start := range h.timeOuts {
		if now.Sub(start) > pbftSMTimeout {
			if _, persisting := h.persistingSlots[no]; persisting {
				continue
			}
			// Mirror java-tron PbftMessageHandle.java:286-295: when the latest
			// SRL slot times out before reaching quorum, schedule one 100ms
			// delayed retry so transient network stalls don't permanently drop
			// the epoch's SRL sign data.
			if h.lastSRLPrePrepare != nil &&
				pbftNo(h.lastSRLPrePrepare.GetViewN(), h.lastSRLPrePrepare.GetDataType()) == no &&
				!h.srlRetried[no] {
				h.srlRetried[no] = true
				srlRetryRaw = h.lastSRLPrePrepare
			}
			h.removeNoLock(no)
		}
	}
	for no, done := range h.completedSlots {
		if now.Sub(done.at) > pbftSMTimeout {
			delete(h.completedSlots, no)
		}
	}
	// Evict stale msg cache entries
	h.pareMsgCache.evictTTL(now, pbftCacheTTL)
	h.commitMsgCache.evictTTL(now, pbftCacheTTL)
	h.smMu.Unlock()

	if srlRetryRaw != nil {
		rawBytes, err := proto.Marshal(srlRetryRaw)
		if err == nil {
			h.wg.Add(1)
			go func() {
				defer h.wg.Done()
				timer := time.NewTimer(pbftSRLRetryDelay)
				defer timer.Stop()
				select {
				case <-timer.C:
					h.onPrePrepare(srlRetryRaw, rawBytes, nil, tcommon.Address{}, false)
				case <-h.quit:
				}
			}()
		}
	}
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
	if chain == nil {
		return false
	}
	if chain.BufferedDPInt64("allow_pbft") >= 1 {
		// Cache permanently only once allow_pbft is solidified (solid >= head,
		// including genesis where solid==head==0); while head > solid, re-read
		// dynamically so a fork removing the activating proposal cannot leave
		// PBFT traffic permanently enabled.
		solid := chain.BufferedDPInt64("latest_solidified_block_num")
		if solid < 0 {
			solid = 0
		}
		if head := chain.CurrentBlock(); head == nil || uint64(solid) >= head.Number() {
			if sticky != nil {
				sticky.Store(true)
			}
		}
		return true
	}
	return false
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

// pbftSigToAddress recovers the SR address from a PBFT signature.
// hash = SHA-256(rawDataBytes); signature is 65-byte secp256k1 (r|s|v).
// java-tron encodes v as 27/28 (Ethereum-style recovery ID);
// crypto.SigToAddressJavaCompat expects v in {0, 1}.
func pbftDigestToAddress(digest, sig []byte) (tcommon.Address, error) {
	if len(sig) != 65 {
		return tcommon.Address{}, fmt.Errorf("invalid pbft signature length %d, want 65", len(sig))
	}
	var norm [65]byte
	copy(norm[:], sig)
	if norm[64] >= 27 {
		norm[64] -= 27
	}
	return crypto.SigToAddressJavaCompat(digest, norm[:])
}

func pbftSigToAddress(rawDataBytes, sig []byte) (tcommon.Address, error) {
	if len(sig) != 65 {
		return tcommon.Address{}, fmt.Errorf("invalid pbft signature length %d, want 65", len(sig))
	}
	hash := sha256.Sum256(rawDataBytes)
	return pbftDigestToAddress(hash[:], sig)
}

// pbftWitnessSignersForEpoch returns the eligible PBFT signing addresses for
// the given consensus epoch (epoch == 0 or >= next_maintenance_time selects the
// current epoch; 0 < epoch < next_maintenance_time selects the previous epoch).
// Matches java-tron PbftManager.verifyMsg (PbftManager.java:104-113) and
// PbftDataSyncHandler.validPbftSign (PbftDataSyncHandler.java:104-105, 178),
// which compare recovered PBFT signer addresses directly against the raw active
// / previous witness list (NOT WitnessPermissionAddress).
func pbftWitnessSignersForEpoch(chain *core.BlockChain, db ethdb.KeyValueReader, epoch int64) []tcommon.Address {
	var current, previous []tcommon.Address
	var currentEpoch int64
	if chain != nil {
		current = chain.ActiveWitnesses()
		previous = chain.PreviousActiveWitnesses()
		currentEpoch = chain.BufferedDPInt64("next_maintenance_time")
	}
	if len(current) == 0 && db != nil {
		current = rawdb.ReadShuffledWitnesses(db)
	}
	if len(previous) == 0 && db != nil {
		previous = rawdb.ReadPreviousShuffledWitnesses(db)
	}

	selected := current
	if epoch > 0 && currentEpoch > 0 && epoch < currentEpoch && len(previous) > 0 {
		selected = previous
	}

	seen := make(map[tcommon.Address]struct{}, len(selected))
	out := make([]tcommon.Address, 0, len(selected))
	for _, signer := range selected {
		if _, ok := seen[signer]; ok {
			continue
		}
		seen[signer] = struct{}{}
		out = append(out, signer)
	}
	return out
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

// pbftDedupKey includes msgType and a payload data digest: one (SR, slot, msgType, data)
// is only processed once while switchFork replacement votes remain distinct.
func pbftDedupKey(viewN int64, dt corepb.PBFTMessage_DataType, srAddr tcommon.Address, msgType corepb.PBFTMessage_MsgType, data []byte) string {
	return pbftDedupKeyWithEpoch(viewN, 0, dt, srAddr, msgType, data)
}

func pbftDedupKeyWithEpoch(viewN, epoch int64, dt corepb.PBFTMessage_DataType, srAddr tcommon.Address, msgType corepb.PBFTMessage_MsgType, data []byte) string {
	var d [32]byte
	if epoch == 0 {
		d = sha256.Sum256(data)
	} else {
		var eb [8]byte
		binary.BigEndian.PutUint64(eb[:], uint64(epoch))
		dig := sha256.New()
		_, _ = dig.Write(eb[:])
		_, _ = dig.Write(data)
		copy(d[:], dig.Sum(nil))
	}
	return fmt.Sprintf("%d_%v_%x_%v_%x", viewN, dt, srAddr, msgType, d[:8])
}

// pbftSlotVariantKey identifies (viewN, dt, srAddr, msgType) independent of data
// so a single Byzantine SR cannot flood distinct data payloads into dedup/relay.
func pbftSlotVariantKey(viewN int64, dt corepb.PBFTMessage_DataType, srAddr tcommon.Address, msgType corepb.PBFTMessage_MsgType) string {
	return fmt.Sprintf("%d_%v_%x_%v", viewN, dt, srAddr, msgType)
}

// pbftDataKey identifies a specific data value for quorum counting.
// The prefix MUST be pbftNo(viewN, dt) + "_" matching java-tron
// PbftBaseMessage.getDataKey = getNo() + "_" + hex(data) (PbftBaseMessage.java:78-80;
// intentionally omits epoch so cross-maintenance votes for the same block hash
// aggregate identically to java-tron).
func pbftDataKey(viewN, _ int64, dt corepb.PBFTMessage_DataType, data []byte) string {
	return fmt.Sprintf("%d_%v_%x", viewN, dt, data)
}

func pbftVoteDataKey(viewN, epoch int64, dt corepb.PBFTMessage_DataType, data []byte) string {
	dk := pbftDataKey(viewN, epoch, dt, data)
	if epoch == 0 {
		return dk
	}
	return fmt.Sprintf("%s_%d", dk, epoch)
}

// smKey identifies an (SR, slot) pair across phase maps (no msgType).
func smKey(viewN int64, dt corepb.PBFTMessage_DataType, srAddr tcommon.Address) string {
	return fmt.Sprintf("%d_%v_%x", viewN, dt, srAddr)
}

// pbftNo identifies a consensus slot (viewN + dataType).
func pbftNo(viewN int64, dt corepb.PBFTMessage_DataType) string {
	return fmt.Sprintf("%d_%v", viewN, dt)
}

// HandleSelfPbftMsg dispatches a self-emitted (locally signed) PBFT message
// directly into the receive-side state machine, bypassing dedup, peer
// forwarding, and SR membership re-validation. Mirrors java-tron's
// `forwardMessage(...); analyzeSignature(); onPrepare(paMessage)` pattern in
// PbftMessageHandle.onPrePrepare (lines 130-136): the producer already
// broadcasted to peers, so all that remains is to feed the SM for self-vote
// counting.
func (h *PbftHandler) HandleSelfPbftMsg(payload []byte) {
	h.handleSelfPbftMsgForSlot(payload, "", 0, [32]byte{}, false)
}

func (h *PbftHandler) handleSelfPbftMsgForSlot(payload []byte, expectedNo string, expectedGen uint64, expectedDataHash [32]byte, checkDataHash bool) {
	if !h.allowPBFT() {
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
	if raw == nil {
		return
	}
	rawBytes, err := proto.Marshal(raw)
	if err != nil {
		return
	}
	sig := msg.GetSignature()
	if len(sig) != 65 {
		return
	}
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
		h.onPrePrepareWithDedup(raw, rawBytes, sig, srAddr, false, dk)
	case corepb.PBFTMessage_PREPARE:
		h.onPrepareForSlotWithDedup(raw, rawBytes, sig, srAddr, expectedGen, expectedDataHash, checkDataHash, dk)
	case corepb.PBFTMessage_COMMIT:
		h.onCommitForSlotWithDedup(raw, rawBytes, sig, srAddr, expectedGen, dk)
	}
}

func (h *PbftHandler) recordSelfDedupLocked(dk string, now time.Time) {
	if dk == "" {
		return
	}
	// Leaf lock order: h.smMu (already held) -> h.mu (leaf).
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

// HandlePbftMsg is the entry point for PBFT_MSG (0x34) messages.
func (h *PbftHandler) HandlePbftMsg(peer *p2p.Peer, payload []byte) {
	if !h.allowPBFT() {
		return
	}
	if h.sync != nil && (h.sync.IsSyncing() || h.sync.IsPaused()) {
		return
	}
	if len(payload) == 0 || len(payload) > maxPbftMsgSize {
		return
	}

	now := time.Now()
	payloadHash := sha256.Sum256(payload)
	if h.isRawDuplicate(payloadHash, now) {
		return
	}

	var msg corepb.PBFTMessage
	if err := proto.Unmarshal(payload, &msg); err != nil {
		h.recordRawDedup(payloadHash, now)
		return
	}
	// Reject outer unknown fields or non-canonical wire encodings when
	// allow_proto_filter_num is active (matching java-tron PbftBaseMessage.java:32-35
	// & Message.java:50-65). When proto filtering is off, Java preserves unknown
	// outer fields and still counts valid signatures.
	if isProtoFilterEnabled(h.chain) {
		if messageHasUnknownFields(msg.ProtoReflect()) || proto.Size(&msg) != len(payload) {
			h.recordRawDedup(payloadHash, now)
			return
		}
	}
	raw := msg.GetRawData()
	if raw == nil || len(raw.GetData()) > maxPbftDataSize {
		h.recordRawDedup(payloadHash, now)
		return
	}
	if isProtoFilterEnabled(h.chain) && messageHasUnknownFields(raw.ProtoReflect()) {
		h.recordRawDedup(payloadHash, now)
		return
	}

	msgType := raw.GetMsgType()
	dt := raw.GetDataType()
	if msgType != corepb.PBFTMessage_PREPARE && msgType != corepb.PBFTMessage_COMMIT {
		// PREPREPARE is local-only; VIEW_CHANGE / REQUEST / unknown enums are ignored on wire.
		h.recordRawDedup(payloadHash, now)
		return
	}
	if dt != corepb.PBFTMessage_BLOCK && dt != corepb.PBFTMessage_SRL {
		h.recordRawDedup(payloadHash, now)
		return
	}

	viewN := raw.GetViewN()
	if dt == corepb.PBFTMessage_BLOCK {
		if viewN < 0 || raw.GetEpoch() < 0 || len(raw.GetData()) != tcommon.HashLength {
			h.recordRawDedup(payloadHash, now)
			return
		}
		if h.chain != nil {
			headNum := h.chain.CurrentBlock().Number()
			if headNum > uint64(viewN) && headNum-uint64(viewN) > pbftBlockExpiry {
				return
			}
			if uint64(viewN) > headNum+pbftBlockFutureWindow {
				return
			}
		}
	} else {
		epoch := raw.GetEpoch()
		if epoch <= 0 || viewN != epoch {
			h.recordRawDedup(payloadHash, now)
			return
		}
		if h.chain != nil {
			interval := h.chain.BufferedDPInt64("maintenance_time_interval")
			nextMaint := h.chain.BufferedDPInt64("next_maintenance_time")
			if interval > 0 && interval <= math.MaxInt64/2 {
				minEpoch := int64(math.MinInt64)
				if nextMaint >= math.MinInt64+2*interval {
					minEpoch = nextMaint - 2*interval
				}
				maxEpoch := int64(math.MaxInt64)
				if nextMaint <= math.MaxInt64-2*interval {
					maxEpoch = nextMaint + 2*interval
				}
				if epoch < minEpoch || epoch > maxEpoch {
					return
				}
			}
		}
	}

	sig := msg.GetSignature()
	if len(sig) != 65 {
		h.recordRawDedup(payloadHash, now)
		return
	}

	rawBytes, err := proto.Marshal(raw)
	if err != nil {
		h.recordRawDedup(payloadHash, now)
		return
	}

	h.sigRecoverCalls.Add(1)
	srAddr, err := pbftSigToAddress(rawBytes, sig)
	if err != nil {
		h.recordRawDedup(payloadHash, now)
		return
	}

	// SR membership check (epoch-scoped raw witness list, matching java-tron
	// PbftManager.verifyMsg at PbftManager.java:104-113). Do NOT poison the
	// 30s rawDedup cache when a message for a strictly future epoch fails
	// membership before our local maintenance block lands; current/past epoch
	// non-SR payloads are deduped immediately to block ecrecover replay DoS.
	if !h.isSRMemberForEpoch(srAddr, raw.GetEpoch()) {
		curEpoch := int64(0)
		if h.chain != nil {
			curEpoch = h.chain.BufferedDPInt64("next_maintenance_time")
		}
		if curEpoch <= 0 || raw.GetEpoch() <= curEpoch {
			h.recordRawDedup(payloadHash, now)
		}
		return
	}
	h.recordRawDedup(payloadHash, now)

	// Global dedup check (includes msgType and payload data digest, with per-SR
	// per-slot variant cap to block equivocation relay flooding).
	dk := pbftDedupKeyWithEpoch(viewN, raw.GetEpoch(), dt, srAddr, msgType, raw.GetData())
	vk := pbftSlotVariantKey(viewN, dt, srAddr, msgType)
	now = time.Now()
	h.mu.Lock()
	if exp, seen := h.dedup[dk]; seen && now.Before(exp) {
		h.mu.Unlock()
		return
	}
	if h.dedupSlotVariants[vk] >= pbftDedupVariantsPerSlot {
		h.mu.Unlock()
		return
	}
	h.evictDedupLocked(now)
	h.dedup[dk] = now.Add(pbftDedupTTL)
	h.dedupSlotVariants[vk]++
	h.mu.Unlock()

	// Forward original bytes to all other handshaked peers, preparing transport
	// wrapping/compression at most once across the peer fanout.
	var prepared *p2p.PreparedMsg
	for _, p := range h.getPeers() {
		if p != peer {
			if prepared == nil {
				prepared = p2p.NewPreparedMsg(p2p.MsgPbftMsg, payload)
			}
			peerTrySendPrepared(p, prepared)
		}
	}

	// State machine dispatch.
	switch msgType {
	case corepb.PBFTMessage_PREPARE:
		h.onPrepare(raw, rawBytes, sig, srAddr)
	case corepb.PBFTMessage_COMMIT:
		h.onCommit(raw, rawBytes, sig, srAddr)
	}
}

func (h *PbftHandler) openSlotGenNoLock(no string) uint64 {
	if h.slotGen == nil {
		h.slotGen = make(map[string]uint64)
	}
	h.nextSlotGen++
	h.slotGen[no] = h.nextSlotGen
	return h.nextSlotGen
}

func pbftEpochMatchesProposal(dt corepb.PBFTMessage_DataType, preEpoch int64, hasEpoch bool, msgEpoch int64) bool {
	if !hasEpoch {
		return true
	}
	if dt == corepb.PBFTMessage_SRL {
		return preEpoch == msgEpoch
	}
	// For BLOCK messages, epoch == 0 is the proto3 omitted/default form (counted
	// in its own epoch=0 pbftVoteDataKey bucket); any explicit non-zero epoch
	// must match the active local PREPREPARE proposal epoch.
	if preEpoch > 0 && msgEpoch > 0 {
		return preEpoch == msgEpoch
	}
	return true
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
	h.onPrePrepareWithDedup(raw, rawBytes, sig, srAddr, isSwitch, "")
}

func (h *PbftHandler) onPrePrepareWithDedup(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address, isSwitch bool, selfDedupKey string) {
	viewN := raw.GetViewN()
	dt := raw.GetDataType()
	no := pbftNo(viewN, dt)
	dataHash := sha256.Sum256(raw.GetData())

	// Lock order: slotPersistMu[stripe] (outer) -> h.smMu (inner) -> h.mu (leaf).
	// Release stripe BEFORE replaying PREPAREs to avoid any reentrancy into persist.
	stripe := h.slotPersistLock(no)
	stripe.Lock()
	h.smMu.Lock()

	if isSwitch {
		// Match java-tron PbftMessageHandle.onPrePrepare (lines 108-113):
		// when a block is applied during a fork switch, clear prior PBFT state
		// for this slot and return without recording preVotes or emitting PREPARE.
		delete(h.completedSlots, no)
		h.removeNoLock(no)
		h.smMu.Unlock()
		stripe.Unlock()
		return
	}

	now := time.Now()
	if prevData, ok := h.preVotes[no]; ok {
		prevEpoch, hasEpoch := h.preEpochs[no]
		if bytes.Equal(prevData, raw.GetData()) && (!hasEpoch || prevEpoch == raw.GetEpoch()) {
			h.smMu.Unlock()
			stripe.Unlock()
			return // already seen PREPREPARE with same (data, epoch) for this slot
		}
		// Fork switch on the same slot: reset state before recording the new branch.
		delete(h.completedSlots, no)
		h.removeNoLock(no)
	} else if done, completed := h.completedSlots[no]; completed {
		if now.Sub(done.at) <= pbftSMTimeout && done.dataHash == dataHash && done.epoch == raw.GetEpoch() {
			h.smMu.Unlock()
			stripe.Unlock()
			return
		}
		delete(h.completedSlots, no)
	}
	if h.preEpochs == nil {
		h.preEpochs = make(map[string]int64)
	}
	h.preVotes[no] = append([]byte(nil), raw.GetData()...)
	h.preEpochs[no] = raw.GetEpoch()
	h.timeOuts[no] = now
	h.recordSelfDedupLocked(selfDedupKey, now)
	gen := h.openSlotGenNoLock(no)
	replayed := h.checkPrepareMsgCacheNoLock(no)
	beforeReplay := h.testBeforeReplayPre
	h.smMu.Unlock()
	stripe.Unlock()

	if beforeReplay != nil {
		beforeReplay(no)
	}

	for _, m := range replayed {
		h.onPrepareForSlot(m.raw, m.rawBytes, m.sig, m.srAddr, gen, dataHash, true)
	}

	// SR-side: emit PREPARE for every local SR. Mirrors java-tron's
	// PbftMessageHandle.onPrePrepare loop at line 128 which iterates
	// `getSrMinerList(epoch)` and forwards a PREPARE per miner.
	if h.producer != nil {
		h.producer.emitPrepareForSlot(raw, no, gen, dataHash)
	}
}

func (h *PbftHandler) onPrepare(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address) {
	h.onPrepareForSlot(raw, rawBytes, sig, srAddr, 0, [32]byte{}, false)
}

func (h *PbftHandler) onPrepareForSlot(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address, expectedGen uint64, expectedDataHash [32]byte, checkDataHash bool) {
	h.onPrepareForSlotWithDedup(raw, rawBytes, sig, srAddr, expectedGen, expectedDataHash, checkDataHash, "")
}

func (h *PbftHandler) onPrepareForSlotWithDedup(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address, expectedGen uint64, expectedDataHash [32]byte, checkDataHash bool, selfDedupKey string) {
	viewN := raw.GetViewN()
	epoch := raw.GetEpoch()
	dt := raw.GetDataType()
	no := pbftNo(viewN, dt)
	sk := smKey(viewN, dt, srAddr)
	dk := pbftVoteDataKey(viewN, epoch, dt, raw.GetData())

	h.smMu.Lock()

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
		// PREPREPARE hasn't arrived yet; cache this PREPARE (smKey LRU: max 1 per SR per slot).
		h.pareMsgCache.put(pbftCachedMsg{no: no, smKey: sk, raw: raw, rawBytes: rawBytes, sig: sig, srAddr: srAddr, added: now})
		h.recordSelfDedupLocked(selfDedupKey, now)
		h.smMu.Unlock()
		return
	}
	if !bytes.Equal(preData, raw.GetData()) {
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
	h.recordSelfDedupLocked(selfDedupKey, now)
	gen := h.slotGen[no]
	proposalHash := sha256.Sum256(preData)
	replayedCommits := h.checkCommitMsgCacheNoLock(sk)

	// Track whether this PREPARE pushed us over the agreement threshold,
	// so we can emit COMMIT after releasing smMu.
	emitCommit := false
	agreeThreshold := h.agreeNodeCount()
	if _, done := h.doneMsg[no]; !done {
		if h.agreePare[dk] == 0 {
			h.recordSlotDataKeyLocked(no, dk)
		}
		h.agreePare[dk]++
		if h.agreePare[dk] >= agreeThreshold {
			delete(h.agreePare, dk)
			h.doneMsg[no] = struct{}{}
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

	// SR-side: on quorum-of-PREPARE, emit COMMIT for every local SR. Mirrors
	// java-tron PbftMessageHandle.onPrepare's loop at line 173, always signing
	// our local PREPREPARE's authoritative proposal epoch when present.
	if emitCommit && h.producer != nil {
		commitParent := raw
		if hasEpoch && preEpoch > 0 && raw.GetEpoch() != preEpoch {
			cloned := proto.Clone(raw).(*corepb.PBFTMessage_Raw)
			cloned.Epoch = preEpoch
			commitParent = cloned
		}
		h.producer.emitCommitForSlot(commitParent, no, gen, proposalHash)
	}
}

func (h *PbftHandler) onCommit(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address) {
	h.onCommitForSlot(raw, rawBytes, sig, srAddr, 0)
}

func (h *PbftHandler) onCommitForSlot(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address, expectedGen uint64) {
	h.onCommitForSlotWithDedup(raw, rawBytes, sig, srAddr, expectedGen, "")
}

func (h *PbftHandler) onCommitForSlotWithDedup(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address, expectedGen uint64, selfDedupKey string) {
	viewN := raw.GetViewN()
	epoch := raw.GetEpoch()
	dt := raw.GetDataType()
	no := pbftNo(viewN, dt)
	sk := smKey(viewN, dt, srAddr)
	dk := pbftVoteDataKey(viewN, epoch, dt, raw.GetData())

	h.smMu.Lock()

	if expectedGen != 0 && h.slotGen[no] != expectedGen {
		h.smMu.Unlock()
		return
	}

	now := time.Now()
	if _, ok := h.pareVoteMap[sk]; !ok {
		// Drop late 20th..27th SR COMMITs for an already committed proposal in O(1)
		// without polluting commitMsgCache.
		if h.isSlotCompletedNoLock(no, dt, raw.GetData(), epoch, now) {
			h.smMu.Unlock()
			return
		}
		// PREPARE from this SR hasn't arrived yet; cache this COMMIT (smKey LRU: max 1 per SR per slot).
		h.commitMsgCache.put(pbftCachedMsg{no: no, smKey: sk, raw: raw, rawBytes: rawBytes, sig: sig, srAddr: srAddr, added: now})
		h.recordSelfDedupLocked(selfDedupKey, now)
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
	h.recordSelfDedupLocked(selfDedupKey, now)

	if h.agreeCommit[dk] == 0 {
		h.recordSlotDataKeyLocked(no, dk)
	}
	h.agreeCommit[dk]++
	h.dataSignCache[dk] = append(h.dataSignCache[dk], sig)

	var sigs [][]byte
	curGen := h.slotGen[no]
	shouldPersist := false
	if h.agreeCommit[dk] >= h.agreeNodeCount() {
		if h.persistingSlots == nil {
			h.persistingSlots = make(map[string]uint64)
		}
		if existingGen, busy := h.persistingSlots[no]; !busy || existingGen != curGen {
			h.persistingSlots[no] = curGen
			sigs = make([][]byte, len(h.dataSignCache[dk]))
			copy(sigs, h.dataSignCache[dk])
			shouldPersist = true
		} else {
			if h.persistRetryNeeded == nil {
				h.persistRetryNeeded = make(map[string]uint64)
			}
			h.persistRetryNeeded[no] = curGen
		}
	}
	beforePersist := h.testBeforePersist
	h.smMu.Unlock()

	if !shouldPersist {
		return
	}

	stripe := h.slotPersistLock(no)
	for {
		if beforePersist != nil {
			beforePersist(viewN)
		}

		// Serialize generation revalidation + durable write against concurrent
		// fork-switch supersession using per-slot stripe lock while keeping
		// h.smMu unlocked across Pebble I/O (lock order: stripe -> smMu).
		stripe.Lock()
		h.smMu.Lock()
		if h.slotGen[no] != curGen {
			if h.persistingSlots[no] == curGen {
				delete(h.persistingSlots, no)
			}
			if h.persistRetryNeeded[no] == curGen {
				delete(h.persistRetryNeeded, no)
			}
			h.smMu.Unlock()
			stripe.Unlock()
			return
		}
		preEpoch, hasPreEpoch := h.preEpochs[no]
		if preData, hasPre := h.preVotes[no]; !hasPre || !bytes.Equal(preData, raw.GetData()) || !pbftEpochMatchesProposal(dt, preEpoch, hasPreEpoch, epoch) {
			if h.persistingSlots[no] == curGen {
				delete(h.persistingSlots, no)
			}
			if h.persistRetryNeeded[no] == curGen {
				delete(h.persistRetryNeeded, no)
			}
			h.smMu.Unlock()
			stripe.Unlock()
			return
		}
		if h.sync != nil && (h.sync.IsSyncing() || h.sync.IsPaused()) {
			// Match java-tron PbftMessageHandle.java:210-216,265-284: discard
			// active voting state for this slot when rejecting persistence during
			// sync/pause (without marking completedSlots) so a late COMMIT after
			// sync ends cannot revive and persist the old proposal.
			h.removeNoLock(no)
			h.smMu.Unlock()
			stripe.Unlock()
			return
		}
		h.smMu.Unlock()

		outcome, _ := h.writeQuorumResult(raw, rawBytes, sigs)

		h.smMu.Lock()
		if h.slotGen[no] != curGen {
			if h.persistingSlots[no] == curGen {
				delete(h.persistingSlots, no)
			}
			if h.persistRetryNeeded[no] == curGen {
				delete(h.persistRetryNeeded, no)
			}
			h.smMu.Unlock()
			stripe.Unlock()
			return
		}
		if outcome == pbftPersistRetryable && h.persistRetryNeeded[no] == curGen && h.agreeCommit[dk] >= h.agreeNodeCount() {
			delete(h.persistRetryNeeded, no)
			sigs = make([][]byte, len(h.dataSignCache[dk]))
			copy(sigs, h.dataSignCache[dk])
			beforePersist = h.testBeforePersist
			h.smMu.Unlock()
			stripe.Unlock()
			continue
		}
		if h.persistingSlots[no] == curGen {
			delete(h.persistingSlots, no)
		}
		if h.persistRetryNeeded[no] == curGen {
			delete(h.persistRetryNeeded, no)
		}
		switch outcome {
		case pbftPersistSuccess:
			h.markCompletedNoLock(no, raw.GetData(), epoch, time.Now())
			h.removeNoLock(no)
		case pbftPersistObsolete:
			h.removeNoLock(no)
		case pbftPersistRetryable:
			// Retain quorum state so a subsequent commit vote or retry can
			// persist once canonical block data or storage becomes available.
		}
		h.smMu.Unlock()
		stripe.Unlock()
		return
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

// removeNoLock cleans all state for the given slot in O(k) time (caller holds smMu).
func (h *PbftHandler) removeNoLock(no string) {
	delete(h.preVotes, no)
	delete(h.preEpochs, no)
	delete(h.timeOuts, no)
	delete(h.doneMsg, no)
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

func (h *PbftHandler) writeQuorumResult(raw *corepb.PBFTMessage_Raw, rawBytes []byte, sigs [][]byte) (pbftPersistOutcome, error) {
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
