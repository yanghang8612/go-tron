package net

import (
	"bytes"
	"crypto/sha256"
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
	pbftDedupTTL          = 10 * time.Minute
	pbftDedupMaxSize      = 10000
	pbftBlockExpiry       = 20 // drop if headNum - viewN > this
	pbftBlockFutureWindow = 20 // drop if viewN - headNum > this
	maxPbftMsgSize        = 16 << 10
	maxPbftDataSize       = 4 << 10
	pbftGCInterval        = 1 * time.Second
	pbftSMTimeout         = 60 * time.Second
	pbftCacheTTL          = 2 * time.Minute
	pbftCacheMaxSize      = 10000
	pbftAgreeCount        = 19 // 27 * 2/3 + 1
	pbftMaxAgreeCount     = 27
)

// pbftCachedMsg holds a PBFT message that arrived out of order.
type pbftCachedMsg struct {
	raw      *corepb.PBFTMessage_Raw
	rawBytes []byte
	sig      []byte
	srAddr   tcommon.Address
	added    time.Time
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
	dedup map[string]time.Time

	// State machine (protected by smMu):
	preVotes       map[string][]byte     // key = no (viewN_dataType) → data hash/payload
	pareVoteMap    map[string]struct{}   // key = smKey (viewN_dataType_srAddrHex)
	commitVoteMap  map[string]struct{}   // key = smKey
	agreePare      map[string]int        // key = dataKey
	agreeCommit    map[string]int        // key = dataKey
	dataSignCache  map[string][][]byte   // key = dataKey → collected sigs
	slotSMKeys     map[string][]string   // key = no → smKeys recorded in pareVoteMap/commitVoteMap (O(1) cleanup)
	slotDataKeys   map[string][]string   // key = no → dataKeys recorded in agreePare/agreeCommit/dataSignCache
	pareMsgCache   []pbftCachedMsg       // PREPARE msgs before PREPREPARE (cap + TTL)
	commitMsgCache []pbftCachedMsg       // COMMIT msgs before PREPARE (cap + TTL)
	timeOuts       map[string]time.Time  // key = no → first PREPREPARE time
	doneMsg        map[string]struct{}   // key = no → slot has entered commit phase

	dispatchMu sync.RWMutex
	stopped    atomic.Bool
	stopOnce   sync.Once
	quit       chan struct{}
	wg         sync.WaitGroup

	// pbftActive sticks at true once AllowPbft flips on. The PBFT activation
	// flag is monotonic — once a proposal sets allow_pbft=1 the chain cannot
	// turn it off — so a one-shot atomic is sufficient and lets allowPBFT()
	// skip the DB read on every inbound PBFT message. Pre-activation we fall
	// through to a *single* buffered point read on the AllowPbft DP key
	// rather than the previous state.LoadDynamicProperties full scan, which
	// burned ~3.6% of CPU at h≈1.9M (per the inbound-PBFT-message profile).
	pbftActive atomic.Bool
	agreeCount atomic.Int32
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
	if !h.allowPBFT() {
		return
	}
	if h.sync != nil && (h.sync.IsSyncing() || h.sync.IsPaused()) {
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
	if !h.allowPBFT() {
		return
	}
	if h.sync != nil && (h.sync.IsSyncing() || h.sync.IsPaused()) {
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
	h.onPrePrepare(raw, rawBytes, nil, tcommon.Address{}, isSwitch)
}

// NewPbftHandler creates a PbftHandler. Call Start() to activate the GC loop.
func NewPbftHandler(chain *core.BlockChain, db ethdb.KeyValueStore, server *p2p.Server, sync *SyncService) *PbftHandler {
	h := &PbftHandler{
		chain:         chain,
		db:            db,
		server:        server,
		sync:          sync,
		dedup:         make(map[string]time.Time),
		preVotes:      make(map[string][]byte),
		pareVoteMap:   make(map[string]struct{}),
		commitVoteMap: make(map[string]struct{}),
		agreePare:     make(map[string]int),
		agreeCommit:   make(map[string]int),
		dataSignCache: make(map[string][][]byte),
		timeOuts:      make(map[string]time.Time),
		doneMsg:       make(map[string]struct{}),
		quit:          make(chan struct{}),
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
		select {
		case <-h.quit:
			return
		default:
		}
		h.HandleSelfPbftMsg(payload)
	}()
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
	defer h.mu.Unlock()
	for k, expiry := range h.dedup {
		if now.After(expiry) {
			delete(h.dedup, k)
		}
	}
}

func (h *PbftHandler) gcSMTimeout() {
	now := time.Now()
	h.smMu.Lock()
	defer h.smMu.Unlock()
	for no, start := range h.timeOuts {
		if now.Sub(start) > pbftSMTimeout {
			h.removeNoLock(no)
		}
	}
	// Evict stale msg cache entries
	h.pareMsgCache = evictCacheTTL(h.pareMsgCache, now)
	h.commitMsgCache = evictCacheTTL(h.commitMsgCache, now)
}

func evictCacheTTL(cache []pbftCachedMsg, now time.Time) []pbftCachedMsg {
	out := cache[:0]
	for _, m := range cache {
		if now.Sub(m.added) < pbftCacheTTL {
			out = append(out, m)
		}
	}
	clear(cache[len(out):])
	return out
}

func (h *PbftHandler) evictDedupLocked(now time.Time) {
	if len(h.dedup) < pbftDedupMaxSize {
		return
	}
	for k, expiry := range h.dedup {
		if now.After(expiry) {
			delete(h.dedup, k)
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
		delete(h.dedup, oldestKey)
	}
}

func (h *PbftHandler) allowPBFT() bool {
	if h.pbftActive.Load() {
		return true
	}
	if h.chain.BufferedDPInt64("allow_pbft") >= 1 {
		// Cache permanently only once allow_pbft is solidified (solid >= head,
		// including genesis where solid==head==0); while head > solid, re-read
		// dynamically so a fork removing the activating proposal cannot leave
		// PBFT traffic permanently enabled.
		solid := h.chain.BufferedDPInt64("latest_solidified_block_num")
		if solid < 0 {
			solid = 0
		}
		if head := h.chain.CurrentBlock(); head == nil || uint64(solid) >= head.Number() {
			h.pbftActive.Store(true)
		}
		return true
	}
	return false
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
	d := sha256.Sum256(data)
	return fmt.Sprintf("%d_%v_%x_%v_%x", viewN, dt, srAddr, msgType, d[:8])
}

// pbftDataKey identifies a specific epoch + data value for quorum counting.
// The prefix MUST be pbftNo(viewN, dt) + "_" (matching java-tron
// PbftBaseMessage.getDataKey = getNo() + "_" + hex(data)) so slot cleanup
// reliably evicts all entries for a slot.
func pbftDataKey(viewN, epoch int64, dt corepb.PBFTMessage_DataType, data []byte) string {
	return fmt.Sprintf("%d_%v_%d_%x", viewN, dt, epoch, data)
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
	if !h.allowPBFT() {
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
	dk := pbftDedupKey(raw.GetViewN(), raw.GetDataType(), srAddr, raw.GetMsgType(), raw.GetData())
	now := time.Now()
	h.mu.Lock()
	h.evictDedupLocked(now)
	h.dedup[dk] = now.Add(pbftDedupTTL)
	h.mu.Unlock()
	switch raw.GetMsgType() {
	case corepb.PBFTMessage_PREPREPARE:
		h.onPrePrepare(raw, rawBytes, sig, srAddr, false)
	case corepb.PBFTMessage_PREPARE:
		h.onPrepare(raw, rawBytes, sig, srAddr)
	case corepb.PBFTMessage_COMMIT:
		h.onCommit(raw, rawBytes, sig, srAddr)
	}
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

	var msg corepb.PBFTMessage
	if err := proto.Unmarshal(payload, &msg); err != nil {
		return
	}
	// Reject outer unknown fields or non-canonical wire encodings when
	// allow_proto_filter_num is active (matching java-tron PbftBaseMessage.java:32-35
	// & Message.java:50-65). When proto filtering is off, Java preserves unknown
	// outer fields and still counts valid signatures.
	if isProtoFilterEnabled(h.chain) {
		if messageHasUnknownFields(msg.ProtoReflect()) || proto.Size(&msg) != len(payload) {
			return
		}
	}
	raw := msg.GetRawData()
	if raw == nil || len(raw.GetData()) > maxPbftDataSize {
		return
	}
	if isProtoFilterEnabled(h.chain) && messageHasUnknownFields(raw.ProtoReflect()) {
		return
	}

	msgType := raw.GetMsgType()
	dt := raw.GetDataType()
	if msgType != corepb.PBFTMessage_PREPARE && msgType != corepb.PBFTMessage_COMMIT {
		// PREPREPARE is local-only; VIEW_CHANGE / REQUEST / unknown enums are ignored on wire.
		return
	}
	if dt != corepb.PBFTMessage_BLOCK && dt != corepb.PBFTMessage_SRL {
		return
	}

	viewN := raw.GetViewN()
	if dt == corepb.PBFTMessage_BLOCK {
		if viewN < 0 || len(raw.GetData()) != tcommon.HashLength {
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
		return
	}

	rawBytes, err := proto.Marshal(raw)
	if err != nil {
		return
	}

	srAddr, err := pbftSigToAddress(rawBytes, sig)
	if err != nil {
		return
	}

	// SR membership check (epoch-scoped + delegated witness resolution).
	if !h.isSRMemberForEpoch(srAddr, raw.GetEpoch()) {
		return
	}

	// Global dedup check (includes msgType and payload data digest).
	dk := pbftDedupKey(viewN, dt, srAddr, msgType, raw.GetData())
	now := time.Now()
	h.mu.Lock()
	if exp, seen := h.dedup[dk]; seen && now.Before(exp) {
		h.mu.Unlock()
		return
	}
	h.evictDedupLocked(now)
	h.dedup[dk] = now.Add(pbftDedupTTL)
	h.mu.Unlock()

	// Forward original bytes to all other handshaked peers.
	for _, p := range h.getPeers() {
		if p != peer {
			p.Send(p2p.MsgPbftMsg, payload)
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

func (h *PbftHandler) onPrePrepare(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address, isSwitch bool) {
	viewN := raw.GetViewN()
	dt := raw.GetDataType()
	no := pbftNo(viewN, dt)

	h.smMu.Lock()

	if isSwitch {
		// Match java-tron PbftMessageHandle.onPrePrepare (lines 108-113):
		// when a block is applied during a fork switch, clear prior PBFT state
		// for this slot and return without recording preVotes or emitting PREPARE.
		h.removeNoLock(no)
		h.smMu.Unlock()
		return
	}

	if prevData, ok := h.preVotes[no]; ok {
		if bytes.Equal(prevData, raw.GetData()) {
			h.smMu.Unlock()
			return // already seen PREPREPARE with same data for this slot
		}
		// Fork switch on the same slot: reset state before recording the new branch.
		h.removeNoLock(no)
	}
	h.preVotes[no] = append([]byte(nil), raw.GetData()...)
	h.timeOuts[no] = time.Now()
	replayed := h.checkPrepareMsgCacheNoLock(no)
	h.smMu.Unlock()

	for _, m := range replayed {
		h.onPrepare(m.raw, m.rawBytes, m.sig, m.srAddr)
	}

	// SR-side: emit PREPARE for every local SR. Mirrors java-tron's
	// PbftMessageHandle.onPrePrepare loop at line 128 which iterates
	// `getSrMinerList(epoch)` and forwards a PREPARE per miner.
	if h.producer != nil {
		h.producer.EmitPrepare(raw)
	}
}

func (h *PbftHandler) onPrepare(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address) {
	viewN := raw.GetViewN()
	epoch := raw.GetEpoch()
	dt := raw.GetDataType()
	no := pbftNo(viewN, dt)
	sk := smKey(viewN, dt, srAddr)
	dk := pbftDataKey(viewN, epoch, dt, raw.GetData())

	h.smMu.Lock()

	if _, ok := h.preVotes[no]; !ok {
		// PREPREPARE hasn't arrived yet; cache this PREPARE.
		if len(h.pareMsgCache) < pbftCacheMaxSize {
			h.pareMsgCache = append(h.pareMsgCache, pbftCachedMsg{raw: raw, rawBytes: rawBytes, sig: sig, srAddr: srAddr, added: time.Now()})
		}
		h.smMu.Unlock()
		return
	}
	if _, ok := h.pareVoteMap[sk]; ok {
		h.smMu.Unlock()
		return // already counted this SR's PREPARE
	}
	h.pareVoteMap[sk] = struct{}{}
	h.recordSlotSMKeyLocked(no, sk)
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
	h.smMu.Unlock()

	for _, m := range replayedCommits {
		h.onCommit(m.raw, m.rawBytes, m.sig, m.srAddr)
	}

	// SR-side: on quorum-of-PREPARE, emit COMMIT for every local SR. Mirrors
	// java-tron PbftMessageHandle.onPrepare's loop at line 173.
	if emitCommit && h.producer != nil {
		h.producer.EmitCommit(raw)
	}
}

func (h *PbftHandler) onCommit(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address) {
	viewN := raw.GetViewN()
	epoch := raw.GetEpoch()
	dt := raw.GetDataType()
	no := pbftNo(viewN, dt)
	sk := smKey(viewN, dt, srAddr)
	dk := pbftDataKey(viewN, epoch, dt, raw.GetData())

	h.smMu.Lock()
	defer h.smMu.Unlock()

	if _, ok := h.pareVoteMap[sk]; !ok {
		// PREPARE from this SR hasn't arrived yet; cache this COMMIT.
		if len(h.commitMsgCache) < pbftCacheMaxSize {
			h.commitMsgCache = append(h.commitMsgCache, pbftCachedMsg{raw: raw, rawBytes: rawBytes, sig: sig, srAddr: srAddr, added: time.Now()})
		}
		return
	}
	if _, ok := h.commitVoteMap[sk]; ok {
		return // already counted this SR's COMMIT
	}
	h.commitVoteMap[sk] = struct{}{}
	h.recordSlotSMKeyLocked(no, sk)

	if h.agreeCommit[dk] == 0 {
		h.recordSlotDataKeyLocked(no, dk)
	}
	h.agreeCommit[dk]++
	h.dataSignCache[dk] = append(h.dataSignCache[dk], sig)

	if h.agreeCommit[dk] >= h.agreeNodeCount() {
		sigs := make([][]byte, len(h.dataSignCache[dk]))
		copy(sigs, h.dataSignCache[dk])
		h.removeNoLock(no)
		h.writeQuorumResult(raw, rawBytes, sigs)
	}
}

func (h *PbftHandler) checkPrepareMsgCacheNoLock(no string) []pbftCachedMsg {
	pre := no + "_"
	remaining := h.pareMsgCache[:0]
	var matched []pbftCachedMsg
	for _, m := range h.pareMsgCache {
		if strings.HasPrefix(smKey(m.raw.GetViewN(), m.raw.GetDataType(), m.srAddr), pre) {
			matched = append(matched, m)
		} else {
			remaining = append(remaining, m)
		}
	}
	clear(h.pareMsgCache[len(remaining):])
	h.pareMsgCache = remaining
	return matched
}

func (h *PbftHandler) checkCommitMsgCacheNoLock(sk string) []pbftCachedMsg {
	remaining := h.commitMsgCache[:0]
	var matched []pbftCachedMsg
	for _, m := range h.commitMsgCache {
		if smKey(m.raw.GetViewN(), m.raw.GetDataType(), m.srAddr) == sk {
			matched = append(matched, m)
		} else {
			remaining = append(remaining, m)
		}
	}
	clear(h.commitMsgCache[len(remaining):])
	h.commitMsgCache = remaining
	return matched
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
	delete(h.timeOuts, no)
	delete(h.doneMsg, no)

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

func (h *PbftHandler) writeQuorumResult(raw *corepb.PBFTMessage_Raw, rawBytes []byte, sigs [][]byte) {
	result := &corepb.PBFTCommitResult{
		Data:      rawBytes,
		Signature: sigs,
	}
	viewN := raw.GetViewN()
	switch raw.GetDataType() {
	case corepb.PBFTMessage_BLOCK:
		if viewN < 0 || h.chain == nil {
			return
		}
		head := h.chain.CurrentBlock()
		if head == nil || uint64(viewN) > head.Number() {
			return
		}
		bid, ok := h.chain.BlockIDByNumber(uint64(viewN))
		if !ok || !bytes.Equal(bid.Hash[:], raw.GetData()) {
			return
		}
		rawdb.WriteBlockSignData(h.db, viewN, result)
		rawdb.WriteLatestPbftBlockNum(h.db, viewN)
		pbftLog.Debug("PBFT quorum persisted", "type", "BLOCK", "viewN", viewN, "sigs", len(sigs))
	case corepb.PBFTMessage_SRL:
		rawdb.WriteSrSignData(h.db, raw.GetEpoch(), result)
		pbftLog.Debug("PBFT quorum persisted", "type", "SRL", "epoch", raw.GetEpoch(), "sigs", len(sigs))
	}
}
