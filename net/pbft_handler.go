package net

import (
	"crypto/sha256"
	"fmt"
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
	pbftDedupTTL     = 10 * time.Minute
	pbftDedupMaxSize = 10000
	pbftBlockExpiry  = 20 // drop if headNum - viewN > this
	pbftGCInterval   = 1 * time.Second
	pbftSMTimeout    = 60 * time.Second
	pbftCacheTTL      = 2 * time.Minute
	pbftCacheMaxSize  = 10000
	pbftAgreeCount    = 19 // 27 * 2/3 + 1
	pbftMaxAgreeCount = 27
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
	preVotes      map[string]struct{}   // key = no (viewN_dataType)
	pareVoteMap   map[string]struct{}   // key = smKey (viewN_dataType_srAddrHex)
	commitVoteMap map[string]struct{}   // key = smKey
	agreePare     map[string]int        // key = dataKey
	agreeCommit   map[string]int        // key = dataKey
	dataSignCache map[string][][]byte   // key = dataKey → collected sigs
	pareMsgCache  []pbftCachedMsg       // PREPARE msgs before PREPREPARE (cap + TTL)
	commitMsgCache []pbftCachedMsg      // COMMIT msgs before PREPARE (cap + TTL)
	timeOuts      map[string]time.Time  // key = no → first PREPREPARE time
	doneMsg       map[string]struct{}   // key = no → slot has entered commit phase

	quit chan struct{}
	wg   sync.WaitGroup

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
	if h == nil || block == nil || h.chain == nil {
		return
	}
	if !h.allowPBFT() {
		return
	}
	if h.sync != nil && (h.sync.IsSyncing() || h.sync.IsPaused()) {
		return
	}
	id := block.ID()
	raw := &corepb.PBFTMessage_Raw{
		MsgType:  corepb.PBFTMessage_PREPREPARE,
		DataType: corepb.PBFTMessage_BLOCK,
		ViewN:    int64(block.Number()),
		Epoch:    h.chain.NextMaintenanceTime(),
		Data:     id.Hash[:],
	}
	rawBytes, err := proto.Marshal(raw)
	if err != nil {
		return
	}
	h.onPrePrepare(raw, rawBytes, nil, tcommon.Address{})
}

// OnMaintenance generates a local-only SRL PREPREPARE at a maintenance boundary
// (matching java-tron PbftManager.srPrePrepare). PREPREPARE stays local; SRs
// respond via onPrePrepare with signed SRL PREPARE messages.
func (h *PbftHandler) OnMaintenance(block *types.Block, newWitnesses []tcommon.Address) {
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
	epoch := h.chain.NextMaintenanceTime()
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
	h.onPrePrepare(raw, rawBytes, nil, tcommon.Address{})
}

// NewPbftHandler creates a PbftHandler. Call Start() to activate the GC loop.
func NewPbftHandler(chain *core.BlockChain, db ethdb.KeyValueStore, server *p2p.Server, sync *SyncService) *PbftHandler {
	h := &PbftHandler{
		chain:         chain,
		db:            db,
		server:        server,
		sync:          sync,
		dedup:         make(map[string]time.Time),
		preVotes:      make(map[string]struct{}),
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
	h.wg.Add(1)
	go h.gcLoop()
	return nil
}

// Stop signals the GC goroutine to exit and waits for it. Satisfies node.Lifecycle.
func (h *PbftHandler) Stop() error {
	close(h.quit)
	h.wg.Wait()
	return nil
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
	return out
}

func (h *PbftHandler) allowPBFT() bool {
	if h.pbftActive.Load() {
		return true
	}
	// One buffered point read on the AllowPbft key — versus the previous
	// LoadDynamicProperties full scan that this hot path used to do on every
	// inbound PBFT message. The buffer overlay surfaces the activation write
	// before solidified-flush lands it on disk (mainnet 27-SR DPoS keeps a
	// ~19-block window between head and solidified). Once active, the atomic
	// short-circuits every future call. Note that forks.IsActive(AllowPbft,
	// ...) reduces to `dp.Get("allow_pbft") != 0` — blockNum is unused —
	// so the direct int compare is semantically identical.
	if h.chain.BufferedDPInt64("allow_pbft") >= 1 {
		h.pbftActive.Store(true)
		return true
	}
	return false
}

// pbftSigToAddress recovers the SR address from a PBFT signature.
// hash = SHA-256(rawDataBytes); signature is 65-byte secp256k1 (r|s|v).
// java-tron encodes v as 27/28 (Ethereum-style recovery ID);
// crypto.SigToAddressJavaCompat expects v in {0, 1}.
func pbftSigToAddress(rawDataBytes, sig []byte) (tcommon.Address, error) {
	if len(sig) != 65 {
		return tcommon.Address{}, fmt.Errorf("invalid pbft signature length %d, want 65", len(sig))
	}
	var norm [65]byte
	copy(norm[:], sig)
	if norm[64] >= 27 {
		norm[64] -= 27
	}
	hash := sha256.Sum256(rawDataBytes)
	return crypto.SigToAddressJavaCompat(hash[:], norm[:])
}

// pbftCandidateWitnesses returns the current and previous active witnesses
// eligible for PBFT signing and quorum validation. Live chains track witnesses
// on BlockChain's rooted active-witness cache; unit tests that stage shuffled
// witness lists directly in rawdb without a witness-seeded genesis fall back to
// rawdb readers.
func pbftCandidateWitnesses(chain *core.BlockChain, db ethdb.KeyValueReader) []tcommon.Address {
	var current, previous []tcommon.Address
	if chain != nil {
		current = chain.ActiveWitnesses()
		previous = chain.PreviousActiveWitnesses()
	}
	if len(current) == 0 && db != nil {
		current = rawdb.ReadShuffledWitnesses(db)
	}
	if len(previous) == 0 && db != nil {
		previous = rawdb.ReadPreviousShuffledWitnesses(db)
	}
	seen := make(map[tcommon.Address]struct{}, len(current)+len(previous))
	out := make([]tcommon.Address, 0, len(current)+len(previous))
	for _, list := range [][]tcommon.Address{current, previous} {
		for _, w := range list {
			if _, ok := seen[w]; ok {
				continue
			}
			seen[w] = struct{}{}
			out = append(out, w)
		}
	}
	return out
}

func (h *PbftHandler) isSRMember(addr tcommon.Address) bool {
	for _, w := range pbftCandidateWitnesses(h.chain, h.db) {
		if w == addr {
			return true
		}
	}
	return false
}

// pbftDedupKey includes msgType: one (SR, slot, msgType) only processed once.
func pbftDedupKey(viewN int64, dt corepb.PBFTMessage_DataType, srAddr tcommon.Address, msgType corepb.PBFTMessage_MsgType) string {
	return fmt.Sprintf("%d_%v_%x_%v", viewN, dt, srAddr, msgType)
}

// pbftDataKey identifies a specific data value for quorum counting.
func pbftDataKey(viewN int64, dt corepb.PBFTMessage_DataType, data []byte) string {
	return fmt.Sprintf("%d_%v_%x", viewN, dt, data)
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
	switch raw.GetMsgType() {
	case corepb.PBFTMessage_PREPREPARE:
		h.onPrePrepare(raw, rawBytes, sig, srAddr)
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
	if h.sync != nil && h.sync.IsSyncing() {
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

	viewN := raw.GetViewN()
	dt := raw.GetDataType()
	msgType := raw.GetMsgType()

	// Expiry check.
	if viewN < 0 {
		return
	}
	if dt == corepb.PBFTMessage_BLOCK {
		headNum := h.chain.CurrentBlock().Number()
		if headNum > uint64(viewN) && headNum-uint64(viewN) > pbftBlockExpiry {
			return
		}
	} else if dt == corepb.PBFTMessage_SRL {
		dp := h.chain.DynProps()
		epoch := raw.GetEpoch()
		interval := dp.MaintenanceTimeInterval()
		nextMaint := dp.NextMaintenanceTime()
		if interval > 0 && nextMaint-epoch > 2*interval {
			return
		}
	}

	// SR membership check.
	if !h.isSRMember(srAddr) {
		return
	}

	// Global dedup check (includes msgType).
	dk := pbftDedupKey(viewN, dt, srAddr, msgType)
	now := time.Now()
	h.mu.Lock()
	if exp, seen := h.dedup[dk]; seen && now.Before(exp) {
		h.mu.Unlock()
		return
	}
	if len(h.dedup) < pbftDedupMaxSize {
		h.dedup[dk] = now.Add(pbftDedupTTL)
	}
	h.mu.Unlock()

	// Forward original bytes to all other handshaked peers.
	for _, p := range h.getPeers() {
		if p != peer {
			p.Send(p2p.MsgPbftMsg, payload)
		}
	}

	// State machine dispatch.
	switch msgType {
	case corepb.PBFTMessage_PREPREPARE:
		h.onPrePrepare(raw, rawBytes, sig, srAddr)
	case corepb.PBFTMessage_PREPARE:
		h.onPrepare(raw, rawBytes, sig, srAddr)
	case corepb.PBFTMessage_COMMIT:
		h.onCommit(raw, rawBytes, sig, srAddr)
	// VIEW_CHANGE and REQUEST are no-ops in java-tron; skip.
	}
}

func (h *PbftHandler) onPrePrepare(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address) {
	viewN := raw.GetViewN()
	dt := raw.GetDataType()
	no := pbftNo(viewN, dt)

	h.smMu.Lock()

	// isSwitch not in proto; full node never receives it as true.
	if _, ok := h.preVotes[no]; ok {
		h.smMu.Unlock()
		return // already seen PREPREPARE for this slot
	}
	h.preVotes[no] = struct{}{}
	h.timeOuts[no] = time.Now()
	h.checkPrepareMsgCacheNoLock(no)
	h.smMu.Unlock()

	// SR-side: emit PREPARE for every local SR. Mirrors java-tron's
	// PbftMessageHandle.onPrePrepare loop at line 128 which iterates
	// `getSrMinerList(epoch)` and forwards a PREPARE per miner.
	if h.producer != nil {
		h.producer.EmitPrepare(raw)
	}
}

func (h *PbftHandler) onPrepare(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address) {
	viewN := raw.GetViewN()
	dt := raw.GetDataType()
	no := pbftNo(viewN, dt)
	sk := smKey(viewN, dt, srAddr)
	dk := pbftDataKey(viewN, dt, raw.GetData())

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
	h.checkCommitMsgCacheNoLock(no)

	// Track whether this PREPARE pushed us over the agreement threshold,
	// so we can emit COMMIT after releasing smMu.
	emitCommit := false
	agreeThreshold := h.agreeNodeCount()
	if _, done := h.doneMsg[no]; !done {
		h.agreePare[dk]++
		if h.agreePare[dk] >= agreeThreshold {
			delete(h.agreePare, dk)
			h.doneMsg[no] = struct{}{}
			emitCommit = true
		}
	}
	h.smMu.Unlock()

	// SR-side: on quorum-of-PREPARE, emit COMMIT for every local SR. Mirrors
	// java-tron PbftMessageHandle.onPrepare's loop at line 173.
	if emitCommit && h.producer != nil {
		h.producer.EmitCommit(raw)
	}
}

func (h *PbftHandler) onCommit(raw *corepb.PBFTMessage_Raw, rawBytes, sig []byte, srAddr tcommon.Address) {
	viewN := raw.GetViewN()
	dt := raw.GetDataType()
	no := pbftNo(viewN, dt)
	sk := smKey(viewN, dt, srAddr)
	dk := pbftDataKey(viewN, dt, raw.GetData())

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

	h.agreeCommit[dk]++
	h.dataSignCache[dk] = append(h.dataSignCache[dk], sig)

	if h.agreeCommit[dk] >= h.agreeNodeCount() {
		sigs := make([][]byte, len(h.dataSignCache[dk]))
		copy(sigs, h.dataSignCache[dk])
		h.removeNoLock(no)
		h.writeQuorumResult(raw, rawBytes, sigs)
	}
}

func (h *PbftHandler) checkPrepareMsgCacheNoLock(no string) {
	pre := no + "_"
	remaining := h.pareMsgCache[:0]
	for _, m := range h.pareMsgCache {
		if strings.HasPrefix(smKey(m.raw.GetViewN(), m.raw.GetDataType(), m.srAddr), pre) {
			go h.onPrepare(m.raw, m.rawBytes, m.sig, m.srAddr) // unlock before re-entry
		} else {
			remaining = append(remaining, m)
		}
	}
	h.pareMsgCache = remaining
}

func (h *PbftHandler) checkCommitMsgCacheNoLock(no string) {
	pre := no + "_"
	remaining := h.commitMsgCache[:0]
	for _, m := range h.commitMsgCache {
		if strings.HasPrefix(smKey(m.raw.GetViewN(), m.raw.GetDataType(), m.srAddr), pre) {
			go h.onCommit(m.raw, m.rawBytes, m.sig, m.srAddr)
		} else {
			remaining = append(remaining, m)
		}
	}
	h.commitMsgCache = remaining
}

// removeNoLock cleans all state for the given slot (caller holds smMu).
func (h *PbftHandler) removeNoLock(no string) {
	pre := no + "_"
	delete(h.preVotes, no)
	delete(h.timeOuts, no)
	delete(h.doneMsg, no)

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

func (h *PbftHandler) writeQuorumResult(raw *corepb.PBFTMessage_Raw, rawBytes []byte, sigs [][]byte) {
	result := &corepb.PBFTCommitResult{
		Data:      rawBytes,
		Signature: sigs,
	}
	viewN := raw.GetViewN()
	switch raw.GetDataType() {
	case corepb.PBFTMessage_BLOCK:
		rawdb.WriteBlockSignData(h.db, viewN, result)
		rawdb.WriteLatestPbftBlockNum(h.db, viewN)
		pbftLog.Debug("PBFT quorum persisted", "type", "BLOCK", "viewN", viewN, "sigs", len(sigs))
	case corepb.PBFTMessage_SRL:
		rawdb.WriteSrSignData(h.db, raw.GetEpoch(), result)
		pbftLog.Debug("PBFT quorum persisted", "type", "SRL", "epoch", raw.GetEpoch(), "sigs", len(sigs))
	}
}
