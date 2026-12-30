package net

import (
	"bytes"
	"crypto/sha256"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

const (
	pbftCommitCacheTTL          = 10 * time.Minute
	pbftCommitCacheMaxSize      = 200
	pbftCommitUnverifiedMaxSize = 32
	pbftCommitRawDedupTTL       = 30 * time.Second
	pbftCommitRawDedupMaxSize   = 4096
	pbftCommitBlockPastWindow   = 128
	pbftCommitBlockFutureWindow = 20000
	pbftCommitSRLMinSpanMs      = int64(pbftCommitBlockFutureWindow) * 3000
)

type commitCacheEntry struct {
	result      *corepb.PBFTCommitResult
	raw         *corepb.PBFTMessage_Raw
	extData     []byte
	added       time.Time
	verified    bool
	futureEpoch bool
	hash        [32]byte
	alternative *commitCacheEntry
}

// PbftDataSyncHandler processes PBFT_COMMIT_MSG (0x14) messages: cache pre-
// aggregated commit results and validate them when a matching block is inserted.
type PbftDataSyncHandler struct {
	pbftLifecycle
	shared     *pbftChain
	lastBlock  *types.Block
	mu         sync.Mutex
	blockCache map[int64]*commitCacheEntry // viewN → BLOCK entry
	srlCache   map[int64]*commitCacheEntry // epoch → SRL entry

	rawDedupMu sync.Mutex
	rawDedup   map[[32]byte]time.Time

	chain *core.BlockChain
	db    ethdb.KeyValueStore
	sync  *SyncService

	// nowFunc allows deterministic time control in unit tests (defaults to time.Now).
	nowFunc func() time.Time

	// pbftActive sticks at true once AllowPbft is solidified (solid >= head).
	pbftActive     atomic.Bool
	agreeCount     atomic.Int32
	validSignCalls atomic.Uint64
}

// NewPbftDataSyncHandler creates a handler. It must be wired into BlockChain's
// AddBlockHook so ProcessOnBlock is called after each InsertBlock.
func NewPbftDataSyncHandler(chain *core.BlockChain, db ethdb.KeyValueStore) *PbftDataSyncHandler {
	h := &PbftDataSyncHandler{
		pbftLifecycle: pbftLifecycle{quit: make(chan struct{})}, shared: pbftChainFor(chain),
		blockCache: make(map[int64]*commitCacheEntry),
		srlCache:   make(map[int64]*commitCacheEntry),
		rawDedup:   make(map[[32]byte]time.Time),
		chain:      chain,
		db:         db,
	}
	h.agreeCount.Store(pbftAgreeCount)
	h.shared.register(h.onRewind)
	return h
}

func (h *PbftDataSyncHandler) now() time.Time {
	if h != nil && h.nowFunc != nil {
		return h.nowFunc()
	}
	return time.Now()
}

// SetAgreeNodeCount configures the PBFT signature quorum count (0 → default 19,
// clamped at pbftMaxAgreeCount). Mirrors java-tron node.agreeNodeCount.
func (h *PbftDataSyncHandler) SetAgreeNodeCount(n int) {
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

func (h *PbftDataSyncHandler) agreeNodeCount() int {
	if h == nil {
		return pbftAgreeCount
	}
	if n := int(h.agreeCount.Load()); n > 0 {
		return n
	}
	return pbftAgreeCount
}

// Start also enforces the steady-state quota when sync ends during idle time.
func (h *PbftDataSyncHandler) Start() error {
	return h.start(func() {
		tick := time.NewTicker(pbftGCInterval)
		defer tick.Stop()
		for {
			select {
			case <-h.quit:
				return
			case <-tick.C:
				h.trim()
			}
		}
	})
}

func (h *PbftDataSyncHandler) onRewind(lca uint64, removed []int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lastBlock = nil
	for k := range h.blockCache {
		if uint64(k) > lca {
			delete(h.blockCache, k)
		}
	}
	next := h.chain.BufferedDPInt64("next_maintenance_time")
	for ep := range h.srlCache {
		if ep > next || slices.Contains(removed, ep) {
			delete(h.srlCache, ep)
		}
	}
	h.rawDedupMu.Lock()
	clear(h.rawDedup)
	h.rawDedupMu.Unlock()
}

func (h *PbftDataSyncHandler) isRawDuplicate(payloadHash [32]byte, now time.Time) bool {
	h.rawDedupMu.Lock()
	defer h.rawDedupMu.Unlock()
	if exp, ok := h.rawDedup[payloadHash]; ok && now.Before(exp) {
		return true
	}
	return false
}

func (h *PbftDataSyncHandler) recordRawDedup(payloadHash [32]byte, now time.Time) {
	h.rawDedupMu.Lock()
	defer h.rawDedupMu.Unlock()
	if h.rawDedup == nil {
		h.rawDedup = make(map[[32]byte]time.Time)
	}
	if _, exists := h.rawDedup[payloadHash]; !exists && len(h.rawDedup) >= pbftCommitRawDedupMaxSize {
		for k, exp := range h.rawDedup {
			if !now.Before(exp) {
				delete(h.rawDedup, k)
			}
		}
		if len(h.rawDedup) >= pbftCommitRawDedupMaxSize {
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
	h.rawDedup[payloadHash] = now.Add(pbftCommitRawDedupTTL)
}

func plausibleProof(s pbftSnapshot, raw *corepb.PBFTMessage_Raw) bool {
	view, epoch := raw.ViewN, raw.Epoch
	if s.head == nil || view < 0 || epoch <= 0 || raw.MsgType != corepb.PBFTMessage_COMMIT || len(raw.Data) > maxPbftDataSize {
		return false
	}
	span := int64(math.MaxInt64)
	if s.interval > 0 && s.interval <= math.MaxInt64/4 {
		span = max(4*s.interval, pbftCommitSRLMinSpanMs)
	}
	if !pbftInEpochWindow(s.next, epoch, span) && epoch != s.before {
		return false
	}
	switch raw.DataType {
	case corepb.PBFTMessage_BLOCK:
		head, n := s.head.Number(), uint64(view)
		if len(raw.Data) != tcommon.HashLength || n > head && n-head > pbftCommitBlockFutureWindow || n < head && head-n > pbftCommitBlockPastWindow {
			return false
		}
		// The grid advances monotonically. An applied block cannot be from
		// a future epoch, nor can a future block precede our current grid.
		if s.next > 0 && (n <= head && epoch > s.next || n > head && epoch < s.next) {
			return false
		}
		if want, known := s.blockEpoch(n); known {
			return epoch == want
		}
		return true
	case corepb.PBFTMessage_SRL:
		return view == epoch
	}
	return false
}

// SetSyncService wires the SyncService so HandleCommitMsg can recognize
// active cross-maintenance sync bursts when admitting future-epoch 0x14 proofs.
func (h *PbftDataSyncHandler) SetSyncService(ss *SyncService) {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.sync = ss
	h.mu.Unlock()
	h.trim()
}

func (h *PbftDataSyncHandler) isSyncing() bool {
	h.mu.Lock()
	ss := h.sync
	h.mu.Unlock()
	return ss != nil && ss.IsSyncing()
}

func (h *PbftDataSyncHandler) HandleCommitMsg(_ *p2p.Peer, payload []byte) {
	if h == nil || !h.enter() {
		return
	}
	defer h.wg.Done()
	if len(payload) == 0 || len(payload) > maxPbftMsgSize {
		return
	}
	s, ok := readPbftSnapshot(h.chain, h.db)
	if !ok || !s.active(&h.pbftActive) {
		return
	}
	now, hash := h.now(), s.rawKey(payload)
	if h.isRawDuplicate(hash, now) {
		return
	}
	result := new(corepb.PBFTCommitResult)
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(payload, result); err != nil {
		return
	}
	if len(result.Signature) < h.agreeNodeCount() || len(result.Signature) > pbftMaxAgreeCount {
		return
	}
	raw := new(corepb.PBFTMessage_Raw)
	if err := proto.Unmarshal(result.Data, raw); err != nil || !plausibleProof(s, raw) {
		return
	}
	origUnknown := slices.Clone(raw.ProtoReflect().GetUnknown())
	var err error
	result.Data, err = canonicalPbftRaw(raw)
	if err != nil {
		return
	}
	var extData []byte
	if !s.filter {
		_, extData, _ = canonicalPbftRawWithBoundedUnknown(raw, origUnknown)
	}
	for i, sig := range result.Signature {
		if len(sig) < 65 {
			return
		}
		result.Signature[i] = sig[:65]
	}
	future := raw.Epoch > s.next
	syncing := h.isSyncing()
	// Java historical verification always uses the post-application
	// active list. Ingress verification is provisional across maintenance.
	verified := false
	if !(future && syncing) {
		if h.validPbftSign(result.Data, result.Signature, s.current) {
			verified = true
			extData = nil
		} else if len(extData) > 0 && h.validPbftSign(extData, result.Signature, s.current) {
			result.Data = extData
			extData = nil
			verified = true
		}
	}
	if !future && !verified {
		// At a maintenance BLOCK, Java checks the post-application
		// committee. An early certificate may still become valid.
		if raw.DataType != corepb.PBFTMessage_BLOCK || uint64(raw.ViewN) <= s.head.Number() || raw.Epoch != s.next || !syncing {
			h.recordRawDedup(hash, now)
			return
		}
	}
	key := raw.ViewN
	entry := &commitCacheEntry{result: result, raw: raw, extData: extData, added: now, verified: verified, futureEpoch: future, hash: hash}
	h.mu.Lock()
	if h.shared.generation.Load() != s.generation || h.chain.HeadStateSeq() != s.seq {
		h.mu.Unlock()
		return
	}
	h.trimNoLock(syncing)
	m := h.blockCache
	if raw.DataType == corepb.PBFTMessage_SRL {
		m = h.srlCache
	}
	old := m[key]
	if old != nil && now.Sub(old.added) > pbftCommitCacheTTL {
		delete(m, key)
		old = nil
	}
	if old == nil {
		if !h.makeRoomNoLock(m, verified, syncing, now) {
			h.mu.Unlock()
			return
		}
	} else {
		if old.verified && !verified && !old.futureEpoch {
			h.mu.Unlock()
			return
		}
		// Preserve a bounded alternative for either arrival order. Never
		// let an evicted, unverified payload poison a subsequent re-fetch.
		switch {
		case old.hash == hash:
			if old.verified || !verified {
				h.mu.Unlock()
				return
			}
			// Promote a deferred copy on verified re-fetch after sync.
			entry.alternative = old.alternative
		case old.alternative != nil && old.alternative.hash == hash && !verified:
			h.mu.Unlock()
			return
		default:
			alt := *old
			alt.alternative = nil
			if old.verified && !verified {
				alt.alternative = entry
				entry = &alt
			} else {
				entry.alternative = &alt
			}
		}
	}
	m[key] = entry
	// Deferred candidates are deduplicated only while resident, making
	// an evicted candidate immediately eligible for a re-fetch.
	if verified && !future {
		h.recordRawDedup(hash, now)
	}
	late := h.lastBlock
	h.mu.Unlock()
	if late != nil && raw.DataType == corepb.PBFTMessage_BLOCK && uint64(key) <= late.Number() {
		if b := h.chain.GetBlockByNumber(uint64(key)); b != nil {
			h.ProcessOnBlock(b)
		}
	}
}

// pbftBlockSignDataMatches checks whether commit is a valid BLOCK PBFTCommitResult
// matching blockNum and blockHash.
func pbftBlockSignDataMatches(commit *corepb.PBFTCommitResult, blockNum int64, blockHash tcommon.Hash) bool {
	if commit == nil {
		return false
	}
	var raw corepb.PBFTMessage_Raw
	if err := proto.Unmarshal(commit.GetData(), &raw); err != nil {
		return false
	}
	return raw.GetDataType() == corepb.PBFTMessage_BLOCK &&
		raw.GetViewN() == blockNum &&
		bytes.Equal(raw.GetData(), blockHash[:])
}

// ProcessOnBlock consumes a proof only after checking the applied block and
// all signatures. Deferred fork hooks run under an odd seqlock, so schedule
// a bounded revisit instead of waiting for the caller to finish the switch.
func (h *PbftDataSyncHandler) ProcessOnBlock(block *types.Block) {
	if h == nil || block == nil || !h.enter() {
		return
	}
	defer h.wg.Done()
	h.process(block, h.shared.generation.Load(), 0, 0)
}

func (h *PbftDataSyncHandler) process(block *types.Block, branch uint64, attempt int, retryEpoch int64) {
	h.shared.fence.RLock()
	defer h.shared.fence.RUnlock()
	if branch != h.shared.generation.Load() || h.stopped.Load() || h.db == nil || h.chain == nil {
		return
	}
	num := int64(block.Number())
	h.mu.Lock()
	if h.lastBlock == nil || h.lastBlock.Number() < block.Number() {
		h.lastBlock = block
	}
	h.trimNoLock(h.sync != nil && h.sync.IsSyncing())
	empty := h.blockCache[num] == nil && len(h.srlCache) == 0
	h.mu.Unlock()
	if empty {
		return
	}
	retry := func() {
		if attempt < pbftRetryLimit {
			h.after(pbftSRLRetryDelay<<attempt, func() { h.process(block, branch, attempt+1, retryEpoch) })
		}
	}
	s, ok := readPbftSnapshot(h.chain, h.db)
	if !ok {
		retry()
		return
	}
	if !s.active(&h.pbftActive) {
		return
	}
	id, ok := h.chain.BlockIDByNumber(block.Number())
	if !ok || id != block.ID() {
		return
	}

	h.shared.proofs.Lock()
	defer h.shared.proofs.Unlock()
	epoch, failed := h.consume(h.blockCache, num, corepb.PBFTMessage_BLOCK, id.Hash, s)
	if epoch > 0 {
		retryEpoch = epoch
	}
	if epoch <= 0 && s.interval > 0 && block.Timestamp() >= 0 {
		round := block.Timestamp() / s.interval
		if round < math.MaxInt64/s.interval {
			epoch = (round + 1) * s.interval
		}
	}
	// Prefer the authenticated BLOCK epoch, then Java's timestamp grid
	// when absent. Also handle the actual outgoing and incoming boundaries.
	candidates := []int64{epoch, retryEpoch, s.before, s.next}
	if s.before == 0 && s.interval > 0 {
		candidates = append(candidates, s.next-s.interval)
	}
	for i, ep := range candidates {
		if ep <= 0 || ep > s.next || slices.Contains(candidates[:i], ep) {
			continue
		}
		_, err := h.consume(h.srlCache, ep, corepb.PBFTMessage_SRL, tcommon.Hash{}, s)
		failed = failed || err
	}
	if failed {
		retry()
	}
}

func (h *PbftDataSyncHandler) consume(m map[int64]*commitCacheEntry, key int64, dt corepb.PBFTMessage_DataType, hash tcommon.Hash, s pbftSnapshot) (int64, bool) {
	h.mu.Lock()
	first := m[key]
	h.mu.Unlock()
	if first == nil {
		return 0, false
	}
	now := h.now()
	var epoch int64
	for e := first; e != nil; e = e.alternative {
		raw := e.raw
		if now.Sub(e.added) > pbftCommitCacheTTL || raw == nil || raw.MsgType != corepb.PBFTMessage_COMMIT || raw.DataType != dt ||
			raw.ViewN != key || raw.Epoch <= 0 || raw.Epoch > s.next || dt == corepb.PBFTMessage_SRL && raw.Epoch != key ||
			dt == corepb.PBFTMessage_BLOCK && !bytes.Equal(raw.Data, hash[:]) {
			continue
		}
		if dt == corepb.PBFTMessage_BLOCK {
			if expected, known := s.blockEpoch(uint64(key)); known && raw.Epoch != expected {
				continue
			}
		}
		if !h.validPbftSign(e.result.Data, e.result.Signature, s.current) {
			if len(e.extData) == 0 || !h.validPbftSign(e.extData, e.result.Signature, s.current) {
				continue
			}
			e.result.Data = e.extData
		}
		epoch = raw.Epoch
		if err := h.storeHistorical(e, s); err != nil {
			pbftLog.Warn("PBFT sync persist failed", "type", dt, "view", key, "err", err)
			return epoch, true
		}
		break
	}
	// Do not consume a concurrently admitted alternative. Invalid candidates
	// can be fetched again after rotation without waiting for raw dedup.
	h.mu.Lock()
	if m[key] == first {
		delete(m, key)
		h.rawDedupMu.Lock()
		for e := first; e != nil; e = e.alternative {
			delete(h.rawDedup, e.hash)
		}
		h.rawDedupMu.Unlock()
	}
	h.mu.Unlock()
	return epoch, false
}

// Under the shared proof lock, preserve a sound live or historical proof.
// Replace wrong-fork, malformed or non-quorum rows. A storage read error
// cannot be treated as absence. Only live publication may move the cursor.
func (h *PbftDataSyncHandler) storeHistorical(e *commitCacheEntry, s pbftSnapshot) error {
	raw := e.raw
	var old *corepb.PBFTCommitResult
	var err error
	if raw.DataType == corepb.PBFTMessage_BLOCK {
		old, _, err = rawdb.ReadBlockSignDataStrict(h.db, raw.ViewN)
	} else {
		old, _, err = rawdb.ReadSrSignDataStrict(h.db, raw.Epoch)
	}
	if err != nil {
		return err
	}
	if old != nil && h.keepExisting(old, raw, s) {
		return nil
	}
	if raw.DataType == corepb.PBFTMessage_BLOCK {
		return rawdb.WriteHistoricalBlockSignData(h.db, raw.ViewN, e.result)
	}
	return rawdb.WriteSrSignData(h.db, raw.Epoch, e.result)
}

func (h *PbftDataSyncHandler) keepExisting(old *corepb.PBFTCommitResult, incoming *corepb.PBFTMessage_Raw, s pbftSnapshot) bool {
	var prior corepb.PBFTMessage_Raw
	if proto.Unmarshal(old.Data, &prior) != nil || prior.MsgType != corepb.PBFTMessage_COMMIT ||
		prior.DataType != incoming.DataType || prior.ViewN != incoming.ViewN || prior.Epoch != incoming.Epoch {
		return false
	}
	if !bytes.Equal(prior.Data, incoming.Data) {
		// BLOCK already matched the applied hash. For SRL prefer the
		// actual active schedule when known, otherwise preserve a sound
		// quorum instead of replacing it with a conflicting sync payload.
		if prior.DataType == corepb.PBFTMessage_BLOCK || incoming.Epoch == s.next && bytes.Equal(incoming.Data, pbftSRLBytes(s.current)) {
			return false
		}
	}
	priorUnknown := slices.Clone(prior.ProtoReflect().GetUnknown())
	canonical, err := canonicalPbftRaw(&prior)
	if err != nil || len(old.ProtoReflect().GetUnknown()) != 0 {
		return false
	}
	if !bytes.Equal(canonical, old.Data) {
		_, extCanonical, ok := canonicalPbftRawWithBoundedUnknown(&prior, priorUnknown)
		if !ok || !bytes.Equal(extCanonical, old.Data) {
			return false
		}
		canonical = extCanonical
	}
	// A live maintenance BLOCK can carry the outgoing committee's votes.
	return h.validPbftSign(canonical, old.Signature, s.current) ||
		prior.Epoch <= s.before && h.validPbftSign(canonical, old.Signature, s.previous)
}

// In addition to Java's signature checks, require distinct recovered SRs,
// bounded by the number of active witnesses, regardless of header encoding.
func (h *PbftDataSyncHandler) validPbftSign(rawBytes []byte, sigs [][]byte, witnesses []tcommon.Address) bool {
	h.validSignCalls.Add(1)
	if len(sigs) < h.agreeNodeCount() || len(sigs) > pbftMaxAgreeCount {
		return false
	}
	witnessSet := make(map[tcommon.Address]struct{}, len(witnesses))
	for _, w := range witnesses {
		witnessSet[w] = struct{}{}
	}
	if len(sigs) > len(witnessSet) {
		return false
	}
	digest := sha256.Sum256(rawBytes)
	seen := make(map[tcommon.Address]struct{}, len(sigs))
	for _, sig := range sigs {
		addr, err := pbftDigestToAddress(digest[:], sig)
		if err != nil {
			return false
		}
		if _, dup := seen[addr]; dup {
			return false
		}
		if _, ok := witnessSet[addr]; !ok {
			return false
		}
		seen[addr] = struct{}{}
	}
	return len(seen) >= h.agreeNodeCount()
}

func (h *PbftDataSyncHandler) allowPBFT() bool {
	return allowPBFTWithSticky(h.chain, &h.pbftActive)
}

func (h *PbftDataSyncHandler) trim() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.trimNoLock(h.sync != nil && h.sync.IsSyncing())
}

func (h *PbftDataSyncHandler) trimNoLock(syncing bool) {
	if syncing {
		return
	}
	for _, m := range []map[int64]*commitCacheEntry{h.blockCache, h.srlCache} {
		if len(m) <= pbftCommitUnverifiedMaxSize {
			continue
		}
		for {
			n, k := oldestDeferred(m)
			if n <= pbftCommitUnverifiedMaxSize {
				break
			}
			delete(m, k)
		}
	}
}

func oldestDeferred(m map[int64]*commitCacheEntry) (int, int64) {
	n := 0
	var key int64
	for k, e := range m {
		if !e.verified {
			if n == 0 || e.added.Before(m[key].added) {
				key = k
			}
			n++
		}
	}
	return n, key
}

func (h *PbftDataSyncHandler) makeRoomNoLock(m map[int64]*commitCacheEntry, verified, syncing bool, now time.Time) bool {
	if len(m) < pbftCommitUnverifiedMaxSize || len(m) < pbftCommitCacheMaxSize && (verified || syncing) {
		return true
	}
	for k, e := range m {
		if now.Sub(e.added) > pbftCommitCacheTTL {
			delete(m, k)
		}
	}
	n, k := oldestDeferred(m)
	if !verified && !syncing && n >= pbftCommitUnverifiedMaxSize {
		delete(m, k)
		return true
	}
	if len(m) < pbftCommitCacheMaxSize {
		return true
	}
	if n != 0 {
		delete(m, k)
		return true
	}
	if !verified {
		return false
	}
	var oldest *commitCacheEntry
	for i, e := range m {
		if oldest == nil || e.added.Before(oldest.added) {
			oldest = e
			k = i
		}
	}
	delete(m, k)
	return true
}
