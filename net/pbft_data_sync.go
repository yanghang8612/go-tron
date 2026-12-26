package net

import (
	"bytes"
	"crypto/sha256"
	"math"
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
	added       time.Time
	verified    bool
	futureEpoch bool // epoch > local next_maintenance_time at ingress; deferred to ProcessOnBlock
}

// PbftDataSyncHandler processes PBFT_COMMIT_MSG (0x14) messages: cache pre-
// aggregated commit results and validate them when a matching block is inserted.
type PbftDataSyncHandler struct {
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
		blockCache: make(map[int64]*commitCacheEntry),
		srlCache:   make(map[int64]*commitCacheEntry),
		rawDedup:   make(map[[32]byte]time.Time),
		chain:      chain,
		db:         db,
	}
	h.agreeCount.Store(pbftAgreeCount)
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

// Start satisfies node.Lifecycle (no background goroutines needed).
func (h *PbftDataSyncHandler) Start() error { return nil }

// Stop satisfies node.Lifecycle.
func (h *PbftDataSyncHandler) Stop() error { return nil }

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

func (h *PbftDataSyncHandler) inPlausibleWindow(dt corepb.PBFTMessage_DataType, viewN, epoch int64) bool {
	if h.chain == nil {
		return true
	}
	switch dt {
	case corepb.PBFTMessage_BLOCK:
		head := h.chain.CurrentBlock()
		if head == nil {
			return true
		}
		headNum := head.Number()
		if headNum > pbftCommitBlockPastWindow && uint64(viewN) < headNum-pbftCommitBlockPastWindow {
			return false
		}
		if uint64(viewN) > headNum+pbftCommitBlockFutureWindow {
			return false
		}
		return true
	case corepb.PBFTMessage_SRL:
		nextMaint := h.chain.BufferedDPInt64("next_maintenance_time")
		interval := h.chain.BufferedDPInt64("maintenance_time_interval")
		if nextMaint <= 0 || interval <= 0 {
			return true
		}
		var span int64
		if interval > math.MaxInt64/4 {
			span = math.MaxInt64
		} else {
			span = 4 * interval
		}
		if span < pbftCommitSRLMinSpanMs {
			span = pbftCommitSRLMinSpanMs
		}
		minEpoch := int64(math.MinInt64)
		if nextMaint >= math.MinInt64+span {
			minEpoch = nextMaint - span
		}
		maxEpoch := int64(math.MaxInt64)
		if nextMaint <= math.MaxInt64-span {
			maxEpoch = nextMaint + span
		}
		return epoch >= minEpoch && epoch <= maxEpoch
	default:
		return false
	}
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
}

func (h *PbftDataSyncHandler) isSyncing() bool {
	h.mu.Lock()
	ss := h.sync
	h.mu.Unlock()
	return ss != nil && ss.IsSyncing()
}
func (h *PbftDataSyncHandler) HandleCommitMsg(peer *p2p.Peer, payload []byte) {
	if !h.allowPBFT() {
		return
	}
	if len(payload) == 0 || len(payload) > maxPbftMsgSize {
		return
	}

	now := h.now()
	payloadHash := sha256.Sum256(payload)
	if h.isRawDuplicate(payloadHash, now) {
		return
	}

	var result corepb.PBFTCommitResult
	if err := proto.Unmarshal(payload, &result); err != nil {
		h.recordRawDedup(payloadHash, now)
		return
	}
	sigs := result.GetSignature()
	if len(sigs) < h.agreeNodeCount() || len(sigs) > pbftMaxAgreeCount {
		h.recordRawDedup(payloadHash, now)
		return
	}

	var raw corepb.PBFTMessage_Raw
	if err := proto.Unmarshal(result.GetData(), &raw); err != nil {
		h.recordRawDedup(payloadHash, now)
		return
	}
	if len(raw.GetData()) > maxPbftDataSize {
		h.recordRawDedup(payloadHash, now)
		return
	}
	if raw.GetMsgType() != corepb.PBFTMessage_COMMIT {
		h.recordRawDedup(payloadHash, now)
		return
	}

	dt := raw.GetDataType()
	viewN := raw.GetViewN()
	var key int64
	switch dt {
	case corepb.PBFTMessage_BLOCK:
		if viewN < 0 || raw.GetEpoch() < 0 || len(raw.GetData()) != tcommon.HashLength {
			h.recordRawDedup(payloadHash, now)
			return
		}
		key = viewN
	case corepb.PBFTMessage_SRL:
		epoch := raw.GetEpoch()
		if epoch <= 0 || viewN != epoch {
			h.recordRawDedup(payloadHash, now)
			return
		}
		key = epoch
	default:
		h.recordRawDedup(payloadHash, now)
		return
	}

	// Reject out-of-window heights/epochs before running up to 27× secp256k1 ecrecover.
	if !h.inPlausibleWindow(dt, viewN, raw.GetEpoch()) {
		return
	}

	// Match java-tron PbftDataSyncHandler.java:54-93: when actively syncing
	// across a maintenance boundary, defer signature verification of future-epoch
	// commits to ProcessOnBlock without constraining them to the 32-slot
	// unverified cap (while still never allowing unverified entries to evict
	// verified entries). Outside active sync, forged future-epoch floods remain
	// strictly bounded by pbftCommitUnverifiedMaxSize.
	currentEpoch := int64(0)
	if h.chain != nil {
		currentEpoch = h.chain.BufferedDPInt64("next_maintenance_time")
	}
	isFutureEpoch := currentEpoch > 0 && raw.GetEpoch() > currentEpoch
	isSyncFutureEpoch := isFutureEpoch && h.isSyncing()
	verified := false
	if !isSyncFutureEpoch {
		verified = h.validPbftSign(result.GetData(), sigs, pbftWitnessSignersForEpoch(h.chain, h.db, raw.GetEpoch()))
	}
	h.recordRawDedup(payloadHash, now)
	if currentEpoch > 0 && !isFutureEpoch && !verified {
		return
	}

	h.mu.Lock()
	targetMap := h.blockCache
	if dt == corepb.PBFTMessage_SRL {
		targetMap = h.srlCache
	}
	now = h.now()
	existing, exists := targetMap[key]
	if exists && now.Sub(existing.added) > pbftCommitCacheTTL {
		delete(targetMap, key)
		existing = nil
		exists = false
	}
	if exists && !verified {
		h.mu.Unlock()
		return
	}
	if !exists {
		if !h.makeRoomNoLock(targetMap, verified, isSyncFutureEpoch, now) {
			h.mu.Unlock()
			return
		}
	}
	targetMap[key] = &commitCacheEntry{
		result:      &result,
		raw:         &raw,
		added:       now,
		verified:    verified,
		futureEpoch: isSyncFutureEpoch,
	}
	h.mu.Unlock()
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

func (h *PbftDataSyncHandler) restoreCacheEntry(targetMap map[int64]*commitCacheEntry, key int64, entry *commitCacheEntry) {
	if entry == nil {
		return
	}
	now := h.now()
	if now.Sub(entry.added) > pbftCommitCacheTTL {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if cur, exists := targetMap[key]; exists && now.Sub(cur.added) <= pbftCommitCacheTTL {
		return
	}
	if !h.makeRoomNoLock(targetMap, entry.verified, entry.futureEpoch, now) {
		return
	}
	targetMap[key] = entry
}

// ProcessOnBlock is called after a block is successfully inserted. It consumes
// matching cached BLOCK and SRL PBFTCommitResults, verifies them, and persists them.
func (h *PbftDataSyncHandler) ProcessOnBlock(block *types.Block) {
	if !h.allowPBFT() || block == nil {
		return
	}

	now := h.now()
	blockNum := int64(block.Number())
	nextMaint := h.chain.BufferedDPInt64("next_maintenance_time")
	interval := h.chain.BufferedDPInt64("maintenance_time_interval")

	h.mu.Lock()
	blockEntry := h.blockCache[blockNum]
	delete(h.blockCache, blockNum)
	if blockEntry != nil && now.Sub(blockEntry.added) > pbftCommitCacheTTL {
		blockEntry = nil
	}

	var candidateEpochs []int64
	if blockEntry != nil && blockEntry.raw.GetEpoch() > 0 {
		candidateEpochs = append(candidateEpochs, blockEntry.raw.GetEpoch())
	}
	candidateEpochs = append(candidateEpochs, nextMaint-interval, nextMaint)

	var srlEntry *commitCacheEntry
	var srlEpoch int64
	for _, ep := range candidateEpochs {
		if ep <= 0 {
			continue
		}
		if e := h.srlCache[ep]; e != nil {
			delete(h.srlCache, ep)
			if now.Sub(e.added) > pbftCommitCacheTTL {
				continue
			}
			srlEntry = e
			srlEpoch = ep
			break
		}
	}
	h.mu.Unlock()

	if blockEntry != nil && blockEntry.raw != nil &&
		blockEntry.raw.GetDataType() == corepb.PBFTMessage_BLOCK &&
		blockEntry.raw.GetMsgType() == corepb.PBFTMessage_COMMIT &&
		blockEntry.raw.GetViewN() == blockNum {
		id := block.ID()
		if bytes.Equal(blockEntry.raw.GetData(), id.Hash[:]) {
			witnesses := pbftWitnessSignersForEpoch(h.chain, h.db, blockEntry.raw.GetEpoch())
			sigs := blockEntry.result.GetSignature()
			sigValid := h.validPbftSign(blockEntry.result.GetData(), sigs, witnesses)
			if !sigValid && h.chain != nil {
				sigValid = h.validPbftSign(blockEntry.result.GetData(), sigs, h.chain.ActiveWitnesses())
			}
			if sigValid {
				existing := rawdb.ReadBlockSignData(h.db, blockNum)
				if !pbftBlockSignDataMatches(existing, blockNum, id.Hash) {
					// Match java-tron PbftDataSyncHandler.processPBFTCommitMessage
					// (lines 108-116): persist historical block sign data only,
					// without advancing LatestPbftBlockNum (only live PBFT
					// quorum commits advance LatestPbftBlockNum). Overwrite any
					// stale proof belonging to a discarded fork at blockNum.
					if err := rawdb.WriteBlockSignData(h.db, blockNum, blockEntry.result); err != nil {
						pbftLog.Warn("PBFT sync commit persist failed", "type", "BLOCK", "block", blockNum, "err", err)
						h.restoreCacheEntry(h.blockCache, blockNum, blockEntry)
					} else {
						pbftLog.Debug("PBFT sync commit persisted", "type", "BLOCK", "block", blockNum, "sigs", len(sigs))
					}
				}
			}
		}
	}

	if srlEntry != nil && srlEntry.raw != nil &&
		srlEntry.raw.GetDataType() == corepb.PBFTMessage_SRL &&
		srlEntry.raw.GetMsgType() == corepb.PBFTMessage_COMMIT &&
		srlEntry.raw.GetViewN() == srlEpoch &&
		srlEntry.raw.GetEpoch() == srlEpoch {
		witnesses := pbftWitnessSignersForEpoch(h.chain, h.db, srlEpoch)
		sigs := srlEntry.result.GetSignature()
		sigValid := h.validPbftSign(srlEntry.result.GetData(), sigs, witnesses)
		if !sigValid && h.chain != nil {
			sigValid = h.validPbftSign(srlEntry.result.GetData(), sigs, h.chain.ActiveWitnesses())
		}
		if sigValid {
			if rawdb.ReadSrSignData(h.db, srlEpoch) == nil {
				if err := rawdb.WriteSrSignData(h.db, srlEpoch, srlEntry.result); err != nil {
					pbftLog.Warn("PBFT sync commit persist failed", "type", "SRL", "epoch", srlEpoch, "err", err)
					h.restoreCacheEntry(h.srlCache, srlEpoch, srlEntry)
				} else {
					pbftLog.Debug("PBFT sync commit persisted", "type", "SRL", "epoch", srlEpoch, "sigs", len(sigs))
				}
			}
		}
	}
}

// validPbftSign enforces ValidPbftSignTask parity: every signature in sigs must
// recover cleanly, be unique, and belong to witnesses, with count within [agreeNodeCount, 27].
func (h *PbftDataSyncHandler) validPbftSign(rawBytes []byte, sigs [][]byte, witnesses []tcommon.Address) bool {
	h.validSignCalls.Add(1)
	if len(sigs) < h.agreeNodeCount() || len(sigs) > pbftMaxAgreeCount {
		return false
	}
	witnessSet := make(map[tcommon.Address]struct{}, len(witnesses))
	for _, w := range witnesses {
		witnessSet[w] = struct{}{}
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

// makeRoomNoLock ensures a new entry can be inserted into m without ever
// letting unverified or future-epoch entries evict verified entries. Non-sync
// unverified entries remain capped at pbftCommitUnverifiedMaxSize (32), whereas
// active-sync future-epoch commits may use remaining free capacity up to
// pbftCommitCacheMaxSize (200) so cross-maintenance sync batches don't drop proofs.
func (h *PbftDataSyncHandler) makeRoomNoLock(m map[int64]*commitCacheEntry, incomingVerified, incomingSyncFuture bool, now time.Time) bool {
	if !incomingVerified {
		unverifiedCap := pbftCommitUnverifiedMaxSize
		if incomingSyncFuture {
			unverifiedCap = pbftCommitCacheMaxSize
		}
		countUnverified := func() (int, int64, bool) {
			cnt := 0
			var oldestKey int64
			var oldestTime time.Time
			hasOldest := false
			for k, e := range m {
				if !e.verified {
					cnt++
					if !hasOldest || e.added.Before(oldestTime) {
						oldestKey = k
						oldestTime = e.added
						hasOldest = true
					}
				}
			}
			return cnt, oldestKey, hasOldest
		}
		unvCount, oldestUnvKey, hasOldestUnv := countUnverified()
		if unvCount >= unverifiedCap || len(m) >= pbftCommitCacheMaxSize {
			for k, e := range m {
				if now.Sub(e.added) > pbftCommitCacheTTL {
					delete(m, k)
				}
			}
			unvCount, oldestUnvKey, hasOldestUnv = countUnverified()
			if unvCount >= unverifiedCap || len(m) >= pbftCommitCacheMaxSize {
				if !hasOldestUnv {
					// Cache is full of verified entries; never evict verified for unverified.
					return false
				}
				delete(m, oldestUnvKey)
			}
		}
		return len(m) < pbftCommitCacheMaxSize
	}

	if len(m) < pbftCommitCacheMaxSize {
		return true
	}
	for k, e := range m {
		if now.Sub(e.added) > pbftCommitCacheTTL {
			delete(m, k)
		}
	}
	if len(m) < pbftCommitCacheMaxSize {
		return true
	}
	// Prefer evicting the oldest unverified entry before ever evicting a verified entry.
	var oldestUnvKey int64
	var oldestUnvTime time.Time
	hasOldestUnv := false
	var oldestVerKey int64
	var oldestVerTime time.Time
	hasOldestVer := false
	for k, e := range m {
		if !e.verified {
			if !hasOldestUnv || e.added.Before(oldestUnvTime) {
				oldestUnvKey = k
				oldestUnvTime = e.added
				hasOldestUnv = true
			}
		} else {
			if !hasOldestVer || e.added.Before(oldestVerTime) {
				oldestVerKey = k
				oldestVerTime = e.added
				hasOldestVer = true
			}
		}
	}
	if hasOldestUnv {
		delete(m, oldestUnvKey)
		return true
	}
	if hasOldestVer {
		delete(m, oldestVerKey)
		return true
	}
	return false
}
