package net

import (
	"bytes"
	"crypto/sha256"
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
	pbftCommitCacheTTL     = 10 * time.Minute
	pbftCommitCacheMaxSize = 200
)

type commitCacheEntry struct {
	result   *corepb.PBFTCommitResult
	raw      *corepb.PBFTMessage_Raw
	added    time.Time
	verified bool
}

// PbftDataSyncHandler processes PBFT_COMMIT_MSG (0x14) messages: cache pre-
// aggregated commit results and validate them when a matching block is inserted.
type PbftDataSyncHandler struct {
	mu         sync.Mutex
	blockCache map[int64]*commitCacheEntry // viewN → BLOCK entry
	srlCache   map[int64]*commitCacheEntry // epoch → SRL entry

	chain *core.BlockChain
	db    ethdb.KeyValueStore

	// pbftActive sticks at true once AllowPbft flips on. The PBFT activation
	// flag is monotonic — once a proposal sets allow_pbft=1 the chain cannot
	// turn it off — so a one-shot atomic is sufficient and lets allowPBFT()
	// skip the DB read on every post-activation block. Pre-activation we
	// fall through to a *single* buffered point read on the AllowPbft DP
	// key rather than the previous full state.LoadDynamicProperties scan
	// (which fired ~133 Pebble Gets per block hook and was empirically the
	// dominant cost of the BlockHook fan-out — Nile soak at h≈890k showed
	// hooks=1s/8s of wall time, almost all of it here).
	pbftActive atomic.Bool
	agreeCount atomic.Int32
}

// NewPbftDataSyncHandler creates a handler. It must be wired into BlockChain's
// AddBlockHook so ProcessOnBlock is called after each InsertBlock.
func NewPbftDataSyncHandler(chain *core.BlockChain, db ethdb.KeyValueStore) *PbftDataSyncHandler {
	h := &PbftDataSyncHandler{
		blockCache: make(map[int64]*commitCacheEntry),
		srlCache:   make(map[int64]*commitCacheEntry),
		chain:      chain,
		db:         db,
	}
	h.agreeCount.Store(pbftAgreeCount)
	return h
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

// HandleCommitMsg handles an incoming PBFT_COMMIT_MSG (0x14).
func (h *PbftDataSyncHandler) HandleCommitMsg(peer *p2p.Peer, payload []byte) {
	if !h.allowPBFT() {
		return
	}
	if len(payload) == 0 || len(payload) > maxPbftMsgSize {
		return
	}

	var result corepb.PBFTCommitResult
	if err := proto.Unmarshal(payload, &result); err != nil {
		return
	}
	sigs := result.GetSignature()
	if len(sigs) < h.agreeNodeCount() || len(sigs) > pbftMaxAgreeCount {
		return
	}

	var raw corepb.PBFTMessage_Raw
	if err := proto.Unmarshal(result.GetData(), &raw); err != nil {
		return
	}
	if len(raw.GetData()) > maxPbftDataSize {
		return
	}
	if raw.GetMsgType() != corepb.PBFTMessage_COMMIT {
		return
	}

	dt := raw.GetDataType()
	viewN := raw.GetViewN()
	var key int64
	switch dt {
	case corepb.PBFTMessage_BLOCK:
		if viewN < 0 || len(raw.GetData()) != tcommon.HashLength {
			return
		}
		key = viewN
	case corepb.PBFTMessage_SRL:
		epoch := raw.GetEpoch()
		if epoch <= 0 || viewN != epoch {
			return
		}
		key = epoch
	default:
		return
	}

	verified := h.validPbftSign(result.GetData(), sigs, pbftWitnessSignersForEpoch(h.chain, h.db, raw.GetEpoch()))

	h.mu.Lock()
	defer h.mu.Unlock()

	targetMap := h.blockCache
	if dt == corepb.PBFTMessage_SRL {
		targetMap = h.srlCache
	}
	if existing, ok := targetMap[key]; ok && existing.verified && !verified {
		return
	}
	if len(targetMap) >= pbftCommitCacheMaxSize {
		h.evictCacheNoLock(targetMap, time.Now())
	}
	targetMap[key] = &commitCacheEntry{
		result:   &result,
		raw:      &raw,
		added:    time.Now(),
		verified: verified,
	}
}

// ProcessOnBlock is called after a block is successfully inserted. It consumes
// matching cached BLOCK and SRL PBFTCommitResults, verifies them, and persists them.
func (h *PbftDataSyncHandler) ProcessOnBlock(block *types.Block) {
	if !h.allowPBFT() || block == nil {
		return
	}

	blockNum := int64(block.Number())
	nextMaint := h.chain.BufferedDPInt64("next_maintenance_time")
	interval := h.chain.BufferedDPInt64("maintenance_time_interval")

	h.mu.Lock()
	blockEntry := h.blockCache[blockNum]
	delete(h.blockCache, blockNum)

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
			srlEntry = e
			srlEpoch = ep
			delete(h.srlCache, ep)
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
			if h.validPbftSign(blockEntry.result.GetData(), sigs, witnesses) {
				if rawdb.ReadBlockSignData(h.db, blockNum) == nil {
					// Match java-tron PbftDataSyncHandler.processPBFTCommitMessage
					// (lines 108-116): persist historical block sign data only,
					// without advancing LatestPbftBlockNum (only live PBFT
					// quorum commits advance LatestPbftBlockNum).
					rawdb.WriteBlockSignData(h.db, blockNum, blockEntry.result)
					pbftLog.Debug("PBFT sync commit persisted", "type", "BLOCK", "block", blockNum, "sigs", len(sigs))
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
		if h.validPbftSign(srlEntry.result.GetData(), sigs, witnesses) {
			if rawdb.ReadSrSignData(h.db, srlEpoch) == nil {
				rawdb.WriteSrSignData(h.db, srlEpoch, srlEntry.result)
				pbftLog.Debug("PBFT sync commit persisted", "type", "SRL", "epoch", srlEpoch, "sigs", len(sigs))
			}
		}
	}
}

// validPbftSign enforces ValidPbftSignTask parity: every signature in sigs must
// recover cleanly, be unique, and belong to witnesses, with count within [agreeNodeCount, 27].
func (h *PbftDataSyncHandler) validPbftSign(rawBytes []byte, sigs [][]byte, witnesses []tcommon.Address) bool {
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
	if h.pbftActive.Load() {
		return true
	}
	// One buffered point read on the AllowPbft key — versus the previous
	// LoadDynamicProperties full scan. The buffer overlay surfaces the
	// activation write before solidified-flush lands it on disk (mainnet
	// 27-SR DPoS keeps a ~19-block window between head and solidified).
	// Once active, the atomic short-circuits every future call.
	if h.chain.BufferedDPInt64("allow_pbft") >= 1 {
		h.pbftActive.Store(true)
		return true
	}
	return false
}

func (h *PbftDataSyncHandler) evictCacheNoLock(m map[int64]*commitCacheEntry, now time.Time) {
	for k, e := range m {
		if now.Sub(e.added) > pbftCommitCacheTTL {
			delete(m, k)
		}
	}
	if len(m) < pbftCommitCacheMaxSize {
		return
	}
	var oldestKey int64
	var oldestTime time.Time
	hasOldest := false
	for k, e := range m {
		if !hasOldest || e.added.Before(oldestTime) {
			oldestKey = k
			oldestTime = e.added
			hasOldest = true
		}
	}
	if hasOldest {
		delete(m, oldestKey)
	}
}
