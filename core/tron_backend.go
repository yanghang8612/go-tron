package core

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/actuator"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/delegation"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/reward"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/core/zksnark"
	tcrypto "github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	"github.com/tronprotocol/go-tron/params"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/version"
	"github.com/tronprotocol/go-tron/vm"
	"github.com/tronprotocol/go-tron/vm/tracers"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// TxBroadcaster announces new transactions to P2P peers.
// Implemented by net.BroadcastService; defined here to avoid an import cycle.
type TxBroadcaster interface {
	BroadcastTx(tx *types.Transaction)
}

// TronBackend implements tronapi.Backend.
type TronBackend struct {
	chain               *BlockChain
	pool                *txpool.TxPool
	txBroadcast         TxBroadcaster              // nil until wired from main
	peersFunc           func() []*tronapi.PeerInfo // nil until wired from main
	syncInfoFunc        func() tronapi.SyncInfo
	nodeInfoFunc        func() *corepb.NodeInfo
	stateColdHistory    state.StateDomainChangeColdHistory
	constantCallTimeout time.Duration
	maxLogBlockRange    uint64
	mining              bool
	coinbase            tcommon.Address
	hasCoinbase         bool

	subsMu      sync.Mutex
	blockSubs   []chan<- *types.Block
	filterSubs  []filterEventSubscriber
	filterReorg bool

	archiveCacheMu    sync.Mutex
	archiveColdCache  *snapshots.HistoryColdRangeCache
	recentLogBloom    recentLogBloomCache
	solidifiedHeaders solidifiedHeaderCache
	solidifiedTVMCtx  solidifiedTVMContextCache
	solidifiedFullDP  solidifiedFullDPCache
	contractCallGraph contractCallGraphCache

	// Lock-free immutable snapshot of head DynamicProperties and derived
	// ChainParameters, refreshed once per head block/state-root transition.
	headDPCache  atomic.Pointer[headDPCacheEntry]
	headDPLoadMu sync.Mutex

	// Optional test hook invoked after an initial durable tx-by-hash miss and
	// before consulting pendingTxIndex (nil in production).
	beforePendingTxLookupHook func()

	// Optional package-internal clock hook (milliseconds since Unix epoch) for
	// deterministic creation-probe timestamp tests (nil uses time.Now().UnixMilli()).
	nowMillis func() int64
}

func (b *TronBackend) currentTimeMillis() int64 {
	if b != nil && b.nowMillis != nil {
		return b.nowMillis()
	}
	return time.Now().UnixMilli()
}

type headDPCacheEntry struct {
	stateSeq    uint64
	headHash    tcommon.Hash
	headNum     uint64
	headRoot    tcommon.Hash
	dp          *state.DynamicProperties // strictly immutable after publication
	chainParams []tronapi.ChainParameter
}

func (b *TronBackend) archiveColdRangeCache() *snapshots.HistoryColdRangeCache {
	if b == nil {
		return nil
	}
	b.archiveCacheMu.Lock()
	defer b.archiveCacheMu.Unlock()
	if b.archiveColdCache == nil {
		b.archiveColdCache = snapshots.NewHistoryColdRangeCache()
	}
	return b.archiveColdCache
}

func (b *TronBackend) resetArchiveCaches() {
	if b == nil {
		return
	}
	b.archiveCacheMu.Lock()
	cold := b.archiveColdCache
	b.archiveCacheMu.Unlock()
	if cold != nil {
		cold.Reset()
	}
	b.recentLogBloom.reset()
	b.solidifiedHeaders.reset()
	b.solidifiedTVMCtx.reset()
	b.solidifiedFullDP.reset()
	b.contractCallGraph.reset()
}

const solidifiedFullDPCacheSlots = 32

type solidifiedFullDPCacheEntry struct {
	blockNum  uint64
	blockHash tcommon.Hash
	valid     bool
	dp        *state.DynamicProperties
}

// solidifiedFullDPCache caches complete historical DynamicProperties snapshots
// for finalized blocks keyed by (blockNum, blockHash), avoiding repeated cold
// full-DP scans across trace calls targeting the same solidified block.
type solidifiedFullDPCache struct {
	mu      sync.RWMutex
	entries [solidifiedFullDPCacheSlots]solidifiedFullDPCacheEntry
}

func (c *solidifiedFullDPCache) reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	clear(c.entries[:])
	c.mu.Unlock()
}

func (c *solidifiedFullDPCache) get(blockNum uint64, blockHash tcommon.Hash) (*state.DynamicProperties, bool) {
	if c == nil || blockHash == (tcommon.Hash{}) {
		return nil, false
	}
	slot := blockNum & (solidifiedFullDPCacheSlots - 1)
	c.mu.RLock()
	ent := c.entries[slot]
	c.mu.RUnlock()
	if !ent.valid || ent.blockNum != blockNum || ent.blockHash != blockHash || ent.dp == nil {
		return nil, false
	}
	return ent.dp, true
}

func (c *solidifiedFullDPCache) put(blockNum uint64, blockHash tcommon.Hash, dp *state.DynamicProperties) {
	if c == nil || dp == nil || blockHash == (tcommon.Hash{}) {
		return
	}
	stored := dp.Copy()
	slot := blockNum & (solidifiedFullDPCacheSlots - 1)
	c.mu.Lock()
	c.entries[slot] = solidifiedFullDPCacheEntry{
		blockNum:  blockNum,
		blockHash: blockHash,
		valid:     true,
		dp:        stored,
	}
	c.mu.Unlock()
}

func (b *TronBackend) fastSolidifiedBlockNum(headNum uint64) uint64 {
	if b == nil || b.chain == nil {
		return 0
	}
	b.chain.dynPropsCacheMu.RLock()
	dp := b.chain.dynPropsCache
	var n int64
	if dp != nil {
		n = dp.LatestSolidifiedBlockNum()
	}
	b.chain.dynPropsCacheMu.RUnlock()
	if n <= 0 {
		return 0
	}
	u := uint64(n)
	if u > headNum {
		return headNum
	}
	return u
}

func NewTronBackend(chain *BlockChain, pool *txpool.TxPool) *TronBackend {
	b := &TronBackend{chain: chain, pool: pool}
	chain.AddBlockHook(b.notifyBlockSubs)
	if pool != nil {
		chain.AddBlockHook(pool.OnBlock)
	}
	chain.prepareFilterReorg = b.prepareFilterReorg
	chain.SetArchiveCacheReset(b.resetArchiveCaches)
	return b
}

func (b *TronBackend) notifyBlockSubs(block *types.Block) {
	b.subsMu.Lock()
	defer b.subsMu.Unlock()
	if b.filterReorg {
		return
	}
	b.notifyBlockSubscribersLocked(block)
	if len(b.filterSubs) != 0 {
		event := b.captureFilterBlock(block, false, b.filterLogDemandLocked())
		b.notifyFilterSubscribersLocked([]jsonrpc.FilterBlockEvent{event})
	}
}

func (b *TronBackend) notifyBlockSubscribersLocked(block *types.Block) {
	for _, ch := range b.blockSubs {
		select {
		case ch <- block:
		default: // drop if subscriber is slow
		}
	}
}

func (b *TronBackend) SubscribeBlocks(ch chan<- *types.Block) {
	b.subsMu.Lock()
	b.blockSubs = append(b.blockSubs, ch)
	b.subsMu.Unlock()
}

func (b *TronBackend) UnsubscribeBlocks(ch chan<- *types.Block) {
	b.subsMu.Lock()
	for i, s := range b.blockSubs {
		if s == ch {
			b.blockSubs = append(b.blockSubs[:i], b.blockSubs[i+1:]...)
			break
		}
	}
	b.subsMu.Unlock()
}

// SetConstantCallTimeout configures the local TVM constant-call budget.
// Zero uses the rooted max_cpu_time_of_one_tx dynamic property.
func (b *TronBackend) SetConstantCallTimeout(timeout time.Duration) {
	b.constantCallTimeout = timeout
}

// SetTxBroadcaster wires in the P2P broadcaster so BroadcastTransaction
// announces the tx to peers after adding it to the local pool.
func (b *TronBackend) SetTxBroadcaster(bc TxBroadcaster) {
	b.txBroadcast = bc
}

// SetPeerLister wires in a function that returns connected P2P peers.
// Called from main.go to avoid a core→net import cycle.
func (b *TronBackend) SetPeerLister(fn func() []*tronapi.PeerInfo) {
	b.peersFunc = fn
}

// SetSyncInfoProvider wires low-rate downloader diagnostics without a
// core-to-net import cycle.
func (b *TronBackend) SetSyncInfoProvider(fn func() tronapi.SyncInfo) {
	b.syncInfoFunc = fn
}

// SetMiningInfo configures local witness producer status for eth_mining and eth_coinbase.
func (b *TronBackend) SetMiningInfo(mining bool, coinbase tcommon.Address) {
	b.mining = mining
	b.coinbase = coinbase
	b.hasCoinbase = mining && coinbase != (tcommon.Address{})
}

// Coinbase returns the configured local witness address when mining is enabled.
func (b *TronBackend) Coinbase() (tcommon.Address, bool) {
	return b.coinbase, b.hasCoinbase
}

// IsMining reports whether local witness block production is active.
func (b *TronBackend) IsMining() bool {
	return b.mining
}

// SyncInfo returns a point-in-time downloader status for Ethereum-compatible
// eth_syncing and the TRON node-info endpoint.
func (b *TronBackend) SyncInfo() *tronapi.SyncInfo {
	if b == nil || b.syncInfoFunc == nil {
		return nil
	}
	info := b.syncInfoFunc()
	return &info
}

// SetStateColdHistory wires snapshot-backed flat history into archive reads.
// Hot rows remain the primary source; this reader supplies pruned
// StateDomainChange rows and, when present, cold latest-domain segments after
// hot latest rows have been moved out of Pebble.
func (b *TronBackend) SetStateColdHistory(source state.StateDomainChangeColdHistory) {
	b.stateColdHistory = source
}

// A fork switch can publish several intermediate heads, then restore the
// old branch. Only accept reads bracketed by the same even generation.
// Do not hold archiveSnapshotMu over I/O or recursively acquire it from a
// pinned session. A slow switch backs off instead of exhausting a retry count.
func (b *TronBackend) stableHeadSeq() uint64 {
	for attempt := 0; ; attempt++ {
		seq := b.chain.HeadStateSeq()
		if seq&1 == 0 && !b.chain.IsForkSwitchInProgress() {
			return seq
		}
		if attempt < 8 {
			runtime.Gosched()
		} else {
			time.Sleep(time.Millisecond)
		}
	}
}

func readStableHead[T any](b *TronBackend, read func() (T, error)) (T, error) {
	for {
		seq := b.stableHeadSeq()
		result, err := read()
		if seq == b.chain.HeadStateSeq() {
			return result, err
		}
	}
}

func (b *TronBackend) CurrentBlock() *types.Block {
	if b == nil || b.chain == nil {
		return nil
	}
	head, _ := readStableHead(b, func() (*types.Block, error) { return b.chain.ArchiveReadableHead(), nil })
	return head
}

func (b *TronBackend) scalarHeadDynamicProperties() *state.DynamicProperties {
	if b == nil || b.chain == nil || b.chain.commitErr.Load() != nil {
		return nil
	}
	dp, err := b.headDynamicPropertiesStrict()
	if err == nil && dp != nil {
		if b.chain.commitErr.Load() != nil {
			return nil
		}
		return dp
	}
	if b.chain.commitErr.Load() != nil {
		return nil
	}
	// Restrict fallback strictly to uninitialized minimal test chains that have
	// no current block or no attached StateDB. Initialized chains MUST fail
	// closed when the committed head state root is missing or unreadable, and
	// we must never call b.chain.DynProps() with a nil head (HeadStateRoot
	// dereferences CurrentBlock()).
	if b.chain.CurrentBlock() == nil || b.chain.stateDB == nil {
		b.chain.dynPropsCacheMu.RLock()
		var cached *state.DynamicProperties
		if b.chain.dynPropsCache != nil {
			cached = b.chain.dynPropsCache.Copy()
		}
		b.chain.dynPropsCacheMu.RUnlock()
		if b.chain.commitErr.Load() != nil {
			return nil
		}
		return cached
	}
	return nil
}

func (b *TronBackend) SolidifiedBlockNum() uint64 {
	dp := b.scalarHeadDynamicProperties()
	if dp == nil {
		return 0
	}
	n := dp.LatestSolidifiedBlockNum()
	if n < 0 {
		return 0
	}
	return uint64(n)
}

// SolidifiedBlockNumStrict returns the latest solidified block number from the
// committed head dynamic properties, failing closed if the chain has recorded a
// sticky commit error or cannot read committed head dynamic properties.
func (b *TronBackend) SolidifiedBlockNumStrict() (uint64, error) {
	dp, err := b.headDynamicPropertiesStrict()
	if err != nil {
		return 0, err
	}
	n := dp.LatestSolidifiedBlockNum()
	if n < 0 {
		return 0, nil
	}
	return uint64(n), nil
}

// ReorgEpoch returns the chain's monotonic fork-switch / offline-rewind counter
// so multi-step unpinned RPC reads can detect A->B->A reorgs without tearing.
func (b *TronBackend) ReorgEpoch() uint64 {
	if b == nil || b.chain == nil {
		return 0
	}
	return b.chain.reorgEpoch.Load()
}

func (b *TronBackend) LatestPbftBlockNum() (int64, error) {
	if b == nil || b.chain == nil || b.chain.DB() == nil {
		return -1, fmt.Errorf("latest pbft block number: nil database")
	}
	if errPtr := b.chain.commitErr.Load(); errPtr != nil {
		return -1, fmt.Errorf("settle head state snapshot: %w", *errPtr)
	}
	n, _, err := rawdb.ReadLatestPbftBlockNumStrict(b.chain.DB())
	if err != nil {
		return -1, err
	}
	if errPtr := b.chain.commitErr.Load(); errPtr != nil {
		return -1, fmt.Errorf("settle head state snapshot: %w", *errPtr)
	}
	return n, nil
}

// notFoundError marks genuine lookup-miss errors (as distinct from pruned-history
// or unexpected storage/index-inconsistency errors) so HTTP and gRPC handlers can
// map absent blocks cleanly without masking storage failures.
type notFoundError struct {
	msg string
}

func (e *notFoundError) Error() string  { return e.msg }
func (e *notFoundError) NotFound() bool { return true }

func isNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	var nf interface{ NotFound() bool }
	return errors.As(err, &nf) && nf.NotFound()
}

func (b *TronBackend) GetBlockByNumber(number uint64) (*types.Block, error) {
	return readStableHead(b, func() (*types.Block, error) { return b.readBlockByNumber(number) })
}

func (b *TronBackend) readBlockByNumber(number uint64) (*types.Block, error) {
	if current := b.chain.ArchiveReadableHead(); current != nil && number > current.Number() {
		return nil, &notFoundError{msg: fmt.Sprintf("block %d not found", number)}
	}
	if err := b.checkBlockNumberNotExpired(number); err != nil {
		return nil, err
	}
	block, ok, err := rawdb.ReadBlockStrict(b.chain.chaindb, number)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, &notFoundError{msg: fmt.Sprintf("block %d not found", number)}
	}
	return block, nil
}

// getBlockHeaderByNumber resolves a header-only *types.Block without decoding
// transaction bodies, backed by solidifiedHeaderCache for finalized heights.
func (b *TronBackend) getBlockHeaderByNumber(number uint64) (*types.Block, error) {
	return readStableHead(b, func() (*types.Block, error) { return b.readBlockHeaderByNumber(number) })
}

func (b *TronBackend) readBlockHeaderByNumber(number uint64) (*types.Block, error) {
	current := b.chain.ArchiveReadableHead()
	if current != nil {
		if number > current.Number() {
			return nil, &notFoundError{msg: fmt.Sprintf("block %d not found", number)}
		}
		if number == current.Number() {
			return current, nil
		}
	}
	if err := b.checkBlockNumberNotExpired(number); err != nil {
		return nil, err
	}
	var solidified uint64
	if current != nil {
		solidified = b.fastSolidifiedBlockNum(current.Number())
	}
	var epoch uint64
	if b.chain != nil {
		epoch = b.chain.solidifiedReorgEpoch.Load()
	}
	canCache := number <= solidified && (number == 0 || (b.chain != nil && b.chain.enforceFinalityFence()))
	if canCache {
		if cached, ok := b.solidifiedHeaders.get(number, epoch); ok {
			return cached, nil
		}
	}
	block, ok, err := rawdb.ReadBlockHeaderStrict(b.chain.chaindb, number)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, &notFoundError{msg: fmt.Sprintf("block %d not found", number)}
	}
	if canCache {
		b.solidifiedHeaders.put(number, epoch, block)
	}
	return block, nil
}

func (b *TronBackend) headBlockAndStateRootWithSeqStrict() (*types.Block, tcommon.Hash, uint64, error) {
	if b == nil || b.chain == nil {
		return nil, tcommon.Hash{}, 0, errors.New("head state root: nil backend")
	}
	const maxTransitionRetries = 16
	for attempt := 0; attempt <= maxTransitionRetries; attempt++ {
		seq1 := b.chain.HeadStateSeq()
		if seq1&1 != 0 {
			if attempt < maxTransitionRetries {
				runtime.Gosched()
				continue
			}
			return nil, tcommon.Hash{}, 0, errors.New("head state root: concurrent head state transition")
		}
		current := b.chain.CurrentBlock()
		if current == nil {
			return nil, tcommon.Hash{}, 0, errors.New("head state root: no current block")
		}
		root, ok, err := b.chain.stateRootForKnownBlockStrict(current)
		if err != nil {
			return nil, tcommon.Hash{}, 0, err
		}
		if !ok {
			return nil, tcommon.Hash{}, 0, fmt.Errorf("state root for current block %d not available", current.Number())
		}
		seq2 := b.chain.HeadStateSeq()
		curAfter := b.chain.CurrentBlock()
		if seq2 == seq1 && curAfter != nil && curAfter.Hash() == current.Hash() {
			return current, root, seq1, nil
		}
		runtime.Gosched()
	}
	return nil, tcommon.Hash{}, 0, errors.New("head state root: concurrent head state transition")
}

func (b *TronBackend) headBlockAndStateRootStrict() (*types.Block, tcommon.Hash, error) {
	current, root, _, err := b.headBlockAndStateRootWithSeqStrict()
	return current, root, err
}

// openPinnedHeadSession captures a single version-consistent view of the head
// block, state root, cold snapshot read view, and underlying KV store. When a
// blockbuffer is present it prefers a lightweight head-only MVCC snapshot
// under archiveSnapshotMu.RLock() without constructing PersistentHistoryReader
// or stalling on WaitForCommitSettled() under async commit; non-MVCC backends
// fall back to chainmu.
func (b *TronBackend) openPinnedHeadSession(ctx context.Context) (*archiveStateSession, error) {
	var session *archiveStateSession
	err := retryHistoryReadLeaseBusy(ctx, historyReadLeaseRetryBudget, func() error {
		var attemptErr error
		session, attemptErr = b.openPinnedHeadSessionOnce(ctx)
		return attemptErr
	})
	if err != nil {
		return nil, err
	}
	session.liveHead = true
	return session, nil
}

func (b *TronBackend) openPinnedHeadSessionOnce(ctx context.Context) (*archiveStateSession, error) {
	if b == nil || b.chain == nil {
		return nil, errors.New("head state root: nil backend")
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	pinCold := func() (state.StateDomainChangeColdHistory, func(), error) {
		cold := b.stateColdHistory
		if coldManager, ok := cold.(*snapshots.Manager); ok && coldManager != nil {
			pinned, release, err := coldManager.PinHistoryReadView()
			if err != nil {
				return nil, nil, err
			}
			if pinned != nil {
				pinned.SetColdRangeCache(b.archiveColdRangeCache())
			}
			return pinned, release, nil
		}
		return cold, nil, nil
	}
	if b.chain.buffer != nil {
		if err := lockRWMutexReadContext(ctx, &b.chain.archiveSnapshotMu); err != nil {
			return nil, err
		}
		if b.chain.closed.Load() {
			b.chain.archiveSnapshotMu.RUnlock()
			return nil, ErrBlockChainClosed
		}
		if errPtr := b.chain.commitErr.Load(); errPtr != nil {
			b.chain.archiveSnapshotMu.RUnlock()
			return nil, fmt.Errorf("settle head state snapshot: %w", *errPtr)
		}
		var capturedHead *types.Block
		snapshot, headNum, snapshotErr := b.chain.buffer.NewReadSnapshotThroughDynamic(func() (uint64, bool) {
			h := b.chain.archiveReadableHead()
			if h == nil {
				return 0, false
			}
			capturedHead = h
			return h.Number(), true
		})
		if snapshotErr == nil {
			readerColdHistory, releaseCold, coldErr := pinCold()
			if coldErr != nil {
				_ = snapshot.Close()
				b.chain.archiveSnapshotMu.RUnlock()
				return nil, coldErr
			}
			closeResources := func() {
				_ = snapshot.Close()
				if releaseCold != nil {
					releaseCold()
				}
			}
			chainView := b.newPinnedChainView(snapshot, readerColdHistory)
			root, ok, err := stateRootForKnownBlockStrictInView(chainView, snapshot, capturedHead)
			if err != nil {
				closeResources()
				b.chain.archiveSnapshotMu.RUnlock()
				return nil, err
			}
			if !ok {
				closeResources()
				b.chain.archiveSnapshotMu.RUnlock()
				return nil, fmt.Errorf("state root for head block %d not available", headNum)
			}
			solidified := b.fastSolidifiedBlockNum(headNum)
			b.chain.archiveSnapshotMu.RUnlock()
			return &archiveStateSession{
				headNum:     headNum,
				headHash:    capturedHead.Hash(),
				headBlock:   capturedHead,
				headRoot:    root,
				solidified:  solidified,
				kv:          snapshot,
				txRangeKV:   snapshot,
				chainView:   chainView,
				coldHistory: readerColdHistory,
				hotHistory:  snapshot.HotHistory(),
				release:     closeResources,
			}, nil
		}
		b.chain.archiveSnapshotMu.RUnlock()
		if !errors.Is(snapshotErr, blockbuffer.ErrReadSnapshotUnsupported) {
			return nil, fmt.Errorf("snapshot head state: %w", snapshotErr)
		}

		// Non-MVCC backend fallback (e.g. in-memory test DB): hold chainmu so
		// head metadata and flat latest rows remain version-consistent.
		if err := lockMutexContext(ctx, &b.chain.chainmu); err != nil {
			return nil, err
		}
		if b.chain.closed.Load() {
			b.chain.chainmu.Unlock()
			return nil, ErrBlockChainClosed
		}
		if b.chain.commitPending != nil {
			b.chain.WaitForCommitSettled()
		}
		if errPtr := b.chain.commitErr.Load(); errPtr != nil {
			b.chain.chainmu.Unlock()
			return nil, fmt.Errorf("settle head state snapshot: %w", *errPtr)
		}
		head := b.chain.archiveReadableHead()
		if head == nil {
			b.chain.chainmu.Unlock()
			return nil, errors.New("head state root: no current block")
		}
		headNum = head.Number()
		readerColdHistory, releaseCold, coldErr := pinCold()
		if coldErr != nil {
			b.chain.chainmu.Unlock()
			return nil, coldErr
		}
		root, ok, err := stateRootForKnownBlockStrictInView(b.chain.chaindb, b.chain.buffer, head)
		if err != nil {
			if releaseCold != nil {
				releaseCold()
			}
			b.chain.chainmu.Unlock()
			return nil, err
		}
		if !ok {
			if releaseCold != nil {
				releaseCold()
			}
			b.chain.chainmu.Unlock()
			return nil, fmt.Errorf("state root for head block %d not available", headNum)
		}
		solidified := b.fastSolidifiedBlockNum(headNum)
		return &archiveStateSession{
			headNum:     headNum,
			headHash:    head.Hash(),
			headBlock:   head,
			headRoot:    root,
			solidified:  solidified,
			kv:          b.chain.buffer,
			txRangeKV:   b.chain.buffer,
			chainView:   b.chain.chaindb,
			coldHistory: readerColdHistory,
			release: func() {
				if releaseCold != nil {
					releaseCold()
				}
				b.chain.chainmu.Unlock()
			},
		}, nil
	}
	current, root, _, err := b.headBlockAndStateRootWithSeqStrict()
	if err != nil {
		return nil, err
	}
	readerColdHistory, releaseCold, coldErr := pinCold()
	if coldErr != nil {
		return nil, coldErr
	}
	return &archiveStateSession{
		headNum:     current.Number(),
		headHash:    current.Hash(),
		headBlock:   current,
		headRoot:    root,
		coldHistory: readerColdHistory,
		release: func() {
			if releaseCold != nil {
				releaseCold()
			}
		},
	}, nil
}

func loadDynamicPropertiesChecked(kv ethdb.KeyValueReader, statedb *state.StateDB) (*state.DynamicProperties, error) {
	dp, err := state.LoadDynamicPropertiesStrict(kv, statedb)
	if err != nil {
		return nil, err
	}
	if statedb != nil {
		if stateErr := statedb.Error(); stateErr != nil {
			return nil, stateErr
		}
	}
	return dp, nil
}

func loadTVMExecutionDynamicPropertiesChecked(kv ethdb.KeyValueReader, statedb *state.StateDB) (*state.DynamicProperties, error) {
	dp, err := state.LoadTVMExecutionDynamicPropertiesStrict(kv, statedb)
	if err != nil {
		return nil, err
	}
	if statedb != nil {
		if stateErr := statedb.Error(); stateErr != nil {
			return nil, stateErr
		}
	}
	return dp, nil
}

func (b *TronBackend) loadHeadDynamicPropertiesInSession(statedb *state.StateDB, session *archiveStateSession) (*state.DynamicProperties, error) {
	if session != nil {
		if cached, hit := b.cachedHeadDynamicPropertiesForRoot(session.headRoot); hit {
			return cached, nil
		}
	}
	return loadDynamicPropertiesChecked(session.kvReader(b), statedb)
}

func (b *TronBackend) getAccountInHeadSession(addr tcommon.Address, session *archiveStateSession, notFoundMsg string) (*types.Account, error) {
	statedb, err := b.openStateInSession(session.headRoot, session)
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	acc := statedb.GetAccount(addr)
	if err := statedb.Error(); err != nil {
		return nil, fmt.Errorf("read account %s: %w", addr.Hex(), err)
	}
	if acc == nil {
		return nil, errors.New(notFoundMsg)
	}
	if session.headBlock == nil {
		return acc, nil
	}
	dp, err := b.loadHeadDynamicPropertiesInSession(statedb, session)
	if err != nil {
		return nil, fmt.Errorf("load account dynamic properties: %w", err)
	}
	if !accountNeedsUsageRecovery(acc, dp) {
		return acc, nil
	}
	return recoverAccountUsagesClone(acc, session.headBlock.Timestamp(), b.chain.GenesisTimestamp(), dp), nil
}

// BlockChain.prepareOpenState configures each freshly opened StateDB.
// Copies used for simulation and replay must retain that same genesis address.
func (b *TronBackend) copyExecutionState(src *state.StateDB) (*state.StateDB, error) {
	dst, err := src.Copy()
	if err != nil {
		return nil, err
	}
	if setter, ok := any(dst).(interface{ SetBlackholeAddress(tcommon.Address) }); ok {
		setter.SetBlackholeAddress(b.chain.BlackholeAddress())
	}
	return dst, nil
}

func (b *TronBackend) openStateInSession(root tcommon.Hash, session *archiveStateSession) (*state.StateDB, error) {
	statedb, err := b.chain.openState(root)
	if err != nil {
		return nil, err
	}
	if session != nil && session.kv != nil {
		statedb.SetStateCodeReader(session.kv)
		statedb.SetAccountKVIndexStore(session.kv)
	}
	return statedb, nil
}

func (b *TronBackend) headStateRootStrict() (tcommon.Hash, error) {
	if b == nil || b.chain == nil {
		return tcommon.Hash{}, errors.New("head state root: nil backend")
	}
	if errPtr := b.chain.commitErr.Load(); errPtr != nil {
		return tcommon.Hash{}, fmt.Errorf("settle head state snapshot: %w", *errPtr)
	}
	_, root, err := b.headBlockAndStateRootStrict()
	if err != nil {
		return tcommon.Hash{}, err
	}
	if errPtr := b.chain.commitErr.Load(); errPtr != nil {
		return tcommon.Hash{}, fmt.Errorf("settle head state snapshot: %w", *errPtr)
	}
	return root, nil
}

func (b *TronBackend) openPinnedHeadState() (*archiveStateSession, *state.StateDB, error) {
	session, err := b.openPinnedHeadSession(context.Background())
	if err != nil {
		return nil, nil, err
	}
	statedb, err := b.openStateInSession(session.headRoot, session)
	if err != nil {
		session.Close()
		return nil, nil, err
	}
	return session, statedb, nil
}

func (b *TronBackend) GetAccount(addr tcommon.Address) (*types.Account, error) {
	session, err := b.openPinnedHeadSession(context.Background())
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	defer session.Close()
	return b.getAccountInHeadSession(addr, session, "account not found")
}

// GetAccountAt returns the account as of the post-apply state of blockNum.
// Flat latest roots are commitments, not historical MPT snapshots, so all
// non-head reads go through flat temporal domain history. When blockNum equals
// the captured session head, read directly from the pinned head state so
// account materialization errors propagate instead of appearing as absence.
func (b *TronBackend) GetAccountAt(addr tcommon.Address, blockNum uint64) (*types.Account, error) {
	return b.GetAccountAtContext(context.Background(), addr, blockNum)
}

func (b *TronBackend) GetAccountAtContext(ctx context.Context, addr tcommon.Address, blockNum uint64) (*types.Account, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()
	if blockNum == session.headNum {
		return b.getAccountInHeadSession(addr, session, fmt.Sprintf("account not found at block %d", blockNum))
	}
	acc, err := b.readHistoricalAccountAt(session, addr, blockNum)
	if err != nil {
		return nil, fmt.Errorf("reconstruct account at block %d: %w", blockNum, err)
	}
	if acc == nil {
		return nil, fmt.Errorf("account not found at block %d", blockNum)
	}
	return b.recoverAccountAtSession(acc, session, blockNum)
}

func (b *TronBackend) recoverAccountAtSession(acc *types.Account, session *archiveStateSession, blockNum uint64) (*types.Account, error) {
	if acc == nil {
		return nil, nil
	}
	block, err := session.blockHeaderByNumber(b, blockNum)
	if err != nil {
		return nil, fmt.Errorf("load block header %d: %w", blockNum, err)
	}
	if block == nil {
		return acc, nil
	}
	var dp *state.DynamicProperties
	if blockNum == session.headNum {
		statedb, openErr := b.openStateInSession(session.headRoot, session)
		if openErr != nil {
			return nil, fmt.Errorf("open head state at block %d: %w", blockNum, openErr)
		}
		dp, err = b.loadHeadDynamicPropertiesInSession(statedb, session)
	} else {
		// Read only the 4 low-churn governance flags consulted by
		// accountNeedsUsageRecovery / recoverAccountUsagesClone instead of
		// scanning high-churn global weight/limit counters.
		dp, err = b.dynamicPropertiesAtKeys(session.reader, blockNum, accountUsageRecoveryDynamicPropertyKeys)
	}
	if err != nil {
		return nil, fmt.Errorf("reconstruct dynamic properties at block %d: %w", blockNum, err)
	}
	if !accountNeedsUsageRecovery(acc, dp) {
		return acc, nil
	}
	return recoverAccountUsagesClone(acc, block.Timestamp(), b.chain.GenesisTimestamp(), dp), nil
}

// RPC aliases retain errors.Is compatibility with the chain validators.
var (
	ErrTxTooLarge   = ErrTransactionTooLarge
	ErrTxExpired    = ErrTransactionExpiration
	ErrTaposInvalid = errors.New("Tapos check error")
)

// CheckBroadcastPreconditions validates broadcast pool capacity, duplicates,
// TAPOS, expiration, unknown protobuf fields (when AllowProtoFilterNum == 1),
// and envelope signatures against one committed head without mutating TxPool
// or executing actuator Validate(), matching tronapi.BroadcastPreflightBackend.
func (b *TronBackend) CheckBroadcastPreconditions(tx *types.Transaction) error {
	_, err := b.prepareBroadcastPreconditions(tx, false)
	return err
}

// BroadcastTransactionAuthoritative satisfies tronapi.AuthoritativeBroadcastBackend
// so HTTP and gRPC broadcast routes execute preflight, envelope validation,
// actuator Validate(), pool insertion, and P2P relay in one coherent state view.
func (b *TronBackend) BroadcastTransactionAuthoritative(tx *types.Transaction) error {
	return b.BroadcastTransaction(tx)
}

// BroadcastTransaction performs provisional, stateless admission against
// one committed head. Queued transactions do not spend balances or change
// permissions here. Block construction and import execute them in order.
// RPC handlers should use this directly, without pre-running ValidateTransaction.
func (b *TronBackend) BroadcastTransaction(tx *types.Transaction) error {
	normalized, err := b.prepareBroadcastPreconditions(tx, true)
	if err != nil {
		return err
	}
	if err := b.pool.Add(normalized); err != nil {
		if errors.Is(err, txpool.ErrAlreadyKnown) {
			return fmt.Errorf("%w: %w", ErrDuplicateTransaction, err)
		}
		return err
	}
	if b.txBroadcast != nil {
		b.txBroadcast.BroadcastTx(normalized)
	}
	return nil
}

func (b *TronBackend) prepareBroadcastPreconditions(tx *types.Transaction, runActuator bool) (*types.Transaction, error) {
	if b == nil || b.pool == nil {
		return nil, errors.New("transaction pool unavailable")
	}
	if b.chain == nil {
		return nil, wrapContractInfraError(errors.New("broadcast: no chain"))
	}
	if err := ValidateContractCount(tx); err != nil {
		return nil, contractValidationFailure(err)
	}
	if tx.Contract() == nil {
		return nil, contractValidationFailure(ErrNoContract)
	}
	if err := ValidateTxAuths(tx); err != nil {
		return nil, err
	}
	tx = types.NormalizeJavaTransaction(tx)
	// Apply both ValidateTxCommon size limits before checking the pool.
	// Expiration requires the committed timestamp captured in validateBroadcast.
	sizes := measureTransactionWireSizes(tx)
	if int64(sizes.full) > transactionMaxByteSize || int64(sizes.withoutRet)+2*maxResultSizeInTx > transactionMaxByteSize {
		return nil, ErrTxTooLarge
	}
	if count, capacity, _ := b.pool.Stats(); count >= capacity {
		return nil, txpool.ErrPoolFull
	}
	if b.pool.IsKnown(tx.Hash()) || (len(tx.Proto().RawData.ProtoReflect().GetUnknown()) > 0 && b.pendingByCanonicalID(tx.Hash()) != nil) {
		return nil, ErrDuplicateTransaction
	}
	if err := b.validateBroadcastWithMode(tx, runActuator); err != nil {
		return nil, err
	}
	return tx, nil
}

func (b *TronBackend) validateBroadcast(tx *types.Transaction) error {
	return b.validateBroadcastWithMode(tx, true)
}

func (b *TronBackend) validateBroadcastWithMode(tx *types.Transaction, runActuator bool) error {
	if b.chain.buffer == nil {
		return wrapContractInfraError(errors.New("broadcast: committed state unavailable"))
	}
	token := b.chain.permUpdatedOwners.CurrentToken()
	var head *types.Block
	statedb, reader, release, err := b.chain.committedStateView(&head)
	if err != nil {
		return wrapContractInfraError(err)
	}
	defer release()
	if head == nil {
		return wrapContractInfraError(errors.New("broadcast: no current block"))
	}
	if exists, err := b.chain.hasTransactionAt(tx, head); err != nil {
		return wrapContractInfraError(err)
	} else if exists {
		return ErrDuplicateTransaction
	}
	dp, err := loadDynamicPropertiesChecked(reader, statedb)
	if err != nil {
		return wrapContractInfraError(err)
	}
	// Mirrors java-tron Wallet.broadcastTransaction (Wallet.java:589) &
	// TransactionsMsgHandler.handleTransaction: check expiration against
	// getNextBlockSlotTime() before pushTransaction / validateTapos.
	nextSlotCount := int64(1)
	if dp.StateFlag() == 1 {
		if skip := dp.MaintenanceSkipSlots(); skip > 0 {
			nextSlotCount += skip
		}
	}
	nextSlotTime := head.Timestamp() + nextSlotCount*3000
	if err := ValidateTxCommon(tx, nextSlotTime); err != nil {
		return err
	}
	if err := validateBroadcastTAPOS(tx, reader); err != nil {
		return err
	}
	for _, sig := range tx.Signatures() {
		if !ValidateTxSignatureLength(sig) {
			return ErrInvalidTxSignatureLength
		}
	}
	if dp.AllowProtoFilterNum() == 1 {
		if err := checkAdmissionProto(tx); err != nil {
			return err
		}
	}
	if _, err := tx.DecodedContract(); err != nil {
		return contractValidationFailure(err)
	}
	nile := b.isNileNetwork()
	votes := &strictForkStatsReader{statedb: statedb}
	pq := nile && forks.PassVersionFromStore(votes, 37, dp.LatestBlockHeaderTimestamp(), dp.MaintenanceTimeInterval(), true)
	multi := forks.PassVersionFromStore(votes, 27, dp.LatestBlockHeaderTimestamp(), dp.MaintenanceTimeInterval(), nile)
	if votes.firstErr != nil {
		return wrapContractInfraError(votes.firstErr)
	}
	err = ValidateTxEnvelopeOnNetwork(tx, statedb, multi, pq, dp)
	if stateErr := statedb.Error(); stateErr != nil {
		return wrapContractInfraError(stateErr)
	}
	if err != nil {
		return err
	}
	if !runActuator {
		return nil
	}
	if err := ValidateTxAccountCreateType(tx); err != nil {
		return contractValidationFailure(err)
	}
	if err := ValidateTxCloseExchange(tx.ContractType(), dp); err != nil {
		return contractValidationFailure(err)
	}
	tx.SetValidatedPermToken(token)
	kv, ok := reader.(*blockbuffer.ReadSnapshot)
	if !ok {
		return wrapContractInfraError(errors.New("broadcast: incomplete committed state view"))
	}
	session := &archiveStateSession{headBlock: head, headNum: head.Number(), kv: kv, chainView: b.newPinnedChainView(kv, b.stateColdHistory)}
	return contractValidationFailure(b.validateContractInSession(tx, false, session, statedb, dp))
}

// Keep an unavailable TAPOS store distinct from a bad user reference.
func validateBroadcastTAPOS(tx *types.Transaction, reader ethdb.KeyValueReader) error {
	raw := tx.Proto().RawData
	key := rawdb.TaposRefStorageKeyFromReference(raw.RefBlockBytes)
	if key == nil || len(raw.RefBlockHash) != 8 {
		return fmt.Errorf("%w: %w", ErrTaposInvalid, ErrTaposBadLength)
	}
	if exists, err := reader.Has(key); err != nil {
		return wrapContractInfraError(err)
	} else if !exists {
		return fmt.Errorf("%w: %w", ErrTaposInvalid, ErrTaposUnknownRef)
	}
	ref, err := reader.Get(key)
	if err != nil {
		return wrapContractInfraError(err)
	}
	if len(ref) != 8 {
		return wrapContractInfraError(fmt.Errorf("corrupt TAPOS reference length %d", len(ref)))
	}
	if !bytes.Equal(ref, raw.RefBlockHash) {
		return fmt.Errorf("%w: %w", ErrTaposInvalid, ErrTaposHashMismatch)
	}
	return nil
}

func (b *TronBackend) isNileNetwork() bool {
	if b == nil || b.chain == nil {
		return false
	}
	switch b.chain.effectiveGenesisHash() {
	case params.NileGenesisHash:
		return true
	case params.MainnetGenesisHash:
		return false
	}
	cfg := b.chain.Config()
	return cfg != nil && (cfg.ChainID == params.NileChainConfig.ChainID || cfg.ChainID == 0xcd8690dc)
}

func (b *TronBackend) GetNodeInfo() *tronapi.NodeInfo {
	protocol := version.NetworkProtocolVersion(b.isNileNetwork())
	info := &tronapi.NodeInfo{
		Client: version.ClientName, Version: version.WithCommit(), ProtocolVersion: protocol,
		ConfigNodeInfo: &tronapi.NodeConfigInfo{CodeVersion: protocol},
		CurrentBlock:   b.BlockNumber(), Sync: b.SyncInfo(),
	}
	if b != nil && b.chain != nil {
		info.LastInsertTime = b.chain.LastInsertTime().UnixMilli()
	}
	return info
}

// SetNodeInfoProvider lets the node supply live network/backup settings,
// outbound flags and traffic counters that ChainConfig and PeerInfo lack.
// Wire at startup. The callback runs outside chain, cache and pool locks.
func (b *TronBackend) SetNodeInfoProvider(fn func() *corepb.NodeInfo) { b.nodeInfoFunc = fn }

// GetNodeInfoProto is the optional full Wallet response for HTTP/gRPC.
// The existing GetNodeInfo interface carries only the compact diagnostics.
func (b *TronBackend) GetNodeInfoProto() *corepb.NodeInfo {
	info := &corepb.NodeInfo{}
	if b.nodeInfoFunc != nil {
		if supplied := b.nodeInfoFunc(); supplied != nil {
			info = proto.Clone(supplied).(*corepb.NodeInfo)
		}
	}
	if info.ConfigNodeInfo == nil {
		info.ConfigNodeInfo = &corepb.NodeInfo_ConfigNodeInfo{MinParticipationRate: params.MinParticipationRate, SupportConstant: true}
	}
	cfg := info.ConfigNodeInfo
	cfg.CodeVersion = version.NetworkProtocolVersion(b.isNileNetwork())
	cfg.DbVersion = 2
	havePeerDirections := len(info.PeerInfoList) != 0
	if !havePeerDirections && b.peersFunc != nil {
		for _, peer := range b.peersFunc() {
			if peer != nil {
				info.PeerInfoList = append(info.PeerInfoList, &corepb.NodeInfo_PeerInfo{Host: peer.Host, Port: int32(peer.Port)})
			}
		}
	}
	if len(info.PeerInfoList) > 0 {
		if info.ActiveConnectCount+info.PassiveConnectCount == 0 && havePeerDirections {
			for _, p := range info.PeerInfoList {
				if p.GetIsActive() {
					info.ActiveConnectCount++
				} else {
					info.PassiveConnectCount++
				}
			}
		}
		if info.TotalFlow == 0 {
			for _, p := range info.PeerInfoList {
				info.TotalFlow += p.GetInFlow()
			}
		}
	}
	if n := info.ActiveConnectCount + info.PassiveConnectCount; n > 0 {
		info.CurrentConnectCount = n
	} else if len(info.PeerInfoList) > 0 {
		info.CurrentConnectCount = int32(len(info.PeerInfoList))
	} else if info.CurrentConnectCount == 0 {
		if syncInfo := b.SyncInfo(); syncInfo != nil {
			info.CurrentConnectCount = int32(syncInfo.PeerCount)
		}
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	if info.MachineInfo == nil {
		info.MachineInfo = &corepb.NodeInfo_MachineInfo{}
	}
	machine := info.MachineInfo
	machine.ThreadCount, machine.CpuCount = int32(runtime.NumGoroutine()), int32(runtime.NumCPU())
	machine.OsName, machine.JavaVersion = runtime.GOOS, runtime.Version()
	machine.JvmTotalMemory, machine.JvmFreeMemory = int64(mem.HeapSys), int64(mem.HeapIdle)
	if b.chain == nil {
		return info
	}
	if chainCfg := b.chain.Config(); chainCfg != nil {
		cfg.P2PVersion = strconv.Itoa(int(chainCfg.P2PVersion))
		if cfg.ListenPort == 0 {
			cfg.ListenPort = int32(chainCfg.P2PPort)
		}
	}
	describe := func(blk *types.Block) string {
		return fmt.Sprintf("Num:%d,ID:%s", blk.Number(), types.CanonicalJavaBlockHash(blk).Hex())
	}
	// Manager.fetchSyncBeginNumber subtracts the revocable block count.
	// Read the committed layer list outside the pinned session's locks.
	head, _ := readStableHead(b, func() (*types.Block, error) {
		current := b.chain.ArchiveReadableHead()
		if current != nil && b.chain.buffer != nil {
			pending := b.chain.buffer.PendingBlocks()
			info.BeginSyncNum = max(0, int64(current.Number())-int64(len(pending)))
		}
		return current, nil
	})
	if head == nil {
		return info
	}
	info.Block = describe(head)
	if b.chain.stateDB == nil {
		return info
	}
	session, sdb, err := b.openPinnedHeadState()
	if err != nil {
		return info
	}
	defer session.Close()
	dp, err := b.headDynamicPropertiesInSession(session, sdb)
	if err != nil {
		return info
	}
	info.Block = describe(session.headBlock)
	cfg.AllowCreationOfContracts, _ = dp.Get("allow_creation_of_contracts")
	cfg.AllowAdaptiveEnergy, _ = dp.Get("allow_adaptive_energy")
	if solid, err := b.solidReference(session, dp); err == nil {
		info.SolidityBlock = describe(solid)
		if session.headBlock.Hash() != head.Hash() || b.chain.buffer == nil {
			info.BeginSyncNum = int64(solid.Number())
		}
	}
	return info
}

func (b *TronBackend) PendingTransactionCount() int {
	if b.pool == nil {
		return 0
	}
	return b.pool.Count()
}

func (b *TronBackend) GetContract(addr tcommon.Address) (*contractpb.SmartContract, error) {
	session, err := b.openPinnedHeadSession(context.Background())
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	defer session.Close()
	statedb, err := b.openStateInSession(session.headRoot, session)
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	sc := statedb.GetContract(addr)
	if err := statedb.Error(); err != nil {
		return nil, fmt.Errorf("read contract %s: %w", addr.Hex(), err)
	}
	if sc == nil {
		return nil, fmt.Errorf("contract not found")
	}
	return sc, nil
}

// GetContractInfo returns the contract metadata along with its deployed runtime
// bytecode (distinct from creation initcode) and dynamic-energy ContractState,
// matching java-tron's Wallet.getContractInfo.
func (b *TronBackend) GetContractInfo(addr tcommon.Address) (*contractpb.SmartContractDataWrapper, error) {
	session, err := b.openPinnedHeadSession(context.Background())
	if err != nil {
		return nil, fmt.Errorf("read head state root: %w", err)
	}
	defer session.Close()
	return b.getContractInfoInHeadSession(addr, session)
}

func (b *TronBackend) getContractInfoInHeadSession(addr tcommon.Address, session *archiveStateSession) (*contractpb.SmartContractDataWrapper, error) {
	statedb, err := b.openStateInSession(session.headRoot, session)
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	sc := statedb.GetContract(addr)
	if err := statedb.Error(); err != nil {
		return nil, fmt.Errorf("read contract %s: %w", addr.Hex(), err)
	}
	if sc == nil {
		return nil, fmt.Errorf("contract not found")
	}
	dp, err := b.loadHeadDynamicPropertiesInSession(statedb, session)
	if err != nil {
		return nil, fmt.Errorf("load contract info dynamic properties: %w", err)
	}
	baseCodeKV, baseColdCode, coldCutoff, srcErr := b.resolveStrictStateCodeSources(session.headNum, session)
	if srcErr != nil {
		return nil, srcErr
	}
	codeReader, coldCode := attachStrictStateCodeReaders(statedb, baseCodeKV, baseColdCode, coldCutoff)
	runtimeCode, codeErr := readContractCodeChecked(statedb, addr, false)
	if checkErr := codeReader.Check(coldCode); checkErr != nil {
		if errors.Is(checkErr, context.Canceled) || errors.Is(checkErr, context.DeadlineExceeded) {
			return nil, checkErr
		}
		return nil, wrapContractInfraError(checkErr)
	}
	if codeErr != nil {
		return nil, codeErr
	}
	wrapper := &contractpb.SmartContractDataWrapper{
		SmartContract: sc,
		Runtimecode:   append([]byte(nil), runtimeCode...),
	}
	cs, ok, err := statedb.ReadContractStateStrict(addr)
	if err != nil {
		return nil, fmt.Errorf("read contract state: %w", err)
	}
	if ok && cs != nil {
		cloned, _ := proto.Clone(cs.Proto()).(*contractpb.ContractState)
		csCopy := types.NewContractStateFromPB(cloned)
		csCopy.CatchUpToCycle(
			dp.CurrentCycleNumber(),
			dp.DynamicEnergyThreshold(),
			dp.DynamicEnergyIncreaseFactor(),
			dp.DynamicEnergyMaxFactor(),
			dp.AllowStrictMath(),
		)
		wrapper.ContractState = csCopy.Proto()
	} else {
		wrapper.ContractState = types.NewContractState(dp.CurrentCycleNumber()).Proto()
	}
	return wrapper, nil
}

var contractInfoDynamicPropertyKeys = []string{
	"current_cycle_number",
	"dynamic_energy_threshold",
	"dynamic_energy_increase_factor",
	"dynamic_energy_max_factor",
	"allow_strict_math",
}

// GetContractInfoAt returns contract metadata, deployed runtime bytecode, and
// caught-up dynamic-energy ContractState as of the end of blockNum.
func (b *TronBackend) GetContractInfoAt(addr tcommon.Address, blockNum uint64) (*contractpb.SmartContractDataWrapper, error) {
	return b.GetContractInfoAtContext(context.Background(), addr, blockNum)
}

func (b *TronBackend) GetContractInfoAtContext(ctx context.Context, addr tcommon.Address, blockNum uint64) (*contractpb.SmartContractDataWrapper, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()
	if blockNum == session.headNum {
		return b.getContractInfoInHeadSession(addr, session)
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	sc, err := session.reader.ContractAt(addr, blockNum)
	if err != nil {
		return nil, fmt.Errorf("read contract metadata at block %d: %w", blockNum, err)
	}
	if sc == nil {
		return nil, fmt.Errorf("contract not found")
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if session.headRoot == (tcommon.Hash{}) {
		return nil, fmt.Errorf("state root for block %d not available", blockNum)
	}
	baseCodeKV, baseColdCode, coldCutoff, srcErr := b.resolveStrictStateCodeSources(blockNum, session)
	if srcErr != nil {
		return nil, srcErr
	}
	statedb, err := b.chain.openState(session.headRoot)
	if err != nil {
		return nil, fmt.Errorf("open state: %w", err)
	}
	if session.kv != nil {
		statedb.SetStateCodeReader(session.kv)
		statedb.SetAccountKVIndexStore(session.kv)
	}
	statedbCopy, err := b.copyExecutionState(statedb)
	if err != nil {
		return nil, fmt.Errorf("copy state: %w", err)
	}
	if session.kv != nil {
		statedbCopy.SetAccountKVIndexStore(session.kv)
	}
	statedbCopy.SetHistoricalLatestView(session.reader, blockNum)
	codeReader, coldCode := attachStrictStateCodeReaders(statedbCopy, baseCodeKV, baseColdCode, coldCutoff)
	runtimeCode, codeErr := readContractCodeChecked(statedbCopy, addr, false)
	if checkErr := codeReader.Check(coldCode); checkErr != nil {
		if errors.Is(checkErr, context.Canceled) || errors.Is(checkErr, context.DeadlineExceeded) {
			return nil, checkErr
		}
		return nil, fmt.Errorf("read contract code %s at block %d: %w", addr.Hex(), blockNum, wrapContractInfraError(checkErr))
	}
	if codeErr != nil {
		return nil, codeErr
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	dp, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, contractInfoDynamicPropertyKeys)
	if err != nil {
		return nil, fmt.Errorf("reconstruct contract info dynamic properties at block %d: %w", blockNum, err)
	}
	wrapper := &contractpb.SmartContractDataWrapper{
		SmartContract: sc,
		Runtimecode:   append([]byte(nil), runtimeCode...),
	}
	cs, ok, err := statedbCopy.ReadContractStateStrict(addr)
	if err != nil {
		return nil, fmt.Errorf("read contract state at block %d: %w", blockNum, err)
	}
	if ok && cs != nil {
		cloned, _ := proto.Clone(cs.Proto()).(*contractpb.ContractState)
		csCopy := types.NewContractStateFromPB(cloned)
		csCopy.CatchUpToCycle(
			dp.CurrentCycleNumber(),
			dp.DynamicEnergyThreshold(),
			dp.DynamicEnergyIncreaseFactor(),
			dp.DynamicEnergyMaxFactor(),
			dp.AllowStrictMath(),
		)
		wrapper.ContractState = csCopy.Proto()
	} else {
		wrapper.ContractState = types.NewContractState(dp.CurrentCycleNumber()).Proto()
	}
	return wrapper, nil
}

// CurrentBlockHash returns the canonical head block hash in O(1) without
// deserializing a full block body from storage.
func (b *TronBackend) CurrentBlockHash() (tcommon.Hash, bool) {
	if b == nil || b.chain == nil {
		return tcommon.Hash{}, false
	}
	current := b.CurrentBlock()
	if current == nil {
		return tcommon.Hash{}, false
	}
	return current.Hash(), true
}

// TotalSignNum returns the dynamic property total_sign_num (default 5).
func (b *TronBackend) TotalSignNum() int {
	dp, err := b.headDynamicPropertiesStrict()
	if err != nil || dp == nil {
		return 5
	}
	if n := dp.TotalSignNum(); n > 0 {
		return int(n)
	}
	return 5
}

func (b *TronBackend) GetContractAt(addr tcommon.Address, blockNum uint64) (*contractpb.SmartContract, error) {
	session, err := b.archiveStateAt(blockNum)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	sc, err := session.reader.ContractAt(addr, blockNum)
	if err != nil {
		return nil, fmt.Errorf("read contract metadata at block %d: %w", blockNum, err)
	}
	return sc, nil
}

func optionalContractAddr(addr tcommon.Address) *tcommon.Address {
	if addr == (tcommon.Address{}) {
		return nil
	}
	a := addr
	return &a
}

func optionalContractAddrForOpts(addr tcommon.Address, opts tronapi.ContractCallOptions) *tcommon.Address {
	if opts.NonEmptyContractAddress {
		a := addr
		return &a
	}
	return optionalContractAddr(addr)
}

func (b *TronBackend) TriggerConstantContract(owner, contractAddr tcommon.Address, data []byte, energyLimit int64) (*tronapi.TriggerResult, error) {
	return b.TriggerConstantContractWithOptions(owner, contractAddr, data, tronapi.ContractCallOptions{EnergyLimit: energyLimit})
}

func (b *TronBackend) TriggerConstantContractWithOptions(owner, contractAddr tcommon.Address, data []byte, opts tronapi.ContractCallOptions) (*tronapi.TriggerResult, error) {
	return b.TriggerConstantContractWithOptionsContext(context.Background(), owner, contractAddr, data, opts)
}

func (b *TronBackend) TriggerConstantContractWithOptionsContext(ctx context.Context, owner, contractAddr tcommon.Address, data []byte, opts tronapi.ContractCallOptions) (*tronapi.TriggerResult, error) {
	return b.triggerConstantContractContext(ctx, owner, optionalContractAddrForOpts(contractAddr, opts), data, opts, true)
}

func (b *TronBackend) triggerConstantContractContext(ctx context.Context, owner tcommon.Address, contractAddr *tcommon.Address, data []byte, opts tronapi.ContractCallOptions, captureRevertLogs bool) (*tronapi.TriggerResult, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	session, err := b.openPinnedHeadSession(ctx)
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			return nil, err
		}
		return nil, wrapContractInfraError(fmt.Errorf("read head state root: %w", err))
	}
	defer session.Close()
	return b.triggerConstantContractAtRootWithCapsule(ctx, owner, contractAddr, data, opts, session.headRoot, session.headBlock, session, session.headNum, nil, captureRevertLogs)
}

func (b *TronBackend) TriggerConstantContractAt(owner, contractAddr tcommon.Address, data []byte, energyLimit int64, blockNum uint64) (*tronapi.TriggerResult, error) {
	return b.TriggerConstantContractAtContext(context.Background(), owner, contractAddr, data, energyLimit, blockNum)
}

func (b *TronBackend) TriggerConstantContractAtContext(ctx context.Context, owner, contractAddr tcommon.Address, data []byte, energyLimit int64, blockNum uint64) (*tronapi.TriggerResult, error) {
	return b.TriggerConstantContractWithOptionsAtContext(ctx, owner, contractAddr, data, tronapi.ContractCallOptions{EnergyLimit: energyLimit}, blockNum)
}

func (b *TronBackend) TriggerConstantContractWithOptionsAt(owner, contractAddr tcommon.Address, data []byte, opts tronapi.ContractCallOptions, blockNum uint64) (*tronapi.TriggerResult, error) {
	return b.TriggerConstantContractWithOptionsAtContext(context.Background(), owner, contractAddr, data, opts, blockNum)
}

func (b *TronBackend) TriggerConstantContractWithOptionsAtContext(ctx context.Context, owner, contractAddr tcommon.Address, data []byte, opts tronapi.ContractCallOptions, blockNum uint64) (*tronapi.TriggerResult, error) {
	return b.triggerConstantContractAtContext(ctx, owner, optionalContractAddrForOpts(contractAddr, opts), data, opts, blockNum, true)
}

func (b *TronBackend) triggerConstantContractAtContext(ctx context.Context, owner tcommon.Address, contractAddr *tcommon.Address, data []byte, opts tronapi.ContractCallOptions, blockNum uint64, captureRevertLogs bool) (*tronapi.TriggerResult, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			return nil, err
		}
		return nil, wrapContractInfraError(err)
	}
	defer session.Close()
	block, err := session.blockHeaderByNumber(b, blockNum)
	if err != nil {
		return nil, wrapContractInfraError(err)
	}
	if block == nil {
		return nil, wrapContractInfraError(fmt.Errorf("block %d not found", blockNum))
	}
	root, err := session.executionRoot(blockNum, block)
	if err != nil {
		return nil, wrapContractInfraError(err)
	}
	return b.triggerConstantContractAtRootWithCapsule(ctx, owner, contractAddr, data, opts, root, block, session, blockNum, nil, captureRevertLogs)
}

func (b *TronBackend) archiveExecutionRoot(blockNum uint64, session *archiveStateSession) (tcommon.Hash, error) {
	if session != nil && blockNum == session.headNum {
		return session.headRoot, nil
	}
	if session != nil && session.chainView != nil {
		return session.executionRoot(blockNum, nil)
	}
	if root, ok, err := b.chain.stateRootAtBlockStrict(blockNum); err != nil {
		return tcommon.Hash{}, err
	} else if ok {
		return root, nil
	}
	if session != nil && blockNum < session.headNum {
		return session.headRoot, nil
	}
	return tcommon.Hash{}, fmt.Errorf("state root for block %d not available", blockNum)
}

const (
	defaultArchiveConstantCallTimeout = 30 * time.Second
	defaultConstantCallEnergyLimit    = int64(30_000_000)
	maxConstantCallEnergyLimit        = int64(100_000_000) // java-tron CommonParameter.maxEnergyLimitForConstant
)

const javaInsufficientBalanceMsg = "Validate InternalTransfer error, balance is not sufficient."

func wrapContractValidateError(err error) error {
	if err == nil {
		return nil
	}
	var ve *tronapi.ContractValidateError
	if errors.As(err, &ve) {
		return err
	}
	return &tronapi.ContractValidateError{Err: err}
}

func wrapContractInfraError(err error) error {
	if err == nil {
		return nil
	}
	var ie *tronapi.ContractInfraError
	if errors.As(err, &ie) {
		return err
	}
	return &tronapi.ContractInfraError{Err: err}
}

func wrapEstimateProbeError(res *tronapi.TriggerResult, err error) error {
	if err == nil {
		return nil
	}
	var ie *tronapi.ContractInfraError
	if errors.As(err, &ie) {
		return err
	}
	var ve *tronapi.ContractValidateError
	if errors.As(err, &ve) {
		return err
	}
	if errors.Is(err, vm.ErrInsufficientBalance) {
		return &tronapi.ContractValidateError{Err: err, Msg: javaInsufficientBalanceMsg}
	}
	if errors.Is(err, vm.ErrAlreadyTimeOut) || errors.Is(err, vm.ErrTraceTimeout) || errors.Is(err, vm.ErrUnreproducibleJavaHashMapOrder) {
		return err
	}
	if res != nil {
		if res.Reverted || errors.Is(err, vm.ErrExecutionReverted) {
			return &tronapi.ContractExeError{Err: err, Msg: "REVERT opcode executed"}
		}
		var ce *tronapi.ContractExeError
		if errors.As(err, &ce) {
			return err
		}
		return &tronapi.ContractExeError{Err: err, Msg: res.RuntimeError}
	}
	return err
}

func (b *TronBackend) energyLimitForkBlockNum() int64 {
	if b == nil || b.chain == nil {
		return params.DefaultBlockNumForEnergyLimit
	}
	return b.chain.Config().EnergyLimitForkBlockNum()
}

// checkTokenValueAndIdForDP mirrors java-tron VMActuator.checkTokenValueAndId
// (VMActuator.java:682-696): gated on both allow_tvm_transfer_trc10 and
// allow_multi_sign.
func checkTokenValueAndIdForDP(tokenValue, tokenID int64, allowTrc10 bool, dp *state.DynamicProperties) error {
	if !allowTrc10 {
		return nil
	}
	allowMultiSign := true
	if dp != nil {
		allowMultiSign = dp.AllowMultiSign()
		if dpErr := dp.LazyError(); dpErr != nil {
			return wrapContractInfraError(dpErr)
		}
	}
	if allowMultiSign {
		// VMConstant.MIN_TOKEN_ID = 1_000_000 (firstAssetTokenID - 1):
		// tokenId must be 0 or > 1_000_000.
		if tokenID != 0 && tokenID < firstAssetTokenID {
			return wrapContractValidateError(fmt.Errorf("tokenId must be > %d", firstAssetTokenID-1))
		}
		if tokenValue > 0 && tokenID == 0 {
			return wrapContractValidateError(fmt.Errorf("invalid arguments with tokenValue = %d, tokenId = %d", tokenValue, tokenID))
		}
	}
	return nil
}

func resolveConstantCallEnergyLimit(opts tronapi.ContractCallOptions, dp *state.DynamicProperties) (int64, error) {
	energyFee := int64(420)
	maxFeeLimit := int64(math.MaxInt64)
	hasMaxFeeLimit := false
	if dp != nil {
		if fee := dp.EnergyFee(); fee > 0 {
			energyFee = fee
		}
		maxFeeLimit = dp.MaxFeeLimit()
		hasMaxFeeLimit = true
		if dpErr := dp.LazyError(); dpErr != nil {
			return 0, wrapContractInfraError(dpErr)
		}
	}
	// Match java-tron ProposalUtil.java:405-421 & VMActuator.java:379-383,528-532:
	// feeLimit must be >= 0 and <= maxFeeLimit (including max_fee_limit == 0).
	if opts.FeeLimit < 0 || (hasMaxFeeLimit && opts.FeeLimit > maxFeeLimit) {
		if hasMaxFeeLimit {
			return 0, wrapContractValidateError(fmt.Errorf("feeLimit must be >= 0 and <= %d", maxFeeLimit))
		}
		return 0, wrapContractValidateError(errors.New("feeLimit must be >= 0"))
	}
	// Match java-tron VMActuator.java:104,129-134,528-537:
	// Omitted fee_limit defaults to maxEnergyLimitForConstant (100,000,000);
	// explicit fee_limit bounds energy by fee_limit / energyFee (capped at 100M).
	limit := maxConstantCallEnergyLimit
	if opts.FeeLimit > 0 {
		capFromFee := opts.FeeLimit / energyFee
		if capFromFee < limit {
			limit = capFromFee
		}
	}
	if opts.EnergyLimit > 0 && opts.EnergyLimit < limit {
		limit = opts.EnergyLimit
	}
	return limit, nil
}

// validateTopLevelTRXTransfer mirrors java-tron VMActuator.java:451-453,573-575
// and VMUtils.validateForSmartContract (VMUtils.java:94-135) for top-level
// positive TRX transfers into a smart contract.
func validateTopLevelTRXTransfer(statedb *state.StateDB, owner, target tcommon.Address, callValue int64, targetCreated, invalidOwner bool) error {
	if callValue <= 0 {
		return nil
	}
	if invalidOwner || owner[0] != 0x41 {
		return wrapContractValidateError(errors.New("Invalid ownerAddress!"))
	}
	if !targetCreated || target != (tcommon.Address{}) {
		if target[0] != 0x41 {
			return wrapContractValidateError(errors.New("Invalid toAddress!"))
		}
		if owner == target {
			return wrapContractValidateError(errors.New("Cannot transfer TRX to yourself."))
		}
	}
	ownerAcc := statedb.GetAccount(owner)
	if err := statedb.Error(); err != nil {
		return wrapContractInfraError(err)
	}
	if ownerAcc == nil {
		return wrapContractValidateError(errors.New("Validate InternalTransfer error, no OwnerAccount."))
	}
	var toAcc *types.Account
	if !targetCreated {
		toAcc = statedb.GetAccount(target)
		if err := statedb.Error(); err != nil {
			return wrapContractInfraError(err)
		}
		if toAcc == nil {
			return wrapContractValidateError(errors.New("Validate InternalTransfer error, no ToAccount. And not allowed to create an account in a smartContract."))
		}
	}
	if ownerAcc.Balance() < callValue {
		return &tronapi.ContractValidateError{Err: vm.ErrInsufficientBalance, Msg: javaInsufficientBalanceMsg}
	}
	if toAcc != nil && toAcc.Balance() > math.MaxInt64-callValue {
		return wrapContractValidateError(errors.New("long overflow"))
	}
	return nil
}

// validateTopLevelTRC10Transfer mirrors java-tron VMActuator.java:454-457,576-579
// and VMUtils.validateForSmartContract (VMUtils.java:137-202) for top-level
// positive TRC10 transfers whenever allow_tvm_transfer_trc10 is active.
func validateTopLevelTRC10Transfer(statedb *state.StateDB, dp *state.DynamicProperties, owner, target tcommon.Address, tokenID, tokenValue int64, targetCreated, invalidOwner bool) error {
	if tokenValue <= 0 {
		return nil
	}
	if invalidOwner || owner[0] != 0x41 {
		return wrapContractValidateError(errors.New("Invalid ownerAddress"))
	}
	if !targetCreated || target != (tcommon.Address{}) {
		if target[0] != 0x41 {
			return wrapContractValidateError(errors.New("Invalid toAddress"))
		}
		if owner == target {
			return wrapContractValidateError(errors.New("Cannot transfer asset to yourself."))
		}
	}
	ownerAcc := statedb.GetAccount(owner)
	if err := statedb.Error(); err != nil {
		return wrapContractInfraError(err)
	}
	if ownerAcc == nil {
		return wrapContractValidateError(errors.New("No owner account!"))
	}
	allowSameTokenName := true
	if dp != nil {
		allowSameTokenName = dp.AllowSameTokenName()
		if dpErr := dp.LazyError(); dpErr != nil {
			return wrapContractInfraError(dpErr)
		}
	}
	var tokenName []byte
	if allowSameTokenName {
		if tokenID <= 0 {
			return wrapContractValidateError(errors.New("No asset !"))
		}
		_, ok, err := statedb.ReadAssetIssueStrict(tokenID)
		if err != nil {
			return wrapContractInfraError(err)
		}
		if stateErr := statedb.Error(); stateErr != nil {
			return wrapContractInfraError(stateErr)
		}
		if !ok {
			return wrapContractValidateError(errors.New("No asset !"))
		}
	} else {
		tokenName = []byte(strconv.FormatInt(tokenID, 10))
		_, ok, err := statedb.ReadAssetIssueByNameStrict(tokenName)
		if err != nil {
			return wrapContractInfraError(err)
		}
		if stateErr := statedb.Error(); stateErr != nil {
			return wrapContractInfraError(stateErr)
		}
		if !ok {
			return wrapContractValidateError(errors.New("No asset !"))
		}
	}
	ownerBal, err := statedb.GetTRC10BalanceFinalStrict(owner, tokenName, tokenID, allowSameTokenName)
	if err != nil {
		return wrapContractInfraError(err)
	}
	if stateErr := statedb.Error(); stateErr != nil {
		return wrapContractInfraError(stateErr)
	}
	if ownerBal <= 0 {
		return &tronapi.ContractValidateError{Err: vm.ErrInsufficientBalance, Msg: "assetBalance must greater than 0."}
	}
	if tokenValue > ownerBal {
		return &tronapi.ContractValidateError{Err: vm.ErrInsufficientBalance, Msg: "assetBalance is not sufficient."}
	}
	if !targetCreated {
		toAcc := statedb.GetAccount(target)
		if err := statedb.Error(); err != nil {
			return wrapContractInfraError(err)
		}
		if toAcc == nil {
			return wrapContractValidateError(errors.New("Validate InternalTransfer error, no ToAccount. And not allowed to create account in smart contract."))
		}
		toBal, err := statedb.GetTRC10BalanceFinalStrict(target, tokenName, tokenID, allowSameTokenName)
		if err != nil {
			return wrapContractInfraError(err)
		}
		if stateErr := statedb.Error(); stateErr != nil {
			return wrapContractInfraError(stateErr)
		}
		if toBal > math.MaxInt64-tokenValue {
			return wrapContractValidateError(errors.New("long overflow"))
		}
	}
	return nil
}

var backendEmptyCodeHash = tcommon.BytesToHash(tcrypto.Keccak256(nil))

var errStateCodeNotFound = errors.New("state code not found")

// strictStateCodeColdHistory wraps StateCodeColdHistoryAtOrBefore during
// constant execution and energy estimation so any cold-code error or hash
// mismatch during actual VM execution is latched immediately and every validly
// served codeHash is recorded (eliminating independent post-execution lookups).
type strictStateCodeColdHistory struct {
	base     state.StateCodeColdHistoryAtOrBefore
	mu       sync.Mutex
	firstErr error
	served   map[tcommon.Hash]struct{}
}

func newStrictStateCodeColdHistory(base state.StateCodeColdHistoryAtOrBefore) *strictStateCodeColdHistory {
	if base == nil {
		return nil
	}
	return &strictStateCodeColdHistory{base: base}
}

func (c *strictStateCodeColdHistory) recordErr(err error) {
	if err == nil {
		return
	}
	c.mu.Lock()
	if c.firstErr == nil {
		c.firstErr = err
	}
	c.mu.Unlock()
}

func (c *strictStateCodeColdHistory) Err() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.firstErr
}

func (c *strictStateCodeColdHistory) WasServed(hash tcommon.Hash) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	_, ok := c.served[hash]
	c.mu.Unlock()
	return ok
}

func (c *strictStateCodeColdHistory) GetCodeAtOrBefore(codeHash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
	code, ok, err := c.base.GetCodeAtOrBefore(codeHash, txNum)
	if err != nil {
		wrapped := fmt.Errorf("read cold contract code %s: %w", codeHash.Hex(), err)
		c.recordErr(wrapped)
		return nil, false, wrapped
	}
	if !ok || len(code) == 0 {
		// Latch immediately on clean miss or empty bytes for any required
		// non-empty codeHash so a later hit on the same child contract cannot
		// conceal an earlier skipped execution (P2-R9-01).
		if codeHash != (tcommon.Hash{}) && codeHash != backendEmptyCodeHash {
			missErr := fmt.Errorf("contract runtime code unavailable codeHash=%s; active CodeDomain snapshot or hot state-code row is missing", codeHash.Hex())
			c.recordErr(missErr)
		}
		return nil, false, nil
	}
	if actual := tcommon.Keccak256(code); actual != codeHash {
		mismatch := fmt.Errorf("cold state code hash mismatch codeHash=%s", codeHash.Hex())
		c.recordErr(mismatch)
		return nil, false, mismatch
	}
	c.mu.Lock()
	if c.served == nil {
		c.served = make(map[tcommon.Hash]struct{})
	}
	c.served[codeHash] = struct{}{}
	c.mu.Unlock()
	return code, true, nil
}

// strictStateCodeKVReader wraps an ethdb.KeyValueReader passed to
// StateDB.SetStateCodeReader during constant execution and energy estimation so
// any nested bytecode lookup for a non-empty codeHash that hits a DB read error,
// hash mismatch, or missing row (not actually served by strictStateCodeColdHistory
// during execution) fails closed as *tronapi.ContractInfraError.
type strictStateCodeKVReader struct {
	base         ethdb.KeyValueReader
	mu           sync.Mutex
	firstErr     error
	missedHashes map[tcommon.Hash]struct{}
}

func newStrictStateCodeKVReader(base ethdb.KeyValueReader) *strictStateCodeKVReader {
	if base == nil {
		return nil
	}
	return &strictStateCodeKVReader{base: base}
}

func (r *strictStateCodeKVReader) recordErr(err error) {
	if err == nil {
		return
	}
	r.mu.Lock()
	if r.firstErr == nil {
		r.firstErr = err
	}
	r.mu.Unlock()
}

func (r *strictStateCodeKVReader) recordMiss(hash tcommon.Hash) {
	if hash == (tcommon.Hash{}) || hash == backendEmptyCodeHash {
		return
	}
	r.mu.Lock()
	if r.missedHashes == nil {
		r.missedHashes = make(map[tcommon.Hash]struct{})
	}
	r.missedHashes[hash] = struct{}{}
	r.mu.Unlock()
}

func (r *strictStateCodeKVReader) IsKeyNotFound(err error) bool {
	return errors.Is(err, errStateCodeNotFound)
}

func (r *strictStateCodeKVReader) Has(key []byte) (bool, error) {
	r.mu.Lock()
	prevErr := r.firstErr
	r.mu.Unlock()
	if prevErr != nil {
		return false, prevErr
	}
	ok, err := r.base.Has(key)
	if err != nil {
		r.recordErr(err)
	}
	return ok, err
}

func (r *strictStateCodeKVReader) Get(key []byte) ([]byte, error) {
	if hash, ok := rawdb.DecodeStateCodeKey(key); ok {
		data, err := r.base.Get(key)
		if err != nil {
			if c, hasClassifier := r.base.(keyNotFoundClassifier); hasClassifier && c.IsKeyNotFound(err) {
				r.recordMiss(hash)
				return nil, errStateCodeNotFound
			}
			if err.Error() == "not found" {
				has, hasErr := r.base.Has(key)
				if hasErr != nil {
					wrapped := fmt.Errorf("read contract code %s: %w", hash.Hex(), hasErr)
					r.recordErr(wrapped)
					return nil, wrapped
				}
				if !has {
					r.recordMiss(hash)
					return nil, errStateCodeNotFound
				}
			}
			// Immediately latch any non-not-found hot DB read error so a cold
			// fallback cannot conceal a hot storage failure (P2-R9-01).
			wrapped := fmt.Errorf("read contract code %s: %w", hash.Hex(), err)
			r.recordErr(wrapped)
			return nil, wrapped
		}
		if len(data) == 0 {
			r.recordMiss(hash)
			return nil, errStateCodeNotFound
		}
		if actual := tcommon.Keccak256(data); actual != hash {
			err := fmt.Errorf("state code hash mismatch codeHash=%s", hash.Hex())
			r.recordErr(err)
			return nil, err
		}
		return data, nil
	}
	return r.base.Get(key)
}

func (r *strictStateCodeKVReader) Check(cold *strictStateCodeColdHistory) error {
	if cold != nil {
		if coldErr := cold.Err(); coldErr != nil {
			return coldErr
		}
	}
	if r == nil {
		return nil
	}
	r.mu.Lock()
	err := r.firstErr
	var missed []tcommon.Hash
	if err == nil && len(r.missedHashes) > 0 {
		missed = make([]tcommon.Hash, 0, len(r.missedHashes))
		for h := range r.missedHashes {
			missed = append(missed, h)
		}
	}
	r.mu.Unlock()
	if err != nil {
		return err
	}
	for _, h := range missed {
		if h == (tcommon.Hash{}) || h == backendEmptyCodeHash {
			continue
		}
		if cold != nil && cold.WasServed(h) {
			continue
		}
		return fmt.Errorf("contract runtime code unavailable codeHash=%s; active CodeDomain snapshot or hot state-code row is missing", h.Hex())
	}
	return nil
}

// stateCodeColdHistoryExactAdapter adapts providers that implement only
// state.StateCodeColdHistory (GetCode) to StateCodeColdHistoryAtOrBefore so
// strict Keccak-256 verification and StateDB cold lookup preserve both provider shapes.
type stateCodeColdHistoryExactAdapter struct {
	base state.StateCodeColdHistory
}

func (a stateCodeColdHistoryExactAdapter) GetCodeAtOrBefore(codeHash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
	return a.base.GetCode(codeHash, txNum)
}

// lazyStateCodeColdHistory defers block-end state txNum cutoff resolution until
// a hot state-code miss actually requires cold bytecode retrieval. Live-head
// EOA, absent-account, and valid hot-code reads therefore perform zero cold
// range lookups, while any cold code lookup resolves the cutoff lazily with
// cancellation, exact-provider adaptation, and fail-closed ContractInfraError
// classification preserved.
type lazyStateCodeColdHistory struct {
	b        *TronBackend
	session  *archiveStateSession
	blockNum uint64
	base     state.StateCodeColdHistoryAtOrBefore

	once       sync.Once
	cutoff     uint64
	resolveErr error
}

func (l *lazyStateCodeColdHistory) GetCodeAtOrBefore(codeHash tcommon.Hash, _ uint64) ([]byte, bool, error) {
	if err := l.session.sessionContext().Err(); err != nil {
		return nil, false, err
	}
	l.once.Do(func() {
		txNum, found, txErr := l.session.txNumAtBlockEnd(l.b, l.blockNum)
		if txErr != nil {
			if errors.Is(txErr, context.Canceled) || errors.Is(txErr, context.DeadlineExceeded) {
				l.resolveErr = txErr
			} else {
				l.resolveErr = wrapContractInfraError(fmt.Errorf("resolve archive code txnum for block %d: %w", l.blockNum, txErr))
			}
			return
		}
		if !found && l.blockNum > 0 {
			l.resolveErr = wrapContractInfraError(fmt.Errorf("resolve archive code txnum for block %d: state tx range unavailable", l.blockNum))
			return
		}
		l.cutoff = txNum
	})
	if l.resolveErr != nil {
		return nil, false, l.resolveErr
	}
	if err := l.session.sessionContext().Err(); err != nil {
		return nil, false, err
	}
	return l.base.GetCodeAtOrBefore(codeHash, l.cutoff)
}

func resolveColdCodeProvider(ch state.StateDomainChangeColdHistory) (state.StateCodeColdHistoryAtOrBefore, bool) {
	if ch == nil {
		return nil, false
	}
	if atOrBefore, ok := ch.(state.StateCodeColdHistoryAtOrBefore); ok {
		return atOrBefore, true
	}
	if exact, ok := ch.(state.StateCodeColdHistory); ok {
		return stateCodeColdHistoryExactAdapter{base: exact}, true
	}
	return nil, false
}

func (b *TronBackend) resolveStrictStateCodeSources(blockNum uint64, session *archiveStateSession) (ethdb.KeyValueReader, state.StateCodeColdHistoryAtOrBefore, uint64, error) {
	baseCodeKV := session.kvReader(b)
	var (
		baseColdCode state.StateCodeColdHistoryAtOrBefore
		coldCutoff   uint64
	)
	if session != nil && session.reader != nil {
		if ch, ok := resolveColdCodeProvider(session.effectiveColdHistory(b)); ok {
			baseColdCode = &lazyStateCodeColdHistory{
				b:        b,
				session:  session,
				blockNum: blockNum,
				base:     ch,
			}
			coldCutoff = 0
		}
	} else if b.chain != nil && b.chain.stateCodeColdHistory != nil {
		baseColdCode = b.chain.stateCodeColdHistory
		coldCutoff = math.MaxUint64
	}
	return baseCodeKV, baseColdCode, coldCutoff, nil
}

func attachStrictStateCodeReaders(statedb *state.StateDB, baseCodeKV ethdb.KeyValueReader, baseColdCode state.StateCodeColdHistoryAtOrBefore, coldCutoff uint64) (*strictStateCodeKVReader, *strictStateCodeColdHistory) {
	codeReader := newStrictStateCodeKVReader(baseCodeKV)
	if codeReader != nil {
		statedb.SetStateCodeReader(codeReader)
	}
	coldCode := newStrictStateCodeColdHistory(baseColdCode)
	if coldCode != nil {
		statedb.SetCodeColdHistory(coldCode, coldCutoff)
	} else {
		statedb.SetCodeColdHistory(nil, 0)
	}
	return codeReader, coldCode
}

// strictForkStatsReader wraps StateDB fork-vote lookups for forks.PassVersionFromStore
// so storage/decode failures surface as infrastructure errors instead of silently
// disabling TVM fork guards (e.g. CpuTimeGuard).
type strictForkStatsReader struct {
	statedb  *state.StateDB
	firstErr error
}

func (r *strictForkStatsReader) ReadForkStats(version int32) []byte {
	if r.firstErr != nil || r.statedb == nil {
		return nil
	}
	data, ok, err := r.statedb.GetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemForkVote, rawdb.ForkStatsStateKey(version))
	if err != nil {
		r.firstErr = fmt.Errorf("read fork stats version %d: %w", version, err)
		return nil
	}
	if stateErr := r.statedb.Error(); stateErr != nil {
		r.firstErr = fmt.Errorf("read fork stats version %d: %w", version, stateErr)
		return nil
	}
	if !ok {
		return nil
	}
	return data
}

func resolveTVMForkFlagsStrict(statedb *state.StateDB, dp *state.DynamicProperties, stakeGuardVersion int32) (historicalTVMForkFlags, error) {
	reader := &strictForkStatsReader{statedb: statedb}
	ts := dp.LatestBlockHeaderTimestamp()
	interval := dp.MaintenanceTimeInterval()
	nile := stakeGuardVersion == forks.Version4822(true)
	flags := historicalTVMForkFlags{
		valid:             true,
		multiSigCheckV2:   forks.PassVersionFromStore(reader, 27, ts, interval, nile),
		cpuTimeGuard:      forks.PassVersionFromStore(reader, 35, ts, interval, nile),
		stakeV2TimeGuard:  forks.PassVersionFromStore(reader, stakeGuardVersion, ts, interval, nile),
		storageAliasCheck: forks.PassVersionFromStore(reader, stakeGuardVersion+1, ts, interval, nile),
	}
	if reader.firstErr != nil {
		return historicalTVMForkFlags{}, reader.firstErr
	}
	return flags, nil
}

type keyCaptureWriter struct {
	key []byte
}

func (w *keyCaptureWriter) Put(key, _ []byte) error {
	if len(w.key) == 0 {
		w.key = append([]byte(nil), key...)
	}
	return nil
}

func (w *keyCaptureWriter) Delete([]byte) error { return nil }

var (
	genesisWitnessesKeyOnce sync.Once
	genesisWitnessesKeyVal  []byte
)

func genesisWitnessesPhysicalKey() []byte {
	genesisWitnessesKeyOnce.Do(func() {
		var w keyCaptureWriter
		rawdb.WriteGenesisWitnesses(&w, nil)
		genesisWitnessesKeyVal = w.key
	})
	return genesisWitnessesKeyVal
}

type singleKeyKVReader struct {
	key []byte
	val []byte
}

func (r singleKeyKVReader) Has(key []byte) (bool, error) {
	return bytes.Equal(key, r.key), nil
}

func (r singleKeyKVReader) Get(key []byte) ([]byte, error) {
	if bytes.Equal(key, r.key) {
		return r.val, nil
	}
	return nil, errors.New("not found")
}

// stickyErrVMKV wraps vmKVStore during constant calls and energy estimation so
// any storage or genesis-witness decode error returned through TVM's DB
// interface (e.g. BLOCKHASH / CHAINID / VOTEWITNESS / Get / Has) is latched and
// classified as *tronapi.ContractInfraError.
type stickyErrVMKV struct {
	vmKVStore
	mu       sync.Mutex
	firstErr error
}

func newStickyErrVMKV(base vmKVStore) *stickyErrVMKV {
	return &stickyErrVMKV{vmKVStore: base}
}

func (s *stickyErrVMKV) recordErr(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	if s.firstErr == nil {
		s.firstErr = err
	}
	s.mu.Unlock()
}

func (s *stickyErrVMKV) Err() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.firstErr
}

func (s *stickyErrVMKV) BlockHashByNumberStrict(number uint64) (tcommon.Hash, bool, error) {
	hash, found, err := s.vmKVStore.BlockHashByNumberStrict(number)
	if err != nil {
		s.recordErr(err)
	}
	return hash, found, err
}

func (s *stickyErrVMKV) Has(key []byte) (bool, error) {
	ok, err := s.vmKVStore.Has(key)
	if err != nil {
		s.recordErr(err)
	}
	return ok, err
}

func (s *stickyErrVMKV) Get(key []byte) ([]byte, error) {
	val, err := s.vmKVStore.Get(key)
	if err != nil {
		if s.vmKVStore.IsKeyNotFound(err) {
			return nil, err
		}
		if err.Error() == "not found" {
			// Unclassified memorydb-style absence: confirm via Has(key) so real
			// errors on existing keys or Has failures are still latched.
			if has, hasErr := s.vmKVStore.Has(key); hasErr != nil {
				s.recordErr(hasErr)
			} else if has {
				s.recordErr(err)
			}
			return nil, err
		}
		// Any other non-not-found error (including Pebble I/O errors or injected
		// storage errors even if Has wasn't intercepted) is latched immediately.
		s.recordErr(err)
		return nil, err
	}
	if gwKey := genesisWitnessesPhysicalKey(); len(gwKey) > 0 && bytes.Equal(key, gwKey) {
		if _, _, decErr := rawdb.ReadGenesisWitnessesStrict(singleKeyKVReader{key: key, val: val}); decErr != nil {
			s.recordErr(decErr)
			return nil, decErr
		}
	}
	return val, nil
}

// readContractCodeChecked loads verified runtime bytecode and fails closed if a
// non-empty codeHash has no readable hot/cold bytecode row (matching
// actuator/vm_actuator.go:requireTriggerRuntimeCode). When requireNonEmpty is
// true it also rejects empty runtime code on executable contract calls
// (matching java-tron VMActuator.java:526-574).
func readContractCodeChecked(statedb *state.StateDB, addr tcommon.Address, requireNonEmpty bool) ([]byte, error) {
	code, codeHash, err := statedb.GetCodeReadOnlyStrict(addr)
	if err != nil {
		return nil, wrapContractInfraError(fmt.Errorf("read contract code %s: %w", addr.Hex(), err))
	}
	if stateErr := statedb.Error(); stateErr != nil {
		return nil, wrapContractInfraError(fmt.Errorf("read contract code %s: %w", addr.Hex(), stateErr))
	}
	if len(code) == 0 && codeHash != (tcommon.Hash{}) && codeHash != backendEmptyCodeHash {
		return nil, wrapContractInfraError(fmt.Errorf("contract runtime code unavailable contract=%s codeHash=%s; active CodeDomain snapshot or hot state-code row is missing", addr.Hex(), codeHash.Hex()))
	}
	if requireNonEmpty && (len(code) == 0 || codeHash == (tcommon.Hash{}) || codeHash == backendEmptyCodeHash) {
		// Legitimate empty runtime on an existing contract mirrors java-tron
		// VMActuator.java:526-570 (NullPointerException -> CONTRACT_EXE_ERROR on gRPC,
		// OTHER_ERROR on HTTP), distinct from genuinely missing non-empty runtime above.
		return nil, &tronapi.ContractExeError{
			Err: tronapi.ErrEmptyContractRuntime,
			Msg: tronapi.ErrEmptyContractRuntime.Error(),
		}
	}
	return code, nil
}

func validateCreationAddressNotExists(statedb *state.StateDB, deployAddr tcommon.Address) error {
	if deployAddr == (tcommon.Address{}) {
		return nil
	}
	existing := statedb.GetAccount(deployAddr)
	if err := statedb.Error(); err != nil {
		return wrapContractInfraError(err)
	}
	if existing != nil {
		return wrapContractValidateError(errors.New("Trying to create a contract with existing contract address: " + tcrypto.AddressToBase58(deployAddr)))
	}
	return nil
}

// validateAndResolveConstantCall mirrors java-tron Wallet.java:3310-3334 and
// VMActuator.java:331-458 (constant creation) / 484-580 (constant call) in
// exact stage order:
//   - Constant creation (contractAddr == nil): supportVM -> existing-address
//     collision -> feeLimit -> checkTokenValueAndId (constant creation skips
//     non-constant negative value checks) -> top-level TRX/TRC10 transfer validation.
//   - Constant call (contractAddr != nil): target existence -> supportVM ->
//     energy-limit-fork gated negative callValue/tokenValue ->
//     checkTokenValueAndId -> runtime code & feeLimit -> top-level TRX/TRC10
//     transfer validation.
func (b *TronBackend) validateAndResolveConstantCall(statedb *state.StateDB, owner tcommon.Address, contractAddr *tcommon.Address, data []byte, opts tronapi.ContractCallOptions, dp *state.DynamicProperties, deployAddr tcommon.Address) (int64, error) {
	allowTrc10 := true
	supportVM := true
	if dp != nil {
		if dpErr := dp.LazyError(); dpErr != nil {
			return 0, wrapContractInfraError(dpErr)
		}
		// Match java-tron DynamicPropertiesStore.java:2058-2060: supportVM()
		// requires allow_creation_of_contracts == 1 (exact 1, not arbitrary non-zero).
		rawSupportVM, _ := dp.Get("allow_creation_of_contracts")
		supportVM = rawSupportVM == 1
		if dpErr := dp.LazyError(); dpErr != nil {
			return 0, wrapContractInfraError(dpErr)
		}
		allowTrc10 = dp.AllowTvmTransferTrc10()
		if dpErr := dp.LazyError(); dpErr != nil {
			return 0, wrapContractInfraError(dpErr)
		}
	}
	var tokenValue, tokenID int64
	if allowTrc10 {
		tokenValue = opts.CallTokenValue
		tokenID = opts.TokenID
	}

	ownerRaw := ownerAddressBytesForOpts(owner, opts)
	execOwner := owner
	if opts.HasRawOwnerAddress || len(opts.RawOwnerAddress) > 0 {
		execOwner = tcommon.BytesToAddress(ownerRaw)
	}

	if contractAddr == nil {
		if !supportVM {
			return 0, wrapContractValidateError(errors.New("vm work is off, need to be opened by the committee"))
		}
		if err := validateCreationAddressNotExists(statedb, deployAddr); err != nil {
			return 0, err
		}
		energyLimit, err := resolveConstantCallEnergyLimit(opts, dp)
		if err != nil {
			return 0, err
		}
		if err := checkTokenValueAndIdForDP(tokenValue, tokenID, allowTrc10, dp); err != nil {
			return 0, err
		}
		// Match java-tron ProgramInvokeFactory.createProgramInvoke -> DataWord(ownerAddress)
		// (DataWord.java:83-92), caught and rethrown as ContractValidateException by
		// VMActuator.create() (VMActuator.java:419-439).
		if len(ownerRaw) > 32 {
			return 0, wrapContractValidateError(fmt.Errorf("Data word can't exceed 32 bytes: %x", ownerRaw))
		}
		if err := validateTopLevelTRXTransfer(statedb, execOwner, deployAddr, opts.CallValue, true, opts.InvalidOwnerAddress); err != nil {
			return 0, err
		}
		if allowTrc10 {
			if err := validateTopLevelTRC10Transfer(statedb, dp, execOwner, deployAddr, tokenID, tokenValue, true, opts.InvalidOwnerAddress); err != nil {
				return 0, err
			}
		}
		return energyLimit, nil
	}

	// 1. Target contract existence (Wallet.java:3329-3331, VMActuator.java:500-504).
	if contractAddr[0] != 0x41 {
		return 0, wrapContractValidateError(errors.New("Smart contract is not exist."))
	}
	sc := statedb.GetContract(*contractAddr)
	if err := statedb.Error(); err != nil {
		return 0, wrapContractInfraError(err)
	}
	if sc == nil {
		return 0, wrapContractValidateError(errors.New("Smart contract is not exist."))
	}
	// 1b. VM availability gate (VMActuator.java:484-487).
	if !supportVM {
		return 0, wrapContractValidateError(errors.New("VM work is off, need to be opened by the committee"))
	}
	// 2. Energy-limit-fork gated negative callValue / tokenValue (VMActuator.java:514-521).
	energyLimitHardFork := true
	if dp != nil {
		latestNum := dp.LatestBlockHeaderNumber()
		if dpErr := dp.LazyError(); dpErr != nil {
			return 0, wrapContractInfraError(dpErr)
		}
		energyLimitHardFork = latestNum >= b.energyLimitForkBlockNum()
	}
	if energyLimitHardFork {
		if opts.CallValue < 0 {
			return 0, wrapContractValidateError(errors.New("callValue must be >= 0"))
		}
		if tokenValue < 0 {
			return 0, wrapContractValidateError(errors.New("tokenValue must be >= 0"))
		}
	}
	// 3. Protocol-gated tokenId/tokenValue argument check (VMActuator.java:524,682-696).
	if err := checkTokenValueAndIdForDP(tokenValue, tokenID, allowTrc10, dp); err != nil {
		return 0, err
	}
	// 4. Runtime code check & feeLimit bounds (VMActuator.java:526-533).
	if _, codeErr := readContractCodeChecked(statedb, *contractAddr, true); codeErr != nil {
		return 0, codeErr
	}
	energyLimit, err := resolveConstantCallEnergyLimit(opts, dp)
	if err != nil {
		return 0, err
	}
	// Match java-tron ProgramInvokeFactory.createProgramInvoke -> DataWord(origin/caller)
	// (DataWord.java:83-92): VMActuator.call() (VMActuator.java:549-568) does not catch
	// RuntimeException, so oversized caller/origin bytes escape as RuntimeException.
	if len(ownerRaw) > 32 {
		return 0, &tronapi.ContractExeError{
			Err: tronapi.ErrDataWordOverflow,
			Msg: fmt.Sprintf("Data word can't exceed 32 bytes: %x", ownerRaw),
		}
	}
	// 5. Top-level TRX & TRC10 transfer validation (VMActuator.java:573-579, VMUtils.java:94-202).
	if err := validateTopLevelTRXTransfer(statedb, execOwner, *contractAddr, opts.CallValue, false, opts.InvalidOwnerAddress); err != nil {
		return 0, err
	}
	if allowTrc10 {
		if err := validateTopLevelTRC10Transfer(statedb, dp, execOwner, *contractAddr, tokenID, tokenValue, false, opts.InvalidOwnerAddress); err != nil {
			return 0, err
		}
	}
	return energyLimit, nil
}

func constantCallContractRetFromVMError(err error) corepb.Transaction_ResultContractResult {
	switch {
	case err == nil:
		return corepb.Transaction_Result_SUCCESS
	case errors.Is(err, vm.ErrExecutionReverted):
		return corepb.Transaction_Result_REVERT
	case errors.Is(err, vm.ErrOutOfMemory):
		return corepb.Transaction_Result_OUT_OF_MEMORY
	case errors.Is(err, vm.ErrPrecompiledContract):
		return corepb.Transaction_Result_PRECOMPILED_CONTRACT
	case errors.Is(err, vm.ErrAlreadyTimeOut):
		return corepb.Transaction_Result_OUT_OF_TIME
	case errors.Is(err, vm.ErrTransferFailed), errors.Is(err, vm.ErrTokenTransferFailed), errors.Is(err, vm.ErrEndowmentOutOfRange), errors.Is(err, vm.ErrInvalidTokenIDTransfer):
		return corepb.Transaction_Result_TRANSFER_FAILED
	case errors.Is(err, vm.ErrInvalidJump):
		return corepb.Transaction_Result_BAD_JUMP_DESTINATION
	case errors.Is(err, vm.ErrOutOfEnergy):
		return corepb.Transaction_Result_OUT_OF_ENERGY
	case errors.Is(err, vm.ErrStackUnderflow):
		return corepb.Transaction_Result_STACK_TOO_SMALL
	case errors.Is(err, vm.ErrStackOverflow):
		return corepb.Transaction_Result_STACK_TOO_LARGE
	case errors.Is(err, vm.ErrInvalidOpCode):
		return corepb.Transaction_Result_ILLEGAL_OPERATION
	case errors.Is(err, vm.ErrDepthExceeded):
		return corepb.Transaction_Result_STACK_OVERFLOW
	case errors.Is(err, vm.ErrJVMStackOverflow):
		return corepb.Transaction_Result_JVM_STACK_OVER_FLOW
	case errors.Is(err, vm.ErrContractCodeTooLarge), errors.Is(err, vm.ErrInvalidCode):
		return corepb.Transaction_Result_INVALID_CODE
	default:
		return corepb.Transaction_Result_UNKNOWN
	}
}

func vmLogsToProto(vmLogs []vm.Log) []*corepb.TransactionInfo_Log {
	if len(vmLogs) == 0 {
		return nil
	}
	out := make([]*corepb.TransactionInfo_Log, len(vmLogs))
	for i := range vmLogs {
		l := &vmLogs[i]
		var addr []byte
		if l.Address[0] == tcommon.AddressPrefixMainnet {
			addr = make([]byte, tcommon.AccountIDLength)
			copy(addr, l.Address[1:])
		} else {
			addr = make([]byte, tcommon.AddressLength)
			copy(addr, l.Address[:])
		}
		topicCount := l.TopicCount()
		var topics [][]byte
		if topicCount > 0 {
			topics = make([][]byte, topicCount)
			for j := 0; j < topicCount; j++ {
				t := l.Topic(j)
				cp := make([]byte, len(t))
				copy(cp, t)
				topics[j] = cp
			}
		}
		var data []byte
		if len(l.Data) > 0 {
			data = make([]byte, len(l.Data))
			copy(data, l.Data)
		}
		out[i] = &corepb.TransactionInfo_Log{
			Address: addr,
			Topics:  topics,
			Data:    data,
		}
	}
	return out
}

// constantRevertLogTracer captures committed outer-frame logs and per-frame
// internal-transaction rejection outcomes on constant-call REVERT without
// touching vm/ internals. Mirrors java-tron VMActuator.java:231-244,
// Program.java:1309-1327, ProgramResult.java:239-247, and Wallet.java:3379-3380:
// reverted/exceptional child frames discard their logs and reject their internal
// transactions, while outer-frame and succeeded-child logs and succeeded-child
// internal transactions (Rejected=false) survive an ordinary outer REVERT.
type constantRevertFrame struct {
	logs     []vm.Log
	itxStart int
}

type constantRevertLogTracer struct {
	evm         *vm.TVM
	frames      []constantRevertFrame
	itxRejected []bool
}

func (t *constantRevertLogTracer) syncInternalTxLen(observeExisting bool) int {
	if t.evm == nil {
		return len(t.itxRejected)
	}
	itxs := t.evm.InternalTransactions
	n := len(itxs)
	if n < len(t.itxRejected) {
		t.itxRejected = t.itxRejected[:n]
	} else if n > len(t.itxRejected) {
		// O(1) amortized: native TRON opcodes (FREEZEBALANCEV2, FREEZE, VOTEWITNESS, etc.)
		// set Rejected=true before returning, so newly appended entries [len..n-1] already
		// carry their final rejection flag when observed in the next CaptureState/CaptureEnter/
		// CaptureExit. Child/outer frame failures are handled directly in CaptureExit/CaptureEnd.
		for i := len(t.itxRejected); i < n; i++ {
			rej := observeExisting && itxs[i] != nil && itxs[i].Rejected
			t.itxRejected = append(t.itxRejected, rej)
		}
	}
	return n
}

func (t *constantRevertLogTracer) CaptureStart(tcommon.Address, tcommon.Address, bool, []byte, uint64, int64) {
	t.frames = append(t.frames[:0], constantRevertFrame{itxStart: 0})
	t.itxRejected = t.itxRejected[:0]
}

func (t *constantRevertLogTracer) CaptureEnter(vm.OpCode, tcommon.Address, tcommon.Address, []byte, uint64, int64) {
	startIdx := t.syncInternalTxLen(true)
	t.frames = append(t.frames, constantRevertFrame{itxStart: startIdx})
}

func (t *constantRevertLogTracer) CaptureLog(addr tcommon.Address, topics []tcommon.Hash, data []byte) {
	if len(t.frames) == 0 {
		return
	}
	var rawTopics [][]byte
	if len(topics) > 0 {
		rawTopics = make([][]byte, len(topics))
		for i, topic := range topics {
			cp := make([]byte, len(topic))
			copy(cp, topic[:])
			rawTopics[i] = cp
		}
	}
	var rawData []byte
	if len(data) > 0 {
		rawData = make([]byte, len(data))
		copy(rawData, data)
	}
	idx := len(t.frames) - 1
	t.frames[idx].logs = append(t.frames[idx].logs, vm.Log{
		Address: addr,
		Topics:  rawTopics,
		Data:    rawData,
	})
}

func (t *constantRevertLogTracer) CaptureExit(_ []byte, _ uint64, err error) {
	n := len(t.frames)
	if n <= 1 {
		return
	}
	child := t.frames[n-1]
	t.frames = t.frames[:n-1]
	curLen := t.syncInternalTxLen(true)
	if err != nil {
		for i := child.itxStart; i < curLen; i++ {
			t.itxRejected[i] = true
		}
	} else if len(child.logs) > 0 {
		t.frames[n-2].logs = append(t.frames[n-2].logs, child.logs...)
	}
}

func (t *constantRevertLogTracer) CaptureEnd(_ []byte, _ uint64, err error) {
	// On outer REVERT, vm/tvm.go has already called rejectInternalTransactionsFrom(0)
	// before invoking CaptureEnd, so do NOT copy post-rejection flags from t.evm;
	// every native opcode prior to REVERT was already observed in CaptureState/CaptureExit.
	if err == nil {
		t.syncInternalTxLen(true)
		return
	}
	if errors.Is(err, vm.ErrExecutionReverted) {
		t.syncInternalTxLen(false)
		return
	}
	curLen := t.syncInternalTxLen(false)
	if len(t.frames) > 0 {
		t.frames[0].logs = nil
	}
	for i := 0; i < curLen; i++ {
		t.itxRejected[i] = true
	}
}

func (t *constantRevertLogTracer) CaptureState(uint64, vm.OpCode, uint64, uint64, *vm.ScopeContext, []byte, int, error) {
	// Capture independently rejected native TRON feature opcodes (e.g. FREEZEBALANCEV2,
	// FREEZE, VOTEWITNESS) that mark internalTx.Rejected=true without entering a child frame.
	t.syncInternalTxLen(true)
}

func (t *constantRevertLogTracer) CaptureFault(uint64, vm.OpCode, uint64, uint64, *vm.ScopeContext, int, error) {
}

func (t *constantRevertLogTracer) logs() []vm.Log {
	if len(t.frames) == 0 {
		return nil
	}
	return t.frames[0].logs
}

func (t *constantRevertLogTracer) rejectedFlags(count int) []bool {
	if count <= 0 || len(t.itxRejected) != count {
		return nil
	}
	return t.itxRejected
}

// constantTraceFanout composes an opt-in diagnostic fileTracer with
// constantRevertLogTracer so GTRON_TVM_TRACE preserves constant-call REVERT
// log capture without skipping or losing trace output.
type constantTraceFanout struct {
	primary vm.Tracer
	logs    *constantRevertLogTracer
}

func (f *constantTraceFanout) CaptureStart(from, to tcommon.Address, create bool, input []byte, energy uint64, value int64) {
	if f.primary != nil {
		f.primary.CaptureStart(from, to, create, input, energy, value)
	}
	f.logs.CaptureStart(from, to, create, input, energy, value)
}

func (f *constantTraceFanout) CaptureEnd(output []byte, energyUsed uint64, err error) {
	if f.primary != nil {
		f.primary.CaptureEnd(output, energyUsed, err)
	}
	f.logs.CaptureEnd(output, energyUsed, err)
}

func (f *constantTraceFanout) CaptureEnter(typ vm.OpCode, from, to tcommon.Address, input []byte, energy uint64, value int64) {
	if f.primary != nil {
		f.primary.CaptureEnter(typ, from, to, input, energy, value)
	}
	f.logs.CaptureEnter(typ, from, to, input, energy, value)
}

func (f *constantTraceFanout) CaptureExit(output []byte, energyUsed uint64, err error) {
	if f.primary != nil {
		f.primary.CaptureExit(output, energyUsed, err)
	}
	f.logs.CaptureExit(output, energyUsed, err)
}

func (f *constantTraceFanout) CaptureState(pc uint64, op vm.OpCode, energy, cost uint64, scope *vm.ScopeContext, rData []byte, depth int, err error) {
	if f.primary != nil {
		f.primary.CaptureState(pc, op, energy, cost, scope, rData, depth, err)
	}
	f.logs.CaptureState(pc, op, energy, cost, scope, rData, depth, err)
}

func (f *constantTraceFanout) CaptureFault(pc uint64, op vm.OpCode, energy, cost uint64, scope *vm.ScopeContext, depth int, err error) {
	if f.primary != nil {
		f.primary.CaptureFault(pc, op, energy, cost, scope, depth, err)
	}
}

func (f *constantTraceFanout) CaptureLog(addr tcommon.Address, topics []tcommon.Hash, data []byte) {
	if lt, ok := f.primary.(vm.LogTracer); ok {
		lt.CaptureLog(addr, topics, data)
	}
	f.logs.CaptureLog(addr, topics, data)
}

// generateSimulatedContractAddress mirrors java-tron WalletUtil.generateContractAddress
// and Hash.sha3omit12: Keccak256(txHash || ownerRaw)[12:] prefixed with 0x41.
func generateSimulatedContractAddress(txHash tcommon.Hash, ownerRaw []byte) tcommon.Address {
	input := make([]byte, tcommon.HashLength+len(ownerRaw))
	copy(input[:tcommon.HashLength], txHash[:])
	copy(input[tcommon.HashLength:], ownerRaw)
	hash := tcrypto.Keccak256(input)
	var addr tcommon.Address
	addr[0] = tcommon.AddressPrefixMainnet
	copy(addr[1:], hash[12:])
	return addr
}

// Wallet.setTransaction uses the solid block for TAPOS and the
// committed head timestamp for expiration. Both come from one pinned view.
func (b *TronBackend) solidReference(session *archiveStateSession, dp *state.DynamicProperties) (*types.Block, error) {
	if session == nil || session.headBlock == nil {
		return nil, errors.New("no current block")
	}
	if err := b.chain.commitErr.Load(); err != nil {
		return nil, *err
	}
	n := dp.LatestSolidifiedBlockNum()
	if err := dp.LazyError(); err != nil {
		return nil, err
	}
	return session.blockHeaderByNumber(b, uint64(max(n, 0)))
}

func (b *TronBackend) simulationReference(session *archiveStateSession, block *types.Block, statedb *state.StateDB) (*types.Block, error) {
	if session == nil || !session.liveHead {
		return block, nil
	}
	dp, err := b.headDynamicPropertiesInSession(session, statedb)
	if err != nil {
		return nil, err
	}
	return b.solidReference(session, dp)
}

func ownerAddressBytesForOpts(owner tcommon.Address, opts tronapi.ContractCallOptions) []byte {
	if opts.HasRawOwnerAddress {
		if len(opts.RawOwnerAddress) == 0 {
			return nil
		}
		return append([]byte(nil), opts.RawOwnerAddress...)
	}
	if len(opts.RawOwnerAddress) > 0 {
		return append([]byte(nil), opts.RawOwnerAddress...)
	}
	return owner[:]
}

func (b *TronBackend) buildSimulatedConstantCallTransactionUnsigned(block *types.Block, owner tcommon.Address, contractAddr *tcommon.Address, data []byte, opts tronapi.ContractCallOptions) *corepb.Transaction {
	return buildSimulatedConstantCallTransactionUnsignedWithTS(block, owner, contractAddr, data, opts, b.currentTimeMillis())
}

func buildSimulatedConstantCallTransactionUnsigned(block *types.Block, owner tcommon.Address, contractAddr *tcommon.Address, data []byte, opts tronapi.ContractCallOptions) *corepb.Transaction {
	return buildSimulatedConstantCallTransactionUnsignedWithTS(block, owner, contractAddr, data, opts, 0)
}

func buildSimulatedConstantCallTransactionUnsignedWithTS(block *types.Block, owner tcommon.Address, contractAddr *tcommon.Address, data []byte, opts tronapi.ContractCallOptions, tsMs int64) *corepb.Transaction {
	return buildSimulatedCapsule(block, block, owner, contractAddr, data, opts, tsMs)
}

func buildSimulatedCapsule(block, ref *types.Block, owner tcommon.Address, contractAddr *tcommon.Address, data []byte, opts tronapi.ContractCallOptions, tsMs int64) *corepb.Transaction {
	if block == nil {
		return nil
	}
	ownerRaw := ownerAddressBytesForOpts(owner, opts)
	var (
		contractType corepb.Transaction_Contract_ContractType
		msg          proto.Message
	)
	if contractAddr == nil {
		contractType = corepb.Transaction_Contract_CreateSmartContract
		msg = &contractpb.CreateSmartContract{
			OwnerAddress: ownerRaw,
			NewContract: &contractpb.SmartContract{
				OriginAddress:              ownerRaw,
				Bytecode:                   data,
				CallValue:                  opts.CallValue,
				ConsumeUserResourcePercent: 100,
				OriginEnergyLimit:          1,
			},
			CallTokenValue: opts.CallTokenValue,
			TokenId:        opts.TokenID,
		}
	} else {
		contractType = corepb.Transaction_Contract_TriggerSmartContract
		msg = &contractpb.TriggerSmartContract{
			OwnerAddress:    ownerRaw,
			ContractAddress: contractAddr[:],
			Data:            data,
			CallValue:       opts.CallValue,
			CallTokenValue:  opts.CallTokenValue,
			TokenId:         opts.TokenID,
		}
	}
	tx, err := tronapi.BuildTransaction(ref.Number(), types.CanonicalJavaBlockHash(ref).Bytes(), block.Timestamp(), contractType, msg, opts.FeeLimit)
	if err != nil {
		return nil
	}
	if tsMs > 0 && tx.RawData != nil {
		tx.RawData.Timestamp = tsMs
	}
	return tx
}

func applySimulatedTransactionPermissionID(tx *corepb.Transaction, permissionID int32) {
	if permissionID <= 0 || tx == nil || tx.GetRawData() == nil || len(tx.RawData.Contract) == 0 {
		return
	}
	tx.RawData.Contract[0].PermissionId = permissionID
}

func populateSimulatedConstantCallRet(tx *corepb.Transaction, vmErr error) {
	if tx == nil {
		return
	}
	if vmErr == nil {
		// Match java-tron Wallet.callConstantContract: successful simulation leaves
		// contractRet as DEFAULT (0) and sets ret=SUCESS.
		tx.Ret = []*corepb.Transaction_Result{{
			Ret: corepb.Transaction_Result_SUCESS,
		}}
	} else {
		tx.Ret = []*corepb.Transaction_Result{{
			Ret:         corepb.Transaction_Result_FAILED,
			ContractRet: constantCallContractRetFromVMError(vmErr),
		}}
	}
}

func (b *TronBackend) prepareConstantCallEnv(ctx context.Context, owner tcommon.Address, contractAddr *tcommon.Address, root tcommon.Hash, block *types.Block, session *archiveStateSession, historyBlock uint64) (*state.StateDB, *state.DynamicProperties, historicalTVMForkFlags, error) {
	var history *state.PersistentHistoryReader
	if session != nil {
		history = session.reader
	}
	statedbCopy, err := b.archiveExecutionStateInSession(root, block.Number(), history, historyBlock, session)
	if err != nil {
		return nil, nil, historicalTVMForkFlags{}, wrapContractInfraError(err)
	}
	stakeGuardVersion := forks.Version4822(b.chain.effectiveGenesisHash() == params.NileGenesisHash)
	var (
		dp        *state.DynamicProperties
		forkFlags historicalTVMForkFlags
	)
	targetAddr := tcommon.Address{}
	if contractAddr != nil {
		targetAddr = *contractAddr
	}
	if history != nil {
		var subContracts []tcommon.Address
		if contractAddr != nil {
			subContracts = b.contractCallGraph.get(targetAddr)
		}
		dp, forkFlags, err = b.resolveHistoricalTVMContext(ctx, statedbCopy, block, session, historyBlock, owner, targetAddr, subContracts, stakeGuardVersion)
	} else if cached, hit := b.cachedHeadDynamicPropertiesForRoot(root); hit {
		dp = cached.Copy()
		if block != nil {
			dp.SetLatestBlockHeaderNumber(int64(block.Number()))
			dp.SetLatestBlockHeaderTimestamp(block.Timestamp())
			dp.SetLatestBlockHeaderHash(block.Hash())
		}
	} else {
		dp, err = b.executionDynamicPropertiesStrictFromKV(session.kvReader(b), statedbCopy, block)
	}
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			return nil, nil, historicalTVMForkFlags{}, err
		}
		return nil, nil, historicalTVMForkFlags{}, wrapContractInfraError(fmt.Errorf("load constant-call dynamic properties: %w", err))
	}
	return statedbCopy, dp, forkFlags, nil
}

func (b *TronBackend) executeConstantCallPrepared(ctx context.Context, statedbCopy *state.StateDB, dp *state.DynamicProperties, forkFlags historicalTVMForkFlags, block *types.Block, session *archiveStateSession, owner tcommon.Address, contractAddr *tcommon.Address, data []byte, opts tronapi.ContractCallOptions, energyLimit int64, preBuiltTx *corepb.Transaction, captureRevertLogs bool) (*tronapi.TriggerResult, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	stakeGuardVersion := forks.Version4822(b.chain.effectiveGenesisHash() == params.NileGenesisHash)
	cfg := vm.NewTVMConfig(block.Number(), dp)
	if forkFlags.valid {
		cfg.MultiSigCheckV2 = forkFlags.multiSigCheckV2
		cfg.CpuTimeGuard = forkFlags.cpuTimeGuard
		cfg.StakeV2TimeGuard = forkFlags.stakeV2TimeGuard
		cfg.StorageAliasCheck = forkFlags.storageAliasCheck
	} else {
		resolvedFlags, forkErr := resolveTVMForkFlagsStrict(statedbCopy, dp, stakeGuardVersion)
		if forkErr != nil {
			return nil, wrapContractInfraError(forkErr)
		}
		cfg.MultiSigCheckV2 = resolvedFlags.multiSigCheckV2
		cfg.CpuTimeGuard = resolvedFlags.cpuTimeGuard
		cfg.StakeV2TimeGuard = resolvedFlags.stakeV2TimeGuard
		cfg.StorageAliasCheck = resolvedFlags.storageAliasCheck
	}
	cfg.ShareLegacyStorage = dp.LatestBlockHeaderNumber() < b.chain.Config().EnergyLimitForkBlockNum()
	timeout := b.constantCallTimeout
	if timeout == 0 {
		if session != nil && session.reader != nil {
			// Historical archive reads can exceed the live 80ms block-execution
			// wall-clock budget due to cold snapshot seeks/decompression.
			timeout = defaultArchiveConstantCallTimeout
		} else {
			timeout = time.Duration(dp.MaxCpuTimeOfOneTx()) * time.Millisecond
		}
	}
	deadline := time.Now().Add(timeout)
	var ctxDeadline time.Time
	hasCtxDeadline := false
	if ctx != nil {
		if dl, ok := ctx.Deadline(); ok {
			ctxDeadline = dl
			hasCtxDeadline = true
			if dl.Before(deadline) {
				deadline = dl
			}
		}
	}
	cfg.Deadline = deadline
	if ctx != nil {
		cfg.CancelCh = ctx.Done()
	}
	cfg.IsConstantCall = true
	// Opt-in opcode trace for sync-stall diagnosis (GTRON_TVM_TRACE=<file>):
	// install a FileLogger tracer when the env var is set; nil/zero overhead
	// otherwise. Preserve min(timeout, ctxDeadline) and compose with
	// constantRevertLogTracer when REVERT log capture is requested.
	fileTracer := tracers.FileLoggerFromEnv()
	var inlineLogTracer constantRevertLogTracer
	if fileTracer != nil {
		if captureRevertLogs {
			cfg.Tracer = &constantTraceFanout{primary: fileTracer, logs: &inlineLogTracer}
		} else {
			cfg.Tracer = fileTracer
		}
	}

	// Use the caller's execution capsule when provided, otherwise construct one
	// BEFORE executing TVM (without PermissionID yet, matching Java servlets) so
	// rootTxID, internal tx IDs, and deployment address match the returned tx.
	simTx := preBuiltTx
	if simTx == nil {
		simTx = b.buildSimulatedConstantCallTransactionUnsigned(block, owner, contractAddr, data, opts)
	}
	var simTxHash tcommon.Hash
	if simTx != nil {
		simTxHash = types.NewTransactionFromPB(simTx).Hash()
	}

	baseCodeKV, baseColdCode, coldCutoff, srcErr := b.resolveStrictStateCodeSources(block.Number(), session)
	if srcErr != nil {
		return nil, srcErr
	}
	primaryCodeReader, primaryColdCode := attachStrictStateCodeReaders(statedbCopy, baseCodeKV, baseColdCode, coldCutoff)

	ownerRaw := ownerAddressBytesForOpts(owner, opts)
	execOwner := owner
	if opts.HasRawOwnerAddress || len(opts.RawOwnerAddress) > 0 {
		execOwner = tcommon.BytesToAddress(ownerRaw)
	}

	// For constant creation (including per-probe EstimateEnergy capsules whose
	// FeeLimit changes the tx hash & derived deployment address), verify the
	// actual deployment address does not collide with any existing account
	// (matching java-tron VMActuator.java:358-364) and check self-transfer.
	var deployAddr tcommon.Address
	if contractAddr == nil {
		deployAddr = generateSimulatedContractAddress(simTxHash, ownerRaw)
		if err := validateCreationAddressNotExists(statedbCopy, deployAddr); err != nil {
			return nil, err
		}
		if err := validateTopLevelTRXTransfer(statedbCopy, execOwner, deployAddr, opts.CallValue, true, opts.InvalidOwnerAddress); err != nil {
			return nil, err
		}
		if cfg.TransferTrc10 {
			if err := validateTopLevelTRC10Transfer(statedbCopy, dp, execOwner, deployAddr, opts.TokenID, opts.CallTokenValue, true, opts.InvalidOwnerAddress); err != nil {
				return nil, err
			}
		}
	}

	evm := vm.NewTVM(statedbCopy, dp, execOwner, block.Number(), block.Timestamp(), block.WitnessAddress(), 1, cfg)
	defer vm.ReleaseTVM(evm)
	if fileTracer != nil && captureRevertLogs {
		inlineLogTracer.evm = evm
	}
	evm.GenesisHash = b.chain.effectiveGenesisHash()
	evm.SetBlackholeAddress(b.chain.BlackholeAddress())
	evm.HeadSlot = HeadSlot(dp.LatestBlockHeaderTimestamp(), b.chain.GenesisTimestamp())
	evm.HasHeadSlot = true
	evm.SetRootTransactionID(simTxHash)
	// BLOCKHASH/CHAINID need chain data; route through the ancient-aware
	// lookup (pinned to the archive session when present) wrapped in a sticky
	// error adapter so VM-facing storage failures surface as ContractInfraError.
	primaryVMKV := newStickyErrVMKV(session.vmKV(b.chain))
	evm.SetDB(primaryVMKV)

	var (
		ret        []byte
		energyLeft uint64
		vmErr      error
	)
	if contractAddr == nil {
		var tokenID, tokenValue int64
		if cfg.TransferTrc10 {
			tokenID = opts.TokenID
			tokenValue = opts.CallTokenValue
		}
		sc := &contractpb.SmartContract{
			OriginAddress:              ownerRaw,
			ContractAddress:            deployAddr[:],
			Bytecode:                   data,
			CallValue:                  opts.CallValue,
			ConsumeUserResourcePercent: 100,
			OriginEnergyLimit:          1,
		}
		if dp != nil && dp.AllowTvmCompatibleEvm() {
			sc.Version = 1
		}
		ret, _, energyLeft, vmErr = evm.CreateAtWithTokenAndContract(execOwner, deployAddr, data, uint64(energyLimit), opts.CallValue, tokenID, tokenValue, sc)
	} else if cfg.TransferTrc10 && (opts.TokenID != 0 || opts.CallTokenValue != 0) {
		ret, energyLeft, vmErr = evm.CallToken(execOwner, *contractAddr, data, uint64(energyLimit), opts.CallValue, opts.TokenID, opts.CallTokenValue)
	} else {
		ret, energyLeft, vmErr = evm.Call(execOwner, *contractAddr, data, uint64(energyLimit), opts.CallValue)
	}
	energyUsed := energyLimit - int64(energyLeft)

	if fileTracer != nil {
		var targetPrefix []byte
		if contractAddr != nil {
			targetPrefix = contractAddr[1:5]
		}
		_ = fileTracer.Flush(fmt.Sprintf("TriggerConstantContract %x energyUsed=%d err=%v", targetPrefix, energyUsed, vmErr))
	}

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if errors.Is(vmErr, vm.ErrAlreadyTimeOut) && hasCtxDeadline && !time.Now().Before(ctxDeadline) {
			return nil, context.DeadlineExceeded
		}
	}
	if dbErr := primaryVMKV.Err(); dbErr != nil {
		return nil, wrapContractInfraError(dbErr)
	}
	if codeErr := primaryCodeReader.Check(primaryColdCode); codeErr != nil {
		return nil, wrapContractInfraError(codeErr)
	}
	if dpErr := dp.LazyError(); dpErr != nil {
		return nil, wrapContractInfraError(dpErr)
	}
	if stateErr := statedbCopy.Error(); stateErr != nil {
		return nil, wrapContractInfraError(stateErr)
	}
	if contractAddr != nil {
		if subs := statedbCopy.LoadedContractAddresses(owner, *contractAddr); len(subs) > 0 {
			b.contractCallGraph.record(*contractAddr, subs)
		}
	}

	logs := evm.Logs
	var itxRejected []bool
	if captureRevertLogs && errors.Is(vmErr, vm.ErrExecutionReverted) &&
		((len(logs) == 0 && cap(logs) > 0) || len(evm.InternalTransactions) > 0) {
		if fileTracer != nil {
			logs = inlineLogTracer.logs()
			itxRejected = inlineLogTracer.rejectedFlags(len(evm.InternalTransactions))
		} else {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			if !deadline.IsZero() && !time.Now().Before(deadline) {
				if hasCtxDeadline && !time.Now().Before(ctxDeadline) {
					return nil, context.DeadlineExceeded
				}
				return nil, vm.ErrAlreadyTimeOut
			}
			replayState, copyErr := b.copyExecutionState(statedbCopy)
			if copyErr != nil {
				return nil, wrapContractInfraError(fmt.Errorf("copy revert log replay state: %w", copyErr))
			}
			replayCodeReader, replayColdCode := attachStrictStateCodeReaders(replayState, baseCodeKV, baseColdCode, coldCutoff)
			replayDP := dp.Copy()
			if session != nil && session.reader != nil {
				replayDP.AttachTVMLazyLoader(replayState)
			}
			// Preserve the exact remaining deadline budget (never start a fresh timeout).
			replayCfg := cfg
			replayCfg.Deadline = deadline
			var logTracer constantRevertLogTracer
			replayCfg.Tracer = &logTracer
			replayEVM := vm.NewTVM(replayState, replayDP, execOwner, block.Number(), block.Timestamp(), block.WitnessAddress(), 1, replayCfg)
			logTracer.evm = replayEVM
			replayEVM.GenesisHash = b.chain.effectiveGenesisHash()
			replayEVM.SetBlackholeAddress(b.chain.BlackholeAddress())
			replayEVM.HeadSlot = HeadSlot(replayDP.LatestBlockHeaderTimestamp(), b.chain.GenesisTimestamp())
			replayEVM.HasHeadSlot = true
			replayEVM.SetRootTransactionID(simTxHash)
			replayVMKV := newStickyErrVMKV(session.vmKV(b.chain))
			replayEVM.SetDB(replayVMKV)
			var replayErr error
			if contractAddr == nil {
				var tokenID, tokenValue int64
				if replayCfg.TransferTrc10 {
					tokenID = opts.TokenID
					tokenValue = opts.CallTokenValue
				}
				sc := &contractpb.SmartContract{
					OriginAddress:              ownerRaw,
					ContractAddress:            deployAddr[:],
					Bytecode:                   data,
					CallValue:                  opts.CallValue,
					ConsumeUserResourcePercent: 100,
					OriginEnergyLimit:          1,
				}
				if replayDP != nil && replayDP.AllowTvmCompatibleEvm() {
					sc.Version = 1
				}
				_, _, _, replayErr = replayEVM.CreateAtWithTokenAndContract(execOwner, deployAddr, data, uint64(energyLimit), opts.CallValue, tokenID, tokenValue, sc)
			} else if replayCfg.TransferTrc10 && (opts.TokenID != 0 || opts.CallTokenValue != 0) {
				_, _, replayErr = replayEVM.CallToken(execOwner, *contractAddr, data, uint64(energyLimit), opts.CallValue, opts.TokenID, opts.CallTokenValue)
			} else {
				_, _, replayErr = replayEVM.Call(execOwner, *contractAddr, data, uint64(energyLimit), opts.CallValue)
			}
			replayITXCount := len(replayEVM.InternalTransactions)
			replayITXMismatch := replayITXCount != len(evm.InternalTransactions)
			if !replayITXMismatch {
				for i, origITX := range evm.InternalTransactions {
					repITX := replayEVM.InternalTransactions[i]
					if (origITX == nil) != (repITX == nil) {
						replayITXMismatch = true
						break
					}
					if origITX != nil && (!bytes.Equal(repITX.GetHash(), origITX.GetHash()) || !bytes.Equal(repITX.GetNote(), origITX.GetNote())) {
						replayITXMismatch = true
						break
					}
				}
			}
			replayITXRejected := logTracer.rejectedFlags(len(evm.InternalTransactions))
			vm.ReleaseTVM(replayEVM)
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if errors.Is(replayErr, vm.ErrAlreadyTimeOut) && hasCtxDeadline && !time.Now().Before(ctxDeadline) {
					return nil, context.DeadlineExceeded
				}
			}
			if dbErr := replayVMKV.Err(); dbErr != nil {
				return nil, wrapContractInfraError(dbErr)
			}
			if codeErr := replayCodeReader.Check(replayColdCode); codeErr != nil {
				return nil, wrapContractInfraError(codeErr)
			}
			if dpErr := replayDP.LazyError(); dpErr != nil {
				return nil, wrapContractInfraError(dpErr)
			}
			if stateErr := replayState.Error(); stateErr != nil {
				return nil, wrapContractInfraError(stateErr)
			}
			if replayErr == nil {
				return nil, wrapContractInfraError(fmt.Errorf("revert replay diverged: primary reverted but replay succeeded"))
			}
			if !errors.Is(replayErr, vm.ErrExecutionReverted) {
				if errors.Is(replayErr, context.Canceled) ||
					errors.Is(replayErr, context.DeadlineExceeded) ||
					errors.Is(replayErr, vm.ErrAlreadyTimeOut) ||
					errors.Is(replayErr, vm.ErrTraceTimeout) ||
					errors.Is(replayErr, vm.ErrUnreproducibleJavaHashMapOrder) {
					return nil, replayErr
				}
				return nil, wrapContractInfraError(fmt.Errorf("revert replay diverged: %w", replayErr))
			}
			if replayITXCount != len(evm.InternalTransactions) {
				return nil, wrapContractInfraError(fmt.Errorf("revert replay diverged: internal transaction count %d != %d", replayITXCount, len(evm.InternalTransactions)))
			}
			if replayITXMismatch {
				return nil, wrapContractInfraError(errors.New("revert replay diverged: internal transaction identity mismatch"))
			}
			logs = logTracer.logs()
			itxRejected = replayITXRejected
		}
	}

	populateSimulatedConstantCallRet(simTx, vmErr)
	// Match java-tron TriggerConstantContractServlet.java:63-72 and
	// TriggerSmartContractServlet.java:86-90: apply PermissionID after simulation.
	applySimulatedTransactionPermissionID(simTx, opts.PermissionID)
	var internalTxs []*corepb.InternalTransaction
	if len(evm.InternalTransactions) > 0 {
		internalTxs = make([]*corepb.InternalTransaction, len(evm.InternalTransactions))
		for i, it := range evm.InternalTransactions {
			cloned, _ := proto.Clone(it).(*corepb.InternalTransaction)
			if cloned != nil && itxRejected != nil && i < len(itxRejected) {
				cloned.Rejected = itxRejected[i]
			}
			internalTxs[i] = cloned
		}
	}
	res := &tronapi.TriggerResult{
		Result:               ret,
		EnergyUsed:           energyUsed,
		EnergyPenalty:        int64(evm.EnergyPenaltyTotal),
		Transaction:          simTx,
		Logs:                 vmLogsToProto(logs),
		InternalTransactions: internalTxs,
	}
	if vmErr != nil {
		if errors.Is(vmErr, vm.ErrExecutionReverted) {
			res.Reverted = true
			res.RuntimeError = "REVERT opcode executed"
			return res, vmErr
		}
		errMsg := vmErr.Error()
		if errors.Is(vmErr, vm.ErrInvalidTokenIDTransfer) {
			errMsg = "validateForSmartContract failure:not valid token id"
		}
		res.RuntimeError = errMsg
		if errors.Is(vmErr, vm.ErrInsufficientBalance) {
			msg := javaInsufficientBalanceMsg
			if opts.CallValue <= 0 && cfg.TransferTrc10 && opts.CallTokenValue > 0 {
				msg = "assetBalance is not sufficient."
			}
			return res, &tronapi.ContractValidateError{Err: vmErr, Msg: msg}
		}
		if errors.Is(vmErr, vm.ErrTraceTimeout) || errors.Is(vmErr, vm.ErrUnreproducibleJavaHashMapOrder) {
			return res, vmErr
		}
		return res, &tronapi.ContractExeError{Err: vmErr, Msg: errMsg}
	}
	return res, nil
}

func (b *TronBackend) triggerConstantContractAtRoot(ctx context.Context, owner tcommon.Address, contractAddr *tcommon.Address, data []byte, opts tronapi.ContractCallOptions, root tcommon.Hash, block *types.Block, session *archiveStateSession, historyBlock uint64) (*tronapi.TriggerResult, error) {
	return b.triggerConstantContractAtRootWithCapsule(ctx, owner, contractAddr, data, opts, root, block, session, historyBlock, nil, true)
}

func (b *TronBackend) triggerConstantContractAtRootWithCapsule(ctx context.Context, owner tcommon.Address, contractAddr *tcommon.Address, data []byte, opts tronapi.ContractCallOptions, root tcommon.Hash, block *types.Block, session *archiveStateSession, historyBlock uint64, preBuiltTx *corepb.Transaction, captureRevertLogs bool) (*tronapi.TriggerResult, error) {
	owner = simulationOwner(owner, opts)
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if block == nil {
		return nil, wrapContractInfraError(fmt.Errorf("block context not available"))
	}
	statedbCopy, dp, forkFlags, err := b.prepareConstantCallEnv(ctx, owner, contractAddr, root, block, session, historyBlock)
	if err != nil {
		return nil, err
	}
	simTx := preBuiltTx
	if simTx == nil {
		ref, err := b.simulationReference(session, block, statedbCopy)
		if err != nil {
			return nil, wrapContractInfraError(err)
		}
		simTx = buildSimulatedCapsule(block, ref, owner, contractAddr, data, opts, b.currentTimeMillis())
	}
	var deployAddr tcommon.Address
	if contractAddr == nil {
		if simTx != nil {
			deployAddr = generateSimulatedContractAddress(types.NewTransactionFromPB(simTx).Hash(), ownerAddressBytesForOpts(owner, opts))
		}
	}
	baseCodeKV, baseColdCode, coldCutoff, srcErr := b.resolveStrictStateCodeSources(block.Number(), session)
	if srcErr != nil {
		return nil, srcErr
	}
	valCodeReader, valColdCode := attachStrictStateCodeReaders(statedbCopy, baseCodeKV, baseColdCode, coldCutoff)
	energyLimit, err := b.validateAndResolveConstantCall(statedbCopy, owner, contractAddr, data, opts, dp, deployAddr)
	if codeErr := valCodeReader.Check(valColdCode); codeErr != nil {
		return nil, wrapContractInfraError(codeErr)
	}
	if err != nil {
		return nil, err
	}
	return b.executeConstantCallPrepared(ctx, statedbCopy, dp, forkFlags, block, session, owner, contractAddr, data, opts, energyLimit, simTx, captureRevertLogs)
}

func (b *TronBackend) archiveExecutionState(root tcommon.Hash, blockNum uint64, history *state.PersistentHistoryReader, historyBlock uint64) (*state.StateDB, error) {
	return b.archiveExecutionStateInSession(root, blockNum, history, historyBlock, nil)
}

func (b *TronBackend) archiveExecutionStateInSession(root tcommon.Hash, blockNum uint64, history *state.PersistentHistoryReader, historyBlock uint64, session *archiveStateSession) (*state.StateDB, error) {
	if root == (tcommon.Hash{}) {
		return nil, fmt.Errorf("state root for block %d not available", blockNum)
	}
	statedb, err := b.chain.openState(root)
	if err != nil {
		return nil, fmt.Errorf("open state: %w", err)
	}
	if session != nil && session.kv != nil {
		statedb.SetStateCodeReader(session.kv)
		statedb.SetAccountKVIndexStore(session.kv)
	}

	statedbCopy, err := b.copyExecutionState(statedb)
	if err != nil {
		return nil, fmt.Errorf("copy state: %w", err)
	}
	if session != nil && session.kv != nil {
		statedbCopy.SetStateCodeReader(session.kv)
		statedbCopy.SetAccountKVIndexStore(session.kv)
	}
	if history == nil {
		return statedbCopy, nil
	}

	statedbCopy.SetHistoricalLatestView(history, historyBlock)
	if codeColdHistory, ok := resolveColdCodeProvider(session.effectiveColdHistory(b)); ok {
		statedbCopy.SetCodeColdHistory(&lazyStateCodeColdHistory{
			b:        b,
			session:  session,
			blockNum: historyBlock,
			base:     codeColdHistory,
		}, 0)
	} else {
		statedbCopy.SetCodeColdHistory(nil, 0)
	}
	return statedbCopy, nil
}

func (b *TronBackend) archiveExecutionStateAtTxNum(root tcommon.Hash, blockNum uint64, history *state.PersistentHistoryReader, cycleBlockNum, targetTxNum uint64) (*state.StateDB, error) {
	return b.archiveExecutionStateAtTxNumInSession(root, blockNum, history, cycleBlockNum, targetTxNum, nil)
}

func (b *TronBackend) archiveExecutionStateAtTxNumInSession(root tcommon.Hash, blockNum uint64, history *state.PersistentHistoryReader, cycleBlockNum, targetTxNum uint64, session *archiveStateSession) (*state.StateDB, error) {
	if root == (tcommon.Hash{}) {
		return nil, fmt.Errorf("state root for block %d not available", blockNum)
	}
	statedb, err := b.chain.openState(root)
	if err != nil {
		return nil, fmt.Errorf("open state: %w", err)
	}
	if session != nil && session.kv != nil {
		statedb.SetStateCodeReader(session.kv)
		statedb.SetAccountKVIndexStore(session.kv)
	}
	statedbCopy, err := b.copyExecutionState(statedb)
	if err != nil {
		return nil, fmt.Errorf("copy state: %w", err)
	}
	if session != nil && session.kv != nil {
		statedbCopy.SetStateCodeReader(session.kv)
		statedbCopy.SetAccountKVIndexStore(session.kv)
	}
	if history == nil {
		return statedbCopy, nil
	}
	statedbCopy.SetHistoricalLatestViewAtTxNum(history, cycleBlockNum, targetTxNum)
	if codeColdHistory, ok := resolveColdCodeProvider(session.effectiveColdHistory(b)); ok {
		statedbCopy.SetCodeColdHistory(codeColdHistory, targetTxNum)
	} else {
		statedbCopy.SetCodeColdHistory(nil, 0)
	}
	return statedbCopy, nil
}

// traceEnergyCap is the generous energy ceiling for debug_trace* simulations.
// geth uses a high gas cap for traces so the call runs to completion regardless
// of the caller's fee limit; the struct logger's `limit` bounds the output.
const traceEnergyCap = 500_000_000

// TraceCall replays a read-only contract call with the configured tracer
// installed, returning the tracer's rendered result. It mirrors
// TriggerConstantContract's state setup: blockNumber==nil traces against a copy
// of head state, otherwise against archive state as of that block (requires
// --history.enabled). A revert is reported through the tracer result (failed/
// error), not as an RPC error, matching geth.
func (b *TronBackend) TraceCall(from, to *tcommon.Address, data []byte, value int64, blockNumber *uint64, cfg *tracers.TraceConfig) (interface{}, error) {
	return b.TraceCallContext(context.Background(), from, to, data, value, blockNumber, cfg)
}

func withTraceTimeout(ctx context.Context, cfg *tracers.TraceConfig) (context.Context, context.CancelFunc, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	timeout, err := tracers.ParseTimeout(cfg)
	if err != nil {
		return nil, func() {}, err
	}
	if timeout <= 0 {
		return ctx, func() {}, nil
	}
	tctx, cancel := context.WithTimeout(ctx, timeout)
	return tctx, cancel, nil
}

func parseTraceOverrideAddress(raw string) (tcommon.Address, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return tcommon.Address{}, fmt.Errorf("empty address")
	}
	if strings.HasPrefix(s, "T") || strings.HasPrefix(s, "t") {
		if parsed, err := tcrypto.Base58ToAddress(s); err == nil {
			return parsed, nil
		}
	}
	hexStr := strings.TrimPrefix(strings.TrimPrefix(s, "0x"), "0X")
	b, err := hex.DecodeString(hexStr)
	if err != nil {
		return tcommon.Address{}, fmt.Errorf("invalid address %q: %w", raw, err)
	}
	switch len(b) {
	case tcommon.AddressLength:
		addr := tcommon.BytesToAddress(b)
		if !addr.ValidPrefix() {
			return tcommon.Address{}, fmt.Errorf("invalid TRON address prefix %#02x in %q", addr[0], raw)
		}
		return addr, nil
	case 20:
		var addr tcommon.Address
		addr[0] = tcommon.AddressPrefixMainnet
		copy(addr[1:], b)
		return addr, nil
	default:
		return tcommon.Address{}, fmt.Errorf("invalid address %q length %d", raw, len(b))
	}
}

func parseTraceOverrideInt64(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf("empty balance")
	}
	if strings.HasPrefix(s, "0x") || strings.HasPrefix(s, "0X") {
		v, err := strconv.ParseInt(s[2:], 16, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid hex balance %q: %w", raw, err)
		}
		if v < 0 {
			return 0, fmt.Errorf("negative balance %q", raw)
		}
		return v, nil
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid balance %q: %w", raw, err)
	}
	if v < 0 {
		return 0, fmt.Errorf("negative balance %q", raw)
	}
	return v, nil
}

func parseTraceOverrideHash(raw string) (tcommon.Hash, error) {
	s := strings.TrimSpace(raw)
	hexStr := strings.TrimPrefix(strings.TrimPrefix(s, "0x"), "0X")
	if len(hexStr)%2 == 1 {
		hexStr = "0" + hexStr
	}
	b, err := hex.DecodeString(hexStr)
	if err != nil {
		return tcommon.Hash{}, fmt.Errorf("invalid storage word %q: %w", raw, err)
	}
	if len(b) > tcommon.HashLength {
		return tcommon.Hash{}, fmt.Errorf("storage word %q exceeds 32 bytes", raw)
	}
	return tcommon.BytesToHash(b), nil
}

func applyTraceStateOverrides(statedb *state.StateDB, overrides map[string]tracers.OverrideAccount, optimizeStorage bool) error {
	for rawAddr, ov := range overrides {
		addr, err := parseTraceOverrideAddress(rawAddr)
		if err != nil {
			return fmt.Errorf("stateOverrides[%q]: %w", rawAddr, err)
		}
		if ov.State != nil && ov.StateDiff != nil {
			return fmt.Errorf("stateOverrides[%q]: cannot specify both state and stateDiff", rawAddr)
		}
		if ov.Balance != nil {
			bal, err := parseTraceOverrideInt64(*ov.Balance)
			if err != nil {
				return fmt.Errorf("stateOverrides[%q].balance: %w", rawAddr, err)
			}
			statedb.SetBalanceForOverride(addr, bal)
		}
		if ov.Code != nil {
			hexStr := strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(*ov.Code), "0x"), "0X")
			code, err := hex.DecodeString(hexStr)
			if err != nil {
				return fmt.Errorf("stateOverrides[%q].code: %w", rawAddr, err)
			}
			statedb.SetCode(addr, code)
			codeHash := tcommon.Keccak256(code)
			if meta := statedb.GetContract(addr); meta != nil {
				cloned := proto.Clone(meta).(*contractpb.SmartContract)
				cloned.Bytecode = append([]byte(nil), code...)
				cloned.CodeHash = codeHash.Bytes()
				statedb.SetContract(addr, cloned)
			} else if len(code) > 0 {
				statedb.SetContract(addr, &contractpb.SmartContract{
					ContractAddress: append([]byte(nil), addr[:]...),
					Bytecode:        append([]byte(nil), code...),
					CodeHash:        codeHash.Bytes(),
				})
			}
		}
		if ov.State != nil {
			slots := make(map[tcommon.Hash]tcommon.Hash, len(ov.State))
			for rawK, rawV := range ov.State {
				k, err := parseTraceOverrideHash(rawK)
				if err != nil {
					return fmt.Errorf("stateOverrides[%q].state key %q: %w", rawAddr, rawK, err)
				}
				v, err := parseTraceOverrideHash(rawV)
				if err != nil {
					return fmt.Errorf("stateOverrides[%q].state[%q]: %w", rawAddr, rawK, err)
				}
				slots[k] = v
			}
			statedb.ReplaceContractStorageForOverride(addr, slots, optimizeStorage)
		}
		if len(ov.StateDiff) > 0 {
			for rawK, rawV := range ov.StateDiff {
				k, err := parseTraceOverrideHash(rawK)
				if err != nil {
					return fmt.Errorf("stateOverrides[%q].stateDiff key %q: %w", rawAddr, rawK, err)
				}
				v, err := parseTraceOverrideHash(rawV)
				if err != nil {
					return fmt.Errorf("stateOverrides[%q].stateDiff[%q]: %w", rawAddr, rawK, err)
				}
				statedb.SetStateForOverride(addr, k, v, optimizeStorage)
			}
		}
	}
	return nil
}

func parseTraceOverrideUint64(raw string) (uint64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf("empty quantity")
	}
	if strings.HasPrefix(s, "0x") || strings.HasPrefix(s, "0X") {
		v, err := strconv.ParseUint(s[2:], 16, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid hex quantity %q: %w", raw, err)
		}
		return v, nil
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid quantity %q: %w", raw, err)
	}
	return v, nil
}

func parseTraceOverrideWord32(raw string) (tcommon.Hash, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return tcommon.Hash{}, fmt.Errorf("empty 32-byte word")
	}
	if strings.HasPrefix(s, "0x") || strings.HasPrefix(s, "0X") {
		return parseTraceOverrideHash(s)
	}
	bi, ok := new(big.Int).SetString(s, 10)
	if !ok {
		return tcommon.Hash{}, fmt.Errorf("invalid 32-byte quantity %q", raw)
	}
	if bi.Sign() < 0 {
		return tcommon.Hash{}, fmt.Errorf("negative 32-byte quantity %q", raw)
	}
	b := bi.Bytes()
	if len(b) > tcommon.HashLength {
		return tcommon.Hash{}, fmt.Errorf("quantity %q exceeds 32 bytes", raw)
	}
	return tcommon.BytesToHash(b), nil
}

func applyTraceBlockOverrides(
	overrides *tracers.BlockOverrides,
	dp *state.DynamicProperties,
	blockNum *uint64,
	blockTime *int64,
	coinbase *tcommon.Address,
) (*vm.TraceBlockOverrides, error) {
	if overrides == nil {
		return nil, nil
	}
	var tvmOv *vm.TraceBlockOverrides
	ensureTVM := func() *vm.TraceBlockOverrides {
		if tvmOv == nil {
			tvmOv = &vm.TraceBlockOverrides{}
		}
		return tvmOv
	}

	if overrides.Number != nil {
		num, err := parseTraceOverrideUint64(*overrides.Number)
		if err != nil {
			return nil, fmt.Errorf("blockOverrides.number: %w", err)
		}
		if num > math.MaxInt64 {
			return nil, fmt.Errorf("blockOverrides.number: %d exceeds int64 max", num)
		}
		*blockNum = num
		if dp != nil {
			dp.SetLatestBlockHeaderNumber(int64(num))
		}
	}
	if overrides.Time != nil {
		sec, err := parseTraceOverrideUint64(*overrides.Time)
		if err != nil {
			return nil, fmt.Errorf("blockOverrides.time: %w", err)
		}
		if sec > math.MaxInt64/1000 {
			return nil, fmt.Errorf("blockOverrides.time: %d overflows millisecond int64 timestamp", sec)
		}
		ts := int64(sec) * 1000
		*blockTime = ts
		if dp != nil {
			dp.SetLatestBlockHeaderTimestamp(ts)
		}
	}
	var hasCoinbase bool
	var resolvedCoinbase tcommon.Address
	if overrides.Coinbase != nil {
		addr, err := parseTraceOverrideAddress(*overrides.Coinbase)
		if err != nil {
			return nil, fmt.Errorf("blockOverrides.coinbase: %w", err)
		}
		hasCoinbase = true
		resolvedCoinbase = addr
	}
	if overrides.FeeRecipient != nil {
		addr, err := parseTraceOverrideAddress(*overrides.FeeRecipient)
		if err != nil {
			return nil, fmt.Errorf("blockOverrides.feeRecipient: %w", err)
		}
		if hasCoinbase && resolvedCoinbase != addr {
			return nil, fmt.Errorf("blockOverrides: conflicting coinbase and feeRecipient")
		}
		hasCoinbase = true
		resolvedCoinbase = addr
	}
	if hasCoinbase {
		*coinbase = resolvedCoinbase
	}

	var hasBaseFee bool
	var resolvedBaseFee int64
	if overrides.BaseFee != nil {
		fee, err := parseTraceOverrideInt64(*overrides.BaseFee)
		if err != nil {
			return nil, fmt.Errorf("blockOverrides.baseFee: %w", err)
		}
		hasBaseFee = true
		resolvedBaseFee = fee
	}
	if overrides.BaseFeePerGas != nil {
		fee, err := parseTraceOverrideInt64(*overrides.BaseFeePerGas)
		if err != nil {
			return nil, fmt.Errorf("blockOverrides.baseFeePerGas: %w", err)
		}
		if hasBaseFee && resolvedBaseFee != fee {
			return nil, fmt.Errorf("blockOverrides: conflicting baseFee and baseFeePerGas")
		}
		hasBaseFee = true
		resolvedBaseFee = fee
	}
	if hasBaseFee && dp != nil {
		dp.Set("energy_fee", resolvedBaseFee)
	}

	var hasDiff bool
	var resolvedDiff tcommon.Hash
	for _, pair := range []struct {
		name string
		raw  *string
	}{
		{"random", overrides.Random},
		{"prevRandao", overrides.PrevRandao},
		{"difficulty", overrides.Difficulty},
	} {
		if pair.raw == nil {
			continue
		}
		word, err := parseTraceOverrideWord32(*pair.raw)
		if err != nil {
			return nil, fmt.Errorf("blockOverrides.%s: %w", pair.name, err)
		}
		if hasDiff && resolvedDiff != word {
			return nil, fmt.Errorf("blockOverrides: conflicting random/prevRandao/difficulty values")
		}
		hasDiff = true
		resolvedDiff = word
	}
	if hasDiff {
		diff := resolvedDiff
		ensureTVM().Difficulty = &diff
	}

	if overrides.GasLimit != nil {
		gl, err := parseTraceOverrideUint64(*overrides.GasLimit)
		if err != nil {
			return nil, fmt.Errorf("blockOverrides.gasLimit: %w", err)
		}
		ensureTVM().GasLimit = &gl
	}

	if len(overrides.BlockHashes) > 0 {
		hashes := make(map[uint64]tcommon.Hash, len(overrides.BlockHashes))
		for rawNum, rawHash := range overrides.BlockHashes {
			num, err := parseTraceOverrideUint64(rawNum)
			if err != nil {
				return nil, fmt.Errorf("blockOverrides.blockHashes key %q: %w", rawNum, err)
			}
			hash, err := parseTraceOverrideHash(rawHash)
			if err != nil {
				return nil, fmt.Errorf("blockOverrides.blockHashes[%q]: %w", rawNum, err)
			}
			hashes[num] = hash
		}
		ensureTVM().BlockHashes = hashes
	}

	return tvmOv, nil
}

// multiCallTracer fans out TVM tracer callbacks (including optional extension
// interfaces) across multiple tracers so trace_call can collect flatCallTracer
// and prestateTracer in a single TVM execution against a single pinned state.
type multiCallTracer struct {
	children []vm.Tracer
}

func (m *multiCallTracer) CaptureStart(from, to tcommon.Address, create bool, input []byte, energy uint64, value int64) {
	for _, c := range m.children {
		c.CaptureStart(from, to, create, input, energy, value)
	}
}

func (m *multiCallTracer) CaptureEnd(output []byte, energyUsed uint64, err error) {
	for _, c := range m.children {
		c.CaptureEnd(output, energyUsed, err)
	}
}

func (m *multiCallTracer) CaptureEnter(typ vm.OpCode, from, to tcommon.Address, input []byte, energy uint64, value int64) {
	for _, c := range m.children {
		c.CaptureEnter(typ, from, to, input, energy, value)
	}
}

func (m *multiCallTracer) CaptureExit(output []byte, energyUsed uint64, err error) {
	for _, c := range m.children {
		c.CaptureExit(output, energyUsed, err)
	}
}

func (m *multiCallTracer) CaptureState(pc uint64, op vm.OpCode, energy, cost uint64, scope *vm.ScopeContext, rData []byte, depth int, err error) {
	for _, c := range m.children {
		c.CaptureState(pc, op, energy, cost, scope, rData, depth, err)
	}
}

func (m *multiCallTracer) CaptureFault(pc uint64, op vm.OpCode, energy, cost uint64, scope *vm.ScopeContext, depth int, err error) {
	for _, c := range m.children {
		c.CaptureFault(pc, op, energy, cost, scope, depth, err)
	}
}

func (m *multiCallTracer) CaptureLog(addr tcommon.Address, topics []tcommon.Hash, data []byte) {
	for _, c := range m.children {
		if lt, ok := c.(vm.LogTracer); ok {
			lt.CaptureLog(addr, topics, data)
		}
	}
}

func (m *multiCallTracer) SetStateReader(reader vm.TraceStateReader) {
	for _, c := range m.children {
		if sat, ok := c.(vm.StateAwareTracer); ok {
			sat.SetStateReader(reader)
		}
	}
}

func (m *multiCallTracer) CapturePreSStore(addr tcommon.Address, slot, prevVal tcommon.Hash) {
	for _, c := range m.children {
		if pst, ok := c.(vm.PreSStoreTracer); ok {
			pst.CapturePreSStore(addr, slot, prevVal)
		}
	}
}

func (m *multiCallTracer) CapturePreSelfDestruct(contractAddr, beneficiary tcommon.Address) {
	for _, c := range m.children {
		if sdt, ok := c.(vm.PreSelfDestructTracer); ok {
			sdt.CapturePreSelfDestruct(contractAddr, beneficiary)
		}
	}
}

func (m *multiCallTracer) MarkPrecompileFrame() {
	for _, c := range m.children {
		if pt, ok := c.(vm.PrecompileTracer); ok {
			pt.MarkPrecompileFrame()
		}
	}
}

func (b *TronBackend) traceCallWithTracerContext(ctx context.Context, from, to *tcommon.Address, data []byte, value int64, blockNumber *uint64, cfg *tracers.TraceConfig, tracer vm.Tracer) ([]byte, error) {
	owner := simulationSender(from)

	stakeGuardVersion := forks.Version4822(b.chain.effectiveGenesisHash() == params.NileGenesisHash)
	var forkFlags historicalTVMForkFlags
	var tvmDB vmKVStore
	var traceSession *archiveStateSession
	var subContracts []tcommon.Address
	if blockNumber != nil && (cfg == nil || len(cfg.StateOverrides) == 0) {
		subContracts = b.contractCallGraph.get(*to)
	}
	statedbCopy, dp, block, release, err := b.traceStateContextContext(ctx, blockNumber, traceStateOptions{
		useTVMContext:     true,
		owner:             owner,
		contractAddr:      *to,
		subContracts:      subContracts,
		stakeGuardVersion: stakeGuardVersion,
		forkFlagsOut:      &forkFlags,
		vmKVOut:           &tvmDB,
		sessionOut:        &traceSession,
	})
	if err != nil {
		return nil, err
	}
	defer release()

	tvmCfg := vm.NewTVMConfig(block.Number(), dp)
	if forkFlags.valid {
		tvmCfg.MultiSigCheckV2 = forkFlags.multiSigCheckV2
		tvmCfg.CpuTimeGuard = forkFlags.cpuTimeGuard
		tvmCfg.StakeV2TimeGuard = forkFlags.stakeV2TimeGuard
		tvmCfg.StorageAliasCheck = forkFlags.storageAliasCheck
	} else {
		resolvedFlags, forkErr := resolveTVMForkFlagsStrict(statedbCopy, dp, stakeGuardVersion)
		if forkErr != nil {
			return nil, wrapContractInfraError(forkErr)
		}
		tvmCfg.MultiSigCheckV2 = resolvedFlags.multiSigCheckV2
		tvmCfg.CpuTimeGuard = resolvedFlags.cpuTimeGuard
		tvmCfg.StakeV2TimeGuard = resolvedFlags.stakeV2TimeGuard
		tvmCfg.StorageAliasCheck = resolvedFlags.storageAliasCheck
	}
	tvmCfg.ShareLegacyStorage = dp.LatestBlockHeaderNumber() < b.chain.Config().EnergyLimitForkBlockNum()
	tvmCfg.Tracer = tracer
	if ctx != nil {
		tvmCfg.CancelCh = ctx.Done()
		if deadline, ok := ctx.Deadline(); ok {
			tvmCfg.TraceDeadline = deadline
		}
	}

	if cfg != nil && len(cfg.StateOverrides) > 0 {
		if err := applyTraceStateOverrides(statedbCopy, cfg.StateOverrides, tvmCfg.OptimizeStorage); err != nil {
			return nil, err
		}
	}

	callBlockNum := block.Number()
	callBlockTime := block.Timestamp()
	callCoinbase := block.WitnessAddress()
	if cfg != nil && cfg.BlockOverrides != nil {
		tvmBlockOv, err := applyTraceBlockOverrides(cfg.BlockOverrides, dp, &callBlockNum, &callBlockTime, &callCoinbase)
		if err != nil {
			return nil, err
		}
		tvmCfg.TraceBlockOverrides = tvmBlockOv
	}

	// Wire strict hot/cold bytecode verification and sticky VM KV error
	// tracking into TraceCall so DB/BLOCKHASH/missing-nested-code failures
	// surface as errors instead of being swallowed as normal trace output
	// (while preserving ordinary VM faults inside the trace result).
	traceBaseKV, traceBaseCold, traceCutoff, srcErr := b.resolveStrictStateCodeSources(block.Number(), traceSession)
	if srcErr != nil {
		return nil, srcErr
	}
	traceCodeReader, traceColdCode := attachStrictStateCodeReaders(statedbCopy, traceBaseKV, traceBaseCold, traceCutoff)

	evm := vm.NewTVM(statedbCopy, dp, owner, callBlockNum, callBlockTime, callCoinbase, 1, tvmCfg)
	defer vm.ReleaseTVM(evm)
	evm.GenesisHash = b.chain.effectiveGenesisHash()
	evm.SetBlackholeAddress(b.chain.BlackholeAddress())
	evm.HeadSlot = HeadSlot(dp.LatestBlockHeaderTimestamp(), b.chain.GenesisTimestamp())
	evm.HasHeadSlot = true
	traceVMKV := newStickyErrVMKV(tvmDB)
	evm.SetDB(traceVMKV)

	// The tracer captures the full execution; a revert/VM error is surfaced
	// through the tracer result (StructLogger.failed / callFrame.error), so the
	// vmErr is intentionally not propagated as an RPC error — except for an
	// explicit RPC trace timeout, context cancellation, or storage/code infra failure.
	ret, _, vmErr := evm.Call(owner, *to, data, traceEnergyCap, value)
	if errors.Is(vmErr, vm.ErrTraceTimeout) {
		return nil, vm.ErrTraceTimeout
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if dbErr := traceVMKV.Err(); dbErr != nil {
		return nil, wrapContractInfraError(dbErr)
	}
	if codeErr := traceCodeReader.Check(traceColdCode); codeErr != nil {
		return nil, wrapContractInfraError(codeErr)
	}
	if dpErr := dp.LazyError(); dpErr != nil {
		return nil, wrapContractInfraError(dpErr)
	}
	if stateErr := statedbCopy.Error(); stateErr != nil {
		return nil, wrapContractInfraError(stateErr)
	}
	if cfg == nil || len(cfg.StateOverrides) == 0 {
		if subs := statedbCopy.LoadedContractAddresses(owner, *to); len(subs) > 0 {
			b.contractCallGraph.record(*to, subs)
		}
	}
	return ret, nil
}

func (b *TronBackend) TraceCallContext(ctx context.Context, from, to *tcommon.Address, data []byte, value int64, blockNumber *uint64, cfg *tracers.TraceConfig) (interface{}, error) {
	if to == nil {
		return nil, fmt.Errorf("debug_traceCall: 'to' address is required")
	}
	ctx, cancel, err := withTraceTimeout(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer cancel()

	tracer, err := tracers.New(cfg)
	if err != nil {
		return nil, err
	}
	if _, err := b.traceCallWithTracerContext(ctx, from, to, data, value, blockNumber, cfg, tracer); err != nil {
		return nil, err
	}
	return tracer.GetResult()
}

func (b *TronBackend) TraceCallMultiContext(ctx context.Context, from, to *tcommon.Address, data []byte, value int64, blockNumber *uint64, wantTrace, wantStateDiff bool, cfg *tracers.TraceConfig) (output []byte, traceRes interface{}, prestateDiff interface{}, err error) {
	if to == nil {
		return nil, nil, nil, fmt.Errorf("trace_call: 'to' address is required")
	}
	ctx, cancel, err := withTraceTimeout(ctx, cfg)
	if err != nil {
		return nil, nil, nil, err
	}
	defer cancel()

	var (
		flatTracer     tracers.Tracer
		prestateTracer tracers.Tracer
		children       []vm.Tracer
	)
	if wantTrace {
		name := "flatCallTracer"
		flatTracer, err = tracers.New(&tracers.TraceConfig{
			Tracer:       &name,
			TracerConfig: json.RawMessage(`{"convertParityErrors":true}`),
		})
		if err != nil {
			return nil, nil, nil, err
		}
		children = append(children, flatTracer)
	}
	if wantStateDiff {
		name := "prestateTracer"
		prestateTracer, err = tracers.New(&tracers.TraceConfig{
			Tracer:       &name,
			TracerConfig: json.RawMessage(`{"diffMode":true}`),
		})
		if err != nil {
			return nil, nil, nil, err
		}
		children = append(children, prestateTracer)
	}

	var combined vm.Tracer
	switch len(children) {
	case 0:
		combined = nil
	case 1:
		combined = children[0]
	default:
		combined = &multiCallTracer{children: children}
	}

	ret, err := b.traceCallWithTracerContext(ctx, from, to, data, value, blockNumber, cfg, combined)
	if err != nil {
		return nil, nil, nil, err
	}
	if flatTracer != nil {
		traceRes, err = flatTracer.GetResult()
		if err != nil {
			return nil, nil, nil, err
		}
	}
	if prestateTracer != nil {
		prestateDiff, err = prestateTracer.GetResult()
		if err != nil {
			return nil, nil, nil, err
		}
	}
	return ret, traceRes, prestateDiff, nil
}

// TraceCallManyContext executes a sequence of trace_callMany simulations
// sequentially against one shared StateDB + DynamicProperties snapshot at
// blockNumber so call i+1 observes state mutations committed by calls 0..i.
func (b *TronBackend) TraceCallManyContext(ctx context.Context, items []jsonrpc.TraceCallManyItem, blockNumber *uint64) ([]jsonrpc.TraceCallManyResult, error) {
	if len(items) == 0 {
		return []jsonrpc.TraceCallManyResult{}, nil
	}
	ctx, cancel, err := withTraceTimeout(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer cancel()

	firstOwner := simulationSender(items[0].From)
	stakeGuardVersion := forks.Version4822(b.chain.effectiveGenesisHash() == params.NileGenesisHash)
	var forkFlags historicalTVMForkFlags
	var tvmDB vmKVStore
	var traceSession *archiveStateSession
	var subContracts []tcommon.Address
	seenTargets := make(map[tcommon.Address]struct{}, len(items))
	for i := range items {
		target := items[i].To
		if i > 0 {
			if _, seen := seenTargets[target]; !seen {
				seenTargets[target] = struct{}{}
				subContracts = append(subContracts, target)
			}
		} else {
			seenTargets[target] = struct{}{}
		}
		if blockNumber != nil {
			for _, sub := range b.contractCallGraph.get(target) {
				if _, seen := seenTargets[sub]; !seen {
					seenTargets[sub] = struct{}{}
					subContracts = append(subContracts, sub)
				}
			}
		}
	}

	statedbCopy, dp, block, release, err := b.traceStateContextContext(ctx, blockNumber, traceStateOptions{
		useTVMContext:     true,
		owner:             firstOwner,
		contractAddr:      items[0].To,
		subContracts:      subContracts,
		stakeGuardVersion: stakeGuardVersion,
		forkFlagsOut:      &forkFlags,
		vmKVOut:           &tvmDB,
		sessionOut:        &traceSession,
	})
	if err != nil {
		return nil, err
	}
	defer release()

	baseCfg := vm.NewTVMConfig(block.Number(), dp)
	if forkFlags.valid {
		baseCfg.MultiSigCheckV2 = forkFlags.multiSigCheckV2
		baseCfg.CpuTimeGuard = forkFlags.cpuTimeGuard
		baseCfg.StakeV2TimeGuard = forkFlags.stakeV2TimeGuard
		baseCfg.StorageAliasCheck = forkFlags.storageAliasCheck
	} else {
		resolvedFlags, forkErr := resolveTVMForkFlagsStrict(statedbCopy, dp, stakeGuardVersion)
		if forkErr != nil {
			return nil, wrapContractInfraError(forkErr)
		}
		baseCfg.MultiSigCheckV2 = resolvedFlags.multiSigCheckV2
		baseCfg.CpuTimeGuard = resolvedFlags.cpuTimeGuard
		baseCfg.StakeV2TimeGuard = resolvedFlags.stakeV2TimeGuard
		baseCfg.StorageAliasCheck = resolvedFlags.storageAliasCheck
	}
	baseCfg.ShareLegacyStorage = dp.LatestBlockHeaderNumber() < b.chain.Config().EnergyLimitForkBlockNum()
	if ctx != nil {
		baseCfg.CancelCh = ctx.Done()
		if deadline, ok := ctx.Deadline(); ok {
			baseCfg.TraceDeadline = deadline
		}
	}

	traceBaseKV, traceBaseCold, traceCutoff, srcErr := b.resolveStrictStateCodeSources(block.Number(), traceSession)
	if srcErr != nil {
		return nil, srcErr
	}
	traceCodeReader, traceColdCode := attachStrictStateCodeReaders(statedbCopy, traceBaseKV, traceBaseCold, traceCutoff)

	results := make([]jsonrpc.TraceCallManyResult, 0, len(items))
	for _, item := range items {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var (
			flatTracer     tracers.Tracer
			prestateTracer tracers.Tracer
			children       []vm.Tracer
		)
		if item.WantTrace {
			name := "flatCallTracer"
			flatTracer, err = tracers.New(&tracers.TraceConfig{
				Tracer:       &name,
				TracerConfig: json.RawMessage(`{"convertParityErrors":true}`),
			})
			if err != nil {
				return nil, err
			}
			children = append(children, flatTracer)
		}
		if item.WantStateDiff {
			name := "prestateTracer"
			prestateTracer, err = tracers.New(&tracers.TraceConfig{
				Tracer:       &name,
				TracerConfig: json.RawMessage(`{"diffMode":true}`),
			})
			if err != nil {
				return nil, err
			}
			children = append(children, prestateTracer)
		}
		var combined vm.Tracer
		switch len(children) {
		case 0:
			combined = nil
		case 1:
			combined = children[0]
		default:
			combined = &multiCallTracer{children: children}
		}

		owner := simulationSender(item.From)
		tvmCfg := baseCfg
		tvmCfg.Tracer = combined

		evm := vm.NewTVM(statedbCopy, dp, owner, block.Number(), block.Timestamp(), block.WitnessAddress(), 1, tvmCfg)
		evm.GenesisHash = b.chain.effectiveGenesisHash()
		evm.SetBlackholeAddress(b.chain.BlackholeAddress())
		evm.HeadSlot = HeadSlot(dp.LatestBlockHeaderTimestamp(), b.chain.GenesisTimestamp())
		evm.HasHeadSlot = true
		traceVMKV := newStickyErrVMKV(tvmDB)
		evm.SetDB(traceVMKV)

		ret, _, vmErr := evm.Call(owner, item.To, item.Data, traceEnergyCap, item.Value)
		vm.ReleaseTVM(evm)
		if errors.Is(vmErr, vm.ErrTraceTimeout) {
			return nil, vm.ErrTraceTimeout
		}
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if dbErr := traceVMKV.Err(); dbErr != nil {
			return nil, wrapContractInfraError(dbErr)
		}
		if codeErr := traceCodeReader.Check(traceColdCode); codeErr != nil {
			return nil, wrapContractInfraError(codeErr)
		}
		if dpErr := dp.LazyError(); dpErr != nil {
			return nil, wrapContractInfraError(dpErr)
		}
		if stateErr := statedbCopy.Error(); stateErr != nil {
			return nil, wrapContractInfraError(stateErr)
		}

		var outItem jsonrpc.TraceCallManyResult
		outItem.Output = ret
		if flatTracer != nil {
			outItem.TraceRes, err = flatTracer.GetResult()
			if err != nil {
				return nil, err
			}
		}
		if prestateTracer != nil {
			outItem.PrestateDiff, err = prestateTracer.GetResult()
			if err != nil {
				return nil, err
			}
		}
		// Finalize transaction state between sequential calls so transient
		// EIP-1153 storage resets while committed SSTORE/balance/code changes
		// persist into the next call's pre-state.
		statedbCopy.FinalizeTransaction()
		results = append(results, outItem)
	}
	return results, nil
}

type traceStateOptions struct {
	useTVMContext     bool
	owner             tcommon.Address
	contractAddr      tcommon.Address
	subContracts      []tcommon.Address
	stakeGuardVersion int32
	forkFlagsOut      *historicalTVMForkFlags
	vmKVOut           *vmKVStore
	sessionOut        **archiveStateSession
}

func (b *TronBackend) resolveHistoricalTVMContext(
	ctx context.Context,
	statedbCopy *state.StateDB,
	block *types.Block,
	session *archiveStateSession,
	historyBlock uint64,
	owner, contractAddr tcommon.Address,
	subContracts []tcommon.Address,
	stakeGuardVersion int32,
) (*state.DynamicProperties, historicalTVMForkFlags, error) {
	history := session.reader
	var (
		solidified  uint64
		canCacheTVM bool
		blockHash   tcommon.Hash
	)
	if block != nil && session != nil {
		solidified = session.solidified
		if solidified > 0 && historyBlock < session.headNum && historyBlock <= solidified &&
			(b.chain == nil || b.chain.enforceFinalityFence()) {
			canCacheTVM = true
			blockHash = block.Hash()
		}
	}
	versions := []int32{27, 35, stakeGuardVersion, stakeGuardVersion + 1}
	if canCacheTVM {
		if cachedDP, cachedForks, hit := b.solidifiedTVMCtx.get(historyBlock, blockHash); hit {
			if err := history.PrefetchExecutionWithOptionsAt(historyBlock, owner, contractAddr, versions, state.ExecutionPrefetchOptions{
				SubContracts: subContracts,
				SkipSystemDP: true,
			}); err != nil {
				return nil, historicalTVMForkFlags{}, err
			}
			dp := cachedDP.Copy()
			dp.SetLatestSolidifiedBlockNum(int64(solidified))
			dp.AttachTVMLazyLoader(statedbCopy)
			return dp, cachedForks, nil
		}
	}
	if err := history.PrefetchExecutionWithOptionsAt(historyBlock, owner, contractAddr, versions, state.ExecutionPrefetchOptions{
		SubContracts: subContracts,
	}); err != nil {
		return nil, historicalTVMForkFlags{}, err
	}
	dp, err := b.executionTVMDynamicPropertiesStrictFromKV(session.kvReader(b), statedbCopy, block)
	if err != nil {
		return nil, historicalTVMForkFlags{}, err
	}
	forkFlags, forkErr := resolveTVMForkFlagsStrict(statedbCopy, dp, stakeGuardVersion)
	if forkErr != nil {
		return nil, historicalTVMForkFlags{}, wrapContractInfraError(forkErr)
	}
	if canCacheTVM && dp.LazyError() == nil && statedbCopy.Error() == nil && (ctx == nil || ctx.Err() == nil) {
		b.solidifiedTVMCtx.put(historyBlock, blockHash, dp, forkFlags)
	}
	return dp, forkFlags, nil
}

// traceStateContext resolves the state and block context for a trace: a nil
// block number yields a copy of live head state with the cached head dynprops;
// a concrete number yields a copy of archive state as of that block with the
// dynprops rooted at that block (so fork gates match the historical block).
func (b *TronBackend) traceStateContext(blockNumber *uint64) (*state.StateDB, *state.DynamicProperties, *types.Block, func(), error) {
	return b.traceStateContextContext(context.Background(), blockNumber)
}

func (b *TronBackend) traceStateContextContext(ctx context.Context, blockNumber *uint64, options ...traceStateOptions) (*state.StateDB, *state.DynamicProperties, *types.Block, func(), error) {
	var opts traceStateOptions
	if len(options) > 0 {
		opts = options[0]
	}
	release := func() {}
	if blockNumber == nil {
		session, err := b.openPinnedHeadSession(ctx)
		if err != nil {
			return nil, nil, nil, release, fmt.Errorf("read head state root: %w", err)
		}
		release = session.Close
		current := session.headBlock
		if current == nil {
			release()
			return nil, nil, nil, func() {}, fmt.Errorf("current block not available")
		}
		if expNum, expHash, hasExp := jsonrpc.ExpectedBlockHashFromContext(ctx); hasExp {
			if expNum != session.headNum {
				release()
				return nil, nil, nil, func() {}, fmt.Errorf("expected block number %d does not match head block %d", expNum, session.headNum)
			}
			if err := session.verifyExpectedCanonicalBlockHash(b, expNum, expHash); err != nil {
				release()
				return nil, nil, nil, func() {}, err
			}
		}
		root := session.headRoot
		statedbCopy, err := b.archiveExecutionStateInSession(root, current.Number(), nil, current.Number(), session)
		if err != nil {
			release()
			return nil, nil, nil, func() {}, err
		}
		var dp *state.DynamicProperties
		if opts.useTVMContext {
			if cached, hit := b.cachedHeadDynamicPropertiesForRoot(root); hit {
				dp = cached.Copy()
				dp.SetLatestBlockHeaderNumber(int64(current.Number()))
				dp.SetLatestBlockHeaderTimestamp(current.Timestamp())
				dp.SetLatestBlockHeaderHash(current.Hash())
			}
		}
		if dp == nil {
			dp, err = b.executionDynamicPropertiesStrictFromKV(session.kvReader(b), statedbCopy, current)
			if err != nil {
				release()
				return nil, nil, nil, func() {}, fmt.Errorf("load trace dynamic properties: %w", err)
			}
		}
		if opts.vmKVOut != nil {
			*opts.vmKVOut = session.vmKV(b.chain)
		}
		if opts.sessionOut != nil {
			*opts.sessionOut = session
		}
		return statedbCopy, dp, current, release, nil
	}

	num := *blockNumber
	session, err := b.archiveStateAt(num, ctx)
	if err != nil {
		return nil, nil, nil, release, err
	}
	release = session.Close
	block, err := session.blockHeaderByNumber(b, num)
	if err != nil {
		release()
		return nil, nil, nil, func() {}, err
	}
	if block == nil {
		release()
		return nil, nil, nil, func() {}, fmt.Errorf("block %d not found", num)
	}
	root, err := session.executionRoot(num, block)
	if err != nil {
		release()
		return nil, nil, nil, func() {}, err
	}
	statedbCopy, err := b.archiveExecutionStateInSession(root, num, session.reader, num, session)
	if err != nil {
		release()
		return nil, nil, nil, func() {}, err
	}
	var dp *state.DynamicProperties
	if opts.useTVMContext && session.reader != nil {
		var forkFlags historicalTVMForkFlags
		dp, forkFlags, err = b.resolveHistoricalTVMContext(ctx, statedbCopy, block, session, num, opts.owner, opts.contractAddr, opts.subContracts, opts.stakeGuardVersion)
		if err == nil && opts.forkFlagsOut != nil {
			*opts.forkFlagsOut = forkFlags
		}
	} else {
		dp, err = b.executionDynamicPropertiesStrictFromKV(session.kvReader(b), statedbCopy, block)
	}
	if err != nil {
		release()
		return nil, nil, nil, func() {}, fmt.Errorf("load trace dynamic properties: %w", err)
	}
	if opts.vmKVOut != nil {
		*opts.vmKVOut = session.vmKV(b.chain)
	}
	if opts.sessionOut != nil {
		*opts.sessionOut = session
	}
	return statedbCopy, dp, block, release, nil
}

// TraceTransaction re-executes a historical transaction with the configured
// tracer and returns the tracer's result. It reproduces the tx's pre-state by
// replaying its block from the PARENT post-state (archive — requires
// --history.enabled), installing the tracer only on the target tx. A revert or
// VM-result divergence is reflected in the tracer result, not surfaced as an RPC
// error, so the trace is available even when the replay's contract result
// disagrees with the recorded block (the exact case debug_traceTransaction is
// meant to diagnose).
func (b *TronBackend) TraceTransaction(hash tcommon.Hash, cfg *tracers.TraceConfig) (interface{}, error) {
	return b.TraceTransactionContext(context.Background(), hash, cfg)
}

var (
	traceTxAsOfJumpHitsCounter      = metrics.NewRegisteredCounter("tron/trace/tx_asof_jump_hits", nil)
	traceTxAsOfJumpFallbacksCounter = metrics.NewRegisteredCounter("tron/trace/tx_asof_jump_fallbacks", nil)
)

func txMutatesTraceSensitiveDynamicProperties(tx *types.Transaction) bool {
	if tx == nil {
		return true
	}
	switch tx.ContractType() {
	case corepb.Transaction_Contract_FreezeBalanceContract,
		corepb.Transaction_Contract_UnfreezeBalanceContract,
		corepb.Transaction_Contract_FreezeBalanceV2Contract,
		corepb.Transaction_Contract_UnfreezeBalanceV2Contract,
		corepb.Transaction_Contract_CancelAllUnfreezeV2Contract,
		corepb.Transaction_Contract_AssetIssueContract,
		corepb.Transaction_Contract_ExchangeCreateContract,
		corepb.Transaction_Contract_ProposalCreateContract:
		return true
	default:
		return false
	}
}

func decodeDPInt64OrDefault(raw []byte, ok bool, def int64) (int64, bool) {
	if !ok || len(raw) == 0 {
		return def, true
	}
	if len(raw) != 8 {
		return 0, false
	}
	return int64(binary.BigEndian.Uint64(raw)), true
}

func blockHasStableDynamicPropertiesForTxJump(reader *state.PersistentHistoryReader, blockNum uint64, dpAtTarget *state.DynamicProperties) bool {
	if reader == nil || dpAtTarget == nil {
		return false
	}
	checks := []struct {
		key  string
		want int64
		def  int64
	}{
		{"total_net_weight", dpAtTarget.TotalNetWeight(), 0},
		{"total_energy_weight", dpAtTarget.TotalEnergyWeight(), 0},
		{"total_tron_power_weight", dpAtTarget.TotalTronPowerWeight(), 0},
		{"latest_proposal_num", dpAtTarget.LatestProposalNum(), 0},
		{"token_id_num", dpAtTarget.TokenIdNum(), 1_000_000},
		{"latest_exchange_num", dpAtTarget.LatestExchangeNum(), 0},
	}
	keys := make([][]byte, len(checks))
	for i, chk := range checks {
		keys[i] = []byte(chk.key)
	}
	vals, err := reader.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, keys, blockNum)
	if err != nil {
		return false
	}
	for _, chk := range checks {
		raw, ok := vals[chk.key]
		got, valid := decodeDPInt64OrDefault(raw, ok, chk.def)
		if !valid || got != chk.want {
			return false
		}
	}
	return true
}

func publicNetHeadroomSafeForTxJump(dp *state.DynamicProperties, txs []*types.Transaction, txIndex int) bool {
	if dp == nil {
		return false
	}
	limit := dp.PublicNetLimit()
	usage := dp.PublicNetUsage()
	if limit <= 0 || usage < 0 || usage > limit {
		return false
	}
	var prefixBytes int64
	for i := 0; i <= txIndex && i < len(txs); i++ {
		if txs[i] == nil || txs[i].Proto() == nil {
			return false
		}
		sz := int64(proto.Size(txs[i].Proto())) + 128
		if sz < 0 || prefixBytes > limit-usage-sz {
			return false
		}
		prefixBytes += sz
	}
	return usage+prefixBytes <= limit
}

func traceTransactionInfoMatchesCanonical(got, canonical *corepb.TransactionInfo) bool {
	if got == nil || canonical == nil {
		return false
	}
	if got.GetResult() != canonical.GetResult() {
		return false
	}
	if !bytes.Equal(got.GetResMessage(), canonical.GetResMessage()) {
		return false
	}
	if got.GetFee() != canonical.GetFee() {
		return false
	}
	gr, cr := got.GetReceipt(), canonical.GetReceipt()
	if gr.GetResult() != cr.GetResult() ||
		gr.GetEnergyUsage() != cr.GetEnergyUsage() ||
		gr.GetEnergyUsageTotal() != cr.GetEnergyUsageTotal() ||
		gr.GetEnergyFee() != cr.GetEnergyFee() ||
		gr.GetEnergyPenaltyTotal() != cr.GetEnergyPenaltyTotal() ||
		gr.GetOriginEnergyUsage() != cr.GetOriginEnergyUsage() ||
		gr.GetNetUsage() != cr.GetNetUsage() ||
		gr.GetNetFee() != cr.GetNetFee() {
		return false
	}
	gotCR, canCR := got.GetContractResult(), canonical.GetContractResult()
	if len(gotCR) != len(canCR) {
		return false
	}
	for i := range gotCR {
		if !bytes.Equal(gotCR[i], canCR[i]) {
			return false
		}
	}
	// When snap mode externalizes ancient V2 receipt logs, canonical.Log may be
	// empty even for log-emitting contracts; compare logs whenever canonical
	// retains them inline.
	if canLogs := canonical.GetLog(); len(canLogs) > 0 {
		gotLogs := got.GetLog()
		if len(gotLogs) != len(canLogs) {
			return false
		}
		for i := range canLogs {
			if !bytes.Equal(gotLogs[i].GetAddress(), canLogs[i].GetAddress()) ||
				!bytes.Equal(gotLogs[i].GetData(), canLogs[i].GetData()) ||
				len(gotLogs[i].GetTopics()) != len(canLogs[i].GetTopics()) {
				return false
			}
			for j := range canLogs[i].GetTopics() {
				if !bytes.Equal(gotLogs[i].GetTopics()[j], canLogs[i].GetTopics()[j]) {
					return false
				}
			}
		}
	}
	return true
}

// tryTraceTransactionAsOfTxNum attempts Erigon-style intra-block AsOf(txNum)
// tracing for txIndex > 0, jumping directly to targetTxNum = beginTxNum +
// txIndex - 1 instead of replaying transactions 0..txIndex-1. It fails closed
// and returns (nil, false, nil) to trigger full prefix replay if per-tx history
// is unavailable, any prefix tx mutates dynamic properties, or the executed
// TransactionInfo disagrees with the canonical stored receipt.
func (b *TronBackend) tryTraceTransactionAsOfTxNum(
	ctx context.Context,
	hash tcommon.Hash,
	block *types.Block,
	txIndex int,
	parentNum uint64,
	parentRoot tcommon.Hash,
	loadParentDP func() (*state.DynamicProperties, error),
	session *archiveStateSession,
	cfg *tracers.TraceConfig,
) (interface{}, bool, error) {
	if txIndex <= 0 || block == nil || session == nil || session.reader == nil || loadParentDP == nil {
		return nil, false, nil
	}
	txs := block.Transactions()
	if txIndex >= len(txs) {
		return nil, false, nil
	}
	for i := 0; i < txIndex; i++ {
		if txMutatesTraceSensitiveDynamicProperties(txs[i]) {
			return nil, false, nil
		}
	}
	txRange, ok, err := session.reader.StateTxRangeForBlock(block.Number())
	if err != nil || !ok || txRange == nil {
		return nil, false, nil
	}
	if txRange.BlockHash != (tcommon.Hash{}) && txRange.BlockHash != block.Hash() {
		return nil, false, nil
	}
	if txRange.EndTxNum <= txRange.BeginTxNum || txRange.EndTxNum-txRange.BeginTxNum != uint64(len(txs)) {
		return nil, false, nil
	}
	chainView := session.chainView
	if chainView == nil {
		chainView = b.chain.chaindb
	}
	canonicalInfos, hasInfos, err := rawdb.ReadTransactionInfosForBlockStrict(chainView, block)
	if err != nil || !hasInfos || len(canonicalInfos) != len(txs) {
		return nil, false, nil
	}
	if err := populateCanonicalTransactionInfoIDs(block.Number(), txs, canonicalInfos, "trace transaction as-of jump"); err != nil {
		return nil, false, nil
	}
	canonicalInfo := canonicalInfos[txIndex]
	if canonicalInfo == nil || !bytes.Equal(canonicalInfo.GetId(), hash[:]) {
		return nil, false, nil
	}

	// Load dynamic properties once at parentNum (block boundary) with parentBlock's
	// header so prevBlockTime matches canonical applyBlock and hot-tail reads hit
	// compact block-level owner caches instead of sub-block targetTxNum scans.
	parentDP, err := loadParentDP()
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		return nil, false, nil
	}
	dpJump := parentDP.Copy()
	if !publicNetHeadroomSafeForTxJump(dpJump, txs, txIndex) {
		return nil, false, nil
	}
	if !blockHasStableDynamicPropertiesForTxJump(session.reader, block.Number(), dpJump) {
		return nil, false, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
	}

	targetTxNum := txRange.BeginTxNum + uint64(txIndex) - 1
	statedbJump, err := b.archiveExecutionStateAtTxNumInSession(parentRoot, block.Number(), session.reader, parentNum, targetTxNum, session)
	if err != nil {
		return nil, false, nil
	}
	stakeGuardVersion := forks.Version4822(b.chain.effectiveGenesisHash() == params.NileGenesisHash)
	if err := session.reader.PrefetchSingleTxAtTxNum(parentNum, targetTxNum, block, txIndex, []int32{27, 35, stakeGuardVersion, stakeGuardVersion + 1}); err != nil {
		if ctx != nil && ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		return nil, false, err
	}

	tracer, err := tracers.New(cfg)
	if err != nil {
		return nil, false, err
	}

	gotInfos, perr := ProcessBlockTracedFromContext(ctx, statedbJump, dpJump, block, session.vmKV(b.chain),
		b.chain.ActiveWitnesses(), b.chain.GenesisTimestamp(), b.chain.Config().EnergyLimitForkBlockNum(),
		false, forks.NewVersionPassCache(), txIndex, txIndex, tracer, b.chain.effectiveGenesisHash())
	if errors.Is(perr, vm.ErrTraceTimeout) {
		return nil, false, vm.ErrTraceTimeout
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	if perr != nil || len(gotInfos) <= txIndex || !traceTransactionInfoMatchesCanonical(gotInfos[txIndex], canonicalInfo) {
		traceTxAsOfJumpFallbacksCounter.Inc(1)
		return nil, false, nil
	}
	traceTxAsOfJumpHitsCounter.Inc(1)
	res, gerr := tracer.GetResult()
	if gerr != nil {
		// Execution already matched the canonical receipt; surfacing a tracer
		// error (e.g. callTracer/flatCallTracer on a non-VM TransferContract)
		// directly avoids a redundant full-prefix replay that will fail identically.
		return nil, true, gerr
	}
	return res, true, nil
}

func (b *TronBackend) TraceTransactionContext(ctx context.Context, hash tcommon.Hash, cfg *tracers.TraceConfig) (interface{}, error) {
	ctx, cancel, err := withTraceTimeout(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	_, block, txIndex, ok, err := b.lookupTransactionByHashStrict(hash)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("transaction %x not found", hash)
	}
	return b.traceResolvedTransactionContext(ctx, hash, block, txIndex, cfg)
}

func (b *TronBackend) TraceResolvedTransactionContext(ctx context.Context, hash tcommon.Hash, block *types.Block, txIndex int, cfg *tracers.TraceConfig) (interface{}, error) {
	ctx, cancel, err := withTraceTimeout(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if block == nil {
		return nil, fmt.Errorf("block not found")
	}
	txs := block.Transactions()
	if txIndex < 0 || txIndex >= len(txs) || txs[txIndex] == nil || types.CanonicalJavaTransactionHash(txs[txIndex]) != hash {
		return nil, fmt.Errorf("resolved transaction %x does not match block %d index %d", hash, block.Number(), txIndex)
	}
	return b.traceResolvedTransactionContext(ctx, hash, block, txIndex, cfg)
}

func (b *TronBackend) traceResolvedTransactionContext(ctx context.Context, hash tcommon.Hash, block *types.Block, txIndex int, cfg *tracers.TraceConfig) (interface{}, error) {
	blockNum := block.Number()
	if blockNum == 0 {
		return nil, fmt.Errorf("cannot trace a genesis-block transaction")
	}

	// Reproduce the tx's pre-state: open the parent block's post-state. When
	// txIndex > 0 and per-tx flat history + canonical receipt verification
	// succeed, jump directly to intra-block AsOf(txNum) instead of replaying
	// transactions 0..txIndex-1; otherwise fall back to full prefix replay.
	parentNum := blockNum - 1
	traceCtx := withExpectedBlockHashes(ctx, archiveExpectedBlockHashes{
		parentNum:      parentNum,
		parentHash:     block.ParentHash(),
		blockNum:       blockNum,
		blockHash:      block.Hash(),
		checkBlockHash: true,
	})
	session, err := b.archiveStateAt(parentNum, traceCtx)
	if err != nil {
		return nil, err
	}
	defer session.Close()
	parentBlock, err := session.blockHeaderByNumber(b, parentNum)
	if err != nil {
		return nil, fmt.Errorf("load parent block %d for transaction trace: %w", parentNum, err)
	}
	parentRoot, err := session.executionRoot(parentNum, parentBlock)
	if err != nil {
		return nil, err
	}
	canCacheParentDP := parentBlock != nil && session != nil && session.solidified > 0 &&
		parentNum < session.headNum && parentNum <= session.solidified &&
		(b.chain == nil || b.chain.enforceFinalityFence())
	var (
		parentState *state.StateDB
		parentDP    *state.DynamicProperties
	)
	loadParentDP := func() (*state.DynamicProperties, error) {
		if parentDP != nil {
			return parentDP, nil
		}
		if canCacheParentDP {
			if cached, hit := b.solidifiedFullDP.get(parentNum, parentBlock.Hash()); hit {
				dp := cached.Copy()
				dp.SetLatestSolidifiedBlockNum(int64(session.solidified))
				parentDP = dp
				return parentDP, nil
			}
		}
		if parentState == nil {
			var openErr error
			parentState, openErr = b.archiveExecutionStateInSession(parentRoot, parentNum, session.reader, parentNum, session)
			if openErr != nil {
				return nil, openErr
			}
		}
		loaded, dpErr := b.executionDynamicPropertiesStrictFromKV(session.kvReader(b), parentState, parentBlock)
		if dpErr != nil {
			return nil, dpErr
		}
		if canCacheParentDP && parentState.Error() == nil && (ctx == nil || ctx.Err() == nil) {
			b.solidifiedFullDP.put(parentNum, parentBlock.Hash(), loaded)
		}
		parentDP = loaded
		return parentDP, nil
	}
	if txIndex > 0 {
		res, handled, jumpErr := b.tryTraceTransactionAsOfTxNum(ctx, hash, block, txIndex, parentNum, parentRoot, loadParentDP, session, cfg)
		if jumpErr != nil {
			return nil, jumpErr
		}
		if handled {
			return res, nil
		}
	}
	statedbCopy := parentState
	if statedbCopy == nil {
		statedbCopy, err = b.archiveExecutionStateInSession(parentRoot, parentNum, session.reader, parentNum, session)
		if err != nil {
			return nil, err
		}
	}
	if session.reader != nil {
		stakeGuardVersion := forks.Version4822(b.chain.effectiveGenesisHash() == params.NileGenesisHash)
		if err := session.reader.PrefetchBlockTraceAt(parentNum, block, txIndex+1, []int32{27, 35, stakeGuardVersion, stakeGuardVersion + 1}); err != nil {
			return nil, err
		}
	}
	dp := parentDP
	if dp == nil && canCacheParentDP {
		if cached, hit := b.solidifiedFullDP.get(parentNum, parentBlock.Hash()); hit {
			dp = cached.Copy()
			dp.SetLatestSolidifiedBlockNum(int64(session.solidified))
		}
	}
	if dp == nil {
		dp, err = b.executionDynamicPropertiesStrictFromKV(session.kvReader(b), statedbCopy, parentBlock)
		if err != nil {
			return nil, fmt.Errorf("load transaction trace dynamic properties: %w", err)
		}
		if canCacheParentDP && statedbCopy.Error() == nil && (ctx == nil || ctx.Err() == nil) {
			b.solidifiedFullDP.put(parentNum, parentBlock.Hash(), dp)
		}
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	tracer, err := tracers.New(cfg)
	if err != nil {
		return nil, err
	}

	_, perr := ProcessBlockTracedContext(ctx, statedbCopy, dp, block, session.vmKV(b.chain),
		b.chain.ActiveWitnesses(), b.chain.GenesisTimestamp(), b.chain.Config().EnergyLimitForkBlockNum(),
		false, forks.NewVersionPassCache(), txIndex, tracer, b.chain.effectiveGenesisHash())

	if errors.Is(perr, vm.ErrTraceTimeout) {
		return nil, vm.ErrTraceTimeout
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	res, gerr := tracer.GetResult()
	if gerr != nil {
		// GetResult only fails when the target tx never executed (e.g. a replay
		// divergence aborted an earlier tx); surface the replay error then.
		if perr != nil {
			return nil, fmt.Errorf("trace replay aborted before target tx: %w", perr)
		}
		return nil, gerr
	}
	if perr != nil {
		// StructLogger.GetResult() never returns an error even if replay aborted
		// before the target tx entered TVM execution; surface perr unless the
		// target VM frame actually ran and captured its execution stream.
		if sl, ok := tracer.(*tracers.StructLogger); !ok || !sl.Captured() {
			return nil, fmt.Errorf("trace replay aborted before target tx: %w", perr)
		}
	}
	return res, nil
}

// TraceBlock re-executes a historical block from its parent post-state once,
// installing one tracer per transaction. Unlike TraceTransaction, it does not
// need the tx-hash lookup index after the caller has resolved the block.
func (b *TronBackend) TraceBlock(block *types.Block, cfg *tracers.TraceConfig) ([]jsonrpc.BlockTraceResult, error) {
	return b.TraceBlockContext(context.Background(), block, cfg)
}

func (b *TronBackend) TraceBlockContext(ctx context.Context, block *types.Block, cfg *tracers.TraceConfig) ([]jsonrpc.BlockTraceResult, error) {
	ctx, cancel, err := withTraceTimeout(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if block == nil {
		return nil, fmt.Errorf("block not found")
	}
	txs := block.Transactions()
	if len(txs) == 0 {
		return []jsonrpc.BlockTraceResult{}, nil
	}
	if block.Number() == 0 {
		return nil, fmt.Errorf("cannot trace genesis-block transactions")
	}

	txTracers := make([]tracers.Tracer, len(txs))
	for i, tx := range txs {
		if tx == nil {
			return nil, fmt.Errorf("block %d contains nil transaction %d", block.Number(), i)
		}
		tracer, err := tracers.New(cfg)
		if err != nil {
			return nil, err
		}
		txTracers[i] = tracer
	}

	parentNum := block.Number() - 1
	traceCtx := withExpectedBlockHashes(ctx, archiveExpectedBlockHashes{
		parentNum:  parentNum,
		parentHash: block.ParentHash(),
	})
	session, err := b.archiveStateAt(parentNum, traceCtx)
	if err != nil {
		return nil, err
	}
	defer session.Close()
	parentBlock, err := session.blockHeaderByNumber(b, parentNum)
	if err != nil {
		return nil, fmt.Errorf("load parent block %d for block trace: %w", parentNum, err)
	}
	parentRoot, err := session.executionRoot(parentNum, parentBlock)
	if err != nil {
		return nil, err
	}
	statedbCopy, err := b.archiveExecutionStateInSession(parentRoot, parentNum, session.reader, parentNum, session)
	if err != nil {
		return nil, err
	}
	if session.reader != nil {
		stakeGuardVersion := forks.Version4822(b.chain.effectiveGenesisHash() == params.NileGenesisHash)
		if err := session.reader.PrefetchBlockTraceAt(parentNum, block, len(txs), []int32{27, 35, stakeGuardVersion, stakeGuardVersion + 1}); err != nil {
			return nil, err
		}
	}
	canCacheParentDP := parentBlock != nil && session != nil && session.solidified > 0 &&
		parentNum < session.headNum && parentNum <= session.solidified &&
		(b.chain == nil || b.chain.enforceFinalityFence())
	var dp *state.DynamicProperties
	if canCacheParentDP {
		if cached, hit := b.solidifiedFullDP.get(parentNum, parentBlock.Hash()); hit {
			dp = cached.Copy()
			dp.SetLatestSolidifiedBlockNum(int64(session.solidified))
		}
	}
	if dp == nil {
		dp, err = b.executionDynamicPropertiesStrictFromKV(session.kvReader(b), statedbCopy, parentBlock)
		if err != nil {
			return nil, fmt.Errorf("load block trace dynamic properties: %w", err)
		}
		if canCacheParentDP && statedbCopy.Error() == nil && (ctx == nil || ctx.Err() == nil) {
			b.solidifiedFullDP.put(parentNum, parentBlock.Hash(), dp)
		}
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	selected := make([]bool, len(txs))
	_, replayErr := processBlockTracedEachContext(ctx, statedbCopy, dp, block, session.vmKV(b.chain),
		b.chain.ActiveWitnesses(), b.chain.GenesisTimestamp(), b.chain.Config().EnergyLimitForkBlockNum(),
		false, forks.NewVersionPassCache(), func(index int, tx *types.Transaction) vm.Tracer {
			if index >= 0 && index < len(selected) {
				selected[index] = true
				return txTracers[index]
			}
			return nil
		}, b.chain.effectiveGenesisHash())
	if errors.Is(replayErr, vm.ErrTraceTimeout) {
		return nil, vm.ErrTraceTimeout
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	results := make([]jsonrpc.BlockTraceResult, 0, len(txs))
	for i, tx := range txs {
		hash := types.CanonicalJavaTransactionHash(tx)
		item := jsonrpc.BlockTraceResult{TxHash: "0x" + hash.Hex()}
		if replayErr != nil && !selected[i] {
			item.Error = fmt.Sprintf("trace replay aborted before tx %d: %v", i, replayErr)
			results = append(results, item)
			continue
		}
		result, err := txTracers[i].GetResult()
		if err != nil {
			item.Error = err.Error()
			if replayErr != nil {
				item.Error = fmt.Sprintf("trace replay tx %d: %v", i, replayErr)
			}
		} else if replayErr != nil && (i+1 == len(txs) || !selected[i+1]) {
			if sl, ok := txTracers[i].(*tracers.StructLogger); ok && !sl.Captured() {
				item.Error = fmt.Sprintf("trace replay tx %d: %v", i, replayErr)
			} else {
				item.Result = result
			}
		} else {
			item.Result = result
		}
		results = append(results, item)
	}
	return results, nil
}

func findTransactionInCanonicalBlock(block *types.Block, txHash tcommon.Hash) (*types.Transaction, int, bool) {
	if block == nil {
		return nil, -1, false
	}
	for i, tx := range block.Transactions() {
		if tx != nil && types.CanonicalJavaTransactionHash(tx) == txHash {
			return types.NormalizeJavaTransaction(tx), i, true
		}
	}
	return nil, -1, false
}

func canonicalTxHashesForBlock(txs []*types.Transaction) []tcommon.Hash {
	hashes := make([]tcommon.Hash, len(txs))
	for i, tx := range txs {
		if tx != nil {
			hashes[i] = types.CanonicalJavaTransactionHash(tx)
		}
	}
	return hashes
}

func populateCanonicalTransactionInfoIDs(blockNum uint64, txs []*types.Transaction, infos []*corepb.TransactionInfo, op string) error {
	hashes := canonicalTxHashesForBlock(txs)
	if err := rawdb.ValidateTransactionInfosForHashes(blockNum, hashes, infos, op); err != nil {
		return err
	}
	for i, info := range infos {
		if info != nil && len(info.Id) == 0 {
			info.Id = append([]byte(nil), hashes[i][:]...)
		}
	}
	return nil
}

var (
	errIndexedBlockMissing   = errors.New("canonical block body missing for indexed transaction")
	errPendingReceiptChanged = errors.New("indexed transaction receipt inconsistent with canonical block")
	errPendingBlockChanged   = errors.New("indexed transaction block no longer canonical")
)

// lookupPendingTransaction resolves a recently executed canonical transaction
// whose durable StageTxLookup row is still in flight or deferred. It validates
// both the current head height and canonical block membership so an orphaned
// or not-yet-published transaction is never served.
func (b *TronBackend) lookupPendingTransaction(txHash tcommon.Hash) (*types.Transaction, *types.Block, int, bool, error) {
	if b.beforePendingTxLookupHook != nil {
		b.beforePendingTxLookupHook()
	}
	for attempt := 0; attempt < 2; attempt++ {
		gen := b.chain.txIndexGeneration()
		head := b.chain.ArchiveReadableHead()
		if head == nil {
			return nil, nil, 0, false, nil
		}
		lowest := b.chain.LowestBlockNum()
		verifyCanonicalCandidate := func(block *types.Block) (bool, error) {
			if block == nil {
				return false, nil
			}
			canonNum, hasNum, err := rawdb.ReadBlockNumberStrict(b.chain.chaindb, block.Hash())
			if err != nil {
				return false, err
			}
			if !hasNum || canonNum != block.Number() {
				return false, errPendingBlockChanged
			}
			curHead := b.chain.ArchiveReadableHead()
			if curHead == nil || block.Number() > curHead.Number() {
				return false, nil
			}
			return true, nil
		}

		if idx := b.chain.loadUnfrozenTxIndex(); idx != nil {
			var stackBuf [4]UnfrozenTxLocation
			cands := idx.LookupCandidates(txHash, 0, head.Number(), stackBuf[:0])
			for _, loc := range cands {
				if loc.BlockNum > head.Number() || (loc.BlockNum > 0 && loc.BlockNum < lowest) {
					continue
				}
				block, hasBlock, err := rawdb.ReadBlockStrict(b.chain.chaindb, loc.BlockNum)
				if err != nil {
					return nil, nil, 0, false, err
				}
				if !hasBlock || block == nil {
					if b.chain.txIndexGeneration() != gen {
						break
					}
					return nil, nil, 0, false, fmt.Errorf("%w at height %d", errIndexedBlockMissing, loc.BlockNum)
				}
				var (
					matchedTx  *types.Transaction
					matchedIdx int
					foundTx    bool
				)
				txs := block.Transactions()
				if int(loc.TxIndex) < len(txs) {
					if cand := txs[loc.TxIndex]; cand != nil && types.CanonicalJavaTransactionHash(cand) == txHash {
						matchedTx, matchedIdx, foundTx = types.NormalizeJavaTransaction(cand), int(loc.TxIndex), true
					}
				}
				if !foundTx {
					matchedTx, matchedIdx, foundTx = findTransactionInCanonicalBlock(block, txHash)
				}
				if !foundTx {
					continue
				}
				canonOK, err := verifyCanonicalCandidate(block)
				if err != nil {
					return nil, nil, 0, false, err
				}
				if !canonOK {
					continue
				}
				if b.chain.txIndexGeneration() != gen {
					break
				}
				return matchedTx, block, matchedIdx, true, nil
			}
			if b.chain.txIndexGeneration() != gen {
				continue
			}
			return nil, nil, 0, false, nil
		}

		blockNum, ok := b.chain.pendingTxIndex.Lookup(txHash)
		if !ok {
			if b.chain.txIndexGeneration() != gen {
				continue
			}
			return nil, nil, 0, false, nil
		}
		if blockNum > head.Number() || (blockNum > 0 && blockNum < lowest) {
			if b.chain.txIndexGeneration() != gen {
				continue
			}
			return nil, nil, 0, false, nil
		}
		block, hasBlock, err := rawdb.ReadBlockStrict(b.chain.chaindb, blockNum)
		if err != nil {
			return nil, nil, 0, false, err
		}
		if !hasBlock || block == nil {
			if b.chain.txIndexGeneration() != gen {
				continue
			}
			return nil, nil, 0, false, fmt.Errorf("%w at height %d", errIndexedBlockMissing, blockNum)
		}
		tx, txIndex, found := findTransactionInCanonicalBlock(block, txHash)
		if !found {
			return nil, nil, 0, false, nil
		}
		canonOK, err := verifyCanonicalCandidate(block)
		if err != nil {
			return nil, nil, 0, false, err
		}
		if !canonOK {
			if b.chain.txIndexGeneration() != gen {
				continue
			}
			return nil, nil, 0, false, nil
		}
		if b.chain.txIndexGeneration() != gen {
			continue
		}
		return tx, block, txIndex, true, nil
	}
	return nil, nil, 0, false, nil
}

func (b *TronBackend) lookupPendingTransactionReceiptData(txHash tcommon.Hash) (*corepb.TransactionInfo, *corepb.Transaction, *types.Block, int, []*corepb.TransactionInfo, bool, error) {
	tx, block, txIndex, found, err := b.lookupPendingTransaction(txHash)
	if err != nil || !found {
		return nil, nil, nil, 0, nil, false, err
	}
	blockNum := block.Number()
	infos, hasInfos, err := rawdb.ReadTransactionInfosByBlockStrict(b.chain.chaindb, blockNum)
	if err == nil && !hasInfos {
		err = fmt.Errorf("%w: missing receipts for block %d", errPendingReceiptChanged, blockNum)
	}
	if err != nil {
		return nil, nil, nil, 0, nil, false, err
	}
	// Re-read the canonical header after the independent receipt lookup.
	if hash, ok, err := rawdb.ReadBlockHashByNumberStrict(b.chain.chaindb, blockNum); err != nil {
		return nil, nil, nil, 0, nil, false, err
	} else if !ok {
		return nil, nil, nil, 0, nil, false, fmt.Errorf("%w at height %d", errIndexedBlockMissing, blockNum)
	} else if hash != block.Hash() && hash != types.CanonicalJavaBlockHash(block) {
		return nil, nil, nil, 0, nil, false, fmt.Errorf("%w at block %d", errPendingReceiptChanged, blockNum)
	}
	if head := b.chain.ArchiveReadableHead(); head == nil || blockNum > head.Number() {
		return nil, nil, nil, 0, nil, false, fmt.Errorf("%w at block %d", errPendingReceiptChanged, blockNum)
	}
	if err := populateCanonicalTransactionInfoIDs(blockNum, block.Transactions(), infos, "read pending transaction info"); err != nil {
		return nil, nil, nil, 0, nil, false, fmt.Errorf("%w: %w", errPendingReceiptChanged, err)
	}
	if txIndex < 0 || txIndex >= len(infos) || infos[txIndex] == nil {
		return nil, nil, nil, 0, nil, false, fmt.Errorf("%w at block %d", errPendingReceiptChanged, blockNum)
	}
	return infos[txIndex], tx.Proto(), block, txIndex, infos, true, nil
}

func isRawDBTxByHashIdentityMismatchError(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), "transaction not found in block ")
}

func isRawDBTxReceiptIdentityMismatchError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "is not in the readable block body") ||
		strings.Contains(msg, "does not match canonical tx ")
}

// parseRawDBColdTxPositionMismatchError parses rawdb's strict cold transaction-position
// mismatch diagnostic ("rawdb: cold transaction index position block <N> tx <I> does not match transaction <hex>").
// It returns (blockNum, txIndex, true) only when err matches that exact format for txHash.
func parseRawDBColdTxPositionMismatchError(err error, txHash tcommon.Hash) (uint64, int, bool) {
	if err == nil {
		return 0, 0, false
	}
	const (
		prefix   = "rawdb: cold transaction index position block "
		txSep    = " tx "
		matchSep = " does not match transaction "
	)
	msg := err.Error()
	if !strings.HasPrefix(msg, prefix) {
		return 0, 0, false
	}
	rest := msg[len(prefix):]
	txPos := strings.Index(rest, txSep)
	if txPos <= 0 {
		return 0, 0, false
	}
	blkNum, errNum := strconv.ParseUint(rest[:txPos], 10, 64)
	if errNum != nil {
		return 0, 0, false
	}
	rest = rest[txPos+len(txSep):]
	matchPos := strings.Index(rest, matchSep)
	if matchPos <= 0 {
		return 0, 0, false
	}
	txIdxU64, errIdx := strconv.ParseUint(rest[:matchPos], 10, 31)
	if errIdx != nil {
		return 0, 0, false
	}
	if rest[matchPos+len(matchSep):] != txHash.Hex() {
		return 0, 0, false
	}
	return blkNum, int(txIdxU64), true
}

func blockContainsOrdinaryTxHashAlias(block *types.Block, txHash tcommon.Hash) bool {
	if block == nil {
		return false
	}
	for _, cand := range block.Transactions() {
		if cand != nil && cand.Hash() == txHash && types.CanonicalJavaTransactionHash(cand) != txHash {
			return true
		}
	}
	return false
}

func (b *TronBackend) isDurableTxBlockVisible(blockNum uint64, block *types.Block) (bool, error) {
	if blockNum > 0 && blockNum < b.chain.LowestBlockNum() {
		return false, nil
	}
	if head := b.chain.ArchiveReadableHead(); head != nil && blockNum > head.Number() {
		return false, nil
	}
	if block != nil && b.chain.loadUnfrozenTxIndex() == nil {
		if canonHash, hasCanon, err := rawdb.ReadBlockHashByNumberStrict(b.chain.chaindb, blockNum); err != nil {
			return false, err
		} else if hasCanon && canonHash != block.Hash() && canonHash != types.CanonicalJavaBlockHash(block) {
			return false, nil
		}
	}
	return true, nil
}

func (b *TronBackend) readDurableTransactionByHashStrict(txHash tcommon.Hash) (*corepb.Transaction, *types.Block, int, bool, error) {
	tx, block, idx, ok, err := rawdb.ReadTransactionByHashStrict(b.chain.chaindb, txHash[:])
	if err == nil && ok {
		if vis, vErr := b.isDurableTxBlockVisible(block.Number(), block); vErr != nil || !vis {
			return nil, nil, 0, false, vErr
		}
		// Verify canonical Java identity on successful durable lookups so an
		// ordinary-hash index alias (e.g. 81cf...) never serves a normalized tx
		// whose canonical Java hash differs (P2-R22-02).
		if types.CanonicalJavaTransactionHash(types.NewTransactionFromPB(tx)) != txHash {
			return nil, nil, 0, false, nil
		}
		return types.NormalizeJavaTransactionProtoCopy(tx), block, idx, true, nil
	}
	if err == nil {
		return nil, nil, 0, false, nil
	}
	// Only attempt canonical Java identity recovery when rawdb specifically rejected
	// ordinary tx.Hash() membership inside a readable block; never mask storage,
	// decode, or missing-body errors (P2-R22-03).
	if !isRawDBTxByHashIdentityMismatchError(err) {
		return nil, nil, 0, false, err
	}
	blockNum, hasIdx, idxErr := rawdb.ReadTransactionIndexStrict(b.chain.chaindb, txHash[:])
	if idxErr != nil {
		return nil, nil, 0, false, idxErr
	}
	if !hasIdx {
		return nil, nil, 0, false, err
	}
	idxBlock, hasBlock, blkErr := rawdb.ReadBlockStrict(b.chain.chaindb, blockNum)
	if blkErr != nil {
		return nil, nil, 0, false, blkErr
	}
	if !hasBlock {
		return nil, nil, 0, false, err
	}
	if vis, vErr := b.isDurableTxBlockVisible(blockNum, idxBlock); vErr != nil || !vis {
		return nil, nil, 0, false, vErr
	}
	if normTx, txIdx, found := findTransactionInCanonicalBlock(idxBlock, txHash); found {
		return normTx.Proto(), idxBlock, txIdx, true, nil
	}
	if blockContainsOrdinaryTxHashAlias(idxBlock, txHash) {
		return nil, nil, 0, false, nil
	}
	return nil, nil, 0, false, err
}

func (b *TronBackend) readDurableTransactionReceiptDataStrict(txHash tcommon.Hash) (*corepb.TransactionInfo, *corepb.Transaction, *types.Block, int, []*corepb.TransactionInfo, bool, error) {
	info, tx, block, idx, blockInfos, ok, err := rawdb.ReadTransactionReceiptDataStrict(b.chain.chaindb, txHash[:])
	if err == nil && ok {
		if block != nil {
			if vis, vErr := b.isDurableTxBlockVisible(block.Number(), block); vErr != nil || !vis {
				return nil, nil, nil, 0, nil, false, vErr
			}
		} else if info != nil && info.BlockNumber > 0 {
			if vis, vErr := b.isDurableTxBlockVisible(uint64(info.BlockNumber), nil); vErr != nil || !vis {
				return nil, nil, nil, 0, nil, false, vErr
			}
		}
		if tx != nil {
			// Verify canonical Java identity on successful durable lookups in zero extra DB reads.
			if types.CanonicalJavaTransactionHash(types.NewTransactionFromPB(tx)) != txHash {
				return nil, nil, nil, 0, nil, false, nil
			}
			return info, types.NormalizeJavaTransactionProtoCopy(tx), block, idx, blockInfos, true, nil
		}
		// Legacy or cold receipt-only hit without a loaded tx: consult the strict
		// transaction index first so omitted receipt BlockNumber == 0 still verifies
		// the indexed containing block rather than genesis, and reject inconsistent
		// nonzero receipt heights while preserving genuine receipt-only records when
		// no authoritative block body aliases txHash (P2-R23-01).
		idxBlockNum, hasIdx, idxErr := rawdb.ReadTransactionIndexStrict(b.chain.chaindb, txHash[:])
		if idxErr != nil {
			return nil, nil, nil, 0, nil, false, idxErr
		}
		if hasIdx {
			if visible, err := b.isDurableTxBlockVisible(idxBlockNum, nil); err != nil || !visible {
				return nil, nil, nil, 0, nil, false, err
			}
			if info != nil && (info.BlockNumber < 0 || (info.BlockNumber > 0 && uint64(info.BlockNumber) != idxBlockNum)) {
				return nil, nil, nil, 0, nil, false, fmt.Errorf("rawdb: transaction info block number %d does not match indexed block %d", info.BlockNumber, idxBlockNum)
			}
			blk, hasBlk, blkErr := rawdb.ReadBlockStrict(b.chain.chaindb, idxBlockNum)
			if blkErr != nil {
				return nil, nil, nil, 0, nil, false, blkErr
			}
			if hasBlk && blockContainsOrdinaryTxHashAlias(blk, txHash) {
				return nil, nil, nil, 0, nil, false, nil
			}
			return info, nil, nil, 0, nil, true, nil
		}
		if info != nil && info.BlockNumber < 0 {
			return nil, nil, nil, 0, nil, false, fmt.Errorf("negative transaction info block number %d", info.BlockNumber)
		}
		if info != nil {
			blk, hasBlk, blkErr := rawdb.ReadBlockStrict(b.chain.chaindb, uint64(info.BlockNumber))
			if blkErr != nil {
				return nil, nil, nil, 0, nil, false, blkErr
			}
			if hasBlk && blockContainsOrdinaryTxHashAlias(blk, txHash) {
				return nil, nil, nil, 0, nil, false, nil
			}
		}
		return info, nil, nil, 0, nil, true, nil
	}
	if err == nil {
		return nil, nil, nil, 0, nil, false, nil
	}
	coldPosBlockNum, coldPosTxIdx, isColdPosMismatch := parseRawDBColdTxPositionMismatchError(err, txHash)
	if !isColdPosMismatch && !isRawDBTxReceiptIdentityMismatchError(err) {
		return nil, nil, nil, 0, nil, false, err
	}
	blockNum, hasIdx, idxErr := rawdb.ReadTransactionIndexStrict(b.chain.chaindb, txHash[:])
	if idxErr != nil {
		return nil, nil, nil, 0, nil, false, idxErr
	}
	if !hasIdx {
		return nil, nil, nil, 0, nil, false, err
	}
	if isColdPosMismatch && blockNum != coldPosBlockNum {
		return nil, nil, nil, 0, nil, false, err
	}
	idxBlock, hasBlock, blkErr := rawdb.ReadBlockStrict(b.chain.chaindb, blockNum)
	if blkErr != nil {
		return nil, nil, nil, 0, nil, false, blkErr
	}
	if !hasBlock {
		return nil, nil, nil, 0, nil, false, err
	}
	if vis, vErr := b.isDurableTxBlockVisible(blockNum, idxBlock); vErr != nil || !vis {
		return nil, nil, nil, 0, nil, false, vErr
	}
	if isColdPosMismatch {
		// P2-R23-03: Preserve rawdb's strict cold-position check unless the EXACT
		// recorded slot (coldPosBlockNum, coldPosTxIdx) holds a non-canonical tx whose
		// canonical Java hash equals txHash while its ordinary Go hash differs.
		txs := idxBlock.Transactions()
		if coldPosTxIdx < 0 || coldPosTxIdx >= len(txs) {
			return nil, nil, nil, 0, nil, false, err
		}
		cand := txs[coldPosTxIdx]
		if cand == nil || types.CanonicalJavaTransactionHash(cand) != txHash || cand.Hash() == txHash {
			return nil, nil, nil, 0, nil, false, err
		}
		infos, hasInfos, infoErr := rawdb.ReadTransactionInfosByBlockStrict(b.chain.chaindb, blockNum)
		if infoErr != nil {
			return nil, nil, nil, 0, nil, false, infoErr
		}
		if !hasInfos {
			return nil, nil, nil, 0, nil, false, err
		}
		if valErr := populateCanonicalTransactionInfoIDs(blockNum, txs, infos, "read transaction info"); valErr != nil {
			return nil, nil, nil, 0, nil, false, valErr
		}
		if coldPosTxIdx < len(infos) && infos[coldPosTxIdx] != nil {
			return infos[coldPosTxIdx], types.NormalizeJavaTransaction(cand).Proto(), idxBlock, coldPosTxIdx, infos, true, nil
		}
		return nil, nil, nil, 0, nil, false, err
	}

	// P2-R23-02: Validate per-block receipts under canonical Java hashes BEFORE
	// converting an identity-mismatch error into an ordinary-alias clean miss so
	// unrelated/corrupt receipt IDs (e.g. 0xee...) are never suppressed.
	infos, hasInfos, infoErr := rawdb.ReadTransactionInfosByBlockStrict(b.chain.chaindb, blockNum)
	if infoErr != nil {
		return nil, nil, nil, 0, nil, false, infoErr
	}
	if !hasInfos {
		return nil, nil, nil, 0, nil, false, err
	}
	if valErr := populateCanonicalTransactionInfoIDs(blockNum, idxBlock.Transactions(), infos, "read transaction info"); valErr != nil {
		return nil, nil, nil, 0, nil, false, valErr
	}
	normTx, txIdx, found := findTransactionInCanonicalBlock(idxBlock, txHash)
	if !found {
		if blockContainsOrdinaryTxHashAlias(idxBlock, txHash) {
			return nil, nil, nil, 0, nil, false, nil
		}
		return nil, nil, nil, 0, nil, false, err
	}
	if txIdx >= 0 && txIdx < len(infos) && infos[txIdx] != nil {
		return infos[txIdx], normTx.Proto(), idxBlock, txIdx, infos, true, nil
	}
	return nil, nil, nil, 0, nil, false, err
}

// Retry the entire durable -> unfrozen lookup on promotion or reorg,
// including errors observed while the block and receipt rows were changing.
// A missing indexed body or mismatched pending receipt gets one fresh probe
// even if publication of the new generation has not yet been observed.
type transactionLookup struct {
	tx    *corepb.Transaction
	block *types.Block
	index int
	info  *corepb.TransactionInfo
	infos []*corepb.TransactionInfo
	found bool
}

func (b *TronBackend) lookupTransaction(hash tcommon.Hash, receipt bool) (transactionLookup, error) {
	retried := false
	for {
		seq, gen := b.stableHeadSeq(), b.chain.txIndexGeneration()
		var r transactionLookup
		var err error
		if receipt {
			r.info, r.tx, r.block, r.index, r.infos, r.found, err = b.readDurableTransactionReceiptDataStrict(hash)
			if err == nil && !r.found {
				r.info, r.tx, r.block, r.index, r.infos, r.found, err = b.lookupPendingTransactionReceiptData(hash)
			}
		} else {
			r.tx, r.block, r.index, r.found, err = b.readDurableTransactionByHashStrict(hash)
			if err == nil && !r.found {
				var pending *types.Transaction
				pending, r.block, r.index, r.found, err = b.lookupPendingTransaction(hash)
				if r.found {
					r.tx = pending.Proto()
				}
			}
		}
		if r.found && r.info != nil && r.info.BlockNumber > 0 {
			if head := b.chain.ArchiveReadableHead(); head != nil && uint64(r.info.BlockNumber) > head.Number() {
				r = transactionLookup{}
			}
		}
		if gen != b.chain.txIndexGeneration() || seq != b.chain.HeadStateSeq() {
			retried = false
			continue
		}
		orphan := errors.Is(err, errPendingBlockChanged)
		if !retried && (orphan || errors.Is(err, errPendingReceiptChanged) || errors.Is(err, errIndexedBlockMissing)) {
			retried = true
			runtime.Gosched()
			continue
		}
		if orphan {
			return transactionLookup{}, nil
		}
		if err != nil {
			return transactionLookup{}, err
		}
		return r, nil
	}
}

func (b *TronBackend) lookupTransactionByHashStrict(txHash tcommon.Hash) (*corepb.Transaction, *types.Block, int, bool, error) {
	r, err := b.lookupTransaction(txHash, false)
	return r.tx, r.block, r.index, r.found, err
}

func (b *TronBackend) lookupTransactionInfoStrict(txHash tcommon.Hash) (*corepb.TransactionInfo, bool, error) {
	r, err := b.lookupTransaction(txHash, true)
	return r.info, r.found, err
}

func (b *TronBackend) GetTransactionByID(txHash tcommon.Hash) (*corepb.Transaction, error) {
	tx, _, ok, err := b.indexedTransactionByID(txHash)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("transaction not found")
	}
	return tx, nil
}

func (b *TronBackend) GetTransactionBlockNumByID(txHash tcommon.Hash) (uint64, bool, error) {
	_, num, found, err := b.indexedTransactionByID(txHash)
	return num, found, err
}

func (b *TronBackend) indexedTransactionByID(txHash tcommon.Hash) (*corepb.Transaction, uint64, bool, error) {
	tx, block, _, ok, err := b.lookupTransactionByHashStrict(txHash)
	if err != nil || !ok {
		return nil, 0, ok, err
	}
	return tx, block.Number(), true, nil
}

func (b *TronBackend) GetTransactionInfoByID(txHash tcommon.Hash) (*corepb.TransactionInfo, error) {
	info, ok, err := b.lookupTransactionInfoStrict(txHash)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("transaction info not found")
	}
	return info, nil
}

// GetSolidifiedTransactionByID returns the transaction only when its canonical
// block number is <= maxBlock within a single generation-stabilized lookup.
func (b *TronBackend) GetSolidifiedTransactionByID(txHash tcommon.Hash, maxBlock uint64) (*corepb.Transaction, error) {
	tx, num, ok, err := b.indexedTransactionByID(txHash)
	if err != nil || !ok || num > maxBlock {
		return nil, err
	}
	return tx, nil
}

// GetSolidifiedTransactionInfoByID returns the transaction receipt only when
// its canonical block number is <= maxBlock within a single lookup.
func (b *TronBackend) GetSolidifiedTransactionInfoByID(txHash tcommon.Hash, maxBlock uint64) (*corepb.TransactionInfo, error) {
	r, err := b.lookupTransaction(txHash, true)
	if err != nil || !r.found || r.info == nil {
		return nil, err
	}
	blockNum := uint64(0)
	if r.block != nil {
		blockNum = r.block.Number()
	} else if r.info.BlockNumber > 0 {
		blockNum = uint64(r.info.BlockNumber)
	}
	if blockNum > maxBlock {
		return nil, nil
	}
	return r.info, nil
}

// GenesisTimestamp returns the genesis block timestamp in milliseconds.
func (b *TronBackend) GenesisTimestamp() int64 {
	if b == nil || b.chain == nil {
		return 0
	}
	return b.chain.GenesisTimestamp()
}

func (b *TronBackend) GetTransactionInfoByBlockNum(blockNum uint64) ([]*corepb.TransactionInfo, error) {
	return readStableHead(b, func() ([]*corepb.TransactionInfo, error) { return b.readTransactionInfoByBlockNum(blockNum) })
}

func (b *TronBackend) readTransactionInfoByBlockNum(blockNum uint64) ([]*corepb.TransactionInfo, error) {
	if head := b.chain.ArchiveReadableHead(); head != nil && blockNum > head.Number() {
		return nil, nil
	}
	if err := b.checkBlockNumberNotExpired(blockNum); err != nil {
		return nil, err
	}
	block, hasBlock, err := rawdb.ReadBlockStrict(b.chain.chaindb, blockNum)
	if err != nil {
		return nil, err
	}
	if !hasBlock {
		return nil, nil
	}
	infos, hasInfos, err := rawdb.ReadTransactionInfosByBlockStrict(b.chain.chaindb, blockNum)
	if err != nil {
		return nil, err
	}
	if hasInfos {
		if err := populateCanonicalTransactionInfoIDs(blockNum, block.Transactions(), infos, "transaction info block query"); err != nil {
			return nil, err
		}
	}
	return infos, nil
}

func (b *TronBackend) GetBlockByHash(hash tcommon.Hash) (*types.Block, error) {
	return readStableHead(b, func() (*types.Block, error) { return b.readBlockByHash(hash) })
}

func (b *TronBackend) readBlockByHash(hash tcommon.Hash) (*types.Block, error) {
	// Try direct hash lookup first
	num, ok, err := rawdb.ReadBlockNumberStrict(b.chain.chaindb, hash)
	if err != nil {
		return nil, err
	}
	if ok {
		if err := b.checkBlockNumberNotExpired(num); err != nil {
			return nil, err
		}
		if head := b.chain.ArchiveReadableHead(); head != nil && num > head.Number() {
			return nil, &notFoundError{msg: "block not found"}
		}
		block, hasBlock, err := rawdb.ReadBlockStrict(b.chain.chaindb, num)
		if err != nil {
			return nil, err
		}
		if !hasBlock {
			return nil, fmt.Errorf("block body missing for indexed block %d hash %x", num, hash)
		}
		if types.CanonicalJavaBlockHash(block) != hash {
			return nil, &notFoundError{msg: "block not found"}
		}
		return block, nil
	}
	// The input may be a blockID (first 8 bytes = block number, rest = hash[8:]).
	// Extract the block number and look up by number, then verify the ID matches.
	blockIDNum := binary.BigEndian.Uint64(hash[:8])
	if blockIDNum > 0 {
		block, err := b.GetBlockByNumber(blockIDNum)
		if err != nil {
			if !isNotFoundError(err) {
				return nil, err
			}
			return nil, &notFoundError{msg: "block not found"}
		}
		if types.CanonicalJavaBlockHash(block) == hash {
			return block, nil
		}
	}
	return nil, &notFoundError{msg: "block not found"}
}

func (b *TronBackend) GetBlocksByRange(start, end uint64) ([]*types.Block, error) {
	return readStableHead(b, func() ([]*types.Block, error) { return b.readBlocksByRange(start, end) })
}

func (b *TronBackend) readBlocksByRange(start, end uint64) ([]*types.Block, error) {
	if end <= start {
		return nil, fmt.Errorf("invalid range")
	}
	if end-start > 100 {
		end = start + 100
	}
	var headLimit uint64
	if head := b.chain.ArchiveReadableHead(); head != nil {
		headLimit = head.Number() + 1
	}
	if start >= headLimit {
		return nil, nil
	}
	if end > headLimit {
		end = headLimit
	}
	if err := b.checkBlockRangeNotExpired(start, end-1); err != nil {
		return nil, err
	}
	var blocks []*types.Block
	for i := start; i < end; i++ {
		block, ok, err := rawdb.ReadBlockStrict(b.chain.chaindb, i)
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		blocks = append(blocks, block)
	}
	return blocks, nil
}

func (b *TronBackend) BuildTransferTransaction(owner, to tcommon.Address, amount int64) (*corepb.Transaction, error) {
	tc := &contractpb.TransferContract{
		OwnerAddress: owner[:],
		ToAddress:    to[:],
		Amount:       amount,
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_TransferContract, tc, 0)
}

func parseContractABIJSON(abiJSON string) (*contractpb.SmartContract_ABI, error) {
	trimmed := strings.TrimSpace(abiJSON)
	if trimmed == "" {
		return &contractpb.SmartContract_ABI{}, nil
	}
	type jsonParam struct {
		Indexed bool   `json:"indexed"`
		Name    string `json:"name"`
		Type    string `json:"type"`
	}
	type jsonEntry struct {
		Anonymous       bool        `json:"anonymous"`
		Constant        bool        `json:"constant"`
		Name            string      `json:"name"`
		Inputs          []jsonParam `json:"inputs"`
		Outputs         []jsonParam `json:"outputs"`
		Type            string      `json:"type"`
		Payable         bool        `json:"payable"`
		StateMutability string      `json:"stateMutability"`
	}
	var rawEntries []jsonEntry
	if strings.HasPrefix(trimmed, "[") {
		if err := json.Unmarshal([]byte(trimmed), &rawEntries); err != nil {
			return nil, fmt.Errorf("parse contract abi json: %w", err)
		}
	} else {
		var wrapped struct {
			Entrys []jsonEntry `json:"entrys"`
		}
		if err := json.Unmarshal([]byte(trimmed), &wrapped); err != nil {
			return nil, fmt.Errorf("parse contract abi json: %w", err)
		}
		rawEntries = wrapped.Entrys
	}
	parseEntryType := func(s string) contractpb.SmartContract_ABI_Entry_EntryType {
		switch strings.ToLower(strings.TrimSpace(s)) {
		case "constructor":
			return contractpb.SmartContract_ABI_Entry_Constructor
		case "function":
			return contractpb.SmartContract_ABI_Entry_Function
		case "event":
			return contractpb.SmartContract_ABI_Entry_Event
		case "fallback":
			return contractpb.SmartContract_ABI_Entry_Fallback
		case "receive":
			return contractpb.SmartContract_ABI_Entry_Receive
		case "error":
			return contractpb.SmartContract_ABI_Entry_Error
		default:
			return contractpb.SmartContract_ABI_Entry_UnknownEntryType
		}
	}
	parseMutability := func(s string) contractpb.SmartContract_ABI_Entry_StateMutabilityType {
		switch strings.ToLower(strings.TrimSpace(s)) {
		case "pure":
			return contractpb.SmartContract_ABI_Entry_Pure
		case "view":
			return contractpb.SmartContract_ABI_Entry_View
		case "nonpayable":
			return contractpb.SmartContract_ABI_Entry_Nonpayable
		case "payable":
			return contractpb.SmartContract_ABI_Entry_Payable
		default:
			return contractpb.SmartContract_ABI_Entry_UnknownMutabilityType
		}
	}
	convertParams := func(ps []jsonParam) []*contractpb.SmartContract_ABI_Entry_Param {
		if len(ps) == 0 {
			return nil
		}
		out := make([]*contractpb.SmartContract_ABI_Entry_Param, len(ps))
		for i, p := range ps {
			out[i] = &contractpb.SmartContract_ABI_Entry_Param{
				Indexed: p.Indexed,
				Name:    p.Name,
				Type:    p.Type,
			}
		}
		return out
	}
	entries := make([]*contractpb.SmartContract_ABI_Entry, len(rawEntries))
	for i, e := range rawEntries {
		entries[i] = &contractpb.SmartContract_ABI_Entry{
			Anonymous:       e.Anonymous,
			Constant:        e.Constant,
			Name:            e.Name,
			Inputs:          convertParams(e.Inputs),
			Outputs:         convertParams(e.Outputs),
			Type:            parseEntryType(e.Type),
			Payable:         e.Payable,
			StateMutability: parseMutability(e.StateMutability),
		}
	}
	return &contractpb.SmartContract_ABI{Entrys: entries}, nil
}

// isContractMethodConstant mirrors java-tron WalletUtil.isConstant(abi, selector):
// matches the 4-byte keccak256 function selector against Function ABI entries
// and returns true iff constant == true or stateMutability is View or Pure.
func isContractMethodConstant(abi *contractpb.SmartContract_ABI, data []byte) bool {
	if abi == nil || len(abi.Entrys) == 0 || len(data) < 4 {
		return false
	}
	selector := data[:4]
	for _, entry := range abi.Entrys {
		if entry == nil || entry.Type != contractpb.SmartContract_ABI_Entry_Function {
			continue
		}
		var sig strings.Builder
		sig.WriteString(entry.Name)
		sig.WriteByte('(')
		for i, p := range entry.Inputs {
			if i > 0 {
				sig.WriteByte(',')
			}
			if p != nil {
				sig.WriteString(p.Type)
			}
		}
		sig.WriteByte(')')
		sum := tcommon.Keccak256([]byte(sig.String()))
		if bytes.Equal(sum[:4], selector) {
			return entry.Constant ||
				entry.StateMutability == contractpb.SmartContract_ABI_Entry_View ||
				entry.StateMutability == contractpb.SmartContract_ABI_Entry_Pure
		}
	}
	return false
}

func (b *TronBackend) BuildDeployContractTransaction(owner tcommon.Address, abi string, bytecode []byte,
	feeLimit int64, callValue int64, name string, consumePercent int64, originEnergyLimit int64) (*corepb.Transaction, error) {
	return b.BuildDeployContractTransactionWithOptions(owner, tronapi.DeployContractOptions{
		ABIJSON:                    abi,
		Bytecode:                   bytecode,
		FeeLimit:                   feeLimit,
		CallValue:                  callValue,
		Name:                       name,
		ConsumeUserResourcePercent: consumePercent,
		OriginEnergyLimit:          originEnergyLimit,
	})
}

func (b *TronBackend) BuildDeployContractTransactionWithOptions(owner tcommon.Address, opts tronapi.DeployContractOptions) (*corepb.Transaction, error) {
	var abiPB *contractpb.SmartContract_ABI
	if opts.ABI != nil {
		abiPB = proto.Clone(opts.ABI).(*contractpb.SmartContract_ABI)
	} else if strings.TrimSpace(opts.ABIJSON) != "" {
		parsed, err := parseContractABIJSON(opts.ABIJSON)
		if err != nil {
			return nil, err
		}
		abiPB = parsed
	}
	csc := &contractpb.CreateSmartContract{
		OwnerAddress: owner[:],
		NewContract: &contractpb.SmartContract{
			OriginAddress:              owner[:],
			Abi:                        abiPB,
			Bytecode:                   opts.Bytecode,
			CallValue:                  opts.CallValue,
			Name:                       opts.Name,
			ConsumeUserResourcePercent: opts.ConsumeUserResourcePercent,
			OriginEnergyLimit:          opts.OriginEnergyLimit,
		},
		CallTokenValue: opts.CallTokenValue,
		TokenId:        opts.TokenID,
	}
	return b.BuildDeployContractTransactionFromProto(csc, opts.FeeLimit)
}

// BuildDeployContractTransactionFromProto lets gRPC preserve all supplied
// SmartContract fields, including a nil ABI, origin, version and hashes.
func (b *TronBackend) BuildDeployContractTransactionFromProto(csc *contractpb.CreateSmartContract, feeLimit int64) (*corepb.Transaction, error) {
	return b.BuildContractTransaction(corepb.Transaction_Contract_CreateSmartContract, csc, feeLimit)
}

func (b *TronBackend) BuildTriggerContractTransaction(owner, contract tcommon.Address, data []byte,
	feeLimit int64, callValue int64) (*corepb.Transaction, *tronapi.TriggerResult, error) {
	return b.BuildTriggerContractTransactionWithOptions(owner, contract, data, feeLimit, tronapi.ContractCallOptions{
		CallValue: callValue,
		FeeLimit:  feeLimit,
	})
}

func (b *TronBackend) BuildTriggerContractTransactionWithOptions(owner, contract tcommon.Address, data []byte,
	feeLimit int64, opts tronapi.ContractCallOptions) (*corepb.Transaction, *tronapi.TriggerResult, error) {
	return b.BuildTriggerContractTransactionWithOptionsContext(context.Background(), owner, contract, data, feeLimit, opts)
}

func (b *TronBackend) BuildTriggerContractTransactionWithOptionsContext(ctx context.Context, owner, contract tcommon.Address, data []byte,
	feeLimit int64, opts tronapi.ContractCallOptions) (*corepb.Transaction, *tronapi.TriggerResult, error) {
	owner = simulationOwner(owner, opts)
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
	}
	session, err := b.openPinnedHeadSession(ctx)
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			return nil, nil, err
		}
		return nil, nil, wrapContractInfraError(fmt.Errorf("open head state: %w", err))
	}
	defer session.Close()
	current := session.headBlock
	root := session.headRoot
	statedb, err := b.openStateInSession(root, session)
	if err != nil {
		return nil, nil, wrapContractInfraError(fmt.Errorf("open head state: %w", err))
	}
	sc := statedb.GetContract(contract)
	if err := statedb.Error(); err != nil {
		return nil, nil, wrapContractInfraError(fmt.Errorf("read contract %s: %w", contract.Hex(), err))
	}
	if sc == nil {
		return nil, nil, wrapContractValidateError(errors.New("No contract or not a valid smart contract"))
	}
	// Match java-tron Wallet.java:3165-3171: read ABI strictly from the dedicated
	// AbiStore (default empty ABI if absent; never swallow decode/read errors).
	dedicatedABI, ok, abiErr := statedb.ReadContractABIStrict(contract)
	if abiErr != nil {
		return nil, nil, wrapContractInfraError(fmt.Errorf("read contract abi: %w", abiErr))
	}
	if stateErr := statedb.Error(); stateErr != nil {
		return nil, nil, wrapContractInfraError(fmt.Errorf("read contract abi: %w", stateErr))
	}
	abi := &contractpb.SmartContract_ABI{}
	if ok && dedicatedABI != nil {
		abi = dedicatedABI
	}
	if current == nil {
		return nil, nil, wrapContractInfraError(errors.New("build trigger contract transaction: no current block"))
	}
	tsc := &contractpb.TriggerSmartContract{
		OwnerAddress:    ownerAddressBytesForOpts(owner, opts),
		ContractAddress: contract[:],
		Data:            data,
		CallValue:       opts.CallValue,
		CallTokenValue:  opts.CallTokenValue,
		TokenId:         opts.TokenID,
	}
	dp, err := b.headDynamicPropertiesInSession(session, statedb)
	if err != nil {
		return nil, nil, wrapContractInfraError(err)
	}
	ref, err := b.solidReference(session, dp)
	if err != nil {
		return nil, nil, wrapContractInfraError(err)
	}
	tx, err := tronapi.BuildTransaction(ref.Number(), types.CanonicalJavaBlockHash(ref).Bytes(), current.Timestamp(),
		corepb.Transaction_Contract_TriggerSmartContract, tsc, feeLimit)
	if err != nil {
		return nil, nil, err
	}

	if isContractMethodConstant(abi, data) {
		simOpts := opts
		if simOpts.FeeLimit == 0 && feeLimit != 0 {
			simOpts.FeeLimit = feeLimit
		}
		// Pass the single constructed capsule into execution so simulation
		// RootTxID/internal tx IDs always match the returned transaction, and
		// PermissionID is applied after simulation (TriggerSmartContractServlet.java:86-90).
		triggerResult, simErr := b.triggerConstantContractAtRootWithCapsule(ctx, owner, &contract, data, simOpts, root, current, session, current.Number(), tx, true)
		if simErr != nil {
			return tx, triggerResult, simErr
		}
		return tx, triggerResult, nil
	}
	applySimulatedTransactionPermissionID(tx, opts.PermissionID)
	return tx, nil, nil
}

func (b *TronBackend) EstimateEnergy(owner, contract tcommon.Address, data []byte) (int64, error) {
	return b.EstimateEnergyWithOptions(owner, contract, data, tronapi.ContractCallOptions{})
}

func (b *TronBackend) EstimateEnergyWithOptions(owner, contract tcommon.Address, data []byte, opts tronapi.ContractCallOptions) (int64, error) {
	return b.EstimateEnergyWithOptionsContext(context.Background(), owner, contract, data, opts)
}

func (b *TronBackend) EstimateEnergyWithOptionsContext(ctx context.Context, owner, contract tcommon.Address, data []byte, opts tronapi.ContractCallOptions) (int64, error) {
	energy, _, err := b.estimateEnergyContext(ctx, owner, optionalContractAddrForOpts(contract, opts), data, opts)
	return energy, err
}

func (b *TronBackend) EstimateEnergyAt(owner, contract tcommon.Address, data []byte, blockNum uint64) (int64, error) {
	return b.EstimateEnergyWithOptionsAt(owner, contract, data, tronapi.ContractCallOptions{}, blockNum)
}

func (b *TronBackend) EstimateEnergyWithOptionsAt(owner, contract tcommon.Address, data []byte, opts tronapi.ContractCallOptions, blockNum uint64) (int64, error) {
	return b.EstimateEnergyWithOptionsAtContext(context.Background(), owner, contract, data, opts, blockNum)
}

func (b *TronBackend) EstimateEnergyWithOptionsAtContext(ctx context.Context, owner, contract tcommon.Address, data []byte, opts tronapi.ContractCallOptions, blockNum uint64) (int64, error) {
	energy, _, err := b.estimateEnergyAtContext(ctx, owner, optionalContractAddrForOpts(contract, opts), data, opts, blockNum)
	return energy, err
}

func (b *TronBackend) estimateEnergyContext(ctx context.Context, owner tcommon.Address, contractAddr *tcommon.Address, data []byte, opts tronapi.ContractCallOptions) (int64, *tronapi.TriggerResult, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
	}
	session, err := b.openPinnedHeadSession(ctx)
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			return 0, nil, err
		}
		return 0, nil, wrapContractInfraError(fmt.Errorf("read head state root: %w", err))
	}
	defer session.Close()
	return b.estimateEnergyAtRoot(ctx, owner, contractAddr, data, opts, session.headRoot, session.headBlock, session, session.headNum)
}

func (b *TronBackend) estimateEnergyAtContext(ctx context.Context, owner tcommon.Address, contractAddr *tcommon.Address, data []byte, opts tronapi.ContractCallOptions, blockNum uint64) (int64, *tronapi.TriggerResult, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			return 0, nil, err
		}
		return 0, nil, wrapContractInfraError(err)
	}
	defer session.Close()
	block, err := session.blockHeaderByNumber(b, blockNum)
	if err != nil {
		return 0, nil, wrapContractInfraError(err)
	}
	if block == nil {
		return 0, nil, wrapContractInfraError(fmt.Errorf("block %d not found", blockNum))
	}
	root, err := session.executionRoot(blockNum, block)
	if err != nil {
		return 0, nil, wrapContractInfraError(err)
	}
	return b.estimateEnergyAtRoot(ctx, owner, contractAddr, data, opts, root, block, session, blockNum)
}

// estimateEnergyAtRoot mirrors java-tron's Wallet.estimateEnergy (Wallet.java:3198-3284):
//  1. Probe at high = dp.MaxFeeLimit() (SUN), bounded by any explicit FeeLimit/EnergyLimit.
//     If execution fails, return immediately.
//  2. Compute low = energyFee * firstRes.EnergyUsed (SUN) and probe twoTimes = low * 2
//     when twoTimes < high, tightening high on success or low on TVM failure.
//  3. Binary search while high - low > TRX_PRECISION (1_000_000 SUN) at mid = low + (high-low)/2.
//  4. Retry at high and return ceil(high / energyFee).
//
// Fatal non-TVM probe errors (state-open, DB, lazy DP, context cancellation, CPU timeout)
// propagate immediately rather than being treated as insufficient energy.
const estimateEnergyMaxRetry = 3 // java-tron VmConfig default estimateEnergyMaxRetry

func (b *TronBackend) estimateEnergyAtRoot(ctx context.Context, owner tcommon.Address, contractAddr *tcommon.Address, data []byte, opts tronapi.ContractCallOptions, root tcommon.Hash, block *types.Block, session *archiveStateSession, historyBlock uint64) (int64, *tronapi.TriggerResult, error) {
	owner = simulationOwner(owner, opts)
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
	}
	if block == nil {
		return 0, nil, wrapContractInfraError(fmt.Errorf("block context not available"))
	}

	baseState, dp, forkFlags, err := b.prepareConstantCallEnv(ctx, owner, contractAddr, root, block, session, historyBlock)
	if err != nil {
		return 0, nil, err
	}
	ref, err := b.simulationReference(session, block, baseState)
	if err != nil {
		return 0, nil, wrapContractInfraError(err)
	}
	energyFee := int64(420)
	high := defaultConstantCallEnergyLimit * energyFee
	if dp != nil {
		if fee := dp.EnergyFee(); fee > 0 {
			energyFee = fee
		}
		maxFeeLimit := dp.MaxFeeLimit()
		if dpErr := dp.LazyError(); dpErr != nil {
			return 0, nil, wrapContractInfraError(dpErr)
		}
		high = maxFeeLimit
		if high < 0 {
			high = 0
		}
	}
	if opts.FeeLimit > 0 && opts.FeeLimit < high {
		high = opts.FeeLimit
	}
	if opts.EnergyLimit > 0 && opts.EnergyLimit <= math.MaxInt64/energyFee {
		if eFee := opts.EnergyLimit * energyFee; eFee > 0 && eFee < high {
			high = eFee
		}
	}

	// For contract calls (contractAddr != nil), build one template capsule and
	// update its FeeLimit per probe (Wallet.java:3286-3296). For contract
	// creation (contractAddr == nil), Java constructs a fresh CreateSmartContract
	// capsule with a fresh timestamp on every probe (Wallet.java:3310-3325,
	// TransactionCapsule.java:543-547): pre-build the high-probe capsule once so
	// pre-probe validation uses its exact FeeLimit=high deploy address in Java
	// VMActuator.create() order, then build a fresh creation capsule on every
	// subsequent probe or retry.
	var (
		probeTemplateTx *corepb.Transaction
		firstCreationTx *corepb.Transaction
		firstDeployAddr tcommon.Address
	)
	if contractAddr == nil {
		highProbeOpts := opts
		highProbeOpts.FeeLimit = high
		firstCreationTx = buildSimulatedCapsule(block, ref, owner, nil, data, highProbeOpts, b.currentTimeMillis())
		if firstCreationTx != nil {
			firstDeployAddr = generateSimulatedContractAddress(types.NewTransactionFromPB(firstCreationTx).Hash(), ownerAddressBytesForOpts(owner, opts))
		}
	} else {
		probeTemplateTx = buildSimulatedCapsule(block, ref, owner, contractAddr, data, opts, b.currentTimeMillis())
	}
	baseCodeKV, baseColdCode, coldCutoff, srcErr := b.resolveStrictStateCodeSources(block.Number(), session)
	if srcErr != nil {
		return 0, nil, srcErr
	}
	valCodeReader, valColdCode := attachStrictStateCodeReaders(baseState, baseCodeKV, baseColdCode, coldCutoff)
	_, valErr := b.validateAndResolveConstantCall(baseState, owner, contractAddr, data, opts, dp, firstDeployAddr)
	if codeErr := valCodeReader.Check(valColdCode); codeErr != nil {
		return 0, nil, wrapContractInfraError(codeErr)
	}
	if valErr != nil {
		return 0, nil, valErr
	}
	isHistorical := session != nil && session.reader != nil

	feeToEnergy := func(feeSun int64) int64 {
		// Match java-tron VMActuator.java:102-104, 129-134: maxEnergyLimit is
		// only bounded by feeLimit when feeLimit > 0; non-positive feeLimit
		// (including configured max_fee_limit == 0 with omitted opts.FeeLimit)
		// probes with the constant-call budget so estimation converges to 0.
		if feeSun <= 0 {
			return maxConstantCallEnergyLimit
		}
		budget := feeSun / energyFee
		if budget > maxConstantCallEnergyLimit {
			budget = maxConstantCallEnergyLimit
		}
		return budget
	}
	isTransientVMTimeout := func(probeErr error) bool {
		if !errors.Is(probeErr, vm.ErrAlreadyTimeOut) {
			return false
		}
		if ctx != nil {
			if ctx.Err() != nil {
				return false
			}
			if dl, ok := ctx.Deadline(); ok && !time.Now().Before(dl) {
				return false
			}
		}
		return true
	}
	isFatalProbeError := func(res *tronapi.TriggerResult, probeErr error) bool {
		if probeErr == nil {
			return false
		}
		if ctx != nil && ctx.Err() != nil {
			return true
		}
		var ie *tronapi.ContractInfraError
		if errors.As(probeErr, &ie) {
			return true
		}
		if errors.Is(probeErr, vm.ErrAlreadyTimeOut) ||
			errors.Is(probeErr, vm.ErrTraceTimeout) ||
			errors.Is(probeErr, vm.ErrUnreproducibleJavaHashMapOrder) {
			return true
		}
		// Any state-open, DB, lazy DP, or validation error returns res == nil.
		return res == nil
	}

	runProbe := func(feeSun int64) (*tronapi.TriggerResult, error) {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		freshState, copyErr := b.copyExecutionState(baseState)
		if copyErr != nil {
			return nil, wrapContractInfraError(fmt.Errorf("copy estimation state: %w", copyErr))
		}
		probeDP := dp.Copy()
		if isHistorical {
			probeDP.AttachTVMLazyLoader(freshState)
		}
		probeOpts := opts
		probeOpts.FeeLimit = feeSun
		var probeTx *corepb.Transaction
		if contractAddr == nil {
			if firstCreationTx != nil && feeSun == high {
				probeTx = firstCreationTx
				firstCreationTx = nil
			} else {
				probeTx = buildSimulatedCapsule(block, ref, owner, nil, data, probeOpts, b.currentTimeMillis())
			}
		} else if probeTemplateTx != nil {
			probeTx = proto.Clone(probeTemplateTx).(*corepb.Transaction)
			if probeTx.RawData != nil {
				probeTx.RawData.FeeLimit = feeSun
			}
			probeTx.Ret = nil
		}
		return b.executeConstantCallPrepared(ctx, freshState, probeDP, forkFlags, block, session, owner, contractAddr, data, probeOpts, feeToEnergy(feeSun), probeTx, false)
	}
	retriesLeft := estimateEnergyMaxRetry
	runProbeWithTimeoutRetry := func(feeSun int64) (*tronapi.TriggerResult, error) {
		for {
			res, probeErr := runProbe(feeSun)
			if isTransientVMTimeout(probeErr) {
				retriesLeft--
				if retriesLeft < 0 {
					return res, probeErr
				}
				continue
			}
			return res, probeErr
		}
	}

	firstRes, firstErr := runProbeWithTimeoutRetry(high)
	if firstErr != nil {
		return 0, firstRes, wrapEstimateProbeError(firstRes, firstErr)
	}
	used := firstRes.EnergyUsed
	if used < 0 {
		used = 0
	}

	var low int64
	if used > math.MaxInt64/energyFee {
		low = high
	} else {
		low = energyFee * used
		if low > high {
			low = high
		}
	}

	if low <= math.MaxInt64/2 {
		twoTimes := low * 2
		if twoTimes < high {
			res2x, err2x := runProbeWithTimeoutRetry(twoTimes)
			if isFatalProbeError(res2x, err2x) {
				return 0, nil, wrapEstimateProbeError(nil, err2x)
			}
			if err2x != nil {
				low = twoTimes
			} else {
				high = twoTimes
			}
		}
	}

	for high-low > trxPrecision {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return 0, nil, err
			}
		}
		mid := low + (high-low)/2
		midRes, midErr := runProbeWithTimeoutRetry(mid)
		if isFatalProbeError(midRes, midErr) {
			return 0, nil, wrapEstimateProbeError(nil, midErr)
		}
		if midErr != nil {
			low = mid
		} else {
			high = mid
		}
	}

	// Retry at the converged upper bound (java-tron Wallet.java:3272-3280).
	finalRes, finalErr := runProbe(high)
	if finalErr != nil {
		return 0, finalRes, wrapEstimateProbeError(finalRes, finalErr)
	}
	return int64(math.Ceil(float64(high) / float64(energyFee))), finalRes, nil
}

func (b *TronBackend) GetAccountResource(addr tcommon.Address) (*tronapi.AccountResource, error) {
	session, err := b.openPinnedHeadSession(context.Background())
	if err != nil {
		return nil, fmt.Errorf("read head state root: %w", err)
	}
	defer session.Close()
	return b.accountResourceAtSession(addr, session.headRoot, session.headBlock, session)
}

// accountResourceAuxDomainsV2/V1 list the exact split Account aux domains read
// by GetAccountResourceAt (omitting unused AccountPermissionAux,
// AccountUnfrozenV2Aux, AccountFrozenSupplyAux, and the opposite-era TRC10
// asset domains). AccountVotesAux IS required for TronPowerUsage().
var accountResourceAuxDomainsV2 = []kvdomains.KVDomain{
	kvdomains.AccountAssetV2,
	kvdomains.AccountFreeAssetNetUsageV2,
	kvdomains.AccountAssetOperationTimeV2,
	kvdomains.AccountVotesAux,
	kvdomains.AccountFrozenV2Aux,
	kvdomains.AccountResourceAux,
	kvdomains.AccountFrozenBandwidthAux,
	kvdomains.AccountTronPowerAux,
}

var accountResourceAuxDomainsV1 = []kvdomains.KVDomain{
	kvdomains.AccountAsset,
	kvdomains.AccountFreeAssetNetUsage,
	kvdomains.AccountAssetOperationTime,
	kvdomains.AccountVotesAux,
	kvdomains.AccountFrozenV2Aux,
	kvdomains.AccountResourceAux,
	kvdomains.AccountFrozenBandwidthAux,
	kvdomains.AccountTronPowerAux,
}

// accountNetAuxDomainsV2/V1 list the exact split Account aux domains read by
// GetAccountNetAt (bandwidth only — omitting permissions, votes, unfrozenV2,
// frozenSupply, energy/storage AccountResourceAux, TronPowerAux, and the
// opposite-era TRC10 asset domains).
var accountNetAuxDomainsV2 = []kvdomains.KVDomain{
	kvdomains.AccountAssetV2,
	kvdomains.AccountFreeAssetNetUsageV2,
	kvdomains.AccountAssetOperationTimeV2,
	kvdomains.AccountFrozenV2Aux,
	kvdomains.AccountFrozenBandwidthAux,
}

var accountNetAuxDomainsV1 = []kvdomains.KVDomain{
	kvdomains.AccountAsset,
	kvdomains.AccountFreeAssetNetUsage,
	kvdomains.AccountAssetOperationTime,
	kvdomains.AccountFrozenV2Aux,
	kvdomains.AccountFrozenBandwidthAux,
}

// GetAccountResourceAt returns the resource view at the bound block (solid or
// PBFT-confirmed). Flat latest roots are commitments, not historical snapshots,
// so non-head reads use temporal domain history.
func (b *TronBackend) GetAccountResourceAt(addr tcommon.Address, blockNum uint64) (*tronapi.AccountResource, error) {
	return b.GetAccountResourceAtContext(context.Background(), addr, blockNum)
}

func (b *TronBackend) GetAccountResourceAtContext(ctx context.Context, addr tcommon.Address, blockNum uint64) (*tronapi.AccountResource, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()
	if blockNum == session.headNum {
		block, err := session.blockHeaderByNumber(b, blockNum)
		if err != nil {
			return nil, fmt.Errorf("load block header %d: %w", blockNum, err)
		}
		return b.accountResourceAtSession(addr, session.headRoot, block, session)
	}
	dynProps, err := b.dynamicPropertiesAt(session.reader, blockNum)
	if err != nil {
		return nil, fmt.Errorf("reconstruct dynamic properties at block %d: %w", blockNum, err)
	}
	domains := accountResourceAuxDomainsV1
	if dynProps.AllowSameTokenName() {
		domains = accountResourceAuxDomainsV2
	}
	acc, err := session.reader.AccountAtDomains(addr, blockNum, domains...)
	if err != nil {
		return nil, fmt.Errorf("reconstruct account resource at block %d: %w", blockNum, err)
	}
	if acc == nil {
		return nil, nil
	}
	block, err := session.blockHeaderByNumber(b, blockNum)
	if err != nil {
		return nil, fmt.Errorf("load block header %d: %w", blockNum, err)
	}
	nowSlot, hasSlot := b.accountResourceNowSlot(block)
	assetUsed, assetLimit, err := computeAccountAssetNetAt(acc, nowSlot, hasSlot, dynProps, session.reader, blockNum)
	if err != nil {
		return nil, fmt.Errorf("reconstruct account asset net at block %d: %w", blockNum, err)
	}
	return accountResourceFromAccountAtSlot(acc, nowSlot, hasSlot, dynProps, assetUsed, assetLimit), nil
}

func (b *TronBackend) accountResourceAtSession(addr tcommon.Address, root tcommon.Hash, block *types.Block, session *archiveStateSession) (*tronapi.AccountResource, error) {
	statedb, err := b.openStateInSession(root, session)
	if err != nil {
		return nil, fmt.Errorf("open state: %w", err)
	}
	acc := statedb.GetAccount(addr)
	if err := statedb.Error(); err != nil {
		return nil, fmt.Errorf("read account %s: %w", addr.Hex(), err)
	}
	if acc == nil {
		return nil, nil
	}
	dynProps, err := b.loadHeadDynamicPropertiesInSession(statedb, session)
	if err != nil {
		return nil, fmt.Errorf("load account resource dynamic properties: %w", err)
	}
	nowSlot, hasSlot := b.accountResourceNowSlot(block)
	assetUsed, assetLimit, err := computeAccountAssetNet(acc, nowSlot, hasSlot, dynProps, func(key string, v2 bool) (int64, error) {
		return lookupAssetFreeNetLimitHead(statedb, key, v2)
	})
	if err != nil {
		return nil, fmt.Errorf("load account asset net: %w", err)
	}
	return accountResourceFromAccountAtSlot(acc, nowSlot, hasSlot, dynProps, assetUsed, assetLimit), nil
}

func (b *TronBackend) accountResourceNowSlot(block *types.Block) (int64, bool) {
	if block == nil || b == nil || b.chain == nil {
		return 0, false
	}
	return HeadSlot(block.Timestamp(), b.chain.GenesisTimestamp()), true
}

func accountNeedsUsageRecovery(acc *types.Account, dp *state.DynamicProperties) bool {
	if acc == nil {
		return false
	}
	if acc.NetUsage() > 0 || acc.FreeNetUsage() > 0 || acc.EnergyUsage() > 0 {
		return true
	}
	if dp != nil && (dp.SupportCancelAllUnfreezeV2() || dp.UnfreezeDelayDays() > 0) {
		return true
	}
	pb := acc.Proto()
	if (dp == nil || !dp.AllowSameTokenName()) && len(pb.GetAsset()) > 0 {
		return true
	}
	if len(pb.GetAssetV2()) > 0 || len(pb.GetFreeAssetNetUsageV2()) > 0 {
		return true
	}
	return false
}

func recoverAssetIssuePublicNetClone(asset *contractpb.AssetIssueContract, blockTimeMs, genesisTimeMs int64, dp *state.DynamicProperties) *contractpb.AssetIssueContract {
	if asset == nil || asset.PublicFreeAssetNetUsage <= 0 {
		return asset
	}
	nowSlot := HeadSlot(blockTimeMs, genesisTimeMs)
	recovered := recoverUsageForDP(asset.PublicFreeAssetNetUsage, asset.PublicLatestFreeNetTime, nowSlot, dp)
	if recovered == asset.PublicFreeAssetNetUsage {
		return asset
	}
	cloned := proto.Clone(asset).(*contractpb.AssetIssueContract)
	cloned.PublicFreeAssetNetUsage = recovered
	return cloned
}

func recoverAssetIssueSlicePublicNet(assets []*contractpb.AssetIssueContract, blockTimeMs, genesisTimeMs int64, dp *state.DynamicProperties) []*contractpb.AssetIssueContract {
	for i, asset := range assets {
		if asset != nil && asset.PublicFreeAssetNetUsage > 0 {
			assets[i] = recoverAssetIssuePublicNetClone(asset, blockTimeMs, genesisTimeMs, dp)
		}
	}
	return assets
}

func recoverAccountStakedUsageWithWindow(oldUsage, rawWindow int64, optimized bool, lastTime, nowSlot int64, dp *state.DynamicProperties) (newUsage, newRawWindow int64, newOptimized bool, updateWindow bool) {
	if rawWindow < 0 {
		rawWindow = 0
	}
	cancelAllV2 := dp != nil && dp.SupportCancelAllUnfreezeV2()
	supportUnfreezeDelay := dp != nil && dp.UnfreezeDelayDays() > 0
	updateWindow = cancelAllV2 || supportUnfreezeDelay
	if oldUsage <= 0 && !updateWindow {
		return 0, rawWindow, optimized, false
	}
	if nowSlot < lastTime {
		return oldUsage, rawWindow, optimized, false
	}
	harden := dp != nil && dp.AllowHardenResourceCalculation()
	newUsage, newRawWindow, newOptimized = computeResourceIncrease(rawWindow, optimized, oldUsage, 0, lastTime, nowSlot, harden, cancelAllV2)
	return newUsage, newRawWindow, newOptimized, updateWindow
}

func recoverAccountStakedUsage(oldUsage, rawWindow int64, optimized bool, lastTime, nowSlot int64, dp *state.DynamicProperties) int64 {
	if oldUsage <= 0 {
		return 0
	}
	if nowSlot <= lastTime {
		return oldUsage
	}
	newUsage, _, _, _ := recoverAccountStakedUsageWithWindow(oldUsage, rawWindow, optimized, lastTime, nowSlot, dp)
	return newUsage
}

func recoverAccountUsages(acc *types.Account, nowSlot int64, hasSlot bool, dp *state.DynamicProperties) (freeNetUsed, netUsed, energyUsed int64) {
	if acc == nil {
		return 0, 0, 0
	}
	freeNetUsed = acc.FreeNetUsage()
	netUsed = acc.NetUsage()
	energyUsed = acc.EnergyUsage()
	if !hasSlot {
		return freeNetUsed, netUsed, energyUsed
	}
	freeNetUsed = recoverUsageForDP(freeNetUsed, acc.LatestConsumeFreeTime(), nowSlot, dp)
	netUsed = recoverAccountStakedUsage(netUsed, acc.RawNetWindowSize(), acc.NetWindowOptimized(), acc.LatestConsumeTime(), nowSlot, dp)
	energyUsed = recoverAccountStakedUsage(energyUsed, acc.RawEnergyWindowSize(), acc.EnergyWindowOptimized(), acc.LatestConsumeTimeForEnergy(), nowSlot, dp)
	return freeNetUsed, netUsed, energyUsed
}

// recoverAccountUsagesClone returns a detached copy of acc with time-window
// decay and window-metadata updates applied to net, free-net, energy, and
// TRC10 free-asset-net usages (matching java-tron Wallet.getAccount /
// BandwidthProcessor.updateUsage / EnergyProcessor.updateUsage), leaving the
// StateDB-resident Account untouched.
func recoverAccountUsagesClone(acc *types.Account, blockTimeMs, genesisTimeMs int64, dp *state.DynamicProperties) *types.Account {
	if acc == nil {
		return nil
	}
	cloned := acc.Copy()
	nowSlot := HeadSlot(blockTimeMs, genesisTimeMs)
	freeNetUsed := recoverUsageForDP(cloned.FreeNetUsage(), cloned.LatestConsumeFreeTime(), nowSlot, dp)
	netUsed, netWin, netOpt, updateNetWin := recoverAccountStakedUsageWithWindow(
		cloned.NetUsage(), cloned.RawNetWindowSize(), cloned.NetWindowOptimized(), cloned.LatestConsumeTime(), nowSlot, dp)
	energyUsed, energyWin, energyOpt, updateEnergyWin := recoverAccountStakedUsageWithWindow(
		cloned.EnergyUsage(), cloned.RawEnergyWindowSize(), cloned.EnergyWindowOptimized(), cloned.LatestConsumeTimeForEnergy(), nowSlot, dp)

	cloned.SetFreeNetUsage(freeNetUsed)
	cloned.SetNetUsage(netUsed)
	if updateNetWin {
		cloned.SetNetWindow(netWin, netOpt)
	}
	if cloned.Proto().AccountResource != nil || energyUsed != 0 || updateEnergyWin {
		cloned.SetEnergyUsage(energyUsed)
	}
	if updateEnergyWin {
		cloned.SetEnergyWindow(energyWin, energyOpt)
	}

	pb := cloned.Proto()
	if dp == nil || !dp.AllowSameTokenName() {
		// Mirror java-tron BandwidthProcessor.java:57-64: legacy FreeAssetNetUsage
		// recovery iterates only keys present in pb.Asset.
		if len(pb.Asset) > 0 {
			if pb.FreeAssetNetUsage == nil {
				pb.FreeAssetNetUsage = make(map[string]int64, len(pb.Asset))
			}
			for k := range pb.Asset {
				v := pb.FreeAssetNetUsage[k]
				lastTime := pb.GetLatestAssetOperationTime()[k]
				pb.FreeAssetNetUsage[k] = recoverUsageForDP(v, lastTime, nowSlot, dp)
			}
		}
	}
	if len(pb.AssetV2) > 0 || len(pb.FreeAssetNetUsageV2) > 0 {
		if pb.FreeAssetNetUsageV2 == nil {
			pb.FreeAssetNetUsageV2 = make(map[string]int64, len(pb.AssetV2))
		}
		for k := range pb.AssetV2 {
			v := pb.FreeAssetNetUsageV2[k]
			lastTime := pb.GetLatestAssetOperationTimeV2()[k]
			pb.FreeAssetNetUsageV2[k] = recoverUsageForDP(v, lastTime, nowSlot, dp)
		}
		for k, v := range pb.FreeAssetNetUsageV2 {
			if _, inAsset := pb.AssetV2[k]; inAsset {
				continue
			}
			lastTime := pb.GetLatestAssetOperationTimeV2()[k]
			pb.FreeAssetNetUsageV2[k] = recoverUsageForDP(v, lastTime, nowSlot, dp)
		}
	}
	return cloned
}

func lookupAssetFreeNetLimitHead(statedb *state.StateDB, key string, v2 bool) (int64, error) {
	if statedb == nil {
		return 0, nil
	}
	if v2 {
		id, err := strconv.ParseInt(key, 10, 64)
		if err != nil {
			return 0, nil
		}
		asset, ok, err := statedb.ReadAssetIssueStrict(id)
		if err != nil || !ok || asset == nil {
			return 0, err
		}
		return asset.GetFreeAssetNetLimit(), nil
	}
	asset, ok, err := statedb.ReadAssetIssueByNameStrict([]byte(key))
	if err != nil || !ok || asset == nil {
		return 0, err
	}
	return asset.GetFreeAssetNetLimit(), nil
}

func lookupAssetFreeNetLimitAt(reader *state.PersistentHistoryReader, blockNum uint64, key string, v2 bool) (int64, error) {
	if reader == nil {
		return 0, nil
	}
	if v2 {
		id, err := strconv.ParseInt(key, 10, 64)
		if err != nil {
			return 0, nil
		}
		asset, err := reader.AssetIssueAt(id, blockNum)
		if err != nil || asset == nil {
			return 0, err
		}
		return asset.GetFreeAssetNetLimit(), nil
	}
	asset, err := reader.AssetIssueByNameAt([]byte(key), blockNum)
	if err != nil || asset == nil {
		return 0, err
	}
	return asset.GetFreeAssetNetLimit(), nil
}

// computeAccountAssetNetAt batch-reads TRC-10 asset FreeAssetNetLimit metadata
// rows in one pass when an account holds multiple TRC-10 assets.
func computeAccountAssetNetAt(acc *types.Account, nowSlot int64, hasSlot bool, dp *state.DynamicProperties, reader *state.PersistentHistoryReader, blockNum uint64) (usedMap map[string]int64, limitMap map[string]int64, err error) {
	if acc == nil {
		return nil, nil, nil
	}
	pb := acc.Proto()
	useV2 := dp != nil && dp.AllowSameTokenName()
	var (
		assetBalances map[string]int64
		usageMap      map[string]int64
	)
	if useV2 {
		assetBalances = pb.GetAssetV2()
		usageMap = pb.GetFreeAssetNetUsageV2()
	} else {
		assetBalances = pb.GetAsset()
		usageMap = pb.GetFreeAssetNetUsage()
	}
	if len(assetBalances) == 0 && len(usageMap) == 0 {
		return nil, nil, nil
	}
	keySet := make(map[string]struct{}, len(assetBalances)+len(usageMap))
	keys := make([]string, 0, len(assetBalances)+len(usageMap))
	for k := range assetBalances {
		if _, dup := keySet[k]; !dup {
			keySet[k] = struct{}{}
			keys = append(keys, k)
		}
	}
	for k := range usageMap {
		if _, dup := keySet[k]; !dup {
			keySet[k] = struct{}{}
			keys = append(keys, k)
		}
	}
	limits, err := reader.AssetFreeNetLimitsAt(keys, useV2, blockNum)
	if err != nil {
		return nil, nil, err
	}
	return computeAccountAssetNet(acc, nowSlot, hasSlot, dp, func(key string, _ bool) (int64, error) {
		return limits[key], nil
	})
}

// computeAccountAssetNet computes per-TRC10 assetNetUsed (with read-only window
// decay) and assetNetLimit maps matching java-tron Wallet.setAssetNetLimit +
// BandwidthProcessor.updateUsage.
func computeAccountAssetNet(acc *types.Account, nowSlot int64, hasSlot bool, dp *state.DynamicProperties, lookupLimit func(key string, v2 bool) (int64, error)) (usedMap map[string]int64, limitMap map[string]int64, err error) {
	if acc == nil {
		return nil, nil, nil
	}
	pb := acc.Proto()
	useV2 := dp != nil && dp.AllowSameTokenName()
	var (
		assetBalances map[string]int64
		usageMap      map[string]int64
		opTimeMap     map[string]int64
	)
	if useV2 {
		assetBalances = pb.GetAssetV2()
		usageMap = pb.GetFreeAssetNetUsageV2()
		opTimeMap = pb.GetLatestAssetOperationTimeV2()
	} else {
		assetBalances = pb.GetAsset()
		usageMap = pb.GetFreeAssetNetUsage()
		opTimeMap = pb.GetLatestAssetOperationTime()
	}
	if len(assetBalances) == 0 && len(usageMap) == 0 {
		return nil, nil, nil
	}
	keys := make(map[string]struct{}, len(assetBalances)+len(usageMap))
	for k := range assetBalances {
		keys[k] = struct{}{}
	}
	for k := range usageMap {
		keys[k] = struct{}{}
	}
	usedMap = make(map[string]int64, len(keys))
	limitMap = make(map[string]int64, len(keys))
	for k := range keys {
		u := usageMap[k]
		if hasSlot {
			if useV2 {
				u = recoverUsageForDP(u, opTimeMap[k], nowSlot, dp)
			} else if _, inAsset := assetBalances[k]; inAsset {
				// Mirror java-tron BandwidthProcessor.java:57-64: legacy recovery
				// decays only keys present in pb.Asset, leaving orphan usage
				// entries untouched so GetAccount/GetAccountNet/GetAccountResource agree.
				u = recoverUsageForDP(u, opTimeMap[k], nowSlot, dp)
			}
		}
		usedMap[k] = u
		if lookupLimit != nil {
			limit, lerr := lookupLimit(k, useV2)
			if lerr != nil {
				return nil, nil, lerr
			}
			limitMap[k] = limit
		}
	}
	return usedMap, limitMap, nil
}

// accountResourceFromAccount builds the getaccountresource view, mirroring
// java-tron Wallet.getAccountResource without slot-based usage recovery.
func accountResourceFromAccount(acc *types.Account, dynProps *state.DynamicProperties) *tronapi.AccountResource {
	return accountResourceFromAccountAtSlot(acc, 0, false, dynProps, nil, nil)
}

// accountResourceFromAccountAtSlot builds the getaccountresource view, mirroring
// java-tron Wallet.getAccountResource. Returns nil for an absent account so
// HTTP emits "{}" and gRPC returns an empty AccountResourceMessage.
func accountResourceFromAccountAtSlot(acc *types.Account, nowSlot int64, hasSlot bool, dynProps *state.DynamicProperties, assetNetUsed, assetNetLimit map[string]int64) *tronapi.AccountResource {
	if acc == nil {
		return nil
	}
	freeNetUsed, netUsed, energyUsed := recoverAccountUsages(acc, nowSlot, hasSlot, dynProps)
	res := &tronapi.AccountResource{
		FreeNetUsed:    freeNetUsed,
		NetUsed:        netUsed,
		EnergyUsed:     energyUsed,
		TronPowerUsed:  acc.TronPowerUsage(),
		TronPowerLimit: acc.AllTronPower() / trxPrecision,
		StorageUsed:    acc.StorageUsage(),
		StorageLimit:   acc.StorageLimit(),
	}
	if len(assetNetUsed) > 0 {
		res.AssetNetUsed = assetNetUsed
	}
	if len(assetNetLimit) > 0 {
		res.AssetNetLimit = assetNetLimit
	}
	if dynProps != nil {
		res.FreeNetLimit = dynProps.FreeNetLimit()
		res.TotalNetLimit = dynProps.TotalNetLimit()
		res.TotalNetWeight = dynProps.TotalNetWeight()
		res.TotalTronPowerWeight = dynProps.TotalTronPowerWeight()
		res.TotalEnergyLimit = dynProps.TotalEnergyCurrentLimit()
		res.TotalEnergyWeight = dynProps.TotalEnergyWeight()
		res.NetLimit = availableAccountNet(acc, dynProps)
		res.EnergyLimit = availableAccountEnergy(acc, dynProps)
	}
	return res
}

// accountResourceDynamicPropertyKeys are the dynamic-property keys the
// getaccountresource / getaccountnet / getaccount views read. The archive path
// reconstructs only these from temporal history, so it must stay in sync with
// the dynProps getters consumed by accountResourceFromAccount,
// accountNetFromAccount, availableAccountNet, availableAccountEnergy, and
// recoverAccountUsages.
var accountResourceDynamicPropertyKeys = []string{
	"free_net_limit",
	"total_net_limit",
	"total_net_weight",
	"total_energy_current_limit",
	"total_energy_weight",
	"total_tron_power_weight",
	"unfreeze_delay_days",
	"allow_new_reward",
	"allow_harden_resource_calculation",
	"allow_cancel_all_unfreeze_v2",
	"allow_same_token_name",
}

var accountUsageRecoveryDynamicPropertyKeys = []string{
	"unfreeze_delay_days",
	"allow_harden_resource_calculation",
	"allow_cancel_all_unfreeze_v2",
	"allow_same_token_name",
}

var accountNetDynamicPropertyKeys = []string{
	"free_net_limit",
	"total_net_limit",
	"total_net_weight",
	"unfreeze_delay_days",
	"allow_new_reward",
	"allow_harden_resource_calculation",
	"allow_cancel_all_unfreeze_v2",
	"allow_same_token_name",
}

var proposalDynamicPropertyKeys = []string{
	"latest_proposal_num",
}

var exchangeDynamicPropertyKeys = []string{
	"latest_exchange_num",
	"allow_same_token_name",
}

var assetDynamicPropertyKeys = []string{
	"token_id_num",
	"allow_same_token_name",
	"allow_harden_resource_calculation",
}

func (b *TronBackend) dynamicPropertiesAt(reader *state.PersistentHistoryReader, blockNum uint64) (*state.DynamicProperties, error) {
	return b.dynamicPropertiesAtKeys(reader, blockNum, accountResourceDynamicPropertyKeys)
}

func (b *TronBackend) dynamicPropertiesAtKeys(reader *state.PersistentHistoryReader, blockNum uint64, keys []string) (*state.DynamicProperties, error) {
	dp := state.NewDynamicProperties()
	if len(keys) == 0 {
		return dp, nil
	}
	rawKeys := make([][]byte, len(keys))
	for i, key := range keys {
		rawKeys[i] = []byte(key)
	}
	vals, err := reader.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, rawKeys, blockNum)
	if err != nil {
		return nil, err
	}
	for _, key := range keys {
		value, ok := vals[key]
		if !ok {
			continue
		}
		if len(value) != 8 {
			return nil, fmt.Errorf("dynamic property %s has length %d", key, len(value))
		}
		dp.Set(key, int64(binary.BigEndian.Uint64(value)))
	}
	return dp, nil
}

func (b *TronBackend) dynamicStringPropertiesAtKeys(reader *state.PersistentHistoryReader, blockNum uint64, keys []string) (*state.DynamicProperties, error) {
	dp := state.NewDynamicProperties()
	if len(keys) == 0 {
		return dp, nil
	}
	rawKeys := make([][]byte, len(keys))
	for i, key := range keys {
		rawKeys[i] = []byte(key)
	}
	vals, err := reader.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, rawKeys, blockNum)
	if err != nil {
		return nil, err
	}
	for _, key := range keys {
		value, ok := vals[key]
		if !ok {
			continue
		}
		dp.SetString(key, string(value))
	}
	return dp, nil
}

func (b *TronBackend) dynamicPropertyReader() ethdb.KeyValueReader {
	if b.chain.buffer != nil {
		return b.chain.buffer
	}
	return b.chain.db
}

func (b *TronBackend) dynamicPropertiesFromStateStrict(statedb *state.StateDB) (*state.DynamicProperties, error) {
	dp, err := loadDynamicPropertiesChecked(b.dynamicPropertyReader(), statedb)
	if err != nil {
		return nil, fmt.Errorf("load dynamic properties: %w", err)
	}
	return dp, nil
}

func (b *TronBackend) executionDynamicPropertiesStrict(statedb *state.StateDB, block *types.Block) (*state.DynamicProperties, error) {
	return b.executionDynamicPropertiesStrictFromKV(b.dynamicPropertyReader(), statedb, block)
}

func (b *TronBackend) executionDynamicPropertiesStrictFromKV(kv ethdb.KeyValueReader, statedb *state.StateDB, block *types.Block) (*state.DynamicProperties, error) {
	if kv == nil {
		kv = b.dynamicPropertyReader()
	}
	dp, err := loadDynamicPropertiesChecked(kv, statedb)
	if err != nil {
		return nil, fmt.Errorf("load dynamic properties: %w", err)
	}
	if block != nil {
		dp.SetLatestBlockHeaderNumber(int64(block.Number()))
		dp.SetLatestBlockHeaderTimestamp(block.Timestamp())
		dp.SetLatestBlockHeaderHash(block.Hash())
	}
	return dp, nil
}

func (b *TronBackend) executionTVMDynamicPropertiesStrict(statedb *state.StateDB, block *types.Block) (*state.DynamicProperties, error) {
	return b.executionTVMDynamicPropertiesStrictFromKV(b.dynamicPropertyReader(), statedb, block)
}

func (b *TronBackend) executionTVMDynamicPropertiesStrictFromKV(kv ethdb.KeyValueReader, statedb *state.StateDB, block *types.Block) (*state.DynamicProperties, error) {
	if kv == nil {
		kv = b.dynamicPropertyReader()
	}
	dp, err := loadTVMExecutionDynamicPropertiesChecked(kv, statedb)
	if err != nil {
		return nil, fmt.Errorf("load dynamic properties: %w", err)
	}
	if block != nil {
		dp.SetLatestBlockHeaderNumber(int64(block.Number()))
		dp.SetLatestBlockHeaderTimestamp(block.Timestamp())
		dp.SetLatestBlockHeaderHash(block.Hash())
	}
	return dp, nil
}

func (b *TronBackend) dynamicPropertiesAtRootStrict(root tcommon.Hash) (*state.DynamicProperties, error) {
	statedb, err := b.chain.openState(root)
	if err != nil {
		return nil, fmt.Errorf("open state: %w", err)
	}
	return b.dynamicPropertiesFromStateStrict(statedb)
}

// cachedHeadDynamicPropertiesForRoot performs a pure lock-free headDPCache hit
// check without performing any DB refresh. Pinned head sessions MUST use this
// (falling back to session.kvReader(b) on miss) so they never read live
// uncommitted in-flight buffer layers.
func (b *TronBackend) cachedHeadDynamicPropertiesForRoot(root tcommon.Hash) (*state.DynamicProperties, bool) {
	if b == nil || b.chain == nil {
		return nil, false
	}
	if b.chain.commitErr.Load() != nil {
		return nil, false
	}
	seq1 := b.chain.HeadStateSeq()
	if seq1&1 != 0 {
		return nil, false
	}
	current := b.chain.CurrentBlock()
	if current == nil {
		return nil, false
	}
	if cached := b.headDPCache.Load(); cached != nil &&
		cached.stateSeq == seq1 && cached.headHash == current.Hash() &&
		cached.headNum == current.Number() && cached.headRoot == root &&
		b.chain.HeadStateSeq() == seq1 && b.chain.commitErr.Load() == nil {
		return cached.dp, true
	}
	return nil, false
}

// loadCommittedHeadDynamicPropertiesStrict loads head dynamic properties from a
// committed head view that strictly excludes uncommitted in-flight buffer
// layers during concurrent InsertBlock(N+1).
func (b *TronBackend) loadCommittedHeadDynamicPropertiesStrict(headHash tcommon.Hash, headNum uint64, root tcommon.Hash) (*state.DynamicProperties, bool, error) {
	if errPtr := b.chain.commitErr.Load(); errPtr != nil {
		return nil, false, fmt.Errorf("settle head state snapshot: %w", *errPtr)
	}
	if b.chain.buffer != nil {
		b.chain.archiveSnapshotMu.RLock()
		if b.chain.closed.Load() {
			b.chain.archiveSnapshotMu.RUnlock()
			return nil, false, ErrBlockChainClosed
		}
		if errPtr := b.chain.commitErr.Load(); errPtr != nil {
			b.chain.archiveSnapshotMu.RUnlock()
			return nil, false, fmt.Errorf("settle head state snapshot: %w", *errPtr)
		}
		var capturedHead *types.Block
		snap, _, snapErr := b.chain.buffer.NewReadSnapshotThroughDynamic(func() (uint64, bool) {
			h := b.chain.archiveReadableHead()
			if h == nil {
				return 0, false
			}
			capturedHead = h
			return h.Number(), true
		})
		if snapErr == nil {
			b.chain.archiveSnapshotMu.RUnlock()
			defer snap.Close()
			if errPtr := b.chain.commitErr.Load(); errPtr != nil {
				return nil, false, fmt.Errorf("settle head state snapshot: %w", *errPtr)
			}
			matchedHead := capturedHead != nil && capturedHead.Hash() == headHash && capturedHead.Number() == headNum
			useRoot := root
			if !matchedHead {
				if capturedHead == nil {
					return nil, false, errors.New("head state root: no current block")
				}
				chainView := b.newPinnedChainView(snap, nil)
				r, ok, rErr := stateRootForKnownBlockStrictInView(chainView, snap, capturedHead)
				if rErr != nil {
					return nil, false, rErr
				}
				if !ok {
					return nil, false, fmt.Errorf("state root for head block %d not available", capturedHead.Number())
				}
				useRoot = r
			}
			statedb, err := b.chain.openState(useRoot)
			if err != nil {
				return nil, false, fmt.Errorf("open state: %w", err)
			}
			statedb.SetStateCodeReader(snap)
			statedb.SetAccountKVIndexStore(snap)
			dp, err := loadDynamicPropertiesChecked(snap, statedb)
			if err != nil {
				return nil, false, err
			}
			return dp, matchedHead, nil
		}
		b.chain.archiveSnapshotMu.RUnlock()
		if !errors.Is(snapErr, blockbuffer.ErrReadSnapshotUnsupported) {
			return nil, false, fmt.Errorf("snapshot head dynamic properties: %w", snapErr)
		}
		// Non-MVCC fallback (in-memory test DBs): hold chainmu and settle any
		// pending async commit before reading head/DPs so an in-flight worker
		// cannot materialize N+1 DPs while head is still N (mirroring openPinnedHeadSession).
		b.chain.chainmu.Lock()
		defer b.chain.chainmu.Unlock()
		if b.chain.closed.Load() {
			return nil, false, ErrBlockChainClosed
		}
		if b.chain.commitPending != nil {
			b.chain.WaitForCommitSettled()
		}
		if errPtr := b.chain.commitErr.Load(); errPtr != nil {
			return nil, false, fmt.Errorf("settle head state snapshot: %w", *errPtr)
		}
		cur := b.chain.archiveReadableHead()
		if cur == nil {
			return nil, false, errors.New("head state root: no current block")
		}
		matchedHead := cur.Hash() == headHash && cur.Number() == headNum
		useRoot := root
		if !matchedHead {
			r, ok, rErr := b.chain.stateRootForKnownBlockStrict(cur)
			if rErr != nil {
				return nil, false, rErr
			}
			if !ok {
				return nil, false, fmt.Errorf("state root for head block %d not available", cur.Number())
			}
			useRoot = r
		}
		dp, err := b.dynamicPropertiesAtRootStrict(useRoot)
		if err != nil {
			return nil, false, err
		}
		return dp, matchedHead, nil
	}
	dp, err := b.dynamicPropertiesAtRootStrict(root)
	if err != nil {
		return nil, false, err
	}
	return dp, true, nil
}

func (b *TronBackend) headDynamicPropertiesEntryStrict() (*headDPCacheEntry, error) {
	if b == nil || b.chain == nil {
		return nil, errors.New("read head state root: head state root: nil backend")
	}
	if errPtr := b.chain.commitErr.Load(); errPtr != nil {
		return nil, fmt.Errorf("settle head state snapshot: %w", *errPtr)
	}
	const maxTransitionRetries = 3
	for attempt := 0; attempt <= maxTransitionRetries; attempt++ {
		seq1 := b.chain.HeadStateSeq()
		if seq1&1 != 0 && attempt < maxTransitionRetries {
			runtime.Gosched()
			continue
		}
		current := b.chain.CurrentBlock()
		if current == nil {
			return nil, errors.New("read head state root: no current block")
		}
		headHash := current.Hash()
		headNum := current.Number()
		if seq1&1 == 0 {
			if cached := b.headDPCache.Load(); cached != nil &&
				cached.stateSeq == seq1 && cached.headHash == headHash && cached.headNum == headNum &&
				b.chain.HeadStateSeq() == seq1 {
				if errPtr := b.chain.commitErr.Load(); errPtr != nil {
					return nil, fmt.Errorf("settle head state snapshot: %w", *errPtr)
				}
				return cached, nil
			}
		}
		root, ok, err := b.chain.stateRootForKnownBlockStrict(current)
		if err != nil {
			return nil, fmt.Errorf("read head state root: %w", err)
		}
		if !ok {
			return nil, fmt.Errorf("read head state root: state root for current block %d not available", headNum)
		}
		entry, stable, err := b.loadOrRefreshHeadDPEntry(seq1, headHash, headNum, root)
		if err != nil {
			return nil, err
		}
		if stable || attempt == maxTransitionRetries {
			return entry, nil
		}
		runtime.Gosched()
	}
	return nil, errors.New("read head state root: unreachable")
}

func (b *TronBackend) loadOrRefreshHeadDPEntry(seqBefore uint64, headHash tcommon.Hash, headNum uint64, root tcommon.Hash) (*headDPCacheEntry, bool, error) {
	if errPtr := b.chain.commitErr.Load(); errPtr != nil {
		return nil, false, fmt.Errorf("settle head state snapshot: %w", *errPtr)
	}
	if seqBefore&1 == 0 {
		if cached := b.headDPCache.Load(); cached != nil &&
			cached.stateSeq == seqBefore && cached.headHash == headHash && cached.headNum == headNum && cached.headRoot == root &&
			b.chain.HeadStateSeq() == seqBefore {
			if errPtr := b.chain.commitErr.Load(); errPtr != nil {
				return nil, false, fmt.Errorf("settle head state snapshot: %w", *errPtr)
			}
			return cached, true, nil
		}
	}
	b.headDPLoadMu.Lock()
	defer b.headDPLoadMu.Unlock()

	if errPtr := b.chain.commitErr.Load(); errPtr != nil {
		return nil, false, fmt.Errorf("settle head state snapshot: %w", *errPtr)
	}
	seq1 := b.chain.HeadStateSeq()
	if seq1&1 == 0 && seq1 == seqBefore {
		if cached := b.headDPCache.Load(); cached != nil &&
			cached.stateSeq == seq1 && cached.headHash == headHash && cached.headNum == headNum && cached.headRoot == root &&
			b.chain.HeadStateSeq() == seq1 {
			if errPtr := b.chain.commitErr.Load(); errPtr != nil {
				return nil, false, fmt.Errorf("settle head state snapshot: %w", *errPtr)
			}
			return cached, true, nil
		}
	}
	dp, matchedHead, err := b.loadCommittedHeadDynamicPropertiesStrict(headHash, headNum, root)
	if err != nil {
		return nil, false, fmt.Errorf("load head dynamic properties: %w", err)
	}
	if errPtr := b.chain.commitErr.Load(); errPtr != nil {
		return nil, false, fmt.Errorf("settle head state snapshot: %w", *errPtr)
	}
	nile := b.chain.effectiveGenesisHash() == params.NileGenesisHash
	entry := &headDPCacheEntry{
		stateSeq:    seq1,
		headHash:    headHash,
		headNum:     headNum,
		headRoot:    root,
		dp:          dp,
		chainParams: chainParametersFromDynamicProperties(dp, nile),
	}
	// Publish to headDPCache ONLY if the committed snapshot matched the target
	// head and no head/buffer transition occurred across the read. This makes
	// cache poisoning across in-flight staging, CommitBlock, CommitInflight,
	// switchFork, or RestartSync impossible.
	seq2 := b.chain.HeadStateSeq()
	curAfter := b.chain.CurrentBlock()
	stable := matchedHead && seqBefore&1 == 0 && seq1 == seqBefore && seq2 == seq1 &&
		curAfter != nil && curAfter.Hash() == headHash && curAfter.Number() == headNum
	if stable {
		b.headDPCache.Store(entry)
	}
	return entry, stable, nil
}

// headDynamicPropertiesForRootStrict returns the cached immutable head
// DynamicProperties snapshot when root matches the canonical head state root.
// Callers MUST NOT mutate the returned object (use .Copy() when mutations such
// as setting block header metadata are required).
func (b *TronBackend) headDynamicPropertiesForRootStrict(root tcommon.Hash) (*state.DynamicProperties, bool, error) {
	if b == nil || b.chain == nil {
		return nil, false, nil
	}
	if errPtr := b.chain.commitErr.Load(); errPtr != nil {
		return nil, false, fmt.Errorf("settle head state snapshot: %w", *errPtr)
	}
	seq1 := b.chain.HeadStateSeq()
	if seq1&1 != 0 {
		return nil, false, nil
	}
	current := b.chain.CurrentBlock()
	if current == nil {
		return nil, false, nil
	}
	headHash := current.Hash()
	headNum := current.Number()
	if cached := b.headDPCache.Load(); cached != nil &&
		cached.stateSeq == seq1 && cached.headHash == headHash && cached.headNum == headNum && cached.headRoot == root &&
		b.chain.HeadStateSeq() == seq1 {
		if errPtr := b.chain.commitErr.Load(); errPtr != nil {
			return nil, false, fmt.Errorf("settle head state snapshot: %w", *errPtr)
		}
		return cached.dp, true, nil
	}
	headRoot, ok, err := b.chain.stateRootForKnownBlockStrict(current)
	if err != nil || !ok || headRoot != root {
		return nil, false, nil
	}
	entry, stable, err := b.loadOrRefreshHeadDPEntry(seq1, headHash, headNum, root)
	if err != nil {
		return nil, false, err
	}
	if !stable {
		return nil, false, nil
	}
	return entry.dp, true, nil
}

// HeadProtocolVersion returns the current head block header version without
// deserializing a full block body from storage.
func (b *TronBackend) HeadProtocolVersion() int32 {
	if b == nil || b.chain == nil {
		return 0
	}
	current := b.CurrentBlock()
	if current == nil || current.Proto() == nil || current.Proto().BlockHeader == nil || current.Proto().BlockHeader.RawData == nil {
		return 0
	}
	return current.Proto().BlockHeader.RawData.Version
}

func (b *TronBackend) headDynamicPropertiesStrict() (*state.DynamicProperties, error) {
	entry, err := b.headDynamicPropertiesEntryStrict()
	if err != nil {
		return nil, err
	}
	return entry.dp, nil
}

func (b *TronBackend) GetChainParameters() ([]tronapi.ChainParameter, error) {
	entry, err := b.headDynamicPropertiesEntryStrict()
	if err != nil {
		return nil, err
	}
	out := make([]tronapi.ChainParameter, len(entry.chainParams))
	copy(out, entry.chainParams)
	return out, nil
}

func (b *TronBackend) GetChainParametersAt(blockNum uint64) ([]tronapi.ChainParameter, error) {
	return b.GetChainParametersAtContext(context.Background(), blockNum)
}

func (b *TronBackend) GetChainParametersAtContext(ctx context.Context, blockNum uint64) ([]tronapi.ChainParameter, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	dynProps, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, state.NewDynamicProperties().Keys())
	if err != nil {
		return nil, fmt.Errorf("reconstruct chain parameters at block %d: %w", blockNum, err)
	}
	return chainParametersFromDynamicProperties(dynProps, b.chain.effectiveGenesisHash() == params.NileGenesisHash), nil
}

func chainParametersFromDynamicProperties(dynProps *state.DynamicProperties, nile bool) []tronapi.ChainParameter {
	if dynProps == nil {
		return nil
	}
	all := dynProps.All()
	keys := state.ChainParameterKeys()
	params := make([]tronapi.ChainParameter, 0, len(keys))
	for _, javaKey := range keys {
		if !nile && (javaKey == "getAllowFnDsa512" || javaKey == "getAllowMlDsa44") {
			continue
		}
		value := all[state.JavaGetterToGoKey(javaKey)]
		if javaKey == "getAdaptiveResourceLimitTargetRatio" {
			// Wallet.getChainParameters exposes the proposal ratio; the stored
			// value includes one day's 1,440-minute normalization factor.
			value /= 24 * 60
		}
		params = append(params, tronapi.ChainParameter{Key: javaKey, Value: value})
	}
	return params
}

func (b *TronBackend) ListWitnesses() ([]*tronapi.WitnessInfo, error) {
	return b.listWitnesses(false)
}

func (b *TronBackend) GetPaginatedNowWitnessList(offset, limit int64) ([]*tronapi.WitnessInfo, error) {
	if offset < 0 || limit <= 0 {
		return nil, nil
	}
	if limit > maxJavaPaginationLimit {
		limit = maxJavaPaginationLimit
	}
	witnesses, err := b.listWitnesses(true)
	if err != nil {
		return nil, err
	}
	return tronapi.WitnessPage(witnesses, offset, limit), nil
}

func (b *TronBackend) listWitnesses(realtime bool) ([]*tronapi.WitnessInfo, error) {
	session, statedb, err := b.openPinnedHeadState()
	if err != nil {
		return nil, err
	}
	defer session.Close()
	witnessAddrs, _, err := statedb.ReadWitnessIndexStrict()
	if err != nil {
		return nil, fmt.Errorf("read witness index at head: %w", err)
	}
	if stateErr := statedb.Error(); stateErr != nil {
		return nil, fmt.Errorf("read witness index at head: %w", stateErr)
	}
	var pendingDeltas map[tcommon.Address]int64
	var sortOptimization bool
	if realtime {
		dp, err := b.headDynamicPropertiesInSession(session, statedb)
		if err != nil {
			return nil, err
		}
		if dp.StateFlag() == 1 {
			return nil, tronapi.ErrWitnessMaintenance
		}
		sortOptimization = dp.ConsensusLogicOptimization()
		pendingDeltas, _, err = pendingVoteDeltasStrict(statedb)
		if err != nil {
			return nil, fmt.Errorf("read pending vote deltas at head: %w", err)
		}
		if stateErr := statedb.Error(); stateErr != nil {
			return nil, fmt.Errorf("read pending vote deltas at head: %w", stateErr)
		}
	}
	activeSet, hasActive, err := statedb.ReadActiveWitnessesStrict()
	if err != nil {
		return nil, fmt.Errorf("read active witnesses at head: %w", err)
	}
	if stateErr := statedb.Error(); stateErr != nil {
		return nil, fmt.Errorf("read active witnesses at head: %w", stateErr)
	}
	if !hasActive && len(witnessAddrs) > 0 {
		return nil, errors.New("read active witnesses at head: active witness schedule missing")
	}
	activeMap := activeWitnessMap(activeSet)

	var result []*tronapi.WitnessInfo
	for _, addr := range witnessAddrs {
		w := statedb.GetWitness(addr)
		if stateErr := statedb.Error(); stateErr != nil {
			return nil, fmt.Errorf("read witness %s at head: %w", addr.Hex(), stateErr)
		}
		if w == nil {
			continue
		}
		result = append(result, &tronapi.WitnessInfo{
			Address:        hex.EncodeToString(addr[:]),
			PubKey:         hex.EncodeToString(w.Proto().GetPubKey()),
			VoteCount:      w.VoteCount() + pendingDeltas[addr],
			URL:            w.URL(),
			IsJobs:         activeMap[addr],
			TotalProduced:  w.TotalProduced(),
			TotalMissed:    w.TotalMissed(),
			LatestBlockNum: w.LatestBlockNum(),
			LatestSlotNum:  w.LatestSlotNum(),
		})
	}
	if stateErr := statedb.Error(); stateErr != nil {
		return nil, fmt.Errorf("list witnesses at head: %w", stateErr)
	}
	if realtime {
		result = sortWitnessInfos(result, sortOptimization)
	}
	return result, nil
}

func (b *TronBackend) ListWitnessesAt(blockNum uint64) ([]*tronapi.WitnessInfo, error) {
	return b.ListWitnessesAtContext(context.Background(), blockNum)
}

func (b *TronBackend) ListWitnessesAtContext(ctx context.Context, blockNum uint64) ([]*tronapi.WitnessInfo, error) {
	return b.listWitnessesAtContext(ctx, blockNum, false)
}

func (b *TronBackend) GetPaginatedNowWitnessListAt(blockNum uint64, offset, limit int64) ([]*tronapi.WitnessInfo, error) {
	return b.GetPaginatedNowWitnessListAtContext(context.Background(), blockNum, offset, limit)
}

func (b *TronBackend) GetPaginatedNowWitnessListAtContext(ctx context.Context, blockNum uint64, offset, limit int64) ([]*tronapi.WitnessInfo, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if offset < 0 || limit <= 0 {
		return nil, nil
	}
	if limit > maxJavaPaginationLimit {
		limit = maxJavaPaginationLimit
	}
	witnesses, err := b.listWitnessesAtContext(ctx, blockNum, true)
	if err != nil {
		return nil, err
	}
	return tronapi.WitnessPage(witnesses, offset, limit), nil
}

func (b *TronBackend) listWitnessesAtContext(ctx context.Context, blockNum uint64, realtime bool) ([]*tronapi.WitnessInfo, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	if err := session.reader.PrefetchWitnessScheduleAt(blockNum); err != nil {
		return nil, err
	}
	witnessAddrs, err := session.reader.WitnessIndexAt(blockNum)
	if err != nil {
		return nil, fmt.Errorf("read witness index at block %d: %w", blockNum, err)
	}
	var pendingDeltas map[tcommon.Address]int64
	var sortOptimization bool
	if realtime {
		dp, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, []string{"consensus_logic_optimization"})
		if err != nil {
			return nil, err
		}
		sortOptimization = dp.ConsensusLogicOptimization()
		pendingDeltas, _, err = session.reader.PendingVoteDeltasAt(blockNum)
		if err != nil {
			return nil, fmt.Errorf("read pending vote deltas at block %d: %w", blockNum, err)
		}
	}
	activeSet, err := session.reader.ActiveWitnessesAt(blockNum)
	if err != nil {
		return nil, fmt.Errorf("read active witnesses at block %d: %w", blockNum, err)
	}
	activeMap := activeWitnessMap(activeSet)

	result := make([]*tronapi.WitnessInfo, 0, len(witnessAddrs))
	const witnessBatchChunk = 512
	for start := 0; start < len(witnessAddrs); start += witnessBatchChunk {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		end := min(len(witnessAddrs), start+witnessBatchChunk)
		chunk := witnessAddrs[start:end]
		if err := session.reader.PrefetchWitnessesAt(chunk, blockNum); err != nil {
			return nil, err
		}
		for _, addr := range chunk {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			w, err := session.reader.WitnessAt(addr, blockNum)
			if err != nil {
				return nil, fmt.Errorf("read witness %s at block %d: %w", addr.Hex(), blockNum, err)
			}
			if w == nil {
				continue
			}
			result = append(result, &tronapi.WitnessInfo{
				Address:        hex.EncodeToString(addr[:]),
				PubKey:         hex.EncodeToString(w.Proto().GetPubKey()),
				VoteCount:      w.VoteCount() + pendingDeltas[addr],
				URL:            w.URL(),
				IsJobs:         activeMap[addr],
				TotalProduced:  w.TotalProduced(),
				TotalMissed:    w.TotalMissed(),
				LatestBlockNum: w.LatestBlockNum(),
				LatestSlotNum:  w.LatestSlotNum(),
			})
		}
	}
	if realtime {
		result = sortWitnessInfos(result, sortOptimization)
	}
	return result, nil
}

func sortWitnessInfos(witnesses []*tronapi.WitnessInfo, sortOptimization bool) []*tronapi.WitnessInfo {
	votes := make([]dpos.WitnessVote, 0, len(witnesses))
	byAddress := make(map[tcommon.Address]*tronapi.WitnessInfo, len(witnesses))
	for _, witness := range witnesses {
		addr := tcommon.BytesToAddress(tcommon.FromHex(witness.Address))
		votes = append(votes, dpos.WitnessVote{Address: addr, Votes: witness.VoteCount})
		byAddress[addr] = witness
	}
	for i, vote := range dpos.SortWitnessesByVotesWithOptimization(votes, sortOptimization) {
		witnesses[i] = byAddress[vote.Address]
	}
	return witnesses
}

func activeWitnessMap(activeSet []tcommon.Address) map[tcommon.Address]bool {
	activeMap := make(map[tcommon.Address]bool, len(activeSet))
	for _, a := range activeSet {
		activeMap[a] = true
	}
	return activeMap
}

func (b *TronBackend) NextMaintenanceTime() (int64, error) {
	dynProps, err := b.headDynamicPropertiesStrict()
	if err != nil {
		return 0, err
	}
	return dynProps.NextMaintenanceTime(), nil
}

func (b *TronBackend) NextMaintenanceTimeAt(blockNum uint64) (int64, error) {
	session, err := b.archiveStateAt(blockNum)
	if err != nil {
		return 0, err
	}
	defer session.Close()

	dynProps, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, []string{"next_maintenance_time"})
	if err != nil {
		return 0, fmt.Errorf("reconstruct next maintenance time at block %d: %w", blockNum, err)
	}
	return dynProps.NextMaintenanceTime(), nil
}

func (b *TronBackend) BuildFreezeBalanceV2Transaction(owner tcommon.Address, amount int64, resource corepb.ResourceCode) (*corepb.Transaction, error) {
	c := &contractpb.FreezeBalanceV2Contract{
		OwnerAddress:  owner[:],
		FrozenBalance: amount,
		Resource:      resource,
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_FreezeBalanceV2Contract, c, 0)
}

func (b *TronBackend) BuildUnfreezeBalanceV2Transaction(owner tcommon.Address, amount int64, resource corepb.ResourceCode) (*corepb.Transaction, error) {
	c := &contractpb.UnfreezeBalanceV2Contract{
		OwnerAddress:    owner[:],
		UnfreezeBalance: amount,
		Resource:        resource,
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_UnfreezeBalanceV2Contract, c, 0)
}

func (b *TronBackend) BuildDelegateResourceTransaction(owner, receiver tcommon.Address, balance int64, resource corepb.ResourceCode, lock bool, lockPeriod int64) (*corepb.Transaction, error) {
	c := &contractpb.DelegateResourceContract{
		OwnerAddress:    owner[:],
		ReceiverAddress: receiver[:],
		Balance:         balance,
		Resource:        resource,
		Lock:            lock,
		LockPeriod:      lockPeriod,
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_DelegateResourceContract, c, 0)
}

func (b *TronBackend) BuildUnDelegateResourceTransaction(owner, receiver tcommon.Address, balance int64, resource corepb.ResourceCode) (*corepb.Transaction, error) {
	c := &contractpb.UnDelegateResourceContract{
		OwnerAddress:    owner[:],
		ReceiverAddress: receiver[:],
		Balance:         balance,
		Resource:        resource,
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_UnDelegateResourceContract, c, 0)
}

func (b *TronBackend) BuildCancelAllUnfreezeV2Transaction(owner tcommon.Address) (*corepb.Transaction, error) {
	c := &contractpb.CancelAllUnfreezeV2Contract{OwnerAddress: owner[:]}
	return b.BuildContractTransaction(corepb.Transaction_Contract_CancelAllUnfreezeV2Contract, c, 0)
}

func (b *TronBackend) BuildWithdrawExpireUnfreezeTransaction(owner tcommon.Address) (*corepb.Transaction, error) {
	c := &contractpb.WithdrawExpireUnfreezeContract{OwnerAddress: owner[:]}
	return b.BuildContractTransaction(corepb.Transaction_Contract_WithdrawExpireUnfreezeContract, c, 0)
}

func (b *TronBackend) BuildVoteWitnessTransaction(owner tcommon.Address, votes map[tcommon.Address]int64) (*corepb.Transaction, error) {
	vs := make([]*contractpb.VoteWitnessContract_Vote, 0, len(votes))
	for addr, count := range votes {
		a := addr
		vs = append(vs, &contractpb.VoteWitnessContract_Vote{
			VoteAddress: a[:],
			VoteCount:   count,
		})
	}
	sort.Slice(vs, func(i, j int) bool {
		return bytes.Compare(vs[i].VoteAddress, vs[j].VoteAddress) < 0
	})
	c := &contractpb.VoteWitnessContract{
		OwnerAddress: owner[:],
		Votes:        vs,
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_VoteWitnessContract, c, 0)
}

func (b *TronBackend) BuildProposalCreateTransaction(owner tcommon.Address, params map[int64]int64) (*corepb.Transaction, error) {
	c := &contractpb.ProposalCreateContract{
		OwnerAddress: owner[:],
		Parameters:   params,
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_ProposalCreateContract, c, 0)
}

func (b *TronBackend) BuildProposalApproveTransaction(owner tcommon.Address, proposalID int64, approve bool) (*corepb.Transaction, error) {
	c := &contractpb.ProposalApproveContract{
		OwnerAddress:  owner[:],
		ProposalId:    proposalID,
		IsAddApproval: approve,
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_ProposalApproveContract, c, 0)
}

func (b *TronBackend) BuildProposalDeleteTransaction(owner tcommon.Address, proposalID int64) (*corepb.Transaction, error) {
	c := &contractpb.ProposalDeleteContract{
		OwnerAddress: owner[:],
		ProposalId:   proposalID,
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_ProposalDeleteContract, c, 0)
}

func (b *TronBackend) ListProposals() ([]*tronapi.ProposalInfo, error) {
	session, sysKV, err := b.openPinnedHeadState()
	if err != nil {
		return nil, err
	}
	defer session.Close()
	ids, _, err := sysKV.ReadProposalIndexStrict()
	if err != nil {
		return nil, fmt.Errorf("read proposal index at head: %w", err)
	}
	result := make([]*tronapi.ProposalInfo, 0, len(ids))
	for _, id := range ids {
		p, ok, err := sysKV.ReadProposalStrict(id)
		if err != nil {
			return nil, fmt.Errorf("read proposal %d at head: %w", id, err)
		}
		if !ok {
			continue
		}
		result = append(result, proposalInfoFromRaw(p))
	}
	if stateErr := sysKV.Error(); stateErr != nil {
		return nil, fmt.Errorf("read proposals at head: %w", stateErr)
	}
	sortProposals(result)
	return result, nil
}

func (b *TronBackend) ListProposalsAt(blockNum uint64) ([]*tronapi.ProposalInfo, error) {
	return b.ListProposalsAtContext(context.Background(), blockNum)
}

func (b *TronBackend) ListProposalsAtContext(ctx context.Context, blockNum uint64) ([]*tronapi.ProposalInfo, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	ids, err := session.reader.ProposalIndexAt(blockNum)
	if err != nil {
		return nil, fmt.Errorf("reconstruct proposal index at block %d: %w", blockNum, err)
	}
	proposals, badID, err := session.reader.ProposalsBatchAt(ids, 0, blockNum)
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("reconstruct proposal %d at block %d: %w", badID, blockNum, err)
	}
	result := make([]*tronapi.ProposalInfo, 0, len(proposals))
	for _, p := range proposals {
		result = append(result, proposalInfoFromRaw(p))
	}
	sortProposals(result)
	return result, nil
}

// The Java stores sort newest first. Break equal-time ties by ID so
// different storage iteration orders yield identical RPC results.
func sortProposals(rows []*tronapi.ProposalInfo) {
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].CreateTime == rows[j].CreateTime {
			return rows[i].ProposalID > rows[j].ProposalID
		}
		return rows[i].CreateTime > rows[j].CreateTime
	})
}

func sortExchanges(rows []*corepb.Exchange) {
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].CreateTime == rows[j].CreateTime {
			return rows[i].ExchangeId > rows[j].ExchangeId
		}
		return rows[i].CreateTime > rows[j].CreateTime
	})
}

func proposalInfoFromRaw(p *rawdb.Proposal) *tronapi.ProposalInfo {
	params := proposalParametersToList(p.Parameters)
	var approvals []string
	if len(p.Approvals) > 0 {
		approvals = make([]string, len(p.Approvals))
		for i, a := range p.Approvals {
			approvals[i] = hex.EncodeToString(a[:])
		}
	}
	stateStr := "PENDING"
	switch p.State {
	case rawdb.ProposalStateApproved:
		stateStr = "APPROVED"
	case rawdb.ProposalStateDisapproved:
		stateStr = "DISAPPROVED"
	case rawdb.ProposalStateCanceled:
		stateStr = "CANCELED"
	}
	return &tronapi.ProposalInfo{
		ProposalID:      p.ID,
		ProposerAddress: hex.EncodeToString(p.Proposer[:]),
		Parameters:      params,
		ExpirationTime:  p.ExpirationTime,
		CreateTime:      p.CreateTime,
		Approvals:       approvals,
		State:           stateStr,
	}
}

// proposalParametersToList converts a Proposal.parameters map to a sorted
// slice of {key, value} entries, matching java-tron's HTTP wire format
// (`[{"key":N,"value":V},...]`). Sorted by key for deterministic output.
func proposalParametersToList(m map[int64]int64) []tronapi.ProposalParameterEntry {
	if len(m) == 0 {
		return []tronapi.ProposalParameterEntry{}
	}
	out := make([]tronapi.ProposalParameterEntry, 0, len(m))
	for k, v := range m {
		out = append(out, tronapi.ProposalParameterEntry{Key: k, Value: v})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

func (b *TronBackend) GetDelegatedResourceV2(from, to tcommon.Address) ([]*tronapi.DelegatedResourceInfo, error) {
	session, statedb, err := b.openPinnedHeadState()
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	defer session.Close()
	resources := make([]*tronapi.DelegatedResourceInfo, 0, 2)
	for _, locked := range []bool{false, true} {
		dr := statedb.ReadDelegatedResourceV2(from, to, locked)
		if stateErr := statedb.Error(); stateErr != nil {
			return nil, fmt.Errorf("read delegated resource v2: %w", stateErr)
		}
		if !nonEmptyDelegatedResource(dr) {
			continue
		}
		resources = append(resources, delegatedResourceInfo(from, to, dr))
	}
	return resources, nil
}

func (b *TronBackend) GetDelegatedResource(from, to tcommon.Address) ([]*tronapi.DelegatedResourceInfo, error) {
	session, statedb, err := b.openPinnedHeadState()
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	defer session.Close()
	dr := statedb.ReadDelegatedResourceLegacy(from, to)
	if stateErr := statedb.Error(); stateErr != nil {
		return nil, fmt.Errorf("read delegated resource: %w", stateErr)
	}
	if !nonEmptyDelegatedResource(dr) {
		return nil, nil
	}
	return []*tronapi.DelegatedResourceInfo{delegatedResourceInfo(from, to, dr)}, nil
}

func (b *TronBackend) GetDelegatedResourceAt(from, to tcommon.Address, blockNum uint64) ([]*tronapi.DelegatedResourceInfo, error) {
	session, err := b.archiveStateAt(blockNum)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	dr, err := readDelegatedResourceLegacyAt(session.reader, from, to, blockNum)
	if err != nil {
		return nil, fmt.Errorf("read delegated resource at block %d: %w", blockNum, err)
	}
	if !nonEmptyDelegatedResource(dr) {
		return nil, nil
	}
	return []*tronapi.DelegatedResourceInfo{delegatedResourceInfo(from, to, dr)}, nil
}

func (b *TronBackend) GetDelegatedResourceV2At(from, to tcommon.Address, blockNum uint64) ([]*tronapi.DelegatedResourceInfo, error) {
	session, err := b.archiveStateAt(blockNum)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	resources := make([]*tronapi.DelegatedResourceInfo, 0, 2)
	for _, locked := range []bool{false, true} {
		dr, err := readDelegatedResourceV2At(session.reader, from, to, locked, blockNum)
		if err != nil {
			return nil, fmt.Errorf("read delegated resource v2 at block %d: %w", blockNum, err)
		}
		if !nonEmptyDelegatedResource(dr) {
			continue
		}
		resources = append(resources, delegatedResourceInfo(from, to, dr))
	}
	return resources, nil
}

func readDelegatedResourceV2At(reader *state.PersistentHistoryReader, from, to tcommon.Address, locked bool, blockNum uint64) (*rawdb.DelegatedResource, error) {
	key := rawdb.DelegatedResourceV2StateKey(from, to, locked)
	data, ok, err := reader.AccountKVAt(tcommon.SystemAccountAddress, kvdomains.SystemDelegation, key, blockNum)
	if err != nil || !ok || len(data) == 0 {
		return nil, err
	}
	dr := &rawdb.DelegatedResource{}
	if err := json.Unmarshal(data, dr); err != nil {
		return nil, err
	}
	return dr, nil
}

func readDelegatedResourceLegacyAt(reader *state.PersistentHistoryReader, from, to tcommon.Address, blockNum uint64) (*rawdb.DelegatedResource, error) {
	key := rawdb.DelegatedResourceStateKey(from, to)
	data, ok, err := reader.AccountKVAt(tcommon.SystemAccountAddress, kvdomains.SystemDelegation, key, blockNum)
	if err != nil || !ok || len(data) == 0 {
		return nil, err
	}
	dr := &rawdb.DelegatedResource{}
	if err := json.Unmarshal(data, dr); err != nil {
		return nil, err
	}
	return dr, nil
}

func readDelegatedResourceAt(reader *state.PersistentHistoryReader, from, to tcommon.Address, blockNum uint64) (*rawdb.DelegatedResource, error) {
	var out *rawdb.DelegatedResource
	mergeKey := func(key []byte) error {
		data, ok, err := reader.AccountKVAt(tcommon.SystemAccountAddress, kvdomains.SystemDelegation, key, blockNum)
		if err != nil || !ok || len(data) == 0 {
			return err
		}
		dr := &rawdb.DelegatedResource{}
		if err := json.Unmarshal(data, dr); err != nil {
			return err
		}
		if out == nil {
			out = &rawdb.DelegatedResource{From: from, To: to}
		}
		out.FrozenBalanceForBandwidth += dr.FrozenBalanceForBandwidth
		out.FrozenBalanceForEnergy += dr.FrozenBalanceForEnergy
		if dr.ExpireTimeForBandwidth > out.ExpireTimeForBandwidth {
			out.ExpireTimeForBandwidth = dr.ExpireTimeForBandwidth
		}
		if dr.ExpireTimeForEnergy > out.ExpireTimeForEnergy {
			out.ExpireTimeForEnergy = dr.ExpireTimeForEnergy
		}
		return nil
	}
	for _, key := range [][]byte{
		rawdb.DelegatedResourceStateKey(from, to),
		rawdb.DelegatedResourceV2StateKey(from, to, false),
		rawdb.DelegatedResourceV2StateKey(from, to, true),
	} {
		if err := mergeKey(key); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func nonEmptyDelegatedResource(dr *rawdb.DelegatedResource) bool {
	return dr != nil &&
		(dr.FrozenBalanceForBandwidth != 0 ||
			dr.FrozenBalanceForEnergy != 0 ||
			dr.ExpireTimeForBandwidth != 0 ||
			dr.ExpireTimeForEnergy != 0)
}

func delegatedResourceInfo(from, to tcommon.Address, dr *rawdb.DelegatedResource) *tronapi.DelegatedResourceInfo {
	return &tronapi.DelegatedResourceInfo{
		FromAddress:               hex.EncodeToString(from[:]),
		ToAddress:                 hex.EncodeToString(to[:]),
		FrozenBalanceForBandwidth: dr.FrozenBalanceForBandwidth,
		FrozenBalanceForEnergy:    dr.FrozenBalanceForEnergy,
		ExpireTimeForBandwidth:    dr.ExpireTimeForBandwidth,
		ExpireTimeForEnergy:       dr.ExpireTimeForEnergy,
	}
}

type directionalDelegationEntry struct {
	addr      []byte
	timestamp int64
}

func sortDirectionalDelegationEntries(entries []directionalDelegationEntry) [][]byte {
	if len(entries) == 0 {
		return nil
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].timestamp != entries[j].timestamp {
			return entries[i].timestamp < entries[j].timestamp
		}
		return bytes.Compare(entries[i].addr, entries[j].addr) < 0
	})
	out := make([][]byte, len(entries))
	for i, e := range entries {
		out[i] = e.addr
	}
	return out
}

func readDirectionalDelegationIndexHead(statedb *state.StateDB, v2 bool, addr tcommon.Address) (fromAccounts, toAccounts [][]byte, err error) {
	fromDir, toDir := rawdb.DrAccIdxV1From, rawdb.DrAccIdxV1To
	if v2 {
		fromDir, toDir = rawdb.DrAccIdxV2From, rawdb.DrAccIdxV2To
	}
	var toEntries []directionalDelegationEntry
	if err := statedb.IterateDrAccountIndex(fromDir, addr[:], func(counterparty []byte, rec *corepb.DelegatedResourceAccountIndex) error {
		toEntries = append(toEntries, directionalDelegationEntry{addr: counterparty, timestamp: rec.GetTimestamp()})
		return nil
	}); err != nil {
		return nil, nil, err
	}
	var fromEntries []directionalDelegationEntry
	if err := statedb.IterateDrAccountIndex(toDir, addr[:], func(counterparty []byte, rec *corepb.DelegatedResourceAccountIndex) error {
		fromEntries = append(fromEntries, directionalDelegationEntry{addr: counterparty, timestamp: rec.GetTimestamp()})
		return nil
	}); err != nil {
		return nil, nil, err
	}
	if stateErr := statedb.Error(); stateErr != nil {
		return nil, nil, stateErr
	}
	return sortDirectionalDelegationEntries(fromEntries), sortDirectionalDelegationEntries(toEntries), nil
}

func (b *TronBackend) readDirectionalDelegationIndexAtSession(ctx context.Context, session *archiveStateSession, v2 bool, addr tcommon.Address, blockNum uint64) (fromAccounts, toAccounts [][]byte, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	var baseHistoryDB rawdb.StateKVHistoryReader
	if hdb, ok := session.txRangeKV.(rawdb.StateKVHistoryReader); ok && hdb != nil {
		baseHistoryDB = hdb
	} else if hdb, ok := session.kv.(rawdb.StateKVHistoryReader); ok && hdb != nil {
		baseHistoryDB = hdb
	}
	if baseHistoryDB == nil {
		return readDirectionalDelegationIndexAt(session.reader, v2, addr, blockNum)
	}
	childCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var historyDB2 rawdb.StateKVHistoryReader = baseHistoryDB
	if session.hotHistory == nil {
		historyDB2 = rawdb.WithStateHistoryQueryTailCache(baseHistoryDB)
	}
	reader2 := state.NewPersistentHistoryReaderWithColdHistory(historyDB2, nil, session.headNum, session.coldHistory)
	if session.hotHistory != nil {
		reader2.SetHotHistoryReader(session.hotHistory)
	}
	reader2.SetContext(childCtx)
	if err := reader2.SetHotHistoryBlockRange(blockNum, session.headNum); err != nil {
		return nil, nil, err
	}

	session.reader.SetContext(childCtx)
	defer session.reader.SetContext(ctx)

	fromDir, toDir := rawdb.DrAccIdxV1From, rawdb.DrAccIdxV1To
	if v2 {
		fromDir, toDir = rawdb.DrAccIdxV2From, rawdb.DrAccIdxV2To
	}
	scanDir := func(reader *state.PersistentHistoryReader, dir rawdb.DrAccIdxDirection) ([]directionalDelegationEntry, error) {
		prefix := rawdb.DrAccountIndexAnchorStatePrefix(dir, addr[:])
		var entries []directionalDelegationEntry
		if err := reader.AccountKVPrefixAt(tcommon.SystemAccountAddress, kvdomains.SystemDelegation, prefix, blockNum, func(key, value []byte) (bool, error) {
			if err := childCtx.Err(); err != nil {
				return false, err
			}
			if len(key) < len(prefix) {
				return true, nil
			}
			rec, err := statecodec.UnmarshalDelegationIndex(value)
			if err != nil {
				return false, fmt.Errorf("decode dr account index entry at block %d: %w", blockNum, err)
			}
			entries = append(entries, directionalDelegationEntry{
				addr:      append([]byte(nil), key[len(prefix):]...),
				timestamp: rec.GetTimestamp(),
			})
			return true, nil
		}); err != nil {
			return nil, err
		}
		return entries, nil
	}

	var (
		toEntries   []directionalDelegationEntry
		fromEntries []directionalDelegationEntry
		toErr       error
		fromErr     error
		wg          sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		toEntries, toErr = scanDir(session.reader, fromDir)
		if toErr != nil {
			cancel()
		}
	}()
	go func() {
		defer wg.Done()
		fromEntries, fromErr = scanDir(reader2, toDir)
		if fromErr != nil {
			cancel()
		}
	}()
	wg.Wait()

	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if toErr != nil && !errors.Is(toErr, context.Canceled) {
		return nil, nil, toErr
	}
	if fromErr != nil && !errors.Is(fromErr, context.Canceled) {
		return nil, nil, fromErr
	}
	if toErr != nil {
		return nil, nil, toErr
	}
	if fromErr != nil {
		return nil, nil, fromErr
	}
	return sortDirectionalDelegationEntries(fromEntries), sortDirectionalDelegationEntries(toEntries), nil
}

func readDirectionalDelegationIndexAt(reader *state.PersistentHistoryReader, v2 bool, addr tcommon.Address, blockNum uint64) (fromAccounts, toAccounts [][]byte, err error) {
	fromDir, toDir := rawdb.DrAccIdxV1From, rawdb.DrAccIdxV1To
	if v2 {
		fromDir, toDir = rawdb.DrAccIdxV2From, rawdb.DrAccIdxV2To
	}
	scanDir := func(dir rawdb.DrAccIdxDirection) ([]directionalDelegationEntry, error) {
		prefix := rawdb.DrAccountIndexAnchorStatePrefix(dir, addr[:])
		var entries []directionalDelegationEntry
		if err := reader.AccountKVPrefixAt(tcommon.SystemAccountAddress, kvdomains.SystemDelegation, prefix, blockNum, func(key, value []byte) (bool, error) {
			if len(key) < len(prefix) {
				return true, nil
			}
			rec, err := statecodec.UnmarshalDelegationIndex(value)
			if err != nil {
				return false, fmt.Errorf("decode dr account index entry at block %d: %w", blockNum, err)
			}
			entries = append(entries, directionalDelegationEntry{
				addr:      append([]byte(nil), key[len(prefix):]...),
				timestamp: rec.GetTimestamp(),
			})
			return true, nil
		}); err != nil {
			return nil, err
		}
		return entries, nil
	}
	toEntries, err := scanDir(fromDir)
	if err != nil {
		return nil, nil, err
	}
	fromEntries, err := scanDir(toDir)
	if err != nil {
		return nil, nil, err
	}
	return sortDirectionalDelegationEntries(fromEntries), sortDirectionalDelegationEntries(toEntries), nil
}

func encodeDelegationIndexHex(addrs [][]byte) []string {
	if len(addrs) == 0 {
		return nil
	}
	out := make([]string, len(addrs))
	for i, a := range addrs {
		out[i] = hex.EncodeToString(a)
	}
	return out
}

func (b *TronBackend) GetDelegatedResourceAccountIndexV2(addr tcommon.Address) (*tronapi.DelegationIndexInfo, error) {
	session, statedb, err := b.openPinnedHeadState()
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	defer session.Close()
	fromAccounts, toAccounts, err := readDirectionalDelegationIndexHead(statedb, true, addr)
	if err != nil {
		return nil, fmt.Errorf("read delegation index v2: %w", err)
	}
	return &tronapi.DelegationIndexInfo{
		Account:      hex.EncodeToString(addr[:]),
		FromAccounts: encodeDelegationIndexHex(fromAccounts),
		ToAccounts:   encodeDelegationIndexHex(toAccounts),
	}, nil
}

func (b *TronBackend) GetDelegatedResourceAccountIndex(addr tcommon.Address) (*corepb.DelegatedResourceAccountIndex, error) {
	session, statedb, err := b.openPinnedHeadState()
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	defer session.Close()
	idx, exists, err := statedb.ReadDrAccountIndexLegacyStrict(addr.Bytes())
	if err != nil {
		return nil, fmt.Errorf("read delegated resource account index: %w", err)
	}
	if stateErr := statedb.Error(); stateErr != nil {
		return nil, fmt.Errorf("read delegated resource account index: %w", stateErr)
	}
	if exists && idx != nil {
		return idx, nil
	}
	// Post-Proposal-69 V1 delegation indices live in directional rows (DrAccIdxV1From/To).
	fromAccounts, toAccounts, err := readDirectionalDelegationIndexHead(statedb, false, addr)
	if err != nil {
		return nil, fmt.Errorf("read delegated resource account index v1 directional: %w", err)
	}
	return &corepb.DelegatedResourceAccountIndex{
		Account:      append([]byte(nil), addr.Bytes()...),
		FromAccounts: fromAccounts,
		ToAccounts:   toAccounts,
	}, nil
}

func (b *TronBackend) GetDelegatedResourceAccountIndexAt(addr tcommon.Address, blockNum uint64) (*corepb.DelegatedResourceAccountIndex, error) {
	session, err := b.archiveStateAt(blockNum)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	idx, err := readDelegatedResourceAccountIndexAt(session.reader, addr, blockNum)
	if err != nil {
		return nil, fmt.Errorf("read delegated resource account index at block %d: %w", blockNum, err)
	}
	if idx != nil {
		return idx, nil
	}
	fromAccounts, toAccounts, err := b.readDirectionalDelegationIndexAtSession(context.Background(), session, false, addr, blockNum)
	if err != nil {
		return nil, fmt.Errorf("read delegated resource account index v1 directional at block %d: %w", blockNum, err)
	}
	return &corepb.DelegatedResourceAccountIndex{
		Account:      append([]byte(nil), addr.Bytes()...),
		FromAccounts: fromAccounts,
		ToAccounts:   toAccounts,
	}, nil
}

func (b *TronBackend) GetDelegatedResourceAccountIndexV2At(addr tcommon.Address, blockNum uint64) (*tronapi.DelegationIndexInfo, error) {
	return b.GetDelegatedResourceAccountIndexV2AtContext(context.Background(), addr, blockNum)
}

func (b *TronBackend) GetDelegatedResourceAccountIndexV2AtContext(ctx context.Context, addr tcommon.Address, blockNum uint64) (*tronapi.DelegationIndexInfo, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	fromAccounts, toAccounts, err := b.readDirectionalDelegationIndexAtSession(ctx, session, true, addr, blockNum)
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("read delegation index v2 at block %d: %w", blockNum, err)
	}
	return &tronapi.DelegationIndexInfo{
		Account:      hex.EncodeToString(addr[:]),
		FromAccounts: encodeDelegationIndexHex(fromAccounts),
		ToAccounts:   encodeDelegationIndexHex(toAccounts),
	}, nil
}

func readDelegatedResourceAccountIndexAt(reader *state.PersistentHistoryReader, addr tcommon.Address, blockNum uint64) (*corepb.DelegatedResourceAccountIndex, error) {
	idx, _, err := state.ReadPagedDelegationIndex(addr.Bytes(), func(key []byte) ([]byte, bool, error) {
		return reader.AccountKVAt(tcommon.SystemAccountAddress, kvdomains.SystemDelegation, key, blockNum)
	})
	return idx, err
}

var delegationCapacityDynamicPropertyKeys = []string{
	"allow_harden_resource_calculation",
	"allow_cancel_all_unfreeze_v2",
	"total_net_limit",
	"total_net_weight",
	"total_energy_current_limit",
	"total_energy_weight",
	"max_delegate_lock_period",
	"unfreeze_delay_days",
}

func (b *TronBackend) CanDelegateResource(addr tcommon.Address, amount int64, resource corepb.ResourceCode) (*tronapi.CanDelegateInfo, error) {
	return b.CanDelegateResourceWithPQ(addr, amount, resource, corepb.PQScheme_UNKNOWN_PQ_SCHEME)
}

func (b *TronBackend) CanDelegateResourceWithPQ(addr tcommon.Address, amount int64, resource corepb.ResourceCode, pqScheme corepb.PQScheme) (*tronapi.CanDelegateInfo, error) {
	session, statedb, err := b.openPinnedHeadState()
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	defer session.Close()
	return b.canDelegateResourceAtHeadSession(addr, amount, resource, pqScheme, statedb, session)
}

func (b *TronBackend) canDelegateResourceAtHeadSession(addr tcommon.Address, amount int64, resource corepb.ResourceCode, pqScheme corepb.PQScheme, statedb *state.StateDB, session *archiveStateSession) (*tronapi.CanDelegateInfo, error) {
	acc := statedb.GetAccount(addr)
	if stateErr := statedb.Error(); stateErr != nil {
		return nil, fmt.Errorf("read account: %w", stateErr)
	}
	if acc == nil {
		return &tronapi.CanDelegateInfo{Balance: amount}, nil
	}
	dp, err := b.loadHeadDynamicPropertiesInSession(statedb, session)
	if err != nil {
		return nil, fmt.Errorf("load dynamic properties: %w", err)
	}
	var headBlock *types.Block
	if session != nil {
		headBlock = session.headBlock
	}
	nowSlot, _ := b.accountResourceNowSlot(headBlock)
	selfFrozen := statedb.GetFrozenV2Amount(addr, resource)
	available := delegation.CalcCanDelegatedMaxSize(statedb, dp, addr, resource, nowSlot, pqScheme)
	if stateErr := statedb.Error(); stateErr != nil {
		return nil, fmt.Errorf("compute delegatable balance: %w", stateErr)
	}
	return &tronapi.CanDelegateInfo{
		MaxSize:         selfFrozen,
		CanDelegateSize: available,
		Balance:         amount,
	}, nil
}

func (b *TronBackend) CanDelegateResourceAt(addr tcommon.Address, amount int64, resource corepb.ResourceCode, blockNum uint64) (*tronapi.CanDelegateInfo, error) {
	return b.CanDelegateResourceWithPQAt(addr, amount, resource, corepb.PQScheme_UNKNOWN_PQ_SCHEME, blockNum)
}

func (b *TronBackend) CanDelegateResourceWithPQAt(addr tcommon.Address, amount int64, resource corepb.ResourceCode, pqScheme corepb.PQScheme, blockNum uint64) (*tronapi.CanDelegateInfo, error) {
	session, err := b.archiveStateAt(blockNum)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	if blockNum == session.headNum {
		statedb, err := b.openStateInSession(session.headRoot, session)
		if err != nil {
			return nil, fmt.Errorf("open head state: %w", err)
		}
		return b.canDelegateResourceAtHeadSession(addr, amount, resource, pqScheme, statedb, session)
	}

	acc, err := session.reader.AccountAtDomains(addr, blockNum,
		kvdomains.AccountFrozenV2Aux,
		kvdomains.AccountFrozenBandwidthAux,
		kvdomains.AccountResourceAux,
	)
	if err != nil {
		return nil, fmt.Errorf("reconstruct account at block %d: %w", blockNum, err)
	}
	if acc == nil {
		return &tronapi.CanDelegateInfo{Balance: amount}, nil
	}
	dp, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, delegationCapacityDynamicPropertyKeys)
	if err != nil {
		return nil, fmt.Errorf("reconstruct dynamic properties at block %d: %w", blockNum, err)
	}
	block, err := session.blockHeaderByNumber(b, blockNum)
	if err != nil {
		return nil, fmt.Errorf("load block header %d: %w", blockNum, err)
	}
	nowSlot, _ := b.accountResourceNowSlot(block)
	selfFrozen := acc.GetFrozenV2Amount(resource)
	available := delegation.CalcCanDelegatedMaxSizeFromAccount(acc, dp, resource, nowSlot, pqScheme)
	return &tronapi.CanDelegateInfo{
		MaxSize:         selfFrozen,
		CanDelegateSize: available,
		Balance:         amount,
	}, nil
}

func (b *TronBackend) GetCanWithdrawUnfreezeAmount(addr tcommon.Address, timestamp int64) (*tronapi.CanWithdrawUnfreezeInfo, error) {
	if timestamp < 0 {
		return &tronapi.CanWithdrawUnfreezeInfo{Amount: 0}, nil
	}
	session, statedb, err := b.openPinnedHeadState()
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	defer session.Close()
	acc := statedb.GetAccount(addr)
	if stateErr := statedb.Error(); stateErr != nil {
		return nil, fmt.Errorf("read account: %w", stateErr)
	}
	if acc == nil {
		return &tronapi.CanWithdrawUnfreezeInfo{Amount: 0}, nil
	}
	if timestamp == 0 && session.headBlock != nil {
		timestamp = session.headBlock.Timestamp()
	}
	return canWithdrawUnfreezeAmountFromAccount(acc, timestamp), nil
}

func (b *TronBackend) GetCanWithdrawUnfreezeAmountAt(addr tcommon.Address, timestamp int64, blockNum uint64) (*tronapi.CanWithdrawUnfreezeInfo, error) {
	session, err := b.archiveStateAt(blockNum)
	if err != nil {
		return nil, err
	}
	defer session.Close()
	if timestamp < 0 {
		return &tronapi.CanWithdrawUnfreezeInfo{Amount: 0}, nil
	}
	acc, err := session.reader.AccountAtDomains(addr, blockNum, kvdomains.AccountUnfrozenV2Aux)
	if err != nil {
		return nil, fmt.Errorf("reconstruct account at block %d: %w", blockNum, err)
	}
	if acc == nil {
		return &tronapi.CanWithdrawUnfreezeInfo{Amount: 0}, nil
	}
	if timestamp == 0 {
		block, err := session.blockHeaderByNumber(b, blockNum)
		if err != nil {
			return nil, fmt.Errorf("load block header %d: %w", blockNum, err)
		}
		if block != nil {
			timestamp = block.Timestamp()
		}
	}
	return canWithdrawUnfreezeAmountFromAccount(acc, timestamp), nil
}

func canWithdrawUnfreezeAmountFromAccount(acc *types.Account, timestamp int64) *tronapi.CanWithdrawUnfreezeInfo {
	if acc == nil || timestamp < 0 {
		return &tronapi.CanWithdrawUnfreezeInfo{Amount: 0}
	}
	var total int64
	for _, u := range acc.UnfrozenV2() {
		if u.UnfreezeExpireTime <= timestamp {
			total += u.UnfreezeAmount
		}
	}
	return &tronapi.CanWithdrawUnfreezeInfo{Amount: total}
}

func (b *TronBackend) GetAvailableUnfreezeCount(addr tcommon.Address) (*tronapi.AvailableUnfreezeCountInfo, error) {
	session, statedb, err := b.openPinnedHeadState()
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	defer session.Close()
	acc := statedb.GetAccount(addr)
	if stateErr := statedb.Error(); stateErr != nil {
		return nil, fmt.Errorf("read account: %w", stateErr)
	}
	var now int64
	if session.headBlock != nil {
		now = session.headBlock.Timestamp()
	}
	return availableUnfreezeCountFromAccount(acc, now), nil
}

func (b *TronBackend) GetAvailableUnfreezeCountAt(addr tcommon.Address, blockNum uint64) (*tronapi.AvailableUnfreezeCountInfo, error) {
	session, err := b.archiveStateAt(blockNum)
	if err != nil {
		return nil, err
	}
	defer session.Close()
	acc, err := session.reader.AccountAtDomains(addr, blockNum, kvdomains.AccountUnfrozenV2Aux)
	if err != nil {
		return nil, fmt.Errorf("reconstruct account at block %d: %w", blockNum, err)
	}
	if acc == nil {
		return &tronapi.AvailableUnfreezeCountInfo{Count: 0}, nil
	}
	block, err := session.blockHeaderByNumber(b, blockNum)
	if err != nil {
		return nil, fmt.Errorf("load block header %d: %w", blockNum, err)
	}
	var now int64
	if block != nil {
		now = block.Timestamp()
	}
	return availableUnfreezeCountFromAccount(acc, now), nil
}

func availableUnfreezeCountFromAccount(acc *types.Account, now int64) *tronapi.AvailableUnfreezeCountInfo {
	const maxUnfreezeSlots = 32
	if acc == nil {
		return &tronapi.AvailableUnfreezeCountInfo{Count: 0}
	}
	var active int64
	for _, u := range acc.UnfrozenV2() {
		if u.UnfreezeExpireTime > now {
			active++
		}
	}
	count := int64(maxUnfreezeSlots) - active
	if count < 0 {
		count = 0
	}
	return &tronapi.AvailableUnfreezeCountInfo{Count: count}
}

var rewardDynamicPropertyKeys = []string{
	"change_delegation",
	"current_cycle_number",
	"new_reward_algorithm_effective_cycle",
	"allow_old_reward_opt",
}

func rewardVoteEntriesFromPB(votes []*corepb.Vote) []reward.VoteEntry {
	if len(votes) == 0 {
		return nil
	}
	out := make([]reward.VoteEntry, len(votes))
	for i, v := range votes {
		out[i] = reward.VoteEntry{
			Witness: tcommon.BytesToAddress(v.VoteAddress),
			Count:   v.VoteCount,
		}
	}
	return out
}

func rewardVoteEntriesFromNative(votes []statecodec.AccountVote) []reward.VoteEntry {
	if len(votes) == 0 {
		return nil
	}
	out := make([]reward.VoteEntry, len(votes))
	for i, v := range votes {
		out[i] = reward.VoteEntry{
			Witness: tcommon.BytesToAddress(v.VoteAddress),
			Count:   v.VoteCount,
		}
	}
	return out
}

type historicalRewardReader struct {
	reader   *state.PersistentHistoryReader
	blockNum uint64
	ctx      context.Context
	values   map[string][]byte
	loaded   map[string]struct{}
	err      error
}

type rewardPrefetchSegment struct {
	votes      []reward.VoteEntry
	beginCycle int64
	endCycle   int64
}

func (r *historicalRewardReader) recordErr(err error) {
	if err != nil && r.err == nil {
		r.err = err
	}
}

func (r *historicalRewardReader) prefetchKeys(keys [][]byte) {
	if r.err != nil || len(keys) == 0 {
		return
	}
	const rewardBatchChunk = 512
	pending := make([][]byte, 0, len(keys))
	seen := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		ks := string(k)
		if _, done := r.loaded[ks]; done {
			continue
		}
		if _, dup := seen[ks]; dup {
			continue
		}
		seen[ks] = struct{}{}
		pending = append(pending, k)
	}
	if len(pending) == 0 {
		return
	}
	if r.loaded == nil {
		r.loaded = make(map[string]struct{}, len(pending))
	}
	if r.values == nil {
		r.values = make(map[string][]byte, len(pending))
	}
	for start := 0; start < len(pending); start += rewardBatchChunk {
		if r.ctx != nil {
			if err := r.ctx.Err(); err != nil {
				r.recordErr(err)
				return
			}
		}
		end := min(len(pending), start+rewardBatchChunk)
		chunk := pending[start:end]
		vals, err := r.reader.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemReward, chunk, r.blockNum)
		if err != nil {
			r.recordErr(err)
			return
		}
		for _, k := range chunk {
			ks := string(k)
			r.loaded[ks] = struct{}{}
			if val, ok := vals[ks]; ok {
				r.values[ks] = val
			}
		}
	}
}

func (r *historicalRewardReader) prefetchSegments(dp *state.DynamicProperties, segments ...rewardPrefetchSegment) {
	if r.err != nil || dp == nil {
		return
	}
	const rewardBatchChunk = 512
	newAlgoCycle := dp.NewRewardAlgorithmEffectiveCycle()
	allowOldOpt := dp.AllowOldRewardOpt()

	type oldPair struct {
		cycle   int64
		witness tcommon.Address
		key     []byte
	}
	var (
		viKeys   [][]byte
		oldPairs []oldPair
	)
	flushOldPairs := func() {
		if len(oldPairs) == 0 || r.err != nil {
			return
		}
		rewardKeys := make([][]byte, len(oldPairs))
		for i, p := range oldPairs {
			rewardKeys[i] = p.key
		}
		r.prefetchKeys(rewardKeys)
		if r.err != nil {
			return
		}
		var voteKeys [][]byte
		for _, p := range oldPairs {
			raw, ok := r.values[string(p.key)]
			if !ok || len(raw) != 8 {
				continue
			}
			totalReward := int64(binary.BigEndian.Uint64(raw))
			if (allowOldOpt && totalReward != 0) || (!allowOldOpt && totalReward > 0) {
				voteKeys = append(voteKeys, rawdb.CycleVoteStateKey(p.cycle, p.witness[:]))
			}
		}
		r.prefetchKeys(voteKeys)
		oldPairs = oldPairs[:0]
	}

	for _, seg := range segments {
		if seg.beginCycle >= seg.endCycle || len(seg.votes) == 0 {
			continue
		}
		witnesses := make([]tcommon.Address, 0, len(seg.votes))
		seenW := make(map[tcommon.Address]struct{}, len(seg.votes))
		for _, v := range seg.votes {
			if _, dup := seenW[v.Witness]; dup {
				continue
			}
			seenW[v.Witness] = struct{}{}
			witnesses = append(witnesses, v.Witness)
		}
		begin := seg.beginCycle
		if begin < newAlgoCycle {
			oldEnd := seg.endCycle
			if newAlgoCycle < oldEnd {
				oldEnd = newAlgoCycle
			}
			for cycle := begin; cycle < oldEnd; cycle++ {
				if r.ctx != nil {
					if err := r.ctx.Err(); err != nil {
						r.recordErr(err)
						return
					}
				}
				for _, w := range witnesses {
					oldPairs = append(oldPairs, oldPair{
						cycle:   cycle,
						witness: w,
						key:     rawdb.CycleRewardStateKey(cycle, w[:]),
					})
					if len(oldPairs) >= rewardBatchChunk {
						flushOldPairs()
						if r.err != nil {
							return
						}
					}
				}
			}
			begin = oldEnd
		}
		if begin < seg.endCycle {
			for _, w := range witnesses {
				viKeys = append(viKeys,
					rawdb.WitnessVIStateKey(begin-1, w[:]),
					rawdb.WitnessVIStateKey(seg.endCycle-1, w[:]),
				)
			}
		}
	}
	flushOldPairs()
	if r.err != nil {
		return
	}
	r.prefetchKeys(viKeys)
}

func (r *historicalRewardReader) readKV(key []byte) ([]byte, bool, error) {
	if _, ok := r.loaded[string(key)]; ok {
		val, exists := r.values[string(key)]
		return val, exists, nil
	}
	return r.reader.AccountKVAt(tcommon.SystemAccountAddress, kvdomains.SystemReward, key, r.blockNum)
}

func (r *historicalRewardReader) readInt64(key []byte, missing int64, label string) int64 {
	if r.err != nil {
		return missing
	}
	raw, ok, err := r.readKV(key)
	if err != nil {
		r.recordErr(fmt.Errorf("read %s at block %d: %w", label, r.blockNum, err))
		return missing
	}
	if !ok {
		return missing
	}
	if len(raw) != 8 {
		r.recordErr(fmt.Errorf("decode %s at block %d: length %d, want 8", label, r.blockNum, len(raw)))
		return missing
	}
	return int64(binary.BigEndian.Uint64(raw))
}

func (r *historicalRewardReader) ReadCycleReward(cycle int64, addr []byte) int64 {
	return r.readInt64(rawdb.CycleRewardStateKey(cycle, addr), 0, "cycle reward")
}

func (r *historicalRewardReader) ReadCycleVote(cycle int64, addr []byte) int64 {
	return r.readInt64(rawdb.CycleVoteStateKey(cycle, addr), rawdb.RewardRemark, "cycle vote")
}

func (r *historicalRewardReader) ReadWitnessVI(cycle int64, addr []byte) *big.Int {
	if r.err != nil {
		return new(big.Int)
	}
	raw, ok, err := r.readKV(rawdb.WitnessVIStateKey(cycle, addr))
	if err != nil {
		r.recordErr(fmt.Errorf("read witness VI at block %d: %w", r.blockNum, err))
		return new(big.Int)
	}
	if !ok || len(raw) == 0 {
		return new(big.Int)
	}
	return new(big.Int).SetBytes(raw)
}

func (r *historicalRewardReader) readBeginCycle(addr []byte) int64 {
	return r.readInt64(rawdb.BeginCycleStateKey(addr), 0, "begin cycle")
}

func (r *historicalRewardReader) readEndCycle(addr []byte) int64 {
	return r.readInt64(rawdb.EndCycleStateKey(addr), rawdb.RewardRemark, "end cycle")
}

func (r *historicalRewardReader) readCycleAccountVoteVotes(cycle int64, addr []byte) []reward.VoteEntry {
	if r.err != nil {
		return nil
	}
	raw, ok, err := r.readKV(rawdb.CycleAccountVoteStateKey(cycle, addr))
	if err != nil {
		r.recordErr(fmt.Errorf("read cycle account vote at block %d: %w", r.blockNum, err))
		return nil
	}
	if !ok || len(raw) == 0 {
		return nil
	}
	votes, _, err := statecodec.ReadAccountVotes(raw)
	if err != nil {
		r.recordErr(fmt.Errorf("decode cycle account vote at block %d: %w", r.blockNum, err))
		return nil
	}
	return rewardVoteEntriesFromNative(votes)
}

func (b *TronBackend) GetReward(addr tcommon.Address) (*tronapi.RewardInfo, error) {
	session, statedb, err := b.openPinnedHeadState()
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	defer session.Close()
	return b.getRewardAtHeadSession(addr, statedb, session)
}

func (b *TronBackend) getRewardAtHeadSession(addr tcommon.Address, statedb *state.StateDB, session *archiveStateSession) (*tronapi.RewardInfo, error) {
	exists := statedb.Exist(addr)
	if stateErr := statedb.Error(); stateErr != nil {
		return nil, fmt.Errorf("read reward: %w", stateErr)
	}
	if !exists {
		return &tronapi.RewardInfo{}, nil
	}
	allowance := statedb.GetAllowance(addr)
	if stateErr := statedb.Error(); stateErr != nil {
		return nil, fmt.Errorf("read reward: %w", stateErr)
	}
	dp, err := b.loadHeadDynamicPropertiesInSession(statedb, session)
	if err != nil {
		return nil, fmt.Errorf("load reward dynamic properties: %w", err)
	}
	if dp == nil || !dp.ChangeDelegation() {
		return &tronapi.RewardInfo{Reward: 0}, nil
	}
	currentCycle := dp.CurrentCycleNumber()
	beginCycle, _, err := statedb.ReadBeginCycleStrict(addr[:])
	if err != nil {
		return nil, fmt.Errorf("read begin cycle: %w", err)
	}
	endCycle, _, err := statedb.ReadEndCycleStrict(addr[:])
	if err != nil {
		return nil, fmt.Errorf("read end cycle: %w", err)
	}
	if beginCycle > currentCycle {
		return &tronapi.RewardInfo{Reward: allowance}, nil
	}
	var pending int64
	if beginCycle+1 == endCycle && beginCycle < currentCycle {
		if votes := rewardVoteEntriesFromNative(statedb.ReadCycleAccountVoteVotes(beginCycle, addr[:])); len(votes) > 0 {
			pending += reward.ComputeVoterReward(statedb, dp, votes, beginCycle, endCycle)
		}
		if stateErr := statedb.Error(); stateErr != nil {
			return nil, fmt.Errorf("compute snapshot reward: %w", stateErr)
		}
		beginCycle++
	}
	endCycle = currentCycle
	currentVotes := rewardVoteEntriesFromPB(statedb.GetVotes(addr))
	if stateErr := statedb.Error(); stateErr != nil {
		return nil, fmt.Errorf("read reward votes: %w", stateErr)
	}
	if len(currentVotes) > 0 && beginCycle < endCycle {
		pending += reward.ComputeVoterReward(statedb, dp, currentVotes, beginCycle, endCycle)
		if stateErr := statedb.Error(); stateErr != nil {
			return nil, fmt.Errorf("compute voter reward: %w", stateErr)
		}
	}
	return &tronapi.RewardInfo{Reward: allowance + pending}, nil
}

// GetRewardAt returns the claimable reward (allowance + unsettled Reward V2
// voter reward) at the bound block for /walletsolidity/, /walletpbft/, and
// /walletarchive/ variants.
func (b *TronBackend) GetRewardAt(addr tcommon.Address, blockNum uint64) (*tronapi.RewardInfo, error) {
	return b.GetRewardAtContext(context.Background(), addr, blockNum)
}

func (b *TronBackend) GetRewardAtContext(ctx context.Context, addr tcommon.Address, blockNum uint64) (*tronapi.RewardInfo, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()
	if blockNum == session.headNum {
		statedb, err := b.openStateInSession(session.headRoot, session)
		if err != nil {
			return nil, fmt.Errorf("open head state: %w", err)
		}
		return b.getRewardAtHeadSession(addr, statedb, session)
	}
	acc, err := session.reader.AccountAtDomains(addr, blockNum, kvdomains.AccountVotesAux)
	if err != nil {
		return nil, fmt.Errorf("reconstruct reward at block %d: %w", blockNum, err)
	}
	if acc == nil {
		return &tronapi.RewardInfo{}, nil
	}
	allowance := acc.Allowance()
	dp, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, rewardDynamicPropertyKeys)
	if err != nil {
		return nil, fmt.Errorf("reconstruct reward dynamic properties at block %d: %w", blockNum, err)
	}
	if dp == nil || !dp.ChangeDelegation() {
		return &tronapi.RewardInfo{Reward: 0}, nil
	}
	hr := &historicalRewardReader{reader: session.reader, blockNum: blockNum, ctx: ctx}
	hr.prefetchKeys([][]byte{
		rawdb.BeginCycleStateKey(addr[:]),
		rawdb.EndCycleStateKey(addr[:]),
	})
	currentCycle := dp.CurrentCycleNumber()
	beginCycle := hr.readBeginCycle(addr[:])
	endCycle := hr.readEndCycle(addr[:])
	if hr.err != nil {
		return nil, hr.err
	}
	if beginCycle > currentCycle {
		return &tronapi.RewardInfo{Reward: allowance}, nil
	}
	var (
		snapshotVotes []reward.VoteEntry
		hasSnapshot   bool
		snapshotBegin int64
		snapshotEnd   int64
	)
	if beginCycle+1 == endCycle && beginCycle < currentCycle {
		snapshotVotes = hr.readCycleAccountVoteVotes(beginCycle, addr[:])
		if hr.err != nil {
			return nil, hr.err
		}
		hasSnapshot = true
		snapshotBegin = beginCycle
		snapshotEnd = endCycle
		beginCycle++
	}
	endCycle = currentCycle
	currentVotes := rewardVoteEntriesFromPB(acc.Votes())

	var segments []rewardPrefetchSegment
	if hasSnapshot && len(snapshotVotes) > 0 {
		segments = append(segments, rewardPrefetchSegment{
			votes:      snapshotVotes,
			beginCycle: snapshotBegin,
			endCycle:   snapshotEnd,
		})
	}
	if len(currentVotes) > 0 && beginCycle < endCycle {
		segments = append(segments, rewardPrefetchSegment{
			votes:      currentVotes,
			beginCycle: beginCycle,
			endCycle:   endCycle,
		})
	}
	if len(segments) > 0 {
		hr.prefetchSegments(dp, segments...)
		if hr.err != nil {
			return nil, hr.err
		}
	}

	var pending int64
	if hasSnapshot && len(snapshotVotes) > 0 {
		pending += reward.ComputeVoterReward(hr, dp, snapshotVotes, snapshotBegin, snapshotEnd)
		if hr.err != nil {
			return nil, hr.err
		}
	}
	if len(currentVotes) > 0 && beginCycle < endCycle {
		pending += reward.ComputeVoterReward(hr, dp, currentVotes, beginCycle, endCycle)
		if hr.err != nil {
			return nil, hr.err
		}
	}
	return &tronapi.RewardInfo{Reward: allowance + pending}, nil
}

func (b *TronBackend) rewardAtRoot(addr tcommon.Address, root tcommon.Hash) (*tronapi.RewardInfo, error) {
	statedb, err := b.chain.openState(root)
	if err != nil {
		return nil, fmt.Errorf("open state: %w", err)
	}
	return &tronapi.RewardInfo{Reward: statedb.GetAllowance(addr)}, nil
}

func (b *TronBackend) GetTransactionFromPending(txID string) (*corepb.Transaction, error) {
	if len(txID) != 2*tcommon.HashLength {
		return nil, errors.New("transaction ID must be 64 hex digits")
	}
	var hash tcommon.Hash
	if _, err := hex.Decode(hash[:], []byte(txID)); err != nil {
		return nil, fmt.Errorf("invalid transaction ID: %w", err)
	}
	if tx := b.pendingByCanonicalID(hash); tx != nil {
		return types.NormalizeJavaTransactionProtoCopy(tx.Proto()), nil
	}
	return nil, fmt.Errorf("transaction not found")
}

func (b *TronBackend) pendingByCanonicalID(hash tcommon.Hash) *types.Transaction {
	if b.pool == nil {
		return nil
	}
	if tx := b.pool.Get(hash); tx != nil && types.CanonicalJavaTransactionHash(tx) == hash {
		return tx
	}
	for _, tx := range b.pool.Pending() {
		if tx != nil && types.CanonicalJavaTransactionHash(tx) == hash {
			return tx
		}
	}
	return nil
}

func (b *TronBackend) GetTransactionListFromPending() ([]*corepb.Transaction, error) {
	if b.pool == nil {
		return nil, nil
	}
	txs := b.pool.Pending()
	result := make([]*corepb.Transaction, len(txs))
	for i, tx := range txs {
		result[i] = tx.Proto()
	}
	return result, nil
}

// GetPendingTransactionIDs returns canonical 64-hex transaction IDs from the
// pending pool without cloning full Transaction protobuf trees.
func (b *TronBackend) GetPendingTransactionIDs() ([]string, error) {
	if b.pool == nil {
		return nil, nil
	}
	txs := b.pool.Pending()
	ids := make([]string, 0, len(txs))
	for _, tx := range txs {
		if tx == nil {
			continue
		}
		ids = append(ids, types.CanonicalJavaTransactionHash(tx).Hex())
	}
	return ids, nil
}

func (b *TronBackend) ListNodes() ([]*tronapi.PeerInfo, error) {
	if b.peersFunc == nil {
		return []*tronapi.PeerInfo{}, nil
	}
	return b.peersFunc(), nil
}

// firstAssetTokenID is the first TRC10 token id ever assignable: genesis
// token_id_num is 1_000_000 and AssetIssueActuator pre-increments before
// assigning, so ids start at 1_000_001. The rooted enumeration walks
// [firstAssetTokenID, token_id_num] because the KV trie cannot be prefix-scanned.
const firstAssetTokenID int64 = 1_000_001

func (b *TronBackend) loadAssetRecoveryContextAtHead(session *archiveStateSession, statedb *state.StateDB) (*state.DynamicProperties, int64, error) {
	dp, err := b.loadHeadDynamicPropertiesInSession(statedb, session)
	if err != nil {
		return nil, 0, err
	}
	var blockTs int64
	if session != nil && session.headBlock != nil {
		blockTs = session.headBlock.Timestamp()
	}
	return dp, blockTs, nil
}

func (b *TronBackend) GetAssetIssueByID(id int64) (*contractpb.AssetIssueContract, error) {
	session, err := b.openPinnedHeadSession(context.Background())
	if err != nil {
		return nil, err
	}
	defer session.Close()
	sysKV, err := b.openStateInSession(session.headRoot, session)
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	asset, _, err := sysKV.ReadAssetIssueStrict(id)
	if err != nil {
		return nil, fmt.Errorf("read asset issue id %d at head: %w", id, err)
	}
	if asset == nil || asset.PublicFreeAssetNetUsage <= 0 {
		return asset, nil
	}
	dp, blockTs, err := b.loadAssetRecoveryContextAtHead(session, sysKV)
	if err != nil {
		return nil, fmt.Errorf("load asset dynamic properties at head: %w", err)
	}
	return recoverAssetIssuePublicNetClone(asset, blockTs, b.chain.GenesisTimestamp(), dp), nil
}

func (b *TronBackend) GetAssetIssueByIDAt(id int64, blockNum uint64) (*contractpb.AssetIssueContract, error) {
	session, err := b.archiveStateAt(blockNum)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	asset, err := session.reader.AssetIssueAt(id, blockNum)
	if err != nil {
		return nil, fmt.Errorf("read asset issue id %d at block %d: %w", id, blockNum, err)
	}
	if asset == nil || asset.PublicFreeAssetNetUsage <= 0 {
		return asset, nil
	}
	block, err := session.blockHeaderByNumber(b, blockNum)
	if err != nil {
		return nil, fmt.Errorf("load block header %d: %w", blockNum, err)
	}
	dp, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, assetDynamicPropertyKeys)
	if err != nil {
		return nil, fmt.Errorf("reconstruct asset dynamic properties at block %d: %w", blockNum, err)
	}
	return recoverAssetIssuePublicNetClone(asset, block.Timestamp(), b.chain.GenesisTimestamp(), dp), nil
}

func (b *TronBackend) GetAssetIssueByName(name []byte) (*contractpb.AssetIssueContract, error) {
	session, err := b.openPinnedHeadSession(context.Background())
	if err != nil {
		return nil, err
	}
	defer session.Close()
	sysKV, err := b.openStateInSession(session.headRoot, session)
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	dp, blockTs, err := b.loadAssetRecoveryContextAtHead(session, sysKV)
	if err != nil {
		return nil, fmt.Errorf("load asset dynamic properties at head: %w", err)
	}
	if !dp.AllowSameTokenName() {
		asset, _, err := sysKV.ReadAssetIssueByNameStrict(name)
		if err != nil {
			return nil, fmt.Errorf("read legacy asset issue name %q at head: %w", string(name), err)
		}
		return recoverAssetIssuePublicNetClone(asset, blockTs, b.chain.GenesisTimestamp(), dp), nil
	}
	match, err := sysKV.FindAssetIssueV2ByNameStrict(firstAssetTokenID, dp.TokenIdNum(), name)
	if err != nil {
		if errors.Is(err, state.ErrNonUniqueAsset) {
			return nil, tronapi.ErrNonUniqueAsset
		}
		return nil, fmt.Errorf("read asset issue v2 by name at head: %w", err)
	}
	return recoverAssetIssuePublicNetClone(match, blockTs, b.chain.GenesisTimestamp(), dp), nil
}

func (b *TronBackend) GetAssetIssueByNameAt(name []byte, blockNum uint64) (*contractpb.AssetIssueContract, error) {
	return b.GetAssetIssueByNameAtContext(context.Background(), name, blockNum)
}

func (b *TronBackend) GetAssetIssueByNameAtContext(ctx context.Context, name []byte, blockNum uint64) (*contractpb.AssetIssueContract, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	dynProps, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, assetDynamicPropertyKeys)
	if err != nil {
		return nil, fmt.Errorf("reconstruct asset dynamic properties at block %d: %w", blockNum, err)
	}
	var match *contractpb.AssetIssueContract
	if !dynProps.AllowSameTokenName() {
		asset, err := session.reader.AssetIssueByNameAt(name, blockNum)
		if err != nil {
			return nil, fmt.Errorf("read legacy asset issue name %q at block %d: %w", string(name), blockNum, err)
		}
		match = asset
	} else {
		asset, err := session.reader.FindAssetIssueV2ByNameAt(firstAssetTokenID, dynProps.TokenIdNum(), name, blockNum)
		if err != nil {
			if ctx != nil && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if errors.Is(err, state.ErrNonUniqueAsset) {
				return nil, tronapi.ErrNonUniqueAsset
			}
			return nil, fmt.Errorf("read asset issue list at block %d: %w", blockNum, err)
		}
		match = asset
	}
	if match == nil || match.PublicFreeAssetNetUsage <= 0 {
		return match, nil
	}
	block, err := session.blockHeaderByNumber(b, blockNum)
	if err != nil {
		return nil, fmt.Errorf("load block header %d: %w", blockNum, err)
	}
	return recoverAssetIssuePublicNetClone(match, block.Timestamp(), b.chain.GenesisTimestamp(), dynProps), nil
}

func (b *TronBackend) GetAssetIssueList() ([]*contractpb.AssetIssueContract, error) {
	return b.listAssetsAtHead()
}

func (b *TronBackend) GetAssetIssueListAt(blockNum uint64) ([]*contractpb.AssetIssueContract, error) {
	return b.GetAssetIssueListAtContext(context.Background(), blockNum)
}

func (b *TronBackend) GetAssetIssueListAtContext(ctx context.Context, blockNum uint64) ([]*contractpb.AssetIssueContract, error) {
	return b.listAssetsAtContext(ctx, blockNum)
}

func (b *TronBackend) GetAssetIssueListByNameContext(ctx context.Context, name []byte) ([]*contractpb.AssetIssueContract, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	session, err := b.openPinnedHeadSession(ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()
	sysKV, err := b.openStateInSession(session.headRoot, session)
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	dp, blockTs, err := b.loadAssetRecoveryContextAtHead(session, sysKV)
	if err != nil {
		return nil, fmt.Errorf("load asset dynamic properties at head: %w", err)
	}
	var assets []*contractpb.AssetIssueContract
	if !dp.AllowSameTokenName() {
		asset, ok, err := sysKV.ReadAssetIssueByNameStrict(name)
		if err != nil {
			return nil, fmt.Errorf("read legacy asset issue by name at head: %w", err)
		}
		if ok && asset != nil {
			assets = []*contractpb.AssetIssueContract{asset}
		}
	} else {
		assets, err = sysKV.ListAssetsV2ByNameStrict(firstAssetTokenID, dp.TokenIdNum(), name)
		if err != nil {
			return nil, fmt.Errorf("read asset issue v2 list by name at head: %w", err)
		}
	}
	return recoverAssetIssueSlicePublicNet(assets, blockTs, b.chain.GenesisTimestamp(), dp), nil
}

func (b *TronBackend) GetAssetIssueListByNameAtContext(ctx context.Context, name []byte, blockNum uint64) ([]*contractpb.AssetIssueContract, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	dynProps, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, assetDynamicPropertyKeys)
	if err != nil {
		return nil, fmt.Errorf("reconstruct asset dynamic properties at block %d: %w", blockNum, err)
	}
	var assets []*contractpb.AssetIssueContract
	if !dynProps.AllowSameTokenName() {
		asset, err := session.reader.AssetIssueByNameAt(name, blockNum)
		if err != nil {
			if ctx != nil && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("read legacy asset issue by name at block %d: %w", blockNum, err)
		}
		if asset != nil {
			assets = []*contractpb.AssetIssueContract{asset}
		}
	} else {
		assets, err = session.reader.ListAssetsV2ByNameAt(firstAssetTokenID, dynProps.TokenIdNum(), name, blockNum)
		if err != nil {
			if ctx != nil && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("read asset issue v2 list by name at block %d: %w", blockNum, err)
		}
	}
	hasPublicUsage := false
	for _, asset := range assets {
		if asset != nil && asset.PublicFreeAssetNetUsage > 0 {
			hasPublicUsage = true
			break
		}
	}
	if !hasPublicUsage {
		return assets, nil
	}
	block, err := session.blockHeaderByNumber(b, blockNum)
	if err != nil {
		return nil, fmt.Errorf("load block header %d: %w", blockNum, err)
	}
	return recoverAssetIssueSlicePublicNet(assets, block.Timestamp(), b.chain.GenesisTimestamp(), dynProps), nil
}

const maxJavaPaginationLimit = 1000 // java-tron ASSET_ISSUE/PROPOSAL/EXCHANGE/WITNESS_COUNT_LIMIT_MAX

// paginateBounds computes overflow-safe slice bounds [start, end) for a slice
// of length total. Negative offset, non-positive limit, or offset >= total
// return (0, 0).
func paginateBounds(total, offset, limit int) (start, end int) {
	if total <= 0 || offset < 0 || limit <= 0 || offset >= total {
		return 0, 0
	}
	rem := total - offset
	if limit > rem {
		limit = rem
	}
	return offset, offset + limit
}

// javaPaginatedIDRange computes java-tron's exact numeric-ID interval
// (offset, min(offset+limit, latestID)] = [offset+1, endID] for
// getPaginatedProposalList and getPaginatedExchangeList (Wallet.java),
// clamping limit to maxJavaPaginationLimit with overflow-safe arithmetic.
func javaPaginatedIDRange(latestID int64, offset, limit int) (startID, endID int64, ok bool) {
	if offset < 0 || limit <= 0 || latestID <= int64(offset) {
		return 0, 0, false
	}
	if limit > maxJavaPaginationLimit {
		limit = maxJavaPaginationLimit
	}
	off := int64(offset)
	lim := int64(limit)
	rem := latestID - off
	if lim < rem {
		endID = off + lim
	} else {
		endID = latestID
	}
	return off + 1, endID, true
}

func paginateAssetsJavaOrder(all []*contractpb.AssetIssueContract, offset, limit int) []*contractpb.AssetIssueContract {
	if len(all) == 0 || offset < 0 || limit <= 0 {
		return nil
	}
	if limit > maxJavaPaginationLimit {
		limit = maxJavaPaginationLimit
	}
	sorted := make([]*contractpb.AssetIssueContract, len(all))
	copy(sorted, all)
	// Match java-tron AssetIssueStore.java:49-54: sort stably by UTF-8 name only
	// (equal names preserve their original order without an Order tie-breaker).
	sort.SliceStable(sorted, func(i, j int) bool {
		return string(sorted[i].GetName()) < string(sorted[j].GetName())
	})
	start, end := paginateBounds(len(sorted), offset, limit)
	if start == end {
		return nil
	}
	return sorted[start:end]
}

func paginateAssetMetaJavaOrder(all []state.HistoricalAssetMeta, offset, limit int) []state.HistoricalAssetMeta {
	if len(all) == 0 || offset < 0 || limit <= 0 {
		return nil
	}
	if limit > maxJavaPaginationLimit {
		limit = maxJavaPaginationLimit
	}
	sorted := make([]state.HistoricalAssetMeta, len(all))
	copy(sorted, all)
	// Match java-tron AssetIssueStore.java:49-54: sort stably by UTF-8 name only
	// (equal names preserve their original order without an Order tie-breaker).
	sort.SliceStable(sorted, func(i, j int) bool {
		return string(sorted[i].Asset.GetName()) < string(sorted[j].Asset.GetName())
	})
	start, end := paginateBounds(len(sorted), offset, limit)
	if start == end {
		return nil
	}
	return sorted[start:end]
}

func (b *TronBackend) GetAssetIssueListPaginated(offset, limit int) ([]*contractpb.AssetIssueContract, error) {
	all, err := b.listAssetsAtHead()
	if err != nil {
		return nil, err
	}
	return paginateAssetsJavaOrder(all, offset, limit), nil
}

func (b *TronBackend) GetAssetIssueListPaginatedAt(offset, limit int, blockNum uint64) ([]*contractpb.AssetIssueContract, error) {
	return b.GetAssetIssueListPaginatedAtContext(context.Background(), offset, limit, blockNum)
}

func (b *TronBackend) GetAssetIssueListPaginatedAtContext(ctx context.Context, offset, limit int, blockNum uint64) ([]*contractpb.AssetIssueContract, error) {
	return b.listAssetsPaginatedAtContext(ctx, offset, limit, blockNum)
}

func (b *TronBackend) listAssetsAtHead() ([]*contractpb.AssetIssueContract, error) {
	session, err := b.openPinnedHeadSession(context.Background())
	if err != nil {
		return nil, err
	}
	defer session.Close()
	sysKV, err := b.openStateInSession(session.headRoot, session)
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	dp, blockTs, err := b.loadAssetRecoveryContextAtHead(session, sysKV)
	if err != nil {
		return nil, fmt.Errorf("load asset dynamic properties at head: %w", err)
	}
	latest := dp.TokenIdNum()
	var assets []*contractpb.AssetIssueContract
	if !dp.AllowSameTokenName() {
		assets, err = sysKV.ListAssetsLegacyStrict(firstAssetTokenID, latest)
		if err != nil {
			return nil, fmt.Errorf("read legacy asset issue list at head: %w", err)
		}
	} else {
		assets, err = sysKV.ListAssetsV2Strict(firstAssetTokenID, latest)
		if err != nil {
			return nil, fmt.Errorf("read asset issue v2 list at head: %w", err)
		}
	}
	return recoverAssetIssueSlicePublicNet(assets, blockTs, b.chain.GenesisTimestamp(), dp), nil
}

func (b *TronBackend) listAssetsAtContext(ctx context.Context, blockNum uint64) ([]*contractpb.AssetIssueContract, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	dynProps, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, assetDynamicPropertyKeys)
	if err != nil {
		return nil, fmt.Errorf("reconstruct asset dynamic properties at block %d: %w", blockNum, err)
	}
	var assets []*contractpb.AssetIssueContract
	if !dynProps.AllowSameTokenName() {
		assets, err = session.reader.ListAssetsLegacyAt(firstAssetTokenID, dynProps.TokenIdNum(), blockNum)
		if err != nil {
			if ctx != nil && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("read legacy asset issue list at block %d: %w", blockNum, err)
		}
	} else {
		assets, err = session.reader.ListAssetsV2At(firstAssetTokenID, dynProps.TokenIdNum(), blockNum)
		if err != nil {
			if ctx != nil && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("read asset issue v2 list at block %d: %w", blockNum, err)
		}
	}
	hasPublicUsage := false
	for _, asset := range assets {
		if asset != nil && asset.PublicFreeAssetNetUsage > 0 {
			hasPublicUsage = true
			break
		}
	}
	if !hasPublicUsage {
		return assets, nil
	}
	block, err := session.blockHeaderByNumber(b, blockNum)
	if err != nil {
		return nil, fmt.Errorf("load block header %d: %w", blockNum, err)
	}
	return recoverAssetIssueSlicePublicNet(assets, block.Timestamp(), b.chain.GenesisTimestamp(), dynProps), nil
}

func (b *TronBackend) listAssetsPaginatedAtContext(ctx context.Context, offset, limit int, blockNum uint64) ([]*contractpb.AssetIssueContract, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()
	if offset < 0 || limit <= 0 {
		return nil, nil
	}

	dynProps, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, assetDynamicPropertyKeys)
	if err != nil {
		return nil, fmt.Errorf("reconstruct asset dynamic properties at block %d: %w", blockNum, err)
	}
	v2 := dynProps.AllowSameTokenName()
	var entries []state.HistoricalAssetMeta
	if !v2 {
		entries, err = session.reader.ListAssetsLegacyMetaAt(firstAssetTokenID, dynProps.TokenIdNum(), blockNum)
		if err != nil {
			if ctx != nil && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("read legacy asset issue list at block %d: %w", blockNum, err)
		}
	} else {
		entries, err = session.reader.ListAssetsV2MetaAt(firstAssetTokenID, dynProps.TokenIdNum(), blockNum)
		if err != nil {
			if ctx != nil && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("read asset issue v2 list at block %d: %w", blockNum, err)
		}
	}
	page := paginateAssetMetaJavaOrder(entries, offset, limit)
	if len(page) == 0 {
		return nil, nil
	}
	if err := session.reader.PopulateAssetsBandwidthAt(page, v2, blockNum); err != nil {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("read asset issue bandwidth at block %d: %w", blockNum, err)
	}
	assets := make([]*contractpb.AssetIssueContract, len(page))
	hasPublicUsage := false
	for i, e := range page {
		assets[i] = e.Asset
		if e.Asset != nil && e.Asset.PublicFreeAssetNetUsage > 0 {
			hasPublicUsage = true
		}
	}
	if !hasPublicUsage {
		return assets, nil
	}
	block, err := session.blockHeaderByNumber(b, blockNum)
	if err != nil {
		return nil, fmt.Errorf("load block header %d: %w", blockNum, err)
	}
	return recoverAssetIssueSlicePublicNet(assets, block.Timestamp(), b.chain.GenesisTimestamp(), dynProps), nil
}

func (b *TronBackend) GetAssetIssueByAccount(addr tcommon.Address) (*contractpb.AssetIssueContract, error) {
	session, err := b.openPinnedHeadSession(context.Background())
	if err != nil {
		return nil, err
	}
	defer session.Close()
	sysKV, err := b.openStateInSession(session.headRoot, session)
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	id, ok, err := sysKV.ReadAssetOwnerIndexStrict(addr[:])
	if err != nil {
		return nil, fmt.Errorf("read asset owner index for %s at head: %w", addr.Hex(), err)
	}
	if !ok {
		return nil, nil
	}
	dp, blockTs, err := b.loadAssetRecoveryContextAtHead(session, sysKV)
	if err != nil {
		return nil, fmt.Errorf("load asset dynamic properties at head: %w", err)
	}
	var asset *contractpb.AssetIssueContract
	if !dp.AllowSameTokenName() {
		v2Asset, _, err := sysKV.ReadAssetIssueStrict(id)
		if err != nil {
			return nil, fmt.Errorf("read asset issue id %d at head: %w", id, err)
		}
		if v2Asset != nil {
			legacy, _, err := sysKV.ReadAssetIssueByNameStrict(v2Asset.Name)
			if err != nil {
				return nil, fmt.Errorf("read legacy asset issue name %q at head: %w", string(v2Asset.Name), err)
			}
			asset = legacy
		}
	} else {
		asset, _, err = sysKV.ReadAssetIssueStrict(id)
		if err != nil {
			return nil, fmt.Errorf("read asset issue id %d at head: %w", id, err)
		}
	}
	return recoverAssetIssuePublicNetClone(asset, blockTs, b.chain.GenesisTimestamp(), dp), nil
}

func (b *TronBackend) GetAssetIssueByAccountAt(addr tcommon.Address, blockNum uint64) (*contractpb.AssetIssueContract, error) {
	session, err := b.archiveStateAt(blockNum)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	id, ok, err := session.reader.AssetOwnerIndexAt(addr[:], blockNum)
	if err != nil {
		return nil, fmt.Errorf("read asset owner index for %s at block %d: %w", addr.Hex(), blockNum, err)
	}
	if !ok {
		return nil, nil
	}

	dynProps, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, assetDynamicPropertyKeys)
	if err != nil {
		return nil, fmt.Errorf("reconstruct asset dynamic properties at block %d: %w", blockNum, err)
	}
	asset, err := session.reader.AssetIssueAt(id, blockNum)
	if err != nil {
		return nil, fmt.Errorf("read asset issue id %d at block %d: %w", id, blockNum, err)
	}
	if !dynProps.AllowSameTokenName() {
		if asset == nil {
			return nil, nil
		}
		legacy, err := session.reader.AssetIssueByNameAt(asset.Name, blockNum)
		if err != nil {
			return nil, fmt.Errorf("read legacy asset issue name %q at block %d: %w", string(asset.Name), blockNum, err)
		}
		asset = legacy
	}
	if asset == nil || asset.PublicFreeAssetNetUsage <= 0 {
		return asset, nil
	}
	block, err := session.blockHeaderByNumber(b, blockNum)
	if err != nil {
		return nil, fmt.Errorf("load block header %d: %w", blockNum, err)
	}
	return recoverAssetIssuePublicNetClone(asset, block.Timestamp(), b.chain.GenesisTimestamp(), dynProps), nil
}

func sanitizeMarketOrderForAPI(o *corepb.MarketOrder) *corepb.MarketOrder {
	if o == nil {
		return nil
	}
	cloned := proto.Clone(o).(*corepb.MarketOrder)
	cloned.Prev = nil
	cloned.Next = nil
	return cloned
}

func (b *TronBackend) GetMarketOrderByID(orderID []byte) (*corepb.MarketOrder, error) {
	session, sysKV, err := b.openPinnedHeadState()
	if err != nil {
		return nil, err
	}
	defer session.Close()
	order, _, err := sysKV.ReadMarketOrderStrict(orderID)
	if err != nil {
		return nil, fmt.Errorf("read market order at head: %w", err)
	}
	if stateErr := sysKV.Error(); stateErr != nil {
		return nil, fmt.Errorf("read market order at head: %w", stateErr)
	}
	if order == nil {
		return nil, errors.New("order not found in store")
	}
	return order, nil
}

func (b *TronBackend) GetMarketOrderByIDAt(orderID []byte, blockNum uint64) (*corepb.MarketOrder, error) {
	return b.GetMarketOrderByIDAtContext(context.Background(), orderID, blockNum)
}

func (b *TronBackend) GetMarketOrderByIDAtContext(ctx context.Context, orderID []byte, blockNum uint64) (*corepb.MarketOrder, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	order, err := session.reader.MarketOrderAt(orderID, blockNum)
	if err != nil {
		return nil, fmt.Errorf("read market order at block %d: %w", blockNum, err)
	}
	if order == nil {
		return nil, errors.New("order not found in store")
	}
	return order, nil
}

func (b *TronBackend) GetMarketOrdersByAccount(addr tcommon.Address) ([]*corepb.MarketOrder, error) {
	session, sysKV, err := b.openPinnedHeadState()
	if err != nil {
		return nil, err
	}
	defer session.Close()
	mao, _, err := sysKV.ReadMarketAccountOrderStrict(addr[:])
	if err != nil {
		return nil, fmt.Errorf("read market account order at head: %w", err)
	}
	if stateErr := sysKV.Error(); stateErr != nil {
		return nil, fmt.Errorf("read market account order at head: %w", stateErr)
	}
	var orders []*corepb.MarketOrder
	for _, id := range mao.Orders {
		if len(orders) >= maxJavaPaginationLimit {
			break
		}
		o, _, err := sysKV.ReadMarketOrderStrict(id)
		if err != nil {
			return nil, fmt.Errorf("read market order %x at head: %w", id, err)
		}
		if stateErr := sysKV.Error(); stateErr != nil {
			return nil, fmt.Errorf("read market order %x at head: %w", id, stateErr)
		}
		if o != nil {
			orders = append(orders, sanitizeMarketOrderForAPI(o))
		}
	}
	return orders, nil
}

func (b *TronBackend) GetMarketOrdersByAccountAt(addr tcommon.Address, blockNum uint64) ([]*corepb.MarketOrder, error) {
	return b.GetMarketOrdersByAccountAtContext(context.Background(), addr, blockNum)
}

func (b *TronBackend) GetMarketOrdersByAccountAtContext(ctx context.Context, addr tcommon.Address, blockNum uint64) ([]*corepb.MarketOrder, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	mao, err := session.reader.MarketAccountOrderAt(addr[:], blockNum)
	if err != nil {
		return nil, fmt.Errorf("read market account order at block %d: %w", blockNum, err)
	}
	ids := mao.Orders
	if len(ids) > maxJavaPaginationLimit {
		ids = ids[:maxJavaPaginationLimit]
	}
	orders, badID, err := session.reader.MarketOrdersAt(ids, blockNum)
	if err != nil {
		return nil, fmt.Errorf("read market order %x at block %d: %w", badID, blockNum, err)
	}
	for i := range orders {
		orders[i] = sanitizeMarketOrderForAPI(orders[i])
	}
	return orders, nil
}

func validateMarketPair(sell, buy []byte) error {
	valid := func(id []byte) bool {
		if string(id) == "_" {
			return true
		}
		if len(id) == 0 || len(id) > 1 && id[0] == '0' {
			return false
		}
		for _, v := range id {
			if v < '0' || v > '9' {
				return false
			}
		}
		return true
	}
	if !valid(sell) {
		return errors.New("sellTokenId is not a valid number")
	}
	if !valid(buy) {
		return errors.New("buyTokenId is not a valid number")
	}
	return nil
}

// MarketComparator orders unique reduced price keys by buy/sell. Use
// full-width products to preserve ordering above the signed long limit.
func marketPricesForAPI(list *corepb.MarketPriceList, sell, buy []byte) *corepb.MarketPriceList {
	out := &corepb.MarketPriceList{SellTokenId: bytes.Clone(sell), BuyTokenId: bytes.Clone(buy)}
	seen := make(map[[16]byte]bool)
	for _, price := range list.GetPrices() {
		if price.GetSellTokenQuantity() <= 0 || price.GetBuyTokenQuantity() <= 0 {
			continue
		}
		key := rawdb.PriceKey(price.SellTokenQuantity, price.BuyTokenQuantity)
		if seen[key] {
			continue
		}
		seen[key] = true
		out.Prices = append(out.Prices, &corepb.MarketPrice{SellTokenQuantity: int64(binary.BigEndian.Uint64(key[:8])), BuyTokenQuantity: int64(binary.BigEndian.Uint64(key[8:]))})
	}
	sort.Slice(out.Prices, func(i, j int) bool {
		a, b := out.Prices[i], out.Prices[j]
		ah, al := bits.Mul64(uint64(a.BuyTokenQuantity), uint64(b.SellTokenQuantity))
		bh, bl := bits.Mul64(uint64(b.BuyTokenQuantity), uint64(a.SellTokenQuantity))
		return ah < bh || ah == bh && al < bl
	})
	if len(out.Prices) > maxJavaPaginationLimit {
		out.Prices = out.Prices[:maxJavaPaginationLimit]
	}
	return out
}

func limitMarketPairs(pairs *corepb.MarketOrderPairList) *corepb.MarketOrderPairList {
	// ProjectJavaMarketPairList sorts by MarketUtils.createPairKey (19-byte
	// zero-padded unsigned lex order) and caps at 1001 (Wallet.getMarketPairList).
	return state.ProjectJavaMarketPairList(pairs, maxJavaPaginationLimit+1)
}

func (b *TronBackend) GetMarketPriceByPair(sellTokenID, buyTokenID []byte) (*corepb.MarketPriceList, error) {
	session, sysKV, err := b.openPinnedHeadState()
	if err != nil {
		return nil, err
	}
	defer session.Close()
	if err := validateMarketPair(sellTokenID, buyTokenID); err != nil {
		return nil, err
	}
	priceList, _, err := sysKV.ReadMarketPriceListStrict(sellTokenID, buyTokenID)
	if err != nil {
		return nil, fmt.Errorf("read market price list at head: %w", err)
	}
	if stateErr := sysKV.Error(); stateErr != nil {
		return nil, fmt.Errorf("read market price list at head: %w", stateErr)
	}
	return marketPricesForAPI(priceList, sellTokenID, buyTokenID), nil
}

func (b *TronBackend) GetMarketPriceByPairAt(sellTokenID, buyTokenID []byte, blockNum uint64) (*corepb.MarketPriceList, error) {
	return b.GetMarketPriceByPairAtContext(context.Background(), sellTokenID, buyTokenID, blockNum)
}

func (b *TronBackend) GetMarketPriceByPairAtContext(ctx context.Context, sellTokenID, buyTokenID []byte, blockNum uint64) (*corepb.MarketPriceList, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()
	if err := validateMarketPair(sellTokenID, buyTokenID); err != nil {
		return nil, err
	}

	priceList, err := session.reader.MarketPriceListAt(sellTokenID, buyTokenID, blockNum)
	if err != nil {
		return nil, fmt.Errorf("read market price list at block %d: %w", blockNum, err)
	}
	return marketPricesForAPI(priceList, sellTokenID, buyTokenID), nil
}

func (b *TronBackend) GetMarketOrderListByPair(sellTokenID, buyTokenID []byte) ([]*corepb.MarketOrder, error) {
	session, sysKV, err := b.openPinnedHeadState()
	if err != nil {
		return nil, err
	}
	defer session.Close()
	if err := validateMarketPair(sellTokenID, buyTokenID); err != nil {
		return nil, err
	}
	priceList, _, err := sysKV.ReadMarketPriceListStrict(sellTokenID, buyTokenID)
	if err != nil {
		return nil, fmt.Errorf("read market price list at head: %w", err)
	}
	if stateErr := sysKV.Error(); stateErr != nil {
		return nil, fmt.Errorf("read market price list at head: %w", stateErr)
	}
	orders, err := marketOrdersFromPairPriceList(marketPricesForAPI(priceList, sellTokenID, buyTokenID),
		func(price *corepb.MarketPrice) (*corepb.MarketOrderIdList, error) {
			pk := rawdb.PriceKey(price.GetSellTokenQuantity(), price.GetBuyTokenQuantity())
			book, _, err := sysKV.ReadMarketOrderBookStrict(sellTokenID, buyTokenID, pk)
			if err != nil {
				return nil, fmt.Errorf("read market order book at head: %w", err)
			}
			if stateErr := sysKV.Error(); stateErr != nil {
				return nil, fmt.Errorf("read market order book at head: %w", stateErr)
			}
			return book, nil
		},
		func(orderID []byte) (*corepb.MarketOrder, error) {
			order, _, err := sysKV.ReadMarketOrderStrict(orderID)
			if err != nil {
				return nil, fmt.Errorf("read market order %x at head: %w", orderID, err)
			}
			if stateErr := sysKV.Error(); stateErr != nil {
				return nil, fmt.Errorf("read market order %x at head: %w", orderID, stateErr)
			}
			return order, nil
		},
		nil,
		nil,
	)
	if err != nil {
		return nil, err
	}
	if stateErr := sysKV.Error(); stateErr != nil {
		return nil, fmt.Errorf("read market order list at head: %w", stateErr)
	}
	return orders, nil
}

func (b *TronBackend) GetMarketOrderListByPairAt(sellTokenID, buyTokenID []byte, blockNum uint64) ([]*corepb.MarketOrder, error) {
	return b.GetMarketOrderListByPairAtContext(context.Background(), sellTokenID, buyTokenID, blockNum)
}

func (b *TronBackend) GetMarketOrderListByPairAtContext(ctx context.Context, sellTokenID, buyTokenID []byte, blockNum uint64) ([]*corepb.MarketOrder, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()
	if err := validateMarketPair(sellTokenID, buyTokenID); err != nil {
		return nil, err
	}

	priceList, err := session.reader.MarketPriceListAt(sellTokenID, buyTokenID, blockNum)
	if err != nil {
		return nil, fmt.Errorf("read market price list at block %d: %w", blockNum, err)
	}
	priceList = marketPricesForAPI(priceList, sellTokenID, buyTokenID)
	if len(priceList.Prices) > 0 {
		if err := session.reader.PrefetchMarketOrderListByPairAt(sellTokenID, buyTokenID, priceList.GetPrices(), blockNum); err != nil {
			return nil, err
		}
	}
	return marketOrdersFromPairPriceList(priceList,
		func(price *corepb.MarketPrice) (*corepb.MarketOrderIdList, error) {
			pk := rawdb.PriceKey(price.GetSellTokenQuantity(), price.GetBuyTokenQuantity())
			book, err := session.reader.MarketOrderBookAt(sellTokenID, buyTokenID, pk, blockNum)
			if err != nil {
				return nil, fmt.Errorf("read market order book at block %d: %w", blockNum, err)
			}
			return book, nil
		},
		func(orderID []byte) (*corepb.MarketOrder, error) {
			order, err := session.reader.MarketOrderAt(orderID, blockNum)
			if err != nil {
				return nil, fmt.Errorf("read market order %x at block %d: %w", orderID, blockNum, err)
			}
			return order, nil
		},
		func(price *corepb.MarketPrice) error {
			return fmt.Errorf("market price %d/%d at block %d references missing order book",
				price.GetSellTokenQuantity(), price.GetBuyTokenQuantity(), blockNum)
		},
		func(orderID []byte) error {
			return fmt.Errorf("market order book at block %d references missing order %x", blockNum, orderID)
		},
	)
}

func (b *TronBackend) GetMarketPairList() (*corepb.MarketOrderPairList, error) {
	session, sysKV, err := b.openPinnedHeadState()
	if err != nil {
		return nil, err
	}
	defer session.Close()
	pairs, _, err := sysKV.ReadMarketPairListStrict()
	if err != nil {
		return nil, fmt.Errorf("read market pair list at head: %w", err)
	}
	if stateErr := sysKV.Error(); stateErr != nil {
		return nil, fmt.Errorf("read market pair list at head: %w", stateErr)
	}
	return limitMarketPairs(pairs), nil
}

func (b *TronBackend) GetMarketPairListAt(blockNum uint64) (*corepb.MarketOrderPairList, error) {
	return b.GetMarketPairListAtContext(context.Background(), blockNum)
}

func (b *TronBackend) GetMarketPairListAtContext(ctx context.Context, blockNum uint64) (*corepb.MarketOrderPairList, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	pairs, err := session.reader.MarketPairListAt(blockNum)
	if err != nil {
		return nil, fmt.Errorf("read market pair list at block %d: %w", blockNum, err)
	}
	return limitMarketPairs(pairs), nil
}

func marketOrdersFromPairPriceList(
	priceList *corepb.MarketPriceList,
	readBook func(*corepb.MarketPrice) (*corepb.MarketOrderIdList, error),
	readOrder func([]byte) (*corepb.MarketOrder, error),
	missingBookErr func(*corepb.MarketPrice) error,
	missingOrderErr func([]byte) error,
) ([]*corepb.MarketOrder, error) {
	if priceList == nil {
		return nil, nil
	}
	var orders []*corepb.MarketOrder
	seen := make(map[string]struct{})
	for _, price := range priceList.GetPrices() {
		if price == nil {
			continue
		}
		book, err := readBook(price)
		if err != nil {
			return nil, err
		}
		if len(book.GetHead()) == 0 {
			if missingBookErr != nil {
				return nil, missingBookErr(price)
			}
			continue
		}
		for orderID := book.GetHead(); len(orderID) != 0; {
			if len(orders) >= maxJavaPaginationLimit {
				return orders, nil
			}
			key := string(orderID)
			if _, ok := seen[key]; ok {
				break
			}
			seen[key] = struct{}{}
			order, err := readOrder(orderID)
			if err != nil {
				return nil, err
			}
			if order == nil {
				if missingOrderErr != nil {
					return nil, missingOrderErr(orderID)
				}
				break
			}
			nextID := order.GetNext()
			orders = append(orders, sanitizeMarketOrderForAPI(order))
			orderID = nextID
		}
	}
	return orders, nil
}

func (b *TronBackend) headDynamicPropertiesInSession(session *archiveStateSession, statedb *state.StateDB) (*state.DynamicProperties, error) {
	if cached, hit := b.cachedHeadDynamicPropertiesForRoot(session.headRoot); hit {
		return cached, nil
	}
	return loadDynamicPropertiesChecked(session.kvReader(b), statedb)
}

// listExchangesAtHead enumerates the rooted exchange set at the head state root,
// walking ids 1..latest_exchange_num as RpcApiService.getExchangeList does. The
// V1/V2 bucket is selected through the same AllowSameTokenName final-store gate
// java-tron uses for exchange reads, pinned to one committed head session.
func (b *TronBackend) listExchangesAtHead() ([]*corepb.Exchange, error) {
	session, err := b.openPinnedHeadSession(context.Background())
	if err != nil {
		return nil, err
	}
	defer session.Close()
	sysKV, err := b.openStateInSession(session.headRoot, session)
	if err != nil {
		return nil, err
	}
	dynProps, err := b.headDynamicPropertiesInSession(session, sysKV)
	if err != nil {
		return nil, err
	}
	if dynProps.AllowSameTokenName() {
		exchanges, err := sysKV.ListExchangesV2Strict(dynProps.LatestExchangeNum())
		if err != nil {
			return nil, fmt.Errorf("read exchange v2 list at head: %w", err)
		}
		sortExchanges(exchanges)
		return exchanges, nil
	}
	exchanges, err := sysKV.ListExchangesStrict(dynProps.LatestExchangeNum())
	if err != nil {
		return nil, fmt.Errorf("read exchange list at head: %w", err)
	}
	sortExchanges(exchanges)
	return exchanges, nil
}

func (b *TronBackend) ListExchanges() ([]*corepb.Exchange, error) {
	return b.listExchangesAtHead()
}

func (b *TronBackend) GetExchangeByID(id int64) (*corepb.Exchange, error) {
	if id <= 0 {
		return nil, nil
	}
	session, err := b.openPinnedHeadSession(context.Background())
	if err != nil {
		return nil, err
	}
	defer session.Close()
	sysKV, err := b.openStateInSession(session.headRoot, session)
	if err != nil {
		return nil, err
	}
	dynProps, err := b.headDynamicPropertiesInSession(session, sysKV)
	if err != nil {
		return nil, err
	}
	if dynProps.AllowSameTokenName() {
		exchange, _, err := sysKV.ReadExchangeV2Strict(id)
		if err != nil {
			return nil, fmt.Errorf("read exchange v2 %d at head: %w", id, err)
		}
		return exchange, nil
	}
	exchange, _, err := sysKV.ReadExchangeStrict(id)
	if err != nil {
		return nil, fmt.Errorf("read exchange %d at head: %w", id, err)
	}
	return exchange, nil
}

func (b *TronBackend) ListExchangesAt(blockNum uint64) ([]*corepb.Exchange, error) {
	return b.ListExchangesAtContext(context.Background(), blockNum)
}

func (b *TronBackend) ListExchangesAtContext(ctx context.Context, blockNum uint64) ([]*corepb.Exchange, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	dynProps, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, exchangeDynamicPropertyKeys)
	if err != nil {
		return nil, fmt.Errorf("reconstruct exchange dynamic properties at block %d: %w", blockNum, err)
	}
	if dynProps.AllowSameTokenName() {
		exchanges, err := session.reader.ListExchangesV2At(dynProps.LatestExchangeNum(), blockNum)
		if err != nil {
			if ctx != nil && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("read exchange v2 list at block %d: %w", blockNum, err)
		}
		sortExchanges(exchanges)
		return exchanges, nil
	}
	exchanges, err := session.reader.ListExchangesAt(dynProps.LatestExchangeNum(), blockNum)
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("read exchange list at block %d: %w", blockNum, err)
	}
	sortExchanges(exchanges)
	return exchanges, nil
}

func (b *TronBackend) GetExchangeByIDAt(id int64, blockNum uint64) (*corepb.Exchange, error) {
	if id <= 0 {
		return nil, nil
	}
	session, err := b.archiveStateAt(blockNum)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	dynProps, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, exchangeDynamicPropertyKeys)
	if err != nil {
		return nil, fmt.Errorf("reconstruct exchange dynamic properties at block %d: %w", blockNum, err)
	}
	if dynProps.AllowSameTokenName() {
		exchange, err := session.reader.ExchangeV2At(id, blockNum)
		if err != nil {
			return nil, fmt.Errorf("read exchange v2 %d at block %d: %w", id, blockNum, err)
		}
		return exchange, nil
	}
	exchange, err := session.reader.ExchangeAt(id, blockNum)
	if err != nil {
		return nil, fmt.Errorf("read exchange %d at block %d: %w", id, blockNum, err)
	}
	return exchange, nil
}

func (b *TronBackend) GetBrokerageInfo(addr tcommon.Address) (int64, error) {
	// java-tron's RpcApiService.getBrokerageInfoCommon reads at
	// currentCycle, NOT at the base key (-1). Right after an UpdateBrokerage
	// tx the rate is only visible to readers who consult the snapshot at
	// the next maintenance — until then the cycle key holds the previous
	// rate. Mirror that semantic here so cross-impl byte-equal holds.
	session, err := b.openPinnedHeadSession(context.Background())
	if err != nil {
		return 0, fmt.Errorf("read head state root: %w", err)
	}
	defer session.Close()
	statedb, err := b.openStateInSession(session.headRoot, session)
	if err != nil {
		return 0, fmt.Errorf("open head state: %w", err)
	}
	dp, err := b.loadHeadDynamicPropertiesInSession(statedb, session)
	if err != nil {
		return 0, fmt.Errorf("load head dynamic properties: %w", err)
	}
	cycle := dp.CurrentCycleNumber()
	rate, _, err := statedb.ReadCycleBrokerageStrict(cycle, addr.Bytes())
	if err != nil {
		return 0, fmt.Errorf("read cycle brokerage: %w", err)
	}
	if stateErr := statedb.Error(); stateErr != nil {
		return 0, fmt.Errorf("read cycle brokerage: %w", stateErr)
	}
	return int64(rate), nil
}

func (b *TronBackend) GetBrokerageInfoAt(addr tcommon.Address, blockNum uint64) (int64, error) {
	session, err := b.archiveStateAt(blockNum)
	if err != nil {
		return 0, err
	}
	defer session.Close()

	dynProps, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, []string{"current_cycle_number"})
	if err != nil {
		return 0, fmt.Errorf("reconstruct current cycle at block %d: %w", blockNum, err)
	}
	rate, err := session.reader.CycleBrokerageAt(dynProps.CurrentCycleNumber(), addr.Bytes(), blockNum)
	if err != nil {
		return 0, fmt.Errorf("read cycle brokerage at block %d: %w", blockNum, err)
	}
	return rate, nil
}

func (b *TronBackend) TotalTransaction() (int64, error) {
	if b == nil || b.chain == nil || b.chain.db == nil {
		return 0, fmt.Errorf("total transaction count: nil database")
	}
	if err := b.chain.commitErr.Load(); err != nil {
		return 0, *err
	}
	_, reader, release, err := b.chain.openCommittedHeadStateView()
	if err != nil {
		return 0, err
	}
	defer release()
	count, _, err := rawdb.ReadTotalTransactionCountStrict(reader)
	if err != nil {
		return 0, err
	}
	return count, nil
}

func (b *TronBackend) GetBurnTrx() (int64, error) {
	dynProps, err := b.headDynamicPropertiesStrict()
	if err != nil {
		return 0, err
	}
	return dynProps.BurnTrxAmount(), nil
}

func (b *TronBackend) GetBurnTrxAt(blockNum uint64) (int64, error) {
	session, err := b.archiveStateAt(blockNum)
	if err != nil {
		return 0, err
	}
	defer session.Close()

	dynProps, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, []string{"burn_trx_amount"})
	if err != nil {
		return 0, fmt.Errorf("reconstruct burn TRX at block %d: %w", blockNum, err)
	}
	return dynProps.BurnTrxAmount(), nil
}

func (b *TronBackend) GetBandwidthPrices() (string, error) {
	dynProps, err := b.headDynamicPropertiesStrict()
	if err != nil {
		return "", err
	}
	return dynProps.BandwidthPriceHistory(), nil
}

func (b *TronBackend) GetBandwidthPricesAt(blockNum uint64) (string, error) {
	session, err := b.archiveStateAt(blockNum)
	if err != nil {
		return "", err
	}
	defer session.Close()

	dynProps, err := b.dynamicStringPropertiesAtKeys(session.reader, blockNum, []string{"bandwidth_price_history"})
	if err != nil {
		return "", fmt.Errorf("reconstruct bandwidth prices at block %d: %w", blockNum, err)
	}
	return dynProps.BandwidthPriceHistory(), nil
}

func (b *TronBackend) GetEnergyPrices() (string, error) {
	dynProps, err := b.headDynamicPropertiesStrict()
	if err != nil {
		return "", err
	}
	return dynProps.EnergyPriceHistory(), nil
}

// GetMemoFeePrices returns the historical memo fee price schedule string
// (encoded as "timestamp:price,...") for /wallet/getmemofee and gRPC GetMemoFee.
func (b *TronBackend) GetMemoFeePrices() (string, error) {
	dynProps, err := b.headDynamicPropertiesStrict()
	if err != nil {
		return "", err
	}
	return dynProps.MemoFeeHistory(), nil
}

func (b *TronBackend) GetMemoFeePricesAt(blockNum uint64) (string, error) {
	return b.GetMemoFeePricesAtContext(context.Background(), blockNum)
}

func (b *TronBackend) GetMemoFeePricesAtContext(ctx context.Context, blockNum uint64) (string, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return "", err
	}
	defer session.Close()

	dynProps, err := b.dynamicStringPropertiesAtKeys(session.reader, blockNum, []string{"memo_fee_history"})
	if err != nil {
		return "", fmt.Errorf("reconstruct memo fee prices at block %d: %w", blockNum, err)
	}
	return dynProps.MemoFeeHistory(), nil
}

func (b *TronBackend) GetEnergyPricesAt(blockNum uint64) (string, error) {
	session, err := b.archiveStateAt(blockNum)
	if err != nil {
		return "", err
	}
	defer session.Close()

	dynProps, err := b.dynamicStringPropertiesAtKeys(session.reader, blockNum, []string{"energy_price_history"})
	if err != nil {
		return "", fmt.Errorf("reconstruct energy prices at block %d: %w", blockNum, err)
	}
	return dynProps.EnergyPriceHistory(), nil
}

func (b *TronBackend) ListProposalsPaginated(offset, limit int) ([]*tronapi.ProposalInfo, error) {
	session, err := b.openPinnedHeadSession(context.Background())
	if err != nil {
		return nil, err
	}
	defer session.Close()
	if offset < 0 || limit <= 0 {
		return []*tronapi.ProposalInfo{}, nil
	}
	sysKV, err := b.openStateInSession(session.headRoot, session)
	if err != nil {
		return nil, err
	}
	dynProps, err := b.headDynamicPropertiesInSession(session, sysKV)
	if err != nil {
		return nil, err
	}
	latestID := dynProps.LatestProposalNum()
	if latestID <= 0 {
		ids, _, err := sysKV.ReadProposalIndexStrict()
		if err != nil {
			return nil, fmt.Errorf("read proposal index at head: %w", err)
		}
		for _, id := range ids {
			if id > latestID {
				latestID = id
			}
		}
	}
	startID, endID, ok := javaPaginatedIDRange(latestID, offset, limit)
	if !ok {
		return []*tronapi.ProposalInfo{}, nil
	}
	proposals, err := sysKV.ReadProposalsRangeStrict(startID, endID)
	if err != nil {
		return nil, fmt.Errorf("read proposals [%d,%d] at head: %w", startID, endID, err)
	}
	if stateErr := sysKV.Error(); stateErr != nil {
		return nil, fmt.Errorf("read proposals at head: %w", stateErr)
	}
	result := make([]*tronapi.ProposalInfo, 0, len(proposals))
	for _, p := range proposals {
		result = append(result, proposalInfoFromRaw(p))
	}
	return result, nil
}

func (b *TronBackend) ListProposalsPaginatedAt(offset, limit int, blockNum uint64) ([]*tronapi.ProposalInfo, error) {
	return b.ListProposalsPaginatedAtContext(context.Background(), offset, limit, blockNum)
}

func (b *TronBackend) ListProposalsPaginatedAtContext(ctx context.Context, offset, limit int, blockNum uint64) ([]*tronapi.ProposalInfo, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	if offset < 0 || limit <= 0 {
		return []*tronapi.ProposalInfo{}, nil
	}
	dynProps, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, proposalDynamicPropertyKeys)
	if err != nil {
		return nil, fmt.Errorf("reconstruct proposal dynamic properties at block %d: %w", blockNum, err)
	}
	latestID := dynProps.LatestProposalNum()
	if latestID <= 0 {
		ids, err := session.reader.ProposalIndexAt(blockNum)
		if err != nil {
			return nil, fmt.Errorf("reconstruct proposal index at block %d: %w", blockNum, err)
		}
		for _, id := range ids {
			if id > latestID {
				latestID = id
			}
		}
	}
	startID, endID, ok := javaPaginatedIDRange(latestID, offset, limit)
	if !ok {
		return []*tronapi.ProposalInfo{}, nil
	}
	reqIDs := make([]int64, 0, int(endID-startID+1))
	for id := startID; ; id++ {
		reqIDs = append(reqIDs, id)
		if id == endID {
			break
		}
	}
	proposals, badID, err := session.reader.ProposalsBatchAt(reqIDs, 0, blockNum)
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("reconstruct proposal %d at block %d: %w", badID, blockNum, err)
	}
	result := make([]*tronapi.ProposalInfo, 0, len(proposals))
	for _, p := range proposals {
		result = append(result, proposalInfoFromRaw(p))
	}
	return result, nil
}

func (b *TronBackend) ListExchangesPaginated(offset, limit int) ([]*corepb.Exchange, error) {
	session, err := b.openPinnedHeadSession(context.Background())
	if err != nil {
		return nil, err
	}
	defer session.Close()
	if offset < 0 || limit <= 0 {
		return []*corepb.Exchange{}, nil
	}
	sysKV, err := b.openStateInSession(session.headRoot, session)
	if err != nil {
		return nil, err
	}
	dynProps, err := b.headDynamicPropertiesInSession(session, sysKV)
	if err != nil {
		return nil, err
	}
	startID, endID, ok := javaPaginatedIDRange(dynProps.LatestExchangeNum(), offset, limit)
	if !ok {
		return []*corepb.Exchange{}, nil
	}
	var exchanges []*corepb.Exchange
	if dynProps.AllowSameTokenName() {
		exchanges, err = sysKV.ListExchangesV2RangeStrict(startID, endID)
		if err != nil {
			return nil, fmt.Errorf("read exchange v2 list at head: %w", err)
		}
	} else {
		exchanges, err = sysKV.ListExchangesRangeStrict(startID, endID)
		if err != nil {
			return nil, fmt.Errorf("read exchange list at head: %w", err)
		}
	}
	if exchanges == nil {
		return []*corepb.Exchange{}, nil
	}
	return exchanges, nil
}

func (b *TronBackend) ListExchangesPaginatedAt(offset, limit int, blockNum uint64) ([]*corepb.Exchange, error) {
	return b.ListExchangesPaginatedAtContext(context.Background(), offset, limit, blockNum)
}

func (b *TronBackend) ListExchangesPaginatedAtContext(ctx context.Context, offset, limit int, blockNum uint64) ([]*corepb.Exchange, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	if offset < 0 || limit <= 0 {
		return []*corepb.Exchange{}, nil
	}
	dynProps, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, exchangeDynamicPropertyKeys)
	if err != nil {
		return nil, fmt.Errorf("reconstruct exchange dynamic properties at block %d: %w", blockNum, err)
	}
	startID, endID, ok := javaPaginatedIDRange(dynProps.LatestExchangeNum(), offset, limit)
	if !ok {
		return []*corepb.Exchange{}, nil
	}
	var exchanges []*corepb.Exchange
	if dynProps.AllowSameTokenName() {
		exchanges, err = session.reader.ListExchangesV2RangeAt(startID, endID, blockNum)
		if err != nil {
			if ctx != nil && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("read exchange v2 list at block %d: %w", blockNum, err)
		}
	} else {
		exchanges, err = session.reader.ListExchangesRangeAt(startID, endID, blockNum)
		if err != nil {
			if ctx != nil && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("read exchange list at block %d: %w", blockNum, err)
		}
	}
	if exchanges == nil {
		return []*corepb.Exchange{}, nil
	}
	return exchanges, nil
}

// ── M5.1 PR-1: Account / Permission ─────────────────────────────────────

func (b *TronBackend) BuildCreateAccountTransaction(owner, account tcommon.Address) (*corepb.Transaction, error) {
	c := &contractpb.AccountCreateContract{
		OwnerAddress:   owner[:],
		AccountAddress: account[:],
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_AccountCreateContract, c, 0)
}

func (b *TronBackend) BuildUpdateAccountTransaction(owner tcommon.Address, name []byte) (*corepb.Transaction, error) {
	c := &contractpb.AccountUpdateContract{
		OwnerAddress: owner[:],
		AccountName:  name,
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_AccountUpdateContract, c, 0)
}

func (b *TronBackend) BuildSetAccountIdTransaction(owner tcommon.Address, accountID []byte) (*corepb.Transaction, error) {
	c := &contractpb.SetAccountIdContract{
		OwnerAddress: owner[:],
		AccountId:    accountID,
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_SetAccountIdContract, c, 0)
}

func (b *TronBackend) BuildAccountPermissionUpdateTransaction(c *contractpb.AccountPermissionUpdateContract) (*corepb.Transaction, error) {
	return b.BuildContractTransaction(corepb.Transaction_Contract_AccountPermissionUpdateContract, c, 0)
}

func (b *TronBackend) GetAccountById(accountID []byte) (*types.Account, error) {
	session, err := b.openPinnedHeadSession(context.Background())
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	defer session.Close()
	statedb, err := b.openStateInSession(session.headRoot, session)
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	addrBytes, ok, err := statedb.ReadAccountIdIndexStrict(accountID)
	if err != nil {
		return nil, fmt.Errorf("read account id index: %w", err)
	}
	if stateErr := statedb.Error(); stateErr != nil {
		return nil, fmt.Errorf("read account id index: %w", stateErr)
	}
	if !ok || len(addrBytes) == 0 {
		return nil, fmt.Errorf("account not found")
	}
	var addr tcommon.Address
	copy(addr[:], addrBytes)
	acc := statedb.GetAccount(addr)
	if err := statedb.Error(); err != nil {
		return nil, fmt.Errorf("read account %s: %w", addr.Hex(), err)
	}
	if acc == nil {
		return nil, fmt.Errorf("account not found")
	}
	if session.headBlock == nil {
		return acc, nil
	}
	dp, err := b.loadHeadDynamicPropertiesInSession(statedb, session)
	if err != nil {
		return nil, fmt.Errorf("load account dynamic properties: %w", err)
	}
	if !accountNeedsUsageRecovery(acc, dp) {
		return acc, nil
	}
	return recoverAccountUsagesClone(acc, session.headBlock.Timestamp(), b.chain.GenesisTimestamp(), dp), nil
}

func (b *TronBackend) GetAccountByIdAt(accountID []byte, blockNum uint64) (*types.Account, error) {
	session, err := b.archiveStateAt(blockNum)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	if blockNum == session.headNum {
		statedb, openErr := b.openStateInSession(session.headRoot, session)
		if openErr != nil {
			return nil, fmt.Errorf("open head state: %w", openErr)
		}
		addrBytes, ok, idxErr := statedb.ReadAccountIdIndexStrict(accountID)
		if idxErr != nil {
			return nil, fmt.Errorf("read account id index at block %d: %w", blockNum, idxErr)
		}
		if stateErr := statedb.Error(); stateErr != nil {
			return nil, fmt.Errorf("read account id index at block %d: %w", blockNum, stateErr)
		}
		if !ok || len(addrBytes) == 0 {
			return nil, fmt.Errorf("account not found")
		}
		var addr tcommon.Address
		copy(addr[:], addrBytes)
		acc := statedb.GetAccount(addr)
		if stateErr := statedb.Error(); stateErr != nil {
			return nil, fmt.Errorf("reconstruct account id at block %d: %w", blockNum, stateErr)
		}
		if acc == nil {
			return nil, fmt.Errorf("account not found at block %d", blockNum)
		}
		if session.headBlock == nil {
			return acc, nil
		}
		dp, dpErr := b.loadHeadDynamicPropertiesInSession(statedb, session)
		if dpErr != nil {
			return nil, fmt.Errorf("reconstruct dynamic properties at block %d: %w", blockNum, dpErr)
		}
		if !accountNeedsUsageRecovery(acc, dp) {
			return acc, nil
		}
		return recoverAccountUsagesClone(acc, session.headBlock.Timestamp(), b.chain.GenesisTimestamp(), dp), nil
	}

	addrBytes, ok, err := session.reader.AccountIdIndexAt(accountID, blockNum)
	if err != nil {
		return nil, fmt.Errorf("read account id index at block %d: %w", blockNum, err)
	}
	if !ok || len(addrBytes) == 0 {
		return nil, fmt.Errorf("account not found")
	}
	var addr tcommon.Address
	copy(addr[:], addrBytes)
	acc, err := b.readHistoricalAccountAt(session, addr, blockNum)
	if err != nil {
		return nil, fmt.Errorf("reconstruct account id at block %d: %w", blockNum, err)
	}
	if acc == nil {
		return nil, fmt.Errorf("account not found at block %d", blockNum)
	}
	return b.recoverAccountAtSession(acc, session, blockNum)
}

func (b *TronBackend) GetAccountNet(addr tcommon.Address) (*apipb.AccountNetMessage, error) {
	session, err := b.openPinnedHeadSession(context.Background())
	if err != nil {
		return nil, fmt.Errorf("read head state root: %w", err)
	}
	defer session.Close()
	return b.accountNetAtSession(addr, session.headRoot, session.headBlock, session)
}

func (b *TronBackend) GetAccountNetAt(addr tcommon.Address, blockNum uint64) (*apipb.AccountNetMessage, error) {
	return b.GetAccountNetAtContext(context.Background(), addr, blockNum)
}

func (b *TronBackend) GetAccountNetAtContext(ctx context.Context, addr tcommon.Address, blockNum uint64) (*apipb.AccountNetMessage, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()
	if blockNum == session.headNum {
		block, err := session.blockHeaderByNumber(b, blockNum)
		if err != nil {
			return nil, fmt.Errorf("load block header %d: %w", blockNum, err)
		}
		return b.accountNetAtSession(addr, session.headRoot, block, session)
	}
	dynProps, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, accountNetDynamicPropertyKeys)
	if err != nil {
		return nil, fmt.Errorf("reconstruct dynamic properties at block %d: %w", blockNum, err)
	}
	domains := accountNetAuxDomainsV1
	if dynProps.AllowSameTokenName() {
		domains = accountNetAuxDomainsV2
	}
	acc, err := session.reader.AccountAtDomains(addr, blockNum, domains...)
	if err != nil {
		return nil, fmt.Errorf("reconstruct account net at block %d: %w", blockNum, err)
	}
	if acc == nil {
		return nil, nil
	}
	block, err := session.blockHeaderByNumber(b, blockNum)
	if err != nil {
		return nil, fmt.Errorf("load block header %d: %w", blockNum, err)
	}
	nowSlot, hasSlot := b.accountResourceNowSlot(block)
	assetUsed, assetLimit, err := computeAccountAssetNetAt(acc, nowSlot, hasSlot, dynProps, session.reader, blockNum)
	if err != nil {
		return nil, fmt.Errorf("reconstruct account asset net at block %d: %w", blockNum, err)
	}
	return accountNetFromAccountAtSlot(acc, nowSlot, hasSlot, dynProps, assetUsed, assetLimit), nil
}

func (b *TronBackend) accountNetAtSession(addr tcommon.Address, root tcommon.Hash, block *types.Block, session *archiveStateSession) (*apipb.AccountNetMessage, error) {
	statedb, err := b.openStateInSession(root, session)
	if err != nil {
		return nil, fmt.Errorf("open state: %w", err)
	}
	acc := statedb.GetAccount(addr)
	if err := statedb.Error(); err != nil {
		return nil, fmt.Errorf("read account %s: %w", addr.Hex(), err)
	}
	if acc == nil {
		return nil, nil
	}
	dynProps, err := b.loadHeadDynamicPropertiesInSession(statedb, session)
	if err != nil {
		return nil, fmt.Errorf("load account net dynamic properties: %w", err)
	}
	nowSlot, hasSlot := b.accountResourceNowSlot(block)
	assetUsed, assetLimit, err := computeAccountAssetNet(acc, nowSlot, hasSlot, dynProps, func(key string, v2 bool) (int64, error) {
		return lookupAssetFreeNetLimitHead(statedb, key, v2)
	})
	if err != nil {
		return nil, fmt.Errorf("load account asset net: %w", err)
	}
	return accountNetFromAccountAtSlot(acc, nowSlot, hasSlot, dynProps, assetUsed, assetLimit), nil
}

func accountNetFromAccount(acc *types.Account, dynProps *state.DynamicProperties) *apipb.AccountNetMessage {
	return accountNetFromAccountAtSlot(acc, 0, false, dynProps, nil, nil)
}

func accountNetFromAccountAtSlot(acc *types.Account, nowSlot int64, hasSlot bool, dynProps *state.DynamicProperties, assetNetUsed, assetNetLimit map[string]int64) *apipb.AccountNetMessage {
	if acc == nil {
		return nil
	}
	freeNetUsed, netUsed, _ := recoverAccountUsages(acc, nowSlot, hasSlot, dynProps)
	var netLimit int64
	if dynProps != nil {
		netLimit = availableAccountNet(acc, dynProps)
	}
	msg := &apipb.AccountNetMessage{
		FreeNetUsed:   freeNetUsed,
		NetUsed:       netUsed,
		NetLimit:      netLimit,
		AssetNetUsed:  assetNetUsed,
		AssetNetLimit: assetNetLimit,
	}
	if dynProps != nil {
		msg.FreeNetLimit = dynProps.FreeNetLimit()
		msg.TotalNetLimit = dynProps.TotalNetLimit()
		msg.TotalNetWeight = dynProps.TotalNetWeight()
	}
	return msg
}

// ── M5.1 PR-3+: Generic contract builder ────────────────────────────────

func (b *TronBackend) BuildContractTransaction(contractType corepb.Transaction_Contract_ContractType, contract proto.Message, feeLimit int64) (*corepb.Transaction, error) {
	if b == nil || b.chain == nil {
		return nil, errors.New("build contract transaction: nil backend")
	}
	session, statedb, err := b.openPinnedHeadState()
	if err != nil {
		return nil, wrapContractInfraError(err)
	}
	defer session.Close()
	dp, err := b.headDynamicPropertiesInSession(session, statedb)
	if err != nil {
		return nil, wrapContractInfraError(err)
	}
	ref, err := b.solidReference(session, dp)
	if err != nil {
		return nil, wrapContractInfraError(err)
	}
	if contract == nil || !contract.ProtoReflect().IsValid() {
		return nil, contractValidationFailure(ErrNoContract)
	}
	txPB, err := tronapi.BuildTransaction(ref.Number(), types.CanonicalJavaBlockHash(ref).Bytes(), session.headBlock.Timestamp(), contractType, contract, feeLimit)
	if err != nil {
		return nil, err
	}
	// TransactionCapsule preserves a supplied Any, including its original
	// payload ordering and type URL. Trigger never unpacks it during creation.
	if param, ok := contract.(*anypb.Any); ok {
		txPB.RawData.Contract[0].Parameter = proto.Clone(param).(*anypb.Any)
	}
	switch contractType {
	case corepb.Transaction_Contract_TriggerSmartContract:
	case corepb.Transaction_Contract_CreateSmartContract:
		var csc contractpb.CreateSmartContract
		if err := txPB.RawData.Contract[0].Parameter.UnmarshalTo(&csc); err != nil {
			return nil, err
		}
		if percent := csc.GetNewContract().GetConsumeUserResourcePercent(); percent < 0 || percent > 100 {
			return nil, contractValidationFailure(errors.New("percent must be >= 0 and <= 100"))
		}
	default:
		if err := ValidateTxCloseExchange(contractType, dp); err != nil {
			return nil, contractValidationFailure(err)
		}
		if err := b.validateContractInSession(types.NewTransactionFromPB(txPB), true, session, statedb, dp); err != nil {
			return nil, contractValidationFailure(err)
		}
	}
	return txPB, nil
}

func contractValidationFailure(err error) error {
	var infra *tronapi.ContractInfraError
	if err == nil || errors.As(err, &infra) {
		return err
	}
	return &tronapi.ContractValidateError{Err: err, Msg: "Contract validate error : " + err.Error()}
}

func (b *TronBackend) GetProposalByID(id int64) (*tronapi.ProposalInfo, error) {
	session, sysKV, err := b.openPinnedHeadState()
	if err != nil {
		return nil, err
	}
	defer session.Close()
	p, ok, err := sysKV.ReadProposalStrict(id)
	if err != nil {
		return nil, fmt.Errorf("read proposal %d at head: %w", id, err)
	}
	if stateErr := sysKV.Error(); stateErr != nil {
		return nil, fmt.Errorf("read proposal %d at head: %w", id, stateErr)
	}
	if !ok {
		return nil, fmt.Errorf("proposal %d not found", id)
	}
	return proposalInfoFromRaw(p), nil
}

func (b *TronBackend) GetProposalByIDAt(id int64, blockNum uint64) (*tronapi.ProposalInfo, error) {
	session, err := b.archiveStateAt(blockNum)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	p, err := session.reader.ProposalAt(id, blockNum)
	if err != nil {
		return nil, fmt.Errorf("reconstruct proposal %d at block %d: %w", id, blockNum, err)
	}
	if p == nil {
		return nil, fmt.Errorf("proposal %d not found at block %d", id, blockNum)
	}
	return proposalInfoFromRaw(p), nil
}

func (b *TronBackend) ValidateAddress(addr string) (bool, string) {
	if len(addr) == 34 && addr[0] == 'T' {
		parsed, err := tcrypto.Base58ToAddress(addr)
		if err == nil && parsed[0] == tcommon.AddressPrefixMainnet {
			return true, "Base58check format"
		}
		return false, "Invalid Base58Check address"
	}
	if len(addr) == 42 {
		if raw, err := hex.DecodeString(addr); err == nil {
			if raw[0] == tcommon.AddressPrefixMainnet {
				return true, "Hex string format"
			}
			return false, "Invalid address prefix"
		}
	}
	if raw, err := base64.StdEncoding.DecodeString(addr); err == nil && len(raw) == tcommon.AddressLength {
		if raw[0] == tcommon.AddressPrefixMainnet {
			return true, "Base64 format"
		}
		return false, "Invalid address prefix"
	}
	return false, "Invalid address length"
}

// ── M5.1 PR-2: Transaction builders ─────────────────────────────────────

func (b *TronBackend) BuildTransferAssetTransaction(owner, to tcommon.Address, assetName []byte, amount int64) (*corepb.Transaction, error) {
	c := &contractpb.TransferAssetContract{
		AssetName:    assetName,
		OwnerAddress: owner[:],
		ToAddress:    to[:],
		Amount:       amount,
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_TransferAssetContract, c, 0)
}

func (b *TronBackend) BuildParticipateAssetIssueTransaction(owner, to tcommon.Address, assetName []byte, amount int64) (*corepb.Transaction, error) {
	c := &contractpb.ParticipateAssetIssueContract{
		OwnerAddress: owner[:],
		ToAddress:    to[:],
		AssetName:    assetName,
		Amount:       amount,
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_ParticipateAssetIssueContract, c, 0)
}

func (b *TronBackend) BuildCreateWitnessTransaction(owner tcommon.Address, url []byte) (*corepb.Transaction, error) {
	c := &contractpb.WitnessCreateContract{
		OwnerAddress: owner[:],
		Url:          url,
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_WitnessCreateContract, c, 0)
}

func (b *TronBackend) BuildUpdateWitnessTransaction(owner tcommon.Address, url []byte) (*corepb.Transaction, error) {
	c := &contractpb.WitnessUpdateContract{
		OwnerAddress: owner[:],
		UpdateUrl:    url,
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_WitnessUpdateContract, c, 0)
}

func (b *TronBackend) BuildWithdrawBalanceTransaction(owner tcommon.Address) (*corepb.Transaction, error) {
	c := &contractpb.WithdrawBalanceContract{OwnerAddress: owner[:]}
	return b.BuildContractTransaction(corepb.Transaction_Contract_WithdrawBalanceContract, c, 0)
}

func (b *TronBackend) BuildUpdateBrokerageTransaction(owner tcommon.Address, brokerage int32) (*corepb.Transaction, error) {
	c := &contractpb.UpdateBrokerageContract{
		OwnerAddress: owner[:],
		Brokerage:    brokerage,
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_UpdateBrokerageContract, c, 0)
}

func (b *TronBackend) BuildFreezeBalanceV1Transaction(owner tcommon.Address, amount, duration int64, resource corepb.ResourceCode, receiver tcommon.Address) (*corepb.Transaction, error) {
	c := &contractpb.FreezeBalanceContract{
		OwnerAddress:    owner[:],
		FrozenBalance:   amount,
		FrozenDuration:  duration,
		Resource:        resource,
		ReceiverAddress: receiver[:],
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_FreezeBalanceContract, c, 0)
}

func (b *TronBackend) BuildUnfreezeBalanceV1Transaction(owner tcommon.Address, resource corepb.ResourceCode, receiver tcommon.Address) (*corepb.Transaction, error) {
	c := &contractpb.UnfreezeBalanceContract{
		OwnerAddress:    owner[:],
		Resource:        resource,
		ReceiverAddress: receiver[:],
	}
	return b.BuildContractTransaction(corepb.Transaction_Contract_UnfreezeBalanceContract, c, 0)
}

// ── JSON-RPC Backend implementation (Phase 11) ────────────────────────────

func (b *TronBackend) FreezerStatus() (*jsonrpc.FreezerStatus, error) {
	status := &jsonrpc.FreezerStatus{
		TableCounts: make(map[string]uint64, 3),
	}
	if b == nil || b.chain == nil {
		return status, nil
	}

	chainDB := b.chain.ChainDB()
	if chainDB != nil {
		for _, table := range []string{rawdb.AncientBlocksTable, rawdb.AncientTxInfosTable, rawdb.AncientStateRootsTable} {
			count, err := chainDB.AncientCount(table)
			if err != nil {
				if errors.Is(err, rawdb.ErrNotInAncient) {
					status.TableCounts[table] = 0
					continue
				}
				return nil, fmt.Errorf("read freezer table %s count: %w", table, err)
			}
			status.TableCounts[table] = count
		}

		if statsReader, ok := chainDB.AncientReader.(rawdb.AncientStatsReader); ok {
			stats, err := statsReader.Stats()
			if err != nil {
				if !errors.Is(err, rawdb.ErrNotInAncient) {
					return nil, fmt.Errorf("read freezer stats: %w", err)
				}
			} else {
				status.Available = true
				status.TableSizesBytes = make(map[string]uint64, len(stats.Tables))
				status.Physical = &jsonrpc.FreezerPhysicalStatus{
					Datadir:          stats.Datadir,
					ReadOnly:         stats.ReadOnly,
					Head:             stats.Head,
					Tail:             stats.Tail,
					RepairApplied:    stats.Repair.Applied,
					RepairTargetHead: stats.Repair.TargetHead,
					RepairTargetTail: stats.Repair.TargetTail,
					RepairRecordedAt: stats.Repair.RecordedAt,
					Tables:           make([]jsonrpc.FreezerTableStatus, 0, len(stats.Tables)),
				}
				for _, table := range stats.Tables {
					tableSize := table.VisibleSize
					if tableSize == 0 && table.V2Size > 0 {
						tableSize = table.V2Size
					}
					status.TableSizesBytes[table.Name] = tableSize
					status.TableCounts[table.Name] = table.Head
					status.Physical.Tables = append(status.Physical.Tables, jsonrpc.FreezerTableStatus{
						Name:         table.Name,
						Head:         table.Head,
						PhysicalTail: table.PhysicalTail,
						HiddenTail:   table.HiddenTail,
						Prunable:     table.Prunable,
						NoSnappy:     table.NoSnappy,
						VisibleSize:  tableSize,
						HiddenSize:   table.HiddenSize,
					})
				}
				if stats.Head > stats.Tail {
					min := stats.Tail
					max := stats.Head - 1
					status.HasFrozen = true
					status.FrozenMin = &min
					status.FrozenMax = &max
				}
			}
		}
	}

	if !status.HasFrozen {
		if count := status.TableCounts[rawdb.AncientBlocksTable]; count > 0 {
			min := uint64(0)
			max := count - 1
			status.Available = true
			status.HasFrozen = true
			status.FrozenMin = &min
			status.FrozenMax = &max
		}
	}

	row, ok, err := rawdb.ReadStageProgressRow(b.chain.DB(), rawdb.StageChainFreezer)
	if err != nil {
		return nil, fmt.Errorf("read chain freezer stage: %w", err)
	}
	if ok {
		status.Available = true
		stage := &jsonrpc.FreezerStageStatus{
			BlockNum:  row.BlockNum,
			HashBound: row.HasBlockHash,
		}
		if row.HasBlockHash {
			stage.BlockHash = "0x" + row.BlockHash.Hex()
		}
		status.Stage = stage
	}
	return status, nil
}

func (b *TronBackend) StorageAlerts() (*jsonrpc.StorageAlerts, error) {
	report := &jsonrpc.StorageAlerts{
		Status:        "ok",
		FreezerStatus: "ok",
		StageStatus:   "ok",
		MuHashStatus:  "ok",
	}
	if b == nil || b.chain == nil {
		report.StagePipeline.Complete = true
		return report, nil
	}
	if head := b.CurrentBlock(); head != nil {
		report.HeadBlock = head.Number()
	}
	report.SolidifiedBlock = b.SolidifiedBlockNum()
	report.LowestBlock = b.chain.LowestBlockNum()
	if cfg := b.chain.Config(); cfg != nil {
		report.PruneMode = cfg.EffectiveHistoryMode()
	}
	if persisted, ok, err := rawdb.ReadHistoryPruneMode(b.chain.DB()); err != nil {
		return nil, fmt.Errorf("read persisted prune mode: %w", err)
	} else if ok {
		report.PruneModePersisted = true
		if report.PruneMode == "" {
			report.PruneMode = persisted
		} else if persisted != report.PruneMode {
			report.Status = "critical"
			report.Issues = append(report.Issues, jsonrpc.StorageAlertIssue{
				Component: "mode",
				Severity:  "critical",
				Kind:      "prune-mode-mismatch",
				Detail:    fmt.Sprintf("persisted prune mode %q does not match runtime mode %q", persisted, report.PruneMode),
			})
		}
	}

	freezerStatus, err := b.FreezerStatus()
	if err != nil {
		return nil, err
	}
	if freezerStatus != nil && freezerStatus.Available && freezerStatus.Physical != nil {
		for _, table := range freezerStatus.Physical.Tables {
			if table.HiddenTail > table.PhysicalTail {
				report.FreezerIssues++
				if report.FreezerStatus == "ok" {
					report.FreezerStatus = "warning"
				}
				report.Issues = append(report.Issues, jsonrpc.StorageAlertIssue{
					Component: "freezer",
					Severity:  "warning",
					Kind:      "hidden-tail-bytes",
					Detail:    fmt.Sprintf("table %s has hidden tail %d > physical tail %d (%d bytes)", table.Name, table.HiddenTail, table.PhysicalTail, table.HiddenSize),
				})
			}
		}
	}

	var (
		snapshotIter   ethdb.Iteratee       = b.chain.DB()
		snapshotReader ethdb.KeyValueReader = b.chain.DB()
	)
	if snapFactory, ok := b.chain.DB().(pointread.KeyValueSnapshotter); ok {
		if snap, snapErr := snapFactory.NewKeyValueSnapshot(); snapErr == nil && snap != nil {
			defer snap.Close()
			snapshotIter = snap
			snapshotReader = snap
		}
	}

	stageStatus, err := b.stageStatusWithSource(snapshotIter, snapshotReader)
	if err != nil {
		return nil, err
	}
	if stageStatus != nil {
		report.StageStatus = stageStatus.Status
		report.StageIssues = len(stageStatus.IssueDetails)
		report.StagePipeline = stageStatus.Pipeline
		for _, issue := range stageStatus.IssueDetails {
			report.Issues = append(report.Issues, jsonrpc.StorageAlertIssue{
				Component: "stage",
				Severity:  "critical",
				Kind:      issue.Kind,
				Detail:    issue.Detail,
			})
		}
	}

	muhashReader := snapshotReader
	if head, present, err := rawdb.ReadStateCommitmentHead(muhashReader); err != nil {
		report.MuHashStatus = "critical"
		report.Issues = append(report.Issues, jsonrpc.StorageAlertIssue{
			Component: "muhash",
			Severity:  "critical",
			Kind:      "muhash-head-read-error",
			Detail:    err.Error(),
		})
	} else if !present {
		if report.HeadBlock > 0 {
			report.MuHashStatus = "warning"
			report.Issues = append(report.Issues, jsonrpc.StorageAlertIssue{
				Component: "muhash",
				Severity:  "warning",
				Kind:      "muhash-head-absent",
				Detail:    fmt.Sprintf("MuHash3072 HEAD missing at chain head %d", report.HeadBlock),
			})
		}
	} else {
		report.MuHashHeadBlock = head.BlockNum
		report.MuHashRoot = "0x" + head.Root.Hex()
		latestRoot, hasLatest, rootErr := rawdb.ReadLatestDomainCommitmentRoot(muhashReader)
		if rootErr != nil {
			report.MuHashStatus = "critical"
			report.Issues = append(report.Issues, jsonrpc.StorageAlertIssue{
				Component: "muhash",
				Severity:  "critical",
				Kind:      "muhash-root-read-error",
				Detail:    rootErr.Error(),
			})
		} else if !hasLatest || latestRoot != head.Root {
			report.MuHashStatus = "critical"
			report.Issues = append(report.Issues, jsonrpc.StorageAlertIssue{
				Component: "muhash",
				Severity:  "critical",
				Kind:      "muhash-head-root-mismatch",
				Detail:    fmt.Sprintf("MuHash3072 HEAD root %x does not match latest commitment root %x (present=%t)", head.Root, latestRoot, hasLatest),
			})
		} else if report.SolidifiedBlock > head.BlockNum+64 {
			report.MuHashStatus = "warning"
			report.Issues = append(report.Issues, jsonrpc.StorageAlertIssue{
				Component: "muhash",
				Severity:  "warning",
				Kind:      "muhash-head-lag",
				Detail:    fmt.Sprintf("durable MuHash3072 HEAD block %d lags solidified block %d", head.BlockNum, report.SolidifiedBlock),
			})
		}
	}

	if report.Status != "critical" {
		if report.FreezerStatus == "critical" || report.StageStatus == "critical" || report.MuHashStatus == "critical" {
			report.Status = "critical"
		} else if report.FreezerStatus == "warning" || report.StageStatus == "warning" || report.MuHashStatus == "warning" {
			report.Status = "warning"
		}
	}
	return report, nil
}

func (b *TronBackend) StageStatus() (*jsonrpc.StageStatus, error) {
	if b == nil || b.chain == nil {
		status := &jsonrpc.StageStatus{Status: "ok"}
		status.Complete = true
		status.Pipeline.Complete = true
		return status, nil
	}
	var (
		iter   ethdb.Iteratee       = b.chain.DB()
		reader ethdb.KeyValueReader = b.chain.DB()
	)
	if snapFactory, ok := b.chain.DB().(pointread.KeyValueSnapshotter); ok {
		if snap, snapErr := snapFactory.NewKeyValueSnapshot(); snapErr == nil && snap != nil {
			defer snap.Close()
			iter = snap
			reader = snap
		}
	}
	return b.stageStatusWithSource(iter, reader)
}

func (b *TronBackend) stageStatusWithSource(iter ethdb.Iteratee, hotReader ethdb.KeyValueReader) (*jsonrpc.StageStatus, error) {
	status := &jsonrpc.StageStatus{Status: "ok"}
	if b == nil || b.chain == nil {
		status.Complete = true
		status.Pipeline.Complete = true
		return status, nil
	}

	progress := make(map[rawdb.StageID]rawdb.StageProgress)
	if err := rawdb.IterateStageProgress(iter, func(row rawdb.StageProgress) (bool, error) {
		progress[row.Stage] = row
		return true, nil
	}); err != nil {
		return nil, fmt.Errorf("read stage progress: %w", err)
	}

	known := rawdb.KnownStageProgressStages()
	seen := make(map[rawdb.StageID]struct{}, len(known))
	status.Stages = make([]jsonrpc.StageStatusRow, 0, len(known)+len(progress))
	for _, stage := range known {
		seen[stage] = struct{}{}
		row, ok := progress[stage]
		status.Stages = append(status.Stages, b.stageStatusRow(stage, row, ok, hotReader))
	}

	unknown := make([]rawdb.StageID, 0)
	for stage := range progress {
		if _, ok := seen[stage]; ok {
			continue
		}
		unknown = append(unknown, stage)
	}
	sort.Slice(unknown, func(i, j int) bool { return string(unknown[i]) < string(unknown[j]) })
	for _, stage := range unknown {
		status.UnknownStages = append(status.UnknownStages, string(stage))
		status.Stages = append(status.Stages, b.stageStatusRow(stage, progress[stage], true, hotReader))
	}

	pipeline := rawdb.PlanStageProgressPipelineCursor(progress)
	status.Pipeline = stageStatusPipelineJSON(pipeline)
	status.Complete = pipeline.Complete
	status.Pending = pipeline.Pending

	status.IssueDetails = b.stageStatusIssueDetails(status.Stages, pipeline.Issues)
	status.Issues = make([]string, 0, len(status.IssueDetails))
	for _, issue := range status.IssueDetails {
		status.Issues = append(status.Issues, issue.Detail)
	}
	if len(status.IssueDetails) > 0 {
		status.Status = "critical"
	}
	return status, nil
}

func (b *TronBackend) stageStatusRow(stage rawdb.StageID, progress rawdb.StageProgress, present bool, hotReader ethdb.KeyValueReader) jsonrpc.StageStatusRow {
	row := jsonrpc.StageStatusRow{
		Stage:    string(stage),
		Group:    stageStatusGroup(stage),
		Present:  present,
		Verified: "absent",
	}
	if !present {
		return row
	}
	row.BlockNum = progress.BlockNum
	row.HashBound = progress.HasBlockHash
	if progress.HasBlockHash {
		row.BlockHash = stageStatusHash(progress.BlockHash)
	}
	row.Verified, row.CanonicalHash, row.Details = b.stageStatusVerification(stage, progress, hotReader)
	return row
}

func (b *TronBackend) stageStatusVerification(stage rawdb.StageID, progress rawdb.StageProgress, hotReader ethdb.KeyValueReader) (string, string, []string) {
	if !progress.HasBlockHash {
		return "unbound", "", nil
	}
	if !stageRequiresCanonicalVerification(stage) {
		return "hash-bound", "", nil
	}
	canonical, details := b.stageStatusCanonicalHashWithReader(stage, progress, hotReader)
	if stageStatusDetailsHaveReadError(details) {
		return "error", "", details
	}
	if canonical == (tcommon.Hash{}) {
		if stageAllowsExpiredBeforeBlockTail(stage) && b != nil && b.chain != nil {
			if expiryTail := b.chain.LowestBlockNum(); expiryTail > 0 && progress.BlockNum > 0 && progress.BlockNum < expiryTail {
				return "canonical", "", []string{fmt.Sprintf("expiredBefore=%d", expiryTail)}
			}
		}
		return "missing-canonical", "", details
	}
	if canonical != progress.BlockHash {
		return "mismatch", stageStatusHash(canonical), details
	}
	return "canonical", stageStatusHash(canonical), details
}

func (b *TronBackend) stageStatusCanonicalHash(stage rawdb.StageID, progress rawdb.StageProgress) (tcommon.Hash, []string) {
	return b.stageStatusCanonicalHashWithReader(stage, progress, nil)
}

func (b *TronBackend) stageStatusCanonicalHashWithReader(stage rawdb.StageID, progress rawdb.StageProgress, hotReader ethdb.KeyValueReader) (tcommon.Hash, []string) {
	if b == nil || b.chain == nil {
		return tcommon.Hash{}, nil
	}
	canonical := b.chain.ChainDB()
	if canonical == nil {
		return tcommon.Hash{}, []string{"canonicalError=\"chain DB unavailable\""}
	}
	hash, ok, err := rawdb.ReadBlockHashByNumberStrict(canonical, progress.BlockNum)
	if err != nil {
		return tcommon.Hash{}, []string{fmt.Sprintf("canonicalError=%q", err.Error())}
	}
	if ok && hash != (tcommon.Hash{}) {
		return hash, nil
	}
	if !stageAllowsStateTxRangeHashFallback(stage) {
		return tcommon.Hash{}, nil
	}
	if h, ok := b.chain.buffer.LayerHistoryByBlock(progress.BlockNum); ok && h.HasState() {
		return h.BlockHash, nil
	}
	if j := b.chain.archiveJournal; j != nil {
		view, release := j.PinStateView(progress.BlockNum)
		row, ok, err := view.ReadStateTxRange(progress.BlockNum)
		release()
		if err != nil {
			return tcommon.Hash{}, []string{fmt.Sprintf("stateTxRangeError=%q", err.Error())}
		}
		if ok {
			return row.BlockHash, nil
		}
	}
	txRangeReader := hotReader
	if txRangeReader == nil {
		txRangeReader = canonical
	}
	row, ok, err := rawdb.ReadStateTxRange(txRangeReader, progress.BlockNum)
	if err != nil {
		return tcommon.Hash{}, []string{fmt.Sprintf("stateTxRangeError=%q", err.Error())}
	}
	if ok {
		return row.BlockHash, nil
	}
	if cold, ok := b.stateColdHistory.(state.StateDomainChangeColdTxRange); ok {
		coldRow, coldOK, coldErr := cold.StateTxRangeForBlock(progress.BlockNum)
		if coldErr != nil {
			return tcommon.Hash{}, []string{fmt.Sprintf("coldStateTxRangeError=%q", coldErr.Error())}
		}
		if coldOK {
			return coldRow.BlockHash, nil
		}
	}
	return tcommon.Hash{}, nil
}

func (b *TronBackend) stageStatusIssueDetails(rows []jsonrpc.StageStatusRow, orderIssues []rawdb.StageProgressOrderIssue) []jsonrpc.StageStatusIssue {
	var details []jsonrpc.StageStatusIssue
	for _, row := range rows {
		if !row.Present || !stageRequiresCanonicalVerification(rawdb.StageID(row.Stage)) {
			continue
		}
		switch row.Verified {
		case "canonical":
			continue
		default:
			detail := fmt.Sprintf("%s verified=%s", row.Stage, row.Verified)
			if row.BlockNum > 0 || row.BlockHash != "" {
				detail = fmt.Sprintf("%s block=%d hash=%s", detail, row.BlockNum, row.BlockHash)
			}
			if row.CanonicalHash != "" {
				detail = fmt.Sprintf("%s canonical=%s", detail, row.CanonicalHash)
			}
			if len(row.Details) > 0 {
				detail = fmt.Sprintf("%s %s", detail, strings.Join(row.Details, " "))
			}
			details = append(details, jsonrpc.StageStatusIssue{
				Kind:   "stage-verification",
				Stage:  row.Stage,
				Detail: detail,
			})
		}
	}
	for _, issue := range orderIssues {
		details = append(details, jsonrpc.StageStatusIssue{
			Kind:            "stage-order",
			Stage:           string(issue.Downstream),
			Upstream:        string(issue.Upstream),
			Detail:          issue.String(),
			DownstreamValue: issue.DownstreamBlock,
			UpstreamValue:   issue.UpstreamBlock,
			HashMismatch:    issue.HashMismatch,
			MissingUpstream: issue.MissingUpstream,
		})
	}
	return details
}

func stageStatusPipelineJSON(cursor rawdb.StageProgressPipelineCursor) jsonrpc.StageStatusPipeline {
	out := jsonrpc.StageStatusPipeline{
		Complete: cursor.Complete,
		Pending:  cursor.Pending,
		Issues:   len(cursor.Issues),
		Tasks:    make([]jsonrpc.StageStatusPipelineTask, 0, len(cursor.Tasks)),
	}
	for _, task := range cursor.Tasks {
		item := jsonrpc.StageStatusPipelineTask{
			Stage:          string(task.Stage),
			Upstream:       string(task.Upstream),
			Status:         string(task.Status),
			TargetValue:    task.TargetBlock,
			CurrentValue:   task.CurrentBlock,
			CurrentPresent: task.Status != rawdb.StageProgressPipelineTaskMissing,
		}
		if task.TargetHasHash {
			item.TargetHash = stageStatusHash(task.TargetHash)
		}
		if task.CurrentHasHash {
			item.CurrentHash = stageStatusHash(task.CurrentHash)
		}
		out.Tasks = append(out.Tasks, item)
	}
	return out
}

func stageRequiresCanonicalVerification(stage rawdb.StageID) bool {
	switch stage {
	case rawdb.StageHeaders,
		rawdb.StageBodies,
		rawdb.StageExecution,
		rawdb.StageCommitment,
		rawdb.StageFinish,
		rawdb.StageTxLookup,
		rawdb.StageStateHistoryIndex,
		rawdb.StageSyncImport,
		rawdb.StageSyncExecution,
		rawdb.StageSyncCommitment,
		rawdb.StageSyncFinish,
		rawdb.StageChainFreezer,
		rawdb.StageChainBlockExpiry,
		rawdb.StageSnapshotBuild,
		rawdb.StageSnapshotLatestBuild,
		rawdb.StageSnapshotEventLogBuild,
		rawdb.StageCallTraceIndex,
		rawdb.StageSnapshotCallTraceBuild,
		rawdb.StageCallTraceHotPrune,
		rawdb.StageSnapshotChainLookupPrune,
		rawdb.StageSnapshotSectionBloomPrune,
		rawdb.StageSnapshotBalanceTracePrune,
		rawdb.StageSnapshotChainFreezerTailPrune:
		return true
	default:
		return false
	}
}

func stageAllowsExpiredBeforeBlockTail(stage rawdb.StageID) bool {
	if stageAllowsStateTxRangeHashFallback(stage) {
		return true
	}
	switch stage {
	case rawdb.StageChainFreezer,
		rawdb.StageChainFreezerStateRootPrune,
		rawdb.StageChainFreezerBlockHashPrune,
		rawdb.StageSyncImport,
		rawdb.StageSyncExecution,
		rawdb.StageSyncCommitment,
		rawdb.StageSyncFinish:
		return true
	default:
		return false
	}
}

func stageAllowsStateTxRangeHashFallback(stage rawdb.StageID) bool {
	switch stage {
	case rawdb.StageSnapshotChainLookupPrune,
		rawdb.StageSnapshotChainFreezerTailPrune,
		rawdb.StageSnapshotBuild,
		rawdb.StageSnapshotLatestBuild,
		rawdb.StageSnapshotEventLogBuild,
		rawdb.StageCallTraceIndex,
		rawdb.StageSnapshotCallTraceBuild,
		rawdb.StageCallTraceHotPrune,
		rawdb.StageSnapshotSectionBloomPrune,
		rawdb.StageSnapshotBalanceTracePrune:
		return true
	default:
		return false
	}
}

func stageStatusGroup(stage rawdb.StageID) string {
	switch stage {
	case rawdb.StageHeaders, rawdb.StageBodies, rawdb.StageExecution, rawdb.StageCommitment, rawdb.StageFinish:
		return "canonical"
	case rawdb.StageTxLookup, rawdb.StageStateHistoryIndex, rawdb.StageCallTraceIndex:
		return "derived"
	case rawdb.StageSyncInventory, rawdb.StageSyncBodies, rawdb.StageSyncBodiesReady, rawdb.StageSyncImport, rawdb.StageSyncExecution, rawdb.StageSyncCommitment, rawdb.StageSyncFinish:
		return "sync"
	case rawdb.StageSnapshotInstall, rawdb.StageSnapshotBuild, rawdb.StageSnapshotLatestBuild, rawdb.StageSnapshotEventLogBuild, rawdb.StageSnapshotCallTraceBuild, rawdb.StageSnapshotLatest, rawdb.StageSnapshotHistory, rawdb.StageSnapshotAccessor, rawdb.StageSnapshotCommitmentFlush:
		return "snapshot"
	case rawdb.StageSnapshotHotPrune, rawdb.StageSnapshotPrune, rawdb.StageCallTraceHotPrune, rawdb.StageSnapshotChainLookupPrune, rawdb.StageSnapshotSectionBloomPrune, rawdb.StageSnapshotBalanceTracePrune, rawdb.StageSnapshotChainFreezerTailPrune:
		return "prune"
	case rawdb.StageChainFreezer, rawdb.StageChainBlockExpiry:
		return "freezer"
	default:
		return "unknown"
	}
}

func stageStatusHash(hash tcommon.Hash) string {
	return "0x" + hash.Hex()
}

func stageStatusDetailsHaveReadError(details []string) bool {
	for _, detail := range details {
		if strings.Contains(detail, "Error=") {
			return true
		}
	}
	return false
}

func (b *TronBackend) ChainID() int64 {
	genHash := b.chain.effectiveGenesisHash()
	if genHash == params.MainnetGenesisHash || genHash == params.NileGenesisHash {
		return int64(binary.BigEndian.Uint32(genHash[28:32]))
	}
	return b.chain.Config().ChainID
}

// ── M5.2 PR-1: JSON-RPC node metadata ────────────────────────────────────────

func (b *TronBackend) GasPrice() int64 {
	dp := b.scalarHeadDynamicProperties()
	if dp == nil {
		return 0
	}
	return dp.EnergyFee()
}

// GasPriceAt returns the historical SUN price at the receipt's block
// timestamp. A proposal price applies strictly after its expiration time,
// matching java-tron's price-history lookup.
func (b *TronBackend) GasPriceAt(timestamp int64) (int64, error) {
	session, statedb, err := b.openPinnedHeadState()
	if err != nil {
		return 0, err
	}
	defer session.Close()
	history, ok, err := statedb.GetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte("energy_price_history"))
	if err != nil {
		return 0, err
	}
	if stateErr := statedb.Error(); stateErr != nil {
		return 0, stateErr
	}
	defaults := state.NewDynamicProperties()
	if !ok {
		// java-tron initializes absent energy price history to 0:100.
		// Go's rooted dynamic properties represent unchanged defaults sparsely.
		history = []byte(defaults.EnergyPriceHistory())
	}
	if fee, err := energyPriceFromHistory(timestamp, string(history)); err == nil {
		return fee, nil
	}
	// Wallet.getEnergyFee(timestamp) uses the current protocol setting when
	// the history has no qualifying price or parsing fails.
	fee, exists, err := statedb.GetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte("energy_fee"))
	if err != nil {
		return 0, err
	}
	if stateErr := statedb.Error(); stateErr != nil {
		return 0, stateErr
	}
	if !exists {
		return defaults.EnergyFee(), nil
	}
	if len(fee) != 8 {
		return 0, fmt.Errorf("energy_fee has length %d, want 8", len(fee))
	}
	return int64(binary.BigEndian.Uint64(fee)), nil
}

func energyPriceFromHistory(timestamp int64, history string) (int64, error) {
	entries := strings.Split(history, ",")
	for i := len(entries) - 1; i >= 0; i-- {
		effective, price, ok := strings.Cut(entries[i], ":")
		start, timeErr := strconv.ParseInt(effective, 10, 64)
		fee, priceErr := strconv.ParseInt(price, 10, 64)
		if !ok || timeErr != nil || priceErr != nil || fee < 0 {
			return 0, fmt.Errorf("invalid energy price history entry %q", entries[i])
		}
		if timestamp > start {
			return fee, nil
		}
	}
	return 0, fmt.Errorf("no historical energy price at timestamp %d", timestamp)
}

func (b *TronBackend) PeerCount() int {
	if b.peersFunc == nil {
		return 0
	}
	return len(b.peersFunc())
}

func (b *TronBackend) BlockNumber() uint64 {
	if head := b.CurrentBlock(); head != nil {
		return head.Number()
	}
	return 0
}

func (b *TronBackend) GetBalance(addr tcommon.Address) (int64, error) {
	session, statedb, err := b.openPinnedHeadState()
	if err != nil {
		return 0, fmt.Errorf("open head state: %w", err)
	}
	defer session.Close()
	bal := statedb.GetBalance(addr)
	if stateErr := statedb.Error(); stateErr != nil {
		return 0, fmt.Errorf("read balance: %w", stateErr)
	}
	return bal, nil
}

func (b *TronBackend) GetAccountBalanceTrace(req *contractpb.AccountBalanceRequest) (*contractpb.AccountBalanceResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("account balance request required")
	}
	accountID := req.GetAccountIdentifier()
	if accountID == nil || len(accountID.GetAddress()) == 0 {
		return nil, fmt.Errorf("account_identifier address is null")
	}
	block, err := b.balanceTraceBlock(req.GetBlockIdentifier())
	if err != nil {
		return nil, err
	}
	owner := accountID.GetAddress()
	traceBlock, balance, ok, err := rawdb.ReadAccountTraceAtOrBefore(b.chain.chaindb, owner, int64(block.Number()))
	if err != nil {
		return nil, err
	}
	if traceBlock < 0 || uint64(traceBlock) > block.Number() {
		return nil, fmt.Errorf("invalid account trace height %d", traceBlock)
	}
	id := blockBalanceIdentifier(block)
	lowest := b.chain.LowestBlockNum()
	expired := block.Number() > 0 && lowest > 1
	// A surviving genesis row alone cannot prove there were no later changes
	// in the expired interval. Prefer a recorded non-genesis floor, even if
	// its body has expired and only cold trace/hash metadata survives.
	if ok && traceBlock > 0 && uint64(traceBlock) != block.Number() {
		if uint64(traceBlock) < lowest {
			id, err = b.expiredBalanceTraceID(traceBlock)
			if err != nil {
				return nil, err
			}
			ok = id != nil
		} else {
			prev, err := b.GetBlockByNumber(uint64(traceBlock))
			if err != nil {
				return nil, err
			}
			id = blockBalanceIdentifier(prev)
		}
	}
	if !ok || traceBlock == 0 {
		id = blockBalanceIdentifier(block)
		var genesisID *contractpb.BlockBalanceTrace_BlockIdentifier
		var genesisBalance int64
		if !expired {
			genesis, err := b.GetBlockByNumber(0)
			if err != nil {
				return nil, err
			}
			if ok {
				genesisBalance, genesisID = balance, blockBalanceIdentifier(genesis)
			} else {
				data, err := genesisBalanceTrace(genesis)
				if err != nil {
					return nil, err
				}
				if bal, found := data.accountBalances[tcommon.BytesToAddress(owner)]; found && len(owner) == tcommon.AddressLength {
					genesisBalance, genesisID = bal, data.trace.BlockIdentifier
				}
			}
		}
		// On history-only nodes an allocation may have changed without any
		// account trace ever being recorded. Verify against historical state.
		cfg := b.chain.Config()
		switch {
		case genesisID != nil && (block.Number() == 0 || cfg == nil || !cfg.HistoryEnabled || cfg.BalanceTraceEnabled):
			balance, id = genesisBalance, genesisID
		case cfg != nil && cfg.HistoryEnabled:
			balance, err = b.GetBalanceAt(tcommon.BytesToAddress(owner), block.Number())
			if err != nil {
				if expired && (errors.Is(err, ErrArchiveHistoryPruned) || errors.Is(err, ErrArchiveHistoryDisabled)) {
					return nil, &BlockHistoryPrunedError{Requested: 1, RangeEnd: lowest - 1, LowestBlockNum: lowest}
				}
				return nil, err
			}
			if genesisID != nil && balance == genesisBalance {
				id = genesisID
			}
		case expired:
			return nil, &BlockHistoryPrunedError{Requested: 1, RangeEnd: lowest - 1, LowestBlockNum: lowest}
		default:
			_, traced, err := b.readCanonicalBlockBalanceTraceStrict(block)
			if err != nil {
				return nil, err
			}
			if !traced {
				return nil, fmt.Errorf("balance trace unavailable for block %d", block.Number())
			}
			balance = 0
		}
	}
	cur, err := b.GetBlockByNumber(block.Number())
	if err != nil {
		return nil, err
	}
	if cur.Hash() != block.Hash() {
		return nil, fmt.Errorf("block %d (%s) is no longer canonical", block.Number(), block.Hash().Hex())
	}
	return &contractpb.AccountBalanceResponse{Balance: balance, BlockIdentifier: id}, nil
}

func (b *TronBackend) expiredBalanceTraceID(height int64) (*contractpb.BlockBalanceTrace_BlockIdentifier, error) {
	trace, _, err := rawdb.ReadBlockBalanceTraceStrict(b.chain.chaindb, height)
	if err != nil {
		return nil, err
	}
	id := trace.GetBlockIdentifier()
	hash, found, err := rawdb.ReadBlockHashByNumberStrict(b.chain.chaindb, uint64(height))
	if err != nil {
		return nil, err
	}
	if !found {
		// The bounded recent-hash ring can outlive the block body.
		hash, found = rawdb.ReadBlockHashKV(b.chain.chaindb, uint64(height))
	}
	if len(id.GetHash()) == tcommon.HashLength {
		if found && !bytes.Equal(hash[:], id.Hash) {
			return nil, fmt.Errorf("account trace hash mismatch at block %d", height)
		}
		return id, nil
	}
	if found {
		return &contractpb.BlockBalanceTrace_BlockIdentifier{Number: height, Hash: hash.Bytes()}, nil
	}
	return nil, nil
}

func isRawDBBalanceTraceHashMismatchError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "block balance trace payload hash ") &&
		strings.Contains(msg, " does not match canonical block ")
}

func (b *TronBackend) readCanonicalBlockBalanceTraceStrict(block *types.Block) (*contractpb.BlockBalanceTrace, bool, error) {
	if block == nil {
		return nil, false, fmt.Errorf("nil block for balance trace lookup")
	}
	blockNum := block.Number()
	canonHash := types.CanonicalJavaBlockHash(block)
	goHash := block.Hash()
	canonID := blockBalanceIdentifier(block)

	trace, ok, err := rawdb.ReadBlockBalanceTraceStrict(b.chain.chaindb, int64(blockNum))
	if err != nil {
		// Only recover when rawdb specifically rejected a payload hash mismatch (never
		// for canonical-block ReadBlockStrict storage/decode failures or number/length
		// validation errors), and only after confirming the live canonical block at
		// blockNum is still this exact block (P2-R22-04).
		if !ok || trace == nil || !isRawDBBalanceTraceHashMismatchError(err) {
			return nil, ok, err
		}
		traceID := trace.GetBlockIdentifier()
		if traceID == nil || traceID.GetNumber() != canonID.GetNumber() || !bytes.Equal(traceID.GetHash(), canonHash.Bytes()) {
			return nil, ok, err
		}
		liveBlock, hasLive, liveErr := rawdb.ReadBlockStrict(b.chain.chaindb, blockNum)
		if liveErr != nil {
			return nil, false, liveErr
		}
		if !hasLive || types.CanonicalJavaBlockHash(liveBlock) != canonHash {
			return nil, false, fmt.Errorf("number and hash do not match")
		}
		return normalizeBalanceTraceIDs(trace, block), true, nil
	}
	if !ok && blockNum == 0 {
		data, err := genesisBalanceTrace(block)
		if err != nil {
			return nil, false, err
		}
		return data.trace, true, nil
	}
	if !ok || trace == nil {
		return trace, ok, nil
	}

	// Verify the returned trace belongs to this exact block before normalizing so a
	// same-height reorganization between balanceTraceBlock and ReadBlockBalanceTraceStrict
	// can never relabel block B's balance operations with block A's identifier (P2-R22-04).
	if traceID := trace.GetBlockIdentifier(); traceID != nil {
		if traceID.GetNumber() != canonID.GetNumber() {
			return nil, false, fmt.Errorf("rawdb: block balance trace payload number %d does not match block %d", traceID.GetNumber(), blockNum)
		}
		if len(traceID.GetHash()) > 0 &&
			!bytes.Equal(traceID.GetHash(), canonHash.Bytes()) &&
			!bytes.Equal(traceID.GetHash(), goHash.Bytes()) {
			return nil, false, fmt.Errorf("number and hash do not match")
		}
	}
	liveBlock, hasLive, liveErr := rawdb.ReadBlockStrict(b.chain.chaindb, blockNum)
	if liveErr != nil {
		return nil, false, liveErr
	}
	if !hasLive || types.CanonicalJavaBlockHash(liveBlock) != canonHash {
		return nil, false, fmt.Errorf("number and hash do not match")
	}
	if trace.BlockIdentifier == nil || !bytes.Equal(trace.BlockIdentifier.Hash, canonID.Hash) {
		cloned := proto.Clone(trace).(*contractpb.BlockBalanceTrace)
		cloned.BlockIdentifier = canonID
		trace = cloned
	}
	return normalizeBalanceTraceIDs(trace, block), true, nil
}

func (b *TronBackend) GetBlockBalanceTrace(id *contractpb.BlockBalanceTrace_BlockIdentifier) (*contractpb.BlockBalanceTrace, error) {
	block, err := b.balanceTraceBlock(id)
	if err != nil {
		return nil, err
	}
	trace, ok, err := b.readCanonicalBlockBalanceTraceStrict(block)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("block balance trace %d not found", block.Number())
	}
	return trace, nil
}

func (b *TronBackend) GetCode(addr tcommon.Address) ([]byte, error) {
	session, err := b.openPinnedHeadSession(context.Background())
	if err != nil {
		return nil, fmt.Errorf("read head state root: %w", err)
	}
	defer session.Close()
	statedb, err := b.openStateInSession(session.headRoot, session)
	if err != nil {
		return nil, fmt.Errorf("open head state: %w", err)
	}
	baseCodeKV, baseColdCode, coldCutoff, srcErr := b.resolveStrictStateCodeSources(session.headNum, session)
	if srcErr != nil {
		return nil, srcErr
	}
	codeReader, coldCode := attachStrictStateCodeReaders(statedb, baseCodeKV, baseColdCode, coldCutoff)
	code, err := readContractCodeChecked(statedb, addr, false)
	if checkErr := codeReader.Check(coldCode); checkErr != nil {
		return nil, wrapContractInfraError(checkErr)
	}
	if err != nil {
		return nil, err
	}
	if len(code) == 0 {
		return nil, nil
	}
	return append([]byte(nil), code...), nil
}

func (b *TronBackend) GetStorageAt(addr tcommon.Address, slot tcommon.Hash) (tcommon.Hash, error) {
	session, statedb, err := b.openPinnedHeadState()
	if err != nil {
		return tcommon.Hash{}, fmt.Errorf("open head state: %w", err)
	}
	defer session.Close()
	val, err := statedb.GetStateStrict(addr, slot)
	if err != nil {
		return tcommon.Hash{}, err
	}
	if stateErr := statedb.Error(); stateErr != nil {
		return tcommon.Hash{}, stateErr
	}
	return val, nil
}

func (b *TronBackend) balanceTraceBlock(id *contractpb.BlockBalanceTrace_BlockIdentifier) (*types.Block, error) {
	if id == nil {
		return nil, fmt.Errorf("block_identifier null")
	}
	if id.GetNumber() < 0 {
		return nil, fmt.Errorf("block_identifier number less than 0")
	}
	if len(id.GetHash()) != tcommon.HashLength {
		return nil, fmt.Errorf("block_identifier hash length not equals 32")
	}
	block, err := b.GetBlockByNumber(uint64(id.GetNumber()))
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(types.CanonicalJavaBlockHash(block).Bytes(), id.GetHash()) {
		return nil, fmt.Errorf("number and hash do not match")
	}
	return block, nil
}

func blockBalanceIdentifier(block *types.Block) *contractpb.BlockBalanceTrace_BlockIdentifier {
	if block == nil {
		return nil
	}
	canonHash := types.CanonicalJavaBlockHash(block)
	return &contractpb.BlockBalanceTrace_BlockIdentifier{
		Number: int64(block.Number()),
		Hash:   append([]byte(nil), canonHash.Bytes()...),
	}
}

// ErrArchiveHistoryDisabled is returned by the *At archive-query methods
// when the caller asks for a historical block (blockNum < head) on a node
// that wasn't synced with --history.enabled. Such a node has no temporal
// domain changes on disk, so the historical answer is unrecoverable; rather
// than silently returning the live value (which would be wrong for any block
// < head) the backend surfaces this clear error. Queries AT head are still
// served from live state and never hit this path.
var ErrArchiveHistoryDisabled = fmt.Errorf("archive history not available: node not running with --history.enabled")

// ErrPrunedHistoryCode is the EIP-4444 JSON-RPC error code returned when a
// client queries expired block history or pruned state history.
const ErrPrunedHistoryCode = 4444

// ErrBlockHistoryPruned is returned when a query requests canonical blocks,
// receipts, or logs older than the node's LowestBlockNum after block expiry.
var ErrBlockHistoryPruned = errors.New("pruned history unavailable")

// BlockHistoryPrunedError carries EIP-4444 block-expiry metadata and implements
// ErrorCode() int (4444) for JSON-RPC as well as PrunedHistory() bool for
// TRON HTTP and gRPC adapters.
type BlockHistoryPrunedError struct {
	Requested      uint64
	RangeEnd       uint64
	LowestBlockNum uint64
}

func (e *BlockHistoryPrunedError) Error() string {
	if e.RangeEnd > e.Requested {
		return fmt.Sprintf("%s: requested block range [%d,%d] overlaps expired blocks below lowest_available=%d",
			ErrBlockHistoryPruned, e.Requested, e.RangeEnd, e.LowestBlockNum)
	}
	return fmt.Sprintf("%s: requested=%d lowest_available=%d",
		ErrBlockHistoryPruned, e.Requested, e.LowestBlockNum)
}

func (e *BlockHistoryPrunedError) Unwrap() error       { return ErrBlockHistoryPruned }
func (e *BlockHistoryPrunedError) ErrorCode() int      { return ErrPrunedHistoryCode }
func (e *BlockHistoryPrunedError) PrunedHistory() bool { return true }

// ArchiveHistoryPrunedError wraps ErrArchiveHistoryPruned with EIP-4444 error
// code 4444 and PrunedHistory() marker while preserving the existing message
// format ("archive history pruned for requested block: requested=... first_available=...").
type ArchiveHistoryPrunedError struct {
	Requested      uint64
	FirstAvailable uint64
}

func (e *ArchiveHistoryPrunedError) Error() string {
	return fmt.Sprintf("%s: requested=%d first_available=%d",
		ErrArchiveHistoryPruned, e.Requested, e.FirstAvailable)
}

func (e *ArchiveHistoryPrunedError) Unwrap() error       { return ErrArchiveHistoryPruned }
func (e *ArchiveHistoryPrunedError) ErrorCode() int      { return ErrPrunedHistoryCode }
func (e *ArchiveHistoryPrunedError) PrunedHistory() bool { return true }

func (b *TronBackend) checkBlockNumberNotExpired(blockNum uint64) error {
	if blockNum == 0 || b == nil || b.chain == nil {
		return nil
	}
	if lowest := b.chain.LowestBlockNum(); lowest > 0 && blockNum < lowest {
		return &BlockHistoryPrunedError{Requested: blockNum, LowestBlockNum: lowest}
	}
	return nil
}

func (b *TronBackend) checkBlockRangeNotExpired(from, to uint64) error {
	if b == nil || b.chain == nil || to < from {
		return nil
	}
	lowest := b.chain.LowestBlockNum()
	if lowest == 0 {
		return nil
	}
	// Genesis #0 is pinned hot; any positive height < lowest has expired.
	if from == 0 {
		if to == 0 || lowest <= 1 {
			return nil
		}
		return &BlockHistoryPrunedError{Requested: 1, RangeEnd: to, LowestBlockNum: lowest}
	}
	if from < lowest {
		return &BlockHistoryPrunedError{Requested: from, RangeEnd: to, LowestBlockNum: lowest}
	}
	return nil
}

// ErrArchiveHistoryPruned is returned when a historical query asks for a block
// below the local flat-history retention floor. In full mode the domain pruner
// deletes StateTxRange/StateDomainChange rows below the retention window, so
// reconstructing those heights would silently skip required rollback deltas and return an
// unverifiable state.
var ErrArchiveHistoryPruned = fmt.Errorf("archive history pruned for requested block")

// historyReaderAt builds a single-use PersistentHistoryReader for one
// archive query and reports the chain head number it was constructed
// against. The reader walks temporal domain rows newest-first from head down
// to the requested block, so its `db` and `live` baseline must agree on "head":
//
//   - db = b.chain.buffer — the buffer overlay sees temporal rows for blocks
//     applied but not yet flushed to disk (head can lead the flushed/
//     solidified boundary by ~19 blocks on mainnet DPoS), matching the
//     fork-rewind-safe reader the reorg tests exercise.
//   - live = StateDB opened at the head's committed state root — the flat
//     account view the reader rolls domain changes back from, the same
//     baseline the live GetBalance/GetCode reads use.
//
// Production Pebble nodes pin an immutable blockbuffer + durable MVCC read
// snapshot while chainmu is held, then release chainmu before returning. The
// fixed view keeps latest flat rows, temporal rows, and headNum on the same
// boundary while allowing canonical imports to continue during a long archive
// scan. Backends without durable snapshot support (notably memorydb tests) keep
// the legacy chainmu lease until the reader is closed.
//
// Callers that serve archive/as-of API requests should use archiveStateAt so
// range, mode, and prune-window gates cannot be skipped. Direct callers remain
// responsible for the flat-history availability gate (see requireArchive) and
// must call the returned release function.
func (b *TronBackend) historyReaderAt() (*state.PersistentHistoryReader, uint64, tcommon.Hash, func(), error) {
	session, err := b.historySessionAtContext(context.Background())
	if err != nil {
		return nil, 0, tcommon.Hash{}, nil, err
	}
	return session.reader, session.headNum, session.headRoot, session.Close, nil
}

const (
	historyReadLeaseRetryInitial = 15 * time.Millisecond
	historyReadLeaseRetryMaxStep = 100 * time.Millisecond
	historyReadLeaseRetryBudget  = 5 * time.Second
)

func retryHistoryReadLeaseBusy(ctx context.Context, budget time.Duration, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	deadline := time.Now().Add(budget)
	delay := historyReadLeaseRetryInitial
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		err := fn()
		if err == nil || !errors.Is(err, snapshots.ErrHistoryReadLeaseBusy) {
			return err
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return err
		}
		wait := delay
		if wait > remaining {
			wait = remaining
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if delay < historyReadLeaseRetryMaxStep {
			delay *= 2
			if delay > historyReadLeaseRetryMaxStep {
				delay = historyReadLeaseRetryMaxStep
			}
		}
	}
}

func (b *TronBackend) historySessionAtContext(ctx context.Context, requiredBlocks ...uint64) (*archiveStateSession, error) {
	var session *archiveStateSession
	err := retryHistoryReadLeaseBusy(ctx, historyReadLeaseRetryBudget, func() error {
		var attemptErr error
		session, attemptErr = b.historySessionAtContextOnce(ctx, requiredBlocks...)
		return attemptErr
	})
	if err != nil {
		return nil, err
	}
	return session, nil
}

func (b *TronBackend) historySessionAtContextOnce(ctx context.Context, requiredBlocks ...uint64) (*archiveStateSession, error) {
	// Fast path: when backed by an MVCC snapshot-capable database (Pebble),
	// capture the read snapshot under archiveSnapshotMu.RLock() instead of
	// BlockChain.chainmu.
	if b.chain.buffer != nil {
		if session, handled, err := b.historySessionAtContextFastMVCC(ctx, requiredBlocks...); handled {
			return session, err
		}
	}
	if err := lockMutexContext(ctx, &b.chain.chainmu); err != nil {
		return nil, err
	}
	// Deep historical requests can pin the last fully promoted archive head
	// immediately. Only a request for a newer, still-in-flight block must drain
	// the commit queue to preserve exact block-tag semantics.
	head := b.chain.archiveReadableHead()
	if len(requiredBlocks) > 0 && head != nil && requiredBlocks[0] > head.Number() && b.chain.commitPending != nil {
		b.chain.WaitForCommitSettled()
		head = b.chain.archiveReadableHead()
	}
	if errPtr := b.chain.commitErr.Load(); errPtr != nil {
		b.chain.chainmu.Unlock()
		return nil, fmt.Errorf("settle archive state snapshot: %w", *errPtr)
	}
	if head == nil {
		b.chain.chainmu.Unlock()
		return nil, errors.New("archive state head is unavailable")
	}
	headNum := head.Number()
	var snapshot *blockbuffer.ReadSnapshot
	readerColdHistory := b.stateColdHistory
	var releaseDirectCold func()
	var hotHistory state.HotStateHistoryReader
	var releaseHot func()
	var snapshotErr error
	pinNonMVCCArchiveViews := func(targetHead uint64) error {
		var (
			newHot     state.HotStateHistoryReader
			newRelHot  func()
			newCold    = b.stateColdHistory
			newRelCold func()
		)
		if b.chain.ArchiveJournal() != nil && b.chain.buffer != nil {
			// Pin ArchiveJournal + blockbuffer STRICTLY BEFORE pinning cold
			// manifest so concurrent ManifestPublisher.Publish -> ReclaimStateUpTo
			// can never open a visibility gap (#10 §2.2).
			hh, rel := b.chain.buffer.NewHotHistoryView(targetHead)
			if hh != nil {
				newHot = hh
				newRelHot = rel
			}
		}
		if coldManager, ok := b.stateColdHistory.(*snapshots.Manager); ok && coldManager != nil {
			pinned, release, err := coldManager.PinHistoryReadView()
			if err != nil {
				if newRelHot != nil {
					newRelHot()
				}
				return err
			}
			if pinned != nil {
				pinned.SetColdRangeCache(b.archiveColdRangeCache())
			}
			newCold, newRelCold = pinned, release
		}
		oldRelHot := releaseHot
		oldRelCold := releaseDirectCold
		hotHistory = newHot
		releaseHot = newRelHot
		readerColdHistory = newCold
		releaseDirectCold = newRelCold
		if oldRelHot != nil {
			oldRelHot()
		}
		if oldRelCold != nil {
			oldRelCold()
		}
		return nil
	}
	snapshot, snapshotErr = b.chain.buffer.NewReadSnapshotThrough(headNum)
	if errors.Is(snapshotErr, blockbuffer.ErrReadSnapshotUnsupported) {
		if err := pinNonMVCCArchiveViews(headNum); err != nil {
			b.chain.chainmu.Unlock()
			return nil, err
		}
	} else if snapshotErr == nil {
		if coldManager, ok := b.stateColdHistory.(*snapshots.Manager); ok && coldManager != nil {
			// Keep the fixed KV sequence before pinning the cold manifest.
			// Ordinary publication is durable before history KV pruning.
			pinned, release, err := coldManager.PinHistoryReadView()
			if err != nil {
				if snapshot != nil {
					_ = snapshot.Close()
				}
				b.chain.chainmu.Unlock()
				return nil, err
			}
			if pinned != nil {
				pinned.SetColdRangeCache(b.archiveColdRangeCache())
			}
			readerColdHistory, releaseDirectCold = pinned, release
		}
	}
	closeSnapshot := func() {
		if snapshot != nil {
			_ = snapshot.Close()
		}
		if releaseHot != nil {
			releaseHot()
		}
		if releaseDirectCold != nil {
			releaseDirectCold()
		}
	}
	if errors.Is(snapshotErr, blockbuffer.ErrReadSnapshotUnsupported) && b.chain.commitPending != nil {
		// Backends without durable MVCC snapshots must retain chainmu for the
		// whole query. Settle first so their moving Buffer view cannot gain a
		// layer above the captured head while the query is running.
		b.chain.WaitForCommitSettled()
		if errPtr := b.chain.commitErr.Load(); errPtr != nil {
			closeSnapshot()
			b.chain.chainmu.Unlock()
			return nil, fmt.Errorf("settle archive state snapshot: %w", *errPtr)
		}
		newHead := b.chain.archiveReadableHead()
		if newHead != nil && newHead.Number() != headNum {
			head = newHead
			headNum = head.Number()
			// Re-pin BOTH HotHistory AND ColdManifest in strict order
			// (HotHistory first, ColdManifest second) so no concurrent cold
			// publish + journal reclaim between the two pins can open a gap.
			if err := pinNonMVCCArchiveViews(headNum); err != nil {
				closeSnapshot()
				b.chain.chainmu.Unlock()
				return nil, err
			}
		}
	}
	var (
		chainView *rawdb.ChainDB
		kv        archiveKVStore
		txRangeKV ethdb.KeyValueReader
		root      tcommon.Hash
		ok        bool
		err       error
	)
	if snapshotErr == nil {
		chainView = b.newPinnedChainView(snapshot, readerColdHistory)
		kv = snapshot
		txRangeKV = snapshot
		root, ok, err = stateRootForKnownBlockStrictInView(chainView, snapshot, head)
	} else if errors.Is(snapshotErr, blockbuffer.ErrReadSnapshotUnsupported) {
		chainView = b.chain.chaindb
		if b.chain.buffer != nil {
			kv = b.chain.buffer
		} else if b.chain.db != nil {
			kv = b.chain.db
		}
		txRangeKV = kv
		root, ok, err = b.chain.stateRootAtBlockStrict(headNum)
	} else {
		closeSnapshot()
		b.chain.chainmu.Unlock()
		return nil, fmt.Errorf("snapshot archive state: %w", snapshotErr)
	}
	if err != nil {
		closeSnapshot()
		b.chain.chainmu.Unlock()
		return nil, err
	}
	if !ok {
		closeSnapshot()
		b.chain.chainmu.Unlock()
		return nil, fmt.Errorf("state root for head block %d not available", headNum)
	}
	live, err := b.chain.openState(root)
	if err != nil {
		closeSnapshot()
		b.chain.chainmu.Unlock()
		return nil, fmt.Errorf("open head state: %w", err)
	}
	solidified := b.fastSolidifiedBlockNum(headNum)
	var historyDB stateHistoryReaderDB
	if b.chain.buffer != nil {
		historyDB = b.chain.buffer
	} else if b.chain.db != nil {
		historyDB = b.chain.db
	}
	release := func() { closeSnapshot(); b.chain.chainmu.Unlock() }
	if snapshotErr == nil {
		historyDB = snapshot
		if hh := snapshot.HotHistory(); hh != nil {
			hotHistory = hh
		}
		live.SetStateCodeReader(snapshot)
		live.SetAccountKVIndexStore(snapshot)
		b.chain.chainmu.Unlock()
		release = closeSnapshot
	} else if hotHistory == nil && b.chain.buffer != nil {
		if hh, relHH := b.chain.buffer.NewHotHistoryView(headNum); hh != nil {
			hotHistory = hh
			release = func() {
				relHH()
				closeSnapshot()
				b.chain.chainmu.Unlock()
			}
		}
	}
	if hotHistory == nil {
		historyDB = rawdb.WithStateHistoryQueryTailCache(historyDB)
	}
	reader := state.NewPersistentHistoryReaderWithColdHistory(historyDB, live, headNum, readerColdHistory)
	if hotHistory != nil {
		reader.SetHotHistoryReader(hotHistory)
	}
	reader.SetContext(ctx)
	return &archiveStateSession{
		reader:      reader,
		historyDB:   historyDB,
		live:        live,
		ctx:         ctx,
		headNum:     headNum,
		headHash:    head.Hash(),
		headBlock:   head,
		headRoot:    root,
		solidified:  solidified,
		kv:          kv,
		txRangeKV:   txRangeKV,
		chainView:   chainView,
		coldHistory: readerColdHistory,
		hotHistory:  hotHistory,
		release:     release,
	}, nil
}

// historySessionAtContextFastMVCC captures an immutable MVCC Pebble+blockbuffer
// snapshot under archiveSnapshotMu.RLock() without touching BlockChain.chainmu.
// Returns handled=false when the caller must fall back to the chainmu path
// (e.g. non-MVCC memorydb backends or an in-flight async block ahead of
// archiveReadableHead).
func (b *TronBackend) historySessionAtContextFastMVCC(ctx context.Context, requiredBlocks ...uint64) (*archiveStateSession, bool, error) {
	if err := lockRWMutexReadContext(ctx, &b.chain.archiveSnapshotMu); err != nil {
		return nil, true, err
	}
	if b.chain.closed.Load() {
		b.chain.archiveSnapshotMu.RUnlock()
		return nil, true, ErrBlockChainClosed
	}
	if errPtr := b.chain.commitErr.Load(); errPtr != nil {
		b.chain.archiveSnapshotMu.RUnlock()
		return nil, true, fmt.Errorf("settle archive state snapshot: %w", *errPtr)
	}
	peekHead := b.chain.archiveReadableHead()
	if peekHead == nil {
		b.chain.archiveSnapshotMu.RUnlock()
		return nil, true, errors.New("archive state head is unavailable")
	}
	if len(requiredBlocks) > 0 && requiredBlocks[0] > peekHead.Number() && b.chain.commitPending != nil {
		b.chain.archiveSnapshotMu.RUnlock()
		return nil, false, nil
	}
	var capturedHead *types.Block
	snapshot, headNum, snapshotErr := b.chain.buffer.NewReadSnapshotThroughDynamic(func() (uint64, bool) {
		h := b.chain.archiveReadableHead()
		if h == nil {
			return 0, false
		}
		capturedHead = h
		return h.Number(), true
	})
	if snapshotErr != nil {
		b.chain.archiveSnapshotMu.RUnlock()
		if errors.Is(snapshotErr, blockbuffer.ErrReadSnapshotUnsupported) {
			return nil, false, nil
		}
		return nil, true, fmt.Errorf("snapshot archive state: %w", snapshotErr)
	}
	readerColdHistory := b.stateColdHistory
	var releaseDirectCold func()
	if coldManager, ok := b.stateColdHistory.(*snapshots.Manager); ok && coldManager != nil {
		pinned, release, err := coldManager.PinHistoryReadView()
		if err != nil {
			_ = snapshot.Close()
			b.chain.archiveSnapshotMu.RUnlock()
			return nil, true, err
		}
		if pinned != nil {
			pinned.SetColdRangeCache(b.archiveColdRangeCache())
		}
		readerColdHistory, releaseDirectCold = pinned, release
	}
	closeSnapshot := func() {
		_ = snapshot.Close()
		if releaseDirectCold != nil {
			releaseDirectCold()
		}
	}
	chainView := b.newPinnedChainView(snapshot, readerColdHistory)
	root, ok, err := stateRootForKnownBlockStrictInView(chainView, snapshot, capturedHead)
	if err != nil {
		closeSnapshot()
		b.chain.archiveSnapshotMu.RUnlock()
		return nil, true, err
	}
	if !ok {
		closeSnapshot()
		b.chain.archiveSnapshotMu.RUnlock()
		return nil, true, fmt.Errorf("state root for head block %d not available", headNum)
	}
	live, err := b.chain.openState(root)
	if err != nil {
		closeSnapshot()
		b.chain.archiveSnapshotMu.RUnlock()
		return nil, true, fmt.Errorf("open head state: %w", err)
	}
	live.SetStateCodeReader(snapshot)
	live.SetAccountKVIndexStore(snapshot)
	solidified := b.fastSolidifiedBlockNum(headNum)
	b.chain.archiveSnapshotMu.RUnlock()

	var (
		hotHistory state.HotStateHistoryReader
		historyDB  rawdb.StateKVHistoryReader = snapshot
	)
	if hh := snapshot.HotHistory(); hh != nil {
		hotHistory = hh
	} else {
		historyDB = rawdb.WithStateHistoryQueryTailCache(snapshot)
	}
	reader := state.NewPersistentHistoryReaderWithColdHistory(historyDB, live, headNum, readerColdHistory)
	if hotHistory != nil {
		reader.SetHotHistoryReader(hotHistory)
	}
	reader.SetContext(ctx)
	return &archiveStateSession{
		reader:      reader,
		historyDB:   historyDB,
		live:        live,
		ctx:         ctx,
		headNum:     headNum,
		headHash:    capturedHead.Hash(),
		headBlock:   capturedHead,
		headRoot:    root,
		solidified:  solidified,
		kv:          snapshot,
		txRangeKV:   snapshot,
		chainView:   chainView,
		coldHistory: readerColdHistory,
		hotHistory:  hotHistory,
		release:     closeSnapshot,
	}, true, nil
}

func lockRWMutexReadContext(ctx context.Context, mu *sync.RWMutex) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if mu.TryRLock() {
		return nil
	}
	acquired := make(chan struct{})
	cancelled := make(chan struct{})
	go func() {
		mu.RLock()
		select {
		case acquired <- struct{}{}:
		case <-cancelled:
			mu.RUnlock()
		}
	}()
	select {
	case <-acquired:
		return nil
	case <-ctx.Done():
		close(cancelled)
		return ctx.Err()
	}
}

type stateHistoryReaderDB interface {
	ethdb.KeyValueReader
	ethdb.Iteratee
}

func lockMutexContext(ctx context.Context, mu *sync.Mutex) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if mu.TryLock() {
		return nil
	}

	// A polling TryLock waiter is invisible to sync.Mutex's starvation/fairness
	// queue. During bulk sync the importer can therefore unlock one completed
	// block and immediately reacquire for the next block before a 10 ms polling
	// timer wakes, starving archive RPCs across many otherwise-available handoff
	// points. Queue a real Lock waiter instead. The unbuffered handoff transfers
	// ownership to this caller; if the context wins first, cancelled tells the
	// queued goroutine to release the mutex as soon as it acquires it.
	acquired := make(chan struct{})
	cancelled := make(chan struct{})
	go func() {
		mu.Lock()
		select {
		case acquired <- struct{}{}:
			// Ownership is transferred to the receiving caller.
		case <-cancelled:
			mu.Unlock()
		}
	}()

	select {
	case <-acquired:
		return nil
	case <-ctx.Done():
		close(cancelled)
		return ctx.Err()
	}
}

type archiveKVStore interface {
	ethdb.KeyValueReader
	ethdb.KeyValueWriter
	ethdb.Iteratee
}

type archiveStateSession struct {
	liveHead    bool // false for explicit heights, including an explicit request at head
	reader      *state.PersistentHistoryReader
	historyDB   rawdb.StateKVHistoryReader
	live        *state.StateDB
	ctx         context.Context
	headNum     uint64
	headHash    tcommon.Hash
	headBlock   *types.Block
	headRoot    tcommon.Hash
	solidified  uint64
	kv          archiveKVStore
	txRangeKV   ethdb.KeyValueReader
	chainView   *rawdb.ChainDB
	coldHistory state.StateDomainChangeColdHistory
	hotHistory  state.HotStateHistoryReader
	release     func()
}

func attachSessionHotHistory(session *archiveStateSession) {
	if session == nil || session.hotHistory != nil {
		return
	}
	if snap, ok := session.kv.(*blockbuffer.ReadSnapshot); ok {
		if hh := snap.HotHistory(); hh != nil {
			session.hotHistory = hh
			if session.reader != nil && session.reader.HotHistoryReader() == nil {
				session.reader.SetHotHistoryReader(hh)
			}
		}
	}
}

type emptyCodeSentinelHistoryDB struct {
	rawdb.StateKVHistoryReader
	emptyKey []byte
}

func (d *emptyCodeSentinelHistoryDB) Has(key []byte) (bool, error) {
	if bytes.Equal(key, d.emptyKey) {
		return true, nil
	}
	return d.StateKVHistoryReader.Has(key)
}

func (d *emptyCodeSentinelHistoryDB) Get(key []byte) ([]byte, error) {
	if bytes.Equal(key, d.emptyKey) {
		return []byte{0}, nil
	}
	return d.StateKVHistoryReader.Get(key)
}

func (d *emptyCodeSentinelHistoryDB) GetWithPresence(key []byte) ([]byte, bool, error) {
	if bytes.Equal(key, d.emptyKey) {
		return []byte{0}, true, nil
	}
	if reader, ok := d.StateKVHistoryReader.(interface {
		GetWithPresence([]byte) ([]byte, bool, error)
	}); ok {
		return reader.GetWithPresence(key)
	}
	val, err := d.StateKVHistoryReader.Get(key)
	if err == nil {
		return val, true, nil
	}
	if d.IsKeyNotFound(err) {
		return nil, false, nil
	}
	exists, hasErr := d.StateKVHistoryReader.Has(key)
	if hasErr != nil {
		return nil, false, hasErr
	}
	if !exists {
		return nil, false, nil
	}
	return nil, false, err
}

func (d *emptyCodeSentinelHistoryDB) IsKeyNotFound(err error) bool {
	if c, ok := d.StateKVHistoryReader.(interface{ IsKeyNotFound(error) bool }); ok {
		return c.IsKeyNotFound(err)
	}
	return false
}

func (d *emptyCodeSentinelHistoryDB) IsPinnedKeyValueView() bool {
	if m, ok := d.StateKVHistoryReader.(interface{ IsPinnedKeyValueView() bool }); ok {
		return m.IsPinnedKeyValueView()
	}
	return false
}

func wrapEmptyCodeSentinelHistoryDB(base rawdb.StateKVHistoryReader) rawdb.StateKVHistoryReader {
	return &emptyCodeSentinelHistoryDB{
		StateKVHistoryReader: base,
		emptyKey:             rawdb.StateCodeKey(backendEmptyCodeHash),
	}
}

// readHistoricalAccountAt reconstructs the complete historical account at blockNum.
// When an account legitimately persists Keccak256(nil) without a state-code DB row,
// PersistentHistoryReader.AccountAt fails on the canonical empty-code absence; fall
// back to an ephemeral reader whose DB wrapper returns a sentinel byte ONLY for
// rawdb.StateCodeKey(backendEmptyCodeHash) without touching session.reader's cache.
func (b *TronBackend) readHistoricalAccountAt(session *archiveStateSession, addr tcommon.Address, blockNum uint64) (*types.Account, error) {
	acc, err := session.reader.AccountAt(addr, blockNum)
	var missingCodeErr *state.StateCodeMissingError
	if err == nil || !errors.Is(err, state.ErrStateCodeMissing) || !errors.As(err, &missingCodeErr) || missingCodeErr.Hash != backendEmptyCodeHash || missingCodeErr.BlockNum != blockNum {
		return acc, err
	}
	ctx := session.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	historyDB := session.historyDB
	if historyDB == nil {
		if baseKV, ok := session.kv.(rawdb.StateKVHistoryReader); ok {
			historyDB = rawdb.WithStateHistoryQueryTailCache(baseKV)
		}
	}
	if historyDB == nil {
		return nil, err
	}
	live := session.live
	if live == nil && b != nil && b.chain != nil {
		opened, openErr := b.openStateInSession(session.headRoot, session)
		if openErr != nil {
			return nil, openErr
		}
		live = opened
	}
	ephemeralDB := wrapEmptyCodeSentinelHistoryDB(historyDB)
	ephemeral := state.NewPersistentHistoryReaderWithColdHistory(ephemeralDB, live, session.headNum, session.coldHistory)
	if session.hotHistory != nil {
		ephemeral.SetHotHistoryReader(session.hotHistory)
	}
	ephemeral.SetContext(ctx)
	if rangeErr := ephemeral.SetHotHistoryBlockRange(blockNum, session.headNum); rangeErr != nil {
		return nil, rangeErr
	}
	return ephemeral.AccountAt(addr, blockNum)
}

func (s *archiveStateSession) Close() {
	if s == nil || s.release == nil {
		return
	}
	s.release()
	s.release = nil
}

func (s *archiveStateSession) kvReader(b *TronBackend) ethdb.KeyValueReader {
	if s != nil && s.kv != nil {
		return s.kv
	}
	if b != nil {
		return b.dynamicPropertyReader()
	}
	return nil
}

func (s *archiveStateSession) txRangeReader(b *TronBackend) ethdb.KeyValueReader {
	if s != nil && s.txRangeKV != nil {
		return s.txRangeKV
	}
	if s != nil && s.kv != nil {
		return s.kv
	}
	if b != nil && b.chain != nil {
		if b.chain.buffer != nil {
			return b.chain.buffer
		}
		return b.chain.db
	}
	return nil
}

func (s *archiveStateSession) effectiveColdHistory(b *TronBackend) state.StateDomainChangeColdHistory {
	if s != nil && s.coldHistory != nil {
		return s.coldHistory
	}
	if b != nil {
		return b.stateColdHistory
	}
	return nil
}

func (s *archiveStateSession) blockHeaderByNumber(b *TronBackend, num uint64) (*types.Block, error) {
	if s != nil {
		if num > s.headNum {
			return nil, fmt.Errorf("block %d not found", num)
		}
		if num == s.headNum && s.headBlock != nil {
			return s.headBlock, nil
		}
	}
	if b != nil {
		if err := b.checkBlockNumberNotExpired(num); err != nil {
			return nil, err
		}
	}
	var epoch uint64
	if b != nil && b.chain != nil {
		epoch = b.chain.solidifiedReorgEpoch.Load()
	}
	canCache := b != nil && s != nil && num <= s.solidified &&
		(num == 0 || (b.chain != nil && b.chain.enforceFinalityFence()))
	if canCache {
		if cached, ok := b.solidifiedHeaders.get(num, epoch); ok {
			return cached, nil
		}
	}
	var view *rawdb.ChainDB
	if s != nil && s.chainView != nil {
		view = s.chainView
	} else if b != nil && b.chain != nil {
		view = b.chain.chaindb
	}
	block, ok, err := rawdb.ReadBlockHeaderStrict(view, num)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("block %d not found", num)
	}
	if canCache {
		b.solidifiedHeaders.put(num, epoch, block)
	}
	return block, nil
}

func stateRootForKnownBlockStrictInView(chainView *rawdb.ChainDB, kv ethdb.KeyValueReader, block *types.Block) (tcommon.Hash, bool, error) {
	if chainView == nil {
		return tcommon.Hash{}, false, errors.New("state root for block: nil chain database")
	}
	if block == nil {
		return tcommon.Hash{}, false, errors.New("state root for block: nil block")
	}
	root, ok, err := rawdb.ReadBlockStateRootStrict(chainView, block.Hash())
	if err != nil {
		return tcommon.Hash{}, false, fmt.Errorf("state root for block %d (%x): %w", block.Number(), block.Hash(), err)
	}
	if ok {
		return root, true, nil
	}
	if block.Number() == 0 {
		if kv == nil {
			kv = chainView
		}
		root, ok, err := rawdb.ReadGenesisStateRootStrict(kv)
		if err != nil {
			return tcommon.Hash{}, false, fmt.Errorf("state root for genesis block: %w", err)
		}
		if !ok || root == (tcommon.Hash{}) {
			return tcommon.Hash{}, false, nil
		}
		return root, true, nil
	}
	return tcommon.Hash{}, false, nil
}

func (s *archiveStateSession) executionRoot(num uint64, block *types.Block) (tcommon.Hash, error) {
	if s != nil && num == s.headNum {
		return s.headRoot, nil
	}
	if s == nil || s.chainView == nil {
		return tcommon.Hash{}, fmt.Errorf("state root for block %d not available", num)
	}
	if block == nil {
		var ok bool
		var err error
		block, ok, err = rawdb.ReadBlockHeaderStrict(s.chainView, num)
		if err != nil {
			return tcommon.Hash{}, fmt.Errorf("read block %d for state root: %w", num, err)
		}
		if !ok {
			if num < s.headNum {
				return s.headRoot, nil
			}
			return tcommon.Hash{}, fmt.Errorf("state root for block %d not available", num)
		}
	}
	root, ok, err := stateRootForKnownBlockStrictInView(s.chainView, s.kv, block)
	if err != nil {
		return tcommon.Hash{}, err
	}
	if ok {
		return root, nil
	}
	if num < s.headNum {
		return s.headRoot, nil
	}
	return tcommon.Hash{}, fmt.Errorf("state root for block %d not available", num)
}

func (s *archiveStateSession) vmKV(bc *BlockChain) vmKVStore {
	if s != nil && s.kv != nil && s.chainView != nil {
		return vmKVStore{BufferedKVStore: s.kv, chaindb: s.chainView}
	}
	return bc.vmKV(bc.buffer)
}

func (s *archiveStateSession) sessionContext() context.Context {
	if s != nil && s.ctx != nil {
		return s.ctx
	}
	return context.Background()
}

func (s *archiveStateSession) readColdTxRange(b *TronBackend, num uint64) (*rawdb.StateTxRange, bool, error) {
	// Genesis allocation is materialized at txNum zero, before the first
	// post-genesis StateTxRange (matching core/state/history.go:2339-2345).
	if num == 0 {
		return nil, false, nil
	}
	ch := s.effectiveColdHistory(b)
	// Match core/state/history.go:2346-2354: only dispatch cold tx-range
	// lookups when StateDomainChangeColdTxRange is implemented (preferring
	// StateDomainChangeColdTxRangeContext when also present) so availability
	// checks stay 100% consistent with PersistentHistoryReader.
	if cold, ok := ch.(state.StateDomainChangeColdTxRange); ok {
		if contextual, ok := ch.(state.StateDomainChangeColdTxRangeContext); ok {
			return contextual.StateTxRangeForBlockContext(s.sessionContext(), num)
		}
		return cold.StateTxRangeForBlock(num)
	}
	return nil, false, nil
}

func (s *archiveStateSession) txRangeForBlock(b *TronBackend, num uint64) (*rawdb.StateTxRange, bool, error) {
	attachSessionHotHistory(s)
	if s != nil && s.reader != nil {
		return s.reader.StateTxRangeForBlock(num)
	}
	if s != nil && s.hotHistory != nil {
		if row, ok, err := s.hotHistory.ReadStateTxRange(num); err != nil {
			return nil, false, err
		} else if ok {
			return row, true, nil
		}
		return s.readColdTxRange(b, num)
	}
	if b != nil && b.chain != nil && b.chain.archiveJournal != nil {
		if b.chain.buffer != nil {
			if lh, ok := b.chain.buffer.LayerHistoryByBlock(num); ok && lh.HasState() {
				if row, ok := lh.TxRange(); ok {
					return row, true, nil
				}
			}
		}
		sv, release := b.chain.archiveJournal.PinStateView(num)
		row, ok, err := sv.ReadStateTxRange(num)
		release()
		if err != nil {
			return nil, false, err
		}
		if ok && row != nil {
			return row, true, nil
		}
		return s.readColdTxRange(b, num)
	}
	if kv := s.txRangeReader(b); kv != nil {
		if row, ok, err := snapshots.StateDomainHistoryTxRangeForBlock(kv, num); err != nil {
			return nil, false, err
		} else if ok {
			return row, true, nil
		}
	}
	return s.readColdTxRange(b, num)
}

func (s *archiveStateSession) txRangeAvailable(b *TronBackend, num uint64) (bool, error) {
	_, ok, err := s.txRangeForBlock(b, num)
	return ok, err
}

func (s *archiveStateSession) txNumAtBlockEnd(b *TronBackend, num uint64) (uint64, bool, error) {
	row, ok, err := s.txRangeForBlock(b, num)
	if err != nil {
		return 0, false, err
	}
	if ok && row != nil {
		return row.EndTxNum, true, nil
	}
	return num, false, nil
}

func (s *archiveStateSession) blockHashAt(num uint64) (tcommon.Hash, bool, error) {
	if s == nil {
		return tcommon.Hash{}, false, errors.New("nil archive state session")
	}
	if num > s.headNum {
		return tcommon.Hash{}, false, nil
	}
	if num == s.headNum && s.headHash != (tcommon.Hash{}) {
		return s.headHash, true, nil
	}
	if s.chainView == nil {
		return tcommon.Hash{}, false, errors.New("archive state session missing chain view")
	}
	return rawdb.ReadBlockHashByNumberStrict(s.chainView, num)
}

func (s *archiveStateSession) verifyExpectedHashes(expected *archiveExpectedBlockHashes) error {
	if expected == nil {
		return nil
	}
	gotParent, ok, err := s.blockHashAt(expected.parentNum)
	if err != nil {
		return fmt.Errorf("read parent block %d hash: %w", expected.parentNum, err)
	}
	if !ok {
		return fmt.Errorf("parent block %d not found in archive snapshot", expected.parentNum)
	}
	if gotParent != expected.parentHash {
		return fmt.Errorf("parent block %d hash mismatch: canonical %x != expected %x", expected.parentNum, gotParent, expected.parentHash)
	}
	if expected.checkBlockHash {
		gotBlock, ok, err := s.blockHashAt(expected.blockNum)
		if err != nil {
			return fmt.Errorf("read block %d hash: %w", expected.blockNum, err)
		}
		if !ok {
			return fmt.Errorf("block %d not found in archive snapshot", expected.blockNum)
		}
		if gotBlock != expected.blockHash {
			return fmt.Errorf("block %d hash mismatch: canonical %x != expected %x", expected.blockNum, gotBlock, expected.blockHash)
		}
	}
	return nil
}

func (s *archiveStateSession) verifyExpectedCanonicalBlockHash(b *TronBackend, expNum uint64, expHash tcommon.Hash) error {
	if s == nil {
		return errors.New("nil archive state session")
	}
	// Always validate against the canonical Java BlockID derived from the pinned
	// block header. Never accept raw Go Block.Hash() via blockHashAt fast-path
	// when a non-minimal/reordered header diverges from CanonicalJavaBlockHash.
	blk, err := s.blockHeaderByNumber(b, expNum)
	if err != nil {
		return fmt.Errorf("load block %d header for hash verification: %w", expNum, err)
	}
	if blk == nil {
		return fmt.Errorf("block %d not found in archive snapshot", expNum)
	}
	canonHash := types.CanonicalJavaBlockHash(blk)
	if canonHash == expHash {
		return nil
	}
	return fmt.Errorf("block %d hash mismatch: canonical %x != expected %x", expNum, canonHash, expHash)
}

func (b *TronBackend) archiveStateAt(blockNum uint64, contexts ...context.Context) (*archiveStateSession, error) {
	ctx := context.Background()
	if len(contexts) > 0 && contexts[0] != nil {
		ctx = contexts[0]
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	expected := archiveExpectedHashesFromContext(ctx)
	expNum, expHash, hasExp := jsonrpc.ExpectedBlockHashFromContext(ctx)
	if hasExp && expNum != blockNum {
		return nil, fmt.Errorf("expected block number %d does not match requested block %d", expNum, blockNum)
	}
	verifySession := func(s *archiveStateSession) error {
		if expected != nil {
			if err := s.verifyExpectedHashes(expected); err != nil {
				return err
			}
		}
		if hasExp {
			if err := s.verifyExpectedCanonicalBlockHash(b, expNum, expHash); err != nil {
				return err
			}
		}
		return nil
	}
	if batch := archiveBatchFromContext(ctx); batch != nil {
		if session, handled, err := b.archiveStateFromBatch(ctx, batch, blockNum); err != nil {
			return nil, err
		} else if handled {
			attachSessionHotHistory(session)
			session.ctx = ctx
			if expected == nil && !hasExp {
				return session, nil
			}
			if verifyErr := verifySession(session); verifyErr == nil {
				return session, nil
			}
			// Batch snapshot predates a reorg or lacks the expected block/parent hash;
			// retry once against a fresh unbatched snapshot below.
			session.Close()
		}
	}
	requiredBlock := blockNum
	if expected != nil && expected.checkBlockHash && expected.blockNum > requiredBlock {
		requiredBlock = expected.blockNum
	}
	session, err := b.historySessionAtContext(ctx, requiredBlock)
	if err != nil {
		return nil, err
	}
	if err := session.reader.SetHotHistoryBlockRange(blockNum, session.headNum); err != nil {
		session.Close()
		return nil, err
	}
	if err := b.requireArchiveInSession(blockNum, session); err != nil {
		session.Close()
		return nil, err
	}
	if err := verifySession(session); err != nil {
		session.Close()
		return nil, err
	}
	return session, nil
}

// requireArchive enforces the block range and flat-history gates for a query
// bound to blockNum. A query at head is served from live state. A query past
// head has no committed state and must fail instead of silently returning head.
// A query for a strictly-older block requires StateTxRange metadata at head and
// at the requested block (except genesis block 0).
func (b *TronBackend) requireArchive(blockNum, headNum uint64) error {
	return b.requireArchiveInSession(blockNum, &archiveStateSession{headNum: headNum})
}

func (b *TronBackend) requireArchiveInSession(blockNum uint64, session *archiveStateSession) error {
	attachSessionHotHistory(session)
	headNum := session.headNum
	if blockNum > headNum {
		return fmt.Errorf("block %d is beyond current head %d", blockNum, headNum)
	}
	if blockNum == headNum {
		return nil
	}
	cfg := b.chain.Config()
	if cfg == nil || !cfg.HistoryEnabled {
		return ErrArchiveHistoryDisabled
	}

	lowestHotBlock := func() uint64 {
		if session.effectiveColdHistory(b) != nil {
			return 0
		}
		if session.hotHistory != nil {
			if from, _, ok := session.hotHistory.Bounds(); ok {
				return from
			}
			return 0
		}
		if b != nil && b.chain != nil && b.chain.archiveJournal != nil && b.chain.buffer != nil {
			hv, release := b.chain.buffer.NewHotHistoryView(headNum)
			from, _, ok := hv.Bounds()
			release()
			if ok {
				return from
			}
			return 0
		}
		iter, ok := session.txRangeReader(b).(ethdb.Iteratee)
		if !ok {
			return 0
		}
		var firstHot uint64
		if seekErr := rawdb.IterateStateTxRangesByBlockRangeBorrowed(iter, 1, headNum, func(row *rawdb.StateTxRange) (bool, error) {
			firstHot = row.BlockNum
			return false, nil
		}); seekErr != nil {
			return 0
		}
		return firstHot
	}

	lowestBlock := b.chain.LowestBlockNum()
	if archiveModeUsesLocalHistoryWindow(cfg.EffectiveHistoryMode()) {
		window := cfg.EffectiveHistoryPruneWindow()
		var firstAvailable uint64
		if window > 0 && headNum >= window {
			firstAvailable = headNum - window + 1
		}
		if lowestBlock > firstAvailable {
			firstAvailable = lowestBlock
		}
		if firstAvailable > 0 && blockNum < firstAvailable {
			if blockNum == 0 {
				if firstHot := lowestHotBlock(); firstHot > firstAvailable {
					firstAvailable = firstHot
				}
			}
			return &ArchiveHistoryPrunedError{Requested: blockNum, FirstAvailable: firstAvailable}
		}
	}

	if ok, err := session.txRangeAvailable(b, headNum); err != nil {
		return fmt.Errorf("read flat history head range: %w", err)
	} else if !ok {
		return ErrArchiveHistoryDisabled
	}
	checkBlock := blockNum
	if checkBlock == 0 {
		// Genesis block 0 has no StateTxRange row of its own; reconstructing
		// genesis state from headNum > 0 requires block 1's history to be
		// available (hot or cold). Increasing retention beyond headNum cannot
		// restore already-pruned genesis-to-head history.
		checkBlock = 1
	}
	if ok, err := session.txRangeAvailable(b, checkBlock); err != nil {
		return fmt.Errorf("read flat history range: %w", err)
	} else if !ok {
		firstAvailable := checkBlock + 1
		if blockNum == 0 {
			if firstHot := lowestHotBlock(); firstHot > firstAvailable {
				firstAvailable = firstHot
			}
		}
		if lowestBlock > firstAvailable {
			firstAvailable = lowestBlock
		}
		return &ArchiveHistoryPrunedError{Requested: blockNum, FirstAvailable: firstAvailable}
	}
	return nil
}

func archiveModeUsesLocalHistoryWindow(mode string) bool {
	switch mode {
	case params.HistoryModeFull, params.HistoryModeBlocks, params.HistoryModeMinimal:
		return true
	default:
		return false
	}
}

func (b *TronBackend) archiveStateTxRangeAvailable(blockNum uint64) (bool, error) {
	return (*archiveStateSession)(nil).txRangeAvailable(b, blockNum)
}

func (b *TronBackend) archiveStateTxNumAtBlockEnd(blockNum uint64) (uint64, error) {
	txNum, found, err := (*archiveStateSession)(nil).txNumAtBlockEnd(b, blockNum)
	if err != nil {
		return 0, err
	}
	if !found && blockNum > 0 {
		return 0, wrapContractInfraError(fmt.Errorf("resolve archive code txnum for block %d: state tx range unavailable", blockNum))
	}
	return txNum, nil
}

// GetBalanceAt returns addr's TRX balance (in SUN) as it stood at the end of
// blockNum, reconstructed via flat temporal domain history. blockNum >= head
// reads live state; an older block on a non-archive node returns
// ErrArchiveHistoryDisabled. A non-existent account at that height returns
// (0, nil) — matching the live GetBalance "no account ⇒ 0" convention.
func (b *TronBackend) GetBalanceAt(addr tcommon.Address, blockNum uint64) (int64, error) {
	return b.GetBalanceAtContext(context.Background(), addr, blockNum)
}

func (b *TronBackend) GetBalanceAtContext(ctx context.Context, addr tcommon.Address, blockNum uint64) (int64, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return 0, err
	}
	defer session.Close()
	if blockNum == session.headNum {
		statedb, openErr := b.openStateInSession(session.headRoot, session)
		if openErr != nil {
			return 0, fmt.Errorf("open state: %w", openErr)
		}
		bal := statedb.GetBalance(addr)
		if stateErr := statedb.Error(); stateErr != nil {
			return 0, fmt.Errorf("read balance: %w", stateErr)
		}
		return bal, nil
	}
	return session.reader.BalanceAt(addr, blockNum)
}

// GetCodeAt returns addr's contract bytecode as of the end of blockNum.
// Same gating as GetBalanceAt. Returns (nil, nil) for an account that had
// no code (or did not exist) at that height.
func (b *TronBackend) GetCodeAt(addr tcommon.Address, blockNum uint64) ([]byte, error) {
	return b.GetCodeAtContext(context.Background(), addr, blockNum)
}

// readHistoricalCodeAt resolves and Keccak-256 verifies addr's runtime bytecode
// at blockNum via a pinned historical execution state with strict hot/cold code
// readers, treating canonical empty-runtime code hash absence (Keccak256(nil))
// as (nil, nil), failing closed on missing or corrupted non-empty runtime, and
// returning an owned defensive copy.
func (b *TronBackend) readHistoricalCodeAt(session *archiveStateSession, addr tcommon.Address, blockNum uint64) ([]byte, error) {
	if session.headRoot == (tcommon.Hash{}) {
		return nil, fmt.Errorf("state root for block %d not available", blockNum)
	}
	baseCodeKV, baseColdCode, coldCutoff, srcErr := b.resolveStrictStateCodeSources(blockNum, session)
	if srcErr != nil {
		return nil, srcErr
	}
	statedb, err := b.chain.openState(session.headRoot)
	if err != nil {
		return nil, fmt.Errorf("open state: %w", err)
	}
	if session.kv != nil {
		statedb.SetStateCodeReader(session.kv)
		statedb.SetAccountKVIndexStore(session.kv)
	}
	statedbCopy, err := b.copyExecutionState(statedb)
	if err != nil {
		return nil, fmt.Errorf("copy state: %w", err)
	}
	if session.kv != nil {
		statedbCopy.SetAccountKVIndexStore(session.kv)
	}
	statedbCopy.SetHistoricalLatestView(session.reader, blockNum)
	codeReader, coldCode := attachStrictStateCodeReaders(statedbCopy, baseCodeKV, baseColdCode, coldCutoff)
	code, codeErr := readContractCodeChecked(statedbCopy, addr, false)
	if checkErr := codeReader.Check(coldCode); checkErr != nil {
		if errors.Is(checkErr, context.Canceled) || errors.Is(checkErr, context.DeadlineExceeded) {
			return nil, checkErr
		}
		return nil, fmt.Errorf("read contract code %s at block %d: %w", addr.Hex(), blockNum, wrapContractInfraError(checkErr))
	}
	if codeErr != nil {
		return nil, codeErr
	}
	if len(code) == 0 {
		return nil, nil
	}
	return append([]byte(nil), code...), nil
}

func (b *TronBackend) GetCodeAtContext(ctx context.Context, addr tcommon.Address, blockNum uint64) ([]byte, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()
	if blockNum == session.headNum {
		statedb, openErr := b.openStateInSession(session.headRoot, session)
		if openErr != nil {
			return nil, fmt.Errorf("open state: %w", openErr)
		}
		baseCodeKV, baseColdCode, coldCutoff, srcErr := b.resolveStrictStateCodeSources(blockNum, session)
		if srcErr != nil {
			return nil, srcErr
		}
		codeReader, coldCode := attachStrictStateCodeReaders(statedb, baseCodeKV, baseColdCode, coldCutoff)
		code, codeErr := readContractCodeChecked(statedb, addr, false)
		if checkErr := codeReader.Check(coldCode); checkErr != nil {
			if errors.Is(checkErr, context.Canceled) || errors.Is(checkErr, context.DeadlineExceeded) {
				return nil, checkErr
			}
			return nil, fmt.Errorf("read contract code %s at block %d: %w", addr.Hex(), blockNum, wrapContractInfraError(checkErr))
		}
		if codeErr != nil {
			return nil, codeErr
		}
		if len(code) == 0 {
			return nil, nil
		}
		return append([]byte(nil), code...), nil
	}
	return b.readHistoricalCodeAt(session, addr, blockNum)
}

// GetStorageAtBlock returns the value of (addr, slot) as of the end of
// blockNum. Same gating as GetBalanceAt. Returns the zero hash for an empty
// slot or a non-existent account at that height. Named GetStorageAtBlock
// (not GetStorageAt) so it doesn't collide with the live single-arg reader.
func (b *TronBackend) GetStorageAtBlock(addr tcommon.Address, slot tcommon.Hash, blockNum uint64) (tcommon.Hash, error) {
	return b.GetStorageAtBlockContext(context.Background(), addr, slot, blockNum)
}

func (b *TronBackend) GetStorageAtBlockContext(ctx context.Context, addr tcommon.Address, slot tcommon.Hash, blockNum uint64) (tcommon.Hash, error) {
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return tcommon.Hash{}, err
	}
	defer session.Close()
	if blockNum == session.headNum {
		statedb, openErr := b.openStateInSession(session.headRoot, session)
		if openErr != nil {
			return tcommon.Hash{}, fmt.Errorf("open state: %w", openErr)
		}
		val, readErr := statedb.GetStateStrict(addr, slot)
		if readErr != nil {
			return tcommon.Hash{}, readErr
		}
		if stateErr := statedb.Error(); stateErr != nil {
			return tcommon.Hash{}, stateErr
		}
		return val, nil
	}
	return session.reader.StorageAt(addr, slot, blockNum)
}

func (b *TronBackend) GetTransactionByHash(hash tcommon.Hash) (*corepb.Transaction, *types.Block, int, error) {
	tx, block, idx, ok, err := b.lookupTransactionByHashStrict(hash)
	if err != nil {
		return nil, nil, 0, err
	}
	if !ok {
		return nil, nil, 0, nil // not found
	}
	return tx, block, idx, nil
}

func (b *TronBackend) GetTransactionInfo(hash tcommon.Hash) (*corepb.TransactionInfo, error) {
	info, ok, err := b.lookupTransactionInfoStrict(hash)
	if err != nil || !ok {
		return nil, err
	}
	return info, nil // nil info = not found (not an error)
}

// GetTransactionReceiptData resolves receipt, transaction, containing block,
// block-local index, and per-block receipt slice in a single block +
// TransactionRet read when canonical coverage is available.
func (b *TronBackend) GetTransactionReceiptData(hash tcommon.Hash) (*corepb.TransactionInfo, *corepb.Transaction, *types.Block, int, []*corepb.TransactionInfo, error) {
	r, err := b.lookupTransaction(hash, true)
	if err != nil || !r.found {
		return nil, nil, nil, 0, nil, err
	}
	return r.info, r.tx, r.block, r.index, r.infos, nil
}

// ExecutionRevertError wraps a TVM execution error for JSON-RPC responses,
// implementing rpc.Error (ErrorCode() int) and rpc.DataError (ErrorData() interface{}).
// Mirrors java-tron v4.8.3 TronJsonRpcImpl.requireExecutionSuccess:
//   - code 3 with "0x..." hex data for vm.ErrExecutionReverted (plus decoded Error(string) reason)
//   - code -32000 with optional "0x..." hex data for other VM errors that return data.
type ExecutionRevertError struct {
	Code    int
	Message string
	Data    string
	Err     error
}

func (e *ExecutionRevertError) Error() string  { return e.Message }
func (e *ExecutionRevertError) ErrorCode() int { return e.Code }
func (e *ExecutionRevertError) ErrorData() interface{} {
	if e.Data == "" {
		return nil
	}
	return e.Data
}
func (e *ExecutionRevertError) Unwrap() error { return e.Err }

var revertErrorSelector = [4]byte{0x08, 0xc3, 0x79, 0xa0} // Error(string)

const maxRevertReasonPayloadBytes = 4096 // TronJsonRpcImpl excludes the selector

// tryDecodeRevertReason decodes standard Solidity Error(string) ABI-encoded
// revert data, returning ": <reason>" when non-empty or "" otherwise.
func tryDecodeRevertReason(ret []byte) string {
	if len(ret) < 4+64 || len(ret)-4 > maxRevertReasonPayloadBytes {
		return ""
	}
	if !bytes.Equal(ret[:4], revertErrorSelector[:]) {
		return ""
	}
	for i := 4; i < 28; i++ {
		if ret[i] != 0 {
			return ""
		}
	}
	offset := binary.BigEndian.Uint64(ret[28:36])
	payload := ret[4:]
	if offset > uint64(len(payload)) || uint64(len(payload))-offset < 32 {
		return ""
	}
	lenStart := int(offset)
	for i := lenStart; i < lenStart+24; i++ {
		if payload[i] != 0 {
			return ""
		}
	}
	strLen := binary.BigEndian.Uint64(payload[lenStart+24 : lenStart+32])
	dataStart := lenStart + 32
	if strLen == 0 || strLen > uint64(len(payload)-dataStart) {
		return ""
	}
	reason := string(payload[dataStart : dataStart+int(strLen)])
	if reason == "" {
		return ""
	}
	return ": " + reason
}

func wrapExecutionError(result *tronapi.TriggerResult, err error) error {
	if err == nil {
		return nil
	}
	var ret []byte
	if result != nil {
		ret = result.Result
	}
	if errors.Is(err, vm.ErrExecutionReverted) {
		return &ExecutionRevertError{
			Code:    3,
			Message: "REVERT opcode executed" + tryDecodeRevertReason(ret),
			Data:    "0x" + hex.EncodeToString(ret),
			Err:     err,
		}
	}
	if len(ret) > 0 {
		return &ExecutionRevertError{
			Code:    -32000,
			Message: err.Error(),
			Data:    "0x" + hex.EncodeToString(ret),
			Err:     err,
		}
	}
	return err
}

var createAccountFeeDynamicPropertyKeys = []string{
	"create_new_account_fee_in_system_contract",
}

// JSON-RPC CallArguments defaults to a zero 20-byte account. TRON
// addresses also carry a network prefix, even for this account.
// Wallet requests may carry deliberately invalid address bytes for
// validation. Only default a missing sender when no raw owner was supplied.
func simulationOwner(owner tcommon.Address, opts tronapi.ContractCallOptions) tcommon.Address {
	if opts.HasRawOwnerAddress || len(opts.RawOwnerAddress) != 0 || opts.InvalidOwnerAddress {
		return owner
	}
	return simulationSender(&owner)
}

func simulationSender(from *tcommon.Address) tcommon.Address {
	if from == nil || *from == (tcommon.Address{}) {
		return tcommon.Address{tcommon.AddressPrefixMainnet}
	}
	return *from
}

func validateEOATransferEstimate(from *tcommon.Address, to tcommon.Address, value int64, getAccount func(tcommon.Address) (*types.Account, error), getCreateAccountFee func() (int64, error)) error {
	if simulationSender(from) == to {
		return errors.New("Cannot transfer trx to the same account")
	}
	if value <= 0 {
		return errors.New("Amount must be greater than 0.")
	}
	fromAddr := simulationSender(from)
	fromAcc, err := getAccount(fromAddr)
	if err != nil {
		return err
	}
	if fromAcc == nil {
		return errors.New("Validate TransferContract error, no OwnerAccount.")
	}
	toAcc, err := getAccount(to)
	if err != nil {
		return err
	}
	fee := int64(0)
	if toAcc == nil && getCreateAccountFee != nil {
		fee, err = getCreateAccountFee()
		if err != nil {
			return err
		}
	}
	if fee < 0 {
		fee = 0
	}
	if fee > math.MaxInt64-value || fromAcc.Balance() < value+fee {
		return errors.New("Validate TransferContract error, balance is not sufficient.")
	}
	if toAcc != nil && toAcc.Balance() > math.MaxInt64-value {
		return errors.New("recipient balance overflows int64")
	}
	return nil
}

func (b *TronBackend) EstimateGas(from, to *tcommon.Address, data []byte, value int64) (uint64, error) {
	return b.EstimateGasContext(context.Background(), from, to, data, value)
}

func (b *TronBackend) EstimateGasContext(ctx context.Context, from, to *tcommon.Address, data []byte, value int64) (uint64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	if value < 0 {
		return 0, errors.New("call_value must be non-negative")
	}
	fromAddr := simulationSender(from)
	if to == nil {
		if len(data) == 0 {
			return 0, fmt.Errorf("eth_estimateGas: contract creation requires non-empty initcode")
		}
		res, err := b.triggerConstantContractContext(ctx, fromAddr, nil, data, tronapi.ContractCallOptions{CallValue: value}, false)
		if err != nil {
			return 0, wrapExecutionError(res, err)
		}
		return uint64(res.EnergyUsed), nil
	}
	session, err := b.openPinnedHeadSession(ctx)
	if err != nil {
		return 0, fmt.Errorf("open head state: %w", err)
	}
	defer session.Close()
	statedb, err := b.openStateInSession(session.headRoot, session)
	if err != nil {
		return 0, fmt.Errorf("open head state: %w", err)
	}
	sc := statedb.GetContract(*to)
	if stateErr := statedb.Error(); stateErr != nil {
		return 0, fmt.Errorf("read target contract %s: %w", to.Hex(), stateErr)
	}
	baseCodeKV, baseColdCode, coldCutoff, srcErr := b.resolveStrictStateCodeSources(session.headNum, session)
	if srcErr != nil {
		return 0, srcErr
	}
	codeReader, coldCode := attachStrictStateCodeReaders(statedb, baseCodeKV, baseColdCode, coldCutoff)
	code, codeErr := readContractCodeChecked(statedb, *to, false)
	if checkErr := codeReader.Check(coldCode); checkErr != nil {
		return 0, wrapContractInfraError(checkErr)
	}
	if codeErr != nil {
		return 0, codeErr
	}
	isContract := sc != nil || len(code) > 0
	// Mirror java-tron CallArguments.java:104-114 & TransferActuator.java:115-170:
	// a non-contract target with explicit value (even with calldata) or empty
	// calldata routes through TransferContract validation rather than TVM.
	if !isContract && (value > 0 || len(data) == 0) {
		if err := validateEOATransferEstimate(from, *to, value,
			func(addr tcommon.Address) (*types.Account, error) {
				acc := statedb.GetAccount(addr)
				return acc, statedb.Error()
			},
			func() (int64, error) {
				dp, dpErr := b.loadHeadDynamicPropertiesInSession(statedb, session)
				if dpErr != nil {
					return 0, dpErr
				}
				return dp.CreateNewAccountFeeInSystemContract(), nil
			},
		); err != nil {
			return 0, err
		}
		return 0, nil // plain TRX transfer to EOA costs no energy
	}
	res, err := b.triggerConstantContractAtRoot(ctx, fromAddr, to, data, tronapi.ContractCallOptions{CallValue: value}, session.headRoot, session.headBlock, session, session.headNum)
	if err != nil {
		return 0, wrapExecutionError(res, err)
	}
	return uint64(res.EnergyUsed), nil
}

func (b *TronBackend) EstimateGasAt(from, to *tcommon.Address, data []byte, value int64, blockNum uint64) (uint64, error) {
	return b.EstimateGasAtContext(context.Background(), from, to, data, value, blockNum)
}

func (b *TronBackend) EstimateGasAtContext(ctx context.Context, from, to *tcommon.Address, data []byte, value int64, blockNum uint64) (uint64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	if value < 0 {
		return 0, errors.New("call_value must be non-negative")
	}
	fromAddr := simulationSender(from)
	session, err := b.archiveStateAt(blockNum, ctx)
	if err != nil {
		return 0, err
	}
	defer session.Close()
	if to == nil {
		if len(data) == 0 {
			return 0, fmt.Errorf("eth_estimateGas: contract creation requires non-empty initcode")
		}
	} else {
		isContract := false
		var headState *state.StateDB
		if blockNum == session.headNum {
			statedb, openErr := b.openStateInSession(session.headRoot, session)
			if openErr != nil {
				return 0, fmt.Errorf("open state: %w", openErr)
			}
			headState = statedb
			sc := statedb.GetContract(*to)
			if stateErr := statedb.Error(); stateErr != nil {
				return 0, fmt.Errorf("read target contract %s at block %d: %w", to.Hex(), blockNum, stateErr)
			}
			baseCodeKV, baseColdCode, coldCutoff, srcErr := b.resolveStrictStateCodeSources(blockNum, session)
			if srcErr != nil {
				return 0, srcErr
			}
			codeReader, coldCode := attachStrictStateCodeReaders(statedb, baseCodeKV, baseColdCode, coldCutoff)
			code, codeErr := readContractCodeChecked(statedb, *to, false)
			if checkErr := codeReader.Check(coldCode); checkErr != nil {
				return 0, fmt.Errorf("read target contract code %s at block %d: %w", to.Hex(), blockNum, wrapContractInfraError(checkErr))
			}
			if codeErr != nil {
				return 0, fmt.Errorf("read target contract code %s at block %d: %w", to.Hex(), blockNum, codeErr)
			}
			isContract = sc != nil || len(code) > 0
		} else {
			code, codeErr := b.readHistoricalCodeAt(session, *to, blockNum)
			if codeErr != nil {
				return 0, fmt.Errorf("read code at block %d: %w", blockNum, codeErr)
			}
			if len(code) > 0 {
				isContract = true
			} else {
				sc, scErr := session.reader.ContractAt(*to, blockNum)
				if scErr != nil {
					return 0, fmt.Errorf("read contract at block %d: %w", blockNum, scErr)
				}
				isContract = sc != nil
			}
		}
		if !isContract && (value > 0 || len(data) == 0) {
			if err := validateEOATransferEstimate(from, *to, value,
				func(addr tcommon.Address) (*types.Account, error) {
					if headState != nil {
						acc := headState.GetAccount(addr)
						return acc, headState.Error()
					}
					return b.readHistoricalAccountAt(session, addr, blockNum)
				},
				func() (int64, error) {
					if blockNum == session.headNum {
						dp, dpErr := b.loadHeadDynamicPropertiesInSession(headState, session)
						if dpErr != nil {
							return 0, dpErr
						}
						return dp.CreateNewAccountFeeInSystemContract(), nil
					}
					dp, dpErr := b.dynamicPropertiesAtKeys(session.reader, blockNum, createAccountFeeDynamicPropertyKeys)
					if dpErr != nil {
						return 0, dpErr
					}
					return dp.CreateNewAccountFeeInSystemContract(), nil
				},
			); err != nil {
				return 0, err
			}
			return 0, nil // plain TRX transfer to EOA costs no energy
		}
	}
	block, err := session.blockHeaderByNumber(b, blockNum)
	if err != nil {
		return 0, err
	}
	if block == nil {
		return 0, fmt.Errorf("block %d not found", blockNum)
	}
	root, err := session.executionRoot(blockNum, block)
	if err != nil {
		return 0, err
	}
	res, err := b.triggerConstantContractAtRoot(ctx, fromAddr, to, data, tronapi.ContractCallOptions{CallValue: value}, root, block, session, blockNum)
	if err != nil {
		return 0, wrapExecutionError(res, err)
	}
	return uint64(res.EnergyUsed), nil
}

func (b *TronBackend) Call(from, to *tcommon.Address, data []byte, value int64) ([]byte, error) {
	return b.CallContext(context.Background(), from, to, data, value)
}

func (b *TronBackend) CallContext(ctx context.Context, from, to *tcommon.Address, data []byte, value int64) ([]byte, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	fromAddr := simulationSender(from)
	if to == nil {
		return nil, fmt.Errorf("eth_call: 'to' address is required")
	}
	result, err := b.triggerConstantContractContext(ctx, fromAddr, to, data, tronapi.ContractCallOptions{
		CallValue: value,
	}, false)
	if err != nil {
		return nil, wrapExecutionError(result, err)
	}
	return result.Result, nil
}

func (b *TronBackend) CallAt(from, to *tcommon.Address, data []byte, value int64, blockNum uint64) ([]byte, error) {
	return b.CallAtContext(context.Background(), from, to, data, value, blockNum)
}

func (b *TronBackend) CallAtContext(ctx context.Context, from, to *tcommon.Address, data []byte, value int64, blockNum uint64) ([]byte, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	fromAddr := simulationSender(from)
	if to == nil {
		return nil, fmt.Errorf("eth_call: 'to' address is required")
	}
	result, err := b.triggerConstantContractAtContext(ctx, fromAddr, to, data, tronapi.ContractCallOptions{
		CallValue: value,
	}, blockNum, false)
	if err != nil {
		return nil, wrapExecutionError(result, err)
	}
	return result.Result, nil
}

// SetMaxLogBlockRange configures the maximum block-number span accepted by
// GetLogs. Zero restores jsonrpc.MaxLogBlockRange.
func (b *TronBackend) SetMaxLogBlockRange(limit uint64) {
	if b == nil {
		return
	}
	b.maxLogBlockRange = limit
}

func (b *TronBackend) effectiveMaxLogBlockRange() uint64 {
	if b != nil && b.maxLogBlockRange > 0 {
		return b.maxLogBlockRange
	}
	return jsonrpc.MaxLogBlockRange
}

func (b *TronBackend) GetLogs(filter jsonrpc.LogFilter) ([]*jsonrpc.RPCLog, error) {
	return b.GetLogsContext(context.Background(), filter)
}

func (b *TronBackend) GetLogsContext(ctx context.Context, filter jsonrpc.LogFilter) (result []*jsonrpc.RPCLog, resultErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var fromBlock, toBlock uint64

	if filter.BlockHash != nil {
		// Single-block mode
		block, err := b.GetBlockByHash(*filter.BlockHash)
		if err != nil {
			if isNotFoundError(err) {
				return []*jsonrpc.RPCLog{}, nil
			}
			return nil, err
		}
		if block == nil {
			return []*jsonrpc.RPCLog{}, nil
		}
		fromBlock = block.Number()
		toBlock = block.Number()
	} else {
		if err := lockRWMutexReadContext(ctx, &b.chain.archiveSnapshotMu); err != nil {
			return nil, err
		}
		head := b.chain.CurrentBlock()
		b.chain.archiveSnapshotMu.RUnlock()
		if head == nil {
			return []*jsonrpc.RPCLog{}, nil
		}
		current := head.Number()
		fromBlock = 0
		if filter.FromBlock != nil {
			fromBlock = *filter.FromBlock
		}
		toBlock = current
		if filter.ToBlock != nil {
			toBlock = *filter.ToBlock
		}
		if toBlock > current {
			toBlock = current
		}
		if toBlock < fromBlock {
			return []*jsonrpc.RPCLog{}, nil
		}
		maxRange := b.effectiveMaxLogBlockRange()
		if toBlock-fromBlock > maxRange {
			return nil, fmt.Errorf("block range too large (max %d)", maxRange)
		}
		if err := b.checkBlockRangeNotExpired(fromBlock, toBlock); err != nil {
			return nil, err
		}
	}

	// Expiry can advance during hot, cold or mixed scans, even when bloom
	// filters skipped every block in the newly expired prefix.
	defer func() {
		if resultErr == nil {
			if err := b.checkBlockRangeNotExpired(fromBlock, toBlock); err != nil {
				result, resultErr = nil, err
			}
		}
	}()
	var estBytes int64

	// When a multi-block query straddles the cold event-log frontier (or starts
	// at genesis block 0 with cold segments beginning at block 1), check prefix
	// coverage in memory first so we skip a guaranteed-to-fail full-range cold
	// attempt (and duplicate canonical-frontier verification) and split directly
	// into the contiguous cold prefix + hot tail.
	if toBlock > fromBlock {
		coldStart := fromBlock
		coldEnd, hasColdPrefix, err := b.chain.chaindb.CoveredEventLogPrefixEnd(fromBlock, toBlock)
		if err != nil {
			return nil, err
		}
		if !hasColdPrefix && fromBlock == 0 && toBlock >= 1 {
			coldStart = 1
			coldEnd, hasColdPrefix, err = b.chain.chaindb.CoveredEventLogPrefixEnd(1, toBlock)
			if err != nil {
				return nil, err
			}
		}
		if hasColdPrefix && coldEnd >= coldStart && (coldStart > fromBlock || coldEnd < toBlock) {
			estBytes = 0
			coldLogs, coldOK, err := b.getLogsFromColdEventLogsContext(ctx, coldStart, coldEnd, filter, &estBytes)
			if err != nil {
				return nil, err
			}
			if coldOK {
				var combined []*jsonrpc.RPCLog
				if coldStart == 1 && fromBlock == 0 {
					genesisLogs, err := b.scanHotLogsRangeContext(ctx, 0, 0, filter, &estBytes)
					if err != nil {
						return nil, err
					}
					combined = append(combined, genesisLogs...)
				}
				combined = append(combined, coldLogs...)
				if coldEnd < toBlock {
					hotTailLogs, err := b.scanHotLogsRangeContext(ctx, coldEnd+1, toBlock, filter, &estBytes)
					if err != nil {
						return nil, err
					}
					combined = append(combined, hotTailLogs...)
				}
				if combined == nil {
					return []*jsonrpc.RPCLog{}, nil
				}
				return combined, nil
			}
			estBytes = 0
			return b.scanHotLogsRangeContext(ctx, fromBlock, toBlock, filter, &estBytes)
		}
	}

	// Fast path: entire requested range is covered by authenticated cold
	// event-log segments (with event-log-index address/topic pruning).
	if logs, ok, err := b.getLogsFromColdEventLogsContext(ctx, fromBlock, toBlock, filter, &estBytes); err != nil {
		return nil, err
	} else if ok {
		return logs, nil
	}

	estBytes = 0
	return b.scanHotLogsRangeContext(ctx, fromBlock, toBlock, filter, &estBytes)
}

func (b *TronBackend) scanHotLogsRange(fromBlock, toBlock uint64, filter jsonrpc.LogFilter) ([]*jsonrpc.RPCLog, error) {
	var estBytes int64
	return b.scanHotLogsRangeContext(context.Background(), fromBlock, toBlock, filter, &estBytes)
}

const (
	hotLogRangeRetryBudget   = 1500 * time.Millisecond
	maxHotLogRangeReorgTries = 3
)

func (b *TronBackend) scanHotLogsRangeContext(ctx context.Context, fromBlock, toBlock uint64, filter jsonrpc.LogFilter, estBytes *int64) ([]*jsonrpc.RPCLog, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	recentGroups := buildLogFilterBloomGroups(filter)
	retryDeadline := time.Now().Add(hotLogRangeRetryBudget)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(retryDeadline) {
		retryDeadline = ctxDeadline
	}

	var baseBytes int64
	if estBytes != nil {
		baseBytes = *estBytes
	}

	for reorgAttempt := 0; reorgAttempt < maxHotLogRangeReorgTries; reorgAttempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// Capture starting epochs and solidified watermark together under a
		// brief archiveSnapshotMu.RLock() so a range scan can never start
		// mid-switchFork() and observe a provisional solidified height that is
		// subsequently rolled back without another reorgEpoch increment.
		if err := lockRWMutexReadContext(ctx, &b.chain.archiveSnapshotMu); err != nil {
			return nil, err
		}
		reorgEpochBefore := b.chain.reorgEpoch.Load()
		solidReorgEpochBefore := b.chain.solidifiedReorgEpoch.Load()
		var solidified uint64
		attemptTo := toBlock
		if head := b.chain.CurrentBlock(); head != nil {
			solidified = b.fastSolidifiedBlockNum(head.Number())
			if filter.BlockHash == nil && attemptTo > head.Number() {
				attemptTo = head.Number()
			}
		}
		b.chain.archiveSnapshotMu.RUnlock()
		if attemptTo < fromBlock {
			return []*jsonrpc.RPCLog{}, nil
		}
		bloomMatcher := newSectionBloomLogMatcher(b.chain.chaindb, filter)
		blockNums := make([]uint64, 0, attemptTo-fromBlock+1)
		for num := fromBlock; num <= attemptTo; num++ {
			if (num-fromBlock)&255 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			sectionKnown := false
			if bloomMatcher != nil {
				mayContain, known, err := bloomMatcher.mayContainKnown(num)
				if err != nil {
					bloomMatcher = nil
				} else if known {
					sectionKnown = true
					if !mayContain {
						continue
					}
				}
			}
			if !sectionKnown && len(recentGroups) > 0 && num <= solidified {
				if mayContain, known := b.recentLogBloom.mayContainSolidified(num, recentGroups); known && !mayContain {
					continue
				}
			}
			blockNums = append(blockNums, num)
		}

		attemptEstBytes := baseBytes
		logs, err := scanLogBlocksContext(ctx, blockNums, logScanWorkerCount(len(blockNums)), filter.MaxResponseBytes, &attemptEstBytes, func(scanCtx context.Context, blockNum uint64) ([]*jsonrpc.RPCLog, error) {
			return b.scanHotLogsAtBlockWithDeadlineContext(scanCtx, blockNum, solidified, recentGroups, filter, retryDeadline)
		})
		// Never mask caller cancellation or deadline expiration behind a
		// concurrent reorg retry/error.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		// Detect canonical fork switches spanning multiple unsolidified blocks
		// so block-local retries never assemble a mixed-branch log range. Normal
		// canonical head advancement does not increment reorgEpoch.
		reorgChanged := b.chain.reorgEpoch.Load() != reorgEpochBefore
		solidReorgChanged := b.chain.solidifiedReorgEpoch.Load() != solidReorgEpochBefore
		affectedByReorg := (toBlock > solidified && reorgChanged) || solidReorgChanged
		if affectedByReorg {
			if reorgAttempt+1 < maxHotLogRangeReorgTries && time.Until(retryDeadline) > 0 {
				runtime.Gosched()
				continue
			}
			return nil, fmt.Errorf("concurrent canonical reorg during hot log range scan [%d,%d]", fromBlock, toBlock)
		}
		if err != nil {
			return nil, err
		}
		if estBytes != nil {
			*estBytes = attemptEstBytes
		}
		return logs, nil
	}
	return nil, fmt.Errorf("concurrent canonical reorg during hot log range scan [%d,%d]", fromBlock, toBlock)
}

const (
	minParallelLogScanBlocks  = 4
	maxParallelLogScanWorkers = 8
)

// scanHotLogsByBlock scans independently readable hot/freezer blocks in
// parallel while retaining ascending block order in the returned log stream.
// Bloom matching remains outside this helper because its section cache is
// deliberately stateful and must keep its existing serial fallback behavior.
func scanHotLogsByBlock(db *rawdb.ChainDB, blockNums []uint64, filter jsonrpc.LogFilter) ([]*jsonrpc.RPCLog, error) {
	return scanLogBlocks(blockNums, logScanWorkerCount(len(blockNums)), func(blockNum uint64) ([]*jsonrpc.RPCLog, error) {
		return scanHotLogsAtBlock(db, blockNum, filter)
	})
}

func logScanWorkerCount(blockCount int) int {
	if blockCount < minParallelLogScanBlocks {
		return 1
	}
	workers := runtime.GOMAXPROCS(0)
	if workers > maxParallelLogScanWorkers {
		workers = maxParallelLogScanWorkers
	}
	if workers > blockCount {
		workers = blockCount
	}
	if workers < 1 {
		return 1
	}
	return workers
}

// scanLogBlocks dispatches block-local scans to a bounded worker pool and
// combines the results by input order. Returning the first input-order error
// preserves the serial query's observable failure boundary even if a later
// worker completes first.
func scanLogBlocks(blockNums []uint64, workers int, scan func(uint64) ([]*jsonrpc.RPCLog, error)) ([]*jsonrpc.RPCLog, error) {
	if scan == nil {
		return nil, errors.New("log scan callback is nil")
	}
	return scanLogBlocksContext(context.Background(), blockNums, workers, 0, nil, func(_ context.Context, blockNum uint64) ([]*jsonrpc.RPCLog, error) {
		return scan(blockNum)
	})
}

func scanLogBlocksContext(
	ctx context.Context,
	blockNums []uint64,
	workers int,
	maxResponseBytes int,
	estBytes *int64,
	scan func(context.Context, uint64) ([]*jsonrpc.RPCLog, error),
) ([]*jsonrpc.RPCLog, error) {
	if len(blockNums) == 0 {
		return []*jsonrpc.RPCLog{}, nil
	}
	if scan == nil {
		return nil, errors.New("log scan callback is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if workers < 1 {
		workers = 1
	}
	if workers > len(blockNums) {
		workers = len(blockNums)
	}

	var baseBytes int64
	if estBytes != nil {
		baseBytes = *estBytes
	}
	if maxResponseBytes > 0 && baseBytes > int64(maxResponseBytes) {
		return nil, jsonrpc.ErrResponseTooLarge
	}

	results := make([][]*jsonrpc.RPCLog, len(blockNums))
	errs := make([]error, len(blockNums))
	var runningBytes atomic.Int64
	runningBytes.Store(baseBytes)
	var sizeExceeded atomic.Bool

	if workers == 1 {
		for i, blockNum := range blockNums {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			logs, err := scan(ctx, blockNum)
			results[i], errs[i] = logs, err
			if err != nil {
				return nil, err
			}
			if maxResponseBytes > 0 {
				var delta int64
				for _, l := range logs {
					delta += int64(estimateRPCLogJSONBytes(l))
				}
				if runningBytes.Add(delta) > int64(maxResponseBytes) {
					return nil, jsonrpc.ErrResponseTooLarge
				}
			}
		}
	} else {
		subCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		jobs := make(chan int, len(blockNums))
		for index := range blockNums {
			jobs <- index
		}
		close(jobs)

		var firstErrIdx atomic.Int64
		firstErrIdx.Store(math.MaxInt64)
		var wg sync.WaitGroup
		for worker := 0; worker < workers; worker++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for index := range jobs {
					if int64(index) > firstErrIdx.Load() {
						continue
					}
					if err := subCtx.Err(); err != nil {
						errs[index] = err
						continue
					}
					logs, err := scan(subCtx, blockNums[index])
					results[index], errs[index] = logs, err
					if err != nil {
						for {
							cur := firstErrIdx.Load()
							if int64(index) >= cur || firstErrIdx.CompareAndSwap(cur, int64(index)) {
								break
							}
						}
						if errors.Is(err, jsonrpc.ErrResponseTooLarge) {
							sizeExceeded.Store(true)
							cancel()
						}
						continue
					}
					if maxResponseBytes > 0 && len(logs) > 0 {
						var delta int64
						for _, l := range logs {
							delta += int64(estimateRPCLogJSONBytes(l))
						}
						if runningBytes.Add(delta) > int64(maxResponseBytes) {
							sizeExceeded.Store(true)
							cancel()
						}
					}
				}
			}()
		}
		wg.Wait()
	}

	var logs []*jsonrpc.RPCLog
	combinedBytes := baseBytes
	for i := range results {
		if errs[i] != nil {
			if errors.Is(errs[i], context.Canceled) && ctx.Err() == nil && sizeExceeded.Load() {
				return nil, jsonrpc.ErrResponseTooLarge
			}
			return nil, errs[i]
		}
		if maxResponseBytes > 0 {
			for _, l := range results[i] {
				combinedBytes += int64(estimateRPCLogJSONBytes(l))
				if combinedBytes > int64(maxResponseBytes) {
					return nil, jsonrpc.ErrResponseTooLarge
				}
			}
		}
		logs = append(logs, results[i]...)
	}
	if estBytes != nil {
		*estBytes = combinedBytes
	}
	if logs == nil {
		return []*jsonrpc.RPCLog{}, nil
	}
	return logs, nil
}

func (b *TronBackend) scanHotLogsAtBlockContext(ctx context.Context, num uint64, solidified uint64, recentGroups [][][3]uint64, filter jsonrpc.LogFilter) ([]*jsonrpc.RPCLog, error) {
	return b.scanHotLogsAtBlockWithDeadlineContext(ctx, num, solidified, recentGroups, filter, time.Time{})
}

func (b *TronBackend) scanHotLogsAtBlockWithDeadlineContext(ctx context.Context, num uint64, solidified uint64, recentGroups [][][3]uint64, filter jsonrpc.LogFilter, retryDeadline time.Time) ([]*jsonrpc.RPCLog, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	db := b.chain.chaindb
	if len(recentGroups) > 0 && num > solidified && b.recentLogBloom.hasBlock(num) {
		if blockHash, ok, err := rawdb.ReadBlockHashByNumberStrict(db, num); err == nil && ok {
			if filter.BlockHash != nil && blockHash != *filter.BlockHash {
				return nil, nil
			}
			if mayContain, known := b.recentLogBloom.mayContain(num, blockHash, recentGroups); known && !mayContain {
				return nil, nil
			}
		}
	}
	return scanHotLogsAtBlockWithExpiry(ctx, db, num, filter, &b.recentLogBloom, num <= solidified, b.chain.HeadStateSeq, retryDeadline, b.checkBlockNumberNotExpired)
}

func scanHotLogsAtBlock(db *rawdb.ChainDB, num uint64, filter jsonrpc.LogFilter) ([]*jsonrpc.RPCLog, error) {
	return scanHotLogsAtBlockWithBloom(context.Background(), db, num, filter, nil, false)
}

func formatBlockTimestampHex(tsMs int64) string {
	if tsMs <= 0 {
		return "0x0"
	}
	return fastHexUint64(uint64(tsMs / 1000))
}

func scanHotLogsAtBlockWithBloom(ctx context.Context, db *rawdb.ChainDB, num uint64, filter jsonrpc.LogFilter, bloom *recentLogBloomCache, solidified bool) ([]*jsonrpc.RPCLog, error) {
	return scanHotLogsAtBlockWithBloomSeq(ctx, db, num, filter, bloom, solidified, nil)
}

func checkHotLogCanonicalIdentity(ctx context.Context, db *rawdb.ChainDB, num uint64, bh tcommon.Hash, ts int64) (canonHash tcommon.Hash, hasCanon bool, matches bool, err error) {
	canonHash, hasCanon, err = rawdb.ReadBlockHashByNumberStrict(db, num)
	if err != nil {
		return tcommon.Hash{}, false, false, err
	}
	if hasCanon {
		return canonHash, true, canonHash == bh, nil
	}
	rawAfter, hasAfter, afterErr := rawdb.ReadBlockRawStrict(db, num)
	if afterErr != nil {
		return tcommon.Hash{}, false, false, afterErr
	}
	if !hasAfter {
		return tcommon.Hash{}, false, false, nil
	}
	afterNum, afterTs, afterHash, hErr := types.ExtractBlockWireHeaderWithTimestamp(ctx, rawAfter)
	if hErr != nil {
		return tcommon.Hash{}, false, false, fmt.Errorf("rawdb: block %d decode: %w", num, hErr)
	}
	return afterHash, true, afterNum == num && afterHash == bh && afterTs == ts, nil
}

var errHotLogRetryBudgetExhausted = errors.New("hot log consistency retry budget exhausted")

const hotLogConsistencyMaxAttempts = 12

// hotLogConsistencyRetryDelay returns the bounded backoff duration before
// retry attempt+1: 0 (Gosched), 2, 4, 8, 16, 32, 64, 100, 100, 100, 100ms
// (526ms cumulative across hotLogConsistencyMaxAttempts = 12).
func hotLogConsistencyRetryDelay(attempt int) time.Duration {
	if attempt <= 0 {
		return 0
	}
	delay := time.Duration(1<<min(attempt, 7)) * time.Millisecond
	if delay > 100*time.Millisecond {
		delay = 100 * time.Millisecond
	}
	return delay
}

func waitHotLogConsistencyRetry(ctx context.Context, attempt int, retryDeadline time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !retryDeadline.IsZero() && time.Until(retryDeadline) <= 0 {
		return errHotLogRetryBudgetExhausted
	}
	delay := hotLogConsistencyRetryDelay(attempt)
	if delay == 0 {
		runtime.Gosched()
		return ctx.Err()
	}
	if !retryDeadline.IsZero() {
		remaining := time.Until(retryDeadline)
		if remaining <= 0 {
			return errHotLogRetryBudgetExhausted
		}
		if delay > remaining {
			delay = remaining
		}
	}
	timer := time.NewTimer(delay)
	select {
	case <-ctx.Done():
		timer.Stop()
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func scanHotLogsAtBlockWithBloomSeq(ctx context.Context, db *rawdb.ChainDB, num uint64, filter jsonrpc.LogFilter, bloom *recentLogBloomCache, solidified bool, headSeq func() uint64) ([]*jsonrpc.RPCLog, error) {
	return scanHotLogsAtBlockWithBloomSeqDeadline(ctx, db, num, filter, bloom, solidified, headSeq, time.Time{})
}

func scanHotLogsAtBlockWithBloomSeqDeadline(ctx context.Context, db *rawdb.ChainDB, num uint64, filter jsonrpc.LogFilter, bloom *recentLogBloomCache, solidified bool, headSeq func() uint64, retryDeadline time.Time) ([]*jsonrpc.RPCLog, error) {
	return scanHotLogsAtBlockWithExpiry(ctx, db, num, filter, bloom, solidified, headSeq, retryDeadline, nil)
}

func scanHotLogsAtBlockWithExpiry(ctx context.Context, db *rawdb.ChainDB, num uint64, filter jsonrpc.LogFilter, bloom *recentLogBloomCache, solidified bool, headSeq func() uint64, retryDeadline time.Time, checkExpiry func(uint64) error) ([]*jsonrpc.RPCLog, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Solidified blocks are immutable: never stall or reject them on unrelated live tip commits.
	seqFn := headSeq
	if solidified {
		seqFn = nil
	}
	// Live mainnet InsertBlock holds headStateSeq odd for tens to hundreds of
	// milliseconds; use a bounded context-aware backoff (526ms cumulative across
	// 12 attempts, further bounded by any shared range retryDeadline) rather than
	// pure runtime.Gosched() spinning that exhausts in microseconds.
	const maxConsistentAttempts = hotLogConsistencyMaxAttempts
	var (
		blockTimestamp int64
		blockHash      tcommon.Hash
		txHashes       []tcommon.Hash
		infos          []*corepb.TransactionInfo
	)
	for attempt := 0; attempt < maxConsistentAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var seq1 uint64
		if seqFn != nil {
			seq1 = seqFn()
			if seq1&1 != 0 && attempt+1 < maxConsistentAttempts {
				if waitErr := waitHotLogConsistencyRetry(ctx, attempt, retryDeadline); waitErr != nil {
					if !errors.Is(waitErr, errHotLogRetryBudgetExhausted) {
						return nil, waitErr
					}
					// Shared range retry budget expired: fall through to one final
					// canonical check so missing/reorged pinned hashes return (nil, nil)
					// while still-canonical unstable blocks fail closed.
				} else {
					continue
				}
			}
		}
		rawBlock, hasBlock, err := rawdb.ReadBlockRawStrict(db, num)
		if err != nil {
			return nil, err
		}
		if !hasBlock {
			if checkExpiry != nil {
				return nil, checkExpiry(num)
			}
			return nil, nil
		}
		gotNum, ts, bh, hashes, err := types.ExtractBlockWireIdentityWithTimestamp(ctx, rawBlock, nil)
		if err != nil {
			return nil, fmt.Errorf("rawdb: block %d decode: %w", num, err)
		}
		if gotNum != num {
			return nil, fmt.Errorf("rawdb: block row %d contains block number %d", num, gotNum)
		}
		if filter.BlockHash != nil && bh != *filter.BlockHash {
			return nil, nil
		}
		readInfos, hasInfos, err := rawdb.ReadTransactionInfosByBlockStrict(db, num)
		if err != nil {
			return nil, err
		}

		// Verify sequence stability and canonical identity before accepting missing
		// infos, receipt validation mismatches, or returning logs.
		checkSeqUnstable := func() bool {
			if seqFn == nil {
				return false
			}
			return seq1&1 != 0 || seqFn() != seq1
		}

		if !hasInfos {
			canonHash, hasCanon, matches, idErr := checkHotLogCanonicalIdentity(ctx, db, num, bh, ts)
			if idErr != nil {
				return nil, idErr
			}
			if filter.BlockHash != nil && (!hasCanon || canonHash != *filter.BlockHash) {
				return nil, nil
			}
			if checkSeqUnstable() || !matches {
				if attempt+1 < maxConsistentAttempts {
					if waitErr := waitHotLogConsistencyRetry(ctx, attempt, retryDeadline); waitErr == nil {
						continue
					} else if !errors.Is(waitErr, errHotLogRetryBudgetExhausted) {
						return nil, waitErr
					}
				}
				return nil, fmt.Errorf("concurrent canonical block change at height %d during log scan", num)
			}
			if filter.BlockHash != nil && num > 0 && len(hashes) > 0 {
				return nil, fmt.Errorf("%w: block %d has %d transactions without persisted transaction infos", rawdb.ErrIncompleteTransactionInfoCoverage, num, len(hashes))
			}
			return nil, nil
		}
		if valErr := rawdb.ValidateTransactionInfosForHashes(num, hashes, readInfos, "log query"); valErr != nil {
			canonHash, hasCanon, matches, idErr := checkHotLogCanonicalIdentity(ctx, db, num, bh, ts)
			if idErr != nil {
				return nil, idErr
			}
			if filter.BlockHash != nil && (!hasCanon || canonHash != *filter.BlockHash) {
				return nil, nil
			}
			if checkSeqUnstable() || !matches {
				if attempt+1 < maxConsistentAttempts {
					if waitErr := waitHotLogConsistencyRetry(ctx, attempt, retryDeadline); waitErr == nil {
						continue
					} else if !errors.Is(waitErr, errHotLogRetryBudgetExhausted) {
						return nil, waitErr
					}
				}
				return nil, fmt.Errorf("concurrent canonical block change at height %d during log scan", num)
			}
			if errors.Is(valErr, rawdb.ErrIncompleteTransactionInfoCoverage) {
				if filter.BlockHash != nil && num > 0 && len(hashes) > 0 {
					return nil, valErr
				}
				return nil, nil
			}
			return nil, valErr
		}

		// Re-verify canonical block identity and receipt timestamp consistency
		// AFTER reading infos and BEFORE polluting recentLogBloom or emitting logs.
		inconsistent := false
		if ts > 0 {
			for _, info := range readInfos {
				if info != nil && info.BlockTimeStamp > 0 && info.BlockTimeStamp != ts {
					inconsistent = true
					break
				}
			}
		}
		if !inconsistent && checkSeqUnstable() {
			inconsistent = true
		}
		canonHash, hasCanon, matches, idErr := checkHotLogCanonicalIdentity(ctx, db, num, bh, ts)
		if idErr != nil {
			return nil, idErr
		}
		if !matches {
			inconsistent = true
		}

		if inconsistent {
			// Return empty ONLY on a proven canonical mismatch or block absence,
			// never merely because retries exhausted while the block remained canonical.
			if filter.BlockHash != nil && (!hasCanon || canonHash != *filter.BlockHash) {
				return nil, nil
			}
			if attempt+1 < maxConsistentAttempts {
				if waitErr := waitHotLogConsistencyRetry(ctx, attempt, retryDeadline); waitErr == nil {
					continue
				} else if !errors.Is(waitErr, errHotLogRetryBudgetExhausted) {
					return nil, waitErr
				}
			}
			return nil, fmt.Errorf("concurrent canonical block change at height %d during log scan", num)
		}

		blockTimestamp = ts
		blockHash = bh
		txHashes = hashes
		infos = readInfos
		break
	}
	if bloom != nil {
		bloom.record(num, blockHash, solidified, infos)
	}

	logs := make([]*jsonrpc.RPCLog, 0)
	logIndex := uint64(0)
	blockNumHex := fastHexUint64(num)
	blockHashHex := fastHexHash(blockHash)
	blockTsHex := formatBlockTimestampHex(blockTimestamp)
	var estBytes int64
	for txIdx, info := range infos {
		if txIdx&31 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		var txHashHex, txIdxHex string
		for _, l := range info.Log {
			thisIndex := logIndex
			logIndex++
			if len(filter.Addresses) > 0 {
				addr := logAddressFromRaw(l.Address)
				match := false
				for _, candidate := range filter.Addresses {
					if candidate.AccountID() == addr.AccountID() {
						match = true
						break
					}
				}
				if !match {
					continue
				}
			}
			if !matchTopics(filter.Topics, l.Topics) {
				continue
			}
			if txHashHex == "" {
				txHash := tcommon.Hash{}
				if txIdx < len(txHashes) {
					txHash = txHashes[txIdx]
				}
				txHashHex = fastHexHash(txHash)
				txIdxHex = fastHexUint64(uint64(txIdx))
			}
			rpcLog := &jsonrpc.RPCLog{
				Address:          rpcLogAddress(l.Address),
				Topics:           rpcLogTopics(l.Topics),
				Data:             fastHexBytes(l.Data),
				BlockNumber:      blockNumHex,
				BlockTimestamp:   blockTsHex,
				TransactionHash:  txHashHex,
				TransactionIndex: txIdxHex,
				BlockHash:        blockHashHex,
				LogIndex:         fastHexUint64(thisIndex),
				Removed:          false,
			}
			if filter.MaxResponseBytes > 0 {
				estBytes += int64(estimateRPCLogJSONBytes(rpcLog))
				if estBytes > int64(filter.MaxResponseBytes) {
					return nil, jsonrpc.ErrResponseTooLarge
				}
			}
			logs = append(logs, rpcLog)
		}
	}
	return logs, nil
}

func (b *TronBackend) getLogsFromColdEventLogs(fromBlock, toBlock uint64, filter jsonrpc.LogFilter) ([]*jsonrpc.RPCLog, bool, error) {
	var estBytes int64
	return b.getLogsFromColdEventLogsContext(context.Background(), fromBlock, toBlock, filter, &estBytes)
}

func (b *TronBackend) getLogsFromColdEventLogsContext(ctx context.Context, fromBlock, toBlock uint64, filter jsonrpc.LogFilter, estBytes *int64) ([]*jsonrpc.RPCLog, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, true, err
	}
	db := b.chain.chaindb
	coldFilter := rawdb.EventLogFilter{
		Addresses: filter.Addresses,
		Topics:    filter.Topics,
	}
	logs := make([]*jsonrpc.RPCLog, 0)
	var running int64
	if estBytes != nil {
		running = *estBytes
	}
	var (
		seen uint64
		fmtc = coldEventLogHexMemo{ctx: ctx, db: db}
	)
	covered, err := db.IterateAuthenticatedEventLogs(fromBlock, toBlock, coldFilter, func(row rawdb.EventLog) (bool, error) {
		seen++
		if seen&63 == 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		if filter.BlockHash != nil && row.BlockHash != *filter.BlockHash {
			return true, nil
		}
		rpcLog, err := fmtc.toRPCLogContext(ctx, row)
		if err != nil {
			return false, err
		}
		if filter.MaxResponseBytes > 0 {
			running += int64(estimateRPCLogJSONBytes(rpcLog))
			if running > int64(filter.MaxResponseBytes) {
				return false, jsonrpc.ErrResponseTooLarge
			}
		}
		logs = append(logs, rpcLog)
		return true, nil
	})
	if err != nil {
		return nil, true, err
	}
	if !covered {
		return nil, false, nil
	}
	if estBytes != nil {
		*estBytes = running
	}
	return logs, true, nil
}

func estimateRPCLogJSONBytes(l *jsonrpc.RPCLog) int {
	if l == nil {
		return 4
	}
	// Strict lower bound for json.Marshal(RPCLog) inside a JSON array.
	// Fixed JSON keys, quotes, colons, delimiters, and "removed":false total
	// 161 bytes; 160 guarantees we never reject a valid response within budget.
	n := 160 +
		len(l.Address) +
		len(l.Data) +
		len(l.BlockNumber) +
		len(l.BlockTimestamp) +
		len(l.TransactionHash) +
		len(l.TransactionIndex) +
		len(l.BlockHash) +
		len(l.LogIndex)
	if len(l.Topics) > 0 {
		for _, t := range l.Topics {
			n += len(t) + 2
		}
		n += len(l.Topics) - 1
	}
	return n
}

func fastHexUint64(v uint64) string {
	return "0x" + strconv.FormatUint(v, 16)
}

func fastHexBytes(b []byte) string {
	if len(b) == 0 {
		return "0x"
	}
	buf := make([]byte, 2+len(b)*2)
	buf[0] = '0'
	buf[1] = 'x'
	hex.Encode(buf[2:], b)
	return string(buf)
}

func fastHexHash(h tcommon.Hash) string {
	var buf [66]byte
	buf[0] = '0'
	buf[1] = 'x'
	hex.Encode(buf[2:], h[:])
	return string(buf[:])
}

func fastHexTopic(topic []byte) string {
	hexLen := len(topic) * 2
	if hexLen <= 64 {
		var buf [66]byte
		buf[0] = '0'
		buf[1] = 'x'
		pad := 64 - hexLen
		for i := 0; i < pad; i++ {
			buf[2+i] = '0'
		}
		hex.Encode(buf[2+pad:], topic)
		return string(buf[:])
	}
	buf := make([]byte, 2+hexLen)
	buf[0] = '0'
	buf[1] = 'x'
	hex.Encode(buf[2:], topic)
	return string(buf)
}

type coldEventLogHexMemo struct {
	ctx context.Context
	db  *rawdb.ChainDB

	hasBlock     bool
	blockNum     uint64
	blockHash    tcommon.Hash
	blockNumHex  string
	blockHashHex string
	blockTsHex   string

	hasTx      bool
	txHash     tcommon.Hash
	txIndex    uint64
	txHashHex  string
	txIndexHex string

	hasAddr   bool
	addrBytes [21]byte
	addrLen   int
	addrHex   string

	hasTopic0 bool
	topic0Raw [32]byte
	topic0Len int
	topic0Hex string
}

func (m *coldEventLogHexMemo) resolveBlockTimestampHexStrict(ctx context.Context, blockNum uint64, expectedHash tcommon.Hash) (string, error) {
	if ctx == nil {
		ctx = m.ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if m.db == nil {
		return "", nil
	}
	if expectedHash == (tcommon.Hash{}) {
		return "", fmt.Errorf("cold log block %d missing block hash", blockNum)
	}
	if tsMs, hit := m.db.LookupEventLogBlockTimestampMs(blockNum, expectedHash); hit {
		return formatBlockTimestampHex(tsMs), nil
	}
	rawBlock, ok, err := rawdb.ReadBlockRawStrict(m.db, blockNum)
	if err != nil {
		return "", fmt.Errorf("read cold log block %d header: %w", blockNum, err)
	}
	if !ok {
		return "", fmt.Errorf("read cold log block %d header: block not found", blockNum)
	}
	gotNum, tsMs, gotHash, err := types.ExtractBlockWireHeaderWithTimestamp(ctx, rawBlock)
	if err != nil {
		return "", fmt.Errorf("decode cold log block %d header: %w", blockNum, err)
	}
	if gotNum != blockNum {
		return "", fmt.Errorf("cold log block row %d contains block number %d", blockNum, gotNum)
	}
	if gotHash != expectedHash {
		return "", fmt.Errorf("cold log block %d hash mismatch: header %x != log %x", blockNum, gotHash, expectedHash)
	}
	return formatBlockTimestampHex(tsMs), nil
}

func (m *coldEventLogHexMemo) toRPCLog(row rawdb.EventLog) *jsonrpc.RPCLog {
	rpcLog, err := m.toRPCLogContext(m.ctx, row)
	if err != nil {
		return nil
	}
	return rpcLog
}

func (m *coldEventLogHexMemo) toRPCLogContext(ctx context.Context, row rawdb.EventLog) (*jsonrpc.RPCLog, error) {
	if ctx == nil {
		ctx = m.ctx
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	log := row.Log
	if !m.hasBlock || m.blockNum != row.BlockNum || m.blockHash != row.BlockHash {
		tsHex, err := m.resolveBlockTimestampHexStrict(ctx, row.BlockNum, row.BlockHash)
		if err != nil {
			return nil, err
		}
		m.hasBlock = true
		m.blockNum = row.BlockNum
		m.blockHash = row.BlockHash
		m.blockNumHex = fastHexUint64(row.BlockNum)
		m.blockHashHex = fastHexHash(row.BlockHash)
		m.blockTsHex = tsHex
	}
	if !m.hasTx || m.txHash != row.TxHash || m.txIndex != row.TxIndex {
		m.hasTx = true
		m.txHash = row.TxHash
		m.txIndex = row.TxIndex
		m.txHashHex = fastHexHash(row.TxHash)
		m.txIndexHex = fastHexUint64(row.TxIndex)
	}
	rawAddr := log.GetAddress()
	var addrHex string
	if len(rawAddr) <= len(m.addrBytes) {
		if m.hasAddr && m.addrLen == len(rawAddr) && bytes.Equal(m.addrBytes[:m.addrLen], rawAddr) {
			addrHex = m.addrHex
		} else {
			addrHex = rpcLogAddress(rawAddr)
			m.hasAddr = true
			m.addrLen = len(rawAddr)
			copy(m.addrBytes[:], rawAddr)
			m.addrHex = addrHex
		}
	} else {
		addrHex = rpcLogAddress(rawAddr)
	}
	rawTopics := log.GetTopics()
	topics := make([]string, len(rawTopics))
	for i, topic := range rawTopics {
		if i == 0 && len(topic) <= len(m.topic0Raw) {
			if m.hasTopic0 && m.topic0Len == len(topic) && bytes.Equal(m.topic0Raw[:m.topic0Len], topic) {
				topics[0] = m.topic0Hex
				continue
			}
			hexTopic := fastHexTopic(topic)
			m.hasTopic0 = true
			m.topic0Len = len(topic)
			copy(m.topic0Raw[:], topic)
			m.topic0Hex = hexTopic
			topics[0] = hexTopic
			continue
		}
		topics[i] = fastHexTopic(topic)
	}
	return &jsonrpc.RPCLog{
		Address:          addrHex,
		Topics:           topics,
		Data:             fastHexBytes(log.GetData()),
		BlockNumber:      m.blockNumHex,
		BlockTimestamp:   m.blockTsHex,
		TransactionHash:  m.txHashHex,
		TransactionIndex: m.txIndexHex,
		BlockHash:        m.blockHashHex,
		LogIndex:         fastHexUint64(row.LogIndex),
		Removed:          false,
	}, nil
}

func rpcLogFromColdEventLog(row rawdb.EventLog) *jsonrpc.RPCLog {
	log := row.Log
	return &jsonrpc.RPCLog{
		Address:          rpcLogAddress(log.GetAddress()),
		Topics:           rpcLogTopics(log.GetTopics()),
		Data:             fastHexBytes(log.GetData()),
		BlockNumber:      fastHexUint64(row.BlockNum),
		TransactionHash:  fastHexHash(row.TxHash),
		TransactionIndex: fastHexUint64(row.TxIndex),
		BlockHash:        fastHexHash(row.BlockHash),
		LogIndex:         fastHexUint64(row.LogIndex),
		Removed:          false,
	}
}

func rpcLogAddress(raw []byte) string {
	if len(raw) > 20 {
		raw = raw[len(raw)-20:]
	}
	if len(raw) == 20 {
		var buf [42]byte
		buf[0] = '0'
		buf[1] = 'x'
		hex.Encode(buf[2:], raw)
		return string(buf[:])
	}
	return fastHexBytes(raw)
}

func logAddressFromRaw(raw []byte) tcommon.Address {
	if len(raw) > tcommon.AddressLength {
		raw = raw[len(raw)-tcommon.AddressLength:]
	}
	return tcommon.BytesToAddress(raw)
}

func rpcLogTopics(rawTopics [][]byte) []string {
	topics := make([]string, len(rawTopics))
	for i, topic := range rawTopics {
		topics[i] = fastHexTopic(topic)
	}
	return topics
}

// matchTopics returns true if the log topics match the filter topics.
// filter.Topics[i] == nil means any value is accepted at position i.
// filter.Topics[i] with multiple hashes means OR match.
func matchTopics(filterTopics [][]tcommon.Hash, logTopics [][]byte) bool {
	if len(logTopics) < len(filterTopics) {
		return false
	}
	for i, required := range filterTopics {
		if len(required) == 0 {
			continue // nil / empty = any
		}
		if i >= len(logTopics) {
			return false
		}
		var logTopic tcommon.Hash
		copy(logTopic[:], logTopics[i])
		matched := false
		for _, h := range required {
			if h == logTopic {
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

type sectionBloomLogMatcher struct {
	db     *rawdb.ChainDB
	groups [][][3]uint64
	cache  map[sectionBloomCacheKey]sectionBloomCacheRow
}

type sectionBloomCacheKey struct {
	section  uint64
	bitIndex uint64
}

type sectionBloomCacheRow struct {
	bitset []byte
	ok     bool
	err    error
}

func newSectionBloomLogMatcher(db *rawdb.ChainDB, filter jsonrpc.LogFilter) *sectionBloomLogMatcher {
	if db == nil {
		return nil
	}
	groups := make([][][3]uint64, 0, 1+len(filter.Topics))
	if len(filter.Addresses) != 0 {
		group := make([][3]uint64, 0, len(filter.Addresses))
		for _, addr := range filter.Addresses {
			addrBytes := addr.Bytes()
			if len(addrBytes) > 20 {
				addrBytes = addrBytes[len(addrBytes)-20:]
			}
			group = append(group, rawdb.SectionBloomBitIndexes(addrBytes))
		}
		groups = append(groups, group)
	}
	for _, requiredTopics := range filter.Topics {
		if len(requiredTopics) == 0 {
			continue
		}
		group := make([][3]uint64, 0, len(requiredTopics))
		for _, topic := range requiredTopics {
			group = append(group, rawdb.SectionBloomBitIndexes(topic[:]))
		}
		groups = append(groups, group)
	}
	if len(groups) == 0 {
		return nil
	}
	return &sectionBloomLogMatcher{
		db:     db,
		groups: groups,
		cache:  make(map[sectionBloomCacheKey]sectionBloomCacheRow),
	}
}

func (m *sectionBloomLogMatcher) mayContain(blockNum uint64) (bool, error) {
	may, _, err := m.mayContainKnown(blockNum)
	return may, err
}

func (m *sectionBloomLogMatcher) mayContainKnown(blockNum uint64) (bool, bool, error) {
	section := blockNum / rawdb.SectionBloomBlockPerSection
	blockOffset := blockNum % rawdb.SectionBloomBlockPerSection
	allKnown := true
	for _, group := range m.groups {
		groupMayMatch := false
		groupUnknown := false
		for _, itemBits := range group {
			match, known, err := m.itemMayContain(section, blockOffset, itemBits)
			if err != nil {
				return false, false, err
			}
			if !known {
				groupUnknown = true
				continue
			}
			if match {
				groupMayMatch = true
				break
			}
		}
		if groupMayMatch {
			continue
		}
		if groupUnknown {
			allKnown = false
			continue
		}
		return false, true, nil
	}
	return true, allKnown, nil
}

func (m *sectionBloomLogMatcher) itemMayContain(section, blockOffset uint64, bitIndexes [3]uint64) (match bool, known bool, err error) {
	for _, bitIndex := range bitIndexes {
		row := m.read(section, bitIndex)
		if row.err != nil {
			return false, false, row.err
		}
		if !row.ok {
			return true, false, nil
		}
		if !rawdb.SectionBloomBitSetHas(row.bitset, blockOffset) {
			return false, true, nil
		}
	}
	return true, true, nil
}

func (m *sectionBloomLogMatcher) read(section, bitIndex uint64) sectionBloomCacheRow {
	key := sectionBloomCacheKey{section: section, bitIndex: bitIndex}
	if row, ok := m.cache[key]; ok {
		return row
	}
	bitset, ok, err := rawdb.ReadSectionBloomBitSetStrict(m.db, section, bitIndex)
	row := sectionBloomCacheRow{bitset: bitset, ok: ok, err: err}
	m.cache[key] = row
	return row
}

// ValidateTransaction checks a contract against committed state. It supports
// unsigned preflight. BroadcastTransaction performs ordered admission checks.
func (b *TronBackend) ValidateTransaction(tx *types.Transaction) error {
	return b.validateTransactionInternal(tx, false)
}

// validateTransactionInternal validates a single contract against committed
// state. It neither executes nor accumulates pending TxPool mutations.
func (b *TronBackend) validateTransactionInternal(tx *types.Transaction, isCreate bool) error {
	if err := ValidateContractCount(tx); err != nil {
		return err
	}
	if tx.Contract() == nil {
		return ErrNoContract
	}
	session, statedb, err := b.openPinnedHeadState()
	if err != nil {
		return wrapContractInfraError(fmt.Errorf("open head state: %w", err))
	}
	defer session.Close()
	headDP, err := b.headDynamicPropertiesInSession(session, statedb)
	if err != nil {
		return wrapContractInfraError(fmt.Errorf("load validation dynamic properties: %w", err))
	}
	if !isCreate && headDP.AllowProtoFilterNum() == 1 {
		if err := checkAdmissionProto(tx); err != nil {
			return err
		}
	}
	return b.validateContractInSession(tx, isCreate, session, statedb, headDP)
}

func (b *TronBackend) validateContractInSession(tx *types.Transaction, isCreate bool, session *archiveStateSession, statedb *state.StateDB, headDP *state.DynamicProperties) error {
	head := session.headBlock
	if head == nil {
		return wrapContractInfraError(errors.New("transaction validation: no current block"))
	}
	act, err := actuator.CreateActuator(tx)
	if err != nil {
		return err
	}
	if tx.ContractType() == corepb.Transaction_Contract_ShieldedTransferContract && !zksnark.Available() {
		return fmt.Errorf("shielded merkle tree backend unavailable: %w", zksnark.ErrPedersenUnimplemented)
	}
	validationBuf := blockbuffer.New(session.kvReader(b))
	validationBuf.BeginBlock(tcommon.Hash{}, 0)
	defer validationBuf.DiscardActive()
	dynProps := headDP.Copy()
	dynProps.SetLatestBlockHeaderNumber(int64(head.Number()))
	dynProps.SetLatestBlockHeaderTimestamp(head.Timestamp())
	dynProps.SetLatestBlockHeaderHash(head.Hash())

	// Hydrate witnesses into statedb, matching InsertBlock's pre-processing
	// step. Witness index and capsules are rooted at the head state.
	witnessAddrs, _, err := statedb.ReadWitnessIndexStrict()
	if err != nil {
		return wrapContractInfraError(fmt.Errorf("read witness index at head: %w", err))
	}
	if stateErr := statedb.Error(); stateErr != nil {
		return wrapContractInfraError(fmt.Errorf("read witness index at head: %w", stateErr))
	}
	for _, addr := range witnessAddrs {
		_ = statedb.GetWitness(addr)
		if stateErr := statedb.Error(); stateErr != nil {
			return wrapContractInfraError(fmt.Errorf("read witness %s at head: %w", addr.Hex(), stateErr))
		}
	}
	activeSet, hasActive, err := statedb.ReadActiveWitnessesStrict()
	if err != nil {
		return wrapContractInfraError(fmt.Errorf("read active witnesses at head: %w", err))
	}
	if stateErr := statedb.Error(); stateErr != nil {
		return wrapContractInfraError(fmt.Errorf("read active witnesses at head: %w", stateErr))
	}
	if !hasActive && len(witnessAddrs) > 0 {
		return wrapContractInfraError(errors.New("read active witnesses at head: active witness schedule missing"))
	}

	chainView := session.chainView
	if chainView == nil {
		chainView = b.chain.chaindb
	}
	valVMKV := newStickyErrVMKV(vmKVStore{BufferedKVStore: validationBuf, chaindb: chainView})
	headTime := head.Timestamp()
	ctx := &actuator.Context{
		State:                      statedb,
		DynProps:                   dynProps,
		Tx:                         tx,
		BlockTime:                  headTime,
		PrevBlockTime:              headTime,
		HeadSlot:                   HeadSlot(headTime, b.chain.GenesisTimestamp()),
		HasHeadSlot:                true,
		BlockNumber:                head.Number(),
		GenesisHash:                b.chain.effectiveGenesisHash(),
		EnergyLimitForkBlockNum:    b.chain.Config().EnergyLimitForkBlockNum(),
		HasEnergyLimitForkBlockNum: true,
		DB:                         valVMKV,
		ActiveWitnesses:            activeSet,
		IsTransactionCreate:        isCreate,
	}

	valErr := act.Validate(ctx)
	if dbErr := valVMKV.Err(); dbErr != nil {
		return wrapContractInfraError(dbErr)
	}
	if dpErr := dynProps.LazyError(); dpErr != nil {
		return wrapContractInfraError(dpErr)
	}
	if stateErr := statedb.Error(); stateErr != nil {
		return wrapContractInfraError(stateErr)
	}
	return valErr
}
