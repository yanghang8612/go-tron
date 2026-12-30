package state

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

var (
	ErrStateDomainHistoryUnavailable = errors.New("flat state domain history unavailable")
	ErrStateCodeMissing              = errors.New("state code is missing")
	stateHistoryLog                  = gtronlog.NewModule("state/history")
)

// StateCodeMissingError identifies missing live or historical bytecode
// while matching errors.Is(err, ErrStateCodeMissing).
type StateCodeMissingError struct {
	Address  tcommon.Address
	Hash     tcommon.Hash
	BlockNum uint64
}

func (e *StateCodeMissingError) Error() string {
	if e.Address != (tcommon.Address{}) {
		return fmt.Sprintf("state code %x for %s is missing", e.Hash, e.Address.Hex())
	}
	return fmt.Sprintf("state code %x at block %d is missing", e.Hash, e.BlockNum)
}

func (e *StateCodeMissingError) Unwrap() error {
	return ErrStateCodeMissing
}

func stateDomainHistoryConfig() (snapshots.DomainCfg, error) {
	cfg, ok := snapshots.DefaultDomainRegistry().Dataset(snapshots.SegmentDatasetStateDomainChange)
	if !ok {
		return snapshots.DomainCfg{}, ErrStateDomainHistoryUnavailable
	}
	return cfg, nil
}

// HistoryReader is the read-side API for archive-mode state history queries.
// It returns the state of an account / storage slot / contract code as it
// existed AT THE END of `blockNum` — i.e. after block blockNum's transactions
// were applied. This matches the eth_getBalance(addr, N) / java-tron
// getAccountAt(addr, N) JSON-RPC convention.
//
// blockNum == 0 returns the genesis state (no block has yet been applied
// after genesis from a "state at the end of block 0" perspective; for an
// archive node that started from genesis the live state at blockNum=0 IS
// the genesis state, and the history index seeks the first change in
// (0, HEAD] that touched the key).
//
// blockNum >= currentHead short-circuits to a live read.
//
// Implementation:
//
//   - PersistentHistoryReader — the archive/snap implementation. Rolls flat
//     latest-domain rows back with StateDomainChange history until the state
//     matches end-of-blockNum.
//
// All methods return (nil, nil) / (zero, nil) for "account/slot doesn't
// exist at that block" — they do NOT return an error for that case. A
// non-nil error means the underlying KV layer failed (DB unreachable,
// corrupted proto, etc.).
type HistoryReader interface {
	// AccountAt returns the Account proto as it stood at the end of blockNum.
	// Returns (nil, nil) if the account did not exist at that point.
	AccountAt(addr tcommon.Address, blockNum uint64) (*types.Account, error)

	// StorageAt returns the value of (addr, slot) at the end of blockNum.
	// Returns the zero hash with nil error for "slot is empty or account
	// doesn't exist at that point".
	StorageAt(addr tcommon.Address, slot tcommon.Hash, blockNum uint64) (tcommon.Hash, error)

	// CodeAt returns the contract bytecode at addr at the end of blockNum.
	// Returns nil with nil error for "account doesn't exist or had no code
	// at that point".
	CodeAt(addr tcommon.Address, blockNum uint64) ([]byte, error)
}

// LiveAccountReader is the narrow capability the history readers need to
// resolve the END-OF-HEAD account snapshot. StateDB satisfies this interface
// directly via GetAccount, resolving its in-memory overlay before falling back
// to flat account latest rows.
//
// Storage cells and contract code are available from StateDB's rooted contract
// domains. Contract code requires a live contract reader because the canonical
// address -> code-hash edge lives in the account envelope, not in the legacy
// flat CodeStore.
type LiveAccountReader interface {
	GetAccount(addr tcommon.Address) *types.Account
}

type LiveContractReader interface {
	GetCode(addr tcommon.Address) []byte
	GetState(addr tcommon.Address, slot tcommon.Hash) tcommon.Hash
}

type LiveContractCodeReader interface {
	GetCodeStrict(addr tcommon.Address) ([]byte, error)
}

type LiveContractStateReader interface {
	GetStateStrict(addr tcommon.Address, slot tcommon.Hash) (tcommon.Hash, error)
}

// Compile-time interface check.
var _ HistoryReader = (*PersistentHistoryReader)(nil)

// PersistentHistoryReader reconstructs historical state from flat temporal
// StateDomainChange rows. It rolls physical latest-domain values back from the
// current head to the requested block using StateTxRange txNum windows.
//
// Per-request caching:
//
//	The reader is constructed per RPC handler invocation and memoises
//	reconstructed accounts, code, and slot values inside `cache`. Multi-key
//	reads at the same blockNum share work — important for endpoints like
//	getAccountAt that walk many addresses, and for debug_traceTransactionAt
//	which exercises the same blockNum repeatedly. The cache is dropped when
//	the reader goes out of scope; no expiry or LRU because the lifetime is
//	tied to a single request.
//
// Concurrency:
//
//	Not safe for concurrent use. Each RPC handler should construct its own
//	reader. The cache is a plain map; readers shouldn't be shared.
//
// Buffer awareness:
//
//	The reader takes an ethdb.KeyValueReader that should be the chain's
//	buffer-aware view (bc.buffer), NOT the bare disk store. Temporal rows for
//	recent (unflushed) blocks live only in the in-memory buffer layers until
//	they flush past the solidified line; the buffer's NewIterator merges those
//	layers over disk and masks tombstones, so a buffer-backed reader sees the
//	logically-complete row set and transparently falls through to disk for
//	flushed rows. The production archive-query path
//	(core.TronBackend.historyReaderAt) wires bc.buffer for exactly this reason.
//	Passing the bare disk store would miss recent history.
//
// The headNum parameter is the chain's current head as of reader
// construction. When blockNum >= headNum the reader short-circuits to a
// live read (no inverse-index scan needed because no future blocks have
// modified the key yet from this reader's perspective).
type PersistentHistoryReader struct {
	// db backs both the per-block delta Get() calls and the inverse-index
	// range scans. Tests inject ethrawdb.NewMemoryDatabase(); production
	// uses bc.db (the chain disk store).
	db readerDB

	// live resolves the end-of-HEAD account snapshot. Accounts live in the
	// flat account latest domain plus StateDB's in-memory overlay. live may be
	// nil — in that case the reader's live-account fallback is "no account
	// exists", and any AccountAt(addr, N) is answerable only from history rows.
	live LiveAccountReader

	headNum     uint64
	coldHistory StateDomainChangeColdHistory
	hotHistory  HotStateHistoryReader
	latest      hotStateLatestReader
	cache       map[reqCacheKey]any
	txRanges    map[uint64]stateTxRangeCacheEntry
	ctx         context.Context

	hotHistoryFromBlock       uint64
	hotHistoryToBlock         uint64
	hotHistoryBounded         bool
	hotHistoryMinTxNum        uint64
	hotHistoryMinTxNumChecked bool
	firstMemo                 map[historyFirstKey]*rawdb.StateDomainChange
	firstMemoBytes            int
	firstMemoPinned           bool
	sharedFirstMemo           *SharedHistoryFirstMemo

	headStorageOptKnown      bool
	headStorageOptEnabled    bool
	headStorageOptHasChainDP bool
	headOptStorageEnabled    bool
	headOptKeyEnabled        bool

	headCurrentCycleKnown bool
	headCurrentCycle      int64
}

// readerDB is the KV surface the reader needs: point Get/Has reads plus
// prefix iteration. The chain disk store and memorydb satisfy it; tests
// in this package use the latter.
type readerDB interface {
	ethdb.KeyValueReader
	ethdb.Iteratee
}

type StateDomainChangeColdHistory interface {
	IterateStateDomainChanges(fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error
}

// HotStateHistoryReader serves uncoldified recent state history from a
// refcount-pinned [blockbuffer -> ArchiveJournal StateView] composite view
// without reading legacy history/ Pebble rows.
type HotStateHistoryReader interface {
	Bounds() (fromBlock, toBlock uint64, ok bool)
	ReadStateTxRange(blockNum uint64) (*rawdb.StateTxRange, bool, error)
	FirstChangeByKey(ctx context.Context, fromBlock, toBlock, targetTxNum, headTxNum uint64, flatDomain rawdb.StateFlatDomain, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) (*rawdb.StateDomainChange, error)
	FirstChangesByKeys(ctx context.Context, fromBlock, toBlock, targetTxNum, headTxNum uint64, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, keys [][]byte) (map[string]*rawdb.StateDomainChange, error)
	FirstChangesByPrefix(ctx context.Context, fromBlock, toBlock, targetTxNum, headTxNum uint64, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, skipKey func(key []byte) bool) (map[string]*rawdb.StateDomainChange, error)
	FirstChangesByDomains(ctx context.Context, fromBlock, toBlock, targetTxNum, headTxNum uint64, owner tcommon.Address, generation uint64, domains []kvdomains.KVDomain, skipKey func(d kvdomains.KVDomain, key []byte) bool) (map[kvdomains.KVDomain]map[string]*rawdb.StateDomainChange, error)
	IterateChangesByKey(ctx context.Context, fromBlock, toBlock, targetTxNum, headTxNum uint64, flatDomain rawdb.StateFlatDomain, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte, fn func(*rawdb.StateDomainChange) (bool, error)) error
	IterateChangesByPrefix(ctx context.Context, fromBlock, toBlock, targetTxNum, headTxNum uint64, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, fn func(*rawdb.StateDomainChange) (bool, error)) error
}

type StateDomainChangeColdTxRangeContext interface {
	StateTxRangeForBlockContext(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error)
}

type StateDomainChangeColdTxRange interface {
	StateTxRangeForBlock(blockNum uint64) (*rawdb.StateTxRange, bool, error)
}

type StateDomainChangeColdKeyHistory interface {
	IterateStateDomainChangesByKey(fromTxNum, toTxNum uint64, flatDomain rawdb.StateFlatDomain, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte, fn func(*rawdb.StateDomainChange) (bool, error)) error
}

// StateDomainChangeColdKeyBatchHistory resolves the first change after the
// requested point for many logical keys in one cold-history pass. Implementers
// can therefore share immutable segment and accessor readers across the whole
// batch instead of reopening the same files once per key.
type StateDomainChangeColdKeyBatchHistory interface {
	FirstStateDomainChangesByKeysContext(ctx context.Context, fromTxNum, toTxNum uint64, flatDomain rawdb.StateFlatDomain, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, keys [][]byte) (map[string]*rawdb.StateDomainChange, error)
}

type StateDomainChangeColdPrefixHistory interface {
	IterateStateDomainChangesByPrefix(fromTxNum, toTxNum uint64, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, fn func(*rawdb.StateDomainChange) (bool, error)) error
}

// StateDomainChangeColdFirstPrefixHistory resolves the earliest cold mutation
// in [fromTxNum, toTxNum] per distinct logical key for a prefix or set of
// domains without decoding subsequent historical changes for already-resolved
// keys.
type StateDomainChangeColdFirstPrefixHistory interface {
	FindFirstStateDomainChangesByPrefix(ctx context.Context, fromTxNum, toTxNum uint64, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte) (map[string]*rawdb.StateDomainChange, error)
	FindFirstStateDomainChangesByDomains(ctx context.Context, fromTxNum, toTxNum uint64, owner tcommon.Address, generation uint64, domains []kvdomains.KVDomain) (map[kvdomains.KVDomain]map[string]*rawdb.StateDomainChange, error)
}

// StateDomainChangeColdCoverage reports the highest txNum <= toTxNum
// contiguously covered by cold history segments starting at <= fromTxNum.
type StateDomainChangeColdCoverage interface {
	CoveredStateDomainChangeTxRange(fromTxNum, toTxNum uint64) (coveredThrough uint64, ok bool, err error)
}

// StateDomainChangeHotPruneBoundary reports the inclusive block through which
// authoritative hot changesets have been removed after verified cold history
// publication. Readers must not walk derived hot posting candidates at or
// below this boundary: those candidates can remain until the infrequent
// sequential posting-index sweep, but their authoritative rows no longer do.
type StateDomainChangeHotPruneBoundary interface {
	HotPrunedThroughBlock() (uint64, bool, error)
}

type StateCodeColdHistory interface {
	GetCode(hash tcommon.Hash, txNum uint64) ([]byte, bool, error)
}

type StateCodeColdHistoryAtOrBefore interface {
	GetCodeAtOrBefore(hash tcommon.Hash, txNum uint64) ([]byte, bool, error)
}

// StateLatestColdTxNum reports the txNum boundary for cold latest snapshots.
type StateLatestColdTxNum interface {
	LatestStateTxNum() (uint64, bool, error)
}

// reqCacheKey identifies one (kind, addr [, slot], blockNum) cache entry.
type reqCacheKey struct {
	kind     uint8 // 0=account, 1=code, 2=storage
	addr     tcommon.Address
	slot     tcommon.Hash
	blockNum uint64
}

const (
	cacheKindAccount        uint8 = 0
	cacheKindCode           uint8 = 1
	cacheKindStorage        uint8 = 2
	cacheKindStorageOpt     uint8 = 3
	cacheKindContractLayout uint8 = 4
	cacheKindCurrentCycle   uint8 = 5
)

// accountCacheEntry holds both the unmarshalled account and its
// associated code so that AccountAt + CodeAt at the same (addr, blockNum)
// share the inverse-index walk. The code field may be nil even when the
// account is non-nil — e.g. an EOA with no code, or a contract whose code
// was deleted at end-of-blockNum.
type accountCacheEntry struct {
	account *types.Account // nil if the account did not exist at end-of-blockNum
	code    []byte         // nil if no code
}

type stateTxRangeCacheEntry struct {
	row rawdb.StateTxRange
	ok  bool
}

// NewPersistentHistoryReader builds a reader keyed on the supplied disk
// store, live-account resolver, and current chain head. The reader is
// single-use; callers should instantiate one per RPC request so the cache
// doesn't leak across unrelated queries.
//
// `live` is the production state.StateDB or any LiveAccountReader; it
// resolves the end-of-HEAD account snapshot when no later history mutation
// exists for the requested key. Pass nil if no live account view is available
// (the reader will then treat "live" as "no account exists" and reconstruct
// purely from history rows — useful for tests that target the history path in
// isolation).
//
// `db` is the disk-side KV store: it serves per-block AccountDelta /
// SlotDelta rows, the inverse-index scan, and the live flat latest domains.
// The chain's *rawdb.Database satisfies the interface directly; tests use
// ethrawdb.NewMemoryDatabase().
func NewPersistentHistoryReader(db readerDB, live LiveAccountReader, headNum uint64) *PersistentHistoryReader {
	return NewPersistentHistoryReaderWithColdHistory(db, live, headNum, nil)
}

func NewPersistentHistoryReaderWithColdHistory(db readerDB, live LiveAccountReader, headNum uint64, coldHistory StateDomainChangeColdHistory) *PersistentHistoryReader {
	marker, pinned := db.(pointread.PinnedKeyValueView)
	return &PersistentHistoryReader{
		firstMemoPinned: pinned && marker.IsPinnedKeyValueView(),
		db:              db,
		live:            live,
		headNum:         headNum,
		coldHistory:     coldHistory,
		latest:          newRegistryHotStateLatestReader(db, snapshots.DefaultDomainRegistry()),
		cache:           make(map[reqCacheKey]any),
		txRanges:        make(map[uint64]stateTxRangeCacheEntry),
		ctx:             snapshots.WithHistoryRoutingReadScope(context.Background()),
	}
}

// SetContext attaches request cancellation to this single-use history reader.
// A canceled JSON-RPC request must release the chain snapshot lock instead of
// continuing an obsolete history walk in the background.
func (r *PersistentHistoryReader) SetContext(ctx context.Context) {
	if r == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	r.ctx = snapshots.WithHistoryRoutingReadScope(ctx)
}

// SetHotHistoryReader attaches a pinned [blockbuffer -> ArchiveJournal] hot
// state history reader. When non-nil, all historical changeset and StateTxRange
// lookups route through h (plus coldHistory) while r.db is used strictly for
// chaindata/ latest state (AccountLatest, KVLatest, KVGeneration, Code).
func (r *PersistentHistoryReader) SetHotHistoryReader(h HotStateHistoryReader) {
	if r == nil {
		return
	}
	r.hotHistory = h
	clear(r.txRanges)
	clear(r.firstMemo)
	r.firstMemoBytes = 0
	r.hotHistoryMinTxNum = 0
	r.hotHistoryMinTxNumChecked = false
}

// HotHistoryReader returns the attached HotStateHistoryReader, if any.
func (r *PersistentHistoryReader) HotHistoryReader() HotStateHistoryReader {
	if r == nil {
		return nil
	}
	return r.hotHistory
}

func (r *PersistentHistoryReader) contextError() error {
	if r == nil || r.ctx == nil {
		return nil
	}
	select {
	case <-r.ctx.Done():
		return r.ctx.Err()
	default:
		return nil
	}
}

// SetHotHistoryBlockRange bounds inverse-index walks for this single-use
// reader. Archive queries only need changes after the requested block and up
// to the head snapshot captured with the reader. When verified cold history
// has already replaced and pruned an older hot prefix, begin after that
// authoritative boundary even if derived posting frames have not been swept.
func (r *PersistentHistoryReader) SetHotHistoryBlockRange(targetBlock, headBlock uint64) error {
	if r == nil {
		return nil
	}
	if boundary, ok := r.coldHistory.(StateDomainChangeHotPruneBoundary); ok {
		prunedThrough, present, err := boundary.HotPrunedThroughBlock()
		if err != nil {
			return fmt.Errorf("state history: read hot prune boundary: %w", err)
		}
		if present && prunedThrough > targetBlock {
			targetBlock = min(prunedThrough, headBlock)
		}
	}
	clear(r.firstMemo)
	r.firstMemoBytes = 0
	r.hotHistoryFromBlock = targetBlock
	r.hotHistoryToBlock = headBlock
	r.hotHistoryBounded = true
	r.hotHistoryMinTxNum = 0
	r.hotHistoryMinTxNumChecked = false
	return nil
}

// hotHistoryMinTx returns the earliest TxNum that can appear in hot history
// for this reader's bounded hot block range [hotHistoryFromBlock, headBlock].
// Cold segments strictly below this TxNum cannot overlap hot history, so
// FirstStateDomainChanges can skip per-record StateTxRange BlockNum hydration
// and point lookups can skip scanning hot history once a cold hit is found.
func (r *PersistentHistoryReader) hotHistoryMinTx() uint64 {
	if r == nil || !r.hotHistoryBounded {
		return 0
	}
	if !r.hotHistoryMinTxNumChecked {
		r.hotHistoryMinTxNumChecked = true
		if r.hotHistory != nil {
			hbFrom, hbTo, ok := r.hotHistory.Bounds()
			if !ok || hbTo <= r.hotHistoryFromBlock {
				r.hotHistoryMinTxNum = ^uint64(0)
				return r.hotHistoryMinTxNum
			}
			probe := r.hotHistoryFromBlock + 1
			if hbFrom > probe {
				probe = hbFrom
			}
			if row, found, err := r.hotHistory.ReadStateTxRange(probe); err == nil && found && row.BeginTxNum > 0 && row.EndTxNum >= row.BeginTxNum {
				r.hotHistoryMinTxNum = row.BeginTxNum
			}
			return r.hotHistoryMinTxNum
		}
		if r.hotHistoryFromBlock == 0 {
			return 0
		}
		if row, ok, err := r.stateTxRangeForBlock(r.hotHistoryFromBlock); err == nil && ok && row.BeginTxNum > 0 && row.EndTxNum >= row.BeginTxNum {
			r.hotHistoryMinTxNum = row.BeginTxNum
		}
	}
	return r.hotHistoryMinTxNum
}

func (r *PersistentHistoryReader) coldHistoryContext() context.Context {
	return snapshots.WithColdHydrateMinTxNum(r.ctx, r.hotHistoryMinTx())
}

// hotHistoryRangeAfterCold tightens the bounded hot history block window
// (hotHistoryFromBlock, hotHistoryToBlock] against contiguous cold coverage
// starting at targetTxNum+1. Only authoritative hot StateTxRange rows (never
// cold-derived ranges) are used to prove a block's EndTxNum <= coveredThrough,
// preventing straddling blocks from ever being skipped. Returns needHot=false
// when cold contiguously covers through headTxNum.
func (r *PersistentHistoryReader) hotHistoryRangeAfterCold(targetTxNum, headTxNum uint64) (fromBlock, toBlock, hotMinTx uint64, needHot bool, err error) {
	if r == nil || !r.hotHistoryBounded || targetTxNum >= headTxNum {
		return 0, 0, 0, false, nil
	}
	fromBlock = r.hotHistoryFromBlock
	toBlock = r.hotHistoryToBlock
	if fromBlock >= toBlock {
		return 0, 0, 0, false, nil
	}
	var (
		hasHotBounds bool
		hbFrom       uint64
		hbTo         uint64
	)
	if r.hotHistory != nil {
		hbFrom, hbTo, hasHotBounds = r.hotHistory.Bounds()
		if !hasHotBounds || hbTo <= fromBlock {
			return 0, 0, 0, false, nil
		}
		if hbTo < toBlock {
			toBlock = hbTo
		}
		if hbFrom > 0 && hbFrom-1 > fromBlock {
			fromBlock = hbFrom - 1
		}
		if fromBlock >= toBlock {
			return 0, 0, 0, false, nil
		}
	}
	readHotTxRange := func(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
		if r.hotHistory != nil {
			row, ok, err := r.hotHistory.ReadStateTxRange(blockNum)
			if err != nil || !ok || row.EndTxNum < row.BeginTxNum {
				return nil, false, err
			}
			return row, true, nil
		}
		if r.db == nil {
			return nil, false, nil
		}
		row, ok, err := rawdb.ReadStateTxRange(r.db, blockNum)
		if err != nil || !ok || row.EndTxNum < row.BeginTxNum {
			return nil, false, err
		}
		return row, true, nil
	}
	if cov, ok := r.coldHistory.(StateDomainChangeColdCoverage); ok && targetTxNum != ^uint64(0) {
		coveredThrough, covered, err := cov.CoveredStateDomainChangeTxRange(targetTxNum+1, headTxNum)
		if err != nil {
			return 0, 0, 0, false, err
		}
		if covered {
			if coveredThrough >= headTxNum {
				return 0, 0, 0, false, nil
			}
			firstProbe := fromBlock
			if hasHotBounds && firstProbe < hbFrom {
				firstProbe = hbFrom
			}
			firstRow, hasFirst, err := readHotTxRange(firstProbe)
			if err != nil {
				return 0, 0, 0, false, err
			}
			if hasFirst && firstRow.EndTxNum <= coveredThrough {
				lo, hi := firstProbe, toBlock
				for lo < hi {
					mid := hi - (hi-lo)/2
					row, ok, err := readHotTxRange(mid)
					if err != nil {
						return 0, 0, 0, false, err
					}
					if ok && row.EndTxNum <= coveredThrough {
						lo = mid
					} else {
						hi = mid - 1
					}
				}
				fromBlock = lo
			}
		}
	}
	if fromBlock >= toBlock {
		return 0, 0, 0, false, nil
	}
	if nextRow, ok, err := readHotTxRange(fromBlock + 1); err != nil {
		return 0, 0, 0, false, err
	} else if ok && nextRow.BeginTxNum > 0 {
		hotMinTx = nextRow.BeginTxNum
	} else if fromBlock == r.hotHistoryFromBlock {
		hotMinTx = r.hotHistoryMinTx()
	}
	return fromBlock, toBlock, hotMinTx, true, nil
}

// AccountAt returns the account at addr at the end of blockNum.
func (r *PersistentHistoryReader) AccountAt(addr tcommon.Address, blockNum uint64) (*types.Account, error) {
	entry, err := r.accountAndCode(addr, blockNum)
	if err != nil {
		return nil, err
	}
	return entry.account.Copy(), nil
}

// AccountAtDomains returns the core account at addr at the end of blockNum,
// materializing only the requested split aux domains (instead of all 14).
// This avoids unrelated prefix scans for narrow queries such as reward,
// unfreeze-slot, and delegation-capacity lookups.
//
// Cache invariant: if a full AccountAt entry already exists in r.cache under
// cacheKindAccount, return a copy of that superset; NEVER write a partial
// AccountAtDomains result into cacheKindAccount so a subsequent full AccountAt
// on the same reader cannot observe stripped domains.
func (r *PersistentHistoryReader) AccountAtDomains(addr tcommon.Address, blockNum uint64, domains ...kvdomains.KVDomain) (*types.Account, error) {
	if r == nil {
		return nil, nil
	}
	if err := r.contextError(); err != nil {
		return nil, err
	}
	cacheKey := reqCacheKey{kind: cacheKindAccount, addr: addr, blockNum: blockNum}
	if v, ok := r.cache[cacheKey]; ok {
		acc := v.(accountCacheEntry).account
		if acc == nil {
			return nil, nil
		}
		return acc.Copy(), nil
	}
	if blockNum >= r.headNum {
		if r.live != nil {
			entry, err := r.readAccountAndCodeLive(addr)
			if err != nil {
				return nil, err
			}
			return entry.account, nil
		}
		latest, err := r.latestAtHead()
		if err != nil {
			return nil, err
		}
		envelope, ok, err := readFlatAccountLatestEnvelopeWithReader(latest, addr)
		if err != nil {
			return nil, fmt.Errorf("read live account latest %s: %w", addr.Hex(), err)
		}
		if !ok {
			return nil, nil
		}
		acc, err := types.UnmarshalAccountStorageCoreV4(envelope.AccountProto, addr)
		if err != nil {
			return nil, fmt.Errorf("decode live account proto %s: %w", addr.Hex(), err)
		}
		if err := r.materializeHeadAccountAuxFromLatest(latest, acc.Proto(), addr, envelope.AccountKVGeneration, domains); err != nil {
			return nil, err
		}
		return acc, nil
	}
	ok, err := r.stateDomainHistoryAvailable()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrStateDomainHistoryUnavailable
	}
	data, exists, err := r.readStateAccountLatestAsOf(addr, blockNum, r.headNum)
	if err != nil || !exists {
		return nil, err
	}
	envelope, err := DecodeStateAccountV3(data)
	if err != nil {
		return nil, err
	}
	acc, err := types.UnmarshalAccountStorageCoreV4(envelope.AccountProto, addr)
	if err != nil {
		return nil, err
	}
	if err := r.materializeHistoricalAccountAuxDomains(acc.Proto(), addr, envelope.AccountKVGeneration, blockNum, domains); err != nil {
		return nil, err
	}
	return acc, nil
}

// BalanceAt resolves only the account core needed by eth_getBalance. A full
// AccountAt reconstruction also materializes permissions, votes, frozen rows,
// and resource maps; doing that work for a scalar balance query turns a point
// history seek into an unrelated account-prefix reconstruction.
func (r *PersistentHistoryReader) BalanceAt(addr tcommon.Address, blockNum uint64) (int64, error) {
	if r == nil {
		return 0, nil
	}
	if err := r.contextError(); err != nil {
		return 0, err
	}
	var envelope *StateAccountV3
	if blockNum >= r.headNum {
		if r.live != nil {
			var balance int64
			if scalar, ok := r.live.(interface{ GetBalance(tcommon.Address) int64 }); ok {
				balance = scalar.GetBalance(addr)
			} else if account := r.live.GetAccount(addr); account != nil {
				balance = account.Balance()
			}
			if source, ok := r.live.(interface{ Error() error }); ok {
				if err := source.Error(); err != nil {
					return 0, err
				}
			}
			return balance, nil
		}
		latest, err := r.latestAtHead()
		if err != nil {
			return 0, err
		}
		var exists bool
		envelope, exists, err = decodeHotAccountEnvelope(latest, addr)
		if err != nil || !exists {
			return 0, err
		}
	} else {
		available, err := r.stateDomainHistoryAvailable()
		if err != nil {
			return 0, err
		}
		if !available {
			return 0, ErrStateDomainHistoryUnavailable
		}
		data, exists, err := r.readStateAccountLatestAsOf(addr, blockNum, r.headNum)
		if err != nil || !exists {
			return 0, err
		}
		envelope, err = DecodeStateAccountV3(data)
		if err != nil {
			return 0, err
		}
	}
	account, err := types.UnmarshalAccountStorageCoreV4(envelope.AccountProto, addr)
	if err != nil {
		return 0, err
	}
	return account.Balance(), nil
}

// CodeAt returns the contract bytecode at addr at the end of blockNum. A code
// lookup only needs the compact account envelope's CodeHash; unlike AccountAt,
// it must not materialize permissions, votes, frozen balances, or other split
// account domains.
func (r *PersistentHistoryReader) CodeAt(addr tcommon.Address, blockNum uint64) ([]byte, error) {
	key := reqCacheKey{kind: cacheKindCode, addr: addr, blockNum: blockNum}
	if v, ok := r.cache[key]; ok {
		return bytes.Clone(v.([]byte)), nil
	}
	// AccountAt still resolves code alongside the account, so preserve the
	// zero-work AccountAt -> CodeAt cache hit without forcing the reverse order
	// to build a full account.
	accountKey := reqCacheKey{kind: cacheKindAccount, addr: addr, blockNum: blockNum}
	if v, ok := r.cache[accountKey]; ok {
		code := v.(accountCacheEntry).code
		r.cache[key] = code
		return bytes.Clone(code), nil
	}
	if blockNum >= r.headNum {
		code, err := r.readCodeLive(addr)
		if err != nil {
			return nil, err
		}
		r.cache[key] = code
		return bytes.Clone(code), nil
	}
	code, ok, err := r.codeFromStateDomain(addr, blockNum)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrStateDomainHistoryUnavailable
	}
	r.cache[key] = code
	return bytes.Clone(code), nil
}

// StorageAt returns the storage slot value at (addr, slot) at the end of
// blockNum.
func (r *PersistentHistoryReader) StorageAt(addr tcommon.Address, slot tcommon.Hash, blockNum uint64) (tcommon.Hash, error) {
	key := reqCacheKey{kind: cacheKindStorage, addr: addr, slot: slot, blockNum: blockNum}
	if v, ok := r.cache[key]; ok {
		return v.(tcommon.Hash), nil
	}

	// At or past head: nothing to roll back, return the live value.
	if blockNum >= r.headNum {
		h, err := r.readStorageLive(addr, slot)
		if err != nil {
			return tcommon.Hash{}, err
		}
		r.cache[key] = h
		return h, nil
	}

	if h, ok, err := r.storageFromStateDomain(addr, slot, blockNum); err != nil {
		return tcommon.Hash{}, err
	} else if ok {
		r.cache[key] = h
		return h, nil
	}
	return tcommon.Hash{}, ErrStateDomainHistoryUnavailable
}

// A generation row survives DeleteAccount. Only the account envelope proves
// liveness and selects the generation until the next recreation. System rows
// can exist independently of an account envelope.
func liveKVGeneration(latest hotStateLatestReader, owner tcommon.Address) (uint64, bool, error) {
	if owner == tcommon.SystemAccountAddress {
		gen, _, err := latest.KVGeneration(owner)
		return gen, err == nil, err
	}
	env, exists, err := decodeHotAccountEnvelope(latest, owner)
	if err != nil || !exists {
		return 0, false, err
	}
	return env.AccountKVGeneration, true, nil
}

func (r *PersistentHistoryReader) liveKVGenerationAtTxNum(owner tcommon.Address, target, head uint64) (uint64, bool, error) {
	if owner == tcommon.SystemAccountAddress {
		gen, err := r.accountKVGenerationAsOfTxNum(owner, target, head)
		return gen, err == nil, err
	}
	data, exists, err := r.readStateAccountLatestAsOfTxNum(owner, target, head)
	if err != nil || !exists {
		return 0, false, err
	}
	env, err := DecodeStateAccountV3(data)
	if err != nil {
		return 0, false, err
	}
	return env.AccountKVGeneration, true, nil
}

// AccountKVAt returns an account-owned domain value at the end of blockNum.
// It is the generic-KV companion to AccountAt/StorageAt for callers that need a
// rooted system-domain value, such as historical DynamicProperties reads.
func (r *PersistentHistoryReader) AccountKVAt(owner tcommon.Address, domain kvdomains.KVDomain, key []byte, blockNum uint64) ([]byte, bool, error) {
	if r == nil {
		return nil, false, nil
	}
	if !kvdomains.IsRegistered(domain) {
		return nil, false, fmt.Errorf("history account kv: unregistered domain %#04x", uint16(domain))
	}
	if blockNum >= r.headNum {
		latest, err := r.latestAtHead()
		if err != nil {
			return nil, false, err
		}
		generation, live, err := liveKVGeneration(latest, owner)
		if err != nil || !live {
			return nil, false, err
		}
		return latest.KVLatest(owner, generation, domain, key)
	}
	ok, err := r.stateDomainHistoryAvailable()
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, ErrStateDomainHistoryUnavailable
	}
	return r.readStateAccountKVAsOf(owner, domain, key, blockNum, r.headNum)
}

const historyKVBatchChunkSize = 512

// AccountKVBatchAt resolves many logical keys within one (owner, domain) at the
// end of blockNum, sharing immutable cold segment/accessor opens and hot tail
// passes across the batch. Map presence distinguishes an existing (possibly
// empty) value from an absent key, matching AccountKVAt's (value, ok, err).
func (r *PersistentHistoryReader) AccountKVBatchAt(owner tcommon.Address, domain kvdomains.KVDomain, keys [][]byte, blockNum uint64) (map[string][]byte, error) {
	if r == nil || (len(keys) == 0 && blockNum >= r.headNum) {
		return map[string][]byte{}, nil
	}
	if err := r.contextError(); err != nil {
		return nil, err
	}
	if !kvdomains.IsRegistered(domain) {
		return nil, fmt.Errorf("history account kv: unregistered domain %#04x", uint16(domain))
	}
	if blockNum >= r.headNum {
		latest, err := r.latestAtHead()
		if err != nil {
			return nil, err
		}
		generation, live, err := liveKVGeneration(latest, owner)
		if err != nil {
			return nil, err
		}
		if !live {
			return map[string][]byte{}, nil
		}
		out := make(map[string][]byte, len(keys))
		for _, key := range keys {
			if err := r.contextError(); err != nil {
				return nil, err
			}
			val, ok, err := latest.KVLatest(owner, generation, domain, key)
			if err != nil {
				return nil, err
			}
			if ok {
				out[string(key)] = append([]byte(nil), val...)
			}
		}
		return out, nil
	}
	ok, err := r.stateDomainHistoryAvailable()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrStateDomainHistoryUnavailable
	}
	if len(keys) == 0 {
		return map[string][]byte{}, nil
	}
	target, err := r.stateTxNumAtBlockEnd(blockNum)
	if err != nil {
		return nil, err
	}
	head, err := r.stateTxNumAtBlockEnd(r.headNum)
	if err != nil {
		return nil, err
	}
	gen, live, err := r.liveKVGenerationAtTxNum(owner, target, head)
	if err != nil {
		return nil, err
	}
	if !live {
		return map[string][]byte{}, nil
	}
	return r.readStateKVBatchAsOfTxNum(owner, gen, domain, keys, blockNum, r.headNum, target, head)
}

// PrefetchAccountKVAt speculatively batch-warms first-change entries for many
// logical keys in one (owner, domain) at blockNum in bounded chunks. It is
// advisory: context cancellation propagates immediately, while non-cancellation
// errors fall back to ordinary demand reads.
func (r *PersistentHistoryReader) PrefetchAccountKVAt(owner tcommon.Address, domain kvdomains.KVDomain, keys [][]byte, blockNum uint64) error {
	if err := r.contextError(); err != nil {
		return err
	}
	if r == nil || len(keys) == 0 || !r.firstMemoPinned || !r.hotHistoryBounded || blockNum >= r.headNum {
		return nil
	}
	if !kvdomains.IsRegistered(domain) {
		return nil
	}
	if _, ok := r.coldHistory.(stateDomainChangeColdMixedHistory); !ok {
		return nil
	}
	target, err := r.stateTxNumAtBlockEnd(blockNum)
	if err != nil {
		return r.contextError()
	}
	head, err := r.stateTxNumAtBlockEnd(r.headNum)
	if err != nil {
		return r.contextError()
	}
	if !r.coldHistoryOverlapsRange(target, head) {
		return nil
	}
	gen, live, err := r.liveKVGenerationAtTxNum(owner, target, head)
	if err != nil || !live {
		return r.contextError()
	}
	for start := 0; start < len(keys); start += historyKVBatchChunkSize {
		if err := r.contextError(); err != nil {
			return err
		}
		end := min(len(keys), start+historyKVBatchChunkSize)
		chunk := keys[start:end]
		queries := make([]snapshots.StateHistoryQuery, len(chunk))
		for i, k := range chunk {
			queries[i] = snapshots.StateHistoryQuery{
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Generation: gen,
				Domain:     domain,
				Key:        k,
			}
		}
		if err := r.prefetchFirstWithLimit(target, head, queries, len(queries)); err != nil {
			return r.contextError()
		}
	}
	return r.contextError()
}

func (r *PersistentHistoryReader) coldHistoryOverlapsRange(target, head uint64) bool {
	if r == nil || r.coldHistory == nil || target >= head {
		return false
	}
	view, ok := r.coldHistory.(interface{ Manifest() *snapshots.Manifest })
	if !ok {
		return true
	}
	manifest := view.Manifest()
	if manifest == nil {
		return false
	}
	for _, ref := range manifest.Segments {
		if ref.Dataset == snapshots.SegmentDatasetStateDomainChange && ref.Kind == snapshots.SegmentHistory && ref.ToTxNum > target && ref.FromTxNum <= head {
			return true
		}
	}
	return false
}

// ProposalsBatchAt reconstructs rooted proposals for ids in chunks of 512 via
// AccountKVBatchAt, stopping early once maxCollect (>0) live proposals have
// been decoded. On a decode error, it returns the failing proposal ID alongside
// the error so callers can preserve exact per-ID error formatting.
func (r *PersistentHistoryReader) ProposalsBatchAt(ids []int64, maxCollect int, blockNum uint64) ([]*rawdb.Proposal, int64, error) {
	if err := r.contextError(); err != nil {
		return nil, 0, err
	}
	capHint := len(ids)
	if maxCollect > 0 && maxCollect < capHint {
		capHint = maxCollect
	}
	out := make([]*rawdb.Proposal, 0, capHint)
	for start := 0; start < len(ids); start += historyKVBatchChunkSize {
		if err := r.contextError(); err != nil {
			return nil, 0, err
		}
		end := min(len(ids), start+historyKVBatchChunkSize)
		chunk := ids[start:end]
		keys := make([][]byte, len(chunk))
		for i, id := range chunk {
			keys[i] = proposalStoreKey(id)
		}
		vals, err := r.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemProposal, keys, blockNum)
		if err != nil {
			return nil, chunk[0], err
		}
		for i, id := range chunk {
			raw, ok := vals[string(keys[i])]
			if !ok || len(raw) == 0 {
				continue
			}
			p := &rawdb.Proposal{}
			if err := json.Unmarshal(raw, p); err != nil {
				return nil, id, fmt.Errorf("decode proposal %d: %w", id, err)
			}
			out = append(out, p)
			if maxCollect > 0 && len(out) >= maxCollect {
				return out, 0, nil
			}
		}
	}
	return out, 0, nil
}

// MarketOrdersAt reconstructs rooted MarketOrders for orderIDs in bounded
// batches. On error, it returns the failing orderID so callers can preserve
// exact error context.
func (r *PersistentHistoryReader) MarketOrdersAt(orderIDs [][]byte, blockNum uint64) ([]*corepb.MarketOrder, []byte, error) {
	if err := r.contextError(); err != nil {
		return nil, nil, err
	}
	var orders []*corepb.MarketOrder
	for start := 0; start < len(orderIDs); start += historyKVBatchChunkSize {
		if err := r.contextError(); err != nil {
			return nil, nil, err
		}
		end := min(len(orderIDs), start+historyKVBatchChunkSize)
		chunk := orderIDs[start:end]
		keys := make([][]byte, len(chunk))
		for i, id := range chunk {
			keys[i] = marketOrderKVKey(id)
		}
		vals, err := r.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemMarket, keys, blockNum)
		if err != nil {
			return nil, chunk[0], err
		}
		for i, id := range chunk {
			raw, ok := vals[string(keys[i])]
			if !ok {
				continue
			}
			if len(raw) == 0 {
				return nil, id, fmt.Errorf("decode market order at block %d: empty value", blockNum)
			}
			order, err := decodeMarketOrder(raw)
			if err != nil {
				return nil, id, fmt.Errorf("decode market order at block %d: %w", blockNum, err)
			}
			if order != nil {
				orders = append(orders, order)
			}
		}
	}
	return orders, nil, nil
}

// PrefetchMarketOrderListByPairAt batch-warms all price-level order books and
// their head orders for (sellTokenID, buyTokenID) at blockNum so subsequent
// authoritative linked-list traversal hits pre-populated state without altering
// decode or missing-row error precedence.
func (r *PersistentHistoryReader) PrefetchMarketOrderListByPairAt(sellTokenID, buyTokenID []byte, prices []*corepb.MarketPrice, blockNum uint64) error {
	if err := r.contextError(); err != nil {
		return err
	}
	if r == nil || len(prices) == 0 || blockNum >= r.headNum {
		return nil
	}
	bookKeys := make([][]byte, 0, len(prices))
	for _, price := range prices {
		if price == nil {
			continue
		}
		pk := rawdb.PriceKey(price.GetSellTokenQuantity(), price.GetBuyTokenQuantity())
		bookKeys = append(bookKeys, marketOrderBookKVKey(sellTokenID, buyTokenID, pk))
	}
	if len(bookKeys) == 0 {
		return nil
	}
	var headOrderKeys [][]byte
	for start := 0; start < len(bookKeys); start += historyKVBatchChunkSize {
		if err := r.contextError(); err != nil {
			return err
		}
		end := min(len(bookKeys), start+historyKVBatchChunkSize)
		chunk := bookKeys[start:end]
		vals, err := r.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemMarket, chunk, blockNum)
		if err != nil {
			return r.contextError()
		}
		for _, k := range chunk {
			raw, ok := vals[string(k)]
			if !ok || len(raw) == 0 {
				continue
			}
			book, err := decodeMarketOrderBook(raw)
			if err != nil || book == nil || len(book.GetHead()) == 0 {
				continue
			}
			headOrderKeys = append(headOrderKeys, marketOrderKVKey(book.GetHead()))
		}
	}
	if len(headOrderKeys) > 0 {
		if err := r.PrefetchAccountKVAt(tcommon.SystemAccountAddress, kvdomains.SystemMarket, headOrderKeys, blockNum); err != nil {
			return err
		}
	}
	return r.contextError()
}

// PrefetchSingleTxAtTxNum speculatively batch-warms the deterministic account,
// contract metadata/runtime-state, resource/permission, delegation, reward, and
// fork-vote lookups for block's transaction at txIndex as of intra-block
// targetTxNum. Strictly advisory: context cancellation propagates, while other
// errors fall back to ordinary demand reads.
func (r *PersistentHistoryReader) PrefetchSingleTxAtTxNum(parentBlock, targetTxNum uint64, block *types.Block, txIndex int, versions []int32) error {
	if err := r.contextError(); err != nil {
		return err
	}
	if r == nil || block == nil || !r.firstMemoPinned || !r.hotHistoryBounded || parentBlock >= r.headNum {
		return nil
	}
	txs := block.Transactions()
	if txIndex < 0 || txIndex >= len(txs) {
		return nil
	}
	if _, ok := r.coldHistory.(stateDomainChangeColdMixedHistory); !ok {
		return nil
	}
	head, err := r.stateTxNumAtBlockEnd(r.headNum)
	if err != nil {
		return r.contextError()
	}
	if targetTxNum >= head {
		return nil
	}
	singleTx := txs[txIndex : txIndex+1]
	plan := stateReadAheadTargetsForTxs(block.WitnessAddress(), singleTx)
	targets, delegations, rewardOwners := plan.targets, plan.delegations, plan.rewardOwners

	accounts := make([]tcommon.Address, 0, len(targets)+1)
	seenAccounts := make(map[tcommon.Address]struct{}, len(targets)+1)
	addAccount := func(addr tcommon.Address) {
		if addr == (tcommon.Address{}) {
			return
		}
		if _, dup := seenAccounts[addr]; dup {
			return
		}
		seenAccounts[addr] = struct{}{}
		accounts = append(accounts, addr)
	}
	addAccount(tcommon.SystemAccountAddress)
	for _, t := range targets {
		addAccount(t.address)
	}
	rawdb.PlanStateHistoryQueryTailOwners(r.db, accounts)
	if !r.coldHistoryOverlapsRange(targetTxNum, head) {
		return nil
	}

	acctQueries := make([]snapshots.StateHistoryQuery, 0, len(accounts))
	for _, owner := range accounts {
		acctQueries = append(acctQueries, snapshots.StateHistoryQuery{
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      owner,
		})
	}
	if err := r.prefetchFirstWithLimit(targetTxNum, head, acctQueries, maxBlockTracePrefetchQueries); err != nil {
		return r.contextError()
	}

	kvQueries := make([]snapshots.StateHistoryQuery, 0, min(maxBlockTracePrefetchQueries, len(targets)*3+len(delegations)*6+len(versions)+4))
	addKV := func(owner tcommon.Address, gen uint64, domain kvdomains.KVDomain, key []byte) {
		if len(kvQueries) >= maxBlockTracePrefetchQueries {
			return
		}
		kvQueries = append(kvQueries, snapshots.StateHistoryQuery{
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      owner,
			Generation: gen,
			Domain:     domain,
			Key:        key,
		})
	}

	if sysRaw, sysExists, err := r.readStateAccountLatestAsOfTxNum(tcommon.SystemAccountAddress, targetTxNum, head); err == nil && sysExists {
		if sysEnv, err := DecodeStateAccountV3(sysRaw); err == nil {
			sysGen := sysEnv.AccountKVGeneration
			for _, version := range versions {
				addKV(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemForkVote, rawdb.ForkStatsStateKey(version))
			}
			if len(delegations) > 0 {
				seenPairs := make(map[[tcommon.AddressLength * 2]byte]struct{}, len(delegations))
				seenLegacy := make(map[tcommon.Address]struct{}, len(delegations)*2)
				for _, d := range delegations {
					var pair [tcommon.AddressLength * 2]byte
					copy(pair[:tcommon.AddressLength], d.owner[:])
					copy(pair[tcommon.AddressLength:], d.receiver[:])
					if _, dup := seenPairs[pair]; !dup {
						seenPairs[pair] = struct{}{}
						addKV(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DelegatedResourceV2StateKey(d.owner, d.receiver, false))
						addKV(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DelegatedResourceV2StateKey(d.owner, d.receiver, true))
						addKV(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DrAccountIndexStateKey(rawdb.DrAccIdxV2From, d.owner[:], d.receiver[:]))
						addKV(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DrAccountIndexStateKey(rawdb.DrAccIdxV2To, d.receiver[:], d.owner[:]))
					}
					if _, dup := seenLegacy[d.owner]; !dup {
						seenLegacy[d.owner] = struct{}{}
						addKV(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DrAccountIndexLegacyStateKey(d.owner[:]))
					}
					if _, dup := seenLegacy[d.receiver]; !dup {
						seenLegacy[d.receiver] = struct{}{}
						addKV(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DrAccountIndexLegacyStateKey(d.receiver[:]))
					}
				}
			}
			if len(rewardOwners) > 0 {
				seenReward := make(map[tcommon.Address]struct{}, len(rewardOwners))
				for _, ro := range rewardOwners {
					if _, dup := seenReward[ro.owner]; dup {
						continue
					}
					seenReward[ro.owner] = struct{}{}
					addKV(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemReward, rawdb.BeginCycleStateKey(ro.owner[:]))
					addKV(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemReward, rawdb.EndCycleStateKey(ro.owner[:]))
				}
			}
		}
	}

	var permUpdateOwners map[tcommon.Address]struct{}
	if tx := singleTx[0]; tx != nil {
		if raw := tx.Proto().GetRawData(); raw != nil && len(raw.GetContract()) > 0 {
			c := raw.GetContract()[0]
			if c.GetType() == corepb.Transaction_Contract_AccountPermissionUpdateContract {
				var msg contractpb.AccountPermissionUpdateContract
				if err := proto.Unmarshal(c.GetParameter().GetValue(), &msg); err == nil && len(msg.GetOwnerAddress()) == tcommon.AddressLength {
					permUpdateOwners = map[tcommon.Address]struct{}{
						tcommon.BytesToAddress(msg.GetOwnerAddress()): {},
					}
				}
			}
		}
	}

	latest, _ := r.latestAtHead()
	for _, t := range targets {
		if len(kvQueries) >= maxBlockTracePrefetchQueries {
			break
		}
		if t.address == tcommon.SystemAccountAddress {
			continue
		}
		raw, exists, err := r.readStateAccountLatestAsOfTxNum(t.address, targetTxNum, head)
		if err != nil || !exists {
			continue
		}
		env, err := DecodeStateAccountV3(raw)
		if err != nil {
			continue
		}
		gen := env.AccountKVGeneration
		if t.contract {
			skipMeta := false
			if latest != nil {
				if headGen, _, genErr := latest.KVGeneration(t.address); genErr == nil && headGen == gen {
					if _, headMetaOK, metaErr := latest.KVLatest(t.address, gen, kvdomains.ContractMetadata, contractMetaKVKey); metaErr == nil && !headMetaOK {
						skipMeta = true
					}
				}
			}
			if !skipMeta {
				addKV(t.address, gen, kvdomains.ContractMetadata, contractMetaKVKey)
			}
			skipRuntimeState := false
			if _, _, handled, fastErr := r.tryContractRuntimeStateFastPath(t.address, gen, parentBlock, r.headNum, targetTxNum, head); fastErr == nil && handled {
				skipRuntimeState = true
			}
			if !skipRuntimeState {
				addKV(t.address, gen, kvdomains.ContractRuntimeState, contractStateKVKey)
			}
		}
		if t.owner || t.delegationReceiver {
			addKV(t.address, gen, kvdomains.AccountResourceAux, accountResourceKey)
			if t.needsBandwidthV2 {
				addKV(t.address, gen, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_BANDWIDTH))
			}
			if t.needsEnergyV2 {
				addKV(t.address, gen, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_ENERGY))
			}
		}
		if _, needsPerm := permUpdateOwners[t.address]; needsPerm {
			t.forEachPermission(func(perm int32) {
				switch perm {
				case 0:
					addKV(t.address, gen, kvdomains.AccountPermissionAux, accountOwnerPermissionKey)
				case 1:
					addKV(t.address, gen, kvdomains.AccountPermissionAux, accountWitnessPermissionKey)
				default:
					if perm >= 2 {
						addKV(t.address, gen, kvdomains.AccountPermissionAux, accountActivePermissionKey(perm))
					}
				}
			})
		}
	}

	if len(kvQueries) > 0 {
		if err := r.prefetchFirstWithLimit(targetTxNum, head, kvQueries, maxBlockTracePrefetchQueries); err != nil {
			return r.contextError()
		}
	}
	return r.contextError()
}

func (r *PersistentHistoryReader) StateTxRangeForBlock(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	return r.stateTxRangeForBlock(blockNum)
}

func (r *PersistentHistoryReader) AccountKVPrefixAtTxNum(owner tcommon.Address, domain kvdomains.KVDomain, prefix []byte, targetTxNum uint64, fn func(key, value []byte) (bool, error)) error {
	if r == nil {
		return nil
	}
	if !kvdomains.IsRegistered(domain) {
		return fmt.Errorf("history account kv: unregistered domain %#04x", uint16(domain))
	}
	headTxNum, err := r.stateTxNumAtBlockEnd(r.headNum)
	if err != nil {
		return err
	}
	if targetTxNum >= headTxNum {
		latest, err := r.latestAtHead()
		if err != nil {
			return err
		}
		generation, live, err := liveKVGeneration(latest, owner)
		if err != nil || !live {
			return err
		}
		return r.readStateKVLatestPrefixWithReader(latest, owner, generation, domain, prefix, fn)
	}
	ok, err := r.stateDomainHistoryAvailable()
	if err != nil {
		return err
	}
	if !ok {
		return ErrStateDomainHistoryUnavailable
	}
	return r.readStateAccountKVPrefixAsOfTxNum(owner, domain, prefix, targetTxNum, headTxNum, fn)
}

func (r *PersistentHistoryReader) KVLatestPrefixAtTxNum(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, targetTxNum uint64, fn func(key, value []byte) (bool, error)) error {
	if r == nil {
		return nil
	}
	if !kvdomains.IsRegistered(domain) {
		return fmt.Errorf("history account kv: unregistered domain %#04x", uint16(domain))
	}
	headTxNum, err := r.stateTxNumAtBlockEnd(r.headNum)
	if err != nil {
		return err
	}
	if targetTxNum >= headTxNum {
		latest, err := r.latestAtHead()
		if err != nil {
			return err
		}
		return r.readStateKVLatestPrefixWithReader(latest, owner, generation, domain, prefix, fn)
	}
	ok, err := r.stateDomainHistoryAvailable()
	if err != nil {
		return err
	}
	if !ok {
		return ErrStateDomainHistoryUnavailable
	}
	return r.readStateKVPrefixAsOfTxNum(owner, generation, domain, prefix, targetTxNum, headTxNum, fn)
}

func (r *PersistentHistoryReader) AccountKVPrefixAt(owner tcommon.Address, domain kvdomains.KVDomain, prefix []byte, blockNum uint64, fn func(key, value []byte) (bool, error)) error {
	if r == nil {
		return nil
	}
	if !kvdomains.IsRegistered(domain) {
		return fmt.Errorf("history account kv: unregistered domain %#04x", uint16(domain))
	}
	if blockNum >= r.headNum {
		latest, err := r.latestAtHead()
		if err != nil {
			return err
		}
		generation, live, err := liveKVGeneration(latest, owner)
		if err != nil || !live {
			return err
		}
		return r.readStateKVLatestPrefixWithReader(latest, owner, generation, domain, prefix, fn)
	}
	ok, err := r.stateDomainHistoryAvailable()
	if err != nil {
		return err
	}
	if !ok {
		return ErrStateDomainHistoryUnavailable
	}
	return r.readStateAccountKVPrefixAsOf(owner, domain, prefix, blockNum, r.headNum, fn)
}

func (r *PersistentHistoryReader) KVLatestPrefixAt(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, blockNum uint64, fn func(key, value []byte) (bool, error)) error {
	if r == nil {
		return nil
	}
	if !kvdomains.IsRegistered(domain) {
		return fmt.Errorf("history account kv: unregistered domain %#04x", uint16(domain))
	}
	if blockNum >= r.headNum {
		latest, err := r.latestAtHead()
		if err != nil {
			return err
		}
		return r.readStateKVLatestPrefixWithReader(latest, owner, generation, domain, prefix, fn)
	}
	ok, err := r.stateDomainHistoryAvailable()
	if err != nil {
		return err
	}
	if !ok {
		return ErrStateDomainHistoryUnavailable
	}
	return r.readStateKVPrefixAsOf(owner, generation, domain, prefix, blockNum, r.headNum, fn)
}

// accountAndCode walks the addr inverse index once and reconstructs both
// the account proto and the contract bytecode at end-of-blockNum. Account
// and code are returned together because slice-2 packs the pre-block code
// (when captured) into AccountDelta.CodePre, so a single walk fills both
// answers.
func (r *PersistentHistoryReader) accountAndCode(addr tcommon.Address, blockNum uint64) (accountCacheEntry, error) {
	cacheKey := reqCacheKey{kind: cacheKindAccount, addr: addr, blockNum: blockNum}
	if v, ok := r.cache[cacheKey]; ok {
		return v.(accountCacheEntry), nil
	}

	// At or past head: live read.
	if blockNum >= r.headNum {
		entry, err := r.readAccountAndCodeLive(addr)
		if err != nil {
			return accountCacheEntry{}, err
		}
		r.cache[cacheKey] = entry
		return entry, nil
	}

	if entry, ok, err := r.accountAndCodeFromStateDomain(addr, blockNum); err != nil {
		return accountCacheEntry{}, err
	} else if ok {
		r.cache[cacheKey] = entry
		return entry, nil
	}
	return accountCacheEntry{}, ErrStateDomainHistoryUnavailable
}

func (r *PersistentHistoryReader) accountAndCodeFromStateDomain(addr tcommon.Address, blockNum uint64) (accountCacheEntry, bool, error) {
	ok, err := r.stateDomainHistoryAvailable()
	if err != nil || !ok {
		return accountCacheEntry{}, false, err
	}
	data, ok, err := r.readStateAccountLatestAsOf(addr, blockNum, r.headNum)
	if err != nil {
		return accountCacheEntry{}, false, err
	}
	if !ok {
		return accountCacheEntry{}, true, nil
	}
	envelope, err := DecodeStateAccountV3(data)
	if err != nil {
		return accountCacheEntry{}, false, err
	}
	acc, err := types.UnmarshalAccountStorageCoreV4(envelope.AccountProto, addr)
	if err != nil {
		return accountCacheEntry{}, false, err
	}
	if err := r.materializeHistoricalAccountAux(acc.Proto(), addr, envelope.AccountKVGeneration, blockNum); err != nil {
		return accountCacheEntry{}, false, err
	}
	var code []byte
	if envelope.CodeHash != (tcommon.Hash{}) {
		code, err = r.readCodeByHashAtBlock(envelope.CodeHash, blockNum)
		if err != nil {
			return accountCacheEntry{}, false, err
		}
	}
	if len(code) == 0 {
		code = nil
	}
	return accountCacheEntry{account: acc, code: code}, true, nil
}

func (r *PersistentHistoryReader) codeFromStateDomain(addr tcommon.Address, blockNum uint64) ([]byte, bool, error) {
	ok, err := r.stateDomainHistoryAvailable()
	if err != nil || !ok {
		return nil, false, err
	}
	data, exists, err := r.readStateAccountLatestAsOf(addr, blockNum, r.headNum)
	if err != nil {
		return nil, false, err
	}
	if !exists {
		return nil, true, nil
	}
	envelope, err := DecodeStateAccountV3(data)
	if err != nil {
		return nil, false, err
	}
	if envelope.CodeHash == (tcommon.Hash{}) {
		return nil, true, nil
	}
	code, err := r.readCodeByHashAtBlock(envelope.CodeHash, blockNum)
	if err != nil {
		return nil, false, err
	}
	if len(code) == 0 {
		return nil, true, nil
	}
	return code, true, nil
}

func dpIntFlagEnabled(raw []byte) bool {
	return len(raw) == 8 && binary.BigEndian.Uint64(raw) != 0
}

func decodeDPInt64(raw []byte) (int64, bool) {
	if len(raw) != 8 {
		return 0, false
	}
	return int64(binary.BigEndian.Uint64(raw)), true
}

// storageOptimizationPossiblyEnabledAt reports whether TVM storage key
// optimization (params 99/102) could have produced OptimizedStorageRowKey rows
// by blockNum. On DP-initialized chains where neither flag is active at head,
// no 48-byte rows exist anywhere in history, avoiding a guaranteed-miss cold
// scan on every historical StorageAt call. Minimal fixtures without rooted DP
// keys fall back to checking both keys.
func (r *PersistentHistoryReader) storageOptimizationPossiblyEnabledAt(blockNum uint64) (bool, error) {
	if r == nil {
		return true, nil
	}
	if !r.headStorageOptKnown {
		latest, err := r.latestAtHead()
		if err != nil {
			return false, err
		}
		sysGen, _, err := latest.KVGeneration(tcommon.SystemAccountAddress)
		if err != nil {
			return false, err
		}
		_, hasChainDP, err := latest.KVLatest(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDynamicProperty, []byte("maintenance_time_interval"))
		if err != nil {
			return false, err
		}
		optStorage, _, err := latest.KVLatest(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDynamicProperty, []byte("allow_optimize_tvm_storage"))
		if err != nil {
			return false, err
		}
		optKey, _, err := latest.KVLatest(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDynamicProperty, []byte("allow_optimize_tvm_storage_key"))
		if err != nil {
			return false, err
		}
		r.headStorageOptHasChainDP = hasChainDP
		r.headOptStorageEnabled = dpIntFlagEnabled(optStorage)
		r.headOptKeyEnabled = dpIntFlagEnabled(optKey)
		r.headStorageOptEnabled = !hasChainDP || r.headOptStorageEnabled || r.headOptKeyEnabled
		r.headStorageOptKnown = true
	}
	if !r.headStorageOptEnabled {
		return false, nil
	}
	if blockNum >= r.headNum {
		return true, nil
	}
	cacheKey := reqCacheKey{kind: cacheKindStorageOpt, blockNum: blockNum}
	if v, ok := r.cache[cacheKey]; ok {
		return v.(bool), nil
	}
	if !r.headStorageOptHasChainDP {
		r.cache[cacheKey] = true
		return true, nil
	}
	// Resolve SystemAccountAddress generation and optimization flags via routed
	// readStateKVAsOf (firstStateDomainChangeByKey -> small-system-routing +
	// HistoryColdRangeCache) rather than unrouted IterateStateDomainChangesByKey.
	// Both proposal 99 (allow_optimize_tvm_storage) and proposal 102
	// (allow_optimize_tvm_storage_key) are one-way (0 -> 1) flags, so a flag
	// disabled at head could not have been active at blockNum.
	sysGenAtBlock, err := r.accountKVGenerationAsOf(tcommon.SystemAccountAddress, blockNum, r.headNum)
	if err != nil {
		return false, err
	}
	if r.headOptStorageEnabled {
		optStorage, _, err := r.readStateKVAsOf(tcommon.SystemAccountAddress, sysGenAtBlock, kvdomains.SystemDynamicProperty, []byte("allow_optimize_tvm_storage"), blockNum, r.headNum)
		if err != nil {
			return false, err
		}
		if dpIntFlagEnabled(optStorage) {
			r.cache[cacheKey] = true
			return true, nil
		}
	}
	if r.headOptKeyEnabled {
		optKey, _, err := r.readStateKVAsOf(tcommon.SystemAccountAddress, sysGenAtBlock, kvdomains.SystemDynamicProperty, []byte("allow_optimize_tvm_storage_key"), blockNum, r.headNum)
		if err != nil {
			return false, err
		}
		if dpIntFlagEnabled(optKey) {
			r.cache[cacheKey] = true
			return true, nil
		}
	}
	r.cache[cacheKey] = false
	return false, nil
}

func (r *PersistentHistoryReader) storageFromStateDomain(addr tcommon.Address, slot tcommon.Hash, blockNum uint64) (tcommon.Hash, bool, error) {
	ok, err := r.stateDomainHistoryAvailable()
	if err != nil || !ok {
		return tcommon.Hash{}, false, err
	}
	accountData, accountExists, err := r.readStateAccountLatestAsOf(addr, blockNum, r.headNum)
	if err != nil {
		return tcommon.Hash{}, false, err
	}
	if !accountExists {
		return tcommon.Hash{}, true, nil
	}
	envelope, err := DecodeStateAccountV3(accountData)
	if err != nil {
		return tcommon.Hash{}, false, err
	}
	generation := envelope.AccountKVGeneration
	account, err := types.UnmarshalAccountStorageCoreV4(envelope.AccountProto, addr)
	if err != nil {
		return tcommon.Hash{}, false, err
	}
	isContract := account != nil && account.Type() == corepb.AccountType_Contract

	ctxDesc := fmt.Sprintf("storage value at block %d", blockNum)
	layout, layoutExists, err := r.storageLayoutInfoAt(addr, generation, blockNum, isContract, ctxDesc)
	if err != nil {
		return tcommon.Hash{}, false, err
	}
	var (
		legacy   tcommon.Hash
		addrHash tcommon.Hash
	)
	if layoutExists {
		legacy = storageRowKeyWithLayout(slot, layout.prefix, layout.hashSlot)
		addrHash = layout.addrHash
	} else {
		addrHash = javaStorageAddressHash(addr, nil)
		var prefix [storageKeyPrefixBytes]byte
		copy(prefix[:], addrHash[:storageKeyPrefixBytes])
		legacy = storageRowKeyWithLayout(slot, prefix, false)
	}
	possible, err := r.storageOptimizationPossiblyEnabledAt(blockNum)
	if err != nil {
		return tcommon.Hash{}, false, err
	}
	if !possible {
		raw, _, err := r.readStateKVAsOf(addr, generation, kvdomains.ContractStorage, legacy[:], blockNum, r.headNum)
		if err != nil {
			return tcommon.Hash{}, false, err
		}
		value, err := decodeStorageValueHash(ctxDesc, raw)
		return value, err == nil, err
	}

	var optBuf [OptimizedStorageRowKeyLength]byte
	optKey := appendOptimizedStorageRowKeyWithAddrHash(optBuf[:0], addrHash, slot)
	vals, err := r.readStateKVBatchAsOf(addr, generation, kvdomains.ContractStorage, [][]byte{optKey, legacy[:]}, blockNum, r.headNum)
	if err != nil {
		return tcommon.Hash{}, false, err
	}
	if raw, found := vals[string(optKey)]; found {
		value, err := decodeStorageValueHash(ctxDesc, raw)
		return value, err == nil, err
	}
	raw := vals[string(legacy[:])]
	value, err := decodeStorageValueHash(ctxDesc, raw)
	return value, err == nil, err
}

type contractLayoutCacheEntry struct {
	generation uint64
	isContract bool
	info       contractStorageLayoutInfo
	exists     bool
}

// storageLayoutInfoAt resolves the immutable creation-time SmartContract fields
// (TrxHash -> addrHash/prefix, Version -> hashSlot/version) within a single
// AccountKVGeneration without materializing ABI. Since TrxHash and Version are
// immutable within a single AccountKVGeneration, an identical head generation
// with present head metadata avoids any historical ContractMetadata scan when
// the historical account was already AccountType_Contract.
func (r *PersistentHistoryReader) storageLayoutInfoAt(addr tcommon.Address, generation, blockNum uint64, isContract bool, ctxDesc string) (contractStorageLayoutInfo, bool, error) {
	cacheKey := reqCacheKey{kind: cacheKindContractLayout, addr: addr, blockNum: blockNum}
	if cached, ok := r.cache[cacheKey]; ok {
		entry := cached.(contractLayoutCacheEntry)
		if entry.generation == generation && entry.isContract == isContract {
			return entry.info, entry.exists, nil
		}
	}
	if isContract {
		if latest, err := r.latestAtHead(); err == nil && latest != nil {
			if headGen, _, genErr := latest.KVGeneration(addr); genErr == nil && headGen == generation {
				headMetaBytes, headMetaOK, metaErr := latest.KVLatest(addr, generation, kvdomains.ContractMetadata, contractMetaKVKey)
				if metaErr != nil {
					return contractStorageLayoutInfo{}, false, metaErr
				}
				if headMetaOK && len(headMetaBytes) == 0 {
					return contractStorageLayoutInfo{}, false, fmt.Errorf("decode contract metadata for storage key %s (%s): empty value", addr.Hex(), ctxDesc)
				}
				if headMetaOK {
					info, err := decodeContractStorageLayoutInfo(addr, headMetaBytes)
					if err == nil {
						r.cache[cacheKey] = contractLayoutCacheEntry{generation: generation, isContract: isContract, info: info, exists: true}
						return info, true, nil
					}
					if blockNum >= r.headNum {
						return contractStorageLayoutInfo{}, false, fmt.Errorf("decode contract metadata for storage key %s (%s): %w", addr.Hex(), ctxDesc, err)
					}
					stateHistoryLog.Warn("Head contract metadata decode failed; falling back to historical metadata",
						"contract", addr.Hex(),
						"generation", generation,
						"block", blockNum,
						"head", r.headNum,
						"err", err,
					)
				}
			}
		}
	}
	metaBytes, metaOK, err := r.readStateKVAsOf(addr, generation, kvdomains.ContractMetadata, contractMetaKVKey, blockNum, r.headNum)
	if err != nil {
		return contractStorageLayoutInfo{}, false, err
	}
	if !metaOK {
		r.cache[cacheKey] = contractLayoutCacheEntry{generation: generation, isContract: isContract, exists: false}
		return contractStorageLayoutInfo{}, false, nil
	}
	info, err := decodeContractStorageLayoutInfo(addr, metaBytes)
	if err != nil {
		return contractStorageLayoutInfo{}, false, fmt.Errorf("decode contract metadata for storage key %s (%s): %w", addr.Hex(), ctxDesc, err)
	}
	r.cache[cacheKey] = contractLayoutCacheEntry{generation: generation, isContract: isContract, info: info, exists: true}
	return info, true, nil
}

func (r *PersistentHistoryReader) storageLayoutInfoAtTxNum(addr tcommon.Address, generation, cycleBlockNum, targetTxNum uint64, isContract bool, ctxDesc string) (contractStorageLayoutInfo, bool, error) {
	var (
		headTxNum   uint64
		headTxReady bool
	)
	resolveHeadTxNum := func() (uint64, error) {
		if headTxReady {
			return headTxNum, nil
		}
		var err error
		headTxNum, err = r.stateTxNumAtBlockEnd(r.headNum)
		if err != nil {
			return 0, err
		}
		headTxReady = true
		return headTxNum, nil
	}
	if isContract {
		if latest, err := r.latestAtHead(); err == nil && latest != nil {
			if headGen, _, genErr := latest.KVGeneration(addr); genErr == nil && headGen == generation {
				headMetaBytes, headMetaOK, metaErr := latest.KVLatest(addr, generation, kvdomains.ContractMetadata, contractMetaKVKey)
				if metaErr != nil {
					return contractStorageLayoutInfo{}, false, metaErr
				}
				if headMetaOK && len(headMetaBytes) == 0 {
					return contractStorageLayoutInfo{}, false, fmt.Errorf("decode contract metadata for storage key %s (%s): empty value", addr.Hex(), ctxDesc)
				}
				if headMetaOK {
					info, err := decodeContractStorageLayoutInfo(addr, headMetaBytes)
					if err == nil {
						return info, true, nil
					}
					hTx, headTxErr := resolveHeadTxNum()
					if headTxErr != nil {
						return contractStorageLayoutInfo{}, false, headTxErr
					}
					if targetTxNum >= hTx {
						return contractStorageLayoutInfo{}, false, fmt.Errorf("decode contract metadata for storage key %s (%s): %w", addr.Hex(), ctxDesc, err)
					}
					stateHistoryLog.Warn("Head contract metadata decode failed; falling back to historical txNum metadata",
						"contract", addr.Hex(),
						"generation", generation,
						"txNum", targetTxNum,
						"headTxNum", hTx,
						"head", r.headNum,
						"err", err,
					)
				}
			}
		}
	}
	hTx, err := resolveHeadTxNum()
	if err != nil {
		return contractStorageLayoutInfo{}, false, err
	}
	metaBytes, metaOK, err := r.readStateKVAsOfTxNumWithBlock(addr, generation, kvdomains.ContractMetadata, contractMetaKVKey, cycleBlockNum, r.headNum, targetTxNum, hTx)
	if err != nil {
		return contractStorageLayoutInfo{}, false, err
	}
	if !metaOK {
		return contractStorageLayoutInfo{}, false, nil
	}
	info, err := decodeContractStorageLayoutInfo(addr, metaBytes)
	if err != nil {
		return contractStorageLayoutInfo{}, false, fmt.Errorf("decode contract metadata for storage key %s (%s): %w", addr.Hex(), ctxDesc, err)
	}
	return info, true, nil
}

func (r *PersistentHistoryReader) readStateAccountLatestAsOf(owner tcommon.Address, targetBlock, headBlock uint64) ([]byte, bool, error) {
	targetTxNum, err := r.stateTxNumAtBlockEnd(targetBlock)
	if err != nil {
		return nil, false, err
	}
	headTxNum, err := r.stateTxNumAtBlockEnd(headBlock)
	if err != nil {
		return nil, false, err
	}
	if r.coldHistory == nil && !r.hotHistoryBounded && r.hotHistory == nil && targetBlock < headBlock && targetTxNum < headTxNum {
		change, err := rawdb.ReadFirstStateDomainChangeByKeyBlockRangeContext(r.ctx, r.db, targetBlock, headBlock, targetTxNum, headTxNum, rawdb.StateFlatDomainAccountLatest, owner, 0, 0, nil)
		if err != nil {
			return nil, false, err
		}
		if change != nil {
			value, exists := previousStateDomainValue(change)
			return value, exists, nil
		}
		value, exists, err := r.latestAtTxNum(headTxNum).AccountLatest(owner)
		if err != nil {
			return nil, false, err
		}
		return append([]byte(nil), value...), exists, nil
	}
	return r.readStateAccountLatestAsOfTxNum(owner, targetTxNum, headTxNum)
}

func (r *PersistentHistoryReader) readStateAccountLatestAsOfTxNum(owner tcommon.Address, targetTxNum, headTxNum uint64) ([]byte, bool, error) {
	if r.coldHistory == nil && !r.hotHistoryBounded && r.hotHistory == nil {
		cfg, err := stateDomainHistoryConfig()
		if err != nil {
			return nil, false, err
		}
		if cfg.ReadHotAccountLatestAsOf == nil {
			return nil, false, ErrStateDomainHistoryUnavailable
		}
		return cfg.ReadHotAccountLatestAsOf(r.db, owner, targetTxNum, headTxNum)
	}
	if targetTxNum < headTxNum {
		change, err := r.firstStateDomainChangeByKey(targetTxNum, headTxNum, rawdb.StateFlatDomainAccountLatest, owner, 0, 0, nil)
		if err != nil {
			return nil, false, err
		}
		if change != nil {
			value, exists := previousStateDomainValue(change)
			return value, exists, nil
		}
	}
	value, exists, err := r.latestAtTxNum(headTxNum).AccountLatest(owner)
	if err != nil {
		return nil, false, err
	}
	return append([]byte(nil), value...), exists, nil
}

func (r *PersistentHistoryReader) readStateKVAsOf(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte, targetBlock, headBlock uint64) ([]byte, bool, error) {
	targetTxNum, err := r.stateTxNumAtBlockEnd(targetBlock)
	if err != nil {
		return nil, false, err
	}
	headTxNum, err := r.stateTxNumAtBlockEnd(headBlock)
	if err != nil {
		return nil, false, err
	}
	return r.readStateKVAsOfTxNumWithBlock(owner, generation, domain, key, targetBlock, headBlock, targetTxNum, headTxNum)
}

func (r *PersistentHistoryReader) readStateKVBatchAsOf(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, keys [][]byte, targetBlock, headBlock uint64) (map[string][]byte, error) {
	if err := r.contextError(); err != nil {
		return nil, err
	}
	target, err := r.stateTxNumAtBlockEnd(targetBlock)
	if err != nil {
		return nil, err
	}
	head, err := r.stateTxNumAtBlockEnd(headBlock)
	if err != nil {
		return nil, err
	}
	return r.readStateKVBatchAsOfTxNum(owner, generation, domain, keys, targetBlock, headBlock, target, head)
}

func (r *PersistentHistoryReader) readStateKVBatchAsOfTxNum(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, keys [][]byte, targetBlock, headBlock, target, head uint64) (map[string][]byte, error) {
	if err := r.contextError(); err != nil {
		return nil, err
	}
	if !r.firstMemoPinned || !r.hotHistoryBounded {
		return r.readStateKVBatchAsOfUncachedTxNum(owner, generation, domain, keys, targetBlock, headBlock, target, head)
	}
	out := make(map[string][]byte, len(keys))
	pending := make([][]byte, 0, len(keys))
	seenPending := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		keyStr := string(key)
		if _, dup := seenPending[keyStr]; dup {
			continue
		}
		q := snapshots.StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: generation, Domain: domain, Key: key}
		change, cached := r.memoFirst(target, head, q)
		if !cached {
			seenPending[keyStr] = struct{}{}
			pending = append(pending, key)
			continue
		}
		var value []byte
		var exists bool
		var err error
		if change != nil {
			value, exists = previousStateDomainValue(change)
		} else {
			value, exists, err = r.latestAtTxNum(head).KVLatest(owner, generation, domain, key)
			if err != nil {
				return nil, err
			}
		}
		if exists {
			out[keyStr] = append([]byte(nil), value...)
		}
	}
	if len(pending) > 0 {
		values, err := r.readStateKVBatchAsOfUncachedTxNum(owner, generation, domain, pending, targetBlock, headBlock, target, head)
		if err != nil {
			return nil, err
		}
		for key, value := range values {
			out[key] = value
		}
	}
	if err := r.contextError(); err != nil {
		return nil, err
	}
	return out, nil
}

func (r *PersistentHistoryReader) readStateKVBatchAsOfUncachedTxNum(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, keys [][]byte, targetBlock, headBlock, targetTxNum, headTxNum uint64) (map[string][]byte, error) {
	out := make(map[string][]byte, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	if err := r.contextError(); err != nil {
		return nil, err
	}
	// Direct/test readers do not carry the block bounds required by the staged
	// tail optimization. Preserve their established point-read behavior.
	if !r.hotHistoryBounded {
		for _, key := range keys {
			value, ok, err := r.readStateKVAsOfTxNumWithBlock(owner, generation, domain, key, targetBlock, headBlock, targetTxNum, headTxNum)
			if err != nil {
				return nil, err
			}
			if ok {
				out[string(key)] = value
			}
		}
		return out, nil
	}
	if domain == kvdomains.ContractRuntimeState && len(keys) == 1 && bytes.Equal(keys[0], contractStateKVKey) {
		value, ok, err := r.readStateKVAsOfTxNumWithBlock(owner, generation, domain, keys[0], targetBlock, headBlock, targetTxNum, headTxNum)
		if err != nil {
			return nil, err
		}
		if ok {
			out[string(keys[0])] = value
		}
		return out, nil
	}
	uniqueKeys := make([][]byte, 0, len(keys))
	wanted := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		keyString := string(key)
		if _, dup := wanted[keyString]; dup {
			continue
		}
		wanted[keyString] = struct{}{}
		uniqueKeys = append(uniqueKeys, key)
	}
	first := make(map[string]*rawdb.StateDomainChange, len(uniqueKeys))
	consider := func(change *rawdb.StateDomainChange) bool {
		if change == nil || change.TxNum <= targetTxNum || change.TxNum > headTxNum ||
			change.FlatDomain != rawdb.StateFlatDomainKVLatest || change.Owner != owner ||
			change.Generation != generation || change.Domain != domain {
			return false
		}
		keyString := string(change.Key)
		if _, ok := wanted[keyString]; !ok {
			return false
		}
		if current := first[keyString]; current == nil || stateDomainChangeLess(change, current) {
			first[keyString] = cloneHistoryDomainChange(change)
		}
		return true
	}
	// Query cold history first so keys already resolved strictly below the hot
	// frontier skip hot scanning altogether, and full cold coverage skips hot
	// history completely.
	if r.coldHistory != nil && targetTxNum != ^uint64(0) && targetTxNum < headTxNum {
		fromTxNum := targetTxNum + 1
		if batched, ok := r.coldHistory.(StateDomainChangeColdKeyBatchHistory); ok {
			coldFirst, err := batched.FirstStateDomainChangesByKeysContext(r.coldHistoryContext(), fromTxNum, headTxNum, rawdb.StateFlatDomainKVLatest, owner, generation, domain, uniqueKeys)
			if err != nil {
				return nil, err
			}
			for _, change := range coldFirst {
				if err := r.contextError(); err != nil {
					return nil, err
				}
				consider(change)
			}
		} else if mixed, ok := r.coldHistory.(stateDomainChangeColdMixedHistory); ok {
			queries := make([]snapshots.StateHistoryQuery, len(uniqueKeys))
			for i, key := range uniqueKeys {
				queries[i] = snapshots.StateHistoryQuery{
					FlatDomain: rawdb.StateFlatDomainKVLatest,
					Owner:      owner,
					Generation: generation,
					Domain:     domain,
					Key:        key,
				}
			}
			coldChanges, err := mixed.FirstStateDomainChangesContext(r.coldHistoryContext(), fromTxNum, headTxNum, queries)
			if err != nil {
				return nil, err
			}
			if len(coldChanges) != len(queries) {
				return nil, ErrStateDomainHistoryUnavailable
			}
			for _, change := range coldChanges {
				if err := r.contextError(); err != nil {
					return nil, err
				}
				consider(change)
			}
		} else if keyed, ok := r.coldHistory.(StateDomainChangeColdKeyHistory); ok {
			for _, key := range uniqueKeys {
				if err := keyed.IterateStateDomainChangesByKey(fromTxNum, headTxNum, rawdb.StateFlatDomainKVLatest, owner, generation, domain, key, func(change *rawdb.StateDomainChange) (bool, error) {
					if err := r.contextError(); err != nil {
						return false, err
					}
					return !consider(change), nil
				}); err != nil {
					return nil, err
				}
			}
		} else if err := r.coldHistory.IterateStateDomainChanges(fromTxNum, headTxNum, func(change *rawdb.StateDomainChange) (bool, error) {
			if err := r.contextError(); err != nil {
				return false, err
			}
			consider(change)
			return true, nil
		}); err != nil {
			return nil, err
		}
	}
	if err := r.contextError(); err != nil {
		return nil, err
	}
	if (r.hotHistory != nil || r.db != nil) && targetTxNum < headTxNum {
		hotFrom, hotTo, hotMinTx, needHot, err := r.hotHistoryRangeAfterCold(targetTxNum, headTxNum)
		if err != nil {
			return nil, err
		}
		if needHot {
			hotKeys := make([][]byte, 0, len(uniqueKeys))
			for _, key := range uniqueKeys {
				if ch := first[string(key)]; ch != nil && hotMinTx > 0 && ch.TxNum < hotMinTx {
					continue
				}
				hotKeys = append(hotKeys, key)
			}
			if len(hotKeys) > 0 {
				var (
					hotFirst map[string]*rawdb.StateDomainChange
					err      error
				)
				if r.hotHistory != nil {
					hotFirst, err = r.hotHistory.FirstChangesByKeys(r.ctx, hotFrom, hotTo, targetTxNum, headTxNum, owner, generation, domain, hotKeys)
				} else {
					hotFirst, err = rawdb.ReadFirstStateKVChangesByKeysBlockRangeContext(r.ctx, r.db, hotFrom, hotTo, targetTxNum, headTxNum, owner, generation, domain, hotKeys)
				}
				if err != nil {
					return nil, err
				}
				for _, change := range hotFirst {
					if err := r.contextError(); err != nil {
						return nil, err
					}
					consider(change)
				}
			}
		}
	}
	if err := r.contextError(); err != nil {
		return nil, err
	}
	for _, key := range uniqueKeys {
		r.rememberFirst(targetTxNum, headTxNum, snapshots.StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: generation, Domain: domain, Key: key}, first[string(key)])
	}
	latest := r.latestAtTxNum(headTxNum)
	for _, key := range uniqueKeys {
		keyString := string(key)
		if change := first[keyString]; change != nil {
			value, exists := previousStateDomainValue(change)
			if exists {
				out[keyString] = value
			}
			continue
		}
		value, exists, err := latest.KVLatest(owner, generation, domain, key)
		if err != nil {
			return nil, err
		}
		if exists {
			out[keyString] = append([]byte(nil), value...)
		}
	}
	return out, nil
}

func (r *PersistentHistoryReader) readStateKVAsOfTxNumWithBlock(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte, targetBlock, headBlock, targetTxNum, headTxNum uint64) ([]byte, bool, error) {
	if r.coldHistory == nil && !r.hotHistoryBounded && r.hotHistory == nil {
		if targetBlock < headBlock && targetTxNum < headTxNum {
			// Only treat targetBlock as an exclusive lower bound when proven to
			// end at or before targetTxNum; intra-block readers may pass a
			// cycleBlockNum whose own block contains mutations after targetTxNum.
			targetBlockEndTx, err := r.stateTxNumAtBlockEnd(targetBlock)
			if err != nil {
				return nil, false, err
			}
			if targetBlockEndTx <= targetTxNum {
				change, err := rawdb.ReadFirstStateDomainChangeByKeyBlockRangeContext(r.ctx, r.db, targetBlock, headBlock, targetTxNum, headTxNum, rawdb.StateFlatDomainKVLatest, owner, generation, domain, key)
				if err != nil {
					return nil, false, err
				}
				if change != nil {
					value, exists := previousStateDomainValue(change)
					return value, exists, nil
				}
				value, exists, err := r.latestAtTxNum(headTxNum).KVLatest(owner, generation, domain, key)
				if err != nil {
					return nil, false, err
				}
				return append([]byte(nil), value...), exists, nil
			}
		}
		cfg, err := stateDomainHistoryConfig()
		if err != nil {
			return nil, false, err
		}
		if cfg.ReadHotKVLatestAsOf == nil {
			return nil, false, ErrStateDomainHistoryUnavailable
		}
		return cfg.ReadHotKVLatestAsOf(r.db, owner, generation, domain, key, targetTxNum, headTxNum)
	}
	if targetTxNum < headTxNum && domain == kvdomains.ContractRuntimeState && bytes.Equal(key, contractStateKVKey) {
		if value, exists, handled, err := r.tryContractRuntimeStateFastPath(owner, generation, targetBlock, headBlock, targetTxNum, headTxNum); err != nil {
			return nil, false, err
		} else if handled {
			return value, exists, nil
		}
	}
	return r.readStateKVAsOfTxNum(owner, generation, domain, key, targetTxNum, headTxNum)
}

// tryContractRuntimeStateFastPath resolves ContractRuntimeState ("state") in
// O(1) without scanning unrouted cold history whenever head state proves the
// row was either never created or last written strictly before targetBlock's
// cycle:
//   - Fast path A (absent at head): TRON never deletes ContractRuntimeState
//     rows (even on SELFDESTRUCT, which preserves prior-generation rows for
//     CREATE2 fallback), so an absent head row proves absence at targetTxNum.
//   - Fast path B (0 < head.UpdateCycle < targetCycle): every production write
//     sets UpdateCycle = current_cycle_number, which is monotonically
//     non-decreasing across blocks. Strictly less (<) proves no write occurred
//     in (targetBlock, head], so headVal equals the exact historical value.
//
// When head.UpdateCycle >= targetCycle (including == targetCycle) or the row
// cannot be decoded cleanly, handled=false falls through to authoritative
// history reconstruction.
func (r *PersistentHistoryReader) tryContractRuntimeStateFastPath(owner tcommon.Address, generation, targetBlock, headBlock, targetTxNum, headTxNum uint64) ([]byte, bool, bool, error) {
	if err := r.contextError(); err != nil {
		return nil, false, false, err
	}
	latest := r.latestAtTxNum(headTxNum)
	headVal, headExists, err := latest.KVLatest(owner, generation, kvdomains.ContractRuntimeState, contractStateKVKey)
	if err != nil {
		return nil, false, false, err
	}
	if !headExists {
		headGen, genExists, genErr := latest.KVGeneration(owner)
		if genErr != nil {
			return nil, false, false, genErr
		}
		if !genExists || headGen <= generation {
			return nil, false, true, nil
		}
		return nil, false, false, nil
	}
	if len(headVal) == 0 {
		return nil, false, false, nil
	}
	headPB, err := statecodec.UnmarshalContractState(headVal)
	if err != nil || headPB == nil {
		return nil, false, false, nil
	}
	headUpdateCycle := headPB.GetUpdateCycle()
	if headUpdateCycle <= 0 {
		return nil, false, false, nil
	}
	headCycle, err := r.headCurrentCycleNumber(headBlock, headTxNum)
	if err != nil {
		return nil, false, false, err
	}
	// current_cycle_number is monotonically non-decreasing, so targetCycle <= headCycle.
	// If headUpdateCycle >= headCycle, strict inequality headUpdateCycle < targetCycle is impossible.
	if headCycle <= 0 || headUpdateCycle >= headCycle {
		return nil, false, false, nil
	}
	targetCycle, err := r.currentCycleNumberAt(targetBlock, headBlock, targetTxNum, headTxNum)
	if err != nil {
		return nil, false, false, err
	}
	if targetCycle > 0 && headUpdateCycle < targetCycle {
		return append([]byte(nil), headVal...), true, true, nil
	}
	return nil, false, false, nil
}

func (r *PersistentHistoryReader) headCurrentCycleNumber(headBlock, headTxNum uint64) (int64, error) {
	if headBlock == r.headNum && r.headCurrentCycleKnown {
		return r.headCurrentCycle, nil
	}
	latest := r.latestAtTxNum(headTxNum)
	sysGen, _, err := latest.KVGeneration(tcommon.SystemAccountAddress)
	if err != nil {
		return 0, err
	}
	raw, ok, err := latest.KVLatest(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDynamicProperty, []byte("current_cycle_number"))
	if err != nil {
		return 0, err
	}
	var cycle int64
	if ok {
		if decoded, valid := decodeDPInt64(raw); valid && decoded > 0 {
			cycle = decoded
		}
	}
	if headBlock == r.headNum {
		r.headCurrentCycleKnown = true
		r.headCurrentCycle = cycle
	}
	return cycle, nil
}

func (r *PersistentHistoryReader) currentCycleNumberAt(targetBlock, headBlock, targetTxNum, headTxNum uint64) (int64, error) {
	if targetTxNum >= headTxNum {
		return r.headCurrentCycleNumber(headBlock, headTxNum)
	}
	cacheKey := reqCacheKey{kind: cacheKindCurrentCycle, blockNum: targetBlock}
	if headBlock == r.headNum {
		if v, ok := r.cache[cacheKey]; ok {
			return v.(int64), nil
		}
	}
	sysGenAtBlock, err := r.accountKVGenerationAsOfTxNum(tcommon.SystemAccountAddress, targetTxNum, headTxNum)
	if err != nil {
		return 0, err
	}
	raw, ok, err := r.readStateKVAsOfTxNum(tcommon.SystemAccountAddress, sysGenAtBlock, kvdomains.SystemDynamicProperty, []byte("current_cycle_number"), targetTxNum, headTxNum)
	if err != nil {
		return 0, err
	}
	var cycle int64
	if ok {
		if decoded, valid := decodeDPInt64(raw); valid && decoded > 0 {
			cycle = decoded
		}
	}
	if headBlock == r.headNum {
		r.cache[cacheKey] = cycle
	}
	return cycle, nil
}

// accountKVGenerationAsOfTxNum resolves owner's AccountKVGeneration at
// targetTxNum via routed firstStateDomainChangeByKey. Because
// AccountKVGeneration starts at 0 and only ever increases on account
// deletion/recreation or ResetAccountKV, a head generation of 0 proves the
// historical generation was also 0 with zero cold scans.
func (r *PersistentHistoryReader) accountKVGenerationAsOfTxNum(owner tcommon.Address, targetTxNum, headTxNum uint64) (uint64, error) {
	headGen, _, err := r.latestAtTxNum(headTxNum).KVGeneration(owner)
	if err != nil {
		return 0, err
	}
	if headGen == 0 || targetTxNum >= headTxNum {
		return headGen, nil
	}
	gen, _, err := r.readStateKVGenerationAsOfTxNum(owner, targetTxNum, headTxNum)
	if err != nil {
		return 0, err
	}
	return gen, nil
}

func (r *PersistentHistoryReader) accountKVGenerationAsOf(owner tcommon.Address, targetBlock, headBlock uint64) (uint64, error) {
	headTxNum, err := r.stateTxNumAtBlockEnd(headBlock)
	if err != nil {
		return 0, err
	}
	headGen, _, err := r.latestAtTxNum(headTxNum).KVGeneration(owner)
	if err != nil {
		return 0, err
	}
	if headGen == 0 || targetBlock >= headBlock {
		return headGen, nil
	}
	targetTxNum, err := r.stateTxNumAtBlockEnd(targetBlock)
	if err != nil {
		return 0, err
	}
	gen, _, err := r.readStateKVGenerationAsOfTxNum(owner, targetTxNum, headTxNum)
	if err != nil {
		return 0, err
	}
	return gen, nil
}

func (r *PersistentHistoryReader) readStateKVAsOfTxNum(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte, targetTxNum, headTxNum uint64) ([]byte, bool, error) {
	if r.coldHistory == nil && !r.hotHistoryBounded && r.hotHistory == nil {
		cfg, err := stateDomainHistoryConfig()
		if err != nil {
			return nil, false, err
		}
		if cfg.ReadHotKVLatestAsOf == nil {
			return nil, false, ErrStateDomainHistoryUnavailable
		}
		return cfg.ReadHotKVLatestAsOf(r.db, owner, generation, domain, key, targetTxNum, headTxNum)
	}
	if targetTxNum < headTxNum {
		change, err := r.firstStateDomainChangeByKey(targetTxNum, headTxNum, rawdb.StateFlatDomainKVLatest, owner, generation, domain, key)
		if err != nil {
			return nil, false, err
		}
		if change != nil {
			value, exists := previousStateDomainValue(change)
			return value, exists, nil
		}
	}
	value, exists, err := r.latestAtTxNum(headTxNum).KVLatest(owner, generation, domain, key)
	if err != nil {
		return nil, false, err
	}
	return append([]byte(nil), value...), exists, nil
}

func (r *PersistentHistoryReader) readCodeByHashAtBlock(hash tcommon.Hash, blockNum uint64) ([]byte, error) {
	if hash == (tcommon.Hash{}) || hash == emptyCodeHash {
		return nil, nil
	}
	code, found, err := r.hotLatest().Code(hash)
	if err != nil {
		return nil, err
	}
	if !found {
		cold, exact := r.coldHistory.(StateCodeColdHistory)
		content, before := r.coldHistory.(StateCodeColdHistoryAtOrBefore)
		if !exact && !before {
			return nil, &StateCodeMissingError{Hash: hash, BlockNum: blockNum}
		}
		var txNum uint64
		if blockNum >= r.headNum {
			var ok bool
			txNum, ok, err = r.latestHeadTxNum()
			if err == nil && !ok {
				txNum, err = r.stateTxNumAtBlockEnd(r.headNum)
			}
		} else {
			txNum, err = r.stateTxNumAtBlockEnd(blockNum)
		}
		if err != nil {
			return nil, err
		}
		if before {
			code, found, err = content.GetCodeAtOrBefore(hash, txNum)
		} else {
			code, found, err = cold.GetCode(hash, txNum)
		}
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, &StateCodeMissingError{Hash: hash, BlockNum: blockNum}
		}
		code = bytes.Clone(code)
	}
	if actual := tcommon.Keccak256(code); actual != hash {
		return nil, &StateCodeCorruptError{Hash: hash, Actual: actual}
	}
	return code, nil
}

func (r *PersistentHistoryReader) readStateKVGenerationAsOfTxNum(owner tcommon.Address, targetTxNum, headTxNum uint64) (uint64, bool, error) {
	if r.coldHistory == nil && !r.hotHistoryBounded && r.hotHistory == nil {
		cfg, err := stateDomainHistoryConfig()
		if err != nil {
			return 0, false, err
		}
		if cfg.ReadHotKVGenerationAsOf == nil {
			return 0, false, ErrStateDomainHistoryUnavailable
		}
		return cfg.ReadHotKVGenerationAsOf(r.db, owner, targetTxNum, headTxNum)
	}
	if targetTxNum < headTxNum {
		change, err := r.firstStateDomainChangeByKey(targetTxNum, headTxNum, rawdb.StateFlatDomainKVGeneration, owner, 0, 0, nil)
		if err != nil {
			return 0, false, err
		}
		if change != nil {
			if !change.PrevExists {
				return 0, false, nil
			}
			generation, err := rawdb.DecodeStateKVGenerationValue(change.Prev)
			if err != nil {
				return 0, false, err
			}
			return generation, true, nil
		}
	}
	return r.latestAtTxNum(headTxNum).KVGeneration(owner)
}

func (r *PersistentHistoryReader) readStateAccountKVAsOf(owner tcommon.Address, domain kvdomains.KVDomain, key []byte, targetBlock, headBlock uint64) ([]byte, bool, error) {
	targetTxNum, err := r.stateTxNumAtBlockEnd(targetBlock)
	if err != nil {
		return nil, false, err
	}
	headTxNum, err := r.stateTxNumAtBlockEnd(headBlock)
	if err != nil {
		return nil, false, err
	}
	if owner != tcommon.SystemAccountAddress {
		gen, live, err := r.liveKVGenerationAtTxNum(owner, targetTxNum, headTxNum)
		if err != nil || !live {
			return nil, false, err
		}
		return r.readStateKVAsOfTxNumWithBlock(owner, gen, domain, key, targetBlock, headBlock, targetTxNum, headTxNum)
	}
	if r.coldHistory == nil && !r.hotHistoryBounded && r.hotHistory == nil {
		cfg, err := stateDomainHistoryConfig()
		if err != nil {
			return nil, false, err
		}
		if cfg.ReadHotAccountKVAsOf == nil {
			return nil, false, ErrStateDomainHistoryUnavailable
		}
		return cfg.ReadHotAccountKVAsOf(r.db, owner, domain, key, targetTxNum, headTxNum)
	}
	if _, batched := r.coldHistory.(StateDomainChangeColdKeyBatchHistory); batched || r.hotHistory != nil {
		gen, err := r.accountKVGenerationAsOfTxNum(owner, targetTxNum, headTxNum)
		if err != nil {
			return nil, false, err
		}
		return r.readStateKVAsOfTxNumWithBlock(owner, gen, domain, key, targetBlock, headBlock, targetTxNum, headTxNum)
	}
	latest := r.latestAtTxNum(headTxNum)
	generation, _, err := latest.KVGeneration(owner)
	if err != nil {
		return nil, false, err
	}
	value, exists, err := latest.KVLatest(owner, generation, domain, key)
	if err != nil {
		return nil, false, err
	}
	kvUpperTxNum := headTxNum
	genUpperTxNum := headTxNum
	for targetTxNum < kvUpperTxNum {
		changes, err := r.collectStateAccountKVChanges(targetTxNum, kvUpperTxNum, genUpperTxNum, owner, generation, domain, key)
		if err != nil {
			return nil, false, err
		}
		if len(changes) == 0 {
			break
		}
		generationChanged := false
		for i := len(changes) - 1; i >= 0; i-- {
			change := changes[i]
			switch change.FlatDomain {
			case rawdb.StateFlatDomainKVLatest:
				value, exists = previousStateDomainValue(change)
			case rawdb.StateFlatDomainKVGeneration:
				nextGenUpper := previousTxNum(change.TxNum)
				prevGen, _, err := r.readStateKVGenerationAsOfTxNum(owner, nextGenUpper, headTxNum)
				if err != nil {
					return nil, false, err
				}
				genUpperTxNum = nextGenUpper
				if prevGen == generation {
					continue
				}
				generation = prevGen
				kvUpperTxNum = change.TxNum
				value, exists, err = r.latestAtTxNum(nextGenUpper).KVLatest(owner, generation, domain, key)
				if err != nil {
					return nil, false, err
				}
				generationChanged = true
			}
			if generationChanged {
				break
			}
		}
		if !generationChanged {
			break
		}
	}
	return append([]byte(nil), value...), exists, nil
}

func (r *PersistentHistoryReader) readStateKVPrefixAsOf(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, targetBlock, headBlock uint64, fn func(key, value []byte) (bool, error)) error {
	targetTxNum, err := r.stateTxNumAtBlockEnd(targetBlock)
	if err != nil {
		return err
	}
	headTxNum, err := r.stateTxNumAtBlockEnd(headBlock)
	if err != nil {
		return err
	}
	return r.readStateKVPrefixAsOfTxNum(owner, generation, domain, prefix, targetTxNum, headTxNum, fn)
}

func (r *PersistentHistoryReader) readStateKVPrefixAsOfTxNum(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, targetTxNum, headTxNum uint64, fn func(key, value []byte) (bool, error)) error {
	entries := make(map[string][]byte)
	if err := r.readStateKVLatestPrefixInto(owner, generation, domain, prefix, headTxNum, entries); err != nil {
		return err
	}
	if targetTxNum < headTxNum {
		earliest, err := r.collectEarliestStateKVPrevByPrefix(targetTxNum, headTxNum, owner, generation, domain, prefix)
		if err != nil {
			return err
		}
		for key, item := range earliest {
			if item.prevExists {
				entries[key] = item.prev
			} else {
				delete(entries, key)
			}
		}
	}
	return iterateHistoryStateKVEntries(entries, fn)
}

func (r *PersistentHistoryReader) readStateAccountKVPrefixAsOf(owner tcommon.Address, domain kvdomains.KVDomain, prefix []byte, targetBlock, headBlock uint64, fn func(key, value []byte) (bool, error)) error {
	targetTxNum, err := r.stateTxNumAtBlockEnd(targetBlock)
	if err != nil {
		return err
	}
	headTxNum, err := r.stateTxNumAtBlockEnd(headBlock)
	if err != nil {
		return err
	}
	return r.readStateAccountKVPrefixAsOfTxNum(owner, domain, prefix, targetTxNum, headTxNum, fn)
}

func (r *PersistentHistoryReader) readStateAccountKVPrefixAsOfTxNum(owner tcommon.Address, domain kvdomains.KVDomain, prefix []byte, targetTxNum, headTxNum uint64, fn func(key, value []byte) (bool, error)) error {
	if owner != tcommon.SystemAccountAddress {
		gen, live, err := r.liveKVGenerationAtTxNum(owner, targetTxNum, headTxNum)
		if err != nil || !live {
			return err
		}
		return r.readStateKVPrefixAsOfTxNum(owner, gen, domain, prefix, targetTxNum, headTxNum, fn)
	}
	if r.coldHistory == nil && !r.hotHistoryBounded && r.hotHistory == nil {
		cfg, err := stateDomainHistoryConfig()
		if err != nil {
			return err
		}
		if cfg.IterateHotAccountKVPrefixAsOf == nil {
			return ErrStateDomainHistoryUnavailable
		}
		return cfg.IterateHotAccountKVPrefixAsOf(r.db, owner, domain, prefix, targetTxNum, headTxNum, fn)
	}
	latest := r.latestAtTxNum(headTxNum)
	generation, _, err := latest.KVGeneration(owner)
	if err != nil {
		return err
	}
	if _, hasFirst := r.coldHistory.(StateDomainChangeColdFirstPrefixHistory); hasFirst || r.coldHistory == nil {
		// When KVGeneration never changed in (targetTxNum, headTxNum] (always
		// true when head generation == 0, including SystemAccountAddress), no
		// generation-boundary reseed is needed and we can take the earliest-per-key
		// prefix path directly. If a generation reset occurred, fall through to
		// the full rollback loop so pre-reset cold latest snapshots are preserved.
		noGenReset := generation == 0
		if !noGenReset && targetTxNum < headTxNum {
			genChange, err := r.firstStateDomainChangeByKey(targetTxNum, headTxNum, rawdb.StateFlatDomainKVGeneration, owner, 0, 0, nil)
			if err != nil {
				return err
			}
			noGenReset = genChange == nil
		}
		if noGenReset {
			return r.readStateKVPrefixAsOfTxNum(owner, generation, domain, prefix, targetTxNum, headTxNum, fn)
		}
	}
	entries := make(map[string][]byte)
	if err := r.readStateKVLatestPrefixInto(owner, generation, domain, prefix, headTxNum, entries); err != nil {
		return err
	}
	kvUpperTxNum := headTxNum
	genUpperTxNum := headTxNum
	for targetTxNum < kvUpperTxNum {
		changes, err := r.collectStateAccountKVPrefixChanges(targetTxNum, kvUpperTxNum, genUpperTxNum, owner, generation, domain, prefix)
		if err != nil {
			return err
		}
		if len(changes) == 0 {
			break
		}
		generationChanged := false
		for i := len(changes) - 1; i >= 0; i-- {
			change := changes[i]
			switch {
			case historyStateDomainChangeMatchesKVLatestPrefix(change, owner, generation, domain, prefix):
				if change.PrevExists {
					entries[string(change.Key)] = append([]byte(nil), change.Prev...)
				} else {
					delete(entries, string(change.Key))
				}
			case historyStateDomainChangeMatchesKVGeneration(change, owner):
				nextGenUpper := previousTxNum(change.TxNum)
				prevGen, _, err := r.readStateKVGenerationAsOfTxNum(owner, nextGenUpper, headTxNum)
				if err != nil {
					return err
				}
				genUpperTxNum = nextGenUpper
				if prevGen == generation {
					continue
				}
				generation = prevGen
				kvUpperTxNum = change.TxNum
				entries = make(map[string][]byte)
				if err := r.readStateKVLatestPrefixInto(owner, generation, domain, prefix, nextGenUpper, entries); err != nil {
					return err
				}
				generationChanged = true
			}
			if generationChanged {
				break
			}
		}
		if !generationChanged {
			break
		}
	}
	return iterateHistoryStateKVEntries(entries, fn)
}

type hotStateLatestPrefixReader interface {
	KVLatestPrefix(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, fn func(key, value []byte) (bool, error)) error
}

func (r *PersistentHistoryReader) readHotStateKVLatestPrefix(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, fn func(key, value []byte) (bool, error)) error {
	return r.readStateKVLatestPrefix(owner, generation, domain, prefix, 0, fn)
}

func (r *PersistentHistoryReader) readStateKVLatestPrefix(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, txNum uint64, fn func(key, value []byte) (bool, error)) error {
	latest := r.hotLatest()
	if txNum != 0 {
		latest = r.latestAtTxNum(txNum)
	}
	return r.readStateKVLatestPrefixWithReader(latest, owner, generation, domain, prefix, fn)
}

func (r *PersistentHistoryReader) readStateKVLatestPrefixWithReader(latest hotStateLatestReader, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, fn func(key, value []byte) (bool, error)) error {
	if latest, ok := latest.(hotStateLatestPrefixReader); ok {
		return latest.KVLatestPrefix(owner, generation, domain, prefix, fn)
	}
	if r == nil || r.db == nil {
		return nil
	}
	return rawdb.IterateStateKVLatest(r.db, owner, generation, domain, prefix, fn)
}

func (r *PersistentHistoryReader) readHotStateKVLatestPrefixInto(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, entries map[string][]byte) error {
	return r.readStateKVLatestPrefixInto(owner, generation, domain, prefix, 0, entries)
}

func (r *PersistentHistoryReader) readStateKVLatestPrefixInto(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, txNum uint64, entries map[string][]byte) error {
	return r.readStateKVLatestPrefix(owner, generation, domain, prefix, txNum, func(key, value []byte) (bool, error) {
		entries[string(key)] = append([]byte(nil), value...)
		return true, nil
	})
}

func iterateHistoryStateKVEntries(entries map[string][]byte, fn func(key, value []byte) (bool, error)) error {
	keys := make([]string, 0, len(entries))
	for key := range entries {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		cont, err := fn([]byte(key), append([]byte(nil), entries[key]...))
		if err != nil {
			return err
		}
		if !cont {
			return nil
		}
	}
	return nil
}

func (r *PersistentHistoryReader) collectStateAccountKVChanges(targetTxNum, kvHeadTxNum, genHeadTxNum uint64, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) ([]*rawdb.StateDomainChange, error) {
	kvChanges, err := r.collectStateDomainChangesByKey(targetTxNum, kvHeadTxNum, rawdb.StateFlatDomainKVLatest, owner, generation, domain, key)
	if err != nil {
		return nil, err
	}
	var generationChanges []*rawdb.StateDomainChange
	if targetTxNum < genHeadTxNum {
		generationChanges, err = r.collectStateDomainChangesByKey(targetTxNum, genHeadTxNum, rawdb.StateFlatDomainKVGeneration, owner, 0, 0, nil)
		if err != nil {
			return nil, err
		}
	}
	return mergeStateDomainChangeSets(kvChanges, generationChanges), nil
}

func (r *PersistentHistoryReader) collectStateAccountKVPrefixChanges(targetTxNum, kvHeadTxNum, genHeadTxNum uint64, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte) ([]*rawdb.StateDomainChange, error) {
	kvChanges, err := r.collectStateDomainChangesByPrefix(targetTxNum, kvHeadTxNum, owner, generation, domain, prefix)
	if err != nil {
		return nil, err
	}
	var generationChanges []*rawdb.StateDomainChange
	if targetTxNum < genHeadTxNum {
		generationChanges, err = r.collectStateDomainChangesByKey(targetTxNum, genHeadTxNum, rawdb.StateFlatDomainKVGeneration, owner, 0, 0, nil)
		if err != nil {
			return nil, err
		}
	}
	return mergeStateDomainChangeSets(kvChanges, generationChanges), nil
}

// firstStateDomainChangeByKey implements the point-read equivalent of
// Erigon's HistorySeek: the earliest mutation in (targetTxNum, headTxNum]
// stores the value that existed at targetTxNum in Prev. Hot and cold history
// can overlap around the freeze boundary, so seek both and keep the earlier
// logical mutation rather than relying on storage-tier precedence.
func (r *PersistentHistoryReader) firstStateDomainChangeByKey(targetTxNum, headTxNum uint64, flatDomain rawdb.StateFlatDomain, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) (*rawdb.StateDomainChange, error) {
	if err := r.contextError(); err != nil {
		return nil, err
	}
	query := snapshots.StateHistoryQuery{FlatDomain: flatDomain, Owner: owner, Generation: generation, Domain: domain, Key: key}
	if change, ok := r.memoFirst(targetTxNum, headTxNum, query); ok {
		return change, nil
	}
	if r.sharedFirstMemo != nil && r.firstMemoPinned && r.hotHistoryBounded && targetTxNum < headTxNum {
		return r.firstStateDomainChangeByKeyShared(targetTxNum, headTxNum, query)
	}
	change, err := r.firstStateDomainChangeByKeyUncached(targetTxNum, headTxNum, flatDomain, owner, generation, domain, key)
	if err != nil {
		return nil, err
	}
	if err := r.contextError(); err != nil {
		return nil, err
	}
	r.rememberFirst(targetTxNum, headTxNum, query, change)
	return change, nil
}

func (r *PersistentHistoryReader) firstStateDomainChangeByKeyUncached(targetTxNum, headTxNum uint64, flatDomain rawdb.StateFlatDomain, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) (*rawdb.StateDomainChange, error) {
	if r == nil || targetTxNum >= headTxNum {
		return nil, nil
	}
	if err := r.contextError(); err != nil {
		return nil, err
	}
	match := func(change *rawdb.StateDomainChange) bool {
		if change == nil || change.TxNum <= targetTxNum || change.TxNum > headTxNum || change.FlatDomain != flatDomain || change.Owner != owner {
			return false
		}
		return flatDomain != rawdb.StateFlatDomainKVLatest ||
			(change.Generation == generation && change.Domain == domain && bytes.Equal(change.Key, key))
	}
	var first *rawdb.StateDomainChange
	consider := func(change *rawdb.StateDomainChange) bool {
		if !match(change) {
			return false
		}
		if first == nil || stateDomainChangeLess(change, first) {
			first = cloneHistoryDomainChange(change)
		}
		return true
	}
	// Cold history is ordered by transaction range. Its first match bounds
	// the hot search even when the tiers overlap. Include the matching tx and
	// block so an earlier hot sequence in that same transaction still wins.
	if r.coldHistory != nil && targetTxNum != ^uint64(0) {
		fromTxNum := targetTxNum + 1
		if batch, ok := r.coldHistory.(StateDomainChangeColdKeyBatchHistory); ok {
			changes, err := batch.FirstStateDomainChangesByKeysContext(r.coldHistoryContext(), fromTxNum, headTxNum, flatDomain, owner, generation, domain, [][]byte{key})
			if err != nil {
				return nil, err
			}
			consider(changes[string(key)])
		} else if keyed, ok := r.coldHistory.(StateDomainChangeColdKeyHistory); ok {
			if err := keyed.IterateStateDomainChangesByKey(fromTxNum, headTxNum, flatDomain, owner, generation, domain, key, func(change *rawdb.StateDomainChange) (bool, error) {
				if err := r.contextError(); err != nil {
					return false, err
				}
				return !consider(change), nil
			}); err != nil {
				return nil, err
			}
		} else if err := r.coldHistory.IterateStateDomainChanges(fromTxNum, headTxNum, func(change *rawdb.StateDomainChange) (bool, error) {
			if err := r.contextError(); err != nil {
				return false, err
			}
			consider(change)
			return true, nil
		}); err != nil {
			return nil, err
		}
	}
	if first != nil {
		if hotMinTx := r.hotHistoryMinTx(); hotMinTx > 0 && first.TxNum < hotMinTx {
			return first, nil
		}
	}
	hotHeadTxNum := headTxNum
	hotHeadBlock := r.hotHistoryToBlock
	if first != nil {
		hotHeadTxNum = first.TxNum
		if first.BlockNum > 0 && first.BlockNum < hotHeadBlock {
			hotHeadBlock = first.BlockNum
		}
	}
	if err := r.contextError(); err != nil {
		return nil, err
	}
	hotFirst, err := r.readFirstHotStateDomainChangeByKeyThroughBlock(targetTxNum, hotHeadTxNum, hotHeadBlock, flatDomain, owner, generation, domain, key)
	if err != nil {
		return nil, err
	}
	consider(hotFirst)
	return first, nil
}

func (r *PersistentHistoryReader) readFirstHotStateDomainChangeByKey(targetTxNum, headTxNum uint64, flatDomain rawdb.StateFlatDomain, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) (*rawdb.StateDomainChange, error) {
	if r == nil {
		return nil, nil
	}
	return r.readFirstHotStateDomainChangeByKeyThroughBlock(targetTxNum, headTxNum, r.hotHistoryToBlock, flatDomain, owner, generation, domain, key)
}

func (r *PersistentHistoryReader) readFirstHotStateDomainChangeByKeyThroughBlock(targetTxNum, headTxNum, headBlock uint64, flatDomain rawdb.StateFlatDomain, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) (*rawdb.StateDomainChange, error) {
	if r == nil || targetTxNum >= headTxNum {
		return nil, nil
	}
	if err := r.contextError(); err != nil {
		return nil, err
	}
	if r.hotHistory != nil {
		fromBlock := r.hotHistoryFromBlock
		toBlock := headBlock
		if !r.hotHistoryBounded {
			fromBlock = 0
			toBlock = r.headNum
			if _, hbTo, ok := r.hotHistory.Bounds(); ok && hbTo > toBlock {
				toBlock = hbTo
			}
		}
		return r.hotHistory.FirstChangeByKey(r.ctx, fromBlock, toBlock, targetTxNum, headTxNum, flatDomain, owner, generation, domain, key)
	}
	cfg, err := stateDomainHistoryConfig()
	if err != nil {
		return nil, err
	}
	if r.hotHistoryBounded && cfg.ReadHotHistoryFirstContext != nil {
		return cfg.ReadHotHistoryFirstContext(r.ctx, r.db, r.hotHistoryFromBlock, headBlock, targetTxNum, headTxNum, flatDomain, owner, generation, domain, key)
	}
	if r.hotHistoryBounded && cfg.ReadHotHistoryFirstBlockRange != nil {
		return cfg.ReadHotHistoryFirstBlockRange(r.db, r.hotHistoryFromBlock, headBlock, targetTxNum, headTxNum, flatDomain, owner, generation, domain, key)
	}
	if cfg.IterateHotHistoryChanges == nil {
		return nil, ErrStateDomainHistoryUnavailable
	}
	var first *rawdb.StateDomainChange
	err = cfg.IterateHotHistoryChanges(r.db, targetTxNum, headTxNum, flatDomain, owner, generation, domain, key, func(change *rawdb.StateDomainChange) (bool, error) {
		first = cloneHistoryDomainChange(change)
		return false, nil
	})
	return first, err
}

func (r *PersistentHistoryReader) collectStateDomainChangesByKey(targetTxNum, headTxNum uint64, flatDomain rawdb.StateFlatDomain, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) ([]*rawdb.StateDomainChange, error) {
	if r == nil || targetTxNum >= headTxNum {
		return nil, nil
	}
	if err := r.contextError(); err != nil {
		return nil, err
	}
	match := func(change *rawdb.StateDomainChange) bool {
		if change.FlatDomain != flatDomain || change.Owner != owner {
			return false
		}
		if flatDomain != rawdb.StateFlatDomainKVLatest {
			return true
		}
		return change.Generation == generation && change.Domain == domain && bytes.Equal(change.Key, key)
	}
	seen := make(map[stateDomainChangeKey]struct{})
	var changes []*rawdb.StateDomainChange
	add := func(change *rawdb.StateDomainChange) error {
		if err := r.contextError(); err != nil {
			return err
		}
		if change == nil || change.TxNum <= targetTxNum || change.TxNum > headTxNum || !match(change) {
			return nil
		}
		key := makeStateDomainChangeKey(change)
		if _, ok := seen[key]; ok {
			return nil
		}
		seen[key] = struct{}{}
		changes = append(changes, cloneHistoryDomainChange(change))
		return nil
	}
	if err := r.iterateHotStateDomainChangesByKey(targetTxNum, headTxNum, flatDomain, owner, generation, domain, key, func(change *rawdb.StateDomainChange) (bool, error) {
		return true, add(change)
	}); err != nil {
		return nil, err
	}
	if r.coldHistory != nil && targetTxNum != ^uint64(0) {
		if keyed, ok := r.coldHistory.(StateDomainChangeColdKeyHistory); ok {
			if err := keyed.IterateStateDomainChangesByKey(targetTxNum+1, headTxNum, flatDomain, owner, generation, domain, key, func(change *rawdb.StateDomainChange) (bool, error) {
				return true, add(change)
			}); err != nil {
				return nil, err
			}
		} else if err := r.coldHistory.IterateStateDomainChanges(targetTxNum+1, headTxNum, func(change *rawdb.StateDomainChange) (bool, error) {
			return true, add(change)
		}); err != nil {
			return nil, err
		}
	}
	sortStateDomainChanges(changes)
	return changes, nil
}

type earliestHistoryPrev struct {
	txNum      uint64
	blockNum   uint64
	seq        uint64
	prevExists bool
	prev       []byte
}

func changeEarlierThanPrev(change *rawdb.StateDomainChange, cur earliestHistoryPrev) bool {
	if change.TxNum != cur.txNum {
		return change.TxNum < cur.txNum
	}
	if change.BlockNum != cur.blockNum {
		return change.BlockNum < cur.blockNum
	}
	return change.Seq < cur.seq
}

// collectEarliestStateKVPrevByPrefix scans hot and cold changes in
// (targetTxNum, headTxNum] for a fixed (owner, generation, domain, prefix) and
// retains only the earliest (TxNum, BlockNum, Seq) before-image per distinct
// logical key K, avoiding O(M) change cloning and O(M log M) sorting.
func (r *PersistentHistoryReader) collectEarliestStateKVPrevByPrefix(targetTxNum, headTxNum uint64, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte) (map[string]earliestHistoryPrev, error) {
	if r == nil || targetTxNum >= headTxNum {
		return nil, nil
	}
	if err := r.contextError(); err != nil {
		return nil, err
	}
	var earliest map[string]earliestHistoryPrev
	visit := func(change *rawdb.StateDomainChange) error {
		if err := r.contextError(); err != nil {
			return err
		}
		if change == nil || change.TxNum <= targetTxNum || change.TxNum > headTxNum ||
			!historyStateDomainChangeMatchesKVLatestPrefix(change, owner, generation, domain, prefix) {
			return nil
		}
		if earliest == nil {
			earliest = make(map[string]earliestHistoryPrev)
		} else if cur, exists := earliest[string(change.Key)]; exists && !changeEarlierThanPrev(change, cur) {
			return nil
		}
		var prev []byte
		if change.PrevExists {
			prev = append([]byte(nil), change.Prev...)
		}
		earliest[string(change.Key)] = earliestHistoryPrev{
			txNum:      change.TxNum,
			blockNum:   change.BlockNum,
			seq:        change.Seq,
			prevExists: change.PrevExists,
			prev:       prev,
		}
		return nil
	}
	if r.coldHistory != nil && targetTxNum != ^uint64(0) {
		if firstCold, ok := r.coldHistory.(StateDomainChangeColdFirstPrefixHistory); ok {
			coldFirst, err := firstCold.FindFirstStateDomainChangesByPrefix(r.coldHistoryContext(), targetTxNum+1, headTxNum, owner, generation, domain, prefix)
			if err != nil {
				return nil, err
			}
			for _, change := range coldFirst {
				if err := visit(change); err != nil {
					return nil, err
				}
			}
		} else if prefixed, ok := r.coldHistory.(StateDomainChangeColdPrefixHistory); ok {
			if err := prefixed.IterateStateDomainChangesByPrefix(targetTxNum+1, headTxNum, owner, generation, domain, prefix, func(change *rawdb.StateDomainChange) (bool, error) {
				return true, visit(change)
			}); err != nil {
				return nil, err
			}
		} else if err := r.coldHistory.IterateStateDomainChanges(targetTxNum+1, headTxNum, func(change *rawdb.StateDomainChange) (bool, error) {
			return true, visit(change)
		}); err != nil {
			return nil, err
		}
	}
	if r.hotHistory != nil {
		if r.hotHistoryBounded {
			hotFrom, hotTo, hotMinTx, needHot, err := r.hotHistoryRangeAfterCold(targetTxNum, headTxNum)
			if err != nil {
				return nil, err
			}
			if needHot {
				hotFirst, err := r.hotHistory.FirstChangesByPrefix(
					r.ctx, hotFrom, hotTo, targetTxNum, headTxNum, owner, generation, domain, prefix,
					func(key []byte) bool {
						if hotMinTx == 0 || earliest == nil {
							return false
						}
						cur, ok := earliest[string(key)]
						return ok && cur.txNum < hotMinTx
					},
				)
				if err != nil {
					return nil, err
				}
				for _, change := range hotFirst {
					if err := visit(change); err != nil {
						return nil, err
					}
				}
			}
		} else {
			toBlock := r.headNum
			if _, hbTo, ok := r.hotHistory.Bounds(); ok && hbTo > toBlock {
				toBlock = hbTo
			}
			hotFirst, err := r.hotHistory.FirstChangesByPrefix(r.ctx, 0, toBlock, targetTxNum, headTxNum, owner, generation, domain, prefix, nil)
			if err != nil {
				return nil, err
			}
			for _, change := range hotFirst {
				if err := visit(change); err != nil {
					return nil, err
				}
			}
		}
	} else if r.db != nil {
		if r.hotHistoryBounded {
			hotFrom, hotTo, hotMinTx, needHot, err := r.hotHistoryRangeAfterCold(targetTxNum, headTxNum)
			if err != nil {
				return nil, err
			}
			if needHot {
				hotFirst, err := rawdb.ReadFirstStateDomainChangesByPrefixBlockRangeContext(
					r.ctx, r.db, hotFrom, hotTo, targetTxNum, headTxNum, owner, generation, domain, prefix,
					func(key []byte) bool {
						if hotMinTx == 0 || earliest == nil {
							return false
						}
						cur, ok := earliest[string(key)]
						return ok && cur.txNum < hotMinTx
					},
				)
				if err != nil {
					return nil, err
				}
				for _, change := range hotFirst {
					if err := visit(change); err != nil {
						return nil, err
					}
				}
			}
		} else {
			if err := r.iterateHotStateDomainChangesByPrefix(targetTxNum, headTxNum, owner, generation, domain, prefix, func(change *rawdb.StateDomainChange) (bool, error) {
				return true, visit(change)
			}); err != nil {
				return nil, err
			}
		}
	}
	return earliest, nil
}

func (r *PersistentHistoryReader) collectStateDomainChangesByPrefix(targetTxNum, headTxNum uint64, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte) ([]*rawdb.StateDomainChange, error) {
	if r == nil || targetTxNum >= headTxNum {
		return nil, nil
	}
	if err := r.contextError(); err != nil {
		return nil, err
	}
	match := func(change *rawdb.StateDomainChange) bool {
		return historyStateDomainChangeMatchesKVLatestPrefix(change, owner, generation, domain, prefix)
	}
	seen := make(map[stateDomainChangeKey]struct{})
	var changes []*rawdb.StateDomainChange
	add := func(change *rawdb.StateDomainChange) error {
		if err := r.contextError(); err != nil {
			return err
		}
		if change == nil || change.TxNum <= targetTxNum || change.TxNum > headTxNum || !match(change) {
			return nil
		}
		key := makeStateDomainChangeKey(change)
		if _, ok := seen[key]; ok {
			return nil
		}
		seen[key] = struct{}{}
		changes = append(changes, cloneHistoryDomainChange(change))
		return nil
	}
	if err := r.iterateHotStateDomainChangesByPrefix(targetTxNum, headTxNum, owner, generation, domain, prefix, func(change *rawdb.StateDomainChange) (bool, error) {
		return true, add(change)
	}); err != nil {
		return nil, err
	}
	if r.coldHistory != nil && targetTxNum != ^uint64(0) {
		if prefixed, ok := r.coldHistory.(StateDomainChangeColdPrefixHistory); ok {
			if err := prefixed.IterateStateDomainChangesByPrefix(targetTxNum+1, headTxNum, owner, generation, domain, prefix, func(change *rawdb.StateDomainChange) (bool, error) {
				return true, add(change)
			}); err != nil {
				return nil, err
			}
		} else if err := r.coldHistory.IterateStateDomainChanges(targetTxNum+1, headTxNum, func(change *rawdb.StateDomainChange) (bool, error) {
			return true, add(change)
		}); err != nil {
			return nil, err
		}
	}
	sortStateDomainChanges(changes)
	return changes, nil
}

func (r *PersistentHistoryReader) iterateHotStateDomainChangesByKey(targetTxNum, headTxNum uint64, flatDomain rawdb.StateFlatDomain, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	if r == nil || targetTxNum >= headTxNum {
		return nil
	}
	if r.hotHistory != nil {
		fromBlock := r.hotHistoryFromBlock
		toBlock := r.hotHistoryToBlock
		if !r.hotHistoryBounded {
			fromBlock = 0
			toBlock = r.headNum
			if _, hbTo, ok := r.hotHistory.Bounds(); ok && hbTo > toBlock {
				toBlock = hbTo
			}
		}
		return r.hotHistory.IterateChangesByKey(r.ctx, fromBlock, toBlock, targetTxNum, headTxNum, flatDomain, owner, generation, domain, key, fn)
	}
	cfg, err := stateDomainHistoryConfig()
	if err != nil {
		return err
	}
	if r.hotHistoryBounded && cfg.IterateHotHistoryBlockRange != nil {
		return cfg.IterateHotHistoryBlockRange(r.db, r.hotHistoryFromBlock, r.hotHistoryToBlock, targetTxNum, headTxNum, flatDomain, owner, generation, domain, key, fn)
	}
	if cfg.IterateHotHistoryChanges == nil {
		return ErrStateDomainHistoryUnavailable
	}
	return cfg.IterateHotHistoryChanges(r.db, targetTxNum, headTxNum, flatDomain, owner, generation, domain, key, fn)
}

func (r *PersistentHistoryReader) iterateHotStateDomainChangesByPrefix(targetTxNum, headTxNum uint64, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	if r == nil || targetTxNum >= headTxNum {
		return nil
	}
	if r.hotHistory != nil {
		fromBlock := r.hotHistoryFromBlock
		toBlock := r.hotHistoryToBlock
		if !r.hotHistoryBounded {
			fromBlock = 0
			toBlock = r.headNum
			if _, hbTo, ok := r.hotHistory.Bounds(); ok && hbTo > toBlock {
				toBlock = hbTo
			}
		}
		return r.hotHistory.IterateChangesByPrefix(r.ctx, fromBlock, toBlock, targetTxNum, headTxNum, owner, generation, domain, prefix, fn)
	}
	cfg, err := stateDomainHistoryConfig()
	if err != nil {
		return err
	}
	if r.hotHistoryBounded && cfg.IterateHotHistoryPrefixBlockRange != nil {
		return cfg.IterateHotHistoryPrefixBlockRange(r.db, r.hotHistoryFromBlock, r.hotHistoryToBlock, targetTxNum, headTxNum, owner, generation, domain, prefix, fn)
	}
	if cfg.IterateHotHistoryPrefix == nil {
		return ErrStateDomainHistoryUnavailable
	}
	return cfg.IterateHotHistoryPrefix(r.db, targetTxNum, headTxNum, owner, generation, domain, prefix, fn)
}

func historyStateDomainChangeMatchesKVLatestPrefix(change *rawdb.StateDomainChange, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte) bool {
	return change != nil &&
		change.FlatDomain == rawdb.StateFlatDomainKVLatest &&
		change.Owner == owner &&
		change.Generation == generation &&
		change.Domain == domain &&
		bytes.HasPrefix(change.Key, prefix)
}

func historyStateDomainChangeMatchesKVGeneration(change *rawdb.StateDomainChange, owner tcommon.Address) bool {
	return change != nil &&
		change.FlatDomain == rawdb.StateFlatDomainKVGeneration &&
		change.Owner == owner
}

func mergeStateDomainChangeSets(sets ...[]*rawdb.StateDomainChange) []*rawdb.StateDomainChange {
	seen := make(map[stateDomainChangeKey]struct{})
	var out []*rawdb.StateDomainChange
	for _, changes := range sets {
		for _, change := range changes {
			if change == nil {
				continue
			}
			key := makeStateDomainChangeKey(change)
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			out = append(out, change)
		}
	}
	sortStateDomainChanges(out)
	return out
}

func sortStateDomainChanges(changes []*rawdb.StateDomainChange) {
	sort.Slice(changes, func(i, j int) bool {
		return stateDomainChangeLess(changes[i], changes[j])
	})
}

func stateDomainChangeLess(a, b *rawdb.StateDomainChange) bool {
	if a.TxNum != b.TxNum {
		return a.TxNum < b.TxNum
	}
	if a.BlockNum != b.BlockNum {
		return a.BlockNum < b.BlockNum
	}
	return a.Seq < b.Seq
}

type stateDomainChangeKey struct {
	blockNum   uint64
	txNum      uint64
	seq        uint64
	flatDomain rawdb.StateFlatDomain
	owner      tcommon.Address
	generation uint64
	domain     kvdomains.KVDomain
	key        string
}

func makeStateDomainChangeKey(change *rawdb.StateDomainChange) stateDomainChangeKey {
	return stateDomainChangeKey{
		blockNum:   change.BlockNum,
		txNum:      change.TxNum,
		seq:        change.Seq,
		flatDomain: change.FlatDomain,
		owner:      change.Owner,
		generation: change.Generation,
		domain:     change.Domain,
		key:        string(change.Key),
	}
}

func previousStateDomainValue(change *rawdb.StateDomainChange) ([]byte, bool) {
	if change == nil || !change.PrevExists {
		return nil, false
	}
	return append([]byte(nil), change.Prev...), true
}

func previousTxNum(txNum uint64) uint64 {
	if txNum == 0 {
		return 0
	}
	return txNum - 1
}

func cloneHistoryDomainChange(in *rawdb.StateDomainChange) *rawdb.StateDomainChange {
	if in == nil {
		return nil
	}
	out := *in
	out.Key = append([]byte(nil), in.Key...)
	out.Prev = append([]byte(nil), in.Prev...)
	out.Next = append([]byte(nil), in.Next...)
	return &out
}

func (r *PersistentHistoryReader) stateDomainHistoryAvailable() (bool, error) {
	if r == nil || r.headNum == 0 {
		return false, nil
	}
	_, ok, err := r.stateTxRangeForBlock(r.headNum)
	return ok, err
}

func (r *PersistentHistoryReader) stateTxNumAtBlockEnd(blockNum uint64) (uint64, error) {
	row, ok, err := r.stateTxRangeForBlock(blockNum)
	if err != nil {
		return 0, err
	}
	if ok {
		if row.EndTxNum < row.BeginTxNum {
			return 0, errors.New("state history: invalid stored state tx range")
		}
		return row.EndTxNum, nil
	}
	if blockNum > 0 {
		_, coldHasTxRange := r.coldHistory.(StateDomainChangeColdTxRange)
		if r.hotHistory != nil || coldHasTxRange {
			return 0, fmt.Errorf("%w: state tx range missing for block %d", ErrStateDomainHistoryUnavailable, blockNum)
		}
	}
	return blockNum, nil
}

func (r *PersistentHistoryReader) stateTxRangeForBlock(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	if r == nil {
		return nil, false, nil
	}
	if err := r.contextError(); err != nil {
		return nil, false, err
	}
	if cached, ok := r.txRanges[blockNum]; ok {
		if !cached.ok {
			return nil, false, nil
		}
		row := cached.row
		return &row, true, nil
	}
	if r.hotHistory != nil {
		if row, ok, err := r.hotHistory.ReadStateTxRange(blockNum); err != nil {
			return nil, false, err
		} else if ok {
			r.txRanges[blockNum] = stateTxRangeCacheEntry{row: *row, ok: true}
			copy := *row
			return &copy, true, nil
		}
	} else if row, ok, err := snapshots.StateDomainHistoryTxRangeForBlock(r.db, blockNum); err != nil {
		return nil, false, err
	} else if ok {
		r.txRanges[blockNum] = stateTxRangeCacheEntry{row: *row, ok: true}
		copy := *row
		return &copy, true, nil
	}
	// Genesis allocation is materialized at txNum zero, before the first
	// post-genesis StateTxRange. Honor an explicit hot row above, but do not
	// search every immutable history segment to rediscover its absence.
	if blockNum == 0 {
		r.txRanges[blockNum] = stateTxRangeCacheEntry{}
		return nil, false, nil
	}
	if cold, ok := r.coldHistory.(StateDomainChangeColdTxRange); ok {
		var row *rawdb.StateTxRange
		var found bool
		var err error
		if contextual, ok := r.coldHistory.(StateDomainChangeColdTxRangeContext); ok {
			row, found, err = contextual.StateTxRangeForBlockContext(r.ctx, blockNum)
		} else {
			row, found, err = cold.StateTxRangeForBlock(blockNum)
		}
		if err != nil {
			return nil, false, err
		}
		if found {
			r.txRanges[blockNum] = stateTxRangeCacheEntry{row: *row, ok: true}
			copy := *row
			return &copy, true, nil
		}
	}
	r.txRanges[blockNum] = stateTxRangeCacheEntry{}
	return nil, false, nil
}

// readCodeLive avoids hydrating split account domains for code-only lookups.
func (r *PersistentHistoryReader) readCodeLive(addr tcommon.Address) ([]byte, error) {
	if live, ok := r.live.(LiveContractCodeReader); ok {
		return live.GetCodeStrict(addr)
	}
	if r.live != nil {
		entry, err := r.readAccountAndCodeLive(addr)
		return entry.code, err
	}
	latest, err := r.latestAtHead()
	if err != nil {
		return nil, err
	}
	envelope, ok, err := decodeHotAccountEnvelope(latest, addr)
	if err != nil || !ok {
		return nil, err
	}
	code, err := r.readCodeByHashAtBlock(envelope.CodeHash, r.headNum)
	if err != nil {
		return nil, fmt.Errorf("read live code %x for %s: %w", envelope.CodeHash, addr.Hex(), err)
	}
	return code, nil
}

func (r *PersistentHistoryReader) readAccountAndCodeLive(addr tcommon.Address) (accountCacheEntry, error) {
	if r.live != nil {
		acc := r.live.GetAccount(addr)
		if errReader, ok := r.live.(interface{ Error() error }); ok {
			if err := errReader.Error(); err != nil {
				return accountCacheEntry{}, err
			}
		}
		if acc == nil {
			// No live account means "no code either" — contract code is
			// selected by the account envelope and cleared together with
			// SELFDESTRUCT+DeleteAccount in StateDB.Commit().
			return accountCacheEntry{}, nil
		}
		var code []byte
		if live, ok := r.live.(LiveContractCodeReader); ok {
			var err error
			code, err = live.GetCodeStrict(addr)
			if err != nil {
				return accountCacheEntry{}, err
			}
		} else if live, ok := r.live.(LiveContractReader); ok {
			code = live.GetCode(addr)
		}
		if len(code) == 0 {
			code = nil
		}
		return accountCacheEntry{account: acc, code: code}, nil
	}

	latest, err := r.latestAtHead()
	if err != nil {
		return accountCacheEntry{}, err
	}
	envelope, ok, err := readFlatAccountLatestEnvelopeWithReader(latest, addr)
	if err != nil {
		return accountCacheEntry{}, fmt.Errorf("read live account latest %s: %w", addr.Hex(), err)
	}
	if !ok {
		return accountCacheEntry{}, nil
	}
	acc, err := types.UnmarshalAccountStorageCoreV4(envelope.AccountProto, addr)
	if err != nil {
		return accountCacheEntry{}, fmt.Errorf("decode live account proto %s: %w", addr.Hex(), err)
	}
	if err := r.materializeHeadAccountAuxFromLatest(latest, acc.Proto(), addr, envelope.AccountKVGeneration, accountSplitDomains[:]); err != nil {
		return accountCacheEntry{}, err
	}
	var code []byte
	if envelope.CodeHash != (tcommon.Hash{}) {
		hotCode, err := r.readCodeByHashAtBlock(envelope.CodeHash, r.headNum)
		if err != nil {
			return accountCacheEntry{}, fmt.Errorf("read live code %x for %s: %w", envelope.CodeHash, addr.Hex(), err)
		}
		code = hotCode
	}
	if len(code) == 0 {
		code = nil
	}
	return accountCacheEntry{account: acc, code: code}, nil
}

// readStorageLive reads the current on-disk slot value for (addr, slot).
// Returns the zero hash when the slot is empty.
func (r *PersistentHistoryReader) readStorageLive(addr tcommon.Address, slot tcommon.Hash) (tcommon.Hash, error) {
	if live, ok := r.live.(LiveContractStateReader); ok {
		return live.GetStateStrict(addr, slot)
	}
	if live, ok := r.live.(LiveContractReader); ok {
		return live.GetState(addr, slot), nil
	}
	latest, err := r.latestAtHead()
	if err != nil {
		return tcommon.Hash{}, err
	}
	return readFlatStorageLatestWithReader(latest, addr, slot)
}

func readFlatStorageLatest(db ethdb.KeyValueReader, addr tcommon.Address, slot tcommon.Hash) (tcommon.Hash, error) {
	return readFlatStorageLatestWithReader(defaultHotLatest(db), addr, slot)
}

func readFlatStorageLatestWithReader(latest hotStateLatestReader, addr tcommon.Address, slot tcommon.Hash) (tcommon.Hash, error) {
	envelope, ok, err := readFlatAccountLatestEnvelopeWithReader(latest, addr)
	if err != nil || !ok {
		return tcommon.Hash{}, err
	}
	read := func(domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
		return latest.KVLatest(addr, envelope.AccountKVGeneration, domain, key)
	}
	return readStorageRows(addr, slot, "live storage value", read)
}

// readStorageRows probes the optimized key in the selected state view. Only
// writes under a storage-optimization proposal create 48-byte rows. The
// historical view removes later rows before the lookup, so pre-activation
// queries naturally use the legacy key. A present zero row stops fallback.
func readStorageRows(addr tcommon.Address, slot tcommon.Hash, context string, read func(kvdomains.KVDomain, []byte) ([]byte, bool, error)) (tcommon.Hash, error) {
	var meta *contractpb.SmartContract
	data, ok, err := read(kvdomains.ContractMetadata, contractMetaKVKey)
	if err != nil {
		return tcommon.Hash{}, err
	}
	if ok {
		if len(data) == 0 {
			return tcommon.Hash{}, fmt.Errorf("decode contract metadata for storage key %s (%s): empty value", addr.Hex(), context)
		}
		meta = new(contractpb.SmartContract)
		if err := statecodec.Unmarshal(data, meta); err != nil {
			return tcommon.Hash{}, fmt.Errorf("decode contract metadata for storage key %s (%s): %w", addr.Hex(), context, err)
		}
	}
	return readStorageRowsWithMetadata(addr, slot, context, meta, read)
}

func readStorageRowsWithMetadata(addr tcommon.Address, slot tcommon.Hash, context string, meta *contractpb.SmartContract, read func(kvdomains.KVDomain, []byte) ([]byte, bool, error)) (tcommon.Hash, error) {
	raw, ok, err := read(kvdomains.ContractStorage, OptimizedStorageRowKey(addr, slot, meta))
	if err != nil {
		return tcommon.Hash{}, err
	}
	if !ok {
		legacy := javaStorageRowKey(addr, slot, meta)
		raw, _, err = read(kvdomains.ContractStorage, legacy[:])
		if err != nil {
			return tcommon.Hash{}, err
		}
	}
	return decodeStorageValueHash(context, raw)
}

func readFlatAccountLatestEnvelope(db ethdb.KeyValueReader, addr tcommon.Address) (*StateAccountV3, bool, error) {
	return readFlatAccountLatestEnvelopeWithReader(defaultHotLatest(db), addr)
}

func readFlatAccountLatestEnvelopeWithReader(latest hotStateLatestReader, addr tcommon.Address) (*StateAccountV3, bool, error) {
	return decodeHotAccountEnvelope(latest, addr)
}
