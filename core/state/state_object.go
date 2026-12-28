package state

import (
	"bytes"
	"math"
	"sync"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

// kvDirtyMapPool reuses the per-account dirty-KV hash table across commit
// intervals. Values and composite keys still have commit/journal ownership of
// their own backing storage; only the cleared map buckets are pooled.
//
// A transaction can grow a map and then journal-revert most of its entries, so
// len at finalization is not a safe retained-size bound. stateObject tracks the
// high-water mark and drops oversized maps instead of letting sync.Pool keep
// large bucket arrays alive. Keeping the common pool capped at a single
// SwissTable group (<= 8 entries) prevents SystemAccountAddress's large
// delegation batches from handing 512–1024-bucket maps to ordinary accounts
// that only dirty 1–2 KV rows (which otherwise dominate mapIterStart/mapclear).
// SystemAccountAddress uses its own largeKVDirtyMapPool.
const (
	maxPooledKVDirtyEntries      = 8
	maxLargePooledKVDirtyEntries = 1024
)

var (
	kvDirtyMapPool      sync.Pool
	largeKVDirtyMapPool sync.Pool
)

// dirtyStorageMapPool reuses the per-account first-write origin table across
// commit intervals. Keys and values contain no pointers, and commit planning
// consumes every origin before finalize releases the cleared buckets.
//
// Track the high-water mark because a reverted transaction may shrink the map
// before commit. Dropping unusually large maps prevents a single storage-heavy
// contract from becoming the pool's retained steady-state footprint.
const maxPooledDirtyStorageEntries = 1024

var dirtyStorageMapPool sync.Pool

// storageMapPool reuses the private per-stateObject SLOAD cache after the
// object is evicted, deleted, or its oversized cache is discarded. Account
// references exposed outside StateDB do not expose this map, so detaching it
// from the stateObject before clearing makes reuse ownership-safe.
//
// Storage-heavy contracts can touch thousands of unique mapping slots. Retain
// only modest cache maps so the pool reduces ordinary account churn without
// pinning large hash tables after an exceptional block.
const maxPooledStorageEntries = 512

var storageMapPool sync.Pool

// legacyStorageRowMapPool reuses the per-stateObject physical legacy storage
// cache across commit intervals and object evictions. Entries are keyed by the
// 32-byte physical ContractStorage row key and hold immutable pre-block durable
// values (never uncommitted writes), updated only at successful Commit.
var legacyStorageRowMapPool sync.Pool

// legacyPhysicalRow is a 37-byte pointer-free (100% noscan) physical row cache
// entry so large hot-contract maps (e.g. USDT / JustSwap) add zero GC mark
// scan overhead and zero pointer write barriers. Rare non-32-byte legacy row
// values (<0.0001% of rows) live in stateObject.legacyStorageNon32.
// txTagLo/txTagHi store the 16-bit transaction tag of the most recent read so
// same-transaction double reads (e.g. explicit SLOAD followed by SSTORE energy
// pricing read) do not mark one-shot cold writes as hot.
type legacyPhysicalRow struct {
	value    tcommon.Hash
	exists   bool
	before32 bool
	hot      bool
	txTagLo  uint8
	txTagHi  uint8
}

func (r legacyPhysicalRow) txTag() uint16 {
	return uint16(r.txTagLo) | (uint16(r.txTagHi) << 8)
}

func (r legacyPhysicalRow) withTxTag(tag uint16) legacyPhysicalRow {
	r.txTagLo = uint8(tag)
	r.txTagHi = uint8(tag >> 8)
	return r
}

// stateObjectPool is the GC-sensitive fallback for detached stateObjects that
// do not belong to a shared Database, plus Database-pool overflow.
//
// Only wrappers that have never escaped through GetOrCreateAccount enter the
// pool. AccountReference/GetAccount expose *types.Account rather than the
// wrapper, so clearing the wrapper does not mutate those externally retained
// account values.
var stateObjectPool = sync.Pool{
	New: func() any { return new(stateObject) },
}

// maxDatabaseStateObjectPool bounds wrappers retained across StateDB/range
// lifetimes. Four thousand wrappers cover large adjacent-block working sets
// while keeping the retained wrapper storage below two MiB.
const maxDatabaseStateObjectPool = 4096

// storageOrigin is the durable value observed before a slot's first write in
// the current commit interval. SetState already has to load that value for
// SSTORE semantics, so retaining it lets commit planning avoid reading the
// same flat-latest row again. loaded distinguishes a known absent row from the
// fallback entries produced by direct stateObject tests/helpers.
type storageOrigin struct {
	value              tcommon.Hash
	exists             bool
	loaded             bool
	reconciledOpt      bool
	reconciledAddrHash tcommon.Hash
	rowKey             tcommon.Hash
	hasRowKey          bool
	// Noncanonical-width (1..31B nonzero) and semantic-zero rows retain their
	// exact physical pre-image so MuHash removal matches persisted bytes.
	physical *storagePhysicalBefore
}

type storagePhysicalBefore struct {
	value  []byte
	exists bool
}

// storageSlot keeps the cached StorageRow value and java-tron row-existence
// bit under one hash-table entry. Keeping these in separate maps duplicated
// every 32-byte storage key and paid two map lookups on each hit/write. Storage
// is the largest live StateDB heap consumer during range sync, so the combined
// entry materially shrinks both the retained working set and GC scan surface.
type storageSlot struct {
	value  tcommon.Hash
	exists bool
	// Cold semantic-zero provenance: 0 unknown, 1 physically absent,
	// 2 present-empty, 3..34 present zero with length marker-2. This costs
	// one byte per cached slot and avoids a second read for a known miss.
	physicalZero uint8
	// Nonzero physical width provenance: 0 means canonical 32 bytes (or
	// unknown), 1..31 means the durable legacy row stored the exact big-endian
	// suffix value[32-physicalNonZeroLen:]. Fits in existing struct padding.
	physicalNonZeroLen uint8
	// Second-chance CLOCK bit for trimStorage (fits in existing struct padding).
	hot bool
	// Transaction tag of last observation so intra-tx repeats count once.
	txTag uint16
}

// Bitmask tracking which Account protobuf fields were modified locally on a
// stateObject since load/commit.
const (
	localAccFieldAccountType uint32 = 1 << iota
	localAccFieldBalance
	localAccFieldAllowance
	localAccFieldLatestWithdrawTime
	localAccFieldNetUsage
	localAccFieldLatestOperationTime
	localAccFieldLatestConsumeTime
	localAccFieldFreeNetUsage
	localAccFieldLatestConsumeFreeTime
	localAccFieldNetWindow
	localAccFieldIsWitness
	localAccFieldOldTronPower
	localAccFieldAccountName
	localAccFieldAccountId
	localAccFieldCreateTime
	localAccFieldAssetIssued
	localAccFieldDelegatedV1Bandwidth
	localAccFieldAcquiredDelegatedV1Bandwidth
	localAccFieldDelegatedV2Bandwidth
	localAccFieldAcquiredDelegatedV2Bandwidth
	localAccFieldKVReset
	localAccFieldFull
)

// stateObject represents an in-memory account with dirty tracking.
type stateObject struct {
	address tcommon.Address
	account *types.Account
	// wrapperEscaped is set when GetOrCreateAccount returns this private wrapper
	// to a caller. Preserve such a stale wrapper after cache eviction rather than
	// reusing its identity for an unrelated address that the caller could then
	// observe through its exported Account method.
	wrapperEscaped bool
	// cacheTouched records membership in StateDB.touchedStateObjects for the
	// current block. StateDB keeps the preceding four blocks' account working sets
	// across successful commits; the bit makes repeated hot-path lookups a
	// predictable branch instead of a map insertion on every access.
	cacheTouched bool
	// cacheGeneration identifies the most recent committed-block working set
	// that referenced this object. It lets the bounded generational cache skip
	// an older duplicate address after the account was reused by a newer block.
	cacheGeneration uint64
	// accountProto caches the deterministic protobuf bytes for the current
	// account value. It is populated when history/commit serialization already
	// pays that cost and invalidated before every account mutation. Keeping it
	// on the object lets the next transaction touching a hot account reuse the
	// previous transaction's post-image as its pre-image without sorting all
	// protobuf map fields again.
	accountProto []byte
	// accountProtoLoaded marks bytes borrowed from the flat account envelope at
	// first load. They are useful as a same-block journal pre-image, but an
	// untouched read-only account must not retain a second full representation
	// for the rest of a long range import. StateDB clears still-marked entries at
	// the successful commit boundary; any mutation invalidates the marker.
	accountProtoLoaded bool
	dirty              bool
	// accountDirty tracks protobuf-account envelope changes separately from
	// rooted KV/storage/code changes so net-zero KV overlays can skip account
	// trie updates at commit.
	accountDirty       bool
	localAccountFields uint32
	// blockStartLatest caches the pre-block flat AccountLatest envelope bytes
	// when hydrated or committed on a reused StateDB so DomainCommitmentState can
	// record account before-images without re-reading blockbuffer or Pebble.
	// blockStartLatestAliased marks slices carved from a block commit's shared
	// valueArena; demoting such an object into cleanAccountCache clones small
	// envelopes so a cached account never pins an entire commit arena.
	blockStartLatest        []byte
	blockStartLatestExists  bool
	blockStartLatestLoaded  bool
	blockStartLatestAliased bool
	// Split account fields are materialized only for full Account responses or
	// the typed mutators that need them.
	accountMapsLoaded        bool
	accountPermissionsLoaded bool
	// overrideClearedStorage is set only on disposable RPC debug_traceCall
	// state copies when a caller supplies a full-storage stateOverrides map.
	overrideClearedStorage bool
	// accountPermissionPoint caches the last permission id resolved through the
	// split-domain point path. Transaction validation repeatedly requests the
	// same owner permission for hot accounts across adjacent blocks; retaining
	// one read-only decoded row avoids reopening and unmarshaling it each time
	// without materializing the complete permission set.
	accountPermissionPoint       *corepb.Permission
	accountPermissionPointID     int32
	accountPermissionPointLoaded bool
	// witnessPermissionSigner caches the point-read block-signing address.
	// Only 27 active SR accounts normally serve thousands of consecutive
	// header checks, so retaining this scalar avoids reopening the flat latest
	// row through blockbuffer/Pebble for every block.
	witnessPermissionSigner        tcommon.Address
	witnessPermissionSignerLoaded  bool
	accountVotesLoaded             bool
	accountStakeV2Loaded           bool
	accountFrozenSupplyLoaded      bool
	accountResourceLoaded          bool
	accountResourceRaw             []byte
	accountResourceRawExists       bool
	accountResourceRawLoaded       bool
	accountFrozenBandwidthLoaded   bool
	accountFrozenBandwidthMode     uint8
	accountFrozenBandwidthMissMask uint8
	accountFrozenBandwidthPoints   *accountFrozenBandwidthPointCache
	accountTronPowerLoaded         bool
	// trc10Point caches the last durable TRC10 balance point-read for this
	// account. TransferAsset validation, bandwidth charging, execution, and the
	// balance mutator otherwise reopen the same flat-latest row several times in
	// one transaction. Other account-auxiliary reads deliberately do not evict
	// it because TransferAsset bandwidth accounting touches usage/time rows
	// between validation and execution. A dirty overlay always takes precedence;
	// releaseKVDirty clears this durable pre-image after a successful commit.
	trc10PointDomain kvdomains.KVDomain
	trc10PointKey    string
	trc10PointValue  int64
	trc10PointExists bool
	trc10PointLoaded bool
	// accountFrozenBandwidthCanonicalPooled marks Account.Frozen as backed by a
	// one-element array borrowed from the canonical V1 bandwidth cache pool.
	accountFrozenBandwidthCanonicalPooled bool
	// FrozenV2 uses three point-addressable resource keys. Resource accounting
	// reads BANDWIDTH more than once per transaction, so retain typed point-read
	// results without materializing the unrelated V2 unfreeze queue.
	accountFrozenV2PointLoaded  uint8
	accountFrozenV2PointExists  uint8
	accountFrozenV2PointAmounts [3]int64
	deleted                     bool
	created                     bool

	// Contract fields
	code                []byte                    // contract bytecode
	codeHash            tcommon.Hash              // Keccak-256 hash of the code
	codeDirty           bool                      // true if code was modified
	codeReadOnly        []byte                    // private immutable cache-backed bytecode for read-only VM execution
	codeReadOnlyHash    tcommon.Hash              // codeHash matching codeReadOnly
	contractMeta        *contractpb.SmartContract // contract metadata
	contractMetaEncoded []byte                    // immutable serialized bytes of last typed SetContract(non-nil) while contractMetaDirty is true
	contractMetaDirty   bool                      // true if contractMeta was modified
	// contractRuntime caches the scalar metadata and storage-key layout decoded
	// directly from the committed wire value. Ordinary VM execution does not
	// need to materialize the embedded ABI graph in SmartContract.
	contractRuntime       ContractRuntimeMetadata
	contractRuntimeLoaded bool
	contractRuntimeExists bool
	// storageKeyPrefix and storageAddrHash cache the java StorageRow
	// address-derived prefix and full address hash. Every slot of one contract
	// shares them, avoiding repeated Keccak hashing on SLOAD/SSTORE and
	// TVMStorage hits. When derived from a materialized contractMeta protobuf,
	// storageLayoutVersion/TrxHash detect in-place caller mutations.
	storageAddrHash            tcommon.Hash
	storageKeyPrefix           [storageKeyPrefixBytes]byte
	storageKeyLayoutCached     bool
	storageKeyHashSlot         bool
	storageLayoutFromMeta      bool
	storageLayoutVersion       int32
	storageLayoutTrxHash       [tcommon.HashLength]byte
	storageLayoutTrxHashLen    uint8
	storage                    map[tcommon.Hash]storageSlot // cached current contract storage and StorageRow existence
	storageHighWater           int
	legacyStorageRows          map[tcommon.Hash]legacyPhysicalRow // cached committed 32-byte physical ContractStorage rows
	legacyStorageRowsHighWater int
	legacyStorageNon32         map[tcommon.Hash][]byte // lazy side-map for rare exists && !before32 legacy rows
	storageCacheHits           uint32
	storageCacheTier           uint8
	demotedSlots               uint32
	demotedSeq                 uint64
	dirtyStorage               map[tcommon.Hash]storageOrigin // slots written this block and their pre-write values
	dirtyStorageHighWater      int
	dirtyStoragePhysIdx        *dirtyStoragePhysicalIndex
	selfDestructed             bool

	// Generic-KV generation is the Erigon-style incarnation number. AccountKVRoot
	// is retained in the envelope as EmptyKVRoot while the flat latest rows carry
	// actual generic-KV content.
	accountKVRoot            tcommon.Hash
	accountKVGeneration      uint64
	accountKVGenerationDirty bool

	// kvDirty holds pending generic-KV writes keyed by string(domainBE2||key).
	kvDirty          map[string]kvEntry
	kvDirtyHighWater int
	kvDirtyLiveCount int
	// Only the system account uses this bounded, private decoded index cache.
	// It is derived from encoded KV, invalidated by mutations, and not copied.
	legacyDelegation *legacyDelegationCache

	// dirtySet is a back-pointer to the owning StateDB's dirtyObjects set. It is
	// set when the object enters the cache (getStateObject / GetOrCreateAccount /
	// Copy) so that markDirty can record this object's address without the
	// StateDB needing to scan. nil for detached objects (none ever mutated).
	dirtySet map[tcommon.Address]struct{}
}

func (s *stateObject) deterministicAccountProto() ([]byte, error) {
	if s == nil || s.account == nil {
		return nil, nil
	}
	if s.accountProto != nil && types.IsAccountStorageCoreV4(s.accountProto) {
		return s.accountProto, nil
	}
	data, err := s.account.MarshalStorageCoreV4(s.address)
	if err != nil {
		return nil, err
	}
	s.accountProto = data
	s.accountProtoLoaded = false
	return data, nil
}

func (s *stateObject) invalidateAccountProto() {
	if s != nil {
		s.accountProto = nil
		s.accountProtoLoaded = false
	}
}

func newStateObject(addr tcommon.Address, acc *types.Account) *stateObject {
	obj := acquireStateObject()
	*obj = stateObject{
		address:       addr,
		account:       acc,
		accountKVRoot: EmptyKVRoot,
	}
	return obj
}

func newEmptyStateObject(addr tcommon.Address) *stateObject {
	obj := acquireStateObject()
	*obj = stateObject{
		address:            addr,
		account:            types.NewAccount(addr, corepb.AccountType_Normal),
		dirty:              true,
		accountDirty:       true,
		localAccountFields: localAccFieldFull,
		created:            true,
		accountKVRoot:      EmptyKVRoot,
	}
	return obj
}

// newRestoredLocalStateObject recreates a minimal local overlay wrapper during
// journal rollback after a durable-absent object was evicted on versioned
// reader unbind, without fabricating created/accountDirty flags.
func newRestoredLocalStateObject(addr tcommon.Address) *stateObject {
	obj := acquireStateObject()
	*obj = stateObject{
		address:                addr,
		account:                types.NewAccount(addr, corepb.AccountType_Normal),
		dirty:                  true,
		blockStartLatestLoaded: true,
		accountKVRoot:          EmptyKVRoot,
	}
	return obj
}

func acquireStateObject() *stateObject {
	// New entries start zeroed and releaseStateObject clears every reused entry
	// before Put. Constructors overwrite the full struct immediately afterward.
	return stateObjectPool.Get().(*stateObject)
}

// clearStateObjectForReuse detaches private reusable maps and clears a wrapper
// that has not escaped. Callers must first remove obj from stateObjects and
// clear every StateDB pointer to it.
func clearStateObjectForReuse(obj *stateObject) bool {
	if obj == nil {
		return false
	}
	obj.releaseStorage()
	obj.releaseLegacyStorageRows()
	obj.releaseDirtyStorage()
	obj.releaseKVDirty()
	obj.legacyDelegation = nil
	if obj.wrapperEscaped {
		obj.storageCacheHits = 0
		obj.storageCacheTier = 0
		obj.demotedSlots = 0
		obj.demotedSeq = 0
		return false
	}
	*obj = stateObject{}
	return true
}

func releaseStateObject(obj *stateObject) {
	if !clearStateObjectForReuse(obj) {
		return
	}
	stateObjectPool.Put(obj)
}

func (db *StateDB) acquireStateObject() *stateObject {
	if db.db != nil {
		return db.db.acquireStateObject()
	}
	return acquireStateObject()
}

func (db *StateDB) newStateObject(addr tcommon.Address, acc *types.Account) *stateObject {
	obj := db.acquireStateObject()
	*obj = stateObject{
		address:       addr,
		account:       acc,
		accountKVRoot: EmptyKVRoot,
	}
	return obj
}

func (db *StateDB) newEmptyStateObject(addr tcommon.Address) *stateObject {
	obj := db.acquireStateObject()
	*obj = stateObject{
		address:            addr,
		account:            types.NewAccount(addr, corepb.AccountType_Normal),
		dirty:              true,
		accountDirty:       true,
		localAccountFields: localAccFieldFull,
		created:            true,
		accountKVRoot:      EmptyKVRoot,
	}
	return obj
}

func (db *StateDB) releaseStateObject(obj *stateObject) {
	db.detachObjectStorageTracking(obj)
	if !clearStateObjectForReuse(obj) {
		return
	}
	if db.db != nil {
		db.db.releaseStateObject(obj)
		return
	}
	stateObjectPool.Put(obj)
}

func (db *Database) acquireStateObject() *stateObject {
	db.stateObjectPoolMu.Lock()
	n := len(db.stateObjectPool)
	if n == 0 {
		db.stateObjectPoolMu.Unlock()
		return acquireStateObject()
	}
	obj := db.stateObjectPool[n-1]
	db.stateObjectPool[n-1] = nil
	db.stateObjectPool = db.stateObjectPool[:n-1]
	db.stateObjectPoolMu.Unlock()
	return obj
}

func (db *Database) releaseStateObject(obj *stateObject) {
	db.stateObjectPoolMu.Lock()
	if len(db.stateObjectPool) < maxDatabaseStateObjectPool {
		db.stateObjectPool = append(db.stateObjectPool, obj)
		db.stateObjectPoolMu.Unlock()
		return
	}
	db.stateObjectPoolMu.Unlock()
	stateObjectPool.Put(obj)
}

// releaseStateObjectMap clears and releases every clean stateObject in m while
// acquiring db.stateObjectPoolMu at most once, avoiding thousands of per-entry
// lock round-trips during cache rotation or clear.
func (s *StateDB) releaseStateObjectMap(m map[tcommon.Address]*stateObject) {
	if len(m) == 0 {
		return
	}
	if s.db == nil {
		for _, obj := range m {
			s.detachObjectStorageTracking(obj)
			clearAccountFrozenBandwidthCache(obj)
			releaseStateObject(obj)
		}
		clear(m)
		return
	}
	var toPool []*stateObject
	for _, obj := range m {
		s.detachObjectStorageTracking(obj)
		clearAccountFrozenBandwidthCache(obj)
		if !clearStateObjectForReuse(obj) {
			continue
		}
		if len(toPool) < maxDatabaseStateObjectPool {
			toPool = append(toPool, obj)
		} else {
			stateObjectPool.Put(obj)
		}
	}
	clear(m)
	if len(toPool) == 0 {
		return
	}
	s.db.stateObjectPoolMu.Lock()
	avail := maxDatabaseStateObjectPool - len(s.db.stateObjectPool)
	if avail > 0 {
		take := min(avail, len(toPool))
		s.db.stateObjectPool = append(s.db.stateObjectPool, toPool[:take]...)
		toPool = toPool[take:]
	}
	s.db.stateObjectPoolMu.Unlock()
	for _, obj := range toPool {
		stateObjectPool.Put(obj)
	}
}

func (s *stateObject) markDirty() {
	s.dirty = true
	if s.dirtySet != nil {
		s.dirtySet[s.address] = struct{}{}
	}
}

func (s *stateObject) ensureStorage() {
	if s.storage != nil {
		return
	}
	if pooled := storageMapPool.Get(); pooled != nil {
		s.storage = pooled.(map[tcommon.Hash]storageSlot)
	} else {
		s.storage = make(map[tcommon.Hash]storageSlot)
	}
}

func (s *stateObject) cacheStorageSlot(key tcommon.Hash, slot storageSlot) {
	s.ensureStorage()
	s.storage[key] = slot
	if len(s.storage) > s.storageHighWater {
		s.storageHighWater = len(s.storage)
	}
}

func (s *stateObject) releaseStorage() {
	storage := s.storage
	highWater := s.storageHighWater
	s.storage = nil
	s.storageHighWater = 0
	if storage == nil {
		return
	}
	if len(storage) > highWater {
		highWater = len(storage)
	}
	clear(storage)
	if highWater <= maxPooledStorageEntries {
		storageMapPool.Put(storage)
	}
}

func (s *stateObject) recordStorageCacheHit() {
	if s != nil && s.storageCacheHits < math.MaxUint32 {
		s.storageCacheHits++
	}
}

// trimStorage enforces the per-contract logical storage cache ceiling with a
// 1-bit second-chance sweep mirroring trimLegacyStorageRows so hot contract
// slots (e.g. USDT post-Proposal-108) survive oversized single-hit waves.
// Evicted keys are optionally sampled into sampleDst for storage observability.
func (s *stateObject) trimStorage(limit int, sampleDst []tcommon.Hash) (evicted int64, sampled int) {
	return s.trimStorageWithKeepCap(limit, limit/2, sampleDst)
}

func shouldCompactStorageMap(curLen, highWater, limit int) bool {
	if curLen == 0 {
		return false
	}
	return highWater > limit*2 || (highWater >= 256 && curLen*4 <= highWater)
}

// compactSparseStorageForDemotion shrinks disproportionately sparse map bucket
// arrays before an idle contract enters cleanAccountCache so retained slot
// counts reflect actual backing map memory.
func (s *stateObject) compactSparseStorageForDemotion() {
	if s == nil {
		return
	}
	if len(s.storage) == 0 {
		s.releaseStorage()
	} else if s.storageHighWater >= 64 && len(s.storage)*2 < s.storageHighWater {
		compact := make(map[tcommon.Hash]storageSlot, len(s.storage))
		for k, slot := range s.storage {
			compact[k] = slot
		}
		s.storage = compact
		s.storageHighWater = len(compact)
	}
	if len(s.legacyStorageRows) == 0 {
		s.releaseLegacyStorageRows()
	} else if s.legacyStorageRowsHighWater >= 64 && len(s.legacyStorageRows)*2 < s.legacyStorageRowsHighWater {
		compact := make(map[tcommon.Hash]legacyPhysicalRow, len(s.legacyStorageRows))
		for k, row := range s.legacyStorageRows {
			compact[k] = row
		}
		s.legacyStorageRows = compact
		s.legacyStorageRowsHighWater = len(compact)
	}
}

// dropNon32LegacyRowsForDemotion removes rare pointer-bearing non-32-byte
// legacy entries before demoting into cleanAccountCache so retained demoted
// storage is strictly 100% pointer-free (noscan).
func (s *stateObject) dropNon32LegacyRowsForDemotion() {
	if s == nil || len(s.legacyStorageNon32) == 0 {
		return
	}
	for k := range s.legacyStorageNon32 {
		delete(s.legacyStorageRows, k)
	}
	s.legacyStorageNon32 = nil
	if len(s.legacyStorageRows) == 0 {
		s.releaseLegacyStorageRows()
	}
}

func (s *stateObject) trimStorageWithKeepCap(limit, keepCap int, sampleDst []tcommon.Hash) (evicted int64, sampled int) {
	storage := s.storage
	if len(storage) <= limit {
		return 0, 0
	}
	for k, slot := range storage {
		if !slot.hot {
			delete(storage, k)
			evicted++
			if sampled < len(sampleDst) {
				sampleDst[sampled] = k
				sampled++
			}
			continue
		}
		slot.hot = false
		storage[k] = slot
	}
	if len(storage) == 0 {
		s.releaseStorage()
		return evicted, sampled
	}
	if keepCap <= 0 {
		keepCap = limit / 2
	}
	if len(storage) > keepCap {
		for k := range storage {
			delete(storage, k)
			evicted++
			if sampled < len(sampleDst) {
				sampleDst[sampled] = k
				sampled++
			}
			if len(storage) <= keepCap {
				break
			}
		}
	}
	if len(storage) == 0 {
		s.releaseStorage()
		return evicted, sampled
	}
	if shouldCompactStorageMap(len(storage), s.storageHighWater, limit) {
		compact := make(map[tcommon.Hash]storageSlot, len(storage))
		for k, slot := range storage {
			compact[k] = slot
		}
		s.storage = compact
		s.storageHighWater = len(compact)
	}
	return evicted, sampled
}

func (s *stateObject) ensureLegacyStorageRows() {
	if s.legacyStorageRows != nil {
		return
	}
	if pooled := legacyStorageRowMapPool.Get(); pooled != nil {
		s.legacyStorageRows = pooled.(map[tcommon.Hash]legacyPhysicalRow)
	} else {
		s.legacyStorageRows = make(map[tcommon.Hash]legacyPhysicalRow)
	}
}

func (s *stateObject) deleteLegacyStorageNon32(key tcommon.Hash) {
	if len(s.legacyStorageNon32) == 0 {
		return
	}
	delete(s.legacyStorageNon32, key)
	if len(s.legacyStorageNon32) == 0 {
		s.legacyStorageNon32 = nil
	}
}

func (s *stateObject) legacyStorageRowNon32(key tcommon.Hash) ([]byte, bool) {
	if len(s.legacyStorageNon32) == 0 {
		return nil, false
	}
	raw, ok := s.legacyStorageNon32[key]
	return raw, ok
}

func (s *stateObject) cacheLegacyStorageRow(key tcommon.Hash, row legacyPhysicalRow) {
	s.ensureLegacyStorageRows()
	s.legacyStorageRows[key] = row
	if len(s.legacyStorageRows) > s.legacyStorageRowsHighWater {
		s.legacyStorageRowsHighWater = len(s.legacyStorageRows)
	}
	s.deleteLegacyStorageNon32(key)
}

func (s *stateObject) cacheLegacyStorageRowNon32(key, value tcommon.Hash, raw []byte, hot bool) {
	s.cacheLegacyStorageRowNon32WithTxTag(key, value, raw, hot, 0)
}

func (s *stateObject) cacheLegacyStorageRowNon32WithTxTag(key, value tcommon.Hash, raw []byte, hot bool, txTag uint16) {
	s.ensureLegacyStorageRows()
	s.legacyStorageRows[key] = legacyPhysicalRow{
		value:    value,
		exists:   true,
		before32: false,
		hot:      hot,
	}.withTxTag(txTag)
	if len(s.legacyStorageRows) > s.legacyStorageRowsHighWater {
		s.legacyStorageRowsHighWater = len(s.legacyStorageRows)
	}
	if s.legacyStorageNon32 == nil {
		s.legacyStorageNon32 = make(map[tcommon.Hash][]byte, 1)
	}
	if raw == nil {
		s.legacyStorageNon32[key] = []byte{}
	} else {
		s.legacyStorageNon32[key] = raw
	}
}

func (s *stateObject) releaseLegacyStorageRows() {
	rows := s.legacyStorageRows
	highWater := s.legacyStorageRowsHighWater
	s.legacyStorageRows = nil
	s.legacyStorageRowsHighWater = 0
	s.legacyStorageNon32 = nil
	if rows == nil {
		return
	}
	if len(rows) > highWater {
		highWater = len(rows)
	}
	clear(rows)
	if highWater <= maxPooledStorageEntries {
		legacyStorageRowMapPool.Put(rows)
	}
}

// trimLegacyStorageRows enforces the per-contract legacy physical row cache
// ceiling with a 1-bit second-chance sweep instead of discarding the entire
// map. Single-hit cold mapping slots are evicted while repeatedly accessed hot
// contract slots survive (demoted to cold for the next cycle). Survivors are
// additionally capped at limit/2 (or keepCap for tiered hot contracts) so
// amortized trim overhead stays O(1), and an empty post-trim map is released
// back to the pool.
func (s *stateObject) trimLegacyStorageRows(limit int) {
	s.trimLegacyStorageRowsWithKeepCap(limit, limit/2)
}

func (s *stateObject) trimLegacyStorageRowsWithKeepCap(limit, keepCap int) {
	rows := s.legacyStorageRows
	if len(rows) <= limit {
		return
	}
	hasNon32 := len(s.legacyStorageNon32) > 0
	for k, row := range rows {
		if !row.hot {
			delete(rows, k)
			if hasNon32 && !row.before32 {
				delete(s.legacyStorageNon32, k)
			}
			continue
		}
		row.hot = false
		rows[k] = row
	}
	if hasNon32 && len(s.legacyStorageNon32) == 0 {
		s.legacyStorageNon32 = nil
		hasNon32 = false
	}
	if len(rows) == 0 {
		s.releaseLegacyStorageRows()
		return
	}
	if keepCap <= 0 {
		keepCap = limit / 2
	}
	if len(rows) > keepCap {
		for k, row := range rows {
			delete(rows, k)
			if hasNon32 && !row.before32 {
				delete(s.legacyStorageNon32, k)
			}
			if len(rows) <= keepCap {
				break
			}
		}
		if hasNon32 && len(s.legacyStorageNon32) == 0 {
			s.legacyStorageNon32 = nil
		}
	}
	if len(rows) == 0 {
		s.releaseLegacyStorageRows()
		return
	}
	if shouldCompactStorageMap(len(rows), s.legacyStorageRowsHighWater, limit) {
		// Go delete() never shrinks a map's backing bucket array. After a
		// single-block spike or sparse trim on a persistently hot contract,
		// copy survivors into a right-sized map so neither heap nor GC retains
		// the oversized table.
		compact := make(map[tcommon.Hash]legacyPhysicalRow, len(rows))
		for k, row := range rows {
			compact[k] = row
		}
		s.legacyStorageRows = compact
		s.legacyStorageRowsHighWater = len(compact)
		if len(s.legacyStorageNon32) > 0 {
			compactNon32 := make(map[tcommon.Hash][]byte, len(s.legacyStorageNon32))
			for k, raw := range s.legacyStorageNon32 {
				compactNon32[k] = raw
			}
			s.legacyStorageNon32 = compactNon32
		}
	}
}

func (s *stateObject) ensureDirtyStorage() {
	if s.dirtyStorage != nil {
		return
	}
	if pooled := dirtyStorageMapPool.Get(); pooled != nil {
		s.dirtyStorage = pooled.(map[tcommon.Hash]storageOrigin)
	} else {
		s.dirtyStorage = make(map[tcommon.Hash]storageOrigin)
	}
}

type dirtyStoragePhysicalIndex struct {
	addrHash        tcommon.Hash
	prefix          [storageKeyPrefixBytes]byte
	hashSlot        bool
	optByHash       map[tcommon.Hash]tcommon.Hash              // Keccak256(addrHash || slot) -> logical slot
	legacyByRow     map[tcommon.Hash]map[tcommon.Hash]struct{} // storageRowKeyWithLayout(slot, prefix, hashSlot) -> logical slots
	legacyByRowCap  map[tcommon.Hash]int                       // peak bucket cardinality for geometric compaction (R20-P3-03)
	legacySingleton map[tcommon.Hash]tcommon.Hash              // O(1) direct singleton logical slot cache (R20-P3-03)
	legacyMaxHeap   map[tcommon.Hash][]tcommon.Hash            // lazy max-heap of logical slots per colliding legacy row (R19-P3-04)
	legacyInsertOps uint64
}

func pushSlotMaxHeap(h []tcommon.Hash, val tcommon.Hash) []tcommon.Hash {
	h = append(h, val)
	for i := len(h) - 1; i > 0; {
		p := (i - 1) >> 1
		if bytes.Compare(h[p][:], h[i][:]) >= 0 {
			break
		}
		h[p], h[i] = h[i], h[p]
		i = p
	}
	return h
}

func siftDownSlotMaxHeap(h []tcommon.Hash, i int, visits *uint64) {
	n := len(h)
	for {
		left := (i << 1) + 1
		if left >= n {
			break
		}
		largest := left
		if right := left + 1; right < n && bytes.Compare(h[right][:], h[left][:]) > 0 {
			largest = right
		}
		if visits != nil {
			*visits++
		}
		if bytes.Compare(h[i][:], h[largest][:]) >= 0 {
			break
		}
		h[i], h[largest] = h[largest], h[i]
		i = largest
	}
}

// maxLegacySlot returns the lexicographically largest logical slot currently
// mapped to rowKey under Go logical dirty-storage commit ordering (bytes.Compare).
// Single-slot buckets resolve in O(1) via legacySingleton; multi-slot colliding
// buckets use a lazily built max-heap with amortized O(log B) winner updates
// and bounded retention (R19-P3-04, R20-P3-03).
func (idx *dirtyStoragePhysicalIndex) maxLegacySlot(rowKey tcommon.Hash, visits *uint64) (tcommon.Hash, bool) {
	if idx == nil || idx.legacyByRow == nil {
		return tcommon.Hash{}, false
	}
	bucket := idx.legacyByRow[rowKey]
	switch len(bucket) {
	case 0:
		return tcommon.Hash{}, false
	case 1:
		if sl, ok := idx.legacySingleton[rowKey]; ok {
			if visits != nil {
				*visits++
			}
			return sl, true
		}
		for sl := range bucket {
			if visits != nil {
				*visits++
			}
			if idx.legacySingleton == nil {
				idx.legacySingleton = make(map[tcommon.Hash]tcommon.Hash, 2)
			}
			idx.legacySingleton[rowKey] = sl
			return sl, true
		}
	}
	h := idx.legacyMaxHeap[rowKey]
	if len(h) == 0 || (len(h) > len(bucket)*4 && len(h) >= 32) || (cap(h) > len(bucket)*4 && cap(h) >= 32) {
		if idx.legacyMaxHeap == nil {
			idx.legacyMaxHeap = make(map[tcommon.Hash][]tcommon.Hash, 2)
		}
		if cap(h) < len(bucket) || (cap(h) > len(bucket)*4 && cap(h) >= 32) {
			h = make([]tcommon.Hash, 0, len(bucket))
		} else {
			h = h[:0]
		}
		for sl := range bucket {
			if visits != nil {
				*visits++
			}
			h = append(h, sl)
		}
		for i := len(h)/2 - 1; i >= 0; i-- {
			siftDownSlotMaxHeap(h, i, visits)
		}
		idx.legacyMaxHeap[rowKey] = h
	}
	for len(h) > 0 {
		top := h[0]
		if visits != nil {
			*visits++
		}
		if _, alive := bucket[top]; alive {
			// R21-P3-01: Shrink oversized backing capacity after repeated
			// max-pops so a shrinking multi-alias bucket never retains an
			// Ω(N) backing slice indefinitely.
			if cap(h) > len(bucket)*4 && cap(h) >= 32 {
				compact := make([]tcommon.Hash, len(h))
				copy(compact, h)
				h = compact
			}
			idx.legacyMaxHeap[rowKey] = h
			return top, true
		}
		last := len(h) - 1
		h[0] = h[last]
		h[last] = tcommon.Hash{}
		h = h[:last]
		if len(h) > 0 {
			siftDownSlotMaxHeap(h, 0, visits)
		}
	}
	delete(idx.legacyMaxHeap, rowKey)
	return tcommon.Hash{}, false
}

func optimizedStorageSlotHash(addrHash, key tcommon.Hash) tcommon.Hash {
	var seed [2 * tcommon.HashLength]byte
	copy(seed[:], addrHash[:])
	copy(seed[tcommon.HashLength:], key[:])
	return tcommon.Keccak256(seed[:])
}

func (s *stateObject) recordDirtyStorageOrigin(key tcommon.Hash, origin storageOrigin) {
	s.ensureDirtyStorage()
	s.dirtyStorage[key] = origin
	if len(s.dirtyStorage) > s.dirtyStorageHighWater {
		s.dirtyStorageHighWater = len(s.dirtyStorage)
	}
	if idx := s.dirtyStoragePhysIdx; idx != nil {
		if idx.optByHash != nil {
			idx.optByHash[optimizedStorageSlotHash(idx.addrHash, key)] = key
		}
		if idx.legacyByRow != nil {
			rowKey := storageRowKeyWithLayout(key, idx.prefix, idx.hashSlot)
			slots := idx.legacyByRow[rowKey]
			if slots == nil {
				slots = make(map[tcommon.Hash]struct{}, 1)
				idx.legacyByRow[rowKey] = slots
			}
			_, already := slots[key]
			slots[key] = struct{}{}
			idx.legacyInsertOps++
			if len(slots) == 1 {
				if idx.legacySingleton == nil {
					idx.legacySingleton = make(map[tcommon.Hash]tcommon.Hash, 2)
				}
				idx.legacySingleton[rowKey] = key
			} else {
				delete(idx.legacySingleton, rowKey)
			}
			if len(slots) > idx.legacyByRowCap[rowKey] {
				if idx.legacyByRowCap == nil {
					idx.legacyByRowCap = make(map[tcommon.Hash]int, 2)
				}
				idx.legacyByRowCap[rowKey] = len(slots)
			}
			if !already && len(idx.legacyMaxHeap) > 0 {
				if h := idx.legacyMaxHeap[rowKey]; len(h) > 0 {
					h = pushSlotMaxHeap(h, key)
					if len(h) > len(slots)*4 && len(h) >= 32 {
						delete(idx.legacyMaxHeap, rowKey)
					} else {
						idx.legacyMaxHeap[rowKey] = h
					}
				}
			}
		}
	}
}

// deleteDirtyStorageOrigin removes key from dirtyStorage and keeps both
// physical reverse indexes (optByHash and legacyByRow) synchronized so
// transient rollbacks and cross-index clears cannot leak stale candidates
// (R11-P3-01).
func (s *stateObject) deleteDirtyStorageOrigin(key tcommon.Hash) {
	if s == nil || len(s.dirtyStorage) == 0 {
		return
	}
	if _, existed := s.dirtyStorage[key]; !existed {
		return
	}
	delete(s.dirtyStorage, key)
	if idx := s.dirtyStoragePhysIdx; idx != nil {
		if idx.optByHash != nil {
			delete(idx.optByHash, optimizedStorageSlotHash(idx.addrHash, key))
		}
		if idx.legacyByRow != nil {
			rowKey := storageRowKeyWithLayout(key, idx.prefix, idx.hashSlot)
			if bucket := idx.legacyByRow[rowKey]; len(bucket) > 0 {
				delete(bucket, key)
				switch len(bucket) {
				case 0:
					delete(idx.legacyByRow, rowKey)
					delete(idx.legacyByRowCap, rowKey)
					delete(idx.legacySingleton, rowKey)
					delete(idx.legacyMaxHeap, rowKey)
				case 1:
					// R20-P3-03(A): Compact sparse singleton buckets back to
					// capacity 1 and cache the sole surviving slot directly for
					// O(1) lookup; drop any stale multi-slot heap.
					var sole tcommon.Hash
					for sl := range bucket {
						sole = sl
					}
					if idx.legacyByRowCap[rowKey] > 1 {
						compact := make(map[tcommon.Hash]struct{}, 1)
						compact[sole] = struct{}{}
						idx.legacyByRow[rowKey] = compact
						if idx.legacyByRowCap == nil {
							idx.legacyByRowCap = make(map[tcommon.Hash]int, 2)
						}
						idx.legacyByRowCap[rowKey] = 1
					}
					if idx.legacySingleton == nil {
						idx.legacySingleton = make(map[tcommon.Hash]tcommon.Hash, 2)
					}
					idx.legacySingleton[rowKey] = sole
					delete(idx.legacyMaxHeap, rowKey)
				default:
					if capHint := idx.legacyByRowCap[rowKey]; capHint >= 16 && len(bucket)*4 <= capHint {
						compact := make(map[tcommon.Hash]struct{}, len(bucket))
						for sl := range bucket {
							compact[sl] = struct{}{}
						}
						idx.legacyByRow[rowKey] = compact
						idx.legacyByRowCap[rowKey] = len(compact)
					}
					// R20-P3-03(B) / R21-P3-01: Enforce lazy-heap length AND
					// backing-capacity bounds during deletion/revert so neither
					// insert+revert loops nor descending max-pops retain Ω(N)
					// heap storage for small live buckets.
					if h := idx.legacyMaxHeap[rowKey]; (len(h) > len(bucket)*4 && len(h) >= 32) || (cap(h) > len(bucket)*4 && cap(h) >= 32) {
						delete(idx.legacyMaxHeap, rowKey)
					}
				}
			}
		}
	}
}

// releaseDirtyStorage detaches the origin table after commit planning has
// consumed it. The stateObject remains observably clean (nil map), while a
// later contract/account can reuse the cleared bucket array.
func (s *stateObject) releaseDirtyStorage() {
	dirty := s.dirtyStorage
	highWater := s.dirtyStorageHighWater
	s.dirtyStorage = nil
	s.dirtyStorageHighWater = 0
	s.dirtyStoragePhysIdx = nil
	if dirty == nil {
		return
	}
	if len(dirty) > highWater {
		highWater = len(dirty)
	}
	clear(dirty)
	if highWater <= maxPooledDirtyStorageEntries {
		dirtyStorageMapPool.Put(dirty)
	}
}

func (s *stateObject) ensureKVDirty() {
	if s.kvDirty == nil {
		if s.address == tcommon.SystemAccountAddress {
			if pooled := largeKVDirtyMapPool.Get(); pooled != nil {
				s.kvDirty = pooled.(map[string]kvEntry)
			} else {
				s.kvDirty = make(map[string]kvEntry, 64)
			}
			return
		}
		if pooled := kvDirtyMapPool.Get(); pooled != nil {
			s.kvDirty = pooled.(map[string]kvEntry)
		} else {
			s.kvDirty = make(map[string]kvEntry)
		}
	}
}

func (s *stateObject) setKVDirty(mapKey string, entry kvEntry) {
	s.invalidateLegacyDelegation(mapKey)
	s.ensureKVDirty()
	if prev, existed := s.kvDirty[mapKey]; existed && !prev.deleted {
		s.kvDirtyLiveCount--
	}
	if !entry.deleted {
		s.kvDirtyLiveCount++
	}
	s.kvDirty[mapKey] = entry
	if len(s.kvDirty) > s.kvDirtyHighWater {
		s.kvDirtyHighWater = len(s.kvDirty)
	}
}

func (s *stateObject) deleteKVDirty(mapKey string) {
	if s == nil || len(s.kvDirty) == 0 {
		return
	}
	if prev, existed := s.kvDirty[mapKey]; existed {
		if !prev.deleted {
			s.kvDirtyLiveCount--
		}
		delete(s.kvDirty, mapKey)
	}
}

func (s *stateObject) hasLiveKVDirty() bool {
	return s != nil && len(s.kvDirty) > 0 && s.kvDirtyLiveCount > 0
}

// releaseKVDirty detaches and clears the dirty map before making its buckets
// available to another account. Callers must first finish every operation that
// borrows map keys or entries (commit plans do so through finalization).
func (s *stateObject) releaseKVDirty() {
	clearTRC10PointCache(s)
	clearAccountResourceRawCache(s)
	dirty := s.kvDirty
	highWater := s.kvDirtyHighWater
	s.kvDirty = nil
	s.kvDirtyHighWater = 0
	s.kvDirtyLiveCount = 0
	if dirty == nil {
		return
	}
	// Directly constructed test/genesis objects may install a map without
	// going through setKVDirty. Current length is still a valid lower bound;
	// the tracked value preserves a larger pre-revert high-water mark.
	if len(dirty) > highWater {
		highWater = len(dirty)
	}
	clear(dirty)
	if s.address == tcommon.SystemAccountAddress {
		if highWater <= maxLargePooledKVDirtyEntries {
			largeKVDirtyMapPool.Put(dirty)
		}
		return
	}
	if highWater <= maxPooledKVDirtyEntries {
		kvDirtyMapPool.Put(dirty)
	}
}

// Account returns the underlying account for direct mutation during genesis setup.
func (s *stateObject) Account() *types.Account { return s.account }

func (s *stateObject) setCode(code []byte) {
	if len(code) == 0 {
		s.code = nil
		// java-tron RepositoryImpl.saveCode always records Hash.sha3(code)
		// once Constantinople is active, including for an empty runtime.  A
		// zero hash means "not recorded"; it is not the hash of empty code.
		s.codeHash = tcommon.Keccak256(nil)
	} else {
		s.code = make([]byte, len(code))
		copy(s.code, code)
		s.codeHash = tcommon.Keccak256(code)
	}
	s.codeDirty = true
	s.codeReadOnly = nil
	s.codeReadOnlyHash = tcommon.Hash{}
	s.markDirty()
}

func (s *stateObject) getStorage(key tcommon.Hash) tcommon.Hash {
	return s.storage[key].value
}

func (s *stateObject) getStorageWithExist(key tcommon.Hash) (tcommon.Hash, bool, bool) {
	return s.getStorageWithExistAtTx(key, 0, false)
}

func (s *stateObject) getStorageWithExistAtTx(key tcommon.Hash, txTag uint16, isDirty bool) (tcommon.Hash, bool, bool) {
	slot, cached := s.storage[key]
	if !cached {
		return tcommon.Hash{}, false, false
	}
	if txTag == 0 {
		if !slot.hot {
			slot.hot = true
			s.storage[key] = slot
		}
	} else if !isDirty && (slot.txTag == 0 || slot.txTag != txTag) {
		slot.hot = true
		slot.txTag = txTag
		s.storage[key] = slot
		s.recordStorageCacheHit()
	}
	return slot.value, slot.exists, true
}

func (s *stateObject) setStorage(key, value tcommon.Hash, exists bool) {
	if _, dirty := s.dirtyStorage[key]; !dirty {
		// Production writes install a loaded origin in SetState before calling
		// here. Keep direct helper calls correct by leaving an explicit fallback
		// entry that makes commit planning use the durable reader.
		s.recordDirtyStorageOrigin(key, storageOrigin{})
	}
	s.setStorageValue(key, value, exists)
}

// setStorageValue updates a slot after StateDB.SetState has already installed
// its durable origin. Keeping that production fast path separate avoids a
// second dirtyStorage lookup on every SSTORE; setStorage retains the defensive
// origin setup used by direct stateObject helpers and tests.
func (s *stateObject) setStorageValue(key, value tcommon.Hash, exists bool) {
	hot := false
	if prev, ok := s.storage[key]; ok {
		hot = prev.hot
	}
	s.cacheStorageSlot(key, storageSlot{value: value, exists: exists, hot: hot})
	s.markDirty()
}

func (s *stateObject) stageKV(domain kvdomains.KVDomain, key, value []byte) {
	s.setKVDirty(kvCompositeKeyString(domain, key), newKVEntry(value, false))
	s.markDirty()
}

func (s *stateObject) stageDeleteKV(domain kvdomains.KVDomain, key []byte) {
	s.setKVDirty(kvCompositeKeyString(domain, key), newKVEntry(nil, true))
	s.markDirty()
}

func (s *stateObject) markSelfDestructed() {
	s.selfDestructed = true
	s.markDirty()
}
