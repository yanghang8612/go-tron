package state

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/metrics"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	statedomains "github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

// kvEntry is one pending account-KV write in the dirty overlay. deleted=true is
// a tombstone; deleted=false means val is present (val may be empty but != nil).
type kvEntry struct {
	val        []byte
	wrapped    []byte
	prev       []byte
	deleted    bool
	prevExists bool
	prevLoaded bool
}

// kvEntryArena amortizes the immutable value and pre-image storage owned by
// the per-block dirty KV overlay. Entries may outlive StateDB finalization when
// an OwnedWriter transfers their slices into blockbuffer, so chunks are never
// pooled or reused. Successful commit merely drops the current-chunk reference;
// every transferred slice keeps its own backing array alive for as long as the
// downstream pipeline needs it.
// Four KiB keeps the live-sync workload close to its logical byte volume while
// still collapsing hundreds of tiny per-entry allocations into only a few
// chunks per block. Larger values receive an exact-size standalone chunk.
const kvEntryArenaChunkSize = 4 << 10

type kvEntryArena struct {
	chunk []byte
}

func (a *kvEntryArena) alloc(size int) []byte {
	if size == 0 {
		return nil
	}
	if cap(a.chunk)-len(a.chunk) < size {
		capacity := kvEntryArenaChunkSize
		if size > capacity {
			capacity = size
		}
		a.chunk = make([]byte, 0, capacity)
	}
	start := len(a.chunk)
	a.chunk = a.chunk[:start+size]
	// Limit capacity so an accidental append cannot overwrite the next entry.
	return a.chunk[start : start+size : start+size]
}

func (a *kvEntryArena) clone(value []byte) []byte {
	if value == nil {
		return nil
	}
	owned := a.alloc(len(value))
	copy(owned, value)
	return owned
}

func (a *kvEntryArena) reset() {
	a.chunk = nil
}

type kvCommitItem struct {
	logicalKey []byte
	entry      kvEntry
	domain     kvdomains.KVDomain
}

type accountKVCommitPlan struct {
	items        []kvCommitItem
	noopItems    int
	noopByDomain [kvDomainStatCount]int
	pooledItems  *[]kvCommitItem
	pooledPlan   bool
}

// Account-KV commit plans live only until the current block's flat writes have
// been flushed. Reuse their item backing arrays across blocks to avoid making
// every dirty account allocate a short-lived sort/work slice. The cap prevents
// one pathological contract from pinning a very large array in sync.Pool.
const maxPooledKVCommitItems = 1024

var accountKVCommitItemsPool = sync.Pool{
	New: func() any {
		items := make([]kvCommitItem, 0, 8)
		return &items
	},
}

var accountKVCommitPlanPool = sync.Pool{
	New: func() any { return new(accountKVCommitPlan) },
}

func borrowAccountKVCommitItems(size int) ([]kvCommitItem, *[]kvCommitItem) {
	if size > maxPooledKVCommitItems {
		return make([]kvCommitItem, 0, size), nil
	}
	itemsPtr := accountKVCommitItemsPool.Get().(*[]kvCommitItem)
	if cap(*itemsPtr) < size {
		*itemsPtr = make([]kvCommitItem, 0, size)
	}
	return (*itemsPtr)[:0], itemsPtr
}

func releaseAccountKVCommitPlan(plan *accountKVCommitPlan) {
	if plan == nil {
		return
	}
	itemsPtr := plan.pooledItems
	if itemsPtr != nil {
		clear(plan.items)
		*itemsPtr = plan.items[:0]
		accountKVCommitItemsPool.Put(itemsPtr)
	}
	pooledPlan := plan.pooledPlan
	*plan = accountKVCommitPlan{}
	if pooledPlan {
		accountKVCommitPlanPool.Put(plan)
	}
}

func releaseAccountKVCommitPlans(plans []*accountCommitPlan) {
	for _, plan := range plans {
		if plan != nil {
			releaseAccountKVCommitPlan(plan.kvPlan)
		}
	}
}

func compareKVCommitItem(a, b kvCommitItem) int {
	if a.domain < b.domain {
		return -1
	}
	if a.domain > b.domain {
		return 1
	}
	return bytes.Compare(a.logicalKey, b.logicalKey)
}

type accountKVLatestBatch struct {
	commitment        *DomainCommitmentState
	index             accountKVIndexStore
	writer            ethdb.KeyValueWriter
	latestStore       accountKVPhysicalLatestStore
	batch             ethdb.Batch
	ops               int
	pending           map[accountKVLatestPendingMapKey]accountKVLatestPending
	accountPending    map[tcommon.AccountID]accountLatestPending
	generationPending map[tcommon.AccountID]kvGenerationPending
	// Per-block FIFO key buckets let prunePendingWithBatchState prune only
	// keys touched in blocks <= cutoff instead of rescanning every map entry
	// across the entire inflight window each block. If commitBlock ever moves
	// backward, pendingBlocksBroken falls back safely to the full-map scan.
	pendingBlocks       []pendingBlockKeys
	freeBlockBuckets    []pendingBlockKeys
	pendingBlocksHead   int
	pendingBlocksBroken bool
	generation          func(tcommon.Address) (uint64, error)
	changeSet           *domainChangeSetCapture
	record              func(rawdb.StateCommitmentUpdate)
	// commitBlock is the block number whose commit is currently writing through
	// this batch. Every overlay put made while it is set is tagged with it, so a
	// later partial flush can prune the entries whose puts are now durable in the
	// buffer's committed layers (read-your-writes overlay pruning). It SHOULD equal
	// the buffer active-layer number that the bufferBatch op binds to — both are
	// block.Number(), and BeginBlock(block.Number()) precedes the block's commit
	// puts. Threaded per block via CommitOptions.BlockNumber.
	commitBlock uint64
	// deepAsync is set on the deep async-commit pipeline (GTRON_ASYNC_COMMIT_DEPTH
	// > 2). On that path prunePending verifies each candidate is actually durable
	// in the underlying store before dropping it, instead of trusting the
	// commitBlock tag — a defence against any case where the commitBlock==op-layer
	// invariant above breaks and the overlay entry would otherwise be pruned while
	// its buffer op has not yet been applied/flushed (the read-your-writes lost
	// write). At depth 2 (deepAsync=false) the invariant holds and the fast
	// tag-based prune is kept, preserving the byte-identical/synchronous path.
	deepAsync bool
	// storagePendingResolved points at its execution-confined StateDB batch on
	// the long-lived CommitScope path. It distinguishes ContractStorage misses
	// served by this pending overlay from reads that reach blockbuffer/Pebble,
	// without an atomic increment on every SLOAD.
	storagePendingResolved *int64
	// Stable readers may share a writer through StateDB.Copy. This mutex only
	// protects lazy index publication; pending writes remain execution-confined.
	// Keep this metadata last so existing hot fields retain their layout.
	pendingPrefixMu          sync.Mutex
	pendingPrefixScans       uint8
	pendingPrefixPruned      int
	pendingFrozenBandwidth   int // includes both puts and tombstones
	pendingOptimizedStorage  int // 48-byte Proposal 99/102 ContractStorage rows
	pendingDomainCounts      [kvDomainStatCount]int
	pendingOtherDomain       int
	pendingOwnerDomainFilter [pendingOwnerDomainFilterSize]uint16
	pendingFilterCount       int
	pendingFilterSaturated   bool
	pendingPrefixes          map[tcommon.AccountID][]accountKVPendingPrefixKey
}

const pendingOwnerDomainFilterSize = 512

func pendingOwnerDomainBucket(owner tcommon.AccountID, domain kvdomains.KVDomain) uint32 {
	h := binary.LittleEndian.Uint64(owner[0:8]) ^
		binary.LittleEndian.Uint64(owner[8:16]) ^
		uint64(binary.LittleEndian.Uint32(owner[16:20])) ^
		(uint64(domain) * 0x9e3779b97f4a7c15)
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	return uint32(h>>55) & (pendingOwnerDomainFilterSize - 1)
}

var (
	accountKVV1PendingOverlaySkipped  = metrics.NewRegisteredCounter("state/account_kv/frozen_bandwidth/pending_overlay_skipped", nil)
	accountKVV1PendingOverlaySearched = metrics.NewRegisteredCounter("state/account_kv/frozen_bandwidth/pending_overlay_searched", nil)
)

type accountKVLatestPending struct {
	value   []byte
	deleted bool
	// number is the commit block that produced this entry, overwritten to the
	// latest put's block on re-put of the same key (matching the map's
	// overwrite-by-key semantics). Entries are pruned once a flush makes their
	// number durable in latestStore.
	number     uint64
	opLayer    uint64
	hasOpLayer bool
}

// accountKVLatestPendingMapKey indexes the read-your-writes overlay by its
// logical identity instead of serializing a full physical Pebble key for every
// lookup. AccountID deliberately strips the network prefix, matching the
// rooted-state key schema. logicalKey owns an immutable string copy on insert;
// map lookups can convert a caller's transient []byte without allocating.
type accountKVLatestPendingMapKey struct {
	owner      tcommon.AccountID
	generation uint64
	domain     kvdomains.KVDomain
	logicalKey string
}

type accountKVLatestPendingGroup struct {
	owner      tcommon.AccountID
	generation uint64
	domain     kvdomains.KVDomain
}

// Owner is supplied by the bucket; each member retains the rest of its full
// pending identity. Logical keys reference immutable strings already owned by
// pending, while values, tombstones and commit numbers remain authoritative there.
type accountKVPendingPrefixKey struct {
	generation uint64
	domain     kvdomains.KVDomain
	logicalKey string
}

func (k accountKVLatestPendingMapKey) prefixKey() accountKVPendingPrefixKey {
	return accountKVPendingPrefixKey{generation: k.generation, domain: k.domain, logicalKey: k.logicalKey}
}

type accountLatestPending struct {
	value      []byte
	deleted    bool
	number     uint64
	opLayer    uint64
	hasOpLayer bool
}

type kvGenerationPending struct {
	generation uint64
	deleted    bool
	number     uint64
	opLayer    uint64
	hasOpLayer bool
}

type pendingBlockKeys struct {
	number     uint64
	kv         []accountKVLatestPendingMapKey
	account    []tcommon.AccountID
	generation []tcommon.AccountID
}

type accountKVIndexStore interface {
	ethdb.KeyValueReader
	ethdb.KeyValueWriter
	ethdb.Iteratee
}

type accountKVLayerBatch interface {
	WriteUpTo(cutoff uint64) (remaining int, err error)
	WriteCommitted(dropStale bool) (remaining int, err error)
	// NewestCommittedNumber reports the block number of the newest committed
	// (promoted, not-yet-flushed) buffer layer, or (0,false) when none is
	// committed. A flush only makes an op durable once its layer is committed,
	// so this bounds which overlay entries are safe to prune.
	NewestCommittedNumber() (uint64, bool)
}

type accountKVLayerTracker interface {
	LastOpLayerNumber() (uint64, bool)
	MinRemainingLayerNumber() (uint64, bool)
}

type accountKVLatestGenerationReader interface {
	KVLatest(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error)
}

type accountKVLatestGenerationBatchReader interface {
	KVLatestBatch(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, keys [][]byte) (map[string][]byte, error)
}

type accountKVLatestGenerationIterator interface {
	KVLatestPrefix(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, fn func(key, value []byte) (bool, error)) error
}

// accountKVLatestDomainGroupIterator scans all latest KV rows across every
// domain sharing domainHighByte for (owner, generation) in physical key order.
// Callers must treat key and value slices passed to fn as borrowed from the
// iterator and copy them if retained beyond the callback.
type accountKVLatestDomainGroupIterator interface {
	KVLatestDomainGroup(owner tcommon.Address, generation uint64, domainHighByte byte, fn func(domain kvdomains.KVDomain, key, value []byte) (bool, error)) error
}

// accountKVPhysicalDomainGroupIterStore is the physical-store counterpart to
// accountKVLatestDomainGroupIterator; key and value slices passed to fn may be
// borrowed from the underlying Pebble iterator and must not be retained.
type accountKVPhysicalDomainGroupIterStore interface {
	IterateKVLatestDomainGroup(owner tcommon.Address, generation uint64, domainHighByte byte, fn func(domain kvdomains.KVDomain, key, value []byte) (bool, error)) error
}

var errDomainGroupIterUnsupported = errors.New("state: domain-group latest iterator unsupported")

type accountKVPhysicalLatestStore interface {
	ReadAccountLatest(owner tcommon.Address) ([]byte, bool, error)
	WriteAccountLatest(owner tcommon.Address, value []byte) error
	DeleteAccountLatest(owner tcommon.Address) error
	ReadKVGeneration(owner tcommon.Address) (uint64, bool, error)
	WriteKVGeneration(owner tcommon.Address, generation uint64) error
	DeleteKVGeneration(owner tcommon.Address) error
	ReadKVLatest(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) ([]byte, bool, error)
	WriteKVLatestEncoded(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey, encodedValue []byte) error
	DeleteKVLatest(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) error
	IterateKVLatest(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, fn func(key, value []byte) (bool, error)) error
}

type accountKVOwnedPhysicalLatestStore interface {
	WriteKVLatestEncodedOwned(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey, encodedValue []byte) error
}

type accountKVOwnedPhysicalLatestKeyStore interface {
	WriteKVLatestEncodedOwnedByKey(physicalKey, encodedValue []byte) error
}

type accountLatestNoCopyPhysicalStore interface {
	ReadAccountLatestNoCopy(owner tcommon.Address) ([]byte, bool, error)
}

type accountKVLatestNoCopyPhysicalStore interface {
	ReadKVLatestNoCopy(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) ([]byte, bool, error)
}

type accountKVLatestNoCopyIntoPhysicalStore interface {
	ReadKVLatestNoCopyInto(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte, scratch *[tcommon.HashLength]byte) ([]byte, bool, error)
}

// accountLatestHydrationBorrower is package-private because its result is only
// valid for immediate RLP decoding. General AccountLatest callers keep their
// defensive-copy contract.
type accountLatestHydrationBorrower interface {
	accountLatestForHydration(owner tcommon.Address) ([]byte, bool, error)
}

// accountKVLatestDecodingBorrower is package-private because its result is
// borrowed only for immediate protobuf or scalar decoding. General KVLatest
// callers retain their defensive-copy contract.
type accountKVLatestDecodingBorrower interface {
	kvLatestForDecoding(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error)
}

type accountKVLatestDecodingIntoBorrower interface {
	kvLatestForDecodingInto(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte, scratch *[tcommon.HashLength]byte) ([]byte, bool, error)
}

func newAccountKVLatestBatch(index accountKVIndexStore, record func(rawdb.StateCommitmentUpdate)) *accountKVLatestBatch {
	w := &accountKVLatestBatch{index: index, writer: index, record: record}
	if batcher, ok := index.(ethdb.Batcher); ok {
		w.batch = batcher.NewBatch()
		w.writer = w.batch
	}
	w.latestStore = newRawdbAccountKVPhysicalLatestStore(index, w.writer)
	return w
}

func newAccountKVLatestDomainBatch(index accountKVIndexStore, generation func(tcommon.Address) (uint64, error), changeSet *domainChangeSetCapture, record func(rawdb.StateCommitmentUpdate)) *accountKVLatestBatch {
	w := newAccountKVLatestBatch(index, record)
	w.generation = generation
	w.changeSet = changeSet
	return w
}

var _ statedomains.Writer = (*accountKVLatestBatch)(nil)
var _ statedomains.OwnedWriter = (*accountKVLatestBatch)(nil)
var _ statedomains.EncodedOwnedWriter = (*accountKVLatestBatch)(nil)
var _ statedomains.EncodedOwnedMutationBatchWriter = (*accountKVLatestBatch)(nil)

// DomainApplyEncodedOwnedMutations preserves overlay order while packing every
// put's final physical key into one exact-size immutable arena. The blockbuffer
// batch converts each slice to an unsafe string and owns it through layer
// retirement, so one block allocation replaces one strings.Builder allocation
// per persisted KV row. Deletes keep their existing structured path because
// they are rare and do not yet advertise an owned-key contract.
func (w *accountKVLatestBatch) DomainApplyEncodedOwnedMutations(mutations []statedomains.Mutation) error {
	keyStore, canOwnPhysicalKeys := w.latestStore.(accountKVOwnedPhysicalLatestKeyStore)
	totalKeyBytes := 0
	if canOwnPhysicalKeys {
		for _, mutation := range mutations {
			if mutation.Kind == statedomains.MutationPut && len(mutation.EncodedValue) != 0 {
				totalKeyBytes += rawdb.StateKVLatestCommitmentKeySize(len(mutation.Key))
			}
		}
	}
	keyArena := make([]byte, 0, totalKeyBytes)
	var (
		lastOwner    tcommon.Address
		lastGen      uint64
		hasLastOwner bool
	)
	resolveGen := func(owner tcommon.Address) (uint64, error) {
		if hasLastOwner && owner == lastOwner {
			return lastGen, nil
		}
		gen, err := w.resolveGeneration(owner)
		if err != nil {
			return 0, err
		}
		lastOwner = owner
		lastGen = gen
		hasLastOwner = true
		return gen, nil
	}
	for _, mutation := range mutations {
		switch mutation.Kind {
		case statedomains.MutationPut:
			generation, err := resolveGen(mutation.Owner)
			if err != nil {
				return err
			}
			if err := w.writeDomainChange(mutation.Owner, generation, mutation.Domain, mutation.Key, true, mutation.Value); err != nil {
				return err
			}
			if canOwnPhysicalKeys && len(mutation.EncodedValue) != 0 {
				start := len(keyArena)
				keyArena = rawdb.AppendStateKVLatestCommitmentKey(keyArena, mutation.Owner, generation, mutation.Domain, mutation.Key)
				physicalKey := keyArena[start:len(keyArena):len(keyArena)]
				if err := w.captureKVBefore(mutation.Owner, generation, mutation.Domain, mutation.Key); err != nil {
					return err
				}
				if err := keyStore.WriteKVLatestEncodedOwnedByKey(physicalKey, mutation.EncodedValue); err != nil {
					return err
				}
				w.rememberPutOwned(mutation.Owner, generation, mutation.Domain, mutation.Key, mutation.Value)
				if w.record != nil {
					w.record(rawdb.NewStateCommitmentPutOwned(physicalKey, mutation.EncodedValue))
				}
				if err := w.maybeFlush(); err != nil {
					return err
				}
				continue
			}
			if len(mutation.EncodedValue) != 0 {
				if err := w.putOwned(mutation.Owner, generation, mutation.Domain, mutation.Key, mutation.Value, mutation.EncodedValue); err != nil {
					return err
				}
				continue
			}
			if err := w.putOwned(mutation.Owner, generation, mutation.Domain, mutation.Key, mutation.Value, rawdb.EncodeStateKVLatestValue(mutation.Value)); err != nil {
				return err
			}
		case statedomains.MutationDel:
			generation, err := resolveGen(mutation.Owner)
			if err != nil {
				return err
			}
			if err := w.writeDomainChange(mutation.Owner, generation, mutation.Domain, mutation.Key, false, nil); err != nil {
				return err
			}
			if err := w.deleteOwned(mutation.Owner, generation, mutation.Domain, mutation.Key); err != nil {
				return err
			}
		case statedomains.MutationDelPrefix:
			if err := w.DomainDelPrefix(mutation.Owner, mutation.Domain, mutation.Key); err != nil {
				return err
			}
		default:
			return fmt.Errorf("account kv latest domain writer: unknown mutation kind %d", mutation.Kind)
		}
	}
	return nil
}

func (w *accountKVLatestBatch) DomainPut(owner tcommon.Address, domain kvdomains.KVDomain, logicalKey, value []byte) error {
	generation, err := w.resolveGeneration(owner)
	if err != nil {
		return err
	}
	if err := w.writeDomainChange(owner, generation, domain, logicalKey, true, value); err != nil {
		return err
	}
	return w.put(owner, generation, domain, logicalKey, rawdb.EncodeStateKVLatestValue(value))
}

// DomainPutOwned transfers the immutable raw value through the latest batch.
// The encoded envelope is separately transferred to the physical writer,
// while pending read-your-writes state retains value without decode/copy.
func (w *accountKVLatestBatch) DomainPutOwned(owner tcommon.Address, domain kvdomains.KVDomain, logicalKey, value []byte) error {
	generation, err := w.resolveGeneration(owner)
	if err != nil {
		return err
	}
	if err := w.writeDomainChange(owner, generation, domain, logicalKey, true, value); err != nil {
		return err
	}
	return w.putOwned(owner, generation, domain, logicalKey, value, rawdb.EncodeStateKVLatestValue(value))
}

func (w *accountKVLatestBatch) DomainPutEncodedOwned(owner tcommon.Address, domain kvdomains.KVDomain, logicalKey, value, encodedValue []byte) error {
	generation, err := w.resolveGeneration(owner)
	if err != nil {
		return err
	}
	if err := w.writeDomainChange(owner, generation, domain, logicalKey, true, value); err != nil {
		return err
	}
	return w.putOwned(owner, generation, domain, logicalKey, value, encodedValue)
}

func (w *accountKVLatestBatch) DomainDel(owner tcommon.Address, domain kvdomains.KVDomain, logicalKey []byte) error {
	generation, err := w.resolveGeneration(owner)
	if err != nil {
		return err
	}
	if err := w.writeDomainChange(owner, generation, domain, logicalKey, false, nil); err != nil {
		return err
	}
	return w.delete(owner, generation, domain, logicalKey)
}

func (w *accountKVLatestBatch) DomainDelOwned(owner tcommon.Address, domain kvdomains.KVDomain, logicalKey []byte) error {
	generation, err := w.resolveGeneration(owner)
	if err != nil {
		return err
	}
	if err := w.writeDomainChange(owner, generation, domain, logicalKey, false, nil); err != nil {
		return err
	}
	return w.deleteOwned(owner, generation, domain, logicalKey)
}

func (w *accountKVLatestBatch) DomainDelPrefix(owner tcommon.Address, domain kvdomains.KVDomain, prefix []byte) error {
	if w == nil || w.index == nil {
		return fmt.Errorf("account kv latest domain writer: nil index")
	}
	generation, err := w.resolveGeneration(owner)
	if err != nil {
		return err
	}
	var keys [][]byte
	if err := w.iterateLatestPrefix(owner, generation, domain, prefix, func(key, _ []byte) (bool, error) {
		keys = append(keys, append([]byte(nil), key...))
		return true, nil
	}); err != nil {
		return err
	}
	for _, key := range keys {
		if err := w.writeDomainChange(owner, generation, domain, key, false, nil); err != nil {
			return err
		}
		if err := w.delete(owner, generation, domain, key); err != nil {
			return err
		}
	}
	return nil
}

func (w *accountKVLatestBatch) resolveGeneration(owner tcommon.Address) (uint64, error) {
	if w == nil || w.generation == nil {
		return 0, fmt.Errorf("account kv latest domain writer: missing generation resolver for %s", owner.Hex())
	}
	return w.generation(owner)
}

func (w *accountKVLatestBatch) writeDomainChange(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte, nextExists bool, nextValue []byte) error {
	if w == nil || w.changeSet == nil || !w.changeSet.enabled || !w.changeSet.captureAtCommit {
		return nil
	}
	prev, prevExists, err := w.readLatest(owner, generation, domain, logicalKey)
	if err != nil {
		return err
	}
	if w.commitment != nil {
		var encoded []byte
		if prevExists {
			encoded = rawdb.EncodeStateKVLatestValue(prev)
		}
		w.commitment.recordKVLatestBefore(owner, generation, domain, logicalKey, encoded, prevExists, false, true)
	}
	if prevExists == nextExists && (!nextExists || bytes.Equal(prev, nextValue)) {
		return nil
	}
	return w.changeSet.publishCommitDomainChange(&rawdb.StateDomainChange{
		FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner:      owner,
		Generation: generation,
		Domain:     domain,
		Key:        append([]byte(nil), logicalKey...),
		PrevExists: prevExists,
		Prev:       prev,
		NextExists: nextExists,
		Next:       nextValue,
	})
}

func (w *accountKVLatestBatch) put(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey, encodedValue []byte) error {
	if err := w.captureKVBefore(owner, generation, domain, logicalKey); err != nil {
		return err
	}
	if w == nil || w.latestStore == nil {
		return fmt.Errorf("account kv latest domain writer: nil latest store")
	}
	if err := w.latestStore.WriteKVLatestEncoded(owner, generation, domain, logicalKey, encodedValue); err != nil {
		return err
	}
	value, err := rawdb.DecodeStateKVLatestValue(encodedValue)
	if err != nil {
		return err
	}
	w.rememberPut(owner, generation, domain, logicalKey, value)
	if w.record != nil {
		w.record(rawdb.NewStateCommitmentPutOwned(
			rawdb.StateKVLatestCommitmentKey(owner, generation, domain, logicalKey),
			encodedValue,
		))
	}
	return w.maybeFlush()
}

func (w *accountKVLatestBatch) putOwned(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey, value, encodedValue []byte) error {
	if err := w.captureKVBefore(owner, generation, domain, logicalKey); err != nil {
		return err
	}
	if w == nil || w.latestStore == nil {
		return fmt.Errorf("account kv latest domain writer: nil latest store")
	}
	if store, ok := w.latestStore.(accountKVOwnedPhysicalLatestStore); ok {
		if err := store.WriteKVLatestEncodedOwned(owner, generation, domain, logicalKey, encodedValue); err != nil {
			return err
		}
	} else if err := w.latestStore.WriteKVLatestEncoded(owner, generation, domain, logicalKey, encodedValue); err != nil {
		return err
	}
	w.rememberPutOwned(owner, generation, domain, logicalKey, value)
	if w.record != nil {
		w.record(rawdb.NewStateCommitmentPutOwned(
			rawdb.StateKVLatestCommitmentKey(owner, generation, domain, logicalKey),
			encodedValue,
		))
	}
	return w.maybeFlush()
}

func (w *accountKVLatestBatch) delete(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) error {
	if err := w.captureKVBefore(owner, generation, domain, logicalKey); err != nil {
		return err
	}
	if w == nil || w.latestStore == nil {
		return fmt.Errorf("account kv latest domain writer: nil latest store")
	}
	if err := w.latestStore.DeleteKVLatest(owner, generation, domain, logicalKey); err != nil {
		return err
	}
	w.rememberDelete(owner, generation, domain, logicalKey)
	if w.record != nil {
		w.record(rawdb.NewStateCommitmentDeleteOwned(rawdb.StateKVLatestCommitmentKey(owner, generation, domain, logicalKey)))
	}
	return w.maybeFlush()
}

func (w *accountKVLatestBatch) deleteOwned(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) error {
	if err := w.captureKVBefore(owner, generation, domain, logicalKey); err != nil {
		return err
	}
	if w == nil || w.latestStore == nil {
		return fmt.Errorf("account kv latest domain writer: nil latest store")
	}
	if err := w.latestStore.DeleteKVLatest(owner, generation, domain, logicalKey); err != nil {
		return err
	}
	w.rememberDeleteOwned(owner, generation, domain, logicalKey)
	if w.record != nil {
		w.record(rawdb.NewStateCommitmentDeleteOwned(rawdb.StateKVLatestCommitmentKey(owner, generation, domain, logicalKey)))
	}
	return w.maybeFlush()
}

func (w *accountKVLatestBatch) maybeFlush() error {
	if w.batch == nil {
		return nil
	}
	w.ops++
	if _, ok := w.batch.(accountKVLayerBatch); ok {
		return nil
	}
	if w.batch.ValueSize() < ethdb.IdealBatchSize && w.ops < 4096 {
		return nil
	}
	if err := w.batch.Write(); err != nil {
		return err
	}
	w.batch.Reset()
	w.ops = 0
	return nil
}

func (w *accountKVLatestBatch) flush() error {
	if w.batch == nil {
		w.clearPending()
		return nil
	}
	if w.ops == 0 {
		return nil
	}
	if err := w.batch.Write(); err != nil {
		return err
	}
	w.batch.Reset()
	w.ops = 0
	w.clearPending()
	return nil
}

func (w *accountKVLatestBatch) flushUpTo(cutoff uint64) error {
	if w == nil || w.batch == nil || w.ops == 0 {
		return nil
	}
	layerBatch, ok := w.batch.(accountKVLayerBatch)
	if !ok {
		return w.flush()
	}
	// Capture the newest committed block BEFORE the write: WriteUpTo only applies
	// ops whose layer is committed, so the highest block it can make durable is
	// min(cutoff, newest-committed). Production callers already cap cutoff at the
	// newest committed (blockchain.go / async_commit.go), so min == cutoff there;
	// the cap keeps the prune exact even if a caller passes a larger cutoff (it
	// must not prune entries whose still-in-flight layer was not applied). Reading
	// before the write is conservative — a layer that commits during the write is
	// applied but left un-pruned this round (pruned next round), never over-pruned.
	ncn, hasCommitted := layerBatch.NewestCommittedNumber()
	remaining, err := layerBatch.WriteUpTo(cutoff)
	if err != nil {
		return err
	}
	w.ops = remaining
	if remaining == 0 {
		w.clearPending()
		return nil
	}
	if hasCommitted {
		pruneCutoff := cutoff
		if ncn < pruneCutoff {
			pruneCutoff = ncn
		}
		w.prunePendingWithBatchState(pruneCutoff, true)
	}
	return nil
}

func (w *accountKVLatestBatch) flushCommitted(dropStale bool) error {
	if w == nil || w.batch == nil || w.ops == 0 {
		return nil
	}
	layerBatch, ok := w.batch.(accountKVLayerBatch)
	if !ok {
		return w.flush()
	}
	// WriteCommitted applies every committed layer's ops, so the highest durable
	// block afterwards is the newest committed one. Capture it BEFORE the write
	// (same conservative ordering as flushUpTo).
	ncn, hasCommitted := layerBatch.NewestCommittedNumber()
	remaining, err := layerBatch.WriteCommitted(dropStale)
	if err != nil {
		return err
	}
	w.ops = remaining
	if remaining == 0 {
		w.clearPending()
		return nil
	}
	if hasCommitted {
		w.prunePendingWithBatchState(ncn, !dropStale)
	}
	return nil
}

// prunePending drops overlay entries whose tagged block number is <= cutoff.
// Those puts are now durable in latestStore (their buffer layer is committed and
// flushed up to cutoff), so a subsequent readLatest / readAccountLatest /
// readKVGeneration / iterateLatestPrefix falls through to latestStore and returns
// the identical value/existence — the same fall-through clearPending relies on at
// full flush, just triggered per-key as soon as the put is durable. Entries
// tagged > cutoff correspond to ops still queued in the batch (their layer not
// yet flushed) and MUST stay so read-your-writes keeps returning the latest
// value. This bounds the overlay to the in-flight window under deep async commit
// instead of accumulating the whole staged range.
func (w *accountKVLatestBatch) prunePending(cutoff uint64) {
	w.prunePendingWithBatchState(cutoff, false)
}

func (w *accountKVLatestBatch) prunePendingWithBatchState(cutoff uint64, provenNoStaleDrop bool) {
	if w == nil {
		return
	}
	if len(w.pending) == 0 && len(w.accountPending) == 0 && len(w.generationPending) == 0 {
		for i := w.pendingBlocksHead; i < len(w.pendingBlocks); i++ {
			w.recyclePendingBlockBucket(w.pendingBlocks[i])
			w.pendingBlocks[i] = pendingBlockKeys{}
		}
		w.pendingBlocks = w.pendingBlocks[:0]
		w.pendingBlocksHead = 0
		w.pendingBlocksBroken = false
		return
	}
	var (
		minRem    uint64
		hasMinRem bool
	)
	if w.deepAsync && provenNoStaleDrop {
		if tracker, ok := w.batch.(accountKVLayerTracker); ok {
			minRem, hasMinRem = tracker.MinRemainingLayerNumber()
		}
	}
	provablyDurable := func(opLayer uint64, hasOpLayer bool) bool {
		return hasMinRem && hasOpLayer && opLayer <= cutoff && opLayer < minRem
	}
	w.pendingPrefixMu.Lock()
	hasPrefixIndex := w.pendingPrefixes != nil
	w.pendingPrefixMu.Unlock()
	prunedKVCount := 0
	prunedPrefixKVCount := 0
	var prunedOwners map[tcommon.AccountID]struct{}
	if !w.pendingBlocksBroken && len(w.pendingBlocks) > w.pendingBlocksHead {
		end := w.pendingBlocksHead
		dst := w.pendingBlocksHead
		for ; end < len(w.pendingBlocks); end++ {
			b := &w.pendingBlocks[end]
			if b.number > cutoff {
				break
			}
			keepKV := 0
			for _, k := range b.kv {
				e, ok := w.pending[k]
				if !ok || e.number > cutoff {
					continue
				}
				if !w.deepAsync || provablyDurable(e.opLayer, e.hasOpLayer) || w.kvPendingDurable(k, e) {
					delete(w.pending, k)
					w.adjustPendingDomainCount(k.domain, -1)
					if k.domain == kvdomains.ContractStorage && len(k.logicalKey) == OptimizedStorageRowKeyLength {
						w.pendingOptimizedStorage--
					}
					w.removePendingOwnerDomain(k.owner, k.domain)
					prunedKVCount++
					if hasPrefixIndex && isPendingPrefixIndexedDomain(k.domain) {
						prunedPrefixKVCount++
						if prunedOwners == nil {
							prunedOwners = make(map[tcommon.AccountID]struct{})
						}
						prunedOwners[k.owner] = struct{}{}
					}
				} else {
					b.kv[keepKV] = k
					keepKV++
				}
			}
			clear(b.kv[keepKV:])
			b.kv = b.kv[:keepKV]

			keepAcct := 0
			for _, k := range b.account {
				e, ok := w.accountPending[k]
				if !ok || e.number > cutoff {
					continue
				}
				if !w.deepAsync || provablyDurable(e.opLayer, e.hasOpLayer) || w.accountPendingDurable(k, e) {
					delete(w.accountPending, k)
				} else {
					b.account[keepAcct] = k
					keepAcct++
				}
			}
			b.account = b.account[:keepAcct]

			keepGen := 0
			for _, k := range b.generation {
				e, ok := w.generationPending[k]
				if !ok || e.number > cutoff {
					continue
				}
				if !w.deepAsync || provablyDurable(e.opLayer, e.hasOpLayer) || w.generationPendingDurable(k, e) {
					delete(w.generationPending, k)
				} else {
					b.generation[keepGen] = k
					keepGen++
				}
			}
			b.generation = b.generation[:keepGen]

			if len(b.kv) == 0 && len(b.account) == 0 && len(b.generation) == 0 {
				w.recyclePendingBlockBucket(*b)
				*b = pendingBlockKeys{}
			} else {
				if dst != end {
					w.pendingBlocks[dst] = *b
					*b = pendingBlockKeys{}
				}
				dst++
			}
		}
		if prunedKVCount > 0 && hasPrefixIndex && (prunedPrefixKVCount > 0 || len(w.pending) <= 256) {
			w.prunePendingPrefixIndex(prunedPrefixKVCount, prunedOwners)
		}
		if dst == w.pendingBlocksHead {
			w.pendingBlocksHead = end
		} else if dst < end {
			tail := copy(w.pendingBlocks[dst:], w.pendingBlocks[end:])
			newLen := dst + tail
			clear(w.pendingBlocks[newLen:])
			w.pendingBlocks = w.pendingBlocks[:newLen]
		}
		if w.pendingBlocksHead == len(w.pendingBlocks) {
			w.pendingBlocks = w.pendingBlocks[:0]
			w.pendingBlocksHead = 0
		} else if w.pendingBlocksHead >= 16 && w.pendingBlocksHead*2 >= len(w.pendingBlocks) {
			rem := copy(w.pendingBlocks, w.pendingBlocks[w.pendingBlocksHead:])
			clear(w.pendingBlocks[rem:])
			w.pendingBlocks = w.pendingBlocks[:rem]
			w.pendingBlocksHead = 0
		}
		return
	}
	for k, e := range w.pending {
		if e.number > cutoff {
			continue
		}
		if !w.deepAsync || provablyDurable(e.opLayer, e.hasOpLayer) || w.kvPendingDurable(k, e) {
			delete(w.pending, k)
			w.adjustPendingDomainCount(k.domain, -1)
			if k.domain == kvdomains.ContractStorage && len(k.logicalKey) == OptimizedStorageRowKeyLength {
				w.pendingOptimizedStorage--
			}
			w.removePendingOwnerDomain(k.owner, k.domain)
			prunedKVCount++
			if hasPrefixIndex && isPendingPrefixIndexedDomain(k.domain) {
				prunedPrefixKVCount++
				if prunedOwners == nil {
					prunedOwners = make(map[tcommon.AccountID]struct{})
				}
				prunedOwners[k.owner] = struct{}{}
			}
		}
	}
	if prunedKVCount > 0 && hasPrefixIndex && (prunedPrefixKVCount > 0 || len(w.pending) <= 256) {
		w.prunePendingPrefixIndex(prunedPrefixKVCount, prunedOwners)
	}
	for k, e := range w.accountPending {
		if e.number > cutoff {
			continue
		}
		if !w.deepAsync || provablyDurable(e.opLayer, e.hasOpLayer) || w.accountPendingDurable(k, e) {
			delete(w.accountPending, k)
		}
	}
	for k, e := range w.generationPending {
		if e.number > cutoff {
			continue
		}
		if !w.deepAsync || provablyDurable(e.opLayer, e.hasOpLayer) || w.generationPendingDurable(k, e) {
			delete(w.generationPending, k)
		}
	}
	if len(w.pending) == 0 && len(w.accountPending) == 0 && len(w.generationPending) == 0 {
		w.pendingBlocks = nil
		w.pendingBlocksHead = 0
		w.pendingBlocksBroken = false
	}
}

// kvPendingDurable reports whether overlay entry e is now durable in the
// underlying latest store — the buffer's committed layers + disk, which
// latestStore reads through (the write-only batch is bypassed). Only then is it
// safe to drop the read-your-writes overlay entry: a subsequent readLatest falls
// through to latestStore and returns the identical value/existence. If e's buffer
// op has NOT been applied yet (e.g. it bound to a layer above the flush cutoff,
// breaking the commitBlock==op-layer assumption), latestStore still returns the
// OLD value, so this keeps the entry — guarding the deep async-commit lost write.
// On a read error it conservatively keeps the entry. Used only when deepAsync.
func (w *accountKVLatestBatch) kvPendingDurable(key accountKVLatestPendingMapKey, e accountKVLatestPending) bool {
	if w.latestStore == nil {
		return true
	}
	owner := key.owner.Address(tcommon.AddressPrefixMainnet)
	var val []byte
	var exists bool
	var err error
	logicalKey := ownedStringBytes(key.logicalKey)
	if reader, ok := w.latestStore.(accountKVLatestNoCopyPhysicalStore); ok {
		val, exists, err = reader.ReadKVLatestNoCopy(owner, key.generation, key.domain, logicalKey)
	} else {
		val, exists, err = w.latestStore.ReadKVLatest(owner, key.generation, key.domain, logicalKey)
	}
	if err != nil {
		return false
	}
	if e.deleted {
		return !exists
	}
	return exists && bytes.Equal(val, e.value)
}

func (w *accountKVLatestBatch) accountPendingDurable(ownerID tcommon.AccountID, e accountLatestPending) bool {
	if w.latestStore == nil {
		return true
	}
	owner := ownerID.Address(tcommon.AddressPrefixMainnet)
	var val []byte
	var exists bool
	var err error
	if reader, ok := w.latestStore.(accountLatestNoCopyPhysicalStore); ok {
		val, exists, err = reader.ReadAccountLatestNoCopy(owner)
	} else {
		val, exists, err = w.latestStore.ReadAccountLatest(owner)
	}
	if err != nil {
		return false
	}
	if e.deleted {
		return !exists
	}
	return exists && bytes.Equal(val, e.value)
}

func (w *accountKVLatestBatch) generationPendingDurable(ownerID tcommon.AccountID, e kvGenerationPending) bool {
	if w.latestStore == nil {
		return true
	}
	gen, exists, err := w.latestStore.ReadKVGeneration(ownerID.Address(tcommon.AddressPrefixMainnet))
	if err != nil {
		return false
	}
	if e.deleted {
		return !exists
	}
	return exists && gen == e.generation
}

func (w *accountKVLatestBatch) reset() {
	if w == nil {
		return
	}
	if w.batch != nil {
		w.batch.Reset()
	}
	w.ops = 0
	w.clearPending()
}

func (w *accountKVLatestBatch) clearPending() {
	if w == nil {
		return
	}
	w.pending = nil
	w.pendingFrozenBandwidth = 0
	w.pendingOptimizedStorage = 0
	w.pendingDomainCounts = [kvDomainStatCount]int{}
	w.pendingOtherDomain = 0
	w.resetPendingOwnerDomainFilter()
	w.pendingPrefixMu.Lock()
	w.pendingPrefixes = nil
	w.pendingPrefixScans = 0
	w.pendingPrefixPruned = 0
	w.pendingPrefixMu.Unlock()
	w.accountPending = nil
	w.generationPending = nil
	w.pendingBlocks = nil
	w.pendingBlocksHead = 0
	w.pendingBlocksBroken = false
}

func (w *accountKVLatestBatch) adjustPendingDomainCount(domain kvdomains.KVDomain, delta int) {
	if idx, ok := kvDomainStatIndex(domain); ok {
		w.pendingDomainCounts[idx] += delta
	} else {
		w.pendingOtherDomain += delta
	}
	if domain == kvdomains.AccountFrozenBandwidthAux {
		w.pendingFrozenBandwidth += delta
	}
}

func (w *accountKVLatestBatch) addPendingOwnerDomain(owner tcommon.AccountID, domain kvdomains.KVDomain) {
	w.pendingFilterCount++
	if w.pendingFilterSaturated {
		return
	}
	idx := pendingOwnerDomainBucket(owner, domain)
	if w.pendingOwnerDomainFilter[idx] == math.MaxUint16 {
		w.pendingFilterSaturated = true
		return
	}
	w.pendingOwnerDomainFilter[idx]++
}

func (w *accountKVLatestBatch) removePendingOwnerDomain(owner tcommon.AccountID, domain kvdomains.KVDomain) {
	if w.pendingFilterCount > 0 {
		w.pendingFilterCount--
	}
	if len(w.pending) == 0 {
		w.resetPendingOwnerDomainFilter()
		return
	}
	if w.pendingFilterSaturated {
		return
	}
	idx := pendingOwnerDomainBucket(owner, domain)
	if w.pendingOwnerDomainFilter[idx] > 0 {
		w.pendingOwnerDomainFilter[idx]--
	}
}

func (w *accountKVLatestBatch) resetPendingOwnerDomainFilter() {
	clear(w.pendingOwnerDomainFilter[:])
	w.pendingFilterCount = 0
	w.pendingFilterSaturated = false
}

func (w *accountKVLatestBatch) mayHavePendingKV(owner tcommon.Address, domain kvdomains.KVDomain) bool {
	if w == nil || len(w.pending) == 0 {
		return false
	}
	if w.pendingFilterSaturated || w.pendingFilterCount != len(w.pending) {
		return true
	}
	return w.pendingOwnerDomainFilter[pendingOwnerDomainBucket(owner.AccountID(), domain)] != 0
}

func (w *accountKVLatestBatch) pendingDomainCount(domain kvdomains.KVDomain) int {
	if idx, ok := kvDomainStatIndex(domain); ok {
		return w.pendingDomainCounts[idx]
	}
	return w.pendingOtherDomain
}

func (w *accountKVLatestBatch) prunePendingPrefixIndex(prunedKVCount int, prunedOwners map[tcommon.AccountID]struct{}) {
	w.pendingPrefixMu.Lock()
	defer w.pendingPrefixMu.Unlock()
	if w.pendingPrefixes == nil || len(w.pending) <= 256 {
		w.pendingPrefixes = nil
		w.pendingPrefixScans = 0
		w.pendingPrefixPruned = 0
		return
	}
	w.pendingPrefixPruned += prunedKVCount
	if w.pendingPrefixPruned >= 65536 {
		w.pendingPrefixes = nil
		w.pendingPrefixScans = 0
		w.pendingPrefixPruned = 0
		return
	}
	for owner := range prunedOwners {
		bucket, ok := w.pendingPrefixes[owner]
		if !ok {
			continue
		}
		keep := 0
		for _, row := range bucket {
			if _, stillPending := w.pending[accountKVLatestPendingMapKey{
				owner:      owner,
				generation: row.generation,
				domain:     row.domain,
				logicalKey: row.logicalKey,
			}]; stillPending {
				bucket[keep] = row
				keep++
			}
		}
		clear(bucket[keep:cap(bucket)])
		if keep == 0 {
			delete(w.pendingPrefixes, owner)
		} else {
			w.pendingPrefixes[owner] = bucket[:keep]
		}
	}
}

func (w *accountKVLatestBatch) writeAccountLatest(owner tcommon.Address, value []byte) error {
	if err := w.captureAccountBefore(owner); err != nil {
		return err
	}
	if w == nil || w.latestStore == nil {
		return fmt.Errorf("account kv latest domain writer: nil latest store")
	}
	if err := w.latestStore.WriteAccountLatest(owner, value); err != nil {
		return err
	}
	w.rememberAccountLatestPut(owner, value)
	return w.maybeFlush()
}

// writeAccountLatestOwnedByKey accepts a physical latest key from the
// commit-wide key arena and takes ownership of the freshly encoded value.
// Both the layer batch and pending read overlay retain it as immutable data.
func (w *accountKVLatestBatch) writeAccountLatestOwnedByKey(owner tcommon.Address, physicalKey, value []byte) error {
	if err := w.captureAccountBefore(owner); err != nil {
		return err
	}
	if w == nil || w.writer == nil {
		return fmt.Errorf("account kv latest domain writer: nil writer")
	}
	if err := rawdb.WriteStateAccountLatestOwnedByKey(w.writer, physicalKey, value); err != nil {
		return err
	}
	w.rememberAccountLatestPutOwned(owner, value)
	return w.maybeFlush()
}

func (w *accountKVLatestBatch) deleteAccountLatest(owner tcommon.Address) error {
	if err := w.captureAccountBefore(owner); err != nil {
		return err
	}
	if w == nil || w.latestStore == nil {
		return fmt.Errorf("account kv latest domain writer: nil latest store")
	}
	if err := w.latestStore.DeleteAccountLatest(owner); err != nil {
		return err
	}
	w.rememberAccountLatestDelete(owner)
	return w.maybeFlush()
}

func (w *accountKVLatestBatch) deleteAccountLatestByKey(owner tcommon.Address, physicalKey []byte) error {
	if err := w.captureAccountBefore(owner); err != nil {
		return err
	}
	if w == nil || w.writer == nil {
		return fmt.Errorf("account kv latest domain writer: nil writer")
	}
	if err := rawdb.DeleteStateAccountLatestByKey(w.writer, physicalKey); err != nil {
		return err
	}
	w.rememberAccountLatestDelete(owner)
	return w.maybeFlush()
}

func (w *accountKVLatestBatch) readAccountLatest(owner tcommon.Address) ([]byte, bool, error) {
	if w != nil {
		if pending, ok := w.accountPending[owner.AccountID()]; ok {
			if pending.deleted {
				return nil, false, nil
			}
			return append([]byte(nil), pending.value...), true, nil
		}
	}
	if w == nil || w.latestStore == nil {
		return nil, false, nil
	}
	return w.latestStore.ReadAccountLatest(owner)
}

// readAccountLatestForCommitment is the synchronous commitment-fold variant
// of readAccountLatest. Pending account values are freshly encoded immutable
// buffers whose ownership was transferred to this batch. The fold only hashes
// them before returning, so borrowing the pending slice avoids a defensive copy
// per touched account without weakening readAccountLatest's public ownership
// contract. The durable-store fallback already returns an owned value.
func (w *accountKVLatestBatch) readAccountLatestForCommitment(owner tcommon.Address) ([]byte, bool, error) {
	if w != nil {
		if pending, ok := w.accountPending[owner.AccountID()]; ok {
			if pending.deleted {
				return nil, false, nil
			}
			return pending.value, true, nil
		}
	}
	if w == nil || w.latestStore == nil {
		return nil, false, nil
	}
	return w.latestStore.ReadAccountLatest(owner)
}

// readAccountLatestForHydration lends immutable bytes only until the caller's
// immediate decode completes. Pending values and blockbuffer cache values are
// already immutable; generic stores fall back to their ordinary owned read.
func (w *accountKVLatestBatch) readAccountLatestForHydration(owner tcommon.Address) ([]byte, bool, error) {
	if w != nil {
		if pending, ok := w.accountPending[owner.AccountID()]; ok {
			if pending.deleted {
				return nil, false, nil
			}
			return pending.value, true, nil
		}
	}
	if w == nil || w.latestStore == nil {
		return nil, false, nil
	}
	if reader, ok := w.latestStore.(accountLatestNoCopyPhysicalStore); ok {
		return reader.ReadAccountLatestNoCopy(owner)
	}
	return w.latestStore.ReadAccountLatest(owner)
}

func (w *accountKVLatestBatch) writeKVGeneration(owner tcommon.Address, generation uint64) error {
	if err := w.captureGenerationBefore(owner); err != nil {
		return err
	}
	if w == nil || w.latestStore == nil {
		return fmt.Errorf("account kv latest domain writer: nil latest store")
	}
	if err := w.latestStore.WriteKVGeneration(owner, generation); err != nil {
		return err
	}
	w.rememberKVGenerationPut(owner, generation)
	return w.maybeFlush()
}

func (w *accountKVLatestBatch) deleteKVGeneration(owner tcommon.Address) error {
	if err := w.captureGenerationBefore(owner); err != nil {
		return err
	}
	if w == nil || w.latestStore == nil {
		return fmt.Errorf("account kv latest domain writer: nil latest store")
	}
	if err := w.latestStore.DeleteKVGeneration(owner); err != nil {
		return err
	}
	w.rememberKVGenerationDelete(owner)
	return w.maybeFlush()
}

func (w *accountKVLatestBatch) readKVGeneration(owner tcommon.Address) (uint64, bool, error) {
	if w != nil {
		if pending, ok := w.generationPending[owner.AccountID()]; ok {
			if pending.deleted {
				return 0, false, nil
			}
			return pending.generation, true, nil
		}
	}
	if w == nil || w.latestStore == nil {
		return 0, false, nil
	}
	return w.latestStore.ReadKVGeneration(owner)
}

func (w *accountKVLatestBatch) lookupPendingKVGeneration(owner tcommon.Address) (uint64, bool, bool) {
	if w != nil {
		if pending, ok := w.generationPending[owner.AccountID()]; ok {
			if pending.deleted {
				return 0, false, true
			}
			return pending.generation, true, true
		}
	}
	return 0, false, false
}

func (w *accountKVLatestBatch) readLatest(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) ([]byte, bool, error) {
	if w != nil && w.mayHavePendingKV(owner, domain) {
		if pending, ok := w.pending[accountKVLatestPendingLookupKey(owner, generation, domain, logicalKey)]; ok {
			if pending.deleted {
				return nil, false, nil
			}
			return append([]byte(nil), pending.value...), true, nil
		}
	}
	if w == nil || w.latestStore == nil {
		return nil, false, nil
	}
	return w.latestStore.ReadKVLatest(owner, generation, domain, logicalKey)
}

// readLatestForDecoding lends immutable bytes only until the caller's
// immediate decode completes. Pending values and blockbuffer cache values are
// immutable; generic stores fall back to their ordinary owned read.
func (w *accountKVLatestBatch) readLatestForDecoding(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) ([]byte, bool, error) {
	return w.readLatestBorrowed(owner, generation, domain, logicalKey, true)
}

// readLatestBorrowed lends an immutable row until immediate decoding or owned
// commitment capture. Only execution decoding counts pending SLOAD resolutions.
func (w *accountKVLatestBatch) readLatestBorrowed(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte, countStoragePending bool) ([]byte, bool, error) {
	return w.readLatestBorrowedInto(owner, generation, domain, logicalKey, countStoragePending, nil)
}

func (w *accountKVLatestBatch) readLatestBorrowedInto(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte, countStoragePending bool, scratch *[tcommon.HashLength]byte) ([]byte, bool, error) {
	if w != nil && w.mayHavePendingKV(owner, domain) {
		if pending, ok := w.pending[accountKVLatestPendingLookupKey(owner, generation, domain, logicalKey)]; ok {
			if countStoragePending && domain == kvdomains.ContractStorage && w.storagePendingResolved != nil {
				(*w.storagePendingResolved)++
			}
			if pending.deleted {
				return nil, false, nil
			}
			return pending.value, true, nil
		}
	}
	if w == nil || w.latestStore == nil {
		return nil, false, nil
	}
	if scratch != nil {
		if reader, ok := w.latestStore.(accountKVLatestNoCopyIntoPhysicalStore); ok {
			return reader.ReadKVLatestNoCopyInto(owner, generation, domain, logicalKey, scratch)
		}
	}
	if reader, ok := w.latestStore.(accountKVLatestNoCopyPhysicalStore); ok {
		return reader.ReadKVLatestNoCopy(owner, generation, domain, logicalKey)
	}
	return w.latestStore.ReadKVLatest(owner, generation, domain, logicalKey)
}

func (w *accountKVLatestBatch) AccountLatest(owner tcommon.Address) ([]byte, bool, error) {
	return w.readAccountLatest(owner)
}

func (w *accountKVLatestBatch) KVGeneration(owner tcommon.Address) (uint64, bool, error) {
	return w.readKVGeneration(owner)
}

func (w *accountKVLatestBatch) KVLatest(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	return w.readLatest(owner, generation, domain, key)
}

type kvIterEntry struct {
	value []byte
	owned bool
}

type accountKVLatestGenerationPrefixCollector interface {
	collectKVLatestPrefixInto(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, entries map[string]kvIterEntry) error
}

func (w *accountKVLatestBatch) collectLatestPrefixInto(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, entries map[string]kvIterEntry) error {
	if w == nil || w.latestStore == nil {
		return nil
	}
	if err := w.latestStore.IterateKVLatest(owner, generation, domain, prefix, func(key, value []byte) (bool, error) {
		entries[string(key)] = kvIterEntry{value: append([]byte(nil), value...), owned: true}
		return true, nil
	}); err != nil {
		return err
	}
	w.mergePendingPrefix(owner, generation, domain, prefix, entries)
	return nil
}

func (w *accountKVLatestBatch) iterateLatestPrefix(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, fn func(logicalKey, value []byte) (bool, error)) error {
	if w == nil || w.latestStore == nil {
		return nil
	}
	entries := make(map[string]kvIterEntry)
	if err := w.collectLatestPrefixInto(owner, generation, domain, prefix, entries); err != nil {
		return err
	}
	keys := make([]string, 0, len(entries))
	for key := range entries {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		item := entries[key]
		val := item.value
		if !item.owned {
			val = append([]byte(nil), val...)
		}
		cont, err := fn([]byte(key), val)
		if err != nil {
			return err
		}
		if !cont {
			return nil
		}
	}
	return nil
}

type accountKVDomainKey struct {
	domain kvdomains.KVDomain
	key    string
}

func (w *accountKVLatestBatch) hasPendingDomainHighByte(owner tcommon.Address, domainHighByte byte) bool {
	if len(w.pending) == 0 {
		return false
	}
	if domainHighByte == 0x02 {
		if w.pendingOtherDomain > 0 {
			return true
		}
		if w.pendingDomainCount(kvdomains.AccountLocalIndex) > 0 && w.mayHavePendingKV(owner, kvdomains.AccountLocalIndex) {
			return true
		}
		for _, domain := range accountSplitDomains {
			if w.pendingDomainCount(domain) > 0 && w.mayHavePendingKV(owner, domain) {
				return true
			}
		}
		return false
	}
	return true
}

func (w *accountKVLatestBatch) iterateLatestDomainGroup(owner tcommon.Address, generation uint64, domainHighByte byte, fn func(domain kvdomains.KVDomain, logicalKey, value []byte) (bool, error)) error {
	if w == nil || w.latestStore == nil {
		return nil
	}
	groupStore, ok := w.latestStore.(accountKVPhysicalDomainGroupIterStore)
	if !ok {
		return errDomainGroupIterUnsupported
	}
	if !w.hasPendingDomainHighByte(owner, domainHighByte) {
		return groupStore.IterateKVLatestDomainGroup(owner, generation, domainHighByte, fn)
	}
	entries := make(map[accountKVDomainKey][]byte)
	if err := groupStore.IterateKVLatestDomainGroup(owner, generation, domainHighByte, func(domain kvdomains.KVDomain, key, value []byte) (bool, error) {
		entries[accountKVDomainKey{domain: domain, key: string(key)}] = append([]byte(nil), value...)
		return true, nil
	}); err != nil {
		return err
	}
	ownerID := owner.AccountID()
	if domainHighByte == 0x02 {
		// Every 0x02xx domain (AccountLocalIndex 0x0200 and all 14 split
		// account domains 0x0201..0x020e) passes isPendingPrefixIndexedDomain,
		// so one owner-bucket lookup merges all pending 0x02xx puts and
		// tombstones without partial-merge edge cases.
		if keys, indexed := w.pendingPrefixKeys(accountKVLatestPendingGroup{owner: ownerID, generation: generation, domain: kvdomains.AccountLocalIndex}); indexed {
			for _, row := range keys {
				if row.generation != generation || byte(row.domain>>8) != 0x02 {
					continue
				}
				pending, present := w.pending[accountKVLatestPendingMapKey{owner: ownerID, generation: generation, domain: row.domain, logicalKey: row.logicalKey}]
				if !present {
					continue
				}
				dk := accountKVDomainKey{domain: row.domain, key: row.logicalKey}
				if pending.deleted {
					delete(entries, dk)
					continue
				}
				entries[dk] = append([]byte(nil), pending.value...)
			}
		} else {
			for key, pending := range w.pending {
				if key.owner != ownerID || key.generation != generation || byte(key.domain>>8) != 0x02 {
					continue
				}
				dk := accountKVDomainKey{domain: key.domain, key: key.logicalKey}
				if pending.deleted {
					delete(entries, dk)
					continue
				}
				entries[dk] = append([]byte(nil), pending.value...)
			}
		}
	} else {
		for key, pending := range w.pending {
			if key.owner != ownerID || key.generation != generation || byte(key.domain>>8) != domainHighByte {
				continue
			}
			dk := accountKVDomainKey{domain: key.domain, key: key.logicalKey}
			if pending.deleted {
				delete(entries, dk)
				continue
			}
			entries[dk] = append([]byte(nil), pending.value...)
		}
	}
	ordered := make([]accountKVDomainKey, 0, len(entries))
	for dk := range entries {
		ordered = append(ordered, dk)
	}
	slices.SortFunc(ordered, func(a, b accountKVDomainKey) int {
		if c := cmp.Compare(a.domain, b.domain); c != 0 {
			return c
		}
		return strings.Compare(a.key, b.key)
	})
	for _, dk := range ordered {
		cont, err := fn(dk.domain, []byte(dk.key), entries[dk])
		if err != nil {
			return err
		}
		if !cont {
			return nil
		}
	}
	return nil
}

// mergePendingPrefix applies pending puts and tombstones over durable rows.
// The presence hint only suppresses the pending search; callers still emit
// the durable rows they collected before reaching this method.
func (w *accountKVLatestBatch) mergePendingPrefix(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, entries map[string]kvIterEntry) {
	if len(w.pending) == 0 {
		return
	}
	if w.pendingDomainCount(domain) == 0 {
		if domain == kvdomains.AccountFrozenBandwidthAux {
			accountKVV1PendingOverlaySkipped.Inc(1)
		}
		return
	}
	if domain == kvdomains.AccountFrozenBandwidthAux {
		accountKVV1PendingOverlaySearched.Inc(1)
	}
	ownerID := owner.AccountID()
	logicalPrefix := string(prefix)
	group := accountKVLatestPendingGroup{owner: ownerID, generation: generation, domain: domain}
	if keys, indexed := w.pendingPrefixKeys(group); indexed {
		for _, row := range keys {
			if row.generation != generation || row.domain != domain || !strings.HasPrefix(row.logicalKey, logicalPrefix) {
				continue
			}
			key := row.logicalKey
			pending, present := w.pending[accountKVLatestPendingMapKey{owner: ownerID, generation: generation, domain: domain, logicalKey: key}]
			if !present {
				continue
			}
			if pending.deleted {
				delete(entries, key)
				continue
			}
			entries[key] = kvIterEntry{value: pending.value, owned: false}
		}
	} else {
		for key, pending := range w.pending {
			if key.owner != ownerID || key.generation != generation || key.domain != domain || !strings.HasPrefix(key.logicalKey, logicalPrefix) {
				continue
			}
			mapKey := key.logicalKey
			if pending.deleted {
				delete(entries, mapKey)
				continue
			}
			entries[mapKey] = kvIterEntry{value: pending.value, owned: false}
		}
	}
}

// isPendingPrefixIndexedDomain excludes high-churn point-only domains (notably
// ContractStorage, SystemDelegation, SystemDynamicProperty, SystemTapos) from
// pendingPrefixes so prunePendingPrefixIndex never rescans thousands of pending
// storage slots or system keys per block for hot owners such as USDT or
// SystemAccountAddress. Non-indexed domains safely fall back to the direct
// w.pending scan in mergePendingPrefix.
func isPendingPrefixIndexedDomain(domain kvdomains.KVDomain) bool {
	switch domain {
	case kvdomains.ContractStorage,
		kvdomains.SystemDelegation,
		kvdomains.SystemDynamicProperty,
		kvdomains.SystemTapos:
		return false
	default:
		return true
	}
}

// pendingPrefixBucketCapacity reserves a quarter of the current rows, rounded
// up and capped at 64 extra slots. The initial arena is at most 2x the row count.
func pendingPrefixBucketCapacity(size int) int {
	return size + min((size+3)/4, 64)
}

// pendingPrefixKeys amortizes a full overlay walk across repeated prefix
// requests. Small overlays and the first four requests per prune interval keep
// the original scan, avoiding index construction for sparse prefix workloads.
// Keys reference immutable, owned pending strings.
func (w *accountKVLatestBatch) pendingPrefixKeys(group accountKVLatestPendingGroup) ([]accountKVPendingPrefixKey, bool) {
	if !isPendingPrefixIndexedDomain(group.domain) {
		return nil, false
	}
	w.pendingPrefixMu.Lock()
	defer w.pendingPrefixMu.Unlock()
	if len(w.pending) == 0 {
		return nil, true
	}
	if len(w.pending) <= 256 {
		return nil, false
	}
	if w.pendingPrefixes == nil {
		if w.pendingPrefixScans < 4 {
			w.pendingPrefixScans++
			return nil, false
		}
		counts := make(map[tcommon.AccountID]int)
		for key := range w.pending {
			if !isPendingPrefixIndexedDomain(key.domain) {
				continue
			}
			counts[key.owner]++
		}
		// Reserve disjoint spans including slack. Each full slice expression
		// forces append to detach before it can reach the next owner.
		totalCapacity := 0
		for _, size := range counts {
			totalCapacity += pendingPrefixBucketCapacity(size)
		}
		arena := make([]accountKVPendingPrefixKey, totalCapacity)
		index := make(map[tcommon.AccountID][]accountKVPendingPrefixKey, len(counts))
		offset := 0
		for owner, size := range counts {
			end := offset + pendingPrefixBucketCapacity(size)
			index[owner] = arena[offset:offset:end]
			offset = end
		}
		for key := range w.pending {
			if !isPendingPrefixIndexedDomain(key.domain) {
				continue
			}
			index[key.owner] = append(index[key.owner], key.prefixKey())
		}
		w.pendingPrefixes = index
	}
	keys := w.pendingPrefixes[group.owner]
	if len(keys) > len(w.pending)/2 {
		return nil, false
	}
	return keys, true
}

func (w *accountKVLatestBatch) recyclePendingBlockBucket(b pendingBlockKeys) {
	clear(b.kv)
	b.number = 0
	if cap(b.kv) > 16384 {
		b.kv = nil
	} else {
		b.kv = b.kv[:0]
	}
	if cap(b.account) > 4096 {
		b.account = nil
	} else {
		b.account = b.account[:0]
	}
	if cap(b.generation) > 4096 {
		b.generation = nil
	} else {
		b.generation = b.generation[:0]
	}
	if len(w.freeBlockBuckets) < 16 && (cap(b.kv) > 0 || cap(b.account) > 0 || cap(b.generation) > 0) {
		w.freeBlockBuckets = append(w.freeBlockBuckets, b)
	}
}

func (w *accountKVLatestBatch) takePendingBlockBucket(blockNum uint64) pendingBlockKeys {
	if n := len(w.freeBlockBuckets); n > 0 {
		b := w.freeBlockBuckets[n-1]
		w.freeBlockBuckets[n-1] = pendingBlockKeys{}
		w.freeBlockBuckets = w.freeBlockBuckets[:n-1]
		b.number = blockNum
		return b
	}
	return pendingBlockKeys{number: blockNum}
}

func (w *accountKVLatestBatch) currentPendingBlockBucket() *pendingBlockKeys {
	if w.pendingBlocksBroken {
		return nil
	}
	if len(w.pendingBlocks) > w.pendingBlocksHead {
		last := &w.pendingBlocks[len(w.pendingBlocks)-1]
		if last.number == w.commitBlock {
			return last
		}
		if w.commitBlock < last.number {
			w.pendingBlocksBroken = true
			clear(w.pendingBlocks)
			clear(w.freeBlockBuckets)
			w.pendingBlocks = nil
			w.freeBlockBuckets = nil
			w.pendingBlocksHead = 0
			return nil
		}
	}
	w.pendingBlocks = append(w.pendingBlocks, w.takePendingBlockBucket(w.commitBlock))
	return &w.pendingBlocks[len(w.pendingBlocks)-1]
}

func (w *accountKVLatestBatch) indexPendingKey(key accountKVLatestPendingMapKey, existed bool) {
	if existed {
		return
	}
	w.adjustPendingDomainCount(key.domain, 1)
	if key.domain == kvdomains.ContractStorage && len(key.logicalKey) == OptimizedStorageRowKeyLength {
		w.pendingOptimizedStorage++
	}
	w.addPendingOwnerDomain(key.owner, key.domain)
	if !isPendingPrefixIndexedDomain(key.domain) {
		return
	}
	w.pendingPrefixMu.Lock()
	if w.pendingPrefixes != nil {
		bucket := w.pendingPrefixes[key.owner]
		if bucket == nil {
			bucket = make([]accountKVPendingPrefixKey, 0, 4)
		}
		w.pendingPrefixes[key.owner] = append(bucket, key.prefixKey())
	}
	w.pendingPrefixMu.Unlock()
}

func (w *accountKVLatestBatch) rememberPut(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey, value []byte) {
	if w == nil {
		return
	}
	w.rememberPutWithKey(accountKVLatestPendingKey(owner, generation, domain, logicalKey), append([]byte(nil), value...))
}

func (w *accountKVLatestBatch) rememberPutOwned(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey, value []byte) {
	if w == nil {
		return
	}
	w.rememberPutWithKey(accountKVLatestPendingKeyOwned(owner, generation, domain, logicalKey), value)
}

func (w *accountKVLatestBatch) lastBatchOpLayer() (uint64, bool) {
	if w == nil || w.batch == nil {
		return 0, false
	}
	tracker, ok := w.batch.(accountKVLayerTracker)
	if !ok {
		return 0, false
	}
	return tracker.LastOpLayerNumber()
}

func (w *accountKVLatestBatch) rememberPutWithKey(mapKey accountKVLatestPendingMapKey, value []byte) {
	if w.pending == nil {
		w.pending = make(map[accountKVLatestPendingMapKey]accountKVLatestPending)
	}
	opLayer, hasOpLayer := w.lastBatchOpLayer()
	prev, existed := w.pending[mapKey]
	w.indexPendingKey(mapKey, existed)
	if !existed || prev.number != w.commitBlock {
		if bucket := w.currentPendingBlockBucket(); bucket != nil {
			bucket.kv = append(bucket.kv, mapKey)
		}
	}
	w.pending[mapKey] = accountKVLatestPending{
		value:      value,
		number:     w.commitBlock,
		opLayer:    opLayer,
		hasOpLayer: hasOpLayer,
	}
}

func (w *accountKVLatestBatch) rememberAccountLatestPut(owner tcommon.Address, value []byte) {
	w.rememberAccountLatestPutOwned(owner, append([]byte(nil), value...))
}

func (w *accountKVLatestBatch) rememberAccountLatestPutOwned(owner tcommon.Address, value []byte) {
	if w == nil {
		return
	}
	if w.accountPending == nil {
		w.accountPending = make(map[tcommon.AccountID]accountLatestPending)
	}
	opLayer, hasOpLayer := w.lastBatchOpLayer()
	ownerID := owner.AccountID()
	prev, existed := w.accountPending[ownerID]
	if !existed || prev.number != w.commitBlock {
		if bucket := w.currentPendingBlockBucket(); bucket != nil {
			bucket.account = append(bucket.account, ownerID)
		}
	}
	w.accountPending[ownerID] = accountLatestPending{
		value:      value,
		number:     w.commitBlock,
		opLayer:    opLayer,
		hasOpLayer: hasOpLayer,
	}
}

func (w *accountKVLatestBatch) rememberAccountLatestDelete(owner tcommon.Address) {
	if w == nil {
		return
	}
	if w.accountPending == nil {
		w.accountPending = make(map[tcommon.AccountID]accountLatestPending)
	}
	opLayer, hasOpLayer := w.lastBatchOpLayer()
	ownerID := owner.AccountID()
	prev, existed := w.accountPending[ownerID]
	if !existed || prev.number != w.commitBlock {
		if bucket := w.currentPendingBlockBucket(); bucket != nil {
			bucket.account = append(bucket.account, ownerID)
		}
	}
	w.accountPending[ownerID] = accountLatestPending{
		deleted:    true,
		number:     w.commitBlock,
		opLayer:    opLayer,
		hasOpLayer: hasOpLayer,
	}
}

func (w *accountKVLatestBatch) rememberKVGenerationPut(owner tcommon.Address, generation uint64) {
	if w == nil {
		return
	}
	if w.generationPending == nil {
		w.generationPending = make(map[tcommon.AccountID]kvGenerationPending)
	}
	opLayer, hasOpLayer := w.lastBatchOpLayer()
	ownerID := owner.AccountID()
	prev, existed := w.generationPending[ownerID]
	if !existed || prev.number != w.commitBlock {
		if bucket := w.currentPendingBlockBucket(); bucket != nil {
			bucket.generation = append(bucket.generation, ownerID)
		}
	}
	w.generationPending[ownerID] = kvGenerationPending{
		generation: generation,
		number:     w.commitBlock,
		opLayer:    opLayer,
		hasOpLayer: hasOpLayer,
	}
}

func (w *accountKVLatestBatch) rememberKVGenerationDelete(owner tcommon.Address) {
	if w == nil {
		return
	}
	if w.generationPending == nil {
		w.generationPending = make(map[tcommon.AccountID]kvGenerationPending)
	}
	opLayer, hasOpLayer := w.lastBatchOpLayer()
	ownerID := owner.AccountID()
	prev, existed := w.generationPending[ownerID]
	if !existed || prev.number != w.commitBlock {
		if bucket := w.currentPendingBlockBucket(); bucket != nil {
			bucket.generation = append(bucket.generation, ownerID)
		}
	}
	w.generationPending[ownerID] = kvGenerationPending{
		deleted:    true,
		number:     w.commitBlock,
		opLayer:    opLayer,
		hasOpLayer: hasOpLayer,
	}
}

func (w *accountKVLatestBatch) rememberDelete(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) {
	if w == nil {
		return
	}
	if w.pending == nil {
		w.pending = make(map[accountKVLatestPendingMapKey]accountKVLatestPending)
	}
	opLayer, hasOpLayer := w.lastBatchOpLayer()
	mapKey := accountKVLatestPendingKey(owner, generation, domain, logicalKey)
	prev, existed := w.pending[mapKey]
	w.indexPendingKey(mapKey, existed)
	if !existed || prev.number != w.commitBlock {
		if bucket := w.currentPendingBlockBucket(); bucket != nil {
			bucket.kv = append(bucket.kv, mapKey)
		}
	}
	w.pending[mapKey] = accountKVLatestPending{
		deleted:    true,
		number:     w.commitBlock,
		opLayer:    opLayer,
		hasOpLayer: hasOpLayer,
	}
}

func (w *accountKVLatestBatch) rememberDeleteOwned(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) {
	if w == nil {
		return
	}
	if w.pending == nil {
		w.pending = make(map[accountKVLatestPendingMapKey]accountKVLatestPending)
	}
	opLayer, hasOpLayer := w.lastBatchOpLayer()
	mapKey := accountKVLatestPendingKeyOwned(owner, generation, domain, logicalKey)
	prev, existed := w.pending[mapKey]
	w.indexPendingKey(mapKey, existed)
	if !existed || prev.number != w.commitBlock {
		if bucket := w.currentPendingBlockBucket(); bucket != nil {
			bucket.kv = append(bucket.kv, mapKey)
		}
	}
	w.pending[mapKey] = accountKVLatestPending{
		deleted:    true,
		number:     w.commitBlock,
		opLayer:    opLayer,
		hasOpLayer: hasOpLayer,
	}
}

func accountKVLatestPendingKey(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) accountKVLatestPendingMapKey {
	return accountKVLatestPendingMapKey{
		owner:      owner.AccountID(),
		generation: generation,
		domain:     domain,
		logicalKey: string(logicalKey),
	}
}

// accountKVLatestPendingLookupKey borrows logicalKey only for the duration of
// a synchronous map lookup. Map hashing/comparison does not retain its string
// backing, so the hot latest-state read path avoids allocating an owned string.
// Inserts must continue to use accountKVLatestPendingKey or its Owned variant.
func accountKVLatestPendingLookupKey(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) accountKVLatestPendingMapKey {
	return accountKVLatestPendingMapKey{
		owner:      owner.AccountID(),
		generation: generation,
		domain:     domain,
		logicalKey: borrowedBytesString(logicalKey),
	}
}

func accountKVLatestPendingKeyOwned(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) accountKVLatestPendingMapKey {
	return accountKVLatestPendingMapKey{
		owner:      owner.AccountID(),
		generation: generation,
		domain:     domain,
		logicalKey: ownedBytesString(logicalKey),
	}
}

// kvCompositeKeyString owns the pre-hash map key domainBE2||key in one
// allocation. The previous []byte construction followed by string conversion
// copied every staged key twice.
func kvCompositeKeyString(domain kvdomains.KVDomain, key []byte) string {
	out := make([]byte, 2+len(key))
	binary.BigEndian.PutUint16(out, uint16(domain))
	copy(out[2:], key)
	return ownedBytesString(out)
}

// kvCompositeKeyString owns an immutable composite map key in the same
// per-block arena as dirty values and pre-images. Journal entries, kvDirty and
// commit plans all share the string backing; successful commit may drop the
// arena reference because any key transferred to blockbuffer keeps its chunk
// alive independently.
func (s *StateDB) kvCompositeKeyString(domain kvdomains.KVDomain, key []byte) string {
	out := s.kvEntryArena.alloc(2 + len(key))
	binary.BigEndian.PutUint16(out, uint16(domain))
	copy(out[2:], key)
	return ownedBytesString(out)
}

func kvCompositeHashKeyString(domain kvdomains.KVDomain, key tcommon.Hash) string {
	out := make([]byte, 2+len(key))
	binary.BigEndian.PutUint16(out, uint16(domain))
	copy(out[2:], key[:])
	return ownedBytesString(out)
}

func (s *StateDB) kvCompositeHashKeyString(domain kvdomains.KVDomain, key tcommon.Hash) string {
	out := s.kvEntryArena.alloc(2 + len(key))
	binary.BigEndian.PutUint16(out, uint16(domain))
	copy(out[2:], key[:])
	return ownedBytesString(out)
}

// appendKVCompositeHashKeyString appends the fixed-width composite key to a
// commit-owned arena and returns an immutable view of the appended bytes. The
// destination map keeps that backing allocation reachable after this helper
// returns. Callers must not mutate arena contents; appending is safe even if it
// grows because strings already returned keep their former backing arrays live.
func appendKVCompositeHashKeyString(arena *[]byte, domain kvdomains.KVDomain, key tcommon.Hash) string {
	start := len(*arena)
	*arena = binary.BigEndian.AppendUint16(*arena, uint16(domain))
	*arena = append(*arena, key[:]...)
	return ownedBytesString((*arena)[start:])
}

// lookupKVEntry builds the common <=64-byte logical key in stack storage. The
// transient []byte-to-string conversion is allocation-free for map lookup.
func lookupKVEntry(entries map[string]kvEntry, domain kvdomains.KVDomain, key []byte) (kvEntry, bool) {
	if len(entries) == 0 {
		return kvEntry{}, false
	}
	var stack [66]byte
	var composite []byte
	if size := 2 + len(key); size <= len(stack) {
		composite = stack[:size]
	} else {
		composite = make([]byte, size)
	}
	binary.BigEndian.PutUint16(composite, uint16(domain))
	copy(composite[2:], key)
	entry, ok := entries[string(composite)]
	return entry, ok
}

// accountUint32Key returns a transient big-endian split-domain row key. StateDB
// is execution-goroutine confined; every account-KV reader consumes the slice
// synchronously and every writer owns its composite key before returning.
func (s *StateDB) accountUint32Key(index uint32) []byte {
	key := s.accountUint32KeyScratch[:]
	binary.BigEndian.PutUint32(key, index)
	return key
}

func newKVEntry(value []byte, deleted bool) kvEntry {
	return newKVEntryInArena(value, deleted, nil)
}

func newKVHashEntry(value tcommon.Hash, deleted bool) kvEntry {
	return newKVEntryInArena(value[:], deleted, nil)
}

func (s *StateDB) newKVEntry(value []byte, deleted bool) kvEntry {
	return newKVEntryInArena(value, deleted, &s.kvEntryArena)
}

func (s *StateDB) newKVHashEntry(value tcommon.Hash, deleted bool) kvEntry {
	return newKVEntryInArena(value[:], deleted, &s.kvEntryArena)
}

func newKVEntryInArena(value []byte, deleted bool, arena *kvEntryArena) kvEntry {
	e := kvEntry{deleted: deleted}
	if deleted {
		return e
	}
	encodedSize := rawdb.StateKVLatestValueSize(value)
	size := encodedSize
	compact := encodedSize != len(value)+1
	if compact {
		size += len(value)
	}
	var owned []byte
	if arena == nil {
		owned = make([]byte, size)
	} else {
		owned = arena.alloc(size)
	}
	if compact {
		e.val = owned[:len(value):len(value)]
		copy(e.val, value)
		e.wrapped = rawdb.AppendStateKVLatestValue(owned[len(value):len(value)], value)
	} else {
		e.wrapped = rawdb.AppendStateKVLatestValue(owned[:0], value)
		e.val = e.wrapped[1:]
	}
	return e
}

func (e kvEntry) encodedValue() []byte {
	if len(e.wrapped) > 0 {
		return e.wrapped
	}
	return rawdb.EncodeStateKVLatestValue(e.val)
}

func wrapKVValue(value []byte) []byte {
	return rawdb.EncodeStateKVLatestValue(value)
}

func (s *StateDB) setKVEntryPrev(e *kvEntry, value []byte, exists bool) {
	e.prevLoaded = true
	e.prevExists = exists
	if exists {
		e.prev = s.kvEntryArena.clone(value)
		return
	}
	e.prev = nil
}

func (e *kvEntry) inheritPrev(prev kvEntry) {
	if !prev.prevLoaded {
		return
	}
	e.prevLoaded = true
	e.prevExists = prev.prevExists
	if prev.prevExists {
		// prev is immutable once installed in kvDirty. Journal entries and reset
		// snapshots keep its backing alive, so replacements can share the durable
		// pre-image instead of copying it for every same-block overwrite.
		e.prev = prev.prev
	}
}

func (e kvEntry) latestNoop() (bool, bool) {
	if !e.prevLoaded {
		return false, false
	}
	if e.deleted {
		return !e.prevExists, true
	}
	return e.prevExists && bytes.Equal(e.prev, e.val), true
}

func splitKVCompositeKey(composite []byte) (kvdomains.KVDomain, []byte, bool) {
	if len(composite) < 2 {
		return 0, nil, false
	}
	domain := kvdomains.KVDomain(binary.BigEndian.Uint16(composite[:2]))
	return domain, append([]byte(nil), composite[2:]...), true
}

func splitKVCompositeKeyView(composite []byte) (kvdomains.KVDomain, []byte, bool) {
	if len(composite) < 2 {
		return 0, nil, false
	}
	domain := kvdomains.KVDomain(binary.BigEndian.Uint16(composite[:2]))
	return domain, composite[2:], true
}

func (s *StateDB) accountKVIndex() accountKVIndexStore {
	if s.accountKVIndexStore != nil {
		return s.accountKVIndexStore
	}
	return s.db.DiskDB()
}

func (s *StateDB) accountKVPhysicalLatestStore() accountKVPhysicalLatestStore {
	index := s.accountKVIndex()
	return newRawdbAccountKVPhysicalLatestStore(index, index)
}

func (s *StateDB) setAccountKVLatestView(reader statedomains.LatestReader, iterator statedomains.Iterator) {
	if s == nil {
		return
	}
	if current, ok := s.accountKVLatestReader.(historicalLatestView); ok {
		if next, sameType := reader.(historicalLatestView); sameType && current == next {
			return
		}
	}
	if _, historical := reader.(historicalLatestView); historical {
		s.oldRewardVICache = nil
	}
	s.clearLegacyDelegationCache()
	s.clearLegacyStorageRowCache()
	s.clearCleanLogicalStorageCache()
	s.evictCleanViewObjects()
	s.accountKVLatestReader = reader
	s.accountKVLatestIterator = iterator
}

func (s *StateDB) clearCleanLogicalStorageCache() {
	if s == nil {
		return
	}
	for _, obj := range s.stateObjects {
		if obj == nil || len(obj.storage) == 0 {
			continue
		}
		if len(obj.dirtyStorage) == 0 {
			obj.releaseStorage()
			continue
		}
		for k := range obj.storage {
			if _, dirty := obj.dirtyStorage[k]; !dirty {
				delete(obj.storage, k)
			}
		}
	}
}

func (s *StateDB) readAccountKVLatest(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	if s != nil && s.accountKVLatestReader != nil {
		if reader, ok := s.accountKVLatestReader.(accountKVLatestGenerationReader); ok {
			return reader.KVLatest(owner, generation, domain, key)
		}
		return s.accountKVLatestReader.GetLatest(owner, domain, key)
	}
	return s.accountKVPhysicalLatestStore().ReadKVLatest(owner, generation, domain, key)
}

func (s *StateDB) readAccountKVLatestForDecoding(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	return s.readAccountKVLatestForDecodingRecorded(owner, generation, domain, key)
}

func (s *StateDB) readAccountKVLatestForDecodingRecorded(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	return s.readAccountKVLatestBorrowed(owner, generation, domain, key, true)
}

func (s *StateDB) readAccountKVLatestBorrowed(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte, countStoragePending bool) ([]byte, bool, error) {
	if s != nil && s.storageReadScope != nil {
		return s.readCanonicalAccountKVLatest(owner, generation, domain, key, countStoragePending)
	}
	if s != nil && s.accountKVLatestReader != nil {
		if reader, ok := s.accountKVLatestReader.(accountKVLatestDecodingIntoBorrower); ok {
			return reader.kvLatestForDecodingInto(owner, generation, domain, key, &s.kvDecodeScratch)
		}
		if reader, ok := s.accountKVLatestReader.(accountKVLatestDecodingBorrower); ok {
			return reader.kvLatestForDecoding(owner, generation, domain, key)
		}
		if reader, ok := s.accountKVLatestReader.(accountKVLatestGenerationReader); ok {
			return reader.KVLatest(owner, generation, domain, key)
		}
		return s.accountKVLatestReader.GetLatest(owner, domain, key)
	}
	store := s.accountKVPhysicalLatestStore()
	if reader, ok := store.(accountKVLatestNoCopyIntoPhysicalStore); ok {
		return reader.ReadKVLatestNoCopyInto(owner, generation, domain, key, &s.kvDecodeScratch)
	}
	if reader, ok := store.(accountKVLatestNoCopyPhysicalStore); ok {
		return reader.ReadKVLatestNoCopy(owner, generation, domain, key)
	}
	return store.ReadKVLatest(owner, generation, domain, key)
}

func (s *StateDB) iterateAccountKVLatest(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, fn func(key, value []byte) (bool, error)) error {
	if s != nil && s.accountKVLatestIterator != nil {
		if iterator, ok := s.accountKVLatestIterator.(accountKVLatestGenerationIterator); ok {
			return iterator.KVLatestPrefix(owner, generation, domain, prefix, fn)
		}
		return s.accountKVLatestIterator.DomainIterate(owner, domain, prefix, fn)
	}
	return s.accountKVPhysicalLatestStore().IterateKVLatest(owner, generation, domain, prefix, fn)
}

func (s *StateDB) collectAccountKVLatestInto(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, entries map[string]kvIterEntry) error {
	if s != nil && s.accountKVLatestIterator != nil {
		if collector, ok := s.accountKVLatestIterator.(accountKVLatestGenerationPrefixCollector); ok {
			return collector.collectKVLatestPrefixInto(owner, generation, domain, prefix, entries)
		}
		return s.iterateAccountKVLatest(owner, generation, domain, prefix, func(key, value []byte) (bool, error) {
			entries[string(key)] = kvIterEntry{value: append([]byte(nil), value...), owned: true}
			return true, nil
		})
	}
	return s.accountKVPhysicalLatestStore().IterateKVLatest(owner, generation, domain, prefix, func(key, value []byte) (bool, error) {
		entries[string(key)] = kvIterEntry{value: append([]byte(nil), value...), owned: true}
		return true, nil
	})
}

func (s *StateDB) readStateAccountLatest(owner tcommon.Address) ([]byte, bool, error) {
	if s != nil && s.flatLatestReader != nil {
		return s.flatLatestReader.AccountLatest(owner)
	}
	return s.accountKVPhysicalLatestStore().ReadAccountLatest(owner)
}

func (s *StateDB) readStateAccountLatestForHydration(owner tcommon.Address) ([]byte, bool, error) {
	if s != nil && s.storageReadScope != nil {
		return s.readCanonicalStateAccountLatest(owner)
	}
	if s != nil && s.flatLatestReader != nil {
		if reader, ok := s.flatLatestReader.(accountLatestHydrationBorrower); ok {
			return reader.accountLatestForHydration(owner)
		}
		return s.flatLatestReader.AccountLatest(owner)
	}
	store := s.accountKVPhysicalLatestStore()
	if reader, ok := store.(accountLatestNoCopyPhysicalStore); ok {
		return reader.ReadAccountLatestNoCopy(owner)
	}
	return store.ReadAccountLatest(owner)
}

func (s *StateDB) readCanonicalStateAccountLatest(owner tcommon.Address) ([]byte, bool, error) {
	reader, ok := s.flatLatestReader.(*commitScopeLatestReader)
	if !ok || reader != s.storageReadScopeReader || reader.state != s || reader.writer == nil || reader.atomicScope != nil || reader.writer.index != s.accountKVIndex() {
		return nil, false, fmt.Errorf("state: canonical storage reader changed within block")
	}
	if pending, ok := reader.writer.accountPending[owner.AccountID()]; ok {
		if pending.deleted {
			return nil, false, nil
		}
		return pending.value, true, nil
	}
	return rawdb.ReadStateAccountLatestNoCopy(s.storageReadScope, owner)
}

func (s *StateDB) readStateKVGeneration(owner tcommon.Address) (uint64, bool, error) {
	return s.readDurableStateKVGeneration(owner)
}

func (s *StateDB) readDurableStateKVGeneration(owner tcommon.Address) (uint64, bool, error) {
	if s != nil && s.storageReadScope != nil {
		return s.readCanonicalStateKVGeneration(owner)
	}
	if s != nil && s.flatLatestReader != nil {
		return s.flatLatestReader.KVGeneration(owner)
	}
	return s.accountKVPhysicalLatestStore().ReadKVGeneration(owner)
}

func (s *StateDB) nextAccountKVGeneration(owner tcommon.Address, prev *stateObject) (uint64, error) {
	nextGen, _, _, err := s.nextAccountKVGenerationWithDurable(owner, prev)
	return nextGen, err
}

func (s *StateDB) nextAccountKVGenerationWithDurable(owner tcommon.Address, prev *stateObject) (nextGen uint64, durableGen uint64, durableExists bool, err error) {
	if prev != nil {
		if prev.accountKVGeneration == math.MaxUint64 {
			return 0, 0, false, s.recordStateError("recreate account", errors.New("KV generation overflow"))
		}
		return prev.accountKVGeneration + 1, prev.accountKVGeneration, true, nil
	}
	gen, ok, readErr := s.readStateKVGeneration(owner)
	if readErr != nil {
		return 0, 0, false, s.recordStateError(fmt.Sprintf("read account kv generation %s", owner.Hex()), readErr)
	}
	durableGen, durableExists = gen, ok
	// Consult BOTH the current chronological effective generation/synthetic
	// occupancy AND the settled (overlay -> flushed -> copied) occupancy
	// floor so an unaccepted disappearance preview cannot hide a settled or
	// accepted owner from replacement while rollback-invalidated local layers
	// are uniformly excluded.
	if fg, okFG := s.effectiveCurrentKVGeneration(owner); okFG && fg.curExists {
		if !ok || fg.curGen > gen {
			gen = fg.curGen
			ok = true
		}
	}
	if fg, okFG := s.settledKVGeneration(owner); okFG && fg.curExists {
		if !ok || fg.curGen > gen {
			gen = fg.curGen
			ok = true
		}
	}
	if st, okSynth := s.effectiveCurrentSyntheticOwner(owner); okSynth {
		if !ok || st.gen > gen {
			gen = st.gen
			ok = true
		}
	}
	if st, okSynth := s.settledSyntheticOwner(owner); okSynth {
		if !ok || st.gen > gen {
			gen = st.gen
			ok = true
		}
	}
	if ok {
		if gen == math.MaxUint64 {
			return 0, 0, false, s.recordStateError("create account", errors.New("KV generation overflow"))
		}
		return gen + 1, durableGen, durableExists, nil
	}
	return 0, durableGen, durableExists, nil
}

// hasFreshAccountKVGeneration reports that the current physical KV namespace
// has not reached durable latest state yet. created covers first incarnations
// (generation zero) and recreations; accountKVGenerationDirty also covers an
// explicit ResetAccountKV on an otherwise existing object.
func hasFreshAccountKVGeneration(obj *stateObject) bool {
	return obj != nil && (obj.created || obj.accountKVGenerationDirty)
}

// GetAccountKV reads a generic-KV value for owner. Returns (value, exists, err).
func (s *StateDB) GetAccountKV(owner tcommon.Address, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	if !kvdomains.IsRegistered(domain) {
		return nil, false, fmt.Errorf("account kv: unregistered domain %#04x", uint16(domain))
	}
	obj := s.getStateObject(owner)
	if obj == nil && s.Error() != nil {
		return nil, false, s.Error()
	}
	if obj == nil || obj.deleted {
		return nil, false, nil
	}
	if e, ok := lookupKVEntry(obj.kvDirty, domain, key); ok {
		if e.deleted {
			return nil, false, nil
		}
		return append([]byte{}, e.val...), true, nil
	}
	if hasFreshAccountKVGeneration(obj) {
		// A first incarnation, post-delete recreation, or explicit generation
		// reset owns a fresh KV namespace. Missing dirty entries are therefore
		// known absent without consulting an older durable generation.
		recordFreshAccountKVPointReadsAvoided(1)
		return nil, false, nil
	}
	return s.readAccountKVLatest(owner, obj.accountKVGeneration, domain, key)
}

// getAccountKVForDecoding borrows immutable state bytes for immediate package-
// internal decoding. Callers must neither mutate nor retain the returned slice.
// GetAccountKV remains the owning public API.
func (s *StateDB) getAccountKVForDecoding(owner tcommon.Address, domain kvdomains.KVDomain, key []byte) (value []byte, exists bool, err error) {
	return s.getAccountKVForDecodingFromObject(nil, owner, domain, key)
}

// getAccountKVForDecodingFromObject reuses an object already resolved by the
// current read. It preserves the generic dirty/fresh/latest order.
func (s *StateDB) getAccountKVForDecodingFromObject(obj *stateObject, owner tcommon.Address, domain kvdomains.KVDomain, key []byte) (value []byte, exists bool, err error) {
	return s.getAccountKVForDecodingFromObjectRecorded(obj, owner, domain, key)
}

// getAccountKVForDecodingFromObjectRecorded is the internal counterpart of
// getAccountKVForDecodingFromObject.
func (s *StateDB) getAccountKVForDecodingFromObjectRecorded(obj *stateObject, owner tcommon.Address, domain kvdomains.KVDomain, key []byte) (value []byte, exists bool, err error) {
	defer func() {
		if err != nil {
			err = s.recordStateError(fmt.Sprintf("read rooted account kv %s domain=%d key=%x", owner.Hex(), domain, key), err)
		}
	}()
	if !kvdomains.IsRegistered(domain) {
		return nil, false, fmt.Errorf("account kv: unregistered domain %#04x", uint16(domain))
	}
	if obj == nil {
		obj = s.getStateObject(owner)
	}
	if obj == nil && s.Error() != nil {
		return nil, false, s.Error()
	}
	if obj == nil || obj.deleted {
		return nil, false, nil
	}
	if e, ok := lookupKVEntry(obj.kvDirty, domain, key); ok {
		if e.deleted {
			return nil, false, nil
		}
		return e.val, true, nil
	}
	if hasFreshAccountKVGeneration(obj) {
		recordFreshAccountKVPointReadsAvoided(1)
		return nil, false, nil
	}
	return s.readAccountKVLatestForDecodingRecorded(owner, obj.accountKVGeneration, domain, key)
}

// GetAccountKVAsOf reconstructs owner's domain key at the end of targetBlock
// using the flat-domain change-set history. Blocks are mapped to their stored
// end txNum when a StateTxRange row is available.
func (s *StateDB) GetAccountKVAsOf(owner tcommon.Address, domain kvdomains.KVDomain, key []byte, targetBlock, headBlock uint64) ([]byte, bool, error) {
	if !kvdomains.IsRegistered(domain) {
		return nil, false, fmt.Errorf("account kv: unregistered domain %#04x", uint16(domain))
	}
	targetTxNum, err := snapshots.StateDomainHistoryTxNumAtBlockEnd(s.accountKVIndex(), targetBlock)
	if err != nil {
		return nil, false, err
	}
	headTxNum, err := snapshots.StateDomainHistoryTxNumAtBlockEnd(s.accountKVIndex(), headBlock)
	if err != nil {
		return nil, false, err
	}
	return s.GetAccountKVAsOfTxNum(owner, domain, key, targetTxNum, headTxNum)
}

// GetAccountKVAsOfTxNum reconstructs owner's domain key at the end of
// targetTxNum. This is the txNum-native archive read path used by
// Erigon-style history.
func (s *StateDB) GetAccountKVAsOfTxNum(owner tcommon.Address, domain kvdomains.KVDomain, key []byte, targetTxNum, headTxNum uint64) ([]byte, bool, error) {
	if !kvdomains.IsRegistered(domain) {
		return nil, false, fmt.Errorf("account kv: unregistered domain %#04x", uint16(domain))
	}
	idx := s.accountKVIndex()
	if idx == nil {
		return nil, false, ErrStateDomainHistoryUnavailable
	}
	cfg, err := stateDomainHistoryConfig()
	if err != nil {
		return nil, false, err
	}
	if cfg.ReadHotAccountKVAsOf == nil {
		return nil, false, ErrStateDomainHistoryUnavailable
	}
	if !tcommon.IsSystemAccount(owner) && domain != kvdomains.ContractRuntimeState && domain != kvdomains.WitnessCapsule && cfg.ReadHotAccountLatestAsOf != nil {
		if _, exists, err := cfg.ReadHotAccountLatestAsOf(idx, owner, targetTxNum, headTxNum); err != nil || !exists {
			return nil, false, err
		}
	}
	return cfg.ReadHotAccountKVAsOf(idx, owner, domain, key, targetTxNum, headTxNum)
}

// IterateAccountKVAsOf reconstructs a domain prefix at the end of targetBlock
// using the flat-domain change-set history.
func (s *StateDB) IterateAccountKVAsOf(owner tcommon.Address, domain kvdomains.KVDomain, prefix []byte, targetBlock, headBlock uint64, fn func(key, value []byte) (bool, error)) error {
	if !kvdomains.IsRegistered(domain) {
		return fmt.Errorf("account kv: unregistered domain %#04x", uint16(domain))
	}
	targetTxNum, err := snapshots.StateDomainHistoryTxNumAtBlockEnd(s.accountKVIndex(), targetBlock)
	if err != nil {
		return err
	}
	headTxNum, err := snapshots.StateDomainHistoryTxNumAtBlockEnd(s.accountKVIndex(), headBlock)
	if err != nil {
		return err
	}
	return s.IterateAccountKVAsOfTxNum(owner, domain, prefix, targetTxNum, headTxNum, fn)
}

// IterateAccountKVAsOfTxNum reconstructs a domain prefix at the end of
// targetTxNum using txNum-native flat-domain history.
func (s *StateDB) IterateAccountKVAsOfTxNum(owner tcommon.Address, domain kvdomains.KVDomain, prefix []byte, targetTxNum, headTxNum uint64, fn func(key, value []byte) (bool, error)) error {
	if !kvdomains.IsRegistered(domain) {
		return fmt.Errorf("account kv: unregistered domain %#04x", uint16(domain))
	}
	idx := s.accountKVIndex()
	if idx == nil {
		return ErrStateDomainHistoryUnavailable
	}
	cfg, err := stateDomainHistoryConfig()
	if err != nil {
		return err
	}
	if cfg.IterateHotAccountKVPrefixAsOf == nil {
		return ErrStateDomainHistoryUnavailable
	}
	if !tcommon.IsSystemAccount(owner) && domain != kvdomains.ContractRuntimeState && domain != kvdomains.WitnessCapsule && cfg.ReadHotAccountLatestAsOf != nil {
		if _, exists, err := cfg.ReadHotAccountLatestAsOf(idx, owner, targetTxNum, headTxNum); err != nil || !exists {
			return err
		}
	}
	return cfg.IterateHotAccountKVPrefixAsOf(idx, owner, domain, prefix, targetTxNum, headTxNum, fn)
}

// GetAccountKVBatch resolves many keys in one owner/domain, returning
// name->value for present keys. The dirty overlay is consulted first per key,
// matching GetAccountKV.
func (s *StateDB) GetAccountKVBatch(owner tcommon.Address, domain kvdomains.KVDomain, keys [][]byte) (map[string][]byte, error) {
	if !kvdomains.IsRegistered(domain) {
		return nil, fmt.Errorf("account kv: unregistered domain %#04x", uint16(domain))
	}
	out := make(map[string][]byte, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	hadErr := s.Error() != nil
	obj := s.getStateObject(owner)
	if !hadErr {
		if err := s.Error(); err != nil {
			return nil, err
		}
	}
	if obj == nil && s.Error() != nil {
		return nil, s.Error()
	}
	if obj == nil || obj.deleted {
		return out, nil
	}
	pending := make([][]byte, 0, len(keys))
	for _, key := range keys {
		if e, ok := lookupKVEntry(obj.kvDirty, domain, key); ok {
			if !e.deleted {
				out[string(key)] = append([]byte{}, e.val...)
			}
			continue
		}
		if hasFreshAccountKVGeneration(obj) {
			recordFreshAccountKVPointReadsAvoided(1)
			continue
		}
		pending = append(pending, key)
	}
	if len(pending) == 0 {
		return out, nil
	}
	if reader, ok := s.accountKVLatestReader.(accountKVLatestGenerationBatchReader); ok {
		values, err := reader.KVLatestBatch(owner, obj.accountKVGeneration, domain, pending)
		if err != nil {
			return nil, s.recordStateError(fmt.Sprintf("batch read account kv %s domain=%d", owner.Hex(), domain), err)
		}
		for key, value := range values {
			out[key] = value
		}
		return out, nil
	}
	for _, key := range pending {
		value, ok, err := s.readAccountKVLatest(owner, obj.accountKVGeneration, domain, key)
		if err != nil {
			return nil, s.recordStateError(fmt.Sprintf("batch read account kv %s domain=%d key=%x", owner.Hex(), domain, key), err)
		}
		if ok {
			out[string(key)] = value
		}
	}
	return out, nil
}

// IterateAccountKV iterates the current StateDB view for owner's domain and
// logical prefix. The physical latest-state index supplies the committed rows;
// the in-memory dirty overlay is merged on top so callers see uncommitted puts
// and tombstones consistently with GetAccountKV.
func (s *StateDB) IterateAccountKV(owner tcommon.Address, domain kvdomains.KVDomain, prefix []byte, fn func(key, value []byte) (bool, error)) error {
	if !kvdomains.IsRegistered(domain) {
		return fmt.Errorf("account kv: unregistered domain %#04x", uint16(domain))
	}
	obj := s.getStateObject(owner)
	if obj == nil && s.Error() != nil {
		return s.Error()
	}
	if obj == nil || obj.deleted {
		return nil
	}
	entries := make(map[string]kvIterEntry)
	if hasFreshAccountKVGeneration(obj) {
		recordFreshAccountKVPrefixIteratorAvoided()
	} else {
		if err := s.collectAccountKVLatestInto(owner, obj.accountKVGeneration, domain, prefix, entries); err != nil {
			return s.recordStateError("iterate account KV", err)
		}
	}
	if len(obj.kvDirty) > 0 {
		prefixStr := borrowedBytesString(prefix)
		for mapKey, entry := range obj.kvDirty {
			d, logicalKey, ok := splitKVCompositeKeyString(mapKey)
			if !ok || d != domain || !strings.HasPrefix(logicalKey, prefixStr) {
				continue
			}
			if entry.deleted {
				delete(entries, logicalKey)
				continue
			}
			entries[logicalKey] = kvIterEntry{value: entry.val, owned: false}
		}
	}
	keys := make([]string, 0, len(entries))
	for key := range entries {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		item := entries[key]
		val := item.value
		if !item.owned {
			val = append([]byte(nil), val...)
		}
		cont, err := fn([]byte(key), val)
		if err != nil {
			return err
		}
		if !cont {
			return nil
		}
	}
	return nil
}

// SetAccountKV stages a generic-KV write for owner (creating the account if absent).
func (s *StateDB) SetAccountKV(owner tcommon.Address, domain kvdomains.KVDomain, key, value []byte) error {
	if err := s.Error(); err != nil {
		return err
	}
	if err := s.setAccountKV(owner, domain, key, value, true); err != nil {
		return s.recordStateError(fmt.Sprintf("write rooted account kv %s domain=%d key=%x", owner.Hex(), domain, key), err)
	}
	return nil
}

// setAccountKVWrappedOwned stages a value that is already encoded as
// the canonical latest-value envelope in immutable caller-owned storage. It transfers that
// storage into the dirty overlay instead of copying value into kvEntryArena a
// second time. Callers must not mutate wrapped after this call.
func (s *StateDB) setAccountKVWrappedOwned(owner tcommon.Address, domain kvdomains.KVDomain, key, wrapped []byte) error {
	if err := s.Error(); err != nil {
		return err
	}
	value, err := rawdb.DecodeStateKVLatestValueNoCopy(wrapped)
	if err != nil {
		return s.recordStateError("write rooted account kv owned value", err)
	}
	if err := s.setAccountKVPrepared(owner, domain, key, value, wrapped, true); err != nil {
		return s.recordStateError(fmt.Sprintf("write rooted account kv %s domain=%d key=%x", owner.Hex(), domain, key), err)
	}
	return nil
}

// SetAccountKVFinal stages a block-final generic-KV write without appending a
// transaction-snapshot journal entry. Use only after transaction execution is
// complete; ordinary actuator/VM paths must keep using SetAccountKV.
func (s *StateDB) SetAccountKVFinal(owner tcommon.Address, domain kvdomains.KVDomain, key, value []byte) error {
	if err := s.Error(); err != nil {
		return err
	}
	if err := s.setAccountKV(owner, domain, key, value, false); err != nil {
		return s.recordStateError(fmt.Sprintf("write final rooted account kv %s domain=%d key=%x", owner.Hex(), domain, key), err)
	}
	return nil
}

func (s *StateDB) setAccountKV(owner tcommon.Address, domain kvdomains.KVDomain, key, value []byte, journal bool) error {
	return s.setAccountKVPrepared(owner, domain, key, value, nil, journal)
}

func (s *StateDB) warmStorageLayoutForConflictCheck(obj *stateObject, domain kvdomains.KVDomain) error {
	if domain != kvdomains.ContractStorage || obj == nil || len(obj.dirtyStorage) == 0 {
		return nil
	}
	if _, _, _, ok := s.resolveStorageLayoutForObject(obj); !ok {
		if err := s.Error(); err != nil {
			return err
		}
		return s.recordStateError("resolve storage layout", fmt.Errorf("resolve storage layout for %s failed", obj.address.Hex()))
	}
	return nil
}

func (s *StateDB) setAccountKVPrepared(owner tcommon.Address, domain kvdomains.KVDomain, key, value, ownedWrapped []byte, journal bool) error {
	if !kvdomains.IsRegistered(domain) {
		return fmt.Errorf("account kv: unregistered domain %#04x", uint16(domain))
	}
	obj := s.getOrCreateAccount(owner)
	if obj == nil {
		if err := s.Error(); err != nil {
			return err
		}
		return fmt.Errorf("account kv: create account %s failed", owner.Hex())
	}
	var (
		prevValue  []byte
		prevExists bool
		prevLoaded bool
	)
	// Warm the contract storage layout BEFORE any borrowed durable read so a
	// cold ContractMetadata reload cannot reuse s.kvDecodeScratch after
	// prevValue is borrowed. Reconciliation still runs only after the durable
	// read succeeds so read failures never mutate dirtyStorage or the journal.
	if err := s.warmStorageLayoutForConflictCheck(obj, domain); err != nil {
		return err
	}
	prevDirty, dirty := lookupKVEntry(obj.kvDirty, domain, key)
	if !dirty {
		if domain == kvdomains.ContractStorage && obj.overrideClearedStorage {
			prevLoaded = true
		} else if hasFreshAccountKVGeneration(obj) {
			// A fresh generation cannot have durable rows. Record that exact
			// absent pre-image so no-op/history planning does not retry the read.
			recordFreshAccountKVPreimageReadAvoided()
			prevLoaded = true
		} else {
			current, exists, err := s.readAccountKVLatestBorrowed(owner, obj.accountKVGeneration, domain, key, false)
			if err != nil {
				return err
			}
			prevValue = current
			prevExists = exists
			prevLoaded = true
		}
	}
	return s.setAccountKVResolved(obj, domain, key, value, ownedWrapped, journal, prevValue, prevExists, prevLoaded, prevDirty, dirty)
}

func (s *StateDB) setAccountKVFinalWithPrev(owner tcommon.Address, domain kvdomains.KVDomain, key, prev, value []byte, prevExists bool) error {
	return s.setAccountKVWithPrev(owner, domain, key, value, false, prev, prevExists, true)
}

// setAccountKVFinalNoRead stages block-final bookkeeping writes whose caller
// already knows the value changed. History-enabled commits still read the
// previous value later when writing the domain change-set.
func (s *StateDB) setAccountKVFinalNoRead(owner tcommon.Address, domain kvdomains.KVDomain, key, value []byte) error {
	return s.setAccountKVWithPrev(owner, domain, key, value, false, nil, false, false)
}

func (s *StateDB) setAccountKVWithPrev(owner tcommon.Address, domain kvdomains.KVDomain, key, value []byte, journal bool, prevValue []byte, prevExists, prevLoaded bool) error {
	if !kvdomains.IsRegistered(domain) {
		return fmt.Errorf("account kv: unregistered domain %#04x", uint16(domain))
	}
	obj := s.getOrCreateAccount(owner)
	if obj == nil {
		if err := s.Error(); err != nil {
			return err
		}
		return fmt.Errorf("account kv: create account %s failed", owner.Hex())
	}
	if err := s.warmStorageLayoutForConflictCheck(obj, domain); err != nil {
		return err
	}
	prevDirty, dirty := lookupKVEntry(obj.kvDirty, domain, key)
	return s.setAccountKVResolved(obj, domain, key, value, nil, journal, prevValue, prevExists, prevLoaded, prevDirty, dirty)
}

func (s *StateDB) recordAccountKVWriteErr(obj *stateObject, domain kvdomains.KVDomain, key []byte, err error) error {
	if err != nil && s.Error() == nil {
		return s.recordStateError(fmt.Sprintf("write rooted account kv %s domain=%d key=%x", obj.address.Hex(), domain, key), err)
	}
	return err
}

func (s *StateDB) recordAccountKVDeleteErr(owner tcommon.Address, domain kvdomains.KVDomain, key []byte, err error) error {
	if err != nil && s.Error() == nil {
		return s.recordStateError(fmt.Sprintf("delete rooted account kv %s domain=%d key=%x", owner.Hex(), domain, key), err)
	}
	return err
}

func (s *StateDB) setAccountKVForObjectWithPrev(obj *stateObject, domain kvdomains.KVDomain, key, value []byte, journal bool, prevValue []byte, prevExists, prevLoaded bool) error {
	if obj == nil {
		if err := s.Error(); err != nil {
			return err
		}
		return errors.New("account kv: nil state object")
	}
	if err := s.Error(); err != nil {
		return err
	}
	if !kvdomains.IsRegistered(domain) {
		return s.recordAccountKVWriteErr(obj, domain, key, fmt.Errorf("account kv: unregistered domain %#04x", uint16(domain)))
	}
	if err := s.warmStorageLayoutForConflictCheck(obj, domain); err != nil {
		return s.recordAccountKVWriteErr(obj, domain, key, err)
	}
	prevDirty, dirty := lookupKVEntry(obj.kvDirty, domain, key)
	if !dirty {
		if prevLoaded {
			// Caller supplied exact durable pre-image.
		} else if domain == kvdomains.ContractStorage && obj.overrideClearedStorage {
			prevLoaded = true
		} else if hasFreshAccountKVGeneration(obj) {
			recordFreshAccountKVPreimageReadAvoided()
			prevLoaded = true
		} else {
			current, exists, err := s.readAccountKVLatestBorrowed(obj.address, obj.accountKVGeneration, domain, key, false)
			if err != nil {
				return s.recordAccountKVWriteErr(obj, domain, key, err)
			}
			prevValue = current
			prevExists = exists
			prevLoaded = true
		}
	}
	if err := s.setAccountKVResolved(obj, domain, key, value, nil, journal, prevValue, prevExists, prevLoaded, prevDirty, dirty); err != nil {
		return s.recordAccountKVWriteErr(obj, domain, key, err)
	}
	return nil
}

// writeLegacyContractStorageRowKV is the specialized ContractStorage (32-byte
// physical row, journal=true) fast path used by LegacyTVMStorageCommitter and
// WriteLegacyTVMStorageRow. It preserves exact setAccountKVForObjectWithPrev /
// deleteAccountKVForObjectWithPrev semantics while bypassing generic domain
// dispatch, defer setup, and non-storage cache invalidations.
func (s *StateDB) writeLegacyContractStorageRowKV(obj *stateObject, key, value tcommon.Hash, deleted bool, prevValue []byte, prevExists, prevLoaded bool) error {
	if obj == nil {
		if err := s.Error(); err != nil {
			return err
		}
		return errors.New("account kv: nil state object")
	}
	if err := s.Error(); err != nil {
		return err
	}
	var lookup [2 + tcommon.HashLength]byte
	binary.BigEndian.PutUint16(lookup[:2], uint16(kvdomains.ContractStorage))
	copy(lookup[2:], key[:])
	var (
		prevDirty kvEntry
		dirty     bool
	)
	if len(obj.kvDirty) > 0 {
		prevDirty, dirty = obj.kvDirty[string(lookup[:])]
	}
	// Warm the storage layout BEFORE readAccountKVLatestBorrowed so cold
	// ContractMetadata reloads cannot overwrite s.kvDecodeScratch while
	// preserving pre-mutation error atomicity if the storage read fails.
	if err := s.warmStorageLayoutForConflictCheck(obj, kvdomains.ContractStorage); err != nil {
		s.storageRowKeyScratch = key
		if deleted {
			return s.recordAccountKVDeleteErr(obj.address, kvdomains.ContractStorage, s.storageRowKeyScratch[:], err)
		}
		return s.recordAccountKVWriteErr(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], err)
	}
	if deleted {
		noopDelete := false
		if dirty {
			if prevDirty.deleted {
				noopDelete = true
			}
		} else if prevLoaded {
			if !prevExists {
				noopDelete = true
			}
		} else if obj.overrideClearedStorage {
			noopDelete = true
		} else if hasFreshAccountKVGeneration(obj) {
			recordFreshAccountKVPreimageReadAvoided()
			noopDelete = true
		} else {
			s.storageRowKeyScratch = key
			current, exists, err := s.readAccountKVLatestBorrowed(obj.address, obj.accountKVGeneration, kvdomains.ContractStorage, s.storageRowKeyScratch[:], false)
			if err != nil {
				return s.recordAccountKVDeleteErr(obj.address, kvdomains.ContractStorage, s.storageRowKeyScratch[:], err)
			}
			if !exists {
				noopDelete = true
			} else {
				prevValue = current
				prevExists = true
				prevLoaded = true
			}
		}
		if len(obj.dirtyStorage) > 0 {
			s.storageRowKeyScratch = key
			if err := s.reconcileConflictingDirtyStorageForPhysicalKey(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:]); err != nil {
				return s.recordAccountKVDeleteErr(obj.address, kvdomains.ContractStorage, s.storageRowKeyScratch[:], err)
			}
		}
		if noopDelete {
			return nil
		}
		mk := s.kvCompositeHashKeyString(kvdomains.ContractStorage, key)
		undoKV := s.journal.allocKVChange(obj.address, mk, dirty, prevDirty)
		undoKV.wasDirty = obj.dirty
		s.journal.append(undoKV)
		entry := kvEntry{deleted: true}
		if dirty {
			entry.inheritPrev(prevDirty)
		} else if prevLoaded {
			s.setKVEntryPrev(&entry, prevValue, prevExists)
		}
		s.storageOverlayEpoch++
		if obj.address != tcommon.SystemAccountAddress && (len(s.cleanAccountCache) > 0 || len(s.cleanAccountCachePrev) > 0) {
			if _, active := s.stateObjects[obj.address]; !active {
				s.evictCleanAccount(obj.address)
			}
		}
		obj.setKVDirty(mk, entry)
		obj.markDirty()
		return nil
	}

	if !dirty {
		if prevLoaded {
			// Caller supplied exact durable pre-image.
		} else if obj.overrideClearedStorage {
			prevLoaded = true
		} else if hasFreshAccountKVGeneration(obj) {
			recordFreshAccountKVPreimageReadAvoided()
			prevLoaded = true
		} else {
			s.storageRowKeyScratch = key
			current, exists, err := s.readAccountKVLatestBorrowed(obj.address, obj.accountKVGeneration, kvdomains.ContractStorage, s.storageRowKeyScratch[:], false)
			if err != nil {
				return s.recordAccountKVWriteErr(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], err)
			}
			prevValue = current
			prevExists = exists
			prevLoaded = true
		}
	}
	if len(obj.dirtyStorage) > 0 {
		s.storageRowKeyScratch = key
		if err := s.reconcileConflictingDirtyStorageForPhysicalKey(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:]); err != nil {
			return s.recordAccountKVWriteErr(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], err)
		}
	}
	if dirty {
		if !prevDirty.deleted && bytes.Equal(prevDirty.val, value[:]) {
			return nil
		}
	} else if prevLoaded && prevExists && bytes.Equal(prevValue, value[:]) {
		return nil
	}
	mk := s.kvCompositeHashKeyString(kvdomains.ContractStorage, key)
	undoKV := s.journal.allocKVChange(obj.address, mk, dirty, prevDirty)
	undoKV.wasDirty = obj.dirty
	s.journal.append(undoKV)
	entry := s.newKVHashEntry(value, false)
	if dirty {
		entry.inheritPrev(prevDirty)
	} else if prevLoaded {
		s.setKVEntryPrev(&entry, prevValue, prevExists)
	}
	s.storageOverlayEpoch++
	if obj.address != tcommon.SystemAccountAddress && (len(s.cleanAccountCache) > 0 || len(s.cleanAccountCachePrev) > 0) {
		if _, active := s.stateObjects[obj.address]; !active {
			s.evictCleanAccount(obj.address)
		}
	}
	obj.setKVDirty(mk, entry)
	obj.markDirty()
	return nil
}

// setAccountKVResolved receives the allocation-free dirty lookup performed by
// its caller. Callers must warm the storage layout via
// warmStorageLayoutForConflictCheck before borrowing s.kvDecodeScratch so
// reconcileConflictingDirtyStorageForPhysicalKey never reloads ContractMetadata
// over prevValue. Delay owning the composite map key until after no-op
// detection so repeated writes of an identical dirty value allocate nothing.
func (s *StateDB) setAccountKVResolved(obj *stateObject, domain kvdomains.KVDomain, key, value, ownedWrapped []byte, journal bool, prevValue []byte, prevExists, prevLoaded bool, prevDirty kvEntry, dirty bool) error {
	if domain == kvdomains.ContractStorage && len(key) == OptimizedStorageRowKeyLength {
		s.db.markOptimizedStorageActive()
	} else if domain == kvdomains.SystemDynamicProperty && (string(key) == "allow_optimize_tvm_storage" || string(key) == "allow_optimize_tvm_storage_key") && dpIntFlagEnabled(value) {
		s.db.markOptimizedStorageActive()
	}
	if domain == kvdomains.ContractStorage && len(obj.dirtyStorage) > 0 {
		if err := s.reconcileConflictingDirtyStorageForPhysicalKey(obj, domain, key); err != nil {
			return err
		}
	}
	if domain == kvdomains.WitnessCapsule && bytes.Equal(key, s.witnessCapsuleStateKey(obj.address)) {
		if journal {
			s.evictWitnessForMutation(obj.address)
		} else {
			delete(s.witnesses, obj.address)
			delete(s.dirtyWitnesses, obj.address)
		}
	}
	typedMetaPending := !dirty && obj.contractMetaDirty && domain == kvdomains.ContractMetadata && bytes.Equal(key, contractMetaKVKey)
	if dirty {
		if !prevDirty.deleted && bytes.Equal(prevDirty.val, value) {
			return nil
		}
	} else if !typedMetaPending && prevLoaded && prevExists && bytes.Equal(prevValue, value) {
		return nil
	}
	mk := s.kvCompositeKeyString(domain, key)
	if journal {
		s.appendAccountKVJournalChange(obj, domain, key, mk, dirty, prevDirty, prevValue, prevExists, prevLoaded)
	} else if s.mustRecordReplayableTemporalHistory() {
		s.domainChangeNoJournalKVs = append(s.domainChangeNoJournalKVs, kvFinalDomainTouch{
			journalPos: s.journal.length(),
			change:     kvChange{wasDirty: obj.dirty, address: obj.address, mapKey: mk, hadEntry: dirty, prevEntry: prevDirty},
		})
	} else {
		s.disabledCaptureUnreplayableNoJournal = true
	}
	var entry kvEntry
	if ownedWrapped == nil {
		entry = s.newKVEntry(value, false)
	} else {
		entry = kvEntry{val: value, wrapped: ownedWrapped}
	}
	if dirty {
		entry.inheritPrev(prevDirty)
	} else if prevLoaded {
		s.setKVEntryPrev(&entry, prevValue, prevExists)
	}
	if domain == kvdomains.SystemShielded {
		s.shieldedBest = shieldedBestCache{}
	}
	if domain == kvdomains.ContractStorage || domain == kvdomains.ContractMetadata {
		s.storageOverlayEpoch++
	}
	s.invalidateDerivedKVKeyCache(obj.address, domain, key)
	obj.setKVDirty(mk, entry)
	invalidateAccountKVMaterializationForKey(obj, domain, key)
	obj.markDirty()
	if domain == kvdomains.ContractMetadata && bytes.Equal(key, contractMetaKVKey) && len(obj.dirtyStorage) > 0 {
		if err := s.reconcileDirtyStorageOnLayoutChange(obj); err != nil {
			s.needStorageOptReconcile = true
			return err
		}
	}
	return nil
}

func (s *StateDB) appendAccountKVJournalChange(obj *stateObject, domain kvdomains.KVDomain, key []byte, mk string, dirty bool, prevDirty kvEntry, prevValue []byte, prevExists, prevLoaded bool) {

	if domain == kvdomains.ContractMetadata && bytes.Equal(key, contractMetaKVKey) {
		change := kvChange{wasDirty: obj.dirty, address: obj.address, mapKey: mk, hadEntry: dirty, prevEntry: prevDirty}
		metaChange := contractMetadataKVChange{kvChange: change, prevMetaDirty: obj.contractMetaDirty}
		if obj.contractMetaDirty && !dirty {
			// R10-P1-01 / R10-P2-02: Preserve the immutable per-object typed
			// checkpoint (including explicit nil intent) rather than selecting
			// durable prevValue, which can diverge from restored local metadata.
			if len(obj.contractMetaEncoded) > 0 {
				metaChange.prevMetaBytes = bytes.Clone(obj.contractMetaEncoded)
			} else if obj.contractMeta != nil {
				metaChange.prevMetaFallback = proto.Clone(obj.contractMeta).(*contractpb.SmartContract)
			}
		}
		s.journal.append(metaChange)
		return
	}
	undoKV := s.journal.allocKVChange(obj.address, mk, dirty, prevDirty)
	undoKV.wasDirty = obj.dirty
	s.journal.append(undoKV)
}

func (s *StateDB) stageAccountKVCommit(obj *stateObject, domain kvdomains.KVDomain, key, value []byte, deleted bool) (bool, error) {
	return s.stageAccountKVCommitWithPrev(obj, domain, key, value, deleted, nil, false, false)
}

// stageStorageCommitWithPrev is the fixed-width counterpart of
// stageAccountKVCommitWithPrev. Passing hashes by value keeps the transient
// row key and slot value on the caller's stack; the standalone path allocates
// only the final composite key, value, and optional pre-image owned by kvDirty.
func (s *StateDB) stageStorageCommitWithPrev(obj *stateObject, rowKey, value tcommon.Hash, deleted bool, origin storageOrigin) bool {
	return s.stageStorageCommitWithPrevArena(obj, rowKey, value, deleted, origin, nil)
}

// stageStorageCommitWithPrevArena uses arena for the final composite map key
// when supplied. Commit planning sizes one shared arena for all dirty storage
// slots, replacing one tiny allocation per slot with one allocation per block.
func (s *StateDB) stageStorageCommitWithPrevArena(obj *stateObject, rowKey, value tcommon.Hash, deleted bool, origin storageOrigin, arena *[]byte) bool {
	return s.stageStorageCommitWithPrevArenaUndo(obj, rowKey, value, deleted, origin, arena, nil)
}

func (s *StateDB) stageStorageCommitWithPrevArenaUndo(obj *stateObject, rowKey, value tcommon.Hash, deleted bool, origin storageOrigin, arena *[]byte, undo *[]commitPlanKVUndo) bool {
	var lookup [2 + tcommon.HashLength]byte
	binary.BigEndian.PutUint16(lookup[:2], uint16(kvdomains.ContractStorage))
	copy(lookup[2:], rowKey[:])
	prevDirty, dirty := obj.kvDirty[string(lookup[:])]
	physicalExists := origin.exists
	if origin.physical != nil {
		physicalExists = origin.physical.exists
	}
	if !dirty && deleted {
		if !physicalExists {
			return false
		}
	} else if !dirty && origin.exists && origin.value == value &&
		(origin.physical == nil || (origin.physical.exists && bytes.Equal(origin.physical.value, value[:]))) {
		return false
	}

	var mk string
	if arena == nil {
		mk = s.kvCompositeHashKeyString(kvdomains.ContractStorage, rowKey)
	} else {
		mk = appendKVCompositeHashKeyString(arena, kvdomains.ContractStorage, rowKey)
	}
	entry := s.newKVHashEntry(value, deleted)
	if dirty {
		entry.inheritPrev(prevDirty)
	} else {
		if origin.physical != nil {
			s.setKVEntryPrev(&entry, origin.physical.value, origin.physical.exists)
		} else {
			s.setKVEntryPrev(&entry, origin.value[:], origin.exists)
		}
	}
	if undo != nil {
		*undo = append(*undo, commitPlanKVUndo{
			mapKey:  mk,
			hadPrev: dirty,
			prev:    prevDirty,
		})
	}
	obj.setKVDirty(mk, entry)
	return true
}

// stageAccountKVCommitWithPrev stages a commit-generated account-KV mutation.
// Callers that already loaded the durable pre-image can pass it here to avoid a
// duplicate flat-latest lookup. prevLoaded=true with prevExists=false denotes a
// known absent row.
func (s *StateDB) stageAccountKVCommitWithPrev(obj *stateObject, domain kvdomains.KVDomain, key, value []byte, deleted bool, prevValue []byte, prevExists, prevLoaded bool) (bool, error) {
	if !kvdomains.IsRegistered(domain) {
		return false, fmt.Errorf("account kv: unregistered domain %#04x", uint16(domain))
	}
	if obj == nil {
		return false, nil
	}
	mk := s.kvCompositeKeyString(domain, key)
	prevDirty, dirty := obj.kvDirty[mk]
	entry := s.newKVEntry(value, deleted)
	freshGeneration := hasFreshAccountKVGeneration(obj)
	if dirty {
		entry.inheritPrev(prevDirty)
	} else if prevLoaded || freshGeneration {
		// Commit-generated metadata/ABI/storage mutations obey the same fresh-
		// generation invariant as direct SetAccountKV. Treat it as an exact absent
		// pre-image so cleanup deletes collapse to no-ops without point reads.
		if freshGeneration {
			if !prevLoaded {
				recordFreshAccountKVPreimageReadAvoided()
			}
			prevValue = nil
			prevExists = false
		}
		s.setKVEntryPrev(&entry, prevValue, prevExists)
		if noop, known := entry.latestNoop(); known && noop {
			return false, nil
		}
	} else {
		current, exists, err := s.readAccountKVLatestBorrowed(obj.address, obj.accountKVGeneration, domain, key, false)
		if err != nil {
			return false, err
		}
		s.setKVEntryPrev(&entry, current, exists)
		if noop, known := entry.latestNoop(); known && noop {
			return false, nil
		}
	}
	if domain == kvdomains.SystemShielded {
		s.shieldedBest = shieldedBestCache{}
	}
	if domain == kvdomains.ContractStorage || domain == kvdomains.ContractMetadata {
		s.storageOverlayEpoch++
	}
	s.invalidateDerivedKVKeyCache(obj.address, domain, key)
	obj.setKVDirty(mk, entry)
	return true, nil
}

// DeleteAccountKV stages a tombstone for owner's (domain,key).
func (s *StateDB) DeleteAccountKV(owner tcommon.Address, domain kvdomains.KVDomain, key []byte) (err error) {
	if err := s.Error(); err != nil {
		return err
	}
	if !kvdomains.IsRegistered(domain) {
		return s.recordStateError("delete rooted account kv", fmt.Errorf("account kv: unregistered domain %#04x", uint16(domain)))
	}
	obj := s.getStateObject(owner)
	if obj == nil || stateObjectIsCleanCommittedTombstone(obj) {
		return nil
	}
	return s.deleteAccountKVForObjectWithPrev(obj, domain, key, nil, false, false)
}

func (s *StateDB) deleteAccountKVForObjectWithPrev(obj *stateObject, domain kvdomains.KVDomain, key, prevValue []byte, prevExists, prevLoaded bool) error {
	return s.deleteAccountKVForObjectWithPrevOpts(obj, domain, key, prevValue, prevExists, prevLoaded, true)
}

func (s *StateDB) deleteAccountKVForObjectWithPrevOpts(obj *stateObject, domain kvdomains.KVDomain, key, prevValue []byte, prevExists, prevLoaded, reconcileLogical bool) error {
	owner := obj.address
	if err := s.Error(); err != nil {
		return err
	}
	if !kvdomains.IsRegistered(domain) {
		return s.recordStateError("delete rooted account kv", fmt.Errorf("account kv: unregistered domain %#04x", uint16(domain)))
	}
	// Warm the storage layout BEFORE readAccountKVLatestBorrowed so cold
	// ContractMetadata reloads cannot overwrite s.kvDecodeScratch while
	// keeping dirtyStorage/journal untouched if the storage read fails.
	if reconcileLogical {
		if err := s.warmStorageLayoutForConflictCheck(obj, domain); err != nil {
			return s.recordAccountKVDeleteErr(owner, domain, key, err)
		}
	}
	prevDirty, dirty := lookupKVEntry(obj.kvDirty, domain, key)
	noopDelete := false
	if dirty {
		if prevDirty.deleted {
			noopDelete = true
		}
	} else {
		if prevLoaded {
			if !prevExists {
				noopDelete = true
			}
		} else if domain == kvdomains.ContractStorage && obj.overrideClearedStorage {
			noopDelete = true
		} else if hasFreshAccountKVGeneration(obj) {
			// No durable row can exist in a fresh account generation. A
			// delete of an untouched key is therefore already a no-op; same-block
			// writes still take the dirty branch above and retain normal journaling.
			recordFreshAccountKVPreimageReadAvoided()
			noopDelete = true
		} else {
			current, exists, err := s.readAccountKVLatestBorrowed(owner, obj.accountKVGeneration, domain, key, false)
			if err != nil {
				return s.recordAccountKVDeleteErr(owner, domain, key, err)
			}
			if !exists {
				noopDelete = true
			} else {
				prevValue = current
				prevExists = true
				prevLoaded = true
			}
		}
	}
	if reconcileLogical && domain == kvdomains.ContractStorage && len(obj.dirtyStorage) > 0 {
		if err := s.reconcileConflictingDirtyStorageForPhysicalKey(obj, domain, key); err != nil {
			return s.recordAccountKVDeleteErr(owner, domain, key, err)
		}
	}
	if domain == kvdomains.WitnessCapsule && bytes.Equal(key, s.witnessCapsuleStateKey(owner)) {
		s.evictWitnessForMutation(owner)
	}
	if noopDelete && !(!dirty && obj.contractMetaDirty && domain == kvdomains.ContractMetadata && bytes.Equal(key, contractMetaKVKey) && (len(obj.contractMetaEncoded) > 0 || obj.contractMeta != nil)) {
		return nil
	}
	mk := s.kvCompositeKeyString(domain, key)
	s.appendAccountKVJournalChange(obj, domain, key, mk, dirty, prevDirty, prevValue, prevExists, prevLoaded)
	entry := s.newKVEntry(nil, true)
	if dirty {
		entry.inheritPrev(prevDirty)
	} else if prevLoaded {
		s.setKVEntryPrev(&entry, prevValue, prevExists)
	}
	if domain == kvdomains.SystemShielded {
		s.shieldedBest = shieldedBestCache{}
	}
	if domain == kvdomains.ContractStorage || domain == kvdomains.ContractMetadata {
		s.storageOverlayEpoch++
	}
	s.invalidateDerivedKVKeyCache(owner, domain, key)
	if owner == tcommon.SystemAccountAddress && domain == kvdomains.SystemReward && s.oldRewardVICache != nil &&
		(bytes.HasSuffix(key, []byte("-reward")) || bytes.HasSuffix(key, []byte("-vote"))) {
		s.oldRewardVICache.Reset()
	}
	obj.setKVDirty(mk, entry)
	invalidateAccountKVMaterializationForKey(obj, domain, key)
	obj.markDirty()
	if domain == kvdomains.ContractMetadata && bytes.Equal(key, contractMetaKVKey) && len(obj.dirtyStorage) > 0 {
		if err := s.reconcileDirtyStorageOnLayoutChange(obj); err != nil {
			s.needStorageOptReconcile = true
			return s.recordAccountKVDeleteErr(owner, domain, key, err)
		}
	}
	return nil
}

// DeleteAccountKVPrefix stages tombstones for every visible key under
// owner/domain/prefix. It uses the physical latest-state index for committed
// rows and the dirty overlay for same-block writes.
func (s *StateDB) DeleteAccountKVPrefix(owner tcommon.Address, domain kvdomains.KVDomain, prefix []byte) (err error) {
	if err := s.Error(); err != nil {
		return err
	}
	defer func() {
		if err != nil && s.Error() == nil {
			err = s.recordStateError(fmt.Sprintf("delete rooted account kv prefix %s domain=%d prefix=%x", owner.Hex(), domain, prefix), err)
		}
	}()
	if !kvdomains.IsRegistered(domain) {
		return fmt.Errorf("account kv: unregistered domain %#04x", uint16(domain))
	}
	var keys [][]byte
	obj := s.getStateObject(owner)
	if obj == nil || obj.deleted {
		return nil
	}
	if hasFreshAccountKVGeneration(obj) {
		recordFreshAccountKVPrefixIteratorAvoided()
		// A first incarnation, post-SELFDESTRUCT recreation, or ResetAccountKV
		// owns a fresh generation. No row in it can be durable yet, so consulting
		// the physical latest index only performs an empty prefix scan. Same-block
		// writes may still be visible in kvDirty; collect those keys and delete them
		// through the normal journaled path so Snapshot/Revert stays unchanged.
		for mapKey, entry := range obj.kvDirty {
			dirtyDomain, logicalKey, ok := splitKVCompositeKeyView(ownedStringBytes(mapKey))
			if !ok || dirtyDomain != domain || entry.deleted || !bytes.HasPrefix(logicalKey, prefix) {
				continue
			}
			keys = append(keys, append([]byte(nil), logicalKey...))
		}
		// IterateAccountKV returns keys in lexical order. Preserve that order here
		// rather than letting randomized map iteration leak into the journal.
		slices.SortFunc(keys, bytes.Compare)
	} else {
		if err := s.IterateAccountKV(owner, domain, prefix, func(key, _ []byte) (bool, error) {
			keys = append(keys, append([]byte(nil), key...))
			return true, nil
		}); err != nil {
			return err
		}
	}
	for _, key := range keys {
		if err := s.DeleteAccountKV(owner, domain, key); err != nil {
			return err
		}
	}
	return nil
}

// ResetAccountKV discards owner's entire generic-KV namespace: the KV root is
// reset to empty and the generation is bumped. Old keys become unreachable from
// the new generation without an O(N) prefix delete (Erigon-incarnation style).
func (s *StateDB) ResetAccountKV(owner tcommon.Address) error {
	if err := s.Error(); err != nil {
		return err
	}
	obj := s.getStateObject(owner)
	if err := s.Error(); err != nil {
		return err
	}
	if obj == nil || obj.deleted {
		return nil
	}
	if obj.accountKVGeneration == math.MaxUint64 {
		return s.recordStateError("reset account", errors.New("KV generation overflow"))
	}
	var (
		historyPrevGen       uint64
		historyPrevGenExists bool
		hasHistoryPrevGen    bool
	)
	prevGenerationExists := obj.accountKVGenerationDirty
	if !prevGenerationExists {
		durableGen, exists, err := s.readStateKVGeneration(owner)
		if err != nil {
			return s.recordStateError(fmt.Sprintf("read account kv generation %s", owner.Hex()), err)
		}
		prevGenerationExists = exists
		// R15-P1-03: Preserve the durable generation fallback on kvResetChange;
		// generationJournalDomainChange dynamically overlays any accepted or
		// promoted generation at the collection's starting boundary ov.
		historyPrevGen = durableGen
		historyPrevGenExists = exists
		hasHistoryPrevGen = true
	}
	obj.legacyDelegation = nil
	s.journalAccountWithMask(owner, obj, localAccFieldKVReset)
	prevDirty := make(map[string]kvEntry, len(obj.kvDirty))
	for k, v := range obj.kvDirty {
		prevDirty[k] = v
	}
	var prevContractMeta *contractpb.SmartContract
	if obj.contractMeta != nil {
		prevContractMeta = proto.Clone(obj.contractMeta).(*contractpb.SmartContract)
	}
	prevContractMetaEncoded := bytes.Clone(obj.contractMetaEncoded)
	s.evictWitnessForMutation(owner)
	s.journal.append(kvResetChange{
		address:                   owner,
		prevRoot:                  obj.accountKVRoot,
		prevGeneration:            obj.accountKVGeneration,
		prevGenerationExists:      prevGenerationExists,
		prevGenerationDirty:       obj.accountKVGenerationDirty,
		historyPrevGen:            historyPrevGen,
		historyPrevGenExists:      historyPrevGenExists,
		hasHistoryPrevGen:         hasHistoryPrevGen,
		prevDirty:                 prevDirty,
		prevKVDirtyLiveCount:      obj.kvDirtyLiveCount,
		prevContractMeta:          prevContractMeta,
		prevContractMetaEncoded:   prevContractMetaEncoded,
		prevContractMetaDirty:     obj.contractMetaDirty,
		prevStorage:               obj.storage,
		prevStorageHighWater:      obj.storageHighWater,
		prevDirtyStorage:          obj.dirtyStorage,
		prevDirtyStorageHighWater: obj.dirtyStorageHighWater,
		resetAtFinalizeEpoch:      s.txFinalizeEpoch,
	})
	// Transfer the old namespace's maps to the journal instead of releasing
	// them to pools: reset/revert must preserve pending SSTOREs and pre-images.
	// New-generation reads/writes receive separate maps.
	obj.storage = nil
	obj.storageHighWater = 0
	obj.releaseLegacyStorageRows()
	s.resetObjectStorageCacheTier(obj)
	obj.storageCacheHits = 0
	obj.dirtyStorage = nil
	obj.dirtyStorageHighWater = 0
	obj.dirtyStoragePhysIdx = nil
	obj.releaseKVDirty()
	obj.contractMeta = nil
	obj.contractMetaEncoded = nil
	obj.contractMetaDirty = false
	obj.contractRuntime = ContractRuntimeMetadata{}
	obj.contractRuntimeLoaded = false
	obj.contractRuntimeExists = false
	obj.invalidateStorageKeyLayout()
	clearAccountPermissionCaches(obj)
	clearAccountFrozenV2PointCache(obj)
	obj.accountKVRoot = EmptyKVRoot
	obj.accountKVGeneration++
	s.storageOverlayEpoch++
	clearAccountResourceRawCache(obj)
	clearAccountFrozenBandwidthCache(obj)
	if obj.account != nil {
		pb := obj.account.Proto()
		clearAccountAuxProto(pb)
		clearAccountPermissionProto(pb)
		clearAccountVotesProto(pb)
		clearAccountStakeV2Proto(pb)
		clearAccountFrozenSupplyProto(pb)
		clearAccountResourceProto(pb)
		pb.TronPower = nil
	}
	obj.accountMapsLoaded = false
	obj.accountPermissionsLoaded = false
	obj.accountVotesLoaded = false
	obj.accountStakeV2Loaded = false
	obj.accountFrozenSupplyLoaded = false
	obj.accountResourceLoaded = false
	obj.accountTronPowerLoaded = false
	obj.trc10PointDomain = 0
	obj.trc10PointKey = ""
	obj.trc10PointValue = 0
	obj.trc10PointExists = false
	obj.trc10PointLoaded = false
	obj.invalidateAccountProto()
	delete(s.contractRuntimeCache, owner)
	s.invalidateDefaultPermissionMissCache(owner)
	if owner == tcommon.SystemAccountAddress {
		s.shieldedBest = shieldedBestCache{}

		s.clearAssetReadCaches()
		s.systemRewardCycleDataDirty = true
		if s.oldRewardVICache != nil {
			s.oldRewardVICache.Reset()
		}
	}
	obj.accountKVGenerationDirty = true
	obj.markDirty()
	return nil
}

func (s *StateDB) prepareAccountKVCommitPlan(obj *stateObject) (*accountKVCommitPlan, error) {
	items, pooledItems := borrowAccountKVCommitItems(len(obj.kvDirty))
	plan := accountKVCommitPlanPool.Get().(*accountKVCommitPlan)
	*plan = accountKVCommitPlan{items: items, pooledItems: pooledItems, pooledPlan: true}
	for mk, e := range obj.kvDirty {
		// kvDirty owns immutable composite strings through commit finalization;
		// lend that backing to the plan and downstream ownership pipeline.
		composite := ownedStringBytes(mk)
		domain, logicalKey, ok := splitKVCompositeKeyView(composite)
		if !ok {
			releaseAccountKVCommitPlan(plan)
			return nil, fmt.Errorf("account kv: malformed composite key for %s", obj.address.Hex())
		}
		if noop, known := e.latestNoop(); known && noop {
			plan.noopItems++
			if idx, ok := kvDomainStatIndex(domain); ok {
				plan.noopByDomain[idx]++
			}
			continue
		}
		plan.items = append(plan.items, kvCommitItem{
			logicalKey: logicalKey,
			entry:      e,
			domain:     domain,
		})
	}
	slices.SortFunc(plan.items, compareKVCommitItem)
	return plan, nil
}

func (s *StateDB) commitAccountKVLatest(obj *stateObject, plan *accountKVCommitPlan, latest statedomains.Writer) (bool, error) {
	if plan == nil || len(plan.items) == 0 {
		return false, nil
	}
	wrote := false
	owned, canTransfer := latest.(statedomains.OwnedWriter)
	encoded, canTransferEncoded := latest.(statedomains.EncodedOwnedWriter)
	for i := range plan.items {
		item := &plan.items[i]
		entry := &item.entry
		wrote = true
		if entry.deleted {
			if canTransfer {
				// logicalKey is backed by this commit plan and remains immutable
				// until SharedDomainTx.Flush completes below the plan loop.
				if err := owned.DomainDelOwned(obj.address, item.domain, item.logicalKey); err != nil {
					return false, err
				}
				continue
			}
			if err := latest.DomainDel(obj.address, item.domain, item.logicalKey); err != nil {
				return false, err
			}
			continue
		}
		if canTransferEncoded && len(entry.wrapped) != 0 {
			// wrapped owns the persisted canonical envelope; entry.val retains the
			// exact logical bytes. Neither is mutated after this commit plan forms,
			// so latest, pending reads and commitment capture can share it.
			if err := encoded.DomainPutEncodedOwned(obj.address, item.domain, item.logicalKey, entry.val, entry.wrapped); err != nil {
				return false, err
			}
			continue
		}
		if canTransfer {
			// entry.val is owned by obj.kvDirty, which is finalized only after
			// the temporal transaction has synchronously recorded and flushed
			// every mutation. Transfer both slices instead of cloning them into
			// the short-lived overlay.
			if err := owned.DomainPutOwned(obj.address, item.domain, item.logicalKey, entry.val); err != nil {
				return false, err
			}
			continue
		}
		if err := latest.DomainPut(obj.address, item.domain, item.logicalKey, entry.val); err != nil {
			return false, err
		}
	}
	return wrote, nil
}

func (s *StateDB) writeAccountKVGeneration(obj *stateObject, commitment *DomainCommitmentState, latestWriter *accountKVLatestBatch) error {
	if s.changeSet.enabled && s.changeSet.captureAtCommit {
		prev, prevExists, err := s.readStateKVGeneration(obj.address)
		if err != nil {
			return err
		}
		var before []byte
		if prevExists {
			before = rawdb.EncodeStateKVGenerationValue(prev)
		}
		commitment.recordKVGenerationBefore(obj.address, before, prevExists, true)
		if !prevExists || prev != obj.accountKVGeneration {
			var prevValue []byte
			if prevExists {
				prevValue = rawdb.EncodeStateKVGenerationValue(prev)
			}
			if err := s.changeSet.publishCommitDomainChange(&rawdb.StateDomainChange{
				FlatDomain: rawdb.StateFlatDomainKVGeneration,
				Owner:      obj.address,
				PrevExists: prevExists,
				Prev:       prevValue,
				NextExists: true,
				Next:       rawdb.EncodeStateKVGenerationValue(obj.accountKVGeneration),
			}); err != nil {
				return err
			}
		}
	}
	if latestWriter == nil {
		return fmt.Errorf("account kv generation writer unavailable")
	}
	if err := latestWriter.writeKVGeneration(obj.address, obj.accountKVGeneration); err != nil {
		return err
	}
	commitment.recordKVGenerationTouch(obj.address)
	return nil
}
