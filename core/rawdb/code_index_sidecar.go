package rawdb

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/ethdb/memorydb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
)

const (
	codeSizeShardCount        = 64
	codeSizeShardMask         = codeSizeShardCount - 1
	DefaultCodeSizeIndexCap   = 4096
	minCodeSizeShardSlots     = 16
	codeSizeSlotOccupiedMask  = uint64(1) << 63
	codeSizeSlotLenMask       = uint64(0xffffffff)
	codeSizeSidecarMagic      = "GTCIDX01"
	codeSizeSidecarVersion    = uint32(1)
	codeSizeSidecarHeaderSize = 8 + 4 + 8 // magic(8) + version(4) + count(8)
	codeSizeSidecarEntrySize  = 32 + 4    // hash(32) + codeLen(4)
	codeSizeSidecarFooterSize = 4         // Castagnoli CRC32C(4)
)

var (
	codeSizeCRC32CTable       = crc32.MakeTable(crc32.Castagnoli)
	ErrCorruptCodeSizeSidecar = errors.New("rawdb: corrupt or unsupported .cidx code-size sidecar")
)

// codeSizeSlot is 40 bytes of pure integer state (PtrBytes == 0), ensuring the
// backing []codeSizeSlot arrays live in Go's noscan heap and incur zero GC
// pointer-scanning work regardless of table cardinality.
type codeSizeSlot struct {
	h0, h1, h2, h3 uint64
	meta           uint64 // bit 63 = occupied, bits 0..31 = uint32 codeLen
}

type codeSizeShard struct {
	mu    sync.RWMutex
	slots []codeSizeSlot
	count uint32
	mask  uint32
	_     [24]byte // pad shard struct to avoid adjacent cache-line false sharing
}

// CodeSizeIndex is a thread-safe, GC-invisible sharded open-addressed table
// mapping content-addressed bytecode hashes (StateAccountV3.CodeHash) to their
// byte length in ~20-30 ns without reading or decompressing bytecode from Pebble.
type CodeSizeIndex struct {
	shards [codeSizeShardCount]codeSizeShard
	hits   atomic.Uint64
	misses atomic.Uint64
}

// CodeSizeIndexStats reports diagnostic occupancy and lookup counters.
type CodeSizeIndexStats struct {
	Entries   int
	Capacity  int
	Hits      uint64
	Misses    uint64
	HeapBytes int
}

// CodeSizeIndexProvider is implemented by stores carrying an attached CodeSizeIndex.
type CodeSizeIndexProvider interface {
	CodeSizeIndex() *CodeSizeIndex
}

// NewCodeSizeIndex allocates a sharded GC-invisible code-length table sized for
// expectedEntries total contracts across 64 shards.
func NewCodeSizeIndex(expectedEntries int) *CodeSizeIndex {
	if expectedEntries <= 0 {
		expectedEntries = DefaultCodeSizeIndexCap
	}
	perShard := (expectedEntries + codeSizeShardCount - 1) / codeSizeShardCount
	// Target <= 62.5% initial load factor.
	needed := (perShard*8 + 4) / 5
	slotCap := minCodeSizeShardSlots
	for slotCap < needed {
		slotCap <<= 1
	}
	idx := &CodeSizeIndex{}
	for i := range idx.shards {
		idx.shards[i].slots = make([]codeSizeSlot, slotCap)
		idx.shards[i].mask = uint32(slotCap - 1)
	}
	return idx
}

func unpackCodeHashWords(hash common.Hash) (h0, h1, h2, h3 uint64) {
	h0 = binary.LittleEndian.Uint64(hash[0:8])
	h1 = binary.LittleEndian.Uint64(hash[8:16])
	h2 = binary.LittleEndian.Uint64(hash[16:24])
	h3 = binary.LittleEndian.Uint64(hash[24:32])
	return h0, h1, h2, h3
}

func packCodeHashWords(h0, h1, h2, h3 uint64) (hash common.Hash) {
	binary.LittleEndian.PutUint64(hash[0:8], h0)
	binary.LittleEndian.PutUint64(hash[8:16], h1)
	binary.LittleEndian.PutUint64(hash[16:24], h2)
	binary.LittleEndian.PutUint64(hash[24:32], h3)
	return hash
}

// Lookup resolves hash -> codeLen in O(1) without allocating or touching Pebble.
func (idx *CodeSizeIndex) Lookup(hash common.Hash) (uint32, bool) {
	if idx == nil {
		return 0, false
	}
	h0, h1, h2, h3 := unpackCodeHashWords(hash)
	if (h0 | h1 | h2 | h3) == 0 {
		return 0, false
	}
	s := &idx.shards[h0&codeSizeShardMask]
	s.mu.RLock()
	slots := s.slots
	mask := s.mask
	if len(slots) == 0 {
		s.mu.RUnlock()
		idx.misses.Add(1)
		return 0, false
	}
	pos := uint32(h0>>6) & mask
	for {
		slot := slots[pos]
		if slot.meta == 0 {
			s.mu.RUnlock()
			idx.misses.Add(1)
			return 0, false
		}
		if slot.h0 == h0 && slot.h1 == h1 && slot.h2 == h2 && slot.h3 == h3 {
			size := uint32(slot.meta & codeSizeSlotLenMask)
			s.mu.RUnlock()
			idx.hits.Add(1)
			return size, true
		}
		pos = (pos + 1) & mask
	}
}

// Put records hash -> codeLen in the sharded open-addressed table. Zero hash is
// ignored so uninitialized account codeHash fields never enter the index.
func (idx *CodeSizeIndex) Put(hash common.Hash, codeLen uint32) {
	if idx == nil {
		return
	}
	h0, h1, h2, h3 := unpackCodeHashWords(hash)
	if (h0 | h1 | h2 | h3) == 0 {
		return
	}
	s := &idx.shards[h0&codeSizeShardMask]
	s.mu.Lock()
	defer s.mu.Unlock()
	s.putLocked(h0, h1, h2, h3, codeLen)
}

// PutIfAbsent checks under a shared read lock before taking the shard write lock
// so repeated hot hits do not contend with concurrent readers.
func (idx *CodeSizeIndex) PutIfAbsent(hash common.Hash, codeLen uint32) {
	if idx == nil {
		return
	}
	h0, h1, h2, h3 := unpackCodeHashWords(hash)
	if (h0 | h1 | h2 | h3) == 0 {
		return
	}
	s := &idx.shards[h0&codeSizeShardMask]
	s.mu.RLock()
	if len(s.slots) > 0 {
		mask := s.mask
		pos := uint32(h0>>6) & mask
		for {
			slot := s.slots[pos]
			if slot.meta == 0 {
				break
			}
			if slot.h0 == h0 && slot.h1 == h1 && slot.h2 == h2 && slot.h3 == h3 {
				s.mu.RUnlock()
				return
			}
			pos = (pos + 1) & mask
		}
	}
	s.mu.RUnlock()

	s.mu.Lock()
	s.putLocked(h0, h1, h2, h3, codeLen)
	s.mu.Unlock()
}

func (s *codeSizeShard) putLocked(h0, h1, h2, h3 uint64, codeLen uint32) {
	if len(s.slots) == 0 {
		s.slots = make([]codeSizeSlot, minCodeSizeShardSlots)
		s.mask = minCodeSizeShardSlots - 1
	}
	if int(s.count+1)*8 > len(s.slots)*5 {
		s.growLocked()
	}
	mask := s.mask
	pos := uint32(h0>>6) & mask
	meta := codeSizeSlotOccupiedMask | uint64(codeLen)
	for {
		slot := &s.slots[pos]
		if slot.meta == 0 {
			*slot = codeSizeSlot{h0: h0, h1: h1, h2: h2, h3: h3, meta: meta}
			s.count++
			return
		}
		if slot.h0 == h0 && slot.h1 == h1 && slot.h2 == h2 && slot.h3 == h3 {
			slot.meta = meta
			return
		}
		pos = (pos + 1) & mask
	}
}

func (s *codeSizeShard) growLocked() {
	newCap := len(s.slots) * 2
	if newCap < minCodeSizeShardSlots {
		newCap = minCodeSizeShardSlots
	}
	next := make([]codeSizeSlot, newCap)
	mask := uint32(newCap - 1)
	for i := range s.slots {
		slot := s.slots[i]
		if slot.meta == 0 {
			continue
		}
		pos := uint32(slot.h0>>6) & mask
		for next[pos].meta != 0 {
			pos = (pos + 1) & mask
		}
		next[pos] = slot
	}
	s.slots = next
	s.mask = mask
}

// Delete removes hash using Knuth Algorithm R backward-shift deletion so open
// addressing never accumulates tombstones.
func (idx *CodeSizeIndex) Delete(hash common.Hash) bool {
	if idx == nil {
		return false
	}
	h0, h1, h2, h3 := unpackCodeHashWords(hash)
	if (h0 | h1 | h2 | h3) == 0 {
		return false
	}
	s := &idx.shards[h0&codeSizeShardMask]
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.slots) == 0 {
		return false
	}
	mask := int(s.mask)
	i := int(uint32(h0>>6) & s.mask)
	for {
		slot := s.slots[i]
		if slot.meta == 0 {
			return false
		}
		if slot.h0 == h0 && slot.h1 == h1 && slot.h2 == h2 && slot.h3 == h3 {
			break
		}
		i = (i + 1) & mask
	}
	j := i
	for {
		j = (j + 1) & mask
		if s.slots[j].meta == 0 {
			break
		}
		k := int(uint32(s.slots[j].h0>>6) & s.mask)
		if (i <= j && (i < k && k <= j)) || (i > j && (i < k || k <= j)) {
			continue
		}
		s.slots[i] = s.slots[j]
		i = j
	}
	s.slots[i] = codeSizeSlot{}
	s.count--
	return true
}

// Len returns the total number of indexed code hashes.
func (idx *CodeSizeIndex) Len() int {
	if idx == nil {
		return 0
	}
	total := 0
	for i := range idx.shards {
		s := &idx.shards[i]
		s.mu.RLock()
		total += int(s.count)
		s.mu.RUnlock()
	}
	return total
}

// Reset clears all entries while retaining preallocated noscan capacity.
func (idx *CodeSizeIndex) Reset() {
	if idx == nil {
		return
	}
	for i := range idx.shards {
		s := &idx.shards[i]
		s.mu.Lock()
		clear(s.slots)
		s.count = 0
		s.mu.Unlock()
	}
	idx.hits.Store(0)
	idx.misses.Store(0)
}

// Stats returns current entry count, slot capacity, hit/miss counters, and
// noscan slot backing byte size.
func (idx *CodeSizeIndex) Stats() CodeSizeIndexStats {
	if idx == nil {
		return CodeSizeIndexStats{}
	}
	var st CodeSizeIndexStats
	slotBytes := int(reflect.TypeFor[codeSizeSlot]().Size())
	for i := range idx.shards {
		s := &idx.shards[i]
		s.mu.RLock()
		st.Entries += int(s.count)
		st.Capacity += len(s.slots)
		st.HeapBytes += len(s.slots) * slotBytes
		s.mu.RUnlock()
	}
	st.Hits = idx.hits.Load()
	st.Misses = idx.misses.Load()
	return st
}

// ObserveCodeBytes records len(code) for hash when valid and non-empty.
func (idx *CodeSizeIndex) ObserveCodeBytes(hash common.Hash, code []byte) {
	if idx == nil || hash == (common.Hash{}) || len(code) == 0 || uint64(len(code)) > math.MaxUint32 {
		return
	}
	idx.PutIfAbsent(hash, uint32(len(code)))
}

// ObserveRawPut checks whether key belongs to state-code-v1- and updates idx.
func (idx *CodeSizeIndex) ObserveRawPut(key, value []byte) {
	if idx == nil || len(value) == 0 || uint64(len(value)) > math.MaxUint32 {
		return
	}
	if hash, ok := DecodeStateCodeKey(key); ok && hash != (common.Hash{}) {
		idx.Put(hash, uint32(len(value)))
	}
}

// ObserveRawDelete checks whether key belongs to state-code-v1- and deletes it from idx.
func (idx *CodeSizeIndex) ObserveRawDelete(key []byte) {
	if idx == nil {
		return
	}
	if hash, ok := DecodeStateCodeKey(key); ok && hash != (common.Hash{}) {
		idx.Delete(hash)
	}
}

// BuildFromDB scans all state-code-v1- entries in db and populates idx without
// retaining bytecode slices in memory.
func (idx *CodeSizeIndex) BuildFromDB(db ethdb.Iteratee) (int, error) {
	return idx.BuildFromDBContext(context.Background(), db)
}

// BuildFromDBContext is the cancellable form of BuildFromDB.
func (idx *CodeSizeIndex) BuildFromDBContext(ctx context.Context, db ethdb.Iteratee) (int, error) {
	if idx == nil || db == nil {
		return 0, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	var iterSource ethdb.Iteratee = db
	if snapFactory, ok := db.(pointread.KeyValueSnapshotter); ok {
		if snap, err := snapFactory.NewKeyValueSnapshot(); err == nil && snap != nil {
			defer func() { _ = snap.Close() }()
			iterSource = snap
		}
	}
	it := iterSource.NewIterator(stateCodePrefix, nil)
	defer it.Release()

	loaded := 0
	for it.Next() {
		if loaded&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return loaded, err
			}
		}
		hash, ok := DecodeStateCodeKey(it.Key())
		if !ok || hash == (common.Hash{}) {
			continue
		}
		valLen := len(it.Value())
		if valLen == 0 || uint64(valLen) > math.MaxUint32 {
			continue
		}
		idx.Put(hash, uint32(valLen))
		loaded++
	}
	if err := it.Error(); err != nil {
		return loaded, err
	}
	return loaded, ctx.Err()
}

// StartBackgroundScan populates idx asynchronously from db and delivers the
// terminal error (or nil on completion) to the returned buffered channel.
func (idx *CodeSizeIndex) StartBackgroundScan(ctx context.Context, db ethdb.Iteratee) <-chan error {
	done := make(chan error, 1)
	go func() {
		_, err := idx.BuildFromDBContext(ctx, db)
		done <- err
		close(done)
	}()
	return done
}

type codeSizeDiskRecord struct {
	hash common.Hash
	size uint32
}

// SaveFile atomically writes the disposable .cidx sidecar file protected by a
// Castagnoli CRC32C checksum via temporary sibling file + fsync + rename.
func (idx *CodeSizeIndex) SaveFile(path string) error {
	if idx == nil {
		return errors.New("rawdb: nil CodeSizeIndex")
	}
	if path == "" {
		return errors.New("rawdb: empty .cidx sidecar path")
	}
	records := make([]codeSizeDiskRecord, 0, idx.Len())
	for i := range idx.shards {
		s := &idx.shards[i]
		s.mu.RLock()
		for j := range s.slots {
			slot := s.slots[j]
			if slot.meta == 0 {
				continue
			}
			records = append(records, codeSizeDiskRecord{
				hash: packCodeHashWords(slot.h0, slot.h1, slot.h2, slot.h3),
				size: uint32(slot.meta & codeSizeSlotLenMask),
			})
		}
		s.mu.RUnlock()
	}
	slices.SortFunc(records, func(a, b codeSizeDiskRecord) int {
		return bytes.Compare(a.hash[:], b.hash[:])
	})

	totalSize := codeSizeSidecarHeaderSize + len(records)*codeSizeSidecarEntrySize + codeSizeSidecarFooterSize
	buf := make([]byte, totalSize)
	copy(buf[0:8], codeSizeSidecarMagic)
	binary.LittleEndian.PutUint32(buf[8:12], codeSizeSidecarVersion)
	binary.LittleEndian.PutUint64(buf[12:20], uint64(len(records)))
	off := codeSizeSidecarHeaderSize
	for _, rec := range records {
		copy(buf[off:off+32], rec.hash[:])
		binary.LittleEndian.PutUint32(buf[off+32:off+36], rec.size)
		off += codeSizeSidecarEntrySize
	}
	checksum := crc32.Checksum(buf[:off], codeSizeCRC32CTable)
	binary.LittleEndian.PutUint32(buf[off:off+4], checksum)

	return writeAtomicSidecarFile(path, ".cidx-*.tmp", buf)
}

// LoadCodeSizeIndexFile validates and loads a .cidx sidecar file into a fresh CodeSizeIndex.
func LoadCodeSizeIndexFile(path string) (*CodeSizeIndex, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	count, err := validateCodeSizeSidecarBytes(data)
	if err != nil {
		return nil, err
	}
	idx := NewCodeSizeIndex(max(count, DefaultCodeSizeIndexCap))
	populateCodeSizeIndexFromVerifiedBytes(idx, data, count)
	return idx, nil
}

// LoadFile validates a .cidx sidecar file and merges all entries into idx.
func (idx *CodeSizeIndex) LoadFile(path string) error {
	if idx == nil {
		return errors.New("rawdb: nil CodeSizeIndex")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	count, err := validateCodeSizeSidecarBytes(data)
	if err != nil {
		return err
	}
	populateCodeSizeIndexFromVerifiedBytes(idx, data, count)
	return nil
}

func validateCodeSizeSidecarBytes(data []byte) (int, error) {
	if len(data) < codeSizeSidecarHeaderSize+codeSizeSidecarFooterSize {
		return 0, fmt.Errorf("%w: file too short (%d bytes)", ErrCorruptCodeSizeSidecar, len(data))
	}
	if string(data[0:8]) != codeSizeSidecarMagic {
		return 0, fmt.Errorf("%w: bad magic %q", ErrCorruptCodeSizeSidecar, data[0:8])
	}
	version := binary.LittleEndian.Uint32(data[8:12])
	if version != codeSizeSidecarVersion {
		return 0, fmt.Errorf("%w: unsupported version %d", ErrCorruptCodeSizeSidecar, version)
	}
	count64 := binary.LittleEndian.Uint64(data[12:20])
	maxEntries := uint64((len(data) - codeSizeSidecarHeaderSize - codeSizeSidecarFooterSize) / codeSizeSidecarEntrySize)
	if count64 != maxEntries || uint64(len(data)) != uint64(codeSizeSidecarHeaderSize)+count64*codeSizeSidecarEntrySize+codeSizeSidecarFooterSize {
		return 0, fmt.Errorf("%w: entry count %d does not match payload length %d", ErrCorruptCodeSizeSidecar, count64, len(data))
	}
	payloadEnd := len(data) - codeSizeSidecarFooterSize
	wantCRC := binary.LittleEndian.Uint32(data[payloadEnd:])
	gotCRC := crc32.Checksum(data[:payloadEnd], codeSizeCRC32CTable)
	if gotCRC != wantCRC {
		return 0, fmt.Errorf("%w: crc32c mismatch (got %#08x, want %#08x)", ErrCorruptCodeSizeSidecar, gotCRC, wantCRC)
	}
	return int(count64), nil
}

func populateCodeSizeIndexFromVerifiedBytes(idx *CodeSizeIndex, data []byte, count int) {
	off := codeSizeSidecarHeaderSize
	for i := 0; i < count; i++ {
		var h common.Hash
		copy(h[:], data[off:off+32])
		size := binary.LittleEndian.Uint32(data[off+32 : off+36])
		if h != (common.Hash{}) {
			idx.Put(h, size)
		}
		off += codeSizeSidecarEntrySize
	}
}

func writeAtomicSidecarFile(path, pattern string, payload []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(payload); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// Per-store weak/cleanup-managed CodeSizeIndex registry so both explicit ChainDB
// attachments and direct StateDB/Database views share the exact store-local
// index without cross-database contamination or memory retention after Close/GC.
type codeSizeRegistryEntry struct {
	token uint64
	index *CodeSizeIndex
}

type codeSizeCleanupKey struct {
	ptr   uintptr
	token uint64
}

var (
	codeSizeRegistryMu     sync.RWMutex
	codeSizeRegistryNextID atomic.Uint64
	codeSizeRegistry       = make(map[uintptr]codeSizeRegistryEntry)
)

type durableBaseUnwrapper interface {
	DurableBaseReader() ethdb.KeyValueReader
}

func unwrapUnderlyingSidecarTarget(store any) (target any, explicit *CodeSizeIndex) {
	cur := store
	for cur != nil {
		if p, ok := cur.(CodeSizeIndexProvider); ok {
			if idx := p.CodeSizeIndex(); idx != nil && explicit == nil {
				explicit = idx
			}
		}
		switch v := cur.(type) {
		case *ChainDB:
			if v == nil {
				return nil, explicit
			}
			if v.KeyValueStore == nil {
				return v, explicit
			}
			cur = v.KeyValueStore
		case *DirectHistoryStore:
			if v == nil {
				return nil, explicit
			}
			v.mu.RLock()
			hot := v.hot
			v.mu.RUnlock()
			cur = hot
		case *stateHistorySnapshotDatabase:
			if v == nil {
				return nil, explicit
			}
			cur = v.source
		case *codeSizeIndexStore:
			if v == nil {
				return nil, explicit
			}
			if v.idx != nil && explicit == nil {
				explicit = v.idx
			}
			cur = v.KeyValueStore
		case *codeSizeIndexSnapshotStore:
			if v == nil {
				return nil, explicit
			}
			if v.idx != nil && explicit == nil {
				explicit = v.idx
			}
			cur = v.KeyValueStore
		case *storageFilterStore:
			if v == nil {
				return nil, explicit
			}
			cur = v.KeyValueStore
		case *storageFilterSnapshotStore:
			if v == nil {
				return nil, explicit
			}
			cur = v.KeyValueStore
		default:
			if u, ok := cur.(durableBaseUnwrapper); ok {
				next := u.DurableBaseReader()
				if !isTypedNil(next) && !sameInterfaceIdentity(next, cur) {
					cur = next
					continue
				}
			}
			return cur, explicit
		}
	}
	return nil, explicit
}

func pointerIdentityForRegistry(target any) (uintptr, bool) {
	if target == nil {
		return 0, false
	}
	rv := reflect.ValueOf(target)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return 0, false
	}
	return rv.Pointer(), true
}

func registerStoreCleanup[S any](target any, fn func(S), arg S) bool {
	switch v := target.(type) {
	case *pebbledb.Database:
		runtime.AddCleanup(v, fn, arg)
		return true
	case *memorydb.Database:
		runtime.AddCleanup(v, fn, arg)
		return true
	case *ChainDB:
		runtime.AddCleanup(v, fn, arg)
		return true
	case *DirectHistoryStore:
		runtime.AddCleanup(v, fn, arg)
		return true
	case *stateHistorySnapshotDatabase:
		runtime.AddCleanup(v, fn, arg)
		return true
	default:
		return false
	}
}

func cleanupCodeSizeRegistryEntry(key codeSizeCleanupKey) {
	codeSizeRegistryMu.Lock()
	if cur, ok := codeSizeRegistry[key.ptr]; ok && cur.token == key.token {
		delete(codeSizeRegistry, key.ptr)
	}
	codeSizeRegistryMu.Unlock()
}

// AttachCodeSizeIndex binds idx to store's underlying durable store identity.
func AttachCodeSizeIndex(store any, idx *CodeSizeIndex) {
	if store == nil {
		return
	}
	if cdb, ok := store.(*ChainDB); ok && cdb != nil {
		cdb.SetCodeSizeIndex(idx)
		return
	}
	target, _ := unwrapUnderlyingSidecarTarget(store)
	ptr, ok := pointerIdentityForRegistry(target)
	if !ok {
		return
	}
	codeSizeRegistryMu.Lock()
	if idx == nil {
		delete(codeSizeRegistry, ptr)
		codeSizeRegistryMu.Unlock()
		return
	}
	if len(codeSizeRegistry) > 4096 {
		clear(codeSizeRegistry)
	}
	token := codeSizeRegistryNextID.Add(1)
	codeSizeRegistry[ptr] = codeSizeRegistryEntry{token: token, index: idx}
	codeSizeRegistryMu.Unlock()
	registerStoreCleanup(target, cleanupCodeSizeRegistryEntry, codeSizeCleanupKey{ptr: ptr, token: token})
}

// DetachCodeSizeIndex removes any CodeSizeIndex binding for store.
func DetachCodeSizeIndex(store any) {
	AttachCodeSizeIndex(store, nil)
}

// CodeSizeIndexFor returns an explicitly attached CodeSizeIndex for store, or
// nil if none has been attached or auto-resolved yet.
func CodeSizeIndexFor(store any) *CodeSizeIndex {
	target, explicit := unwrapUnderlyingSidecarTarget(store)
	if explicit != nil {
		return explicit
	}
	ptr, ok := pointerIdentityForRegistry(target)
	if !ok {
		return nil
	}
	codeSizeRegistryMu.RLock()
	entry, found := codeSizeRegistry[ptr]
	codeSizeRegistryMu.RUnlock()
	if !found {
		return nil
	}
	return entry.index
}

// ResolveCodeSizeIndex returns the store-bound CodeSizeIndex for store,
// lazily creating one isolated to store's underlying durable identity if needed.
func ResolveCodeSizeIndex(store any) *CodeSizeIndex {
	target, explicit := unwrapUnderlyingSidecarTarget(store)
	if explicit != nil {
		return explicit
	}
	ptr, ok := pointerIdentityForRegistry(target)
	if !ok {
		return nil
	}
	codeSizeRegistryMu.RLock()
	if entry, found := codeSizeRegistry[ptr]; found && entry.index != nil {
		codeSizeRegistryMu.RUnlock()
		return entry.index
	}
	codeSizeRegistryMu.RUnlock()

	codeSizeRegistryMu.Lock()
	if entry, found := codeSizeRegistry[ptr]; found && entry.index != nil {
		codeSizeRegistryMu.Unlock()
		return entry.index
	}
	if len(codeSizeRegistry) > 4096 {
		clear(codeSizeRegistry)
	}
	idx := NewCodeSizeIndex(DefaultCodeSizeIndexCap)
	token := codeSizeRegistryNextID.Add(1)
	codeSizeRegistry[ptr] = codeSizeRegistryEntry{token: token, index: idx}
	codeSizeRegistryMu.Unlock()
	registerStoreCleanup(target, cleanupCodeSizeRegistryEntry, codeSizeCleanupKey{ptr: ptr, token: token})
	return idx
}

// SetCodeSizeIndex attaches a disposable .cidx CodeSizeIndex to ChainDB and
// intercepts subsequent state-code-v1- writes/reads on ChainDB.KeyValueStore.
func (db *ChainDB) SetCodeSizeIndex(idx *CodeSizeIndex) {
	if db == nil {
		return
	}
	base := unwrapCodeSizeIndexStore(db.KeyValueStore)
	if idx == nil {
		db.KeyValueStore = base
		DetachCodeSizeIndex(base)
		return
	}
	db.KeyValueStore = WrapStoreWithCodeSizeIndex(base, idx)
	AttachCodeSizeIndex(base, idx)
}

// CodeSizeIndex returns ChainDB's attached CodeSizeIndex, if any.
func (db *ChainDB) CodeSizeIndex() *CodeSizeIndex {
	if db == nil {
		return nil
	}
	return CodeSizeIndexFor(db.KeyValueStore)
}

// LookupCodeSize queries ChainDB's attached CodeSizeIndex for hash.
func (db *ChainDB) LookupCodeSize(hash common.Hash) (uint32, bool) {
	if idx := db.CodeSizeIndex(); idx != nil {
		return idx.Lookup(hash)
	}
	return 0, false
}

func unwrapCodeSizeIndexStore(kv ethdb.KeyValueStore) ethdb.KeyValueStore {
	switch s := kv.(type) {
	case *codeSizeIndexStore:
		return s.KeyValueStore
	case *codeSizeIndexSnapshotStore:
		return s.KeyValueStore
	default:
		return kv
	}
}

// WrapStoreWithCodeSizeIndex wraps store so every state-code-v1- Put, Batch.Put,
// Delete, and first Get automatically updates idx while preserving store's
// exact optional snapshot capabilities.
func WrapStoreWithCodeSizeIndex(store ethdb.KeyValueStore, idx *CodeSizeIndex) ethdb.KeyValueStore {
	if store == nil || idx == nil {
		return store
	}
	base := codeSizeIndexStore{KeyValueStore: unwrapCodeSizeIndexStore(store), idx: idx}
	AttachCodeSizeIndex(base.KeyValueStore, idx)
	if _, ok := base.KeyValueStore.(pointread.Snapshotter); ok {
		return &codeSizeIndexSnapshotStore{codeSizeIndexStore: base}
	}
	return &base
}

type codeSizeIndexStore struct {
	ethdb.KeyValueStore
	idx *CodeSizeIndex
}

func (s *codeSizeIndexStore) CodeSizeIndex() *CodeSizeIndex { return s.idx }

func (s *codeSizeIndexStore) StorageFilterTracker() *EmptySloadTracker {
	if p, ok := s.KeyValueStore.(StorageFilterProvider); ok {
		return p.StorageFilterTracker()
	}
	return nil
}

func (s *codeSizeIndexStore) Get(key []byte) ([]byte, error) {
	val, err := s.KeyValueStore.Get(key)
	if err == nil && len(val) > 0 {
		s.idx.ObserveRawPut(key, val)
	}
	return val, err
}

func (s *codeSizeIndexStore) GetWithPresence(key []byte) ([]byte, bool, error) {
	if r, ok := s.KeyValueStore.(interface {
		GetWithPresence([]byte) ([]byte, bool, error)
	}); ok {
		val, present, err := r.GetWithPresence(key)
		if err == nil && present && len(val) > 0 {
			s.idx.ObserveRawPut(key, val)
		}
		return val, present, err
	}
	val, present, err := readPresentValue(s.KeyValueStore, key, "code index store")
	if err == nil && present && len(val) > 0 {
		s.idx.ObserveRawPut(key, val)
	}
	return val, present, err
}

func (s *codeSizeIndexStore) GetPrefixedHash8(prefix []byte, hash [32]byte) (val [8]byte, valLen int, found bool, err error) {
	if fast, ok := s.KeyValueStore.(pointread.PrefixedHash8Reader); ok {
		val, valLen, found, err = fast.GetPrefixedHash8(prefix, hash)
		if err == nil && found && valLen > 0 && uint64(valLen) <= math.MaxUint32 &&
			s.idx != nil && hash != ([32]byte{}) &&
			len(prefix) == len(stateCodePrefix) && bytes.Equal(prefix, stateCodePrefix) {
			s.idx.Put(common.Hash(hash), uint32(valLen))
		}
		return val, valLen, found, err
	}
	var keyBuf [64]byte
	var key []byte
	need := len(prefix) + len(hash)
	if need <= len(keyBuf) {
		n := copy(keyBuf[:], prefix)
		copy(keyBuf[n:], hash[:])
		key = keyBuf[:need]
	} else {
		key = make([]byte, need)
		n := copy(key, prefix)
		copy(key[n:], hash[:])
	}
	data, ok, err := s.GetWithPresence(key)
	if err != nil || !ok {
		return val, 0, false, err
	}
	valLen = len(data)
	if valLen == len(val) {
		copy(val[:], data)
	}
	return val, valLen, true, nil
}

func (s *codeSizeIndexStore) View(key []byte, fn func([]byte) error) error {
	hash, isCode := DecodeStateCodeKey(key)
	if v, ok := s.KeyValueStore.(interface {
		View([]byte, func([]byte) error) error
	}); ok {
		if s.idx == nil || !isCode || hash == (common.Hash{}) {
			return v.View(key, fn)
		}
		return v.View(key, func(val []byte) error {
			if len(val) > 0 && uint64(len(val)) <= math.MaxUint32 {
				s.idx.Put(hash, uint32(len(val)))
			}
			return fn(val)
		})
	}
	if s.idx == nil || !isCode || hash == (common.Hash{}) {
		val, err := s.KeyValueStore.Get(key)
		if err != nil {
			return err
		}
		return fn(val)
	}
	val, err := s.Get(key)
	if err != nil {
		return err
	}
	return fn(val)
}

func (s *codeSizeIndexStore) IsKeyNotFound(err error) bool {
	if c, ok := s.KeyValueStore.(keyNotFoundClassifier); ok {
		return c.IsKeyNotFound(err)
	}
	return false
}

func (s *codeSizeIndexStore) Put(key, value []byte) error {
	if err := s.KeyValueStore.Put(key, value); err != nil {
		return err
	}
	s.idx.ObserveRawPut(key, value)
	return nil
}

func (s *codeSizeIndexStore) PutOwnedValue(key, value []byte) error {
	var err error
	if w, ok := s.KeyValueStore.(ownedValueWriter); ok {
		err = w.PutOwnedValue(key, value)
	} else {
		err = s.KeyValueStore.Put(key, value)
	}
	if err == nil {
		s.idx.ObserveRawPut(key, value)
	}
	return err
}

func (s *codeSizeIndexStore) PutOwnedKeyValue(key, value []byte) error {
	var err error
	if w, ok := s.KeyValueStore.(ownedKeyValueWriter); ok {
		err = w.PutOwnedKeyValue(key, value)
	} else if w, ok := s.KeyValueStore.(ownedValueWriter); ok {
		err = w.PutOwnedValue(key, value)
	} else {
		err = s.KeyValueStore.Put(key, value)
	}
	if err == nil {
		s.idx.ObserveRawPut(key, value)
	}
	return err
}

func (s *codeSizeIndexStore) Delete(key []byte) error {
	if err := s.KeyValueStore.Delete(key); err != nil {
		return err
	}
	s.idx.ObserveRawDelete(key)
	return nil
}

func (s *codeSizeIndexStore) Unwrap() ethdb.KeyValueStore { return s.KeyValueStore }

func (s *codeSizeIndexStore) GetReturnsOwnedBytes() bool {
	if owned, ok := s.KeyValueStore.(pointread.OwnedKeyValueReader); ok {
		return owned.GetReturnsOwnedBytes()
	}
	return false
}

func (s *codeSizeIndexStore) Path() string {
	if p, ok := s.KeyValueStore.(interface{ Path() string }); ok {
		return p.Path()
	}
	return ""
}

func (s *codeSizeIndexStore) SeekPrefix(prefix, start []byte) ([]byte, []byte, bool, error) {
	if seeker, ok := s.KeyValueStore.(pointread.PrefixSeeker); ok {
		k, v, found, err := seeker.SeekPrefix(prefix, start)
		if err == nil && found && len(v) > 0 {
			s.idx.ObserveRawPut(k, v)
		}
		return k, v, found, err
	}
	it := s.NewIterator(prefix, start)
	defer it.Release()
	if !it.Next() {
		return nil, nil, false, it.Error()
	}
	k := bytes.Clone(it.Key())
	v := bytes.Clone(it.Value())
	if len(v) > 0 {
		s.idx.ObserveRawPut(k, v)
	}
	return k, v, true, it.Error()
}

func rangeOverlapsStateCodePrefix(start, end []byte) bool {
	pEnd := prefixUpperBound(stateCodePrefix)
	if len(pEnd) > 0 && len(start) > 0 && bytes.Compare(start, pEnd) >= 0 {
		return false
	}
	if len(end) > 0 && bytes.Compare(end, stateCodePrefix) <= 0 {
		return false
	}
	return true
}

func (s *codeSizeIndexStore) DeleteRange(start, end []byte) error {
	rd, ok := s.KeyValueStore.(ethdb.KeyValueRangeDeleter)
	if !ok {
		return errors.New("rawdb: underlying store does not support DeleteRange")
	}
	if err := rd.DeleteRange(start, end); err != nil {
		return err
	}
	if rangeOverlapsStateCodePrefix(start, end) {
		s.idx.Reset()
	}
	return nil
}

func (s *codeSizeIndexStore) EstimateDiskUsage(start, end []byte) (uint64, error) {
	estimator, ok := s.KeyValueStore.(interface {
		EstimateDiskUsage([]byte, []byte) (uint64, error)
	})
	if !ok {
		return 0, errors.New("rawdb: disk usage estimates unsupported")
	}
	return estimator.EstimateDiskUsage(start, end)
}

func (s *codeSizeIndexStore) MaintenancePressure() maintenance.StoragePressure {
	if sampler, ok := s.KeyValueStore.(interface {
		MaintenancePressure() maintenance.StoragePressure
	}); ok {
		return sampler.MaintenancePressure()
	}
	return maintenance.StoragePressure{}
}

func (s *codeSizeIndexStore) NewBatch() ethdb.Batch {
	return &codeSizeIndexBatch{Batch: s.KeyValueStore.NewBatch(), idx: s.idx}
}

func (s *codeSizeIndexStore) NewBatchWithSize(size int) ethdb.Batch {
	return &codeSizeIndexBatch{Batch: s.KeyValueStore.NewBatchWithSize(size), idx: s.idx}
}

func (s *codeSizeIndexStore) NewSplitBatchWithSize(hotSize, historySize int) ethdb.Batch {
	if splitter, ok := s.KeyValueStore.(interface {
		NewSplitBatchWithSize(hotSize, historySize int) ethdb.Batch
	}); ok {
		return &codeSizeIndexBatch{Batch: splitter.NewSplitBatchWithSize(hotSize, historySize), idx: s.idx}
	}
	return s.NewBatchWithSize(hotSize + historySize)
}

func (s *codeSizeIndexStore) SupportsKeyValueSnapshots() bool {
	return pointread.SupportsKeyValueSnapshots(s.KeyValueStore)
}

type codeSizeIndexSnapshotStore struct {
	codeSizeIndexStore
}

var (
	_ pointread.PrefixedHash8Reader = (*codeSizeIndexStore)(nil)
	_ pointread.PrefixedHash8Reader = (*codeSizeIndexSnapshotStore)(nil)
)

func (s *codeSizeIndexSnapshotStore) NewPointReadSnapshot() (pointread.Snapshot, error) {
	return s.KeyValueStore.(pointread.Snapshotter).NewPointReadSnapshot()
}

func (s *codeSizeIndexSnapshotStore) NewPointReadSnapshotWithCapacity(cursors int) (pointread.Snapshot, error) {
	if capSnap, ok := s.KeyValueStore.(pointread.CapacitySnapshotter); ok {
		return capSnap.NewPointReadSnapshotWithCapacity(cursors)
	}
	return s.KeyValueStore.(pointread.Snapshotter).NewPointReadSnapshot()
}

func (s *codeSizeIndexSnapshotStore) NewPointReadView() (pointread.View, error) {
	if v, ok := s.KeyValueStore.(pointread.Viewer); ok {
		return v.NewPointReadView()
	}
	return nil, pointread.ErrKeyValueSnapshotUnsupported
}

func (s *codeSizeIndexSnapshotStore) NewKeyValueSnapshot() (pointread.KeyValueSnapshot, error) {
	if kvSnap, ok := s.KeyValueStore.(pointread.KeyValueSnapshotter); ok {
		return kvSnap.NewKeyValueSnapshot()
	}
	return nil, pointread.ErrKeyValueSnapshotUnsupported
}

func (s *codeSizeIndexSnapshotStore) SeekPrefixBefore(prefix, upper []byte) ([]byte, []byte, bool, error) {
	return pointread.SeekBefore(s.KeyValueStore, prefix, upper)
}

type codeSizeBatchMutation struct {
	hash common.Hash
	size uint32
	del  bool
}

type codeSizeIndexBatch struct {
	ethdb.Batch
	idx       *CodeSizeIndex
	mutations []codeSizeBatchMutation
	resetAll  bool
}

func decodeStateCodeKeyString(key string) (common.Hash, bool) {
	prefixStr := string(stateCodePrefix)
	if len(key) != len(prefixStr)+common.HashLength || !strings.HasPrefix(key, prefixStr) {
		return common.Hash{}, false
	}
	var h common.Hash
	copy(h[:], key[len(prefixStr):])
	return h, true
}

func (b *codeSizeIndexBatch) Put(key, value []byte) error {
	if err := b.Batch.Put(key, value); err != nil {
		return err
	}
	if len(value) > 0 && uint64(len(value)) <= math.MaxUint32 {
		if hash, ok := DecodeStateCodeKey(key); ok && hash != (common.Hash{}) {
			b.mutations = append(b.mutations, codeSizeBatchMutation{hash: hash, size: uint32(len(value))})
		}
	}
	return nil
}

func (b *codeSizeIndexBatch) PutString(key string, value []byte) error {
	var err error
	if sw, ok := b.Batch.(interface{ PutString(string, []byte) error }); ok {
		err = sw.PutString(key, value)
	} else {
		err = b.Batch.Put([]byte(key), value)
	}
	if err != nil {
		return err
	}
	if len(value) > 0 && uint64(len(value)) <= math.MaxUint32 {
		if hash, ok := decodeStateCodeKeyString(key); ok && hash != (common.Hash{}) {
			b.mutations = append(b.mutations, codeSizeBatchMutation{hash: hash, size: uint32(len(value))})
		}
	}
	return nil
}

func (b *codeSizeIndexBatch) PutOwnedValue(key, value []byte) error {
	return b.Put(key, value)
}

func (b *codeSizeIndexBatch) PutStringOwnedValue(key string, value []byte) error {
	return b.PutString(key, value)
}

func (b *codeSizeIndexBatch) PutOwnedKeyValue(key, value []byte) error {
	return b.Put(key, value)
}

func (b *codeSizeIndexBatch) PutValueFunc(key []byte, valueLen int, fill func([]byte) error) error {
	if pvf, ok := b.Batch.(interface {
		PutValueFunc([]byte, int, func([]byte) error) error
	}); ok {
		if err := pvf.PutValueFunc(key, valueLen, fill); err != nil {
			return err
		}
		if valueLen > 0 && uint64(valueLen) <= math.MaxUint32 {
			if hash, ok := DecodeStateCodeKey(key); ok && hash != (common.Hash{}) {
				b.mutations = append(b.mutations, codeSizeBatchMutation{hash: hash, size: uint32(valueLen)})
			}
		}
		return nil
	}
	val := make([]byte, valueLen)
	if err := fill(val); err != nil {
		return err
	}
	return b.Put(key, val)
}

func (b *codeSizeIndexBatch) Delete(key []byte) error {
	if err := b.Batch.Delete(key); err != nil {
		return err
	}
	if hash, ok := DecodeStateCodeKey(key); ok && hash != (common.Hash{}) {
		b.mutations = append(b.mutations, codeSizeBatchMutation{hash: hash, del: true})
	}
	return nil
}

func (b *codeSizeIndexBatch) DeleteString(key string) error {
	var err error
	if sw, ok := b.Batch.(interface{ DeleteString(string) error }); ok {
		err = sw.DeleteString(key)
	} else {
		err = b.Batch.Delete([]byte(key))
	}
	if err != nil {
		return err
	}
	if hash, ok := decodeStateCodeKeyString(key); ok && hash != (common.Hash{}) {
		b.mutations = append(b.mutations, codeSizeBatchMutation{hash: hash, del: true})
	}
	return nil
}

func (b *codeSizeIndexBatch) DeleteRange(start, end []byte) error {
	rd, ok := b.Batch.(ethdb.KeyValueRangeDeleter)
	if !ok {
		return errors.New("rawdb: underlying batch does not support DeleteRange")
	}
	if err := rd.DeleteRange(start, end); err != nil {
		return err
	}
	if rangeOverlapsStateCodePrefix(start, end) {
		b.resetAll = true
		b.mutations = b.mutations[:0]
	}
	return nil
}

func (b *codeSizeIndexBatch) Write() error {
	if err := b.Batch.Write(); err != nil {
		return err
	}
	if b.resetAll {
		b.idx.Reset()
	}
	for _, m := range b.mutations {
		if m.del {
			b.idx.Delete(m.hash)
		} else {
			b.idx.Put(m.hash, m.size)
		}
	}
	return nil
}

func (b *codeSizeIndexBatch) Reset() {
	b.Batch.Reset()
	b.mutations = b.mutations[:0]
	b.resetAll = false
}

func (b *codeSizeIndexBatch) Close() {
	if closer, ok := b.Batch.(interface{ Close() }); ok {
		closer.Close()
	}
	b.mutations = b.mutations[:0]
	b.resetAll = false
}

// typeContainsGoPointers inspects a reflect.Type recursively to prove whether Go's
// garbage collector treats backing slices of that element type as noscan.
func typeContainsGoPointers(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64, reflect.Complex64, reflect.Complex128:
		return false
	case reflect.Array:
		return typeContainsGoPointers(t.Elem())
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			if typeContainsGoPointers(t.Field(i).Type) {
				return true
			}
		}
		return false
	default:
		return true
	}
}

// CodeSizeIndexSlotsHaveGoPointers reports whether codeSizeSlot contains any Go
// pointers (must always be false so shard backing arrays stay 100% GC-invisible).
func CodeSizeIndexSlotsHaveGoPointers() bool {
	return typeContainsGoPointers(reflect.TypeFor[codeSizeSlot]())
}

var _ = cmp.Compare[int]
