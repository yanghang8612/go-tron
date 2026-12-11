package snapshots

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const (
	storageRoutingHeaderBytes              = 64
	storageRoutingPageBytes                = 4096
	storageRoutingKeyHashBytes             = 16
	storageRoutingRecordBytes              = storageRoutingKeyHashBytes + 16 // keyHash(16) + maxTxNum(8) + bucketMask(8)
	storageRoutingDirectoryEntryBytes      = storageRoutingKeyHashBytes + sha256.Size
	storageRoutingPageRecords              = storageRoutingPageBytes / storageRoutingRecordBytes         // 128 exact
	storageRoutingDirectoryEntries         = storageRoutingPageBytes / storageRoutingDirectoryEntryBytes // 85
	storageRoutingBucketSources            = 32                                                          // 64 bits * 32 = 2048 sources
	storageRoutingShardMaxSources          = 64 * storageRoutingBucketSources                            // 2048
	storageRoutingShardTargetRows          = uint64(16_000_000)                                          // ~512 MiB
	storageRoutingShardTargetBytes         = uint64(512 << 20)                                           // 512 MiB
	storageRoutingMaxRows                  = uint64(1 << 30)
	storageRoutingMaxMetadataBytes         = 16 << 20
	storageRoutingMaxFileBytes             = uint64(8 << 30)
	storageRoutingBusyMaxNewSources        = 64
	storageRoutingIdleMaxNewSources        = 1024
	storageRoutingBusyDictionaryKeys       = uint64(8_000_000)
	storageRoutingIdleDictionaryKeys       = uint64(128_000_000)
	storageRoutingGapPreemptMinTailSources = 32
	storageRoutingETLBufferLimit           = 128 << 20
	storageRoutingDedupFlushEntries        = 1_000_000
	storageRoutingIdleWorkers              = 4
	storageRoutingWorkerBatchKeys          = 4096
	storageRoutingSharedMetadataEntries    = 512
	storageRoutingSharedMetadataMaxBytes   = 128 << 20
	historyRoutingWaveWorkers              = 16
)

// Expanding chronological wave shard counts: fast early-exit for hot keys
// hitting early shards (wave 0 = 4 shards), then escalating parallelism for
// deep cold misses (wave 1 = 16, wave 2+ = 32).
var historyRoutingWaveSizes = [...]int{4, 16, 32}

func historyRoutingWaveSize(waveIdx int) int {
	if waveIdx < len(historyRoutingWaveSizes) {
		return historyRoutingWaveSizes[waveIdx]
	}
	return historyRoutingWaveSizes[len(historyRoutingWaveSizes)-1]
}

var storageRoutingMagic = [8]byte{'G', 'T', 'S', 'T', 'R', 'T', '0', '1'}
var errStorageRoutingCorrupt = errors.New("snapshots: corrupt storage history routing index")
var storageRoutingDedupFlushLimit = storageRoutingDedupFlushEntries

const storageRoutingKeyDomainSep = "go-tron/storage-history-routing/key/v1\x00"

var storageRoutingKeyDomainSepBytes = []byte(storageRoutingKeyDomainSep)

// storageHistoryRoutingKeyHash hashes a canonical ContractStorage accessor key
// into a 128-bit domain-separated key digest. Because storage-history-routing
// is a pure sound negative filter (collisions merge via max(maxTxNum) and
// bitwise OR of bucketMask), hash collisions can never cause false negatives.
func storageHistoryRoutingKeyHash(key []byte) [storageRoutingKeyHashBytes]byte {
	return storageHistoryRoutingKeyHashWith(sha256.New(), key)
}

func storageHistoryRoutingKeyHashWith(h hash.Hash, key []byte) [storageRoutingKeyHashBytes]byte {
	h.Reset()
	h.Write(storageRoutingKeyDomainSepBytes)
	h.Write(key)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	var out [storageRoutingKeyHashBytes]byte
	copy(out[:], sum[:storageRoutingKeyHashBytes])
	return out
}

func storageRoutingKey(key []byte) bool {
	return contractStorageHistoryRoutingKey(key)
}

func storageRoutingQuery(q StateHistoryQuery) bool {
	return q.FlatDomain == rawdb.StateFlatDomainKVLatest && q.Domain == kvdomains.ContractStorage
}

type storageRoutingHeader struct {
	sources                            uint32
	rows, pages, directories, from, to uint64
}

func (h storageRoutingHeader) metadataBytes() uint64 {
	return storageRoutingHeaderBytes + uint64(h.sources)*32 + h.directories*storageRoutingDirectoryEntryBytes
}

func (h storageRoutingHeader) fileBytes() uint64 {
	return h.metadataBytes() + (h.directories+h.pages)*storageRoutingPageBytes
}

type storageRoutingMetadata struct {
	header      storageRoutingHeader
	raw         []byte
	sources     [][32]byte
	sourceIndex map[[32]byte]uint16
}

type storageRoutingMetadataCacheEntry struct {
	digest [32]byte
	value  *storageRoutingMetadata
	charge int
}

var sharedStorageRoutingMetadata struct {
	sync.Mutex
	entries    map[[32]byte]storageRoutingMetadataCacheEntry
	order      [][32]byte
	bytes      int
	maxEntries int
	maxBytes   int
}

func sharedStorageRoutingMetadataLimitsLocked() (int, int) {
	maxEntries := sharedStorageRoutingMetadata.maxEntries
	if maxEntries <= 0 {
		maxEntries = storageRoutingSharedMetadataEntries
	}
	maxBytes := sharedStorageRoutingMetadata.maxBytes
	if maxBytes <= 0 {
		maxBytes = storageRoutingSharedMetadataMaxBytes
	}
	return maxEntries, maxBytes
}

func resizeSharedStorageRoutingMetadata(maxEntries, maxBytes int) {
	sharedStorageRoutingMetadata.Lock()
	defer sharedStorageRoutingMetadata.Unlock()
	sharedStorageRoutingMetadata.maxEntries = maxEntries
	sharedStorageRoutingMetadata.maxBytes = maxBytes
	limEntries, limBytes := sharedStorageRoutingMetadataLimitsLocked()
	for (len(sharedStorageRoutingMetadata.order) > limEntries || sharedStorageRoutingMetadata.bytes > limBytes) && len(sharedStorageRoutingMetadata.order) > 0 {
		oldest := sharedStorageRoutingMetadata.order[0]
		sharedStorageRoutingMetadata.order = sharedStorageRoutingMetadata.order[1:]
		if old, ok := sharedStorageRoutingMetadata.entries[oldest]; ok {
			sharedStorageRoutingMetadata.bytes -= old.charge
			delete(sharedStorageRoutingMetadata.entries, oldest)
		}
	}
	heapCacheStorageRoutingGauge.Update(int64(sharedStorageRoutingMetadata.bytes))
}

func getSharedStorageRoutingMetadata(digest [32]byte) *storageRoutingMetadata {
	sharedStorageRoutingMetadata.Lock()
	defer sharedStorageRoutingMetadata.Unlock()
	if entry, ok := sharedStorageRoutingMetadata.entries[digest]; ok {
		return entry.value
	}
	return nil
}

func putSharedStorageRoutingMetadata(digest [32]byte, meta *storageRoutingMetadata, charge int) {
	if meta == nil {
		return
	}
	sharedStorageRoutingMetadata.Lock()
	defer sharedStorageRoutingMetadata.Unlock()
	limEntries, limBytes := sharedStorageRoutingMetadataLimitsLocked()
	if charge > limBytes {
		return
	}
	if sharedStorageRoutingMetadata.entries == nil {
		sharedStorageRoutingMetadata.entries = make(map[[32]byte]storageRoutingMetadataCacheEntry)
	}
	if _, exists := sharedStorageRoutingMetadata.entries[digest]; exists {
		return
	}
	for (len(sharedStorageRoutingMetadata.order) >= limEntries || sharedStorageRoutingMetadata.bytes+charge > limBytes) && len(sharedStorageRoutingMetadata.order) > 0 {
		oldest := sharedStorageRoutingMetadata.order[0]
		sharedStorageRoutingMetadata.order = sharedStorageRoutingMetadata.order[1:]
		if old, ok := sharedStorageRoutingMetadata.entries[oldest]; ok {
			sharedStorageRoutingMetadata.bytes -= old.charge
			delete(sharedStorageRoutingMetadata.entries, oldest)
		}
	}
	sharedStorageRoutingMetadata.entries[digest] = storageRoutingMetadataCacheEntry{digest: digest, value: meta, charge: charge}
	sharedStorageRoutingMetadata.order = append(sharedStorageRoutingMetadata.order, digest)
	sharedStorageRoutingMetadata.bytes += charge
	heapCacheStorageRoutingGauge.Update(int64(sharedStorageRoutingMetadata.bytes))
}

func storageRoutingShards(manifest *Manifest) []SegmentRef {
	if manifest == nil {
		return nil
	}
	if rows, ok := manifestStorageRoutingRows(manifest); ok {
		if len(rows) == 0 {
			return nil
		}
		out := make([]SegmentRef, len(rows))
		for i, row := range rows {
			out[i] = manifest.Segments[row]
		}
		return out
	}
	var out []SegmentRef
	for _, ref := range manifest.Segments {
		if ref.Kind == SegmentStorageHistoryRouting {
			out = append(out, ref)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].FromTxNum < out[j].FromTxNum })
	return out
}

func storageRoutingOverlappingShards(manifest *Manifest, from, to uint64) []SegmentRef {
	if manifest == nil || to < from {
		return nil
	}
	if rows, ok := manifestStorageRoutingRows(manifest); ok {
		if len(rows) == 0 {
			return nil
		}
		first := sort.Search(len(rows), func(i int) bool { return manifest.Segments[rows[i]].ToTxNum >= from })
		var out []SegmentRef
		for _, row := range rows[first:] {
			ref := manifest.Segments[row]
			if ref.FromTxNum > to {
				break
			}
			out = append(out, ref)
		}
		return out
	}
	shards := storageRoutingShards(manifest)
	var out []SegmentRef
	for _, ref := range shards {
		if ref.ToTxNum < from {
			continue
		}
		if ref.FromTxNum > to {
			break
		}
		out = append(out, ref)
	}
	return out
}

type storageHistoryRoutingLookup interface {
	coveredSourceIndex(id [32]byte) (uint16, bool)
	lookup(ctx context.Context, keyHash [storageRoutingKeyHashBytes]byte) (bound uint64, mask uint64, found bool, err error)
	Close() error
}

type storageRoutingEntry struct {
	bound uint64
	mask  uint64
	found bool
}

type storageRoutingShardReader struct {
	ref        SegmentRef
	reader     storageHistoryRoutingLookup
	openErr    error
	entries    map[[storageRoutingKeyHashBytes]byte]storageRoutingEntry
	lookupErrs map[[storageRoutingKeyHashBytes]byte]error
}

func (shard *storageRoutingShardReader) lookupHash(ctx context.Context, keyHash [storageRoutingKeyHashBytes]byte) (uint64, uint64, bool, error) {
	if shard.openErr != nil {
		return 0, 0, false, shard.openErr
	}
	if shard.lookupErrs != nil {
		if err, failed := shard.lookupErrs[keyHash]; failed {
			return 0, 0, false, err
		}
	}
	if shard.entries == nil {
		shard.entries = make(map[[storageRoutingKeyHashBytes]byte]storageRoutingEntry)
	}
	cached, ok := shard.entries[keyHash]
	if !ok {
		bound, mask, found, err := shard.reader.lookup(ctx, keyHash)
		if err != nil {
			if contextError(ctx) == nil {
				if shard.lookupErrs == nil {
					shard.lookupErrs = make(map[[storageRoutingKeyHashBytes]byte]error)
				}
				shard.lookupErrs[keyHash] = err
			}
			return 0, 0, false, err
		}
		cached = storageRoutingEntry{bound: bound, mask: mask, found: found}
		shard.entries[keyHash] = cached
	}
	return cached.bound, cached.mask, cached.found, nil
}

// waveStorageRouting lazily opens and probes SegmentStorageHistoryRouting shards
// on demand in chronological waves, caching open borrows and per-key probe results
// for the lifetime of one request.
type waveStorageRouting struct {
	dir      string
	immCache *ImmutableReadCache
	shards   []storageRoutingShardReader
	opened   []bool
}

func newWaveStorageRouting(dir string, immCache *ImmutableReadCache, refs []SegmentRef) *waveStorageRouting {
	if len(refs) == 0 {
		return nil
	}
	w := &waveStorageRouting{
		dir:      dir,
		immCache: immCache,
		shards:   make([]storageRoutingShardReader, len(refs)),
		opened:   make([]bool, len(refs)),
	}
	for i, ref := range refs {
		w.shards[i].ref = ref
	}
	return w
}

func (w *waveStorageRouting) Close() error {
	if w == nil {
		return nil
	}
	var firstErr error
	for i := range w.shards {
		if w.shards[i].reader != nil {
			if err := w.shards[i].reader.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			w.shards[i].reader = nil
		}
	}
	w.shards = nil
	w.opened = nil
	return firstErr
}

func (w *waveStorageRouting) overlappingRange(minTx, maxTx uint64) (int, int) {
	if w == nil || len(w.shards) == 0 || maxTx < minTx {
		return 0, 0
	}
	lo := sort.Search(len(w.shards), func(i int) bool { return w.shards[i].ref.ToTxNum >= minTx })
	hi := lo
	for hi < len(w.shards) && w.shards[hi].ref.FromTxNum <= maxTx {
		hi++
	}
	return lo, hi
}

func (w *waveStorageRouting) subSet(lo, hi int) *storageHistoryRoutingSet {
	if w == nil || lo >= hi {
		return nil
	}
	return &storageHistoryRoutingSet{shards: w.shards[lo:hi]}
}

func (w *waveStorageRouting) needsWork(idx int, keyHashes [][storageRoutingKeyHashBytes]byte) bool {
	if !w.opened[idx] {
		return true
	}
	shard := &w.shards[idx]
	if shard.openErr != nil || shard.reader == nil {
		return false
	}
	for _, kh := range keyHashes {
		if _, ok := shard.entries[kh]; ok {
			continue
		}
		if _, failed := shard.lookupErrs[kh]; failed {
			continue
		}
		return true
	}
	return false
}

func (w *waveStorageRouting) openAndProbeShard(ctx context.Context, idx int, keyHashes [][storageRoutingKeyHashBytes]byte) {
	if err := contextError(ctx); err != nil {
		return
	}
	shard := &w.shards[idx]
	if !w.opened[idx] {
		w.opened[idx] = true
		var (
			r   storageHistoryRoutingLookup
			err error
		)
		if w.immCache != nil {
			r, err = w.immCache.acquireStorageRouting(ctx, w.dir, shard.ref)
		} else {
			var direct *storageHistoryRoutingReader
			direct, err = openStorageHistoryRouting(ctx, w.dir, shard.ref)
			if err == nil {
				r = direct
			}
		}
		if err != nil {
			if contextError(ctx) == nil {
				shard.openErr = err
			} else {
				w.opened[idx] = false
			}
			return
		}
		shard.reader = r
	}
	if shard.openErr != nil || shard.reader == nil {
		return
	}
	for _, kh := range keyHashes {
		if err := contextError(ctx); err != nil {
			return
		}
		if _, ok := shard.entries[kh]; ok {
			continue
		}
		if _, failed := shard.lookupErrs[kh]; failed {
			continue
		}
		_, _, _, _ = shard.lookupHash(ctx, kh)
	}
}

// storageHistoryRoutingSet manages all non-overlapping SegmentStorageHistoryRouting
// shards intersecting a query's [fromTxNum, toTxNum] window.
type storageHistoryRoutingSet struct {
	shards []storageRoutingShardReader
}

func openStorageHistoryRoutingSet(ctx context.Context, dir string, manifest *Manifest, fromTxNum, toTxNum uint64, immCache *ImmutableReadCache) (*storageHistoryRoutingSet, error) {
	refs := storageRoutingOverlappingShards(manifest, fromTxNum, toTxNum)
	if len(refs) == 0 {
		return nil, nil
	}
	set := &storageHistoryRoutingSet{
		shards: make([]storageRoutingShardReader, len(refs)),
	}
	for i, ref := range refs {
		set.shards[i].ref = ref
	}
	openOne := func(openCtx context.Context, i int) error {
		ref := refs[i]
		var (
			r   storageHistoryRoutingLookup
			err error
		)
		if immCache != nil {
			r, err = immCache.acquireStorageRouting(openCtx, dir, ref)
		} else {
			var direct *storageHistoryRoutingReader
			direct, err = openStorageHistoryRouting(openCtx, dir, ref)
			if err == nil {
				r = direct
			}
		}
		if err != nil {
			return err
		}
		set.shards[i].reader = r
		return nil
	}
	if len(refs) == 1 {
		if err := openOne(ctx, 0); err != nil {
			_ = set.Close()
			return nil, err
		}
		return set, nil
	}
	openCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	workers := min(len(refs), historyRoutingWaveWorkers)
	errs := make([]error, len(refs))
	var next atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				if err := contextError(openCtx); err != nil {
					return
				}
				idx := int(next.Add(1) - 1)
				if idx >= len(refs) {
					return
				}
				if err := openOne(openCtx, idx); err != nil {
					errs[idx] = err
					cancel()
					return
				}
			}
		}()
	}
	wg.Wait()
	if err := contextError(ctx); err != nil {
		_ = set.Close()
		return nil, err
	}
	for _, err := range errs {
		if err != nil {
			_ = set.Close()
			return nil, err
		}
	}
	return set, nil
}

func (s *storageHistoryRoutingSet) Close() error {
	if s == nil {
		return nil
	}
	var firstErr error
	for i := range s.shards {
		if s.shards[i].reader != nil {
			if err := s.shards[i].reader.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			s.shards[i].reader = nil
		}
	}
	s.shards = nil
	return firstErr
}

func (s *storageHistoryRoutingSet) shardForHistory(h SegmentRef) *storageRoutingShardReader {
	if s == nil || len(s.shards) == 0 {
		return nil
	}
	i := sort.Search(len(s.shards), func(i int) bool { return s.shards[i].ref.ToTxNum >= h.FromTxNum })
	if i == len(s.shards) {
		return nil
	}
	shard := &s.shards[i]
	if shard.ref.FromTxNum > h.FromTxNum || shard.ref.ToTxNum < h.ToTxNum {
		return nil
	}
	return shard
}

func (s *storageHistoryRoutingSet) canSkip(ctx context.Context, h SegmentRef, pairID [32]byte, fromTxNum uint64, key []byte) (skip bool, covered bool, err error) {
	shard := s.shardForHistory(h)
	if shard == nil {
		return false, false, nil
	}
	if shard.openErr != nil {
		return false, true, shard.openErr
	}
	if shard.reader == nil {
		return false, false, nil
	}
	srcIdx, ok := shard.reader.coveredSourceIndex(pairID)
	if !ok {
		return false, false, nil
	}
	keyHash := storageHistoryRoutingKeyHash(key)
	bound, mask, found, err := shard.lookupHash(ctx, keyHash)
	if err != nil {
		return false, true, err
	}
	bit := uint64(1) << uint(srcIdx/storageRoutingBucketSources)
	if !found || fromTxNum > bound || h.FromTxNum > bound || (mask&bit) == 0 {
		return true, true, nil
	}
	return false, true, nil
}

// storageShardScanCursor avoids repeated hashing, binary searches, and map
// lookups when scanning tx-sorted history segments for a single storage slot.
type storageShardScanCursor struct {
	set         *storageHistoryRoutingSet
	keyHash     [storageRoutingKeyHashBytes]byte
	sorted      bool
	deferErrors bool
	shardIdx    int
	boundIdx    int // shardIdx + 1 for which bound/mask/found are cached; 0 = unset
	boundErrIdx int // shardIdx + 1 for which a deferred lookup error was observed; 0 = unset
	bound       uint64
	mask        uint64
	found       bool
}

func (s *storageHistoryRoutingSet) newScanCursor(key []byte, sortedByTx bool) storageShardScanCursor {
	return storageShardScanCursor{
		set:     s,
		keyHash: storageHistoryRoutingKeyHash(key),
		sorted:  sortedByTx,
	}
}

func (c *storageShardScanCursor) canSkip(ctx context.Context, h SegmentRef, pairID [32]byte, fromTxNum uint64) (skip bool, covered bool, err error) {
	if c.set == nil || len(c.set.shards) == 0 {
		return false, false, nil
	}
	var shard *storageRoutingShardReader
	var idx int
	if c.sorted {
		for c.shardIdx < len(c.set.shards) && c.set.shards[c.shardIdx].ref.ToTxNum < h.FromTxNum {
			c.shardIdx++
		}
		if c.shardIdx >= len(c.set.shards) {
			return false, false, nil
		}
		cand := &c.set.shards[c.shardIdx]
		if cand.ref.FromTxNum > h.FromTxNum || cand.ref.ToTxNum < h.ToTxNum {
			return false, false, nil
		}
		shard, idx = cand, c.shardIdx
	} else {
		i := sort.Search(len(c.set.shards), func(i int) bool { return c.set.shards[i].ref.ToTxNum >= h.FromTxNum })
		if i == len(c.set.shards) {
			return false, false, nil
		}
		cand := &c.set.shards[i]
		if cand.ref.FromTxNum > h.FromTxNum || cand.ref.ToTxNum < h.ToTxNum {
			return false, false, nil
		}
		shard, idx = cand, i
	}
	if shard.openErr != nil {
		if c.deferErrors {
			return false, true, nil
		}
		return false, true, shard.openErr
	}
	if shard.reader == nil {
		return false, false, nil
	}
	srcIdx, ok := shard.reader.coveredSourceIndex(pairID)
	if !ok {
		return false, false, nil
	}
	if c.deferErrors && c.boundErrIdx == idx+1 {
		return false, true, nil
	}
	if c.boundIdx != idx+1 {
		bound, mask, found, err := shard.lookupHash(ctx, c.keyHash)
		if err != nil {
			if c.deferErrors && contextError(ctx) == nil {
				c.boundErrIdx = idx + 1
				return false, true, nil
			}
			return false, true, err
		}
		c.bound, c.mask, c.found, c.boundIdx = bound, mask, found, idx+1
	}
	bit := uint64(1) << uint(srcIdx/storageRoutingBucketSources)
	if !c.found || fromTxNum > c.bound || h.FromTxNum > c.bound || (c.mask&bit) == 0 {
		return true, true, nil
	}
	return false, true, nil
}

type storageHistoryRoutingReader struct {
	file               *os.File
	metadata           *storageRoutingMetadata
	directories, pages []accountRoutingCachedPage
}

func (r *storageHistoryRoutingReader) coveredSourceIndex(id [32]byte) (uint16, bool) {
	if r == nil || r.metadata == nil {
		return 0, false
	}
	idx, ok := r.metadata.sourceIndex[id]
	return idx, ok
}

func openStorageHistoryRouting(ctx context.Context, dir string, ref SegmentRef) (reader *storageHistoryRoutingReader, err error) {
	if err = contextError(ctx); err != nil {
		return nil, err
	}
	if ref.Kind != SegmentStorageHistoryRouting || ref.normalizedDataset() != SegmentDatasetStateDomainChange || ref.Size < storageRoutingHeaderBytes || ref.Size > storageRoutingMaxFileBytes || ref.LookupRoot == "" {
		return nil, errStorageRoutingCorrupt
	}
	if err = validateSegmentRef(ref); err != nil {
		return nil, err
	}
	f, err := os.Open(filepath.Join(dir, ref.Path))
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			f.Close()
		}
	}()
	stat, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if stat.Size() != int64(ref.Size) {
		return nil, errStorageRoutingCorrupt
	}
	var header [storageRoutingHeaderBytes]byte
	r := contextReaderAt{ctx: ctx, r: f}
	if _, err = r.ReadAt(header[:], 0); err != nil {
		return nil, err
	}
	h, err := decodeStorageRoutingHeader(header[:], ref)
	if err != nil {
		return nil, err
	}
	raw := make([]byte, h.metadataBytes())
	if _, err = r.ReadAt(raw, 0); err != nil {
		return nil, err
	}
	digest := sha256.Sum256(raw)
	if fmt.Sprintf("sha256:%x", digest) != ref.LookupRoot {
		return nil, errStorageRoutingCorrupt
	}
	if err = contextError(ctx); err != nil {
		return nil, err
	}
	meta := getSharedStorageRoutingMetadata(digest)
	if meta == nil {
		meta, err = decodeStorageRoutingMetadata(raw, h)
		if err != nil {
			return nil, err
		}
		putSharedStorageRoutingMetadata(digest, meta, len(raw)+len(meta.sourceIndex)*128)
	}
	return &storageHistoryRoutingReader{file: f, metadata: meta}, nil
}

func decodeStorageRoutingHeader(raw []byte, ref SegmentRef) (h storageRoutingHeader, err error) {
	if len(raw) != storageRoutingHeaderBytes || !bytes.Equal(raw[:8], storageRoutingMagic[:]) || binary.BigEndian.Uint32(raw[8:12]) != 1 || !bytes.Equal(raw[56:64], make([]byte, 8)) {
		return h, errStorageRoutingCorrupt
	}
	h = storageRoutingHeader{
		sources:     binary.BigEndian.Uint32(raw[12:16]),
		rows:        binary.BigEndian.Uint64(raw[16:24]),
		pages:       binary.BigEndian.Uint64(raw[24:32]),
		directories: binary.BigEndian.Uint64(raw[32:40]),
		from:        binary.BigEndian.Uint64(raw[40:48]),
		to:          binary.BigEndian.Uint64(raw[48:56]),
	}
	if h.sources == 0 || h.sources > storageRoutingShardMaxSources || h.rows > storageRoutingMaxRows ||
		h.pages != ceilDiv(h.rows, storageRoutingPageRecords) ||
		h.directories != ceilDiv(h.pages, storageRoutingDirectoryEntries) ||
		h.metadataBytes() > storageRoutingMaxMetadataBytes ||
		h.fileBytes() > storageRoutingMaxFileBytes ||
		h.fileBytes() != ref.Size ||
		h.rows != ref.Rows || h.from != ref.FromTxNum || h.to != ref.ToTxNum || h.to < h.from {
		return h, errStorageRoutingCorrupt
	}
	return h, nil
}

func decodeStorageRoutingMetadata(raw []byte, h storageRoutingHeader) (*storageRoutingMetadata, error) {
	if uint64(len(raw)) != h.metadataBytes() {
		return nil, errStorageRoutingCorrupt
	}
	m := &storageRoutingMetadata{
		header:      h,
		raw:         raw,
		sources:     make([][32]byte, h.sources),
		sourceIndex: make(map[[32]byte]uint16, h.sources),
	}
	for i := uint32(0); i < h.sources; i++ {
		var id [32]byte
		copy(id[:], raw[storageRoutingHeaderBytes+int(i)*32:])
		if _, exists := m.sourceIndex[id]; exists {
			return nil, errStorageRoutingCorrupt
		}
		m.sources[i] = id
		m.sourceIndex[id] = uint16(i)
	}
	var previous []byte
	for i := uint64(0); i < h.directories; i++ {
		entry := m.rootEntry(i)
		if previous != nil && bytes.Compare(previous, entry[:storageRoutingKeyHashBytes]) >= 0 {
			return nil, errStorageRoutingCorrupt
		}
		previous = entry[:storageRoutingKeyHashBytes]
	}
	return m, nil
}

func (m *storageRoutingMetadata) rootEntry(i uint64) []byte {
	off := storageRoutingHeaderBytes + uint64(m.header.sources)*32 + i*storageRoutingDirectoryEntryBytes
	return m.raw[off : off+storageRoutingDirectoryEntryBytes]
}

func (r *storageHistoryRoutingReader) Close() error {
	if r == nil || r.file == nil {
		return nil
	}
	err := r.file.Close()
	r.file = nil
	r.pages = nil
	r.directories = nil
	return err
}

func validateStorageRoutingDirectoryPage(meta *storageRoutingMetadata, index uint64, page []byte) error {
	h := meta.header
	if index >= h.directories || len(page) != storageRoutingPageBytes {
		return errStorageRoutingCorrupt
	}
	expected := meta.rootEntry(index)
	sum := sha256.Sum256(page)
	if !bytes.Equal(sum[:], expected[storageRoutingKeyHashBytes:]) || !bytes.Equal(page[:storageRoutingKeyHashBytes], expected[:storageRoutingKeyHashBytes]) {
		return errStorageRoutingCorrupt
	}
	n := min(uint64(storageRoutingDirectoryEntries), h.pages-index*storageRoutingDirectoryEntries)
	var previous []byte
	for i := uint64(0); i < n; i++ {
		key := page[i*storageRoutingDirectoryEntryBytes : i*storageRoutingDirectoryEntryBytes+storageRoutingKeyHashBytes]
		if previous != nil && bytes.Compare(previous, key) >= 0 {
			return errStorageRoutingCorrupt
		}
		previous = key
	}
	if !allZeroRoutingBytes(page[n*storageRoutingDirectoryEntryBytes:]) || index+1 < h.directories && bytes.Compare(previous, meta.rootEntry(index + 1)[:storageRoutingKeyHashBytes]) >= 0 {
		return errStorageRoutingCorrupt
	}
	return nil
}

func validateStorageRoutingDataPage(meta *storageRoutingMetadata, dir []byte, index uint64, page []byte) error {
	h := meta.header
	if index >= h.pages || len(page) != storageRoutingPageBytes {
		return errStorageRoutingCorrupt
	}
	pos := (index % storageRoutingDirectoryEntries) * storageRoutingDirectoryEntryBytes
	entry := dir[pos : pos+storageRoutingDirectoryEntryBytes]
	sum := sha256.Sum256(page)
	if !bytes.Equal(sum[:], entry[storageRoutingKeyHashBytes:]) || !bytes.Equal(page[:storageRoutingKeyHashBytes], entry[:storageRoutingKeyHashBytes]) {
		return errStorageRoutingCorrupt
	}
	n := min(uint64(storageRoutingPageRecords), h.rows-index*storageRoutingPageRecords)
	validMask := storageRoutingValidBucketMask(h.sources)
	var previous []byte
	for i := uint64(0); i < n; i++ {
		record := page[i*storageRoutingRecordBytes : (i+1)*storageRoutingRecordBytes]
		if previous != nil && bytes.Compare(previous, record[:storageRoutingKeyHashBytes]) >= 0 {
			return errStorageRoutingCorrupt
		}
		bound := binary.BigEndian.Uint64(record[storageRoutingKeyHashBytes : storageRoutingKeyHashBytes+8])
		mask := binary.BigEndian.Uint64(record[storageRoutingKeyHashBytes+8 : storageRoutingRecordBytes])
		if bound > h.to || mask == 0 || (mask&^validMask) != 0 {
			return errStorageRoutingCorrupt
		}
		previous = record[:storageRoutingKeyHashBytes]
	}
	if !allZeroRoutingBytes(page[n*storageRoutingRecordBytes:]) {
		return errStorageRoutingCorrupt
	}
	if index+1 < h.pages {
		var next []byte
		if (index+1)%storageRoutingDirectoryEntries == 0 {
			next = meta.rootEntry((index + 1) / storageRoutingDirectoryEntries)[:storageRoutingKeyHashBytes]
		} else {
			next = dir[pos+storageRoutingDirectoryEntryBytes : pos+storageRoutingDirectoryEntryBytes+storageRoutingKeyHashBytes]
		}
		if bytes.Compare(previous, next) >= 0 {
			return errStorageRoutingCorrupt
		}
	}
	return nil
}

func storageRoutingValidBucketMask(sources uint32) uint64 {
	if sources == 0 {
		return 0
	}
	buckets := (uint64(sources) + storageRoutingBucketSources - 1) / storageRoutingBucketSources
	if buckets >= 64 {
		return ^uint64(0)
	}
	return (uint64(1) << buckets) - 1
}

func (r *storageHistoryRoutingReader) directory(ctx context.Context, index uint64) ([]byte, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	h := r.metadata.header
	if index >= h.directories {
		return nil, errStorageRoutingCorrupt
	}
	if page := findAccountRoutingPage(r.directories, index); page != nil {
		return page, nil
	}
	page := make([]byte, storageRoutingPageBytes)
	off := h.metadataBytes() + index*storageRoutingPageBytes
	if _, err := (contextReaderAt{ctx: ctx, r: r.file}).ReadAt(page, int64(off)); err != nil {
		return nil, err
	}
	if err := validateStorageRoutingDirectoryPage(r.metadata, index, page); err != nil {
		return nil, err
	}
	cacheAccountRoutingPage(&r.directories, index, page)
	return page, nil
}

func (r *storageHistoryRoutingReader) page(ctx context.Context, index uint64) ([]byte, error) {
	return r.pageWithDir(ctx, index, nil)
}

func (r *storageHistoryRoutingReader) pageWithDir(ctx context.Context, index uint64, dir []byte) ([]byte, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	h := r.metadata.header
	if index >= h.pages {
		return nil, errStorageRoutingCorrupt
	}
	if page := findAccountRoutingPage(r.pages, index); page != nil {
		return page, nil
	}
	if len(dir) != storageRoutingPageBytes {
		var err error
		dir, err = r.directory(ctx, index/storageRoutingDirectoryEntries)
		if err != nil {
			return nil, err
		}
	}
	page := make([]byte, storageRoutingPageBytes)
	off := h.metadataBytes() + h.directories*storageRoutingPageBytes + index*storageRoutingPageBytes
	if _, err := (contextReaderAt{ctx: ctx, r: r.file}).ReadAt(page, int64(off)); err != nil {
		return nil, err
	}
	if err := validateStorageRoutingDataPage(r.metadata, dir, index, page); err != nil {
		return nil, err
	}
	cacheAccountRoutingPage(&r.pages, index, page)
	return page, nil
}

func lookupStorageRoutingInMetaAndPages(
	ctx context.Context,
	meta *storageRoutingMetadata,
	getDir func(context.Context, uint64) ([]byte, error),
	getPage func(context.Context, uint64) ([]byte, error),
	keyHash [storageRoutingKeyHashBytes]byte,
) (uint64, uint64, bool, error) {
	return lookupStorageRoutingInMetaAndPagesWithDir(
		ctx,
		meta,
		getDir,
		func(ctx context.Context, index uint64, _ []byte) ([]byte, error) {
			return getPage(ctx, index)
		},
		keyHash,
	)
}

func lookupStorageRoutingInMetaAndPagesWithDir(
	ctx context.Context,
	meta *storageRoutingMetadata,
	getDir func(context.Context, uint64) ([]byte, error),
	getPageWithDir func(context.Context, uint64, []byte) ([]byte, error),
	keyHash [storageRoutingKeyHashBytes]byte,
) (uint64, uint64, bool, error) {
	if err := contextError(ctx); err != nil {
		return 0, 0, false, err
	}
	h := meta.header
	if h.rows == 0 {
		return 0, 0, false, nil
	}
	key := keyHash[:]
	pos := sort.Search(int(h.directories), func(i int) bool {
		return bytes.Compare(meta.rootEntry(uint64(i))[:storageRoutingKeyHashBytes], key) > 0
	})
	if pos == 0 {
		return 0, 0, false, nil
	}
	dirIndex := uint64(pos - 1)
	dir, err := getDir(ctx, dirIndex)
	if err != nil {
		return 0, 0, false, err
	}
	n := int(min(uint64(storageRoutingDirectoryEntries), h.pages-dirIndex*storageRoutingDirectoryEntries))
	pos = sort.Search(n, func(i int) bool {
		return bytes.Compare(dir[i*storageRoutingDirectoryEntryBytes:i*storageRoutingDirectoryEntryBytes+storageRoutingKeyHashBytes], key) > 0
	})
	if pos == 0 {
		return 0, 0, false, errStorageRoutingCorrupt
	}
	pageIndex := dirIndex*storageRoutingDirectoryEntries + uint64(pos-1)
	page, err := getPageWithDir(ctx, pageIndex, dir)
	if err != nil {
		return 0, 0, false, err
	}
	n = int(min(uint64(storageRoutingPageRecords), h.rows-pageIndex*storageRoutingPageRecords))
	pos = sort.Search(n, func(i int) bool {
		return bytes.Compare(page[i*storageRoutingRecordBytes:i*storageRoutingRecordBytes+storageRoutingKeyHashBytes], key) >= 0
	})
	if pos == n || !bytes.Equal(page[pos*storageRoutingRecordBytes:pos*storageRoutingRecordBytes+storageRoutingKeyHashBytes], key) {
		return 0, 0, false, nil
	}
	off := pos * storageRoutingRecordBytes
	bound := binary.BigEndian.Uint64(page[off+storageRoutingKeyHashBytes : off+storageRoutingKeyHashBytes+8])
	mask := binary.BigEndian.Uint64(page[off+storageRoutingKeyHashBytes+8 : off+storageRoutingRecordBytes])
	return bound, mask, true, nil
}

func (r *storageHistoryRoutingReader) lookup(ctx context.Context, keyHash [storageRoutingKeyHashBytes]byte) (uint64, uint64, bool, error) {
	return lookupStorageRoutingInMetaAndPagesWithDir(ctx, r.metadata, r.directory, r.pageWithDir, keyHash)
}

type storageRoutingIterator struct {
	reader *storageHistoryRoutingReader
	row    uint64
}

func (i *storageRoutingIterator) next(ctx context.Context) (key [storageRoutingKeyHashBytes]byte, bound, mask uint64, ok bool, err error) {
	if i.row >= i.reader.metadata.header.rows {
		return key, 0, 0, false, nil
	}
	page, err := i.reader.page(ctx, i.row/storageRoutingPageRecords)
	if err != nil {
		return key, 0, 0, false, err
	}
	off := (i.row % storageRoutingPageRecords) * storageRoutingRecordBytes
	copy(key[:], page[off:off+storageRoutingKeyHashBytes])
	bound = binary.BigEndian.Uint64(page[off+storageRoutingKeyHashBytes : off+storageRoutingKeyHashBytes+8])
	mask = binary.BigEndian.Uint64(page[off+storageRoutingKeyHashBytes+8 : off+storageRoutingRecordBytes])
	i.row++
	return key, bound, mask, true, nil
}

type storageRoutingPageWriter struct {
	data, directories     *bufio.Writer
	page, directory       [storageRoutingPageBytes]byte
	rows, pages, dirPages uint64
	dirEntries            int
	roots                 []byte
	previous              [storageRoutingKeyHashBytes]byte
	havePrevious          bool
	maxTx                 uint64
}

func (w *storageRoutingPageWriter) put(key [storageRoutingKeyHashBytes]byte, bound, mask uint64) error {
	if w.rows >= storageRoutingMaxRows || mask == 0 || (w.havePrevious && bytes.Compare(w.previous[:], key[:]) >= 0) {
		return errStorageRoutingCorrupt
	}
	pos := (w.rows % storageRoutingPageRecords) * storageRoutingRecordBytes
	copy(w.page[pos:pos+storageRoutingKeyHashBytes], key[:])
	binary.BigEndian.PutUint64(w.page[pos+storageRoutingKeyHashBytes:pos+storageRoutingKeyHashBytes+8], min(bound, w.maxTx))
	binary.BigEndian.PutUint64(w.page[pos+storageRoutingKeyHashBytes+8:pos+storageRoutingRecordBytes], mask)
	w.previous = key
	w.havePrevious = true
	w.rows++
	if w.rows%storageRoutingPageRecords == 0 {
		return w.flushPage()
	}
	return nil
}

func (w *storageRoutingPageWriter) flushPage() error {
	if _, err := w.data.Write(w.page[:]); err != nil {
		return err
	}
	sum := sha256.Sum256(w.page[:])
	off := w.dirEntries * storageRoutingDirectoryEntryBytes
	copy(w.directory[off:off+storageRoutingKeyHashBytes], w.page[:storageRoutingKeyHashBytes])
	copy(w.directory[off+storageRoutingKeyHashBytes:off+storageRoutingDirectoryEntryBytes], sum[:])
	w.dirEntries++
	w.pages++
	clear(w.page[:])
	if w.dirEntries == storageRoutingDirectoryEntries {
		return w.flushDirectory()
	}
	return nil
}

func (w *storageRoutingPageWriter) flushDirectory() error {
	if _, err := w.directories.Write(w.directory[:]); err != nil {
		return err
	}
	sum := sha256.Sum256(w.directory[:])
	w.roots = append(w.roots, w.directory[:storageRoutingKeyHashBytes]...)
	w.roots = append(w.roots, sum[:]...)
	w.dirPages++
	w.dirEntries = 0
	clear(w.directory[:])
	return nil
}

func (w *storageRoutingPageWriter) finish() error {
	if w.rows%storageRoutingPageRecords != 0 {
		if err := w.flushPage(); err != nil {
			return err
		}
	}
	if w.dirEntries > 0 {
		if err := w.flushDirectory(); err != nil {
			return err
		}
	}
	return errors.Join(w.data.Flush(), w.directories.Flush())
}

type storageRoutingMerge struct {
	ctx              context.Context
	old              *storageRoutingIterator
	oldKey           [storageRoutingKeyHashBytes]byte
	oldBound         uint64
	oldMask          uint64
	oldOK, oldLoaded bool
	pending          [storageRoutingKeyHashBytes]byte
	pendingBound     uint64
	pendingMask      uint64
	havePending      bool
	emit             func([storageRoutingKeyHashBytes]byte, uint64, uint64) error
}

func (m *storageRoutingMerge) advance() error {
	m.oldLoaded = true
	if m.old == nil {
		m.oldOK = false
		return nil
	}
	var err error
	m.oldKey, m.oldBound, m.oldMask, m.oldOK, err = m.old.next(m.ctx)
	return err
}

func (m *storageRoutingMerge) flush() error {
	if !m.havePending {
		return nil
	}
	if !m.oldLoaded {
		if err := m.advance(); err != nil {
			return err
		}
	}
	for m.oldOK && bytes.Compare(m.oldKey[:], m.pending[:]) < 0 {
		if err := m.emit(m.oldKey, m.oldBound, m.oldMask); err != nil {
			return err
		}
		if err := m.advance(); err != nil {
			return err
		}
	}
	bound := m.pendingBound
	mask := m.pendingMask
	if m.oldOK && m.oldKey == m.pending {
		bound = max(bound, m.oldBound)
		mask |= m.oldMask
		if err := m.advance(); err != nil {
			return err
		}
	}
	if err := m.emit(m.pending, bound, mask); err != nil {
		return err
	}
	m.havePending = false
	return nil
}

func (m *storageRoutingMerge) Put(key, value []byte) error {
	if len(key) != storageRoutingRecordBytes || len(value) != 0 {
		return errStorageRoutingCorrupt
	}
	var h [storageRoutingKeyHashBytes]byte
	copy(h[:], key[:storageRoutingKeyHashBytes])
	bound := binary.BigEndian.Uint64(key[storageRoutingKeyHashBytes : storageRoutingKeyHashBytes+8])
	mask := binary.BigEndian.Uint64(key[storageRoutingKeyHashBytes+8 : storageRoutingRecordBytes])
	if mask == 0 {
		return errStorageRoutingCorrupt
	}
	if m.havePending && h != m.pending {
		if bytes.Compare(m.pending[:], h[:]) >= 0 {
			return errStorageRoutingCorrupt
		}
		if err := m.flush(); err != nil {
			return err
		}
	}
	if !m.havePending {
		m.pending = h
		m.pendingBound = bound
		m.pendingMask = mask
		m.havePending = true
	} else {
		m.pendingBound = max(m.pendingBound, bound)
		m.pendingMask |= mask
	}
	return nil
}

func (*storageRoutingMerge) Delete([]byte) error { return errStorageRoutingCorrupt }

func (m *storageRoutingMerge) finish() error {
	if err := m.flush(); err != nil {
		return err
	}
	if !m.oldLoaded {
		if err := m.advance(); err != nil {
			return err
		}
	}
	for m.oldOK {
		if err := m.emit(m.oldKey, m.oldBound, m.oldMask); err != nil {
			return err
		}
		if err := m.advance(); err != nil {
			return err
		}
	}
	return contextError(m.ctx)
}

type storageRoutingShardPolicy struct {
	maxSources  int
	targetRows  uint64
	targetBytes uint64
}

func defaultStorageRoutingShardPolicy() storageRoutingShardPolicy {
	return storageRoutingShardPolicy{
		maxSources:  storageRoutingShardMaxSources,
		targetRows:  storageRoutingShardTargetRows,
		targetBytes: storageRoutingShardTargetBytes,
	}
}

func storageRoutingShardSealed(ref SegmentRef, coveredCount int, policy storageRoutingShardPolicy) bool {
	if policy.maxSources > 0 && coveredCount >= policy.maxSources {
		return true
	}
	if policy.targetRows > 0 && ref.Rows >= policy.targetRows {
		return true
	}
	if policy.targetBytes > 0 && ref.Size >= policy.targetBytes {
		return true
	}
	return false
}

// BuildStorageHistoryRoutingContext builds a self-contained slot-level
// storage-history-routing shard covering either the frontier tail, a newest-first
// backfill gap chunk, or a refreshed interior shard after compaction.
func BuildStorageHistoryRoutingContext(ctx context.Context, dir string, manifest *Manifest, maxNew int) (ref SegmentRef, built bool, err error) {
	if err = contextError(ctx); err != nil {
		return ref, false, err
	}
	if manifest == nil || maxNew < 1 {
		return ref, false, nil
	}
	return buildStorageHistoryRoutingWithPolicy(
		ctx,
		dir,
		manifest,
		min(maxNew, storageRoutingIdleMaxNewSources),
		storageRoutingIdleDictionaryKeys,
		defaultStorageRoutingShardPolicy(),
		true,
	)
}

// selectStorageRoutingSuffixStart walks backward from the right edge of
// gapSources to find the earliest index whose suffix fits within maxAdd
// sources and dictBudget dictionary keys (always admitting at least one
// admissible source). This ensures the built shard's ToTxNum cleanly touches
// the right edge of the gap without creating a new hole on the right.
func selectStorageRoutingSuffixStart(
	ctx context.Context,
	dir string,
	gapSources []accountRoutingHistorySource,
	maxAdd int,
	dictBudget uint64,
) (int, bool, error) {
	if len(gapSources) == 0 || maxAdd < 1 {
		return 0, false, nil
	}
	remaining := dictBudget
	admitted := 0
	start := len(gapSources)
	for i := len(gapSources) - 1; i >= 0 && admitted < maxAdd; i-- {
		if err := contextError(ctx); err != nil {
			return 0, false, err
		}
		cost, e := accountRoutingDictionaryCost(dir, gapSources[i].accessor)
		if errors.Is(e, errSystemHistoryRoutingBudget) {
			continue
		}
		if e != nil {
			return 0, false, e
		}
		if cost > remaining {
			if admitted > 0 {
				break
			}
			// Always admit at least one oversized coarse source so Stage-2
			// merged coarse segments never deadlock storage routing.
			if cost > storageRoutingIdleDictionaryKeys*4 {
				continue
			}
			admitted = 1
			start = i
			break
		}
		remaining -= cost
		admitted++
		start = i
	}
	if admitted == 0 {
		return 0, false, nil
	}
	return start, true, nil
}

func buildStorageHistoryRoutingWithPolicy(
	ctx context.Context,
	dir string,
	manifest *Manifest,
	maxNew int,
	dictBudget uint64,
	policy storageRoutingShardPolicy,
	allowSealedRewrite bool,
) (ref SegmentRef, built bool, err error) {
	if err = contextError(ctx); err != nil {
		return ref, false, err
	}
	if manifest == nil || maxNew < 1 {
		return ref, false, nil
	}
	if policy.maxSources <= 0 || policy.maxSources > storageRoutingShardMaxSources {
		policy.maxSources = storageRoutingShardMaxSources
	}
	manifest = manifestLookupView(manifest)
	sources, err := collectAccountRoutingSources(ctx, manifest)
	if err != nil || len(sources) == 0 {
		return ref, false, err
	}
	shards := storageRoutingShards(manifest)
	idle := allowSealedRewrite
	workers := 1
	if idle {
		workers = storageRoutingIdleWorkers
	}

	// Priority 1 (bootstrap): when no shards exist yet, build the rightmost
	// admissible suffix touching the live frontier tip cleanly.
	if len(shards) == 0 {
		maxAdd := min(maxNew, policy.maxSources)
		chunkStart, ok, err := selectStorageRoutingSuffixStart(ctx, dir, sources, maxAdd, dictBudget)
		if err != nil || !ok {
			return ref, false, err
		}
		return buildStorageHistoryRoutingShard(ctx, dir, sources, sources[chunkStart].history.FromTxNum, ^uint64(0), maxAdd, nil, dictBudget, workers)
	}

	// Collect actual Priority 2 gaps (only intervals containing >= 1 uncovered
	// source) so empty boundary intervals (e.g. [0,0] before tx=1) never trigger
	// false gap hysteresis.
	type shardGap struct {
		leftIdx int // index of left neighbor shard, or -1 if gap precedes shards[0]
		gapMin  uint64
		gapMax  uint64
		sources []accountRoutingHistorySource
	}
	var gaps []shardGap
	var prevEnd uint64
	for idx, shard := range shards {
		if shard.FromTxNum > 0 {
			gapMin := prevEnd
			leftIdx := -1
			if idx > 0 {
				gapMin = prevEnd + 1
				leftIdx = idx - 1
			}
			gapMax := shard.FromTxNum - 1
			if gapMin <= gapMax {
				first := sort.Search(len(sources), func(i int) bool { return sources[i].history.FromTxNum >= gapMin })
				var gapSources []accountRoutingHistorySource
				for i := first; i < len(sources); i++ {
					s := sources[i]
					if s.history.FromTxNum > gapMax {
						break
					}
					if s.history.ToTxNum <= gapMax {
						gapSources = append(gapSources, s)
					}
				}
				if len(gapSources) > 0 {
					gaps = append(gaps, shardGap{leftIdx: leftIdx, gapMin: gapMin, gapMax: gapMax, sources: gapSources})
				}
			}
		}
		prevEnd = shard.ToTxNum
	}

	lastShard := shards[len(shards)-1]
	tailStart := sort.Search(len(sources), func(i int) bool { return sources[i].history.FromTxNum > lastShard.ToTxNum })
	tailUncovered := len(sources) - tailStart

	tryPriority1 := func() (SegmentRef, bool, error) {
		if tailUncovered == 0 {
			return SegmentRef{}, false, nil
		}
		lastOld, err := openStorageHistoryRouting(ctx, dir, lastShard)
		if err != nil {
			return SegmentRef{}, false, err
		}
		sealed := storageRoutingShardSealed(lastShard, len(lastOld.metadata.sources), policy)
		if !sealed {
			room := policy.maxSources - len(lastOld.metadata.sources)
			if room <= 0 {
				sealed = true
				_ = lastOld.Close()
			} else {
				ref, built, err := buildStorageHistoryRoutingShard(ctx, dir, sources, lastShard.FromTxNum, ^uint64(0), min(maxNew, room), lastOld, dictBudget, workers)
				_ = lastOld.Close()
				if err != nil || built {
					return ref, built, err
				}
			}
		} else {
			_ = lastOld.Close()
		}
		if sealed && lastShard.ToTxNum < ^uint64(0) {
			ref, built, err := buildStorageHistoryRoutingShard(ctx, dir, sources, lastShard.ToTxNum+1, ^uint64(0), min(maxNew, policy.maxSources), nil, dictBudget, workers)
			if err != nil || built {
				return ref, built, err
			}
		}
		return SegmentRef{}, false, nil
	}

	// Priority 1 (live tail): when idle and Priority 2 gaps exist, require at
	// least storageRoutingGapPreemptMinTailSources uncovered tip segments before
	// preempting Priority 2 so periodic single tip segments cannot starve gap
	// closure indefinitely. When no Priority 2 gaps exist, update immediately.
	deferTailForGaps := idle && len(gaps) > 0 && tailUncovered > 0 && tailUncovered < storageRoutingGapPreemptMinTailSources
	if tailUncovered > 0 && !deferTailForGaps {
		ref, built, err := tryPriority1()
		if err != nil || built {
			return ref, built, err
		}
	}

	// Priority 2: fill gaps newest-to-oldest so recent deep history reaches
	// slot-level coverage first without ever creating a new hole on the right.
	for g := len(gaps) - 1; g >= 0; g-- {
		gap := gaps[g]
		gapSources := gap.sources
		if len(gapSources) == 0 {
			continue
		}
		// If the left neighbor shard is unsealed and sits immediately before
		// this gap's first source, extend it rightward append-only.
		if gap.leftIdx >= 0 {
			leftShard := shards[gap.leftIdx]
			leftOld, err := openStorageHistoryRouting(ctx, dir, leftShard)
			if err != nil {
				return ref, false, err
			}
			sealed := storageRoutingShardSealed(leftShard, len(leftOld.metadata.sources), policy)
			if !sealed {
				room := policy.maxSources - len(leftOld.metadata.sources)
				if room > 0 {
					ref, built, err := buildStorageHistoryRoutingShard(ctx, dir, sources, leftShard.FromTxNum, gap.gapMax, min(maxNew, room), leftOld, dictBudget, workers)
					_ = leftOld.Close()
					if err != nil || built {
						return ref, built, err
					}
				} else {
					_ = leftOld.Close()
				}
			} else {
				_ = leftOld.Close()
			}
		}
		// Otherwise compute the exact admissible suffix of gapSources from the
		// right edge so the built shard's ToTxNum touches gap.gapMax cleanly
		// with zero newly created holes on the right.
		maxAdd := min(maxNew, policy.maxSources)
		chunkStart, ok, err := selectStorageRoutingSuffixStart(ctx, dir, gapSources, maxAdd, dictBudget)
		if err != nil {
			return ref, false, err
		}
		if !ok {
			continue
		}
		ref, built, err := buildStorageHistoryRoutingShard(ctx, dir, sources, gapSources[chunkStart].history.FromTxNum, gap.gapMax, maxAdd, nil, dictBudget, workers)
		if err != nil || built {
			return ref, built, err
		}
	}

	// If Priority 1 was deferred for gaps that could not make progress (e.g.
	// all gap sources exceeded hard limits), still update the tip.
	if deferTailForGaps {
		ref, built, err := tryPriority1()
		if err != nil || built {
			return ref, built, err
		}
	}

	// Priority 3: refresh uncovered (e.g. newly compacted) sources inside an
	// existing shard, newest first, trying smaller unsealed shards before sealed.
	for _, rewriteSealed := range []bool{false, true} {
		if rewriteSealed && !allowSealedRewrite {
			break
		}
		for idx := len(shards) - 1; idx >= 0; idx-- {
			shard := shards[idx]
			old, err := openStorageHistoryRouting(ctx, dir, shard)
			if err != nil {
				return ref, false, err
			}
			sealed := storageRoutingShardSealed(shard, len(old.metadata.sources), policy)
			if sealed != rewriteSealed {
				_ = old.Close()
				continue
			}
			hasUncovered := false
			for _, s := range sources {
				if s.history.FromTxNum < shard.FromTxNum || s.history.ToTxNum > shard.ToTxNum {
					continue
				}
				if _, ok := old.metadata.sourceIndex[s.pairID]; !ok {
					hasUncovered = true
					break
				}
			}
			if !hasUncovered {
				_ = old.Close()
				continue
			}
			rebuildBudget := dictBudget
			if allowSealedRewrite && dictBudget >= storageRoutingIdleDictionaryKeys {
				rebuildBudget = ^uint64(0)
			}
			ref, built, err := buildStorageHistoryRoutingShard(ctx, dir, sources, shard.FromTxNum, shard.ToTxNum, min(maxNew, policy.maxSources), old, rebuildBudget, workers)
			_ = old.Close()
			if err != nil || built {
				return ref, built, err
			}
		}
	}
	return ref, false, nil
}

type storageRoutingDedupValue struct {
	bound uint64
	mask  uint64
}

func buildStorageHistoryRoutingShard(
	ctx context.Context,
	dir string,
	sources []accountRoutingHistorySource,
	windowMin, windowMax uint64,
	maxNew int,
	old *storageHistoryRoutingReader,
	dictBudget uint64,
	workers int,
) (ref SegmentRef, built bool, err error) {
	if err := contextError(ctx); err != nil {
		return ref, false, err
	}
	if maxNew < 1 {
		return ref, false, nil
	}
	var windowSources []accountRoutingHistorySource
	for _, s := range sources {
		if s.history.FromTxNum >= windowMin && s.history.ToTxNum <= windowMax {
			windowSources = append(windowSources, s)
		}
	}
	if len(windowSources) == 0 {
		return ref, false, nil
	}

	// Append-only stream merge is valid iff every source recorded in old is still
	// active in this window (so existing source indices 0..oldN-1 and their
	// bucketMask bits remain strictly invariant). If compaction replaced any old
	// source inside this shard, rebuild cleanly from the active window sources.
	appendOnly := false
	if old != nil && len(old.metadata.sources) < storageRoutingShardMaxSources {
		activeInWindow := make(map[[32]byte]struct{}, len(windowSources))
		for _, s := range windowSources {
			activeInWindow[s.pairID] = struct{}{}
		}
		allSurvive := true
		for _, oldID := range old.metadata.sources {
			if _, ok := activeInWindow[oldID]; !ok {
				allSurvive = false
				break
			}
		}
		appendOnly = allSurvive
	}
	// When rebuilding an existing shard from scratch after compaction, do not
	// replace it with a truncated prefix if maxNew cannot cover the shard.
	if old != nil && !appendOnly {
		targetSources := min(len(windowSources), storageRoutingShardMaxSources)
		if maxNew < targetSources {
			return ref, false, nil
		}
	}

	collector, err := etl.NewCollector(etl.Options{TempDir: filepath.Join(dir, "etl"), BufferLimit: storageRoutingETLBufferLimit})
	if err != nil {
		return ref, false, err
	}
	defer collector.Close()

	// Bounded per-batch in-memory dedup map merges hot repeated storage slots
	// via max(bound) and bitwise OR of bucketMask before flushing to ETL.
	var dedupMu sync.Mutex
	dedupFlushLimit := storageRoutingDedupFlushLimit
	if dedupFlushLimit < 1 {
		dedupFlushLimit = storageRoutingDedupFlushEntries
	}
	dedup := make(map[[storageRoutingKeyHashBytes]byte]storageRoutingDedupValue)
	flushDedupLocked := func() error {
		for kh, v := range dedup {
			if err := collector.PutEncoded(storageRoutingRecordBytes, 0, func(out, _ []byte) {
				copy(out[:storageRoutingKeyHashBytes], kh[:])
				binary.BigEndian.PutUint64(out[storageRoutingKeyHashBytes:storageRoutingKeyHashBytes+8], v.bound)
				binary.BigEndian.PutUint64(out[storageRoutingKeyHashBytes+8:storageRoutingRecordBytes], v.mask)
			}); err != nil {
				return err
			}
		}
		clear(dedup)
		return nil
	}
	mergeBatch := func(batch [][storageRoutingKeyHashBytes]byte, toTx, bit uint64) error {
		if len(batch) == 0 {
			return nil
		}
		dedupMu.Lock()
		defer dedupMu.Unlock()
		for _, kh := range batch {
			v := dedup[kh]
			if toTx > v.bound {
				v.bound = toTx
			}
			v.mask |= bit
			dedup[kh] = v
		}
		if len(dedup) >= dedupFlushLimit {
			return flushDedupLocked()
		}
		return nil
	}
	scanOneSource := func(scanCtx context.Context, s accountRoutingHistorySource, bit uint64) error {
		hasher := sha256.New()
		batch := make([][storageRoutingKeyHashBytes]byte, 0, storageRoutingWorkerBatchKeys)
		err := iterateHistoryRoutingSourceKeysForRanges(scanCtx, dir, s, storageHistoryRoutingKeyRanges, func(key []byte) error {
			if !storageRoutingKey(key) {
				return nil
			}
			batch = append(batch, storageHistoryRoutingKeyHashWith(hasher, key))
			if len(batch) >= storageRoutingWorkerBatchKeys {
				if err := mergeBatch(batch, s.history.ToTxNum, bit); err != nil {
					return err
				}
				batch = batch[:0]
			}
			return nil
		})
		if err != nil {
			return err
		}
		return mergeBatch(batch, s.history.ToTxNum, bit)
	}

	var ids [][32]byte
	var mergeOld *storageHistoryRoutingReader
	from, to := ^uint64(0), uint64(0)
	if appendOnly {
		ids = append([][32]byte(nil), old.metadata.sources...)
		mergeOld = old
		from = old.metadata.header.from
		to = old.metadata.header.to
	}

	remainingBudget := dictBudget
	added := 0
	if workers <= 1 {
		budgetTruncated := false
		for _, s := range windowSources {
			if err := contextError(ctx); err != nil {
				return ref, false, err
			}
			history, accessor, id := s.history, s.accessor, s.pairID
			if appendOnly {
				if _, covered := old.metadata.sourceIndex[id]; covered {
					from = min(from, history.FromTxNum)
					to = max(to, history.ToTxNum)
					continue
				}
			}
			if added >= maxNew || len(ids) >= storageRoutingShardMaxSources {
				break
			}
			cost, e := accountRoutingDictionaryCost(dir, accessor)
			if errors.Is(e, errSystemHistoryRoutingBudget) {
				continue
			}
			if e != nil {
				return ref, false, e
			}
			if cost > remainingBudget {
				if added > 0 {
					budgetTruncated = true
					break
				}
				// Always admit at least one oversized coarse source when fresh/tailing
				// so Stage-2 merged coarse segments never deadlock storage routing.
				if cost > storageRoutingIdleDictionaryKeys*4 {
					budgetTruncated = true
					continue
				}
				remainingBudget = cost
			}
			srcIdx := len(ids)
			bit := uint64(1) << uint(srcIdx/storageRoutingBucketSources)
			e = scanOneSource(ctx, s, bit)
			if errors.Is(e, errSystemHistoryRoutingBudget) {
				continue
			}
			if e != nil {
				return ref, false, e
			}
			if cost <= remainingBudget {
				remainingBudget -= cost
			} else {
				remainingBudget = 0
			}
			ids = append(ids, id)
			from = min(from, history.FromTxNum)
			to = max(to, history.ToTxNum)
			added++
		}
		if old != nil && !appendOnly && budgetTruncated {
			return ref, false, nil
		}
	} else {
		type storageScanItem struct {
			source accountRoutingHistorySource
			bit    uint64
		}
		var toScan []storageScanItem
		baseLen := len(ids)
		budgetTruncated := false
		for _, s := range windowSources {
			if err := contextError(ctx); err != nil {
				return ref, false, err
			}
			history, accessor, id := s.history, s.accessor, s.pairID
			if appendOnly {
				if _, covered := old.metadata.sourceIndex[id]; covered {
					from = min(from, history.FromTxNum)
					to = max(to, history.ToTxNum)
					continue
				}
			}
			if len(toScan) >= maxNew || baseLen+len(toScan) >= storageRoutingShardMaxSources {
				break
			}
			cost, e := accountRoutingDictionaryCost(dir, accessor)
			if errors.Is(e, errSystemHistoryRoutingBudget) {
				continue
			}
			if e != nil {
				return ref, false, e
			}
			if cost > remainingBudget {
				if len(toScan) > 0 {
					budgetTruncated = true
					break
				}
				if cost > storageRoutingIdleDictionaryKeys*4 {
					budgetTruncated = true
					continue
				}
				remainingBudget = cost
			}
			if cost <= remainingBudget {
				remainingBudget -= cost
			} else {
				remainingBudget = 0
			}
			srcIdx := baseLen + len(toScan)
			bit := uint64(1) << uint(srcIdx/storageRoutingBucketSources)
			toScan = append(toScan, storageScanItem{source: s, bit: bit})
		}
		if old != nil && !appendOnly && budgetTruncated {
			return ref, false, nil
		}
		if len(toScan) == 0 {
			return ref, false, nil
		}
		if len(toScan) == 1 {
			e := scanOneSource(ctx, toScan[0].source, toScan[0].bit)
			if errors.Is(e, errSystemHistoryRoutingBudget) {
				return ref, false, nil
			}
			if e != nil {
				return ref, false, e
			}
		} else {
			scanCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			nWorkers := min(workers, len(toScan))
			var nextIdx atomic.Int64
			var budgetSkipped atomic.Bool
			var errMu sync.Mutex
			var firstErr error
			recordErr := func(e error) {
				errMu.Lock()
				if firstErr == nil {
					firstErr = e
				}
				errMu.Unlock()
				cancel()
			}
			var wg sync.WaitGroup
			wg.Add(nWorkers)
			for w := 0; w < nWorkers; w++ {
				go func() {
					defer wg.Done()
					for {
						if err := contextError(scanCtx); err != nil {
							return
						}
						idx := int(nextIdx.Add(1) - 1)
						if idx >= len(toScan) {
							return
						}
						item := toScan[idx]
						e := scanOneSource(scanCtx, item.source, item.bit)
						if errors.Is(e, errSystemHistoryRoutingBudget) {
							// Dropping a pre-admitted source would shift later
							// srcIdx positions and bucketMask bits. Abort this
							// parallel pass and fall back to exact sequential
							// assignment so bucket masks stay 100% exact.
							budgetSkipped.Store(true)
							cancel()
							return
						}
						if e != nil {
							recordErr(e)
							return
						}
					}
				}()
			}
			wg.Wait()
			if firstErr != nil {
				return ref, false, firstErr
			}
			if budgetSkipped.Load() {
				_ = collector.Close()
				return buildStorageHistoryRoutingShard(ctx, dir, sources, windowMin, windowMax, maxNew, old, dictBudget, 1)
			}
			if err := contextError(ctx); err != nil {
				return ref, false, err
			}
		}
		for _, item := range toScan {
			ids = append(ids, item.source.pairID)
			from = min(from, item.source.history.FromTxNum)
			to = max(to, item.source.history.ToTxNum)
			added++
		}
	}
	if added == 0 {
		return ref, false, nil
	}
	if err = flushDedupLocked(); err != nil {
		return ref, false, err
	}
	dedup = nil

	if err = os.MkdirAll(filepath.Join(dir, "history"), 0755); err != nil {
		return ref, false, err
	}
	data, err := os.CreateTemp(filepath.Join(dir, "history"), ".storage-routing-data-*.tmp")
	if err != nil {
		return ref, false, err
	}
	defer func() { data.Close(); os.Remove(data.Name()) }()
	directory, err := os.CreateTemp(filepath.Join(dir, "history"), ".storage-routing-directory-*.tmp")
	if err != nil {
		return ref, false, err
	}
	defer func() { directory.Close(); os.Remove(directory.Name()) }()

	w := &storageRoutingPageWriter{
		data:        bufio.NewWriterSize(data, 1<<20),
		directories: bufio.NewWriterSize(directory, 64<<10),
		maxTx:       to,
	}
	merge := &storageRoutingMerge{ctx: ctx, emit: w.put}
	if mergeOld != nil {
		merge.old = &storageRoutingIterator{reader: mergeOld}
	}
	if _, err = loadHistoryETLContext(ctx, collector, merge); err != nil {
		return ref, false, err
	}
	if err = merge.finish(); err != nil {
		return ref, false, err
	}
	if err = w.finish(); err != nil {
		return ref, false, err
	}
	h := storageRoutingHeader{
		sources:     uint32(len(ids)),
		rows:        w.rows,
		pages:       w.pages,
		directories: w.dirPages,
		from:        from,
		to:          to,
	}
	if h.metadataBytes() > storageRoutingMaxMetadataBytes || h.fileBytes() > storageRoutingMaxFileBytes {
		return ref, false, nil
	}
	metadata := make([]byte, storageRoutingHeaderBytes)
	copy(metadata, storageRoutingMagic[:])
	binary.BigEndian.PutUint32(metadata[8:], 1)
	binary.BigEndian.PutUint32(metadata[12:], h.sources)
	binary.BigEndian.PutUint64(metadata[16:], h.rows)
	binary.BigEndian.PutUint64(metadata[24:], h.pages)
	binary.BigEndian.PutUint64(metadata[32:], h.directories)
	binary.BigEndian.PutUint64(metadata[40:], h.from)
	binary.BigEndian.PutUint64(metadata[48:], h.to)
	for _, id := range ids {
		metadata = append(metadata, id[:]...)
	}
	metadata = append(metadata, w.roots...)
	root := sha256.Sum256(metadata)
	ref = SegmentRef{
		Dataset:    SegmentDatasetStateDomainChange,
		Kind:       SegmentStorageHistoryRouting,
		Rows:       h.rows,
		FromTxNum:  from,
		ToTxNum:    to,
		Size:       h.fileBytes(),
		LookupRoot: fmt.Sprintf("sha256:%x", root),
	}
	if _, err = decodeStorageRoutingHeader(metadata[:storageRoutingHeaderBytes], ref); err != nil {
		return SegmentRef{}, false, err
	}
	if _, err = decodeStorageRoutingMetadata(metadata, h); err != nil {
		return SegmentRef{}, false, err
	}

	output, err := os.CreateTemp(filepath.Join(dir, "history"), ".storage-routing-output-*.tmp")
	if err != nil {
		return ref, false, err
	}
	name := output.Name()
	defer func() { output.Close(); os.Remove(name) }()
	hash := sha256.New()
	dst := contextWriter{ctx: ctx, w: io.MultiWriter(output, hash)}
	if _, err = dst.Write(metadata); err != nil {
		return ref, false, err
	}
	for _, input := range []*os.File{directory, data} {
		if _, err = input.Seek(0, io.SeekStart); err != nil {
			return ref, false, err
		}
		if _, err = copyHistoryRoutingPooled(dst, contextReader{ctx: ctx, r: input}); err != nil {
			return ref, false, err
		}
	}
	if err = output.Sync(); err != nil {
		return ref, false, err
	}
	if err = output.Close(); err != nil {
		return ref, false, err
	}
	if err = contextError(ctx); err != nil {
		return ref, false, err
	}
	ref.Checksum = fmt.Sprintf("sha256:%x", hash.Sum(nil))
	ref.Path = fmt.Sprintf("history/storage-routing-%d-%d-%x.route", from, to, hash.Sum(nil))
	if err = os.Rename(name, filepath.Join(dir, ref.Path)); err != nil {
		return ref, false, err
	}
	if err = syncSnapshotDir(filepath.Join(dir, "history")); err != nil {
		return ref, false, err
	}
	return ref, true, nil
}

func CheckStorageHistoryRouting(dir string, ref SegmentRef) error {
	manifest, err := loadProductionManifestReadOnly(dir)
	if err != nil {
		return err
	}
	return checkStorageHistoryRoutingContext(context.Background(), dir, manifest, ref)
}

func checkStorageHistoryRoutingContext(ctx context.Context, dir string, manifest *Manifest, ref SegmentRef) error {
	r, err := openStorageHistoryRouting(ctx, dir, ref)
	if err != nil {
		return err
	}
	defer r.Close()
	if _, err := r.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	hash := sha256.New()
	if _, err := copyHistoryRoutingPooled(hash, contextReader{ctx: ctx, r: r.file}); err != nil {
		return err
	}
	if fmt.Sprintf("sha256:%x", hash.Sum(nil)) != ref.Checksum {
		return errStorageRoutingCorrupt
	}
	collector, err := etl.NewCollector(etl.Options{TempDir: filepath.Join(dir, "etl"), BufferLimit: 32 << 20})
	if err != nil {
		return err
	}
	defer collector.Close()
	manifest = manifestLookupView(manifest)
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	checkHistory := func(history SegmentRef) error {
		accessor, ok := cfg.HistoryAccessorRef(manifest, history)
		if !ok {
			return nil
		}
		srcIdx, covered := r.metadata.sourceIndex[systemHistoryRoutingPairID(history, accessor)]
		if !covered {
			return nil
		}
		if history.FromTxNum < ref.FromTxNum || history.ToTxNum > ref.ToTxNum {
			return errStorageRoutingCorrupt
		}
		bit := uint64(1) << uint(srcIdx/storageRoutingBucketSources)
		return iterateHistoryRoutingSourceKeys(ctx, dir, history, accessor, func(key []byte) error {
			if !storageRoutingKey(key) {
				return nil
			}
			h := storageHistoryRoutingKeyHash(key)
			return collector.PutEncoded(storageRoutingRecordBytes, 0, func(out, _ []byte) {
				copy(out[:storageRoutingKeyHashBytes], h[:])
				binary.BigEndian.PutUint64(out[storageRoutingKeyHashBytes:storageRoutingKeyHashBytes+8], history.ToTxNum)
				binary.BigEndian.PutUint64(out[storageRoutingKeyHashBytes+8:storageRoutingRecordBytes], bit)
			})
		})
	}
	if t := manifestHistorySources(manifest); t != nil {
		for _, s := range t.sources {
			if err := checkHistory(manifest.Segments[s.row]); err != nil {
				return err
			}
		}
	} else {
		for _, history := range manifest.Segments {
			if history.Kind != SegmentHistory || history.normalizedDataset() != SegmentDatasetStateDomainChange {
				continue
			}
			if err := checkHistory(history); err != nil {
				return err
			}
		}
	}
	it := &storageRoutingIterator{reader: r}
	var current [storageRoutingKeyHashBytes]byte
	var bound, mask uint64
	var present bool
	advance := func() error {
		var e error
		current, bound, mask, present, e = it.next(ctx)
		return e
	}
	if err := advance(); err != nil {
		return err
	}
	checker := &storageRoutingMerge{ctx: ctx, emit: func(key [storageRoutingKeyHashBytes]byte, wantBound, wantMask uint64) error {
		for present && bytes.Compare(current[:], key[:]) < 0 {
			if err := advance(); err != nil {
				return err
			}
		}
		if !present || current != key || bound < wantBound || (mask&wantMask) != wantMask {
			return errStorageRoutingCorrupt
		}
		return nil
	}}
	if _, err := loadHistoryETLContext(ctx, collector, checker); err != nil {
		return err
	}
	if err := checker.finish(); err != nil {
		return err
	}
	for present {
		if err := advance(); err != nil {
			return err
		}
	}
	return contextError(ctx)
}

func refreshStorageHistoryRoutingContext(ctx context.Context, dir string, busy bool) (bool, error) {
	if !historyReadLeaseGate.TryRLock() {
		return false, nil
	}
	defer historyReadLeaseGate.RUnlock()
	manifest, err := loadProductionManifestReadOnly(dir)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	manifest = manifestLookupView(manifest)
	shards := storageRoutingShards(manifest)
	// Avoid bootstrapping brand-new storage-slot shards during busy historical
	// sync catch-up; once idle (or after initial shards exist) backfill and tail
	// updates run under the normal heavy-routing fair-share budget.
	if busy && len(shards) == 0 {
		return false, nil
	}
	coveredSets := make([]map[[32]byte]uint16, len(shards))
	for i, shard := range shards {
		r, err := openStorageHistoryRouting(ctx, dir, shard)
		if err != nil {
			return false, err
		}
		coveredSets[i] = r.metadata.sourceIndex
		_ = r.Close()
	}

	count, uncovered := 0, 0
	if t := manifestHistorySources(manifest); t != nil {
		for _, s := range t.sources {
			count++
			if !s.paired {
				continue
			}
			if len(shards) == 0 {
				uncovered++
				continue
			}
			history := manifest.Segments[s.row]
			idx := sort.Search(len(shards), func(i int) bool { return shards[i].ToTxNum >= history.FromTxNum })
			if idx == len(shards) || shards[idx].FromTxNum > history.FromTxNum || shards[idx].ToTxNum < history.ToTxNum {
				uncovered++
				continue
			}
			if _, ok := coveredSets[idx][s.id]; !ok {
				uncovered++
			}
		}
	} else {
		cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
		for _, history := range manifest.Segments {
			if history.Kind != SegmentHistory || history.normalizedDataset() != SegmentDatasetStateDomainChange {
				continue
			}
			count++
			accessor, ok := cfg.HistoryAccessorRef(manifest, history)
			if !ok {
				continue
			}
			if len(shards) == 0 {
				uncovered++
				continue
			}
			idx := sort.Search(len(shards), func(i int) bool { return shards[i].ToTxNum >= history.FromTxNum })
			if idx == len(shards) || shards[idx].FromTxNum > history.FromTxNum || shards[idx].ToTxNum < history.ToTxNum {
				uncovered++
				continue
			}
			id := systemHistoryRoutingPairID(history, accessor)
			if _, ok := coveredSets[idx][id]; !ok {
				uncovered++
			}
		}
	}
	if count < systemHistoryRoutingMaxNewSources && len(shards) == 0 || uncovered == 0 || busy && uncovered < systemHistoryRoutingMaxNewSources {
		return false, nil
	}
	maxNew := storageRoutingIdleMaxNewSources
	dictBudget := storageRoutingIdleDictionaryKeys
	if busy {
		maxNew = storageRoutingBusyMaxNewSources
		dictBudget = storageRoutingBusyDictionaryKeys
	}
	ref, built, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, manifest, maxNew, dictBudget, defaultStorageRoutingShardPolicy(), !busy)
	if err != nil || !built {
		return false, err
	}
	if err := contextError(ctx); err != nil {
		removeUnreferencedBuiltRoutingFile(dir, manifest, ref)
		return false, err
	}
	if _, err := NewAggregator(dir).Integrate(manifest.VisibleTxStart, manifest.VisibleTxEnd, []SegmentRef{ref}); err != nil {
		removeUnreferencedBuiltRoutingFile(dir, manifest, ref)
		return false, err
	}
	return true, nil
}
