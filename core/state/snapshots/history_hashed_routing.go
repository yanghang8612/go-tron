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

	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

const (
	hashedRoutingHeaderBytes              = 64
	hashedRoutingPageBytes                = 4096
	hashedRoutingKeyHashBytes             = 16
	hashedRoutingRecordBytes              = hashedRoutingKeyHashBytes + 16 // keyHash(16) + maxTxNum(8) + bucketMask(8)
	hashedRoutingDirectoryEntryBytes      = hashedRoutingKeyHashBytes + sha256.Size
	hashedRoutingPageRecords              = hashedRoutingPageBytes / hashedRoutingRecordBytes         // 128 exact
	hashedRoutingDirectoryEntries         = hashedRoutingPageBytes / hashedRoutingDirectoryEntryBytes // 85
	hashedRoutingBucketSources            = 32                                                        // 64 bits * 32 = 2048 sources
	hashedRoutingShardMaxSources          = 64 * hashedRoutingBucketSources                           // 2048
	hashedRoutingShardTargetRows          = uint64(16_000_000)                                        // ~512 MiB
	hashedRoutingShardTargetBytes         = uint64(512 << 20)                                         // 512 MiB
	hashedRoutingMaxRows                  = uint64(1 << 30)
	hashedRoutingMaxMetadataBytes         = 16 << 20
	hashedRoutingMaxFileBytes             = uint64(8 << 30)
	hashedRoutingBusyMaxNewSources        = 64
	hashedRoutingIdleMaxNewSources        = 1024
	hashedRoutingBusyDictionaryKeys       = uint64(8_000_000)
	hashedRoutingIdleDictionaryKeys       = uint64(128_000_000)
	hashedRoutingGapPreemptMinTailSources = 32
	hashedRoutingETLBufferLimit           = 128 << 20
	hashedRoutingDedupFlushEntries        = 1_000_000
	hashedRoutingIdleWorkers              = 4
	hashedRoutingWorkerBatchKeys          = 4096
	historyRoutingWaveWorkers             = 16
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

// hashedRoutingFamily parameterizes the shared 32-byte Merkle-4KiB-page hashed
// routing engine (keyHash(16) + maxTxNum(8) + bucketMask(8), 2,048 sources/shard)
// across independent routing families such as storage-history-routing and
// auxiliary-kv-history-routing.
type hashedRoutingFamily struct {
	kind              SegmentKind
	magic             [8]byte
	compactMagic      [8]byte
	keyDomainSepBytes []byte
	fileStem          string // e.g. "storage-routing", "aux-kv-routing"
	corruptErr        error
	keyMatch          func(key []byte) bool
	scanSource        func(ctx context.Context, dir string, source accountRoutingHistorySource, fn func([]byte) error) error
	metadataCache     *hashedRoutingMetadataCache
	manifestRows      func(*Manifest) ([]uint32, bool)
	acquireCached     func(ctx context.Context, immCache *ImmutableReadCache, dir string, ref SegmentRef) (hashedRoutingLookup, error)
	defaultPolicy     func() hashedRoutingShardPolicy
	dedupFlushLimit   func() int
}

func (f *hashedRoutingFamily) keyHash(key []byte) [hashedRoutingKeyHashBytes]byte {
	return f.keyHashWith(sha256.New(), key)
}

func (f *hashedRoutingFamily) keyHashWith(h hash.Hash, key []byte) [hashedRoutingKeyHashBytes]byte {
	h.Reset()
	h.Write(f.keyDomainSepBytes)
	h.Write(key)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	var out [hashedRoutingKeyHashBytes]byte
	copy(out[:], sum[:hashedRoutingKeyHashBytes])
	return out
}

type hashedRoutingHeader struct {
	sources                            uint32
	rows, pages, directories, from, to uint64
}

func (h hashedRoutingHeader) metadataBytes() uint64 {
	return hashedRoutingHeaderBytes + uint64(h.sources)*32 + h.directories*hashedRoutingDirectoryEntryBytes
}

func (h hashedRoutingHeader) fileBytes() uint64 {
	return h.metadataBytes() + (h.directories+h.pages)*hashedRoutingPageBytes
}

type hashedRoutingMetadata struct {
	header      hashedRoutingHeader
	raw         []byte
	sources     [][32]byte
	sourceIndex map[[32]byte]uint16
	compact     *compactRoutingMetadata
}

func (m *hashedRoutingMetadata) rootEntry(i uint64) []byte {
	off := hashedRoutingHeaderBytes + uint64(m.header.sources)*32 + i*hashedRoutingDirectoryEntryBytes
	return m.raw[off : off+hashedRoutingDirectoryEntryBytes]
}

type hashedRoutingMetadataCacheEntry struct {
	digest [32]byte
	value  *hashedRoutingMetadata
	charge int
}

type hashedRoutingMetadataCache struct {
	sync.Mutex
	entries           map[[32]byte]hashedRoutingMetadataCacheEntry
	order             [][32]byte
	bytes             int
	maxEntries        int
	maxBytes          int
	defaultMaxEntries int
	defaultMaxBytes   int
	gauge             *metrics.Gauge
}

func (c *hashedRoutingMetadataCache) limitsLocked() (int, int) {
	maxEntries := c.maxEntries
	if maxEntries <= 0 {
		maxEntries = c.defaultMaxEntries
	}
	maxBytes := c.maxBytes
	if maxBytes <= 0 {
		maxBytes = c.defaultMaxBytes
	}
	return maxEntries, maxBytes
}

func (c *hashedRoutingMetadataCache) updateGaugeLocked() {
	if c.gauge != nil {
		c.gauge.Update(int64(c.bytes))
	}
}

func (c *hashedRoutingMetadataCache) resize(maxEntries, maxBytes int) {
	c.Lock()
	defer c.Unlock()
	c.maxEntries = maxEntries
	c.maxBytes = maxBytes
	limEntries, limBytes := c.limitsLocked()
	for (len(c.order) > limEntries || c.bytes > limBytes) && len(c.order) > 0 {
		oldest := c.order[0]
		c.order = c.order[1:]
		if old, ok := c.entries[oldest]; ok {
			c.bytes -= old.charge
			delete(c.entries, oldest)
		}
	}
	c.updateGaugeLocked()
}

func (c *hashedRoutingMetadataCache) get(digest [32]byte) *hashedRoutingMetadata {
	c.Lock()
	defer c.Unlock()
	if entry, ok := c.entries[digest]; ok {
		return entry.value
	}
	return nil
}

func (c *hashedRoutingMetadataCache) put(digest [32]byte, meta *hashedRoutingMetadata, charge int) {
	if meta == nil {
		return
	}
	c.Lock()
	defer c.Unlock()
	limEntries, limBytes := c.limitsLocked()
	if charge > limBytes {
		return
	}
	if c.entries == nil {
		c.entries = make(map[[32]byte]hashedRoutingMetadataCacheEntry)
	}
	if _, exists := c.entries[digest]; exists {
		return
	}
	for (len(c.order) >= limEntries || c.bytes+charge > limBytes) && len(c.order) > 0 {
		oldest := c.order[0]
		c.order = c.order[1:]
		if old, ok := c.entries[oldest]; ok {
			c.bytes -= old.charge
			delete(c.entries, oldest)
		}
	}
	c.entries[digest] = hashedRoutingMetadataCacheEntry{digest: digest, value: meta, charge: charge}
	c.order = append(c.order, digest)
	c.bytes += charge
	c.updateGaugeLocked()
}

func (c *hashedRoutingMetadataCache) residentBytes() int {
	c.Lock()
	defer c.Unlock()
	return c.bytes
}

func (f *hashedRoutingFamily) shards(manifest *Manifest) []SegmentRef {
	if manifest == nil {
		return nil
	}
	if f.manifestRows != nil {
		if rows, ok := f.manifestRows(manifest); ok {
			if len(rows) == 0 {
				return nil
			}
			out := make([]SegmentRef, len(rows))
			for i, row := range rows {
				out[i] = manifest.Segments[row]
			}
			return out
		}
	}
	var out []SegmentRef
	for _, ref := range manifest.Segments {
		if ref.Kind == f.kind {
			out = append(out, ref)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].FromTxNum < out[j].FromTxNum })
	return out
}

func (f *hashedRoutingFamily) overlappingShards(manifest *Manifest, from, to uint64) []SegmentRef {
	if manifest == nil || to < from {
		return nil
	}
	if f.manifestRows != nil {
		if rows, ok := f.manifestRows(manifest); ok {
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
	}
	shards := f.shards(manifest)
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

type hashedRoutingLookup interface {
	coveredSourceIndex(id [32]byte) (uint16, bool)
	lookup(ctx context.Context, keyHash [hashedRoutingKeyHashBytes]byte) (bound uint64, mask uint64, found bool, err error)
	Close() error
}

type hashedRoutingEntry struct {
	bound uint64
	mask  uint64
	found bool
}

type hashedRoutingShardReader struct {
	ref        SegmentRef
	reader     hashedRoutingLookup
	openErr    error
	entries    map[[hashedRoutingKeyHashBytes]byte]hashedRoutingEntry
	lookupErrs map[[hashedRoutingKeyHashBytes]byte]error
}

func (shard *hashedRoutingShardReader) lookupHash(ctx context.Context, keyHash [hashedRoutingKeyHashBytes]byte) (uint64, uint64, bool, error) {
	if shard.openErr != nil {
		return 0, 0, false, shard.openErr
	}
	if shard.lookupErrs != nil {
		if err, failed := shard.lookupErrs[keyHash]; failed {
			return 0, 0, false, err
		}
	}
	if shard.entries == nil {
		shard.entries = make(map[[hashedRoutingKeyHashBytes]byte]hashedRoutingEntry)
	}
	cached, ok := shard.entries[keyHash]
	if !ok {
		bound, mask, found, err := shard.reader.lookup(ctx, keyHash)
		if err != nil {
			if contextError(ctx) == nil {
				if shard.lookupErrs == nil {
					shard.lookupErrs = make(map[[hashedRoutingKeyHashBytes]byte]error)
				}
				shard.lookupErrs[keyHash] = err
			}
			return 0, 0, false, err
		}
		cached = hashedRoutingEntry{bound: bound, mask: mask, found: found}
		shard.entries[keyHash] = cached
	}
	return cached.bound, cached.mask, cached.found, nil
}

// waveHashedRouting lazily opens and probes hashed routing shards on demand in
// chronological waves, caching open borrows and per-key probe results for the
// lifetime of one request.
type waveHashedRouting struct {
	family   *hashedRoutingFamily
	dir      string
	immCache *ImmutableReadCache
	shards   []hashedRoutingShardReader
	opened   []bool
}

func (f *hashedRoutingFamily) newWave(dir string, immCache *ImmutableReadCache, refs []SegmentRef) *waveHashedRouting {
	if len(refs) == 0 {
		return nil
	}
	w := &waveHashedRouting{
		family:   f,
		dir:      dir,
		immCache: immCache,
		shards:   make([]hashedRoutingShardReader, len(refs)),
		opened:   make([]bool, len(refs)),
	}
	for i, ref := range refs {
		w.shards[i].ref = ref
	}
	return w
}

func (w *waveHashedRouting) Close() error {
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

func (w *waveHashedRouting) overlappingRange(minTx, maxTx uint64) (int, int) {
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

func (w *waveHashedRouting) subSet(lo, hi int) *hashedRoutingSet {
	if w == nil || lo >= hi {
		return nil
	}
	return &hashedRoutingSet{family: w.family, shards: w.shards[lo:hi]}
}

func (w *waveHashedRouting) needsWork(idx int, keyHashes [][hashedRoutingKeyHashBytes]byte) bool {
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

func (w *waveHashedRouting) openAndProbeShard(ctx context.Context, idx int, keyHashes [][hashedRoutingKeyHashBytes]byte) {
	if err := contextError(ctx); err != nil {
		return
	}
	shard := &w.shards[idx]
	if !w.opened[idx] {
		w.opened[idx] = true
		var (
			r   hashedRoutingLookup
			err error
		)
		if w.immCache != nil && w.family.acquireCached != nil {
			r, err = w.family.acquireCached(ctx, w.immCache, w.dir, shard.ref)
		} else {
			var direct *hashedRoutingReader
			direct, err = w.family.open(ctx, w.dir, shard.ref)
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

// hashedRoutingSet manages all non-overlapping hashed routing shards
// intersecting a query's [fromTxNum, toTxNum] window.
type hashedRoutingSet struct {
	family *hashedRoutingFamily
	shards []hashedRoutingShardReader
}

func (f *hashedRoutingFamily) openSet(ctx context.Context, dir string, manifest *Manifest, fromTxNum, toTxNum uint64, immCache *ImmutableReadCache) (*hashedRoutingSet, error) {
	refs := f.overlappingShards(manifest, fromTxNum, toTxNum)
	if len(refs) == 0 {
		return nil, nil
	}
	set := &hashedRoutingSet{
		family: f,
		shards: make([]hashedRoutingShardReader, len(refs)),
	}
	for i, ref := range refs {
		set.shards[i].ref = ref
	}
	openOne := func(openCtx context.Context, i int) error {
		ref := refs[i]
		var (
			r   hashedRoutingLookup
			err error
		)
		if immCache != nil && f.acquireCached != nil {
			r, err = f.acquireCached(openCtx, immCache, dir, ref)
		} else {
			var direct *hashedRoutingReader
			direct, err = f.open(openCtx, dir, ref)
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

func (s *hashedRoutingSet) Close() error {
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

func (s *hashedRoutingSet) shardForHistory(h SegmentRef) *hashedRoutingShardReader {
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

func (s *hashedRoutingSet) coveredShardSource(h SegmentRef, pairID [32]byte) (*hashedRoutingShardReader, uint16, bool, error) {
	shard := s.shardForHistory(h)
	if shard == nil {
		return nil, 0, false, nil
	}
	if shard.openErr != nil {
		return nil, 0, true, shard.openErr
	}
	if shard.reader == nil {
		return nil, 0, false, nil
	}
	srcIdx, ok := shard.reader.coveredSourceIndex(pairID)
	if !ok {
		return nil, 0, false, nil
	}
	return shard, srcIdx, true, nil
}

func canSkipHashedShardSource(ctx context.Context, shard *hashedRoutingShardReader, h SegmentRef, srcIdx uint16, fromTxNum uint64, keyHash [hashedRoutingKeyHashBytes]byte) (skip bool, covered bool, err error) {
	bound, mask, found, err := shard.lookupHash(ctx, keyHash)
	if err != nil {
		return false, true, err
	}
	bit := uint64(1) << uint(srcIdx/hashedRoutingBucketSources)
	if !found || fromTxNum > bound || h.FromTxNum > bound || (mask&bit) == 0 {
		return true, true, nil
	}
	return false, true, nil
}

func (s *hashedRoutingSet) canSkip(ctx context.Context, h SegmentRef, pairID [32]byte, fromTxNum uint64, key []byte) (skip bool, covered bool, err error) {
	shard, srcIdx, covered, err := s.coveredShardSource(h, pairID)
	if err != nil || !covered {
		return false, covered, err
	}
	return canSkipHashedShardSource(ctx, shard, h, srcIdx, fromTxNum, s.family.keyHash(key))
}

func (s *hashedRoutingSet) canSkipHash(ctx context.Context, h SegmentRef, pairID [32]byte, fromTxNum uint64, keyHash [hashedRoutingKeyHashBytes]byte) (skip bool, covered bool, err error) {
	shard, srcIdx, covered, err := s.coveredShardSource(h, pairID)
	if err != nil || !covered {
		return false, covered, err
	}
	return canSkipHashedShardSource(ctx, shard, h, srcIdx, fromTxNum, keyHash)
}

// hashedShardScanCursor avoids repeated hashing, binary searches, and map
// lookups when scanning tx-sorted history segments for a single logical key.
type hashedShardScanCursor struct {
	set         *hashedRoutingSet
	keyHash     [hashedRoutingKeyHashBytes]byte
	sorted      bool
	deferErrors bool
	shardIdx    int
	boundIdx    int // shardIdx + 1 for which bound/mask/found are cached; 0 = unset
	boundErrIdx int // shardIdx + 1 for which a deferred lookup error was observed; 0 = unset
	bound       uint64
	mask        uint64
	found       bool
}

func (s *hashedRoutingSet) newScanCursor(key []byte, sortedByTx bool) hashedShardScanCursor {
	return s.newScanCursorWithHash(s.family.keyHash(key), sortedByTx)
}

func (s *hashedRoutingSet) newScanCursorWithHash(keyHash [hashedRoutingKeyHashBytes]byte, sortedByTx bool) hashedShardScanCursor {
	return hashedShardScanCursor{
		set:     s,
		keyHash: keyHash,
		sorted:  sortedByTx,
	}
}

func (c *hashedShardScanCursor) canSkip(ctx context.Context, h SegmentRef, pairID [32]byte, fromTxNum uint64) (skip bool, covered bool, err error) {
	if c.set == nil || len(c.set.shards) == 0 {
		return false, false, nil
	}
	var shard *hashedRoutingShardReader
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
	bit := uint64(1) << uint(srcIdx/hashedRoutingBucketSources)
	if !c.found || fromTxNum > c.bound || h.FromTxNum > c.bound || (c.mask&bit) == 0 {
		return true, true, nil
	}
	return false, true, nil
}

type hashedRoutingReader struct {
	family             *hashedRoutingFamily
	file               *os.File
	metadata           *hashedRoutingMetadata
	directories, pages []accountRoutingCachedPage
}

func (r *hashedRoutingReader) coveredSourceIndex(id [32]byte) (uint16, bool) {
	if r == nil || r.metadata == nil {
		return 0, false
	}
	idx, ok := r.metadata.sourceIndex[id]
	return idx, ok
}

func (f *hashedRoutingFamily) open(ctx context.Context, dir string, ref SegmentRef) (reader *hashedRoutingReader, err error) {
	if err = contextError(ctx); err != nil {
		return nil, err
	}
	if ref.Kind != f.kind || ref.normalizedDataset() != SegmentDatasetStateDomainChange || ref.Size < hashedRoutingHeaderBytes || ref.Size > hashedRoutingMaxFileBytes || ref.LookupRoot == "" {
		return nil, f.corruptErr
	}
	if err = validateSegmentRef(ref); err != nil {
		return nil, err
	}
	file, _, _, _, stat, err := openSnapshotRegularFileStrict(dir, ref.Path)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			file.Close()
		}
	}()
	if stat.Size() != int64(ref.Size) {
		return nil, f.corruptErr
	}
	var header [hashedRoutingHeaderBytes]byte
	r := contextReaderAt{ctx: ctx, r: file}
	if _, err = r.ReadAt(header[:], 0); err != nil {
		return nil, err
	}
	if f.compactMagic != ([8]byte{}) && bytes.Equal(header[:8], f.compactMagic[:]) {
		ch, err := decodeCompactRoutingHeader(header[:], f.compactMagic, ref, f.corruptErr)
		if err != nil {
			return nil, err
		}
		raw := make([]byte, ch.metadataBytes())
		if _, err = r.ReadAt(raw, 0); err != nil {
			return nil, err
		}
		digest := sha256.Sum256(raw)
		if fmt.Sprintf("sha256:%x", digest) != ref.LookupRoot {
			return nil, f.corruptErr
		}
		if err = contextError(ctx); err != nil {
			return nil, err
		}
		var meta *hashedRoutingMetadata
		if f.metadataCache != nil {
			meta = f.metadataCache.get(digest)
		}
		if meta == nil {
			cm, err := decodeCompactRoutingMetadata(raw, ch, f.corruptErr)
			if err != nil {
				return nil, err
			}
			meta = &hashedRoutingMetadata{
				header: hashedRoutingHeader{
					sources:     ch.sources,
					rows:        ch.rows,
					pages:       ch.pages,
					directories: ch.directories,
					from:        ch.from,
					to:          ch.to,
				},
				raw:         raw,
				sources:     cm.sources,
				sourceIndex: cm.sourceIndex,
				compact:     cm,
			}
			if f.metadataCache != nil {
				f.metadataCache.put(digest, meta, len(raw)+len(meta.sourceIndex)*128)
			}
		}
		return &hashedRoutingReader{family: f, file: file, metadata: meta}, nil
	}
	h, err := f.decodeHeader(header[:], ref)
	if err != nil {
		return nil, err
	}
	raw := make([]byte, h.metadataBytes())
	if _, err = r.ReadAt(raw, 0); err != nil {
		return nil, err
	}
	digest := sha256.Sum256(raw)
	if fmt.Sprintf("sha256:%x", digest) != ref.LookupRoot {
		return nil, f.corruptErr
	}
	if err = contextError(ctx); err != nil {
		return nil, err
	}
	var meta *hashedRoutingMetadata
	if f.metadataCache != nil {
		meta = f.metadataCache.get(digest)
	}
	if meta == nil {
		meta, err = f.decodeMetadata(raw, h)
		if err != nil {
			return nil, err
		}
		if f.metadataCache != nil {
			f.metadataCache.put(digest, meta, len(raw)+len(meta.sourceIndex)*128)
		}
	}
	return &hashedRoutingReader{family: f, file: file, metadata: meta}, nil
}

func (f *hashedRoutingFamily) decodeHeader(raw []byte, ref SegmentRef) (h hashedRoutingHeader, err error) {
	if len(raw) != hashedRoutingHeaderBytes || !bytes.Equal(raw[:8], f.magic[:]) || binary.BigEndian.Uint32(raw[8:12]) != 1 || !bytes.Equal(raw[56:64], make([]byte, 8)) {
		return h, f.corruptErr
	}
	h = hashedRoutingHeader{
		sources:     binary.BigEndian.Uint32(raw[12:16]),
		rows:        binary.BigEndian.Uint64(raw[16:24]),
		pages:       binary.BigEndian.Uint64(raw[24:32]),
		directories: binary.BigEndian.Uint64(raw[32:40]),
		from:        binary.BigEndian.Uint64(raw[40:48]),
		to:          binary.BigEndian.Uint64(raw[48:56]),
	}
	if h.sources == 0 || h.sources > hashedRoutingShardMaxSources || h.rows > hashedRoutingMaxRows ||
		h.pages != ceilDiv(h.rows, hashedRoutingPageRecords) ||
		h.directories != ceilDiv(h.pages, hashedRoutingDirectoryEntries) ||
		h.metadataBytes() > hashedRoutingMaxMetadataBytes ||
		h.fileBytes() > hashedRoutingMaxFileBytes ||
		h.fileBytes() != ref.Size ||
		h.rows != ref.Rows || h.from != ref.FromTxNum || h.to != ref.ToTxNum || h.to < h.from {
		return h, f.corruptErr
	}
	return h, nil
}

func (f *hashedRoutingFamily) decodeMetadata(raw []byte, h hashedRoutingHeader) (*hashedRoutingMetadata, error) {
	if uint64(len(raw)) != h.metadataBytes() {
		return nil, f.corruptErr
	}
	m := &hashedRoutingMetadata{
		header:      h,
		raw:         raw,
		sources:     make([][32]byte, h.sources),
		sourceIndex: make(map[[32]byte]uint16, h.sources),
	}
	for i := uint32(0); i < h.sources; i++ {
		var id [32]byte
		copy(id[:], raw[hashedRoutingHeaderBytes+int(i)*32:])
		if _, exists := m.sourceIndex[id]; exists {
			return nil, f.corruptErr
		}
		m.sources[i] = id
		m.sourceIndex[id] = uint16(i)
	}
	var previous []byte
	for i := uint64(0); i < h.directories; i++ {
		entry := m.rootEntry(i)
		if previous != nil && bytes.Compare(previous, entry[:hashedRoutingKeyHashBytes]) >= 0 {
			return nil, f.corruptErr
		}
		previous = entry[:hashedRoutingKeyHashBytes]
	}
	return m, nil
}

func (r *hashedRoutingReader) Close() error {
	if r == nil || r.file == nil {
		return nil
	}
	err := r.file.Close()
	r.file = nil
	r.pages = nil
	r.directories = nil
	return err
}

func hashedRoutingValidBucketMask(sources uint32) uint64 {
	if sources == 0 {
		return 0
	}
	buckets := (uint64(sources) + hashedRoutingBucketSources - 1) / hashedRoutingBucketSources
	if buckets >= 64 {
		return ^uint64(0)
	}
	return (uint64(1) << buckets) - 1
}

func validateHashedRoutingDirectoryPage(meta *hashedRoutingMetadata, index uint64, page []byte, corruptErr error) error {
	h := meta.header
	if index >= h.directories || len(page) != hashedRoutingPageBytes {
		return corruptErr
	}
	expected := meta.rootEntry(index)
	sum := sha256.Sum256(page)
	if !bytes.Equal(sum[:], expected[hashedRoutingKeyHashBytes:]) || !bytes.Equal(page[:hashedRoutingKeyHashBytes], expected[:hashedRoutingKeyHashBytes]) {
		return corruptErr
	}
	n := min(uint64(hashedRoutingDirectoryEntries), h.pages-index*hashedRoutingDirectoryEntries)
	var previous []byte
	for i := uint64(0); i < n; i++ {
		key := page[i*hashedRoutingDirectoryEntryBytes : i*hashedRoutingDirectoryEntryBytes+hashedRoutingKeyHashBytes]
		if previous != nil && bytes.Compare(previous, key) >= 0 {
			return corruptErr
		}
		previous = key
	}
	if !allZeroRoutingBytes(page[n*hashedRoutingDirectoryEntryBytes:]) || index+1 < h.directories && bytes.Compare(previous, meta.rootEntry(index + 1)[:hashedRoutingKeyHashBytes]) >= 0 {
		return corruptErr
	}
	return nil
}

func validateHashedRoutingDataPage(meta *hashedRoutingMetadata, dir []byte, index uint64, page []byte, corruptErr error) error {
	h := meta.header
	if index >= h.pages || len(page) != hashedRoutingPageBytes {
		return corruptErr
	}
	pos := (index % hashedRoutingDirectoryEntries) * hashedRoutingDirectoryEntryBytes
	entry := dir[pos : pos+hashedRoutingDirectoryEntryBytes]
	sum := sha256.Sum256(page)
	if !bytes.Equal(sum[:], entry[hashedRoutingKeyHashBytes:]) || !bytes.Equal(page[:hashedRoutingKeyHashBytes], entry[:hashedRoutingKeyHashBytes]) {
		return corruptErr
	}
	n := min(uint64(hashedRoutingPageRecords), h.rows-index*hashedRoutingPageRecords)
	validMask := hashedRoutingValidBucketMask(h.sources)
	var previous []byte
	for i := uint64(0); i < n; i++ {
		record := page[i*hashedRoutingRecordBytes : (i+1)*hashedRoutingRecordBytes]
		if previous != nil && bytes.Compare(previous, record[:hashedRoutingKeyHashBytes]) >= 0 {
			return corruptErr
		}
		bound := binary.BigEndian.Uint64(record[hashedRoutingKeyHashBytes : hashedRoutingKeyHashBytes+8])
		mask := binary.BigEndian.Uint64(record[hashedRoutingKeyHashBytes+8 : hashedRoutingRecordBytes])
		if bound > h.to || mask == 0 || (mask&^validMask) != 0 {
			return corruptErr
		}
		previous = record[:hashedRoutingKeyHashBytes]
	}
	if !allZeroRoutingBytes(page[n*hashedRoutingRecordBytes:]) {
		return corruptErr
	}
	if index+1 < h.pages {
		var next []byte
		if (index+1)%hashedRoutingDirectoryEntries == 0 {
			next = meta.rootEntry((index + 1) / hashedRoutingDirectoryEntries)[:hashedRoutingKeyHashBytes]
		} else {
			next = dir[pos+hashedRoutingDirectoryEntryBytes : pos+hashedRoutingDirectoryEntryBytes+hashedRoutingKeyHashBytes]
		}
		if bytes.Compare(previous, next) >= 0 {
			return corruptErr
		}
	}
	return nil
}

func (r *hashedRoutingReader) directory(ctx context.Context, index uint64) ([]byte, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	h := r.metadata.header
	if index >= h.directories {
		return nil, r.family.corruptErr
	}
	if page := findAccountRoutingPage(r.directories, index); page != nil {
		return page, nil
	}
	if cm := r.metadata.compact; cm != nil {
		page := make([]byte, compactRoutingDirPageBytes)
		off := cm.header.dirOffset() + index*compactRoutingDirPageBytes
		if _, err := (contextReaderAt{ctx: ctx, r: r.file}).ReadAt(page, int64(off)); err != nil {
			return nil, err
		}
		if err := validateCompactRoutingDirectoryPage(cm, index, page, r.family.corruptErr); err != nil {
			return nil, err
		}
		cacheAccountRoutingPage(&r.directories, index, page)
		return page, nil
	}
	page := make([]byte, hashedRoutingPageBytes)
	off := h.metadataBytes() + index*hashedRoutingPageBytes
	if _, err := (contextReaderAt{ctx: ctx, r: r.file}).ReadAt(page, int64(off)); err != nil {
		return nil, err
	}
	if err := validateHashedRoutingDirectoryPage(r.metadata, index, page, r.family.corruptErr); err != nil {
		return nil, err
	}
	cacheAccountRoutingPage(&r.directories, index, page)
	return page, nil
}

func (r *hashedRoutingReader) page(ctx context.Context, index uint64) ([]byte, error) {
	return r.pageWithDir(ctx, index, nil)
}

func (r *hashedRoutingReader) pageWithDir(ctx context.Context, index uint64, dir []byte) ([]byte, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	h := r.metadata.header
	if index >= h.pages {
		return nil, r.family.corruptErr
	}
	if page := findAccountRoutingPage(r.pages, index); page != nil {
		return page, nil
	}
	if cm := r.metadata.compact; cm != nil {
		if len(dir) != compactRoutingDirPageBytes {
			var err error
			dir, err = r.directory(ctx, index/compactRoutingDirEntries)
			if err != nil {
				return nil, err
			}
		}
		entry := parseCompactRoutingDirEntry(dir, int(index%compactRoutingDirEntries))
		stored := make([]byte, entry.compLen)
		off := cm.header.dataOffset() + entry.dataRelOff
		if _, err := (contextReaderAt{ctx: ctx, r: r.file}).ReadAt(stored, int64(off)); err != nil {
			return nil, err
		}
		raw, err := decodeAndValidateCompactRoutingDataPage(cm, dir, index, stored, r.family.corruptErr)
		if err != nil {
			return nil, err
		}
		cacheAccountRoutingPage(&r.pages, index, raw)
		return raw, nil
	}
	if len(dir) != hashedRoutingPageBytes {
		var err error
		dir, err = r.directory(ctx, index/hashedRoutingDirectoryEntries)
		if err != nil {
			return nil, err
		}
	}
	page := make([]byte, hashedRoutingPageBytes)
	off := h.metadataBytes() + h.directories*hashedRoutingPageBytes + index*hashedRoutingPageBytes
	if _, err := (contextReaderAt{ctx: ctx, r: r.file}).ReadAt(page, int64(off)); err != nil {
		return nil, err
	}
	if err := validateHashedRoutingDataPage(r.metadata, dir, index, page, r.family.corruptErr); err != nil {
		return nil, err
	}
	cacheAccountRoutingPage(&r.pages, index, page)
	return page, nil
}

func lookupHashedRoutingInMetaAndPagesWithDir(
	ctx context.Context,
	meta *hashedRoutingMetadata,
	getDir func(context.Context, uint64) ([]byte, error),
	getPageWithDir func(context.Context, uint64, []byte) ([]byte, error),
	keyHash [hashedRoutingKeyHashBytes]byte,
	corruptErr error,
) (uint64, uint64, bool, error) {
	if err := contextError(ctx); err != nil {
		return 0, 0, false, err
	}
	if cm := meta.compact; cm != nil {
		return lookupCompactRoutingInMetaAndPagesWithDir(ctx, cm, getDir, getPageWithDir, hashedRoutingKeyHash64(keyHash), corruptErr)
	}
	h := meta.header
	if h.rows == 0 {
		return 0, 0, false, nil
	}
	key := keyHash[:]
	pos := sort.Search(int(h.directories), func(i int) bool {
		return bytes.Compare(meta.rootEntry(uint64(i))[:hashedRoutingKeyHashBytes], key) > 0
	})
	if pos == 0 {
		return 0, 0, false, nil
	}
	dirIndex := uint64(pos - 1)
	dir, err := getDir(ctx, dirIndex)
	if err != nil {
		return 0, 0, false, err
	}
	n := int(min(uint64(hashedRoutingDirectoryEntries), h.pages-dirIndex*hashedRoutingDirectoryEntries))
	pos = sort.Search(n, func(i int) bool {
		return bytes.Compare(dir[i*hashedRoutingDirectoryEntryBytes:i*hashedRoutingDirectoryEntryBytes+hashedRoutingKeyHashBytes], key) > 0
	})
	if pos == 0 {
		return 0, 0, false, corruptErr
	}
	pageIndex := dirIndex*hashedRoutingDirectoryEntries + uint64(pos-1)
	page, err := getPageWithDir(ctx, pageIndex, dir)
	if err != nil {
		return 0, 0, false, err
	}
	n = int(min(uint64(hashedRoutingPageRecords), h.rows-pageIndex*hashedRoutingPageRecords))
	pos = sort.Search(n, func(i int) bool {
		return bytes.Compare(page[i*hashedRoutingRecordBytes:i*hashedRoutingRecordBytes+hashedRoutingKeyHashBytes], key) >= 0
	})
	if pos == n || !bytes.Equal(page[pos*hashedRoutingRecordBytes:pos*hashedRoutingRecordBytes+hashedRoutingKeyHashBytes], key) {
		return 0, 0, false, nil
	}
	off := pos * hashedRoutingRecordBytes
	bound := binary.BigEndian.Uint64(page[off+hashedRoutingKeyHashBytes : off+hashedRoutingKeyHashBytes+8])
	mask := binary.BigEndian.Uint64(page[off+hashedRoutingKeyHashBytes+8 : off+hashedRoutingRecordBytes])
	return bound, mask, true, nil
}

func (r *hashedRoutingReader) lookup(ctx context.Context, keyHash [hashedRoutingKeyHashBytes]byte) (uint64, uint64, bool, error) {
	return lookupHashedRoutingInMetaAndPagesWithDir(ctx, r.metadata, r.directory, r.pageWithDir, keyHash, r.family.corruptErr)
}

type hashedRoutingIterator struct {
	reader      *hashedRoutingReader
	row         uint64
	compactPage uint64
	compactInit bool
	compactRows compactRoutingPageRows
}

func (i *hashedRoutingIterator) next(ctx context.Context) (key [hashedRoutingKeyHashBytes]byte, bound, mask uint64, ok bool, err error) {
	if i.row >= i.reader.metadata.header.rows {
		return key, 0, 0, false, nil
	}
	if cm := i.reader.metadata.compact; cm != nil {
		pageIdx := i.row / compactRoutingPageRecords
		within := int(i.row % compactRoutingPageRecords)
		if !i.compactInit || pageIdx != i.compactPage {
			raw, err := i.reader.page(ctx, pageIdx)
			if err != nil {
				return key, 0, 0, false, err
			}
			n := int(min(uint64(compactRoutingPageRecords), cm.header.rows-pageIdx*compactRoutingPageRecords))
			if err := decodeCompactRoutingRawPageAll(cm, raw, n, &i.compactRows); err != nil {
				return key, 0, 0, false, i.reader.family.corruptErr
			}
			i.compactPage = pageIdx
			i.compactInit = true
		}
		binary.BigEndian.PutUint64(key[:8], i.compactRows.hashes[within])
		bound = cm.sourceToTx[i.compactRows.srcIdxs[within]]
		mask = i.compactRows.masks[within]
		i.row++
		return key, bound, mask, true, nil
	}
	page, err := i.reader.page(ctx, i.row/hashedRoutingPageRecords)
	if err != nil {
		return key, 0, 0, false, err
	}
	off := (i.row % hashedRoutingPageRecords) * hashedRoutingRecordBytes
	copy(key[:], page[off:off+hashedRoutingKeyHashBytes])
	bound = binary.BigEndian.Uint64(page[off+hashedRoutingKeyHashBytes : off+hashedRoutingKeyHashBytes+8])
	mask = binary.BigEndian.Uint64(page[off+hashedRoutingKeyHashBytes+8 : off+hashedRoutingRecordBytes])
	i.row++
	return key, bound, mask, true, nil
}

type hashedRoutingPageWriter struct {
	corruptErr            error
	data, directories     *bufio.Writer
	page, directory       [hashedRoutingPageBytes]byte
	rows, pages, dirPages uint64
	dirEntries            int
	roots                 []byte
	previous              [hashedRoutingKeyHashBytes]byte
	havePrevious          bool
	maxTx                 uint64
}

func (w *hashedRoutingPageWriter) put(key [hashedRoutingKeyHashBytes]byte, bound, mask uint64) error {
	if w.rows >= hashedRoutingMaxRows || mask == 0 || (w.havePrevious && bytes.Compare(w.previous[:], key[:]) >= 0) {
		return w.corruptErr
	}
	pos := (w.rows % hashedRoutingPageRecords) * hashedRoutingRecordBytes
	copy(w.page[pos:pos+hashedRoutingKeyHashBytes], key[:])
	binary.BigEndian.PutUint64(w.page[pos+hashedRoutingKeyHashBytes:pos+hashedRoutingKeyHashBytes+8], min(bound, w.maxTx))
	binary.BigEndian.PutUint64(w.page[pos+hashedRoutingKeyHashBytes+8:pos+hashedRoutingRecordBytes], mask)
	w.previous = key
	w.havePrevious = true
	w.rows++
	if w.rows%hashedRoutingPageRecords == 0 {
		return w.flushPage()
	}
	return nil
}

func (w *hashedRoutingPageWriter) flushPage() error {
	if _, err := w.data.Write(w.page[:]); err != nil {
		return err
	}
	sum := sha256.Sum256(w.page[:])
	off := w.dirEntries * hashedRoutingDirectoryEntryBytes
	copy(w.directory[off:off+hashedRoutingKeyHashBytes], w.page[:hashedRoutingKeyHashBytes])
	copy(w.directory[off+hashedRoutingKeyHashBytes:off+hashedRoutingDirectoryEntryBytes], sum[:])
	w.dirEntries++
	w.pages++
	clear(w.page[:])
	if w.dirEntries == hashedRoutingDirectoryEntries {
		return w.flushDirectory()
	}
	return nil
}

func (w *hashedRoutingPageWriter) flushDirectory() error {
	if _, err := w.directories.Write(w.directory[:]); err != nil {
		return err
	}
	sum := sha256.Sum256(w.directory[:])
	w.roots = append(w.roots, w.directory[:hashedRoutingKeyHashBytes]...)
	w.roots = append(w.roots, sum[:]...)
	w.dirPages++
	w.dirEntries = 0
	clear(w.directory[:])
	return nil
}

func (w *hashedRoutingPageWriter) finish() error {
	if w.rows%hashedRoutingPageRecords != 0 {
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

type hashedRoutingMerge struct {
	ctx              context.Context
	corruptErr       error
	old              *hashedRoutingIterator
	oldKey           [hashedRoutingKeyHashBytes]byte
	oldBound         uint64
	oldMask          uint64
	oldOK, oldLoaded bool
	pending          [hashedRoutingKeyHashBytes]byte
	pendingBound     uint64
	pendingMask      uint64
	havePending      bool
	emit             func([hashedRoutingKeyHashBytes]byte, uint64, uint64) error
}

func (m *hashedRoutingMerge) advance() error {
	m.oldLoaded = true
	if m.old == nil {
		m.oldOK = false
		return nil
	}
	var err error
	m.oldKey, m.oldBound, m.oldMask, m.oldOK, err = m.old.next(m.ctx)
	return err
}

func (m *hashedRoutingMerge) flush() error {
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

func (m *hashedRoutingMerge) Put(key, value []byte) error {
	if len(key) != hashedRoutingRecordBytes || len(value) != 0 {
		return m.corruptErr
	}
	var h [hashedRoutingKeyHashBytes]byte
	copy(h[:], key[:hashedRoutingKeyHashBytes])
	bound := binary.BigEndian.Uint64(key[hashedRoutingKeyHashBytes : hashedRoutingKeyHashBytes+8])
	mask := binary.BigEndian.Uint64(key[hashedRoutingKeyHashBytes+8 : hashedRoutingRecordBytes])
	if mask == 0 {
		return m.corruptErr
	}
	if m.havePending && h != m.pending {
		if bytes.Compare(m.pending[:], h[:]) >= 0 {
			return m.corruptErr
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

func (m *hashedRoutingMerge) Delete([]byte) error { return m.corruptErr }

func (m *hashedRoutingMerge) finish() error {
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

type hashedRoutingShardPolicy struct {
	maxSources  int
	targetRows  uint64
	targetBytes uint64
}

func defaultHashedRoutingShardPolicy() hashedRoutingShardPolicy {
	return hashedRoutingShardPolicy{
		maxSources:  hashedRoutingShardMaxSources,
		targetRows:  hashedRoutingShardTargetRows,
		targetBytes: hashedRoutingShardTargetBytes,
	}
}

func hashedRoutingShardSealed(ref SegmentRef, coveredCount int, policy hashedRoutingShardPolicy) bool {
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

// selectHashedRoutingSuffixStart walks backward from the right edge of
// gapSources to find the earliest index whose suffix fits within maxAdd
// sources and dictBudget dictionary keys (always admitting at least one
// admissible source). This ensures the built shard's ToTxNum cleanly touches
// the right edge of the gap without creating a new hole on the right.
func selectHashedRoutingSuffixStart(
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
			// merged coarse segments never deadlock routing.
			if cost > hashedRoutingIdleDictionaryKeys*4 {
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

func (f *hashedRoutingFamily) buildContext(ctx context.Context, dir string, manifest *Manifest, maxNew int) (ref SegmentRef, built bool, err error) {
	if err = contextError(ctx); err != nil {
		return ref, false, err
	}
	if manifest == nil || maxNew < 1 {
		return ref, false, nil
	}
	policy := defaultHashedRoutingShardPolicy()
	if f.defaultPolicy != nil {
		policy = f.defaultPolicy()
	}
	return f.buildWithPolicy(
		ctx,
		dir,
		manifest,
		min(maxNew, hashedRoutingIdleMaxNewSources),
		hashedRoutingIdleDictionaryKeys,
		policy,
		true,
	)
}

func (f *hashedRoutingFamily) buildWithPolicy(
	ctx context.Context,
	dir string,
	manifest *Manifest,
	maxNew int,
	dictBudget uint64,
	policy hashedRoutingShardPolicy,
	allowSealedRewrite bool,
) (ref SegmentRef, built bool, err error) {
	if err = contextError(ctx); err != nil {
		return ref, false, err
	}
	if manifest == nil || maxNew < 1 {
		return ref, false, nil
	}
	if policy.maxSources <= 0 || policy.maxSources > hashedRoutingShardMaxSources {
		policy.maxSources = hashedRoutingShardMaxSources
	}
	manifest = manifestLookupView(manifest)
	sources, err := collectAccountRoutingSources(ctx, manifest)
	if err != nil || len(sources) == 0 {
		return ref, false, err
	}
	shards := f.shards(manifest)
	idle := allowSealedRewrite
	workers := 1
	if idle {
		workers = hashedRoutingIdleWorkers
	}

	// Cap fresh/tail/gap shard admission so idle builds (dictBudget=128M) do not
	// overshoot targetRows by 4-5x on high-cardinality families like aux-kv.
	freshBudget := hashedRoutingBuildAdmissionBudget(dictBudget, policy)

	// Priority 1 (bootstrap): when no shards exist yet, build the rightmost
	// admissible suffix touching the live frontier tip cleanly.
	if len(shards) == 0 {
		maxAdd := min(maxNew, policy.maxSources)
		chunkStart, ok, err := selectHashedRoutingSuffixStart(ctx, dir, sources, maxAdd, freshBudget)
		if err != nil || !ok {
			return ref, false, err
		}
		return f.buildShard(ctx, dir, sources, sources[chunkStart].history.FromTxNum, ^uint64(0), maxAdd, nil, freshBudget, workers, policy.maxSources)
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
		lastOld, err := f.open(ctx, dir, lastShard)
		if err != nil {
			return SegmentRef{}, false, err
		}
		sealed := hashedRoutingShardSealed(lastShard, len(lastOld.metadata.sources), policy)
		if !sealed {
			room := policy.maxSources - len(lastOld.metadata.sources)
			if room <= 0 {
				sealed = true
				_ = lastOld.Close()
			} else {
				ref, built, err := f.buildShard(ctx, dir, sources, lastShard.FromTxNum, ^uint64(0), min(maxNew, policy.maxSources), lastOld, freshBudget, workers, policy.maxSources)
				_ = lastOld.Close()
				if err != nil || built {
					return ref, built, err
				}
			}
		} else {
			_ = lastOld.Close()
		}
		if sealed && lastShard.ToTxNum < ^uint64(0) {
			ref, built, err := f.buildShard(ctx, dir, sources, lastShard.ToTxNum+1, ^uint64(0), min(maxNew, policy.maxSources), nil, freshBudget, workers, policy.maxSources)
			if err != nil || built {
				return ref, built, err
			}
		}
		return SegmentRef{}, false, nil
	}

	// Priority 1 (live tail): when idle and Priority 2 gaps exist, require at
	// least hashedRoutingGapPreemptMinTailSources uncovered tip segments before
	// preempting Priority 2 so periodic single tip segments cannot starve gap
	// closure indefinitely. When no Priority 2 gaps exist, update immediately.
	deferTailForGaps := idle && len(gaps) > 0 && tailUncovered > 0 && tailUncovered < hashedRoutingGapPreemptMinTailSources
	if tailUncovered > 0 && !deferTailForGaps {
		ref, built, err := tryPriority1()
		if err != nil || built {
			return ref, built, err
		}
	}

	// Priority 2: fill gaps newest-to-oldest so recent deep history reaches
	// routing coverage first without ever creating a new hole on the right.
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
			leftOld, err := f.open(ctx, dir, leftShard)
			if err != nil {
				return ref, false, err
			}
			sealed := hashedRoutingShardSealed(leftShard, len(leftOld.metadata.sources), policy)
			if !sealed {
				room := policy.maxSources - len(leftOld.metadata.sources)
				if room > 0 {
					ref, built, err := f.buildShard(ctx, dir, sources, leftShard.FromTxNum, gap.gapMax, min(maxNew, policy.maxSources), leftOld, freshBudget, workers, policy.maxSources)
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
		chunkStart, ok, err := selectHashedRoutingSuffixStart(ctx, dir, gapSources, maxAdd, freshBudget)
		if err != nil {
			return ref, false, err
		}
		if !ok {
			continue
		}
		ref, built, err := f.buildShard(ctx, dir, sources, gapSources[chunkStart].history.FromTxNum, gap.gapMax, maxAdd, nil, freshBudget, workers, policy.maxSources)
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
			old, err := f.open(ctx, dir, shard)
			if err != nil {
				return ref, false, err
			}
			sealed := hashedRoutingShardSealed(shard, len(old.metadata.sources), policy)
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
			if allowSealedRewrite && dictBudget >= hashedRoutingIdleDictionaryKeys {
				rebuildBudget = ^uint64(0)
			}
			ref, built, err := f.buildShard(ctx, dir, sources, shard.FromTxNum, shard.ToTxNum, min(maxNew, policy.maxSources), old, rebuildBudget, workers, policy.maxSources)
			_ = old.Close()
			if err != nil || built {
				return ref, built, err
			}
		}
	}
	return ref, false, nil
}

type hashedRoutingDedupValue struct {
	bound uint64
	mask  uint64
}

func (f *hashedRoutingFamily) buildShard(
	ctx context.Context,
	dir string,
	sources []accountRoutingHistorySource,
	windowMin, windowMax uint64,
	maxNew int,
	old *hashedRoutingReader,
	dictBudget uint64,
	workers int,
	maxShardSources int,
) (ref SegmentRef, built bool, err error) {
	if err := contextError(ctx); err != nil {
		return ref, false, err
	}
	if maxNew < 1 {
		return ref, false, nil
	}
	if maxShardSources <= 0 || maxShardSources > hashedRoutingShardMaxSources {
		maxShardSources = hashedRoutingShardMaxSources
	}
	origMaxNew := maxNew
	origDictBudget := dictBudget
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
	if old != nil && len(old.metadata.sources) < maxShardSources {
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
	if appendOnly {
		room := maxShardSources - len(old.metadata.sources)
		if room < 1 {
			return ref, false, nil
		}
		if maxNew > room {
			maxNew = room
		}
		dictBudget = hashedRoutingAppendAdmissionBudget(dictBudget, old.metadata.header.rows)
	}
	// When rebuilding an existing shard from scratch after compaction, do not
	// replace it with a truncated prefix if maxNew cannot cover the old shard's
	// original boundary [old.from, old.to]. Once the overlapping replacement
	// window covers >= old.to, any subsequent tail sources beyond old.to may be
	// deferred to a later pass without stalling the unsealed shard.
	if old != nil && !appendOnly {
		minCoverSources := len(windowSources)
		for idx, s := range windowSources {
			if s.history.ToTxNum >= old.metadata.header.to {
				minCoverSources = idx + 1
				break
			}
		}
		if minCoverSources > maxShardSources {
			minCoverSources = maxShardSources
		}
		if maxNew < minCoverSources {
			return ref, false, nil
		}
	}

	collector, err := etl.NewCollector(etl.Options{TempDir: filepath.Join(dir, "etl"), BufferLimit: hashedRoutingETLBufferLimit})
	if err != nil {
		return ref, false, err
	}
	defer collector.Close()

	// Bounded per-batch in-memory dedup map merges hot repeated keys via
	// max(bound) and bitwise OR of bucketMask before flushing to ETL.
	var dedupMu sync.Mutex
	dedupFlushLimit := hashedRoutingDedupFlushEntries
	if f.dedupFlushLimit != nil {
		if lim := f.dedupFlushLimit(); lim >= 1 {
			dedupFlushLimit = lim
		}
	}
	dedup := make(map[[hashedRoutingKeyHashBytes]byte]hashedRoutingDedupValue)
	flushDedupLocked := func() error {
		for kh, v := range dedup {
			if err := collector.PutEncoded(hashedRoutingRecordBytes, 0, func(out, _ []byte) {
				copy(out[:hashedRoutingKeyHashBytes], kh[:])
				binary.BigEndian.PutUint64(out[hashedRoutingKeyHashBytes:hashedRoutingKeyHashBytes+8], v.bound)
				binary.BigEndian.PutUint64(out[hashedRoutingKeyHashBytes+8:hashedRoutingRecordBytes], v.mask)
			}); err != nil {
				return err
			}
		}
		clear(dedup)
		return nil
	}
	mergeBatch := func(batch [][hashedRoutingKeyHashBytes]byte, toTx, bit uint64) error {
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
		batch := make([][hashedRoutingKeyHashBytes]byte, 0, hashedRoutingWorkerBatchKeys)
		err := f.scanSource(scanCtx, dir, s, func(key []byte) error {
			if !f.keyMatch(key) {
				return nil
			}
			batch = append(batch, f.keyHashWith(hasher, key))
			if len(batch) >= hashedRoutingWorkerBatchKeys {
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
	var sourceToTx []uint64
	var mergeOld *hashedRoutingReader
	from, to := ^uint64(0), uint64(0)
	if appendOnly {
		ids = append([][32]byte(nil), old.metadata.sources...)
		if old.metadata.compact != nil {
			sourceToTx = append([]uint64(nil), old.metadata.compact.sourceToTx...)
		} else {
			toTxByID := make(map[[32]byte]uint64, len(windowSources))
			for _, s := range windowSources {
				toTxByID[s.pairID] = s.history.ToTxNum
			}
			sourceToTx = make([]uint64, len(ids))
			for i, id := range ids {
				sourceToTx[i] = toTxByID[id]
			}
		}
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
			if added >= maxNew || len(ids) >= hashedRoutingShardMaxSources {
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
				// so Stage-2 merged coarse segments never deadlock routing.
				if cost > hashedRoutingIdleDictionaryKeys*4 {
					budgetTruncated = true
					continue
				}
				remainingBudget = cost
			}
			srcIdx := len(ids)
			bit := uint64(1) << uint(srcIdx/hashedRoutingBucketSources)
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
			sourceToTx = append(sourceToTx, history.ToTxNum)
			from = min(from, history.FromTxNum)
			to = max(to, history.ToTxNum)
			added++
		}
		if old != nil && !appendOnly && budgetTruncated && (added == 0 || to < old.metadata.header.to) {
			return ref, false, nil
		}
	} else {
		type scanItem struct {
			source accountRoutingHistorySource
			bit    uint64
		}
		var toScan []scanItem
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
			if len(toScan) >= maxNew || baseLen+len(toScan) >= hashedRoutingShardMaxSources {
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
				if cost > hashedRoutingIdleDictionaryKeys*4 {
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
			bit := uint64(1) << uint(srcIdx/hashedRoutingBucketSources)
			toScan = append(toScan, scanItem{source: s, bit: bit})
		}
		if old != nil && !appendOnly && budgetTruncated && (len(toScan) == 0 || toScan[len(toScan)-1].source.history.ToTxNum < old.metadata.header.to) {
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
				return f.buildShard(ctx, dir, sources, windowMin, windowMax, origMaxNew, old, origDictBudget, 1, maxShardSources)
			}
			if err := contextError(ctx); err != nil {
				return ref, false, err
			}
		}
		for _, item := range toScan {
			ids = append(ids, item.source.pairID)
			sourceToTx = append(sourceToTx, item.source.history.ToTxNum)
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
	data, err := os.CreateTemp(filepath.Join(dir, "history"), "."+f.fileStem+"-data-*.tmp")
	if err != nil {
		return ref, false, err
	}
	defer func() { data.Close(); os.Remove(data.Name()) }()
	directory, err := os.CreateTemp(filepath.Join(dir, "history"), "."+f.fileStem+"-directory-*.tmp")
	if err != nil {
		return ref, false, err
	}
	defer func() { directory.Close(); os.Remove(directory.Name()) }()

	useCompact := f.compactMagic != ([8]byte{}) && (compactRoutingV2EnabledForContext(ctx) || (mergeOld != nil && mergeOld.metadata.compact != nil))
	if useCompact {
		pw := newCompactRoutingPageWriter(uint32(len(ids)), bufio.NewWriterSize(data, 1<<20), bufio.NewWriterSize(directory, 64<<10), f.corruptErr)
		cw := &compactRoutingCollapsingWriter{pw: pw, resolver: newCompactRoutingBoundResolver(sourceToTx)}
		merge := &hashedRoutingMerge{
			ctx:        ctx,
			corruptErr: f.corruptErr,
			emit: func(key [hashedRoutingKeyHashBytes]byte, bound, mask uint64) error {
				return cw.put(hashedRoutingKeyHash64(key), min(bound, to), mask)
			},
		}
		if mergeOld != nil {
			merge.old = &hashedRoutingIterator{reader: mergeOld}
		}
		if _, err = loadHistoryETLContext(ctx, collector, merge); err != nil {
			return ref, false, err
		}
		if err = merge.finish(); err != nil {
			return ref, false, err
		}
		if err = cw.finish(); err != nil {
			return ref, false, err
		}
		ref, err = finalizeCompactRoutingFile(ctx, dir, f.kind, f.fileStem, f.compactMagic, ids, sourceToTx, from, to, pw, directory, data, f.corruptErr)
		if err != nil {
			return SegmentRef{}, false, err
		}
		return ref, true, nil
	}

	w := &hashedRoutingPageWriter{
		corruptErr:  f.corruptErr,
		data:        bufio.NewWriterSize(data, 1<<20),
		directories: bufio.NewWriterSize(directory, 64<<10),
		maxTx:       to,
	}
	merge := &hashedRoutingMerge{ctx: ctx, corruptErr: f.corruptErr, emit: w.put}
	if mergeOld != nil {
		merge.old = &hashedRoutingIterator{reader: mergeOld}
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
	h := hashedRoutingHeader{
		sources:     uint32(len(ids)),
		rows:        w.rows,
		pages:       w.pages,
		directories: w.dirPages,
		from:        from,
		to:          to,
	}
	if h.metadataBytes() > hashedRoutingMaxMetadataBytes || h.fileBytes() > hashedRoutingMaxFileBytes {
		return ref, false, nil
	}
	metadata := make([]byte, hashedRoutingHeaderBytes)
	copy(metadata, f.magic[:])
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
		Kind:       f.kind,
		Rows:       h.rows,
		FromTxNum:  from,
		ToTxNum:    to,
		Size:       h.fileBytes(),
		LookupRoot: fmt.Sprintf("sha256:%x", root),
	}
	if _, err = f.decodeHeader(metadata[:hashedRoutingHeaderBytes], ref); err != nil {
		return SegmentRef{}, false, err
	}
	if _, err = f.decodeMetadata(metadata, h); err != nil {
		return SegmentRef{}, false, err
	}

	output, err := os.CreateTemp(filepath.Join(dir, "history"), "."+f.fileStem+"-output-*.tmp")
	if err != nil {
		return ref, false, err
	}
	name := output.Name()
	defer func() { output.Close(); os.Remove(name) }()
	fileHash := sha256.New()
	dst := contextWriter{ctx: ctx, w: io.MultiWriter(output, fileHash)}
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
	ref.Checksum = fmt.Sprintf("sha256:%x", fileHash.Sum(nil))
	ref.Path = fmt.Sprintf("history/%s-%d-%d-%x.route", f.fileStem, from, to, fileHash.Sum(nil))
	ownerScope := pendingOutputScopeFromContext(ctx)
	if outcome, err := installImmutableSnapshotFile(dir, ref.Path, name, ref.Size, ref.Checksum, ownerScope); err != nil {
		if ownerScope == nil && outcome.Created {
			queueOrReclaimUnreferencedBuiltOutcome(ctx, dir, nil, ref, outcome)
		}
		return ref, false, err
	}
	return ref, true, nil
}

func (f *hashedRoutingFamily) checkContext(ctx context.Context, dir string, manifest *Manifest, ref SegmentRef) error {
	r, err := f.open(ctx, dir, ref)
	if err != nil {
		return err
	}
	defer r.Close()
	if _, err := r.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	fileHash := sha256.New()
	if _, err := copyHistoryRoutingPooled(fileHash, contextReader{ctx: ctx, r: r.file}); err != nil {
		return err
	}
	if fmt.Sprintf("sha256:%x", fileHash.Sum(nil)) != ref.Checksum {
		return f.corruptErr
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
			return f.corruptErr
		}
		bit := uint64(1) << uint(srcIdx/hashedRoutingBucketSources)
		// Independent full dictionary walk (no range/fence skipping) so strict
		// verification proves selective builders never omit a matching key.
		return iterateHistoryRoutingSourceKeys(ctx, dir, history, accessor, func(key []byte) error {
			if !f.keyMatch(key) {
				return nil
			}
			h := f.keyHash(key)
			return collector.PutEncoded(hashedRoutingRecordBytes, 0, func(out, _ []byte) {
				copy(out[:hashedRoutingKeyHashBytes], h[:])
				binary.BigEndian.PutUint64(out[hashedRoutingKeyHashBytes:hashedRoutingKeyHashBytes+8], history.ToTxNum)
				binary.BigEndian.PutUint64(out[hashedRoutingKeyHashBytes+8:hashedRoutingRecordBytes], bit)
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
	it := &hashedRoutingIterator{reader: r}
	var current [hashedRoutingKeyHashBytes]byte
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
	if r.metadata.compact != nil {
		var haveWant bool
		var wantHash, wantBoundAcc, wantMaskAcc uint64
		verifyWant := func() error {
			if !haveWant {
				return nil
			}
			for present && hashedRoutingKeyHash64(current) < wantHash {
				if err := advance(); err != nil {
					return err
				}
			}
			if !present || hashedRoutingKeyHash64(current) != wantHash || bound < wantBoundAcc || (mask&wantMaskAcc) != wantMaskAcc {
				return f.corruptErr
			}
			haveWant = false
			return nil
		}
		checker := &hashedRoutingMerge{ctx: ctx, corruptErr: f.corruptErr, emit: func(key [hashedRoutingKeyHashBytes]byte, wantBound, wantMask uint64) error {
			kh := hashedRoutingKeyHash64(key)
			if haveWant && kh == wantHash {
				if wantBound > wantBoundAcc {
					wantBoundAcc = wantBound
				}
				wantMaskAcc |= wantMask
				return nil
			}
			if err := verifyWant(); err != nil {
				return err
			}
			haveWant, wantHash, wantBoundAcc, wantMaskAcc = true, kh, wantBound, wantMask
			return nil
		}}
		if _, err := loadHistoryETLContext(ctx, collector, checker); err != nil {
			return err
		}
		if err := checker.finish(); err != nil {
			return err
		}
		if err := verifyWant(); err != nil {
			return err
		}
		for present {
			if err := advance(); err != nil {
				return err
			}
		}
		return contextError(ctx)
	}
	checker := &hashedRoutingMerge{ctx: ctx, corruptErr: f.corruptErr, emit: func(key [hashedRoutingKeyHashBytes]byte, wantBound, wantMask uint64) error {
		for present && bytes.Compare(current[:], key[:]) < 0 {
			if err := advance(); err != nil {
				return err
			}
		}
		if !present || current != key || bound < wantBound || (mask&wantMask) != wantMask {
			return f.corruptErr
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

func (f *hashedRoutingFamily) refreshContext(ctx context.Context, dir string, busy bool) (bool, error) {
	failedCleanup := &deferredFailedOutputCleanup{dir: dir}
	defer failedCleanup.Run()
	maybeDrainSaturatedAbandonedOutputs(dir)

	if !historyReadLeaseGate.TryRLock() {
		return false, nil
	}
	defer historyReadLeaseGate.RUnlock()
	ctx = withDeferredFailedOutputCleanup(ctx, failedCleanup)
	manifest, err := loadProductionManifestReadOnly(dir)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	manifest = manifestLookupView(manifest)
	shards := f.shards(manifest)
	// Avoid bootstrapping brand-new shards during busy historical sync catch-up;
	// once idle (or after initial shards exist) backfill and tail updates run
	// under the normal heavy-routing fair-share budget.
	if busy && len(shards) == 0 {
		return false, nil
	}
	coveredSets := make([]map[[32]byte]uint16, len(shards))
	for i, shard := range shards {
		r, err := f.open(ctx, dir, shard)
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
	maxNew := hashedRoutingIdleMaxNewSources
	dictBudget := hashedRoutingIdleDictionaryKeys
	if busy {
		maxNew = hashedRoutingBusyMaxNewSources
		dictBudget = hashedRoutingBusyDictionaryKeys
	}
	policy := defaultHashedRoutingShardPolicy()
	if f.defaultPolicy != nil {
		policy = f.defaultPolicy()
	}
	ctx, releasePending := withPendingOutputScope(ctx, dir)
	pendingScope := pendingOutputScopeFromContext(ctx)
	defer releasePending()
	cleanupCreated := func() {
		created := pendingScope.ReleaseForCleanup()
		failedCleanup.AddCandidates(manifest, created...)
	}
	ref, built, err := f.buildWithPolicy(ctx, dir, manifest, maxNew, dictBudget, policy, !busy)
	if err != nil {
		cleanupCreated()
		return false, err
	}
	if !built {
		return false, nil
	}
	if err := contextError(ctx); err != nil {
		cleanupCreated()
		return false, err
	}
	if _, err := NewAggregator(dir).integrateWithPhysicalCheck(manifest.VisibleTxStart, manifest.VisibleTxEnd, []SegmentRef{ref}); err != nil {
		if !isManifestPostRenameSyncError(err) {
			cleanupCreated()
		} else {
			releasePending()
		}
		return false, err
	}
	return true, nil
}
