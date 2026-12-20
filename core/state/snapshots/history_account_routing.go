package snapshots

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

const (
	accountRoutingHeaderBytes             = 64
	accountRoutingPageBytes               = 4096
	accountRoutingKeyBytes                = 21
	accountRoutingRecordBytes             = accountRoutingKeyBytes + 8  // v1: key(21) + maxTxNum(8) = 29B
	accountRoutingRecordBytesV2           = accountRoutingKeyBytes + 16 // v2: key(21) + maxTxNum(8) + bucketMask(8) = 37B
	accountRoutingDirectoryEntryBytes     = accountRoutingKeyBytes + sha256.Size
	accountRoutingPageRecords             = accountRoutingPageBytes / accountRoutingRecordBytes   // v1: 141
	accountRoutingPageRecordsV2           = accountRoutingPageBytes / accountRoutingRecordBytesV2 // v2: 110
	accountRoutingDirectoryEntries        = accountRoutingPageBytes / accountRoutingDirectoryEntryBytes
	accountRoutingBucketSources           = 32 // 64 bits * 32 = 2048 sources
	accountRoutingVersionV1               = uint8(1)
	accountRoutingVersionV2               = uint8(2)
	accountRoutingVersionV3               = uint8(3)
	accountRoutingMaxRows                 = uint64(1 << 30)
	accountRoutingMaxMetadataBytes        = 16 << 20
	accountRoutingMaxFileBytes            = uint64(64 << 30)
	accountRoutingNewDictionaryKeys       = uint64(8_000_000)
	accountRoutingExpandedDictionaryKeys  = uint64(16_000_000)
	accountRoutingExpansionMinRows        = uint64(128_000_000)
	accountRoutingShardMaxSources         = 64 * accountRoutingBucketSources // 2048
	accountRoutingShardTargetRows         = uint64(25_000_000)
	accountRoutingShardTargetBytes        = uint64(512 << 20)
	accountRoutingTailShardMaxNewSources  = 256
	accountRoutingTailShardDictionaryKeys = uint64(32_000_000)
	accountRoutingIdleMaxNewSources       = accountRoutingShardMaxSources
	accountRoutingIdleDictionaryKeys      = uint64(256_000_000)
	accountRoutingETLBufferLimit          = 128 << 20
	accountRoutingDedupFlushEntries       = 1_000_000
	accountRoutingIdleWorkers             = 4
	accountRoutingWorkerBatchKeys         = 4096
	accountRoutingSharedMetadataEntries   = 128
	accountRoutingV2VersionCacheEntries   = 512
)

var accountRoutingMagic = [8]byte{'G', 'T', 'A', 'C', 'R', 'T', '0', '1'}
var accountRoutingMagicV2 = [8]byte{'G', 'T', 'A', 'C', 'R', 'T', '0', '2'}
var errAccountRoutingCorrupt = errors.New("snapshots: corrupt account history routing index")
var accountRoutingDedupFlushLimit = accountRoutingDedupFlushEntries

type accountRoutingHeader struct {
	version                            uint8
	sources                            uint32
	rows, pages, directories, from, to uint64
}

func (h accountRoutingHeader) recordBytes() uint64 {
	if h.version == accountRoutingVersionV2 {
		return accountRoutingRecordBytesV2
	}
	return accountRoutingRecordBytes
}
func (h accountRoutingHeader) pageRecords() uint64 {
	if h.version == accountRoutingVersionV2 {
		return accountRoutingPageRecordsV2
	}
	return accountRoutingPageRecords
}
func (h accountRoutingHeader) metadataBytes() uint64 {
	return accountRoutingHeaderBytes + uint64(h.sources)*32 + h.directories*accountRoutingDirectoryEntryBytes
}
func (h accountRoutingHeader) fileBytes() uint64 {
	return h.metadataBytes() + (h.directories+h.pages)*accountRoutingPageBytes
}

func accountRoutingValidBucketMask(sources uint32) uint64 {
	if sources == 0 {
		return 0
	}
	buckets := (uint64(sources) + accountRoutingBucketSources - 1) / accountRoutingBucketSources
	if buckets >= 64 {
		return ^uint64(0)
	}
	return (uint64(1) << buckets) - 1
}

type accountRoutingMetadata struct {
	header  accountRoutingHeader
	raw     []byte
	covered map[[32]byte]uint16
	compact *compactRoutingMetadata
}

func (m *accountRoutingMetadata) sourceID(i uint32) [32]byte {
	if m.compact != nil {
		return m.compact.sources[i]
	}
	var id [32]byte
	off := accountRoutingHeaderBytes + uint64(i)*32
	copy(id[:], m.raw[off:off+32])
	return id
}

// verifiedAccountRoutingV2Cache caches verified v2/v3 shard LookupRoot digests
// and exact versions so idle upgrade scans cost zero syscalls once upgraded.
var verifiedAccountRoutingV2Cache struct {
	sync.Mutex
	entries map[string]uint8
	order   []string
}

func isVerifiedAccountRoutingV2(lookupRoot string) bool {
	_, ok := verifiedAccountRoutingVersion(lookupRoot)
	return ok
}

func verifiedAccountRoutingVersion(lookupRoot string) (uint8, bool) {
	if lookupRoot == "" {
		return 0, false
	}
	verifiedAccountRoutingV2Cache.Lock()
	ver, ok := verifiedAccountRoutingV2Cache.entries[lookupRoot]
	verifiedAccountRoutingV2Cache.Unlock()
	return ver, ok
}

func markVerifiedAccountRoutingV2(lookupRoot string) {
	markVerifiedAccountRoutingVersion(lookupRoot, accountRoutingVersionV2)
}

func markVerifiedAccountRoutingVersion(lookupRoot string, ver uint8) {
	if lookupRoot == "" || ver < accountRoutingVersionV2 {
		return
	}
	verifiedAccountRoutingV2Cache.Lock()
	defer verifiedAccountRoutingV2Cache.Unlock()
	if verifiedAccountRoutingV2Cache.entries == nil {
		verifiedAccountRoutingV2Cache.entries = make(map[string]uint8)
	}
	if _, exists := verifiedAccountRoutingV2Cache.entries[lookupRoot]; exists {
		verifiedAccountRoutingV2Cache.entries[lookupRoot] = ver
		return
	}
	for len(verifiedAccountRoutingV2Cache.order) >= accountRoutingV2VersionCacheEntries {
		oldest := verifiedAccountRoutingV2Cache.order[0]
		verifiedAccountRoutingV2Cache.order = verifiedAccountRoutingV2Cache.order[1:]
		delete(verifiedAccountRoutingV2Cache.entries, oldest)
	}
	verifiedAccountRoutingV2Cache.entries[lookupRoot] = ver
	verifiedAccountRoutingV2Cache.order = append(verifiedAccountRoutingV2Cache.order, lookupRoot)
}

func clearVerifiedAccountRoutingV2Cache() {
	verifiedAccountRoutingV2Cache.Lock()
	clear(verifiedAccountRoutingV2Cache.entries)
	verifiedAccountRoutingV2Cache.order = nil
	verifiedAccountRoutingV2Cache.Unlock()
}

// accountRoutingShardVersion inspects a shard's format version (1 or 2).
// Verified v2 LookupRoots are memoized in memory so repeated checks cost 0 syscalls.
func accountRoutingShardVersion(ctx context.Context, dir string, ref SegmentRef) (uint8, error) {
	if err := contextError(ctx); err != nil {
		return 0, err
	}
	if ver, ok := verifiedAccountRoutingVersion(ref.LookupRoot); ok {
		return ver, nil
	}
	if digestHex, ok := snapshotChecksumDigest(ref.LookupRoot); ok && len(digestHex) == 64 {
		if digest, ok := decodeHex32(digestHex); ok {
			if meta := getSharedAccountRoutingMetadata(digest); meta != nil {
				if meta.header.version >= accountRoutingVersionV2 {
					markVerifiedAccountRoutingVersion(ref.LookupRoot, meta.header.version)
					return meta.header.version, nil
				}
				return accountRoutingVersionV1, nil
			}
		}
	}
	if err := validateSegmentRef(ref); err != nil {
		return 0, err
	}
	f, err := os.Open(filepath.Join(dir, ref.Path))
	if err != nil {
		return 0, err
	}
	var magic [8]byte
	_, readErr := io.ReadFull(f, magic[:])
	closeErr := f.Close()
	if readErr != nil {
		return 0, readErr
	}
	if closeErr != nil {
		return 0, closeErr
	}
	switch {
	case bytes.Equal(magic[:], accountRoutingMagicV3[:]):
		markVerifiedAccountRoutingVersion(ref.LookupRoot, accountRoutingVersionV3)
		return accountRoutingVersionV3, nil
	case bytes.Equal(magic[:], accountRoutingMagicV2[:]):
		markVerifiedAccountRoutingVersion(ref.LookupRoot, accountRoutingVersionV2)
		return accountRoutingVersionV2, nil
	case bytes.Equal(magic[:], accountRoutingMagic[:]):
		return accountRoutingVersionV1, nil
	default:
		return 0, errAccountRoutingCorrupt
	}
}

func decodeHex32(s string) ([32]byte, bool) {
	var out [32]byte
	if len(s) != 64 {
		return out, false
	}
	for i := 0; i < 32; i++ {
		hi, ok1 := fromHexNibble(s[2*i])
		lo, ok2 := fromHexNibble(s[2*i+1])
		if !ok1 || !ok2 {
			return [32]byte{}, false
		}
		out[i] = (hi << 4) | lo
	}
	return out, true
}

func fromHexNibble(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	default:
		return 0, false
	}
}

type accountRoutingMetadataCacheEntry struct {
	digest [32]byte
	value  *accountRoutingMetadata
	charge int
}

var sharedAccountRoutingMetadata struct {
	sync.Mutex
	entries    map[[32]byte]accountRoutingMetadataCacheEntry
	order      [][32]byte
	bytes      int
	maxEntries int
	maxBytes   int
}

func sharedAccountRoutingMetadataLimitsLocked() (int, int) {
	maxEntries := sharedAccountRoutingMetadata.maxEntries
	if maxEntries <= 0 {
		maxEntries = accountRoutingSharedMetadataEntries
	}
	maxBytes := sharedAccountRoutingMetadata.maxBytes
	if maxBytes <= 0 {
		maxBytes = systemHistoryRoutingMaxBytes
	}
	return maxEntries, maxBytes
}

func resizeSharedAccountRoutingMetadata(maxEntries, maxBytes int) {
	sharedAccountRoutingMetadata.Lock()
	defer sharedAccountRoutingMetadata.Unlock()
	sharedAccountRoutingMetadata.maxEntries = maxEntries
	sharedAccountRoutingMetadata.maxBytes = maxBytes
	limEntries, limBytes := sharedAccountRoutingMetadataLimitsLocked()
	for (len(sharedAccountRoutingMetadata.order) > limEntries || sharedAccountRoutingMetadata.bytes > limBytes) && len(sharedAccountRoutingMetadata.order) > 0 {
		oldest := sharedAccountRoutingMetadata.order[0]
		sharedAccountRoutingMetadata.order = sharedAccountRoutingMetadata.order[1:]
		if old, ok := sharedAccountRoutingMetadata.entries[oldest]; ok {
			sharedAccountRoutingMetadata.bytes -= old.charge
			delete(sharedAccountRoutingMetadata.entries, oldest)
		}
	}
	heapCacheAccountRoutingGauge.Update(int64(sharedAccountRoutingMetadata.bytes))
}

func getSharedAccountRoutingMetadata(digest [32]byte) *accountRoutingMetadata {
	sharedAccountRoutingMetadata.Lock()
	defer sharedAccountRoutingMetadata.Unlock()
	if entry, ok := sharedAccountRoutingMetadata.entries[digest]; ok {
		return entry.value
	}
	return nil
}

func putSharedAccountRoutingMetadata(digest [32]byte, meta *accountRoutingMetadata, charge int) {
	if meta == nil {
		return
	}
	sharedAccountRoutingMetadata.Lock()
	defer sharedAccountRoutingMetadata.Unlock()
	limEntries, limBytes := sharedAccountRoutingMetadataLimitsLocked()
	if charge > limBytes {
		return
	}
	if sharedAccountRoutingMetadata.entries == nil {
		sharedAccountRoutingMetadata.entries = make(map[[32]byte]accountRoutingMetadataCacheEntry)
	}
	if _, exists := sharedAccountRoutingMetadata.entries[digest]; exists {
		return
	}
	for (len(sharedAccountRoutingMetadata.order) >= limEntries || sharedAccountRoutingMetadata.bytes+charge > limBytes) && len(sharedAccountRoutingMetadata.order) > 0 {
		oldest := sharedAccountRoutingMetadata.order[0]
		sharedAccountRoutingMetadata.order = sharedAccountRoutingMetadata.order[1:]
		if old, ok := sharedAccountRoutingMetadata.entries[oldest]; ok {
			sharedAccountRoutingMetadata.bytes -= old.charge
			delete(sharedAccountRoutingMetadata.entries, oldest)
		}
	}
	sharedAccountRoutingMetadata.entries[digest] = accountRoutingMetadataCacheEntry{digest: digest, value: meta, charge: charge}
	sharedAccountRoutingMetadata.order = append(sharedAccountRoutingMetadata.order, digest)
	sharedAccountRoutingMetadata.bytes += charge
	heapCacheAccountRoutingGauge.Update(int64(sharedAccountRoutingMetadata.bytes))
}

type accountRoutingCachedPage struct {
	index uint64
	raw   []byte
}
type accountHistoryRoutingReader struct {
	file               *os.File
	metadata           *accountRoutingMetadata
	directories, pages []accountRoutingCachedPage
}

func accountRoutingKey(key []byte) bool {
	return len(key) == accountRoutingKeyBytes && (key[0] == byte(rawdb.StateFlatDomainAccountLatest) || key[0] == byte(rawdb.StateFlatDomainKVGeneration))
}
func accountRoutingQuery(q StateHistoryQuery) bool {
	return q.FlatDomain == rawdb.StateFlatDomainAccountLatest || q.FlatDomain == rawdb.StateFlatDomainKVGeneration
}

func accountRoutingRef(manifest *Manifest, from, to uint64) (SegmentRef, bool) {
	return manifestAccountRoutingRef(manifest, from, to)
}

func accountRoutingShards(manifest *Manifest) []SegmentRef {
	if manifest == nil {
		return nil
	}
	if rows, ok := manifestAccountRoutingRows(manifest); ok {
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
		if ref.Kind == SegmentAccountHistoryRouting {
			out = append(out, ref)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].FromTxNum < out[j].FromTxNum })
	return out
}

func accountRoutingOverlappingShards(manifest *Manifest, from, to uint64) []SegmentRef {
	if manifest == nil || to < from {
		return nil
	}
	if rows, ok := manifestAccountRoutingRows(manifest); ok {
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
	shards := accountRoutingShards(manifest)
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

type accountRoutingBound struct {
	bound uint64
	mask  uint64
	found bool
}

type accountRoutingShardReader struct {
	ref        SegmentRef
	reader     accountHistoryRoutingLookup
	openErr    error
	bounds     map[string]accountRoutingBound
	lookupErrs map[string]error
}

type accountRoutingProbeKey struct {
	keyStr string
	key    []byte
}

// waveAccountRouting lazily opens and probes SegmentAccountHistoryRouting shards
// on demand in chronological waves, caching open borrows and per-key probe results
// for the lifetime of one request.
type waveAccountRouting struct {
	dir      string
	immCache *ImmutableReadCache
	shards   []accountRoutingShardReader
	opened   []bool
}

func newWaveAccountRouting(dir string, immCache *ImmutableReadCache, refs []SegmentRef) *waveAccountRouting {
	if len(refs) == 0 {
		return nil
	}
	w := &waveAccountRouting{
		dir:      dir,
		immCache: immCache,
		shards:   make([]accountRoutingShardReader, len(refs)),
		opened:   make([]bool, len(refs)),
	}
	for i, ref := range refs {
		w.shards[i].ref = ref
	}
	return w
}

func (w *waveAccountRouting) Close() error {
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

func (w *waveAccountRouting) overlappingRange(minTx, maxTx uint64) (int, int) {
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

func (w *waveAccountRouting) subSet(lo, hi int) *accountHistoryRoutingSet {
	if w == nil || lo >= hi {
		return nil
	}
	return &accountHistoryRoutingSet{shards: w.shards[lo:hi]}
}

func (w *waveAccountRouting) needsWork(idx int, keys []accountRoutingProbeKey) bool {
	if !w.opened[idx] {
		return true
	}
	shard := &w.shards[idx]
	if shard.openErr != nil || shard.reader == nil {
		return false
	}
	for _, k := range keys {
		if _, ok := shard.bounds[k.keyStr]; ok {
			continue
		}
		if _, failed := shard.lookupErrs[k.keyStr]; failed {
			continue
		}
		return true
	}
	return false
}

func (w *waveAccountRouting) openAndProbeShard(ctx context.Context, idx int, keys []accountRoutingProbeKey) {
	if err := contextError(ctx); err != nil {
		return
	}
	shard := &w.shards[idx]
	if !w.opened[idx] {
		w.opened[idx] = true
		var (
			r   accountHistoryRoutingLookup
			err error
		)
		if w.immCache != nil {
			r, err = w.immCache.acquireAccountRouting(ctx, w.dir, shard.ref)
		} else {
			var direct *accountHistoryRoutingReader
			direct, err = openAccountHistoryRouting(ctx, w.dir, shard.ref)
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
	for _, k := range keys {
		if err := contextError(ctx); err != nil {
			return
		}
		if _, ok := shard.bounds[k.keyStr]; ok {
			continue
		}
		if _, failed := shard.lookupErrs[k.keyStr]; failed {
			continue
		}
		_, _, _, _ = shard.lookupKey(ctx, k.keyStr, k.key)
	}
}

// accountHistoryRoutingSet manages all non-overlapping SegmentAccountHistoryRouting
// shards intersecting a query's [fromTxNum, toTxNum] window. Each shard's key
// lookup is performed lazily on first covered source in that shard and memoized
// for the remainder of the query.
type accountHistoryRoutingSet struct {
	shards []accountRoutingShardReader
}

func openAccountHistoryRoutingSet(ctx context.Context, dir string, manifest *Manifest, fromTxNum, toTxNum uint64, immCache *ImmutableReadCache) (*accountHistoryRoutingSet, error) {
	refs := accountRoutingOverlappingShards(manifest, fromTxNum, toTxNum)
	if len(refs) == 0 {
		return nil, nil
	}
	set := &accountHistoryRoutingSet{
		shards: make([]accountRoutingShardReader, len(refs)),
	}
	for i, ref := range refs {
		set.shards[i].ref = ref
	}
	openOne := func(openCtx context.Context, i int) error {
		ref := refs[i]
		var (
			r   accountHistoryRoutingLookup
			err error
		)
		if immCache != nil {
			r, err = immCache.acquireAccountRouting(openCtx, dir, ref)
		} else {
			var direct *accountHistoryRoutingReader
			direct, err = openAccountHistoryRouting(openCtx, dir, ref)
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

func (s *accountHistoryRoutingSet) Close() error {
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

func (s *accountHistoryRoutingSet) shardForHistory(h SegmentRef) *accountRoutingShardReader {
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

func (s *accountHistoryRoutingSet) canSkip(ctx context.Context, h SegmentRef, pairID [32]byte, fromTxNum uint64, key []byte) (bool, error) {
	shard := s.shardForHistory(h)
	if shard == nil {
		return false, nil
	}
	if shard.openErr != nil {
		return false, shard.openErr
	}
	if shard.reader == nil {
		return false, nil
	}
	sourceIdx, ok := shard.reader.coveredSourceIndex(pairID)
	if !ok {
		return false, nil
	}
	bound, mask, found, err := shard.lookupKey(ctx, string(key), key)
	if err != nil {
		return false, err
	}
	if !found || fromTxNum > bound || h.FromTxNum > bound {
		return true, nil
	}
	if bucket := uint(sourceIdx) / accountRoutingBucketSources; bucket < 64 && mask&(uint64(1)<<bucket) == 0 {
		return true, nil
	}
	return false, nil
}

func (shard *accountRoutingShardReader) lookupKey(ctx context.Context, keyStr string, key []byte) (uint64, uint64, bool, error) {
	if shard.openErr != nil {
		return 0, 0, false, shard.openErr
	}
	if shard.lookupErrs != nil {
		if err, failed := shard.lookupErrs[keyStr]; failed {
			return 0, 0, false, err
		}
	}
	if shard.bounds == nil {
		shard.bounds = make(map[string]accountRoutingBound)
	}
	cached, ok := shard.bounds[keyStr]
	if !ok {
		bound, mask, found, err := shard.reader.lookup(ctx, key)
		if err != nil {
			if contextError(ctx) == nil {
				if shard.lookupErrs == nil {
					shard.lookupErrs = make(map[string]error)
				}
				shard.lookupErrs[keyStr] = err
			}
			return 0, 0, false, err
		}
		cached = accountRoutingBound{bound: bound, mask: mask, found: found}
		shard.bounds[keyStr] = cached
	}
	return cached.bound, cached.mask, cached.found, nil
}

// accountShardScanCursor avoids repeated binary searches, string conversions,
// and map lookups when scanning tx-sorted history segments for a single key.
type accountShardScanCursor struct {
	set         *accountHistoryRoutingSet
	keyStr      string
	key         []byte
	sorted      bool
	deferErrors bool
	shardIdx    int
	boundIdx    int // shardIdx + 1 for which bound/mask/found are populated; 0 = unset
	boundErrIdx int // shardIdx + 1 for which a deferred lookup error was observed; 0 = unset
	bound       uint64
	mask        uint64
	found       bool
}

func (s *accountHistoryRoutingSet) newScanCursor(key []byte, sortedByTx bool) accountShardScanCursor {
	return accountShardScanCursor{
		set:    s,
		keyStr: string(key),
		key:    key,
		sorted: sortedByTx,
	}
}

func (c *accountShardScanCursor) canSkip(ctx context.Context, h SegmentRef, pairID [32]byte, fromTxNum uint64) (bool, error) {
	if c.set == nil || len(c.set.shards) == 0 {
		return false, nil
	}
	var shard *accountRoutingShardReader
	var idx int
	if c.sorted {
		for c.shardIdx < len(c.set.shards) && c.set.shards[c.shardIdx].ref.ToTxNum < h.FromTxNum {
			c.shardIdx++
		}
		if c.shardIdx >= len(c.set.shards) {
			return false, nil
		}
		cand := &c.set.shards[c.shardIdx]
		if cand.ref.FromTxNum > h.FromTxNum || cand.ref.ToTxNum < h.ToTxNum {
			return false, nil
		}
		shard, idx = cand, c.shardIdx
	} else {
		i := sort.Search(len(c.set.shards), func(i int) bool { return c.set.shards[i].ref.ToTxNum >= h.FromTxNum })
		if i == len(c.set.shards) {
			return false, nil
		}
		cand := &c.set.shards[i]
		if cand.ref.FromTxNum > h.FromTxNum || cand.ref.ToTxNum < h.ToTxNum {
			return false, nil
		}
		shard, idx = cand, i
	}
	if shard.openErr != nil {
		if c.deferErrors {
			return false, nil
		}
		return false, shard.openErr
	}
	if shard.reader == nil {
		return false, nil
	}
	sourceIdx, ok := shard.reader.coveredSourceIndex(pairID)
	if !ok {
		return false, nil
	}
	if c.deferErrors && c.boundErrIdx == idx+1 {
		return false, nil
	}
	if c.boundIdx != idx+1 {
		bound, mask, found, err := shard.lookupKey(ctx, c.keyStr, c.key)
		if err != nil {
			if c.deferErrors && contextError(ctx) == nil {
				c.boundErrIdx = idx + 1
				return false, nil
			}
			return false, err
		}
		c.bound, c.mask, c.found, c.boundIdx = bound, mask, found, idx+1
	}
	if !c.found || fromTxNum > c.bound || h.FromTxNum > c.bound {
		return true, nil
	}
	if bucket := uint(sourceIdx) / accountRoutingBucketSources; bucket < 64 && c.mask&(uint64(1)<<bucket) == 0 {
		return true, nil
	}
	return false, nil
}

func (r *accountHistoryRoutingReader) coveredSource(id [32]byte) bool {
	_, ok := r.coveredSourceIndex(id)
	return ok
}

func (r *accountHistoryRoutingReader) coveredSourceIndex(id [32]byte) (uint16, bool) {
	if r == nil || r.metadata == nil {
		return 0, false
	}
	idx, ok := r.metadata.covered[id]
	return idx, ok
}

func openAccountHistoryRouting(ctx context.Context, dir string, ref SegmentRef) (reader *accountHistoryRoutingReader, err error) {
	if err = contextError(ctx); err != nil {
		return nil, err
	}
	if ref.Kind != SegmentAccountHistoryRouting || ref.normalizedDataset() != SegmentDatasetStateDomainChange || ref.Size < accountRoutingHeaderBytes || ref.Size > accountRoutingMaxFileBytes || ref.LookupRoot == "" {
		return nil, errAccountRoutingCorrupt
	}
	if err = validateSegmentRef(ref); err != nil {
		return nil, err
	}
	f, _, _, _, stat, err := openSnapshotRegularFileStrict(dir, ref.Path)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			f.Close()
		}
	}()
	if stat.Size() != int64(ref.Size) {
		return nil, errAccountRoutingCorrupt
	}
	var header [accountRoutingHeaderBytes]byte
	r := contextReaderAt{ctx: ctx, r: f}
	if _, err = r.ReadAt(header[:], 0); err != nil {
		return nil, err
	}
	if bytes.Equal(header[:8], accountRoutingMagicV3[:]) {
		ch, err := decodeCompactRoutingHeader(header[:], accountRoutingMagicV3, ref, errAccountRoutingCorrupt)
		if err != nil {
			return nil, err
		}
		raw := make([]byte, ch.metadataBytes())
		if _, err = r.ReadAt(raw, 0); err != nil {
			return nil, err
		}
		digest := sha256.Sum256(raw)
		if fmt.Sprintf("sha256:%x", digest) != ref.LookupRoot {
			return nil, errAccountRoutingCorrupt
		}
		if err = contextError(ctx); err != nil {
			return nil, err
		}
		meta := getSharedAccountRoutingMetadata(digest)
		if meta == nil {
			cm, err := decodeCompactRoutingMetadata(raw, ch, errAccountRoutingCorrupt)
			if err != nil {
				return nil, err
			}
			meta = &accountRoutingMetadata{
				header: accountRoutingHeader{
					version:     accountRoutingVersionV3,
					sources:     ch.sources,
					rows:        ch.rows,
					pages:       ch.pages,
					directories: ch.directories,
					from:        ch.from,
					to:          ch.to,
				},
				raw:     raw,
				covered: cm.sourceIndex,
				compact: cm,
			}
			putSharedAccountRoutingMetadata(digest, meta, len(raw)+len(meta.covered)*128)
		}
		markVerifiedAccountRoutingVersion(ref.LookupRoot, accountRoutingVersionV3)
		return &accountHistoryRoutingReader{file: f, metadata: meta}, nil
	}
	h, err := decodeAccountRoutingHeader(header[:], ref)
	if err != nil {
		return nil, err
	}
	raw := make([]byte, h.metadataBytes())
	if _, err = r.ReadAt(raw, 0); err != nil {
		return nil, err
	}
	digest := sha256.Sum256(raw)
	if fmt.Sprintf("sha256:%x", digest) != ref.LookupRoot {
		return nil, errAccountRoutingCorrupt
	}
	if err = contextError(ctx); err != nil {
		return nil, err
	}
	meta := getSharedAccountRoutingMetadata(digest)
	if meta == nil {
		meta, err = decodeAccountRoutingMetadata(raw, h)
		if err != nil {
			return nil, err
		}
		// Only immutable metadata is retained. Current metadata bytes are read
		// and hashed again on every open; data/inner-directory pages are local.
		putSharedAccountRoutingMetadata(digest, meta, len(raw)+len(meta.covered)*128)
	}
	if meta.header.version == accountRoutingVersionV2 {
		markVerifiedAccountRoutingV2(ref.LookupRoot)
	}
	return &accountHistoryRoutingReader{file: f, metadata: meta}, nil
}

func decodeAccountRoutingHeader(raw []byte, ref SegmentRef) (h accountRoutingHeader, err error) {
	if len(raw) != accountRoutingHeaderBytes || binary.BigEndian.Uint32(raw[8:12]) != 1 || !bytes.Equal(raw[56:64], make([]byte, 8)) {
		return h, errAccountRoutingCorrupt
	}
	var version uint8
	switch {
	case bytes.Equal(raw[:8], accountRoutingMagic[:]):
		version = accountRoutingVersionV1
	case bytes.Equal(raw[:8], accountRoutingMagicV2[:]):
		version = accountRoutingVersionV2
	default:
		return h, errAccountRoutingCorrupt
	}
	h = accountRoutingHeader{
		version:     version,
		sources:     binary.BigEndian.Uint32(raw[12:16]),
		rows:        binary.BigEndian.Uint64(raw[16:24]),
		pages:       binary.BigEndian.Uint64(raw[24:32]),
		directories: binary.BigEndian.Uint64(raw[32:40]),
		from:        binary.BigEndian.Uint64(raw[40:48]),
		to:          binary.BigEndian.Uint64(raw[48:56]),
	}
	maxSources := uint32(systemHistoryRoutingMaxSources)
	if h.version == accountRoutingVersionV2 {
		maxSources = accountRoutingShardMaxSources
	}
	if h.sources == 0 || h.sources > maxSources || h.rows > accountRoutingMaxRows ||
		h.pages != ceilDiv(h.rows, h.pageRecords()) ||
		h.directories != ceilDiv(h.pages, accountRoutingDirectoryEntries) ||
		h.metadataBytes() > accountRoutingMaxMetadataBytes ||
		h.fileBytes() > accountRoutingMaxFileBytes ||
		h.fileBytes() != ref.Size ||
		h.rows != ref.Rows || h.from != ref.FromTxNum || h.to != ref.ToTxNum || h.to < h.from {
		return h, errAccountRoutingCorrupt
	}
	return h, nil
}

func decodeAccountRoutingMetadata(raw []byte, h accountRoutingHeader) (*accountRoutingMetadata, error) {
	if uint64(len(raw)) != h.metadataBytes() {
		return nil, errAccountRoutingCorrupt
	}
	m := &accountRoutingMetadata{header: h, raw: raw, covered: make(map[[32]byte]uint16, h.sources)}
	for i := uint32(0); i < h.sources; i++ {
		var id [32]byte
		copy(id[:], raw[accountRoutingHeaderBytes+int(i)*32:])
		if _, exists := m.covered[id]; exists {
			return nil, errAccountRoutingCorrupt
		}
		// v2 enforces sources <= accountRoutingShardMaxSources (2048). Clamp
		// defensively for any legacy v1 shard with > 65535 sources so uint16
		// never overflows; v1 lookup always returns all-ones bucketMask anyway.
		idx := uint16(min(i, uint32(math.MaxUint16)))
		m.covered[id] = idx
	}
	var previous []byte
	for i := uint64(0); i < h.directories; i++ {
		entry := m.rootEntry(i)
		if !accountRoutingKey(entry[:21]) || previous != nil && bytes.Compare(previous, entry[:21]) >= 0 {
			return nil, errAccountRoutingCorrupt
		}
		previous = entry[:21]
	}
	return m, nil
}
func (m *accountRoutingMetadata) rootEntry(i uint64) []byte {
	off := accountRoutingHeaderBytes + uint64(m.header.sources)*32 + i*accountRoutingDirectoryEntryBytes
	return m.raw[off : off+accountRoutingDirectoryEntryBytes]
}

func (r *accountHistoryRoutingReader) Close() error {
	if r == nil || r.file == nil {
		return nil
	}
	err := r.file.Close()
	r.file = nil
	r.pages = nil
	r.directories = nil
	return err
}
func cacheAccountRoutingPage(cache *[]accountRoutingCachedPage, index uint64, raw []byte) {
	if len(*cache) == 8 {
		copy(*cache, (*cache)[1:])
		*cache = (*cache)[:7]
	}
	*cache = append(*cache, accountRoutingCachedPage{index, raw})
}
func findAccountRoutingPage(cache []accountRoutingCachedPage, index uint64) []byte {
	for _, p := range cache {
		if p.index == index {
			return p.raw
		}
	}
	return nil
}

func (r *accountHistoryRoutingReader) directory(ctx context.Context, index uint64) ([]byte, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	h := r.metadata.header
	if index >= h.directories {
		return nil, errAccountRoutingCorrupt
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
		if err := validateCompactRoutingDirectoryPage(cm, index, page, errAccountRoutingCorrupt); err != nil {
			return nil, err
		}
		cacheAccountRoutingPage(&r.directories, index, page)
		return page, nil
	}
	page := make([]byte, accountRoutingPageBytes)
	off := h.metadataBytes() + index*accountRoutingPageBytes
	if _, err := (contextReaderAt{ctx: ctx, r: r.file}).ReadAt(page, int64(off)); err != nil {
		return nil, err
	}
	expected := r.metadata.rootEntry(index)
	sum := sha256.Sum256(page)
	if !bytes.Equal(sum[:], expected[21:]) || !bytes.Equal(page[:21], expected[:21]) {
		return nil, errAccountRoutingCorrupt
	}
	n := min(uint64(accountRoutingDirectoryEntries), h.pages-index*accountRoutingDirectoryEntries)
	var previous []byte
	for i := uint64(0); i < n; i++ {
		key := page[i*accountRoutingDirectoryEntryBytes : i*accountRoutingDirectoryEntryBytes+21]
		if !accountRoutingKey(key) || previous != nil && bytes.Compare(previous, key) >= 0 {
			return nil, errAccountRoutingCorrupt
		}
		previous = key
	}
	if !allZeroRoutingBytes(page[n*accountRoutingDirectoryEntryBytes:]) || index+1 < h.directories && bytes.Compare(previous, r.metadata.rootEntry(index + 1)[:21]) >= 0 {
		return nil, errAccountRoutingCorrupt
	}
	cacheAccountRoutingPage(&r.directories, index, page)
	return page, nil
}
func allZeroRoutingBytes(raw []byte) bool {
	for _, b := range raw {
		if b != 0 {
			return false
		}
	}
	return true
}

func (r *accountHistoryRoutingReader) page(ctx context.Context, index uint64) ([]byte, error) {
	return r.pageWithDir(ctx, index, nil)
}

func validateAccountRoutingDataPage(meta *accountRoutingMetadata, dir []byte, index uint64, page []byte) error {
	h := meta.header
	if index >= h.pages || len(page) != accountRoutingPageBytes {
		return errAccountRoutingCorrupt
	}
	pos := (index % accountRoutingDirectoryEntries) * accountRoutingDirectoryEntryBytes
	entry := dir[pos : pos+accountRoutingDirectoryEntryBytes]
	sum := sha256.Sum256(page)
	if !bytes.Equal(sum[:], entry[21:]) || !bytes.Equal(page[:21], entry[:21]) {
		return errAccountRoutingCorrupt
	}
	pageRecs := h.pageRecords()
	recBytes := h.recordBytes()
	n := min(pageRecs, h.rows-index*pageRecs)
	validMask := uint64(0)
	if h.version == accountRoutingVersionV2 {
		validMask = accountRoutingValidBucketMask(h.sources)
	}
	var previous []byte
	for i := uint64(0); i < n; i++ {
		record := page[i*recBytes : (i+1)*recBytes]
		if !accountRoutingKey(record[:21]) || previous != nil && bytes.Compare(previous, record[:21]) >= 0 || binary.BigEndian.Uint64(record[21:29]) > h.to {
			return errAccountRoutingCorrupt
		}
		if h.version == accountRoutingVersionV2 {
			mask := binary.BigEndian.Uint64(record[29:37])
			if mask == 0 || (mask&^validMask) != 0 {
				return errAccountRoutingCorrupt
			}
		}
		previous = record[:21]
	}
	if !allZeroRoutingBytes(page[n*recBytes:]) {
		return errAccountRoutingCorrupt
	}
	if index+1 < h.pages {
		var next []byte
		if (index+1)%accountRoutingDirectoryEntries == 0 {
			next = meta.rootEntry((index + 1) / accountRoutingDirectoryEntries)[:21]
		} else {
			next = dir[pos+accountRoutingDirectoryEntryBytes : pos+accountRoutingDirectoryEntryBytes+21]
		}
		if bytes.Compare(previous, next) >= 0 {
			return errAccountRoutingCorrupt
		}
	}
	return nil
}

func (r *accountHistoryRoutingReader) pageWithDir(ctx context.Context, index uint64, dir []byte) ([]byte, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	h := r.metadata.header
	if index >= h.pages {
		return nil, errAccountRoutingCorrupt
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
		raw, err := decodeAndValidateCompactRoutingDataPage(cm, dir, index, stored, errAccountRoutingCorrupt)
		if err != nil {
			return nil, err
		}
		cacheAccountRoutingPage(&r.pages, index, raw)
		return raw, nil
	}
	if len(dir) != accountRoutingPageBytes {
		var err error
		dir, err = r.directory(ctx, index/accountRoutingDirectoryEntries)
		if err != nil {
			return nil, err
		}
	}
	page := make([]byte, accountRoutingPageBytes)
	off := h.metadataBytes() + h.directories*accountRoutingPageBytes + index*accountRoutingPageBytes
	if _, err := (contextReaderAt{ctx: ctx, r: r.file}).ReadAt(page, int64(off)); err != nil {
		return nil, err
	}
	if err := validateAccountRoutingDataPage(r.metadata, dir, index, page); err != nil {
		return nil, err
	}
	cacheAccountRoutingPage(&r.pages, index, page)
	return page, nil
}

func lookupAccountRoutingInMetaAndPagesWithDir(
	ctx context.Context,
	meta *accountRoutingMetadata,
	getDir func(context.Context, uint64) ([]byte, error),
	getPageWithDir func(context.Context, uint64, []byte) ([]byte, error),
	key []byte,
) (bound uint64, mask uint64, found bool, err error) {
	if !accountRoutingKey(key) {
		return 0, 0, false, errAccountRoutingCorrupt
	}
	if err := contextError(ctx); err != nil {
		return 0, 0, false, err
	}
	if cm := meta.compact; cm != nil {
		return lookupCompactRoutingInMetaAndPagesWithDir(ctx, cm, getDir, getPageWithDir, accountRoutingKeyHashV3(key), errAccountRoutingCorrupt)
	}
	h := meta.header
	if h.rows == 0 {
		return 0, 0, false, nil
	}
	pos := sort.Search(int(h.directories), func(i int) bool { return bytes.Compare(meta.rootEntry(uint64(i))[:21], key) > 0 })
	if pos == 0 {
		return 0, 0, false, nil
	}
	dirIndex := uint64(pos - 1)
	dir, err := getDir(ctx, dirIndex)
	if err != nil {
		return 0, 0, false, err
	}
	n := int(min(uint64(accountRoutingDirectoryEntries), h.pages-dirIndex*accountRoutingDirectoryEntries))
	pos = sort.Search(n, func(i int) bool {
		return bytes.Compare(dir[i*accountRoutingDirectoryEntryBytes:i*accountRoutingDirectoryEntryBytes+21], key) > 0
	})
	if pos == 0 {
		return 0, 0, false, errAccountRoutingCorrupt
	}
	pageIndex := dirIndex*accountRoutingDirectoryEntries + uint64(pos-1)
	page, err := getPageWithDir(ctx, pageIndex, dir)
	if err != nil {
		return 0, 0, false, err
	}
	pageRecs := h.pageRecords()
	recBytes := h.recordBytes()
	n = int(min(pageRecs, h.rows-pageIndex*pageRecs))
	pos = sort.Search(n, func(i int) bool {
		off := uint64(i) * recBytes
		return bytes.Compare(page[off:off+21], key) >= 0
	})
	if pos == n {
		return 0, 0, false, nil
	}
	off := uint64(pos) * recBytes
	if !bytes.Equal(page[off:off+21], key) {
		return 0, 0, false, nil
	}
	bound = binary.BigEndian.Uint64(page[off+21 : off+29])
	if h.version == accountRoutingVersionV2 {
		mask = binary.BigEndian.Uint64(page[off+29 : off+37])
		if mask == 0 {
			return 0, 0, false, errAccountRoutingCorrupt
		}
		return bound, mask, true, nil
	}
	return bound, ^uint64(0), true, nil
}

func (r *accountHistoryRoutingReader) lookup(ctx context.Context, key []byte) (uint64, uint64, bool, error) {
	return lookupAccountRoutingInMetaAndPagesWithDir(ctx, r.metadata, r.directory, r.pageWithDir, key)
}

type accountRoutingIterator struct {
	reader      *accountHistoryRoutingReader
	row         uint64
	compactPage uint64
	compactInit bool
	compactRows compactRoutingPageRows
}

func (i *accountRoutingIterator) nextCompact(ctx context.Context) (keyHash, bound, mask uint64, ok bool, err error) {
	cm := i.reader.metadata.compact
	if cm == nil {
		return 0, 0, 0, false, errAccountRoutingCorrupt
	}
	if i.row >= cm.header.rows {
		return 0, 0, 0, false, nil
	}
	pageIdx := i.row / compactRoutingPageRecords
	within := int(i.row % compactRoutingPageRecords)
	if !i.compactInit || pageIdx != i.compactPage {
		raw, err := i.reader.page(ctx, pageIdx)
		if err != nil {
			return 0, 0, 0, false, err
		}
		n := int(min(uint64(compactRoutingPageRecords), cm.header.rows-pageIdx*compactRoutingPageRecords))
		if err := decodeCompactRoutingRawPageAll(cm, raw, n, &i.compactRows); err != nil {
			return 0, 0, 0, false, errAccountRoutingCorrupt
		}
		i.compactPage = pageIdx
		i.compactInit = true
	}
	keyHash = i.compactRows.hashes[within]
	bound = cm.sourceToTx[i.compactRows.srcIdxs[within]]
	mask = i.compactRows.masks[within]
	i.row++
	return keyHash, bound, mask, true, nil
}

func (i *accountRoutingIterator) next(ctx context.Context) (key [21]byte, bound, mask uint64, ok bool, err error) {
	h := i.reader.metadata.header
	if i.row >= h.rows {
		return key, 0, 0, false, nil
	}
	pageRecs := h.pageRecords()
	recBytes := h.recordBytes()
	page, err := i.reader.page(ctx, i.row/pageRecs)
	if err != nil {
		return key, 0, 0, false, err
	}
	off := (i.row % pageRecs) * recBytes
	copy(key[:], page[off:off+21])
	bound = binary.BigEndian.Uint64(page[off+21 : off+29])
	if h.version == accountRoutingVersionV2 {
		mask = binary.BigEndian.Uint64(page[off+29 : off+37])
	} else {
		mask = ^uint64(0)
	}
	i.row++
	return key, bound, mask, true, nil
}

type accountRoutingPageWriter struct {
	data, directories     *bufio.Writer
	page, directory       [accountRoutingPageBytes]byte
	rows, pages, dirPages uint64
	dirEntries            int
	roots                 []byte
	previous              [21]byte
	havePrevious          bool
	maxTx                 uint64
}

func (w *accountRoutingPageWriter) put(key []byte, bound, mask uint64) error {
	if !accountRoutingKey(key) || mask == 0 || w.rows >= accountRoutingMaxRows || w.havePrevious && bytes.Compare(w.previous[:], key) >= 0 {
		return errAccountRoutingCorrupt
	}
	pos := (w.rows % accountRoutingPageRecordsV2) * accountRoutingRecordBytesV2
	copy(w.page[pos:pos+21], key)
	binary.BigEndian.PutUint64(w.page[pos+21:pos+29], min(bound, w.maxTx))
	binary.BigEndian.PutUint64(w.page[pos+29:pos+37], mask)
	copy(w.previous[:], key)
	w.havePrevious = true
	w.rows++
	if w.rows%accountRoutingPageRecordsV2 == 0 {
		return w.flushPage()
	}
	return nil
}
func (w *accountRoutingPageWriter) flushPage() error {
	if _, err := w.data.Write(w.page[:]); err != nil {
		return err
	}
	sum := sha256.Sum256(w.page[:])
	off := w.dirEntries * accountRoutingDirectoryEntryBytes
	copy(w.directory[off:off+21], w.page[:21])
	copy(w.directory[off+21:off+53], sum[:])
	w.dirEntries++
	w.pages++
	clear(w.page[:])
	if w.dirEntries == accountRoutingDirectoryEntries {
		return w.flushDirectory()
	}
	return nil
}
func (w *accountRoutingPageWriter) flushDirectory() error {
	if _, err := w.directories.Write(w.directory[:]); err != nil {
		return err
	}
	sum := sha256.Sum256(w.directory[:])
	w.roots = append(w.roots, w.directory[:21]...)
	w.roots = append(w.roots, sum[:]...)
	w.dirPages++
	w.dirEntries = 0
	clear(w.directory[:])
	return nil
}
func (w *accountRoutingPageWriter) finish() error {
	if w.rows%accountRoutingPageRecordsV2 != 0 {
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

// The delta is externally sorted by (logical key, source upper bound, bucketMask).
// Old v2 rows are already sorted, so merge them in one stream instead of sorting
// the whole growing account table on every refresh.
type accountRoutingMerge struct {
	ctx              context.Context
	old              *accountRoutingIterator
	oldKey           [21]byte
	oldBound         uint64
	oldMask          uint64
	oldOK, oldLoaded bool
	pending          [21]byte
	pendingBound     uint64
	pendingMask      uint64
	havePending      bool
	emit             func([]byte, uint64, uint64) error
}

func (m *accountRoutingMerge) advance() error {
	m.oldLoaded = true
	if m.old == nil {
		m.oldOK = false
		return nil
	}
	var err error
	m.oldKey, m.oldBound, m.oldMask, m.oldOK, err = m.old.next(m.ctx)
	return err
}
func (m *accountRoutingMerge) flush() error {
	if !m.havePending {
		return nil
	}
	if !m.oldLoaded {
		if err := m.advance(); err != nil {
			return err
		}
	}
	for m.oldOK && bytes.Compare(m.oldKey[:], m.pending[:]) < 0 {
		if err := m.emit(m.oldKey[:], m.oldBound, m.oldMask); err != nil {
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
	if err := m.emit(m.pending[:], bound, mask); err != nil {
		return err
	}
	m.havePending = false
	return nil
}
func (m *accountRoutingMerge) Put(key, value []byte) error {
	if len(key) != accountRoutingRecordBytesV2 || len(value) != 0 || !accountRoutingKey(key[:21]) {
		return errAccountRoutingCorrupt
	}
	var logical [21]byte
	copy(logical[:], key[:21])
	bound := binary.BigEndian.Uint64(key[21:29])
	mask := binary.BigEndian.Uint64(key[29:37])
	if mask == 0 {
		return errAccountRoutingCorrupt
	}
	if m.havePending && logical != m.pending {
		if bytes.Compare(m.pending[:], logical[:]) >= 0 {
			return errAccountRoutingCorrupt
		}
		if err := m.flush(); err != nil {
			return err
		}
	}
	if !m.havePending {
		m.pending = logical
		m.pendingBound = bound
		m.pendingMask = mask
		m.havePending = true
	} else {
		m.pendingBound = max(m.pendingBound, bound)
		m.pendingMask |= mask
	}
	return nil
}
func (*accountRoutingMerge) Delete([]byte) error { return errAccountRoutingCorrupt }
func (m *accountRoutingMerge) finish() error {
	if err := m.flush(); err != nil {
		return err
	}
	if !m.oldLoaded {
		if err := m.advance(); err != nil {
			return err
		}
	}
	for m.oldOK {
		if err := m.emit(m.oldKey[:], m.oldBound, m.oldMask); err != nil {
			return err
		}
		if err := m.advance(); err != nil {
			return err
		}
	}
	return contextError(m.ctx)
}

func accountRoutingDictionaryCost(dir string, ref SegmentRef) (uint64, error) {
	f, err := os.Open(filepath.Join(dir, ref.Path))
	if err != nil {
		return 0, err
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if stat.Size() < 0 || uint64(stat.Size()) != ref.Size {
		return 0, errAccountRoutingCorrupt
	}
	if ref.Size > historyRoutingMaxAccessorBytes {
		return 0, errSystemHistoryRoutingBudget
	}
	var raw [12]byte
	if _, err := f.ReadAt(raw[:], 0); err != nil {
		return 0, err
	}
	version := binary.BigEndian.Uint32(raw[8:])
	if !isStateDomainChangeKeyAccessor(version) {
		return 0, errSystemHistoryRoutingBudget
	}
	h, err := decodeStateDomainChangeBinaryAccessorKeyHeader(f, ref.Size)
	return h.keyCount, err
}

type accountRoutingDictionaryBudget struct {
	remaining   uint64
	extra       uint64
	permitExtra func() bool
}

func (b *accountRoutingDictionaryBudget) fits(cost uint64) bool {
	if cost > b.remaining && cost-b.remaining <= b.extra && b.permitExtra != nil {
		// Delay the fresh probe until a source actually needs the additional
		// allowance. If it is denied, small subsequent sources can still fit
		// the ordinary budget. Charge only after authenticated collection.
		permit := b.permitExtra
		b.permitExtra = nil
		if permit() {
			b.remaining += b.extra
		}
	}
	return cost <= b.remaining
}

type accountRoutingShardPolicy struct {
	maxSources  int
	targetRows  uint64
	targetBytes uint64
}

func defaultAccountRoutingShardPolicy() accountRoutingShardPolicy {
	return accountRoutingShardPolicy{
		maxSources:  accountRoutingShardMaxSources,
		targetRows:  accountRoutingShardTargetRows,
		targetBytes: accountRoutingShardTargetBytes,
	}
}

func accountRoutingShardSealed(ref SegmentRef, coveredCount int, policy accountRoutingShardPolicy) bool {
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

type accountRoutingHistorySource struct {
	history  SegmentRef
	accessor SegmentRef
	pairID   [32]byte
}

func collectAccountRoutingSources(ctx context.Context, manifest *Manifest) ([]accountRoutingHistorySource, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if t := manifestHistorySources(manifest); t != nil {
		sources := make([]accountRoutingHistorySource, 0, len(t.sources))
		for i, s := range t.sources {
			if i%256 == 0 {
				if err := contextError(ctx); err != nil {
					return nil, err
				}
			}
			history := manifest.Segments[s.row]
			if !isStateDomainChangeBinarySegmentPath(history.Path) {
				continue
			}
			if !s.paired {
				return nil, errAccountRoutingCorrupt
			}
			accessor, ok := cfg.HistoryAccessorRef(manifest, history)
			if !ok {
				return nil, errAccountRoutingCorrupt
			}
			sources = append(sources, accountRoutingHistorySource{
				history:  history,
				accessor: accessor,
				pairID:   s.id,
			})
		}
		if !t.sortedByTx {
			sort.Slice(sources, func(i, j int) bool {
				if sources[i].history.FromTxNum == sources[j].history.FromTxNum {
					return sources[i].history.ToTxNum < sources[j].history.ToTxNum
				}
				return sources[i].history.FromTxNum < sources[j].history.FromTxNum
			})
		}
		return sources, nil
	}
	var sources []accountRoutingHistorySource
	for i, history := range manifest.Segments {
		if i%256 == 0 {
			if err := contextError(ctx); err != nil {
				return nil, err
			}
		}
		if history.Kind != SegmentHistory || history.normalizedDataset() != SegmentDatasetStateDomainChange || !isStateDomainChangeBinarySegmentPath(history.Path) {
			continue
		}
		accessor, ok := cfg.HistoryAccessorRef(manifest, history)
		if !ok {
			return nil, errAccountRoutingCorrupt
		}
		sources = append(sources, accountRoutingHistorySource{
			history:  history,
			accessor: accessor,
			pairID:   systemHistoryRoutingPairID(history, accessor),
		})
	}
	sort.Slice(sources, func(i, j int) bool {
		if sources[i].history.FromTxNum == sources[j].history.FromTxNum {
			return sources[i].history.ToTxNum < sources[j].history.ToTxNum
		}
		return sources[i].history.FromTxNum < sources[j].history.FromTxNum
	})
	return sources, nil
}

// BuildAccountHistoryRoutingContext writes a self-contained auxiliary object
// covering either an extended open tail shard, a new range-partitioned tail/gap
// shard, or a rebuilt interior shard. It never changes canonical state/history,
// advances frontiers, or publishes.
func BuildAccountHistoryRoutingContext(ctx context.Context, dir string, manifest *Manifest, maxNew int) (ref SegmentRef, built bool, err error) {
	if err = contextError(ctx); err != nil {
		return ref, false, err
	}
	if manifest == nil || maxNew < 1 {
		return ref, false, nil
	}
	return buildAccountHistoryRoutingWithPolicy(
		ctx,
		dir,
		manifest,
		min(maxNew, accountRoutingIdleMaxNewSources),
		accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys},
		defaultAccountRoutingShardPolicy(),
		true,
	)
}

func buildAccountHistoryRoutingWithPolicy(
	ctx context.Context,
	dir string,
	manifest *Manifest,
	maxNew int,
	budget accountRoutingDictionaryBudget,
	policy accountRoutingShardPolicy,
	allowSealedRewrite bool,
) (ref SegmentRef, built bool, err error) {
	if err = contextError(ctx); err != nil {
		return ref, false, err
	}
	if manifest == nil || maxNew < 1 {
		return ref, false, nil
	}
	manifest = manifestLookupView(manifest)
	sources, err := collectAccountRoutingSources(ctx, manifest)
	if err != nil || len(sources) == 0 {
		return ref, false, err
	}
	shards := accountRoutingShards(manifest)
	workers := 1
	if allowSealedRewrite && budget.permitExtra == nil {
		workers = accountRoutingIdleWorkers
	}

	// Priority 1: extend the open frontier tail shard, or start a new disjoint
	// tail shard when the last shard is sealed (e.g. legacy multi-GB monolith).
	if len(shards) == 0 {
		maxAdd := maxNew
		if policy.maxSources > 0 {
			maxAdd = min(maxAdd, policy.maxSources)
		}
		return buildAccountHistoryRoutingShard(ctx, dir, sources, 0, ^uint64(0), maxAdd, nil, budget, workers)
	}

	lastShard := shards[len(shards)-1]
	hasTail := false
	for _, s := range sources {
		if s.history.FromTxNum > lastShard.ToTxNum {
			hasTail = true
			break
		}
	}
	if hasTail {
		lastOld, err := openAccountHistoryRouting(ctx, dir, lastShard)
		if err != nil {
			return ref, false, err
		}
		sealed := accountRoutingShardSealed(lastShard, len(lastOld.metadata.covered), policy) ||
			lastOld.metadata.header.version < accountRoutingVersionV2
		if !sealed {
			maxAdd := maxNew
			if policy.maxSources > 0 {
				room := policy.maxSources - len(lastOld.metadata.covered)
				if room <= 0 {
					sealed = true
				} else if room < maxAdd {
					maxAdd = room
				}
			}
			if !sealed {
				ref, built, err := buildAccountHistoryRoutingShard(ctx, dir, sources, lastShard.FromTxNum, ^uint64(0), maxAdd, lastOld, budget, workers)
				_ = lastOld.Close()
				if err != nil || built {
					return ref, built, err
				}
			} else {
				_ = lastOld.Close()
			}
		} else {
			_ = lastOld.Close()
		}
		if sealed && lastShard.ToTxNum < ^uint64(0) {
			maxAdd := maxNew
			if policy.maxSources > 0 {
				maxAdd = min(maxAdd, policy.maxSources)
			}
			ref, built, err := buildAccountHistoryRoutingShard(ctx, dir, sources, lastShard.ToTxNum+1, ^uint64(0), maxAdd, nil, budget, workers)
			if err != nil || built {
				return ref, built, err
			}
		}
	}

	// Priority 2: fill any uncovered gap strictly between existing shards (or
	// before shards[0]) with a disjoint shard that never overlaps neighbors.
	var prevEnd uint64
	for idx, shard := range shards {
		if shard.FromTxNum > 0 {
			gapMin := prevEnd
			if idx > 0 {
				gapMin = prevEnd + 1
			}
			gapMax := shard.FromTxNum - 1
			if gapMin <= gapMax {
				hasGap := false
				for _, s := range sources {
					if s.history.FromTxNum >= gapMin && s.history.ToTxNum <= gapMax {
						hasGap = true
						break
					}
				}
				if hasGap {
					maxAdd := maxNew
					if policy.maxSources > 0 {
						maxAdd = min(maxAdd, policy.maxSources)
					}
					ref, built, err := buildAccountHistoryRoutingShard(ctx, dir, sources, gapMin, gapMax, maxAdd, nil, budget, workers)
					if err != nil || built {
						return ref, built, err
					}
				}
			}
		}
		prevEnd = shard.ToTxNum
	}

	// Priority 3: refresh uncovered (e.g. newly compacted) sources inside an
	// existing shard, newest-first, scoped strictly to [FromTxNum, ToTxNum].
	// Try smaller non-sealed shards first; when idle with full dictionary budget,
	// upgrade any legacy v1 shard (newest-first) BEFORE rewriting already-v2
	// sealed shards so ongoing Stage-2 high-level compaction churn in older v2
	// shards cannot starve v1->v2 migration.
	for _, rewriteSealed := range []bool{false, true} {
		if rewriteSealed {
			if !allowSealedRewrite {
				break
			}
			if budget.permitExtra == nil && budget.remaining >= accountRoutingIdleDictionaryKeys {
				ref, built, err := upgradeNewestAccountHistoryRoutingV1Shard(ctx, dir, manifest, shards)
				if err != nil || built {
					return ref, built, err
				}
			}
		}
		for idx := len(shards) - 1; idx >= 0; idx-- {
			shard := shards[idx]
			old, err := openAccountHistoryRouting(ctx, dir, shard)
			if err != nil {
				return ref, false, err
			}
			sealed := accountRoutingShardSealed(shard, len(old.metadata.covered), policy)
			if sealed != rewriteSealed {
				_ = old.Close()
				continue
			}
			hasUncovered := false
			for _, s := range sources {
				if s.history.FromTxNum < shard.FromTxNum || s.history.ToTxNum > shard.ToTxNum {
					continue
				}
				if _, ok := old.metadata.covered[s.pairID]; !ok {
					hasUncovered = true
					break
				}
			}
			if !hasUncovered {
				_ = old.Close()
				continue
			}
			rebuildBudget := budget
			if allowSealedRewrite && budget.permitExtra == nil && budget.remaining >= accountRoutingIdleDictionaryKeys {
				rebuildBudget = accountRoutingDictionaryBudget{remaining: ^uint64(0)}
			}
			ref, built, err := buildAccountHistoryRoutingShard(ctx, dir, sources, shard.FromTxNum, shard.ToTxNum, maxNew, old, rebuildBudget, workers)
			_ = old.Close()
			if err != nil || built {
				return ref, built, err
			}
		}
	}
	return ref, false, nil
}

func buildAccountHistoryRoutingContext(ctx context.Context, dir string, manifest *Manifest, maxNew int, old *accountHistoryRoutingReader, budget accountRoutingDictionaryBudget) (ref SegmentRef, built bool, err error) {
	manifest = manifestLookupView(manifest)
	sources, err := collectAccountRoutingSources(ctx, manifest)
	if err != nil {
		return ref, false, err
	}
	return buildAccountHistoryRoutingShard(ctx, dir, sources, 0, ^uint64(0), maxNew, old, budget, 1)
}

type accountRoutingDedupValue struct {
	bound uint64
	mask  uint64
}

func buildAccountHistoryRoutingShard(
	ctx context.Context,
	dir string,
	sources []accountRoutingHistorySource,
	windowMin, windowMax uint64,
	maxNew int,
	old *accountHistoryRoutingReader,
	budget accountRoutingDictionaryBudget,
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

	// Append-only stream merge is valid iff old is v2 AND its covered source
	// sequence 0..oldN-1 matches windowSources[0..oldN-1] in exact order (so
	// every existing source index and bucketMask bit stays 100% invariant).
	// If old is v1 or internal sources changed (e.g. Stage-2 compaction),
	// rebuild cleanly as v2 from the active window sources.
	appendOnly := false
	oldN := 0
	if old != nil && old.metadata != nil && old.metadata.header.version >= accountRoutingVersionV2 {
		oldN = int(old.metadata.header.sources)
		if oldN > 0 && len(windowSources) >= oldN {
			prefixMatch := true
			for i := 0; i < oldN; i++ {
				if windowSources[i].pairID != old.metadata.sourceID(uint32(i)) {
					prefixMatch = false
					break
				}
			}
			if prefixMatch {
				if oldN == len(windowSources) || oldN >= accountRoutingShardMaxSources {
					return ref, false, nil
				}
				appendOnly = true
			}
		}
	}
	// When rebuilding an existing shard from scratch (v1 or compacted interior),
	// do not replace it with a truncated prefix if maxNew cannot cover the shard.
	if old != nil && !appendOnly {
		targetSources := min(len(windowSources), accountRoutingShardMaxSources)
		if maxNew < targetSources {
			return ref, false, nil
		}
	}

	origBudget := budget
	collector, err := etl.NewCollector(etl.Options{TempDir: filepath.Join(dir, "etl"), BufferLimit: accountRoutingETLBufferLimit})
	if err != nil {
		return ref, false, err
	}
	defer collector.Close()

	// Bounded per-batch in-memory dedup map collapses hot accounts repeating
	// across hundreds/thousands of step=1 segments into a single ETL row per
	// flush epoch while merging max(bound) and bitwise OR(bucketMask).
	var dedupMu sync.Mutex
	dedupFlushLimit := accountRoutingDedupFlushLimit
	if dedupFlushLimit < 1 {
		dedupFlushLimit = accountRoutingDedupFlushEntries
	}
	useCompact := compactRoutingV2EnabledForContext(ctx) || (appendOnly && old.metadata.compact != nil)
	dedup := make(map[[accountRoutingKeyBytes]byte]accountRoutingDedupValue)
	flushDedupLocked := func() error {
		for k, v := range dedup {
			if useCompact {
				kh := accountRoutingKeyHashV3(k[:])
				if err := collector.PutEncoded(compactRoutingETLRecordBytes, 0, func(out, _ []byte) {
					binary.BigEndian.PutUint64(out[0:8], kh)
					binary.BigEndian.PutUint64(out[8:16], v.bound)
					binary.BigEndian.PutUint64(out[16:24], v.mask)
				}); err != nil {
					return err
				}
				continue
			}
			if err := collector.PutEncoded(accountRoutingRecordBytesV2, 0, func(out, _ []byte) {
				copy(out[:accountRoutingKeyBytes], k[:])
				binary.BigEndian.PutUint64(out[accountRoutingKeyBytes:accountRoutingKeyBytes+8], v.bound)
				binary.BigEndian.PutUint64(out[accountRoutingKeyBytes+8:accountRoutingRecordBytesV2], v.mask)
			}); err != nil {
				return err
			}
		}
		clear(dedup)
		return nil
	}
	mergeBatch := func(batch [][accountRoutingKeyBytes]byte, toTx, bit uint64) error {
		if len(batch) == 0 {
			return nil
		}
		dedupMu.Lock()
		defer dedupMu.Unlock()
		for _, k := range batch {
			v := dedup[k]
			if toTx > v.bound {
				v.bound = toTx
			}
			v.mask |= bit
			dedup[k] = v
		}
		if len(dedup) >= dedupFlushLimit {
			return flushDedupLocked()
		}
		return nil
	}
	scanOneSource := func(scanCtx context.Context, s accountRoutingHistorySource, bit uint64) error {
		batch := make([][accountRoutingKeyBytes]byte, 0, accountRoutingWorkerBatchKeys)
		err := iterateHistoryRoutingSourceKeysForRanges(scanCtx, dir, s, accountHistoryRoutingKeyRanges, func(key []byte) error {
			if !accountRoutingKey(key) {
				return nil
			}
			var k [accountRoutingKeyBytes]byte
			copy(k[:], key)
			batch = append(batch, k)
			if len(batch) >= accountRoutingWorkerBatchKeys {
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
	var mergeOld *accountHistoryRoutingReader
	from, to := ^uint64(0), uint64(0)
	scanWindow := windowSources
	if appendOnly {
		ids = make([][32]byte, oldN, min(len(windowSources), accountRoutingShardMaxSources))
		sourceToTx = make([]uint64, oldN, min(len(windowSources), accountRoutingShardMaxSources))
		for i := 0; i < oldN; i++ {
			ids[i] = old.metadata.sourceID(uint32(i))
			if old.metadata.compact != nil {
				sourceToTx[i] = old.metadata.compact.sourceToTx[i]
			} else {
				sourceToTx[i] = windowSources[i].history.ToTxNum
			}
		}
		mergeOld = old
		from = old.metadata.header.from
		to = old.metadata.header.to
		scanWindow = windowSources[oldN:]
	}
	added := 0

	if workers <= 1 || budget.permitExtra != nil {
		stopAdding := false
		budgetTruncated := false
		for _, s := range scanWindow {
			if err := contextError(ctx); err != nil {
				return ref, false, err
			}
			if added >= maxNew || len(ids) >= accountRoutingShardMaxSources {
				break
			}
			if stopAdding {
				budgetTruncated = true
				break
			}
			cost, e := accountRoutingDictionaryCost(dir, s.accessor)
			if errors.Is(e, errSystemHistoryRoutingBudget) {
				continue
			}
			if e != nil {
				return ref, false, e
			}
			if !budget.fits(cost) {
				if old == nil && added == 0 && budget.permitExtra == nil &&
					budget.remaining >= accountRoutingIdleDictionaryKeys &&
					cost <= accountRoutingIdleDictionaryKeys*4 {
					// Always admit at least one oversized coarse source when idle
					// fresh/gap building so Stage-2 merged coarse segments never
					// deadlock account routing coverage.
					budget.remaining = cost
				} else {
					budgetTruncated = true
					if added > 0 {
						stopAdding = true
						break
					}
					continue
				}
			}
			srcIdx := len(ids)
			bit := uint64(1) << (uint(srcIdx) / accountRoutingBucketSources)
			e = scanOneSource(ctx, s, bit)
			if errors.Is(e, errSystemHistoryRoutingBudget) {
				continue
			}
			if e != nil {
				return ref, false, e
			}
			if cost <= budget.remaining {
				budget.remaining -= cost
			} else {
				budget.remaining = 0
			}
			ids = append(ids, s.pairID)
			sourceToTx = append(sourceToTx, s.history.ToTxNum)
			from = min(from, s.history.FromTxNum)
			to = max(to, s.history.ToTxNum)
			added++
		}
		if old != nil && !appendOnly && budgetTruncated {
			return ref, false, nil
		}
	} else {
		type accountScanItem struct {
			source accountRoutingHistorySource
			bit    uint64
		}
		var toScan []accountScanItem
		baseLen := len(ids)
		budgetTruncated := false
		for _, s := range scanWindow {
			if err := contextError(ctx); err != nil {
				return ref, false, err
			}
			if len(toScan) >= maxNew || baseLen+len(toScan) >= accountRoutingShardMaxSources {
				break
			}
			cost, e := accountRoutingDictionaryCost(dir, s.accessor)
			if errors.Is(e, errSystemHistoryRoutingBudget) {
				continue
			}
			if e != nil {
				return ref, false, e
			}
			if !budget.fits(cost) {
				if old == nil && len(toScan) == 0 && budget.permitExtra == nil &&
					budget.remaining >= accountRoutingIdleDictionaryKeys &&
					cost <= accountRoutingIdleDictionaryKeys*4 {
					budget.remaining = cost
				} else {
					budgetTruncated = true
					if len(toScan) > 0 {
						break
					}
					continue
				}
			}
			if cost <= budget.remaining {
				budget.remaining -= cost
			} else {
				budget.remaining = 0
			}
			srcIdx := baseLen + len(toScan)
			bit := uint64(1) << (uint(srcIdx) / accountRoutingBucketSources)
			toScan = append(toScan, accountScanItem{source: s, bit: bit})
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
				return buildAccountHistoryRoutingShard(ctx, dir, sources, windowMin, windowMax, maxNew, old, origBudget, 1)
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
	data, err := os.CreateTemp(filepath.Join(dir, "history"), ".account-routing-data-*.tmp")
	if err != nil {
		return ref, false, err
	}
	defer func() { data.Close(); os.Remove(data.Name()) }()
	directory, err := os.CreateTemp(filepath.Join(dir, "history"), ".account-routing-directory-*.tmp")
	if err != nil {
		return ref, false, err
	}
	defer func() { directory.Close(); os.Remove(directory.Name()) }()
	if useCompact {
		// If extending an older V2 shard into compact V3, stream old 21B keys
		// into the hash-sorted ETL collector so old + new sort together cleanly.
		var compactOld compactRoutingRowIterator
		if mergeOld != nil {
			if mergeOld.metadata.compact != nil {
				compactOld = &accountRoutingIterator{reader: mergeOld}
			} else {
				oldIt := &accountRoutingIterator{reader: mergeOld}
				for {
					k, b, m, ok, itErr := oldIt.next(ctx)
					if itErr != nil {
						return ref, false, itErr
					}
					if !ok {
						break
					}
					kh := accountRoutingKeyHashV3(k[:])
					if err := collector.PutEncoded(compactRoutingETLRecordBytes, 0, func(out, _ []byte) {
						binary.BigEndian.PutUint64(out[0:8], kh)
						binary.BigEndian.PutUint64(out[8:16], b)
						binary.BigEndian.PutUint64(out[16:24], m)
					}); err != nil {
						return ref, false, err
					}
				}
			}
		}
		pw := newCompactRoutingPageWriter(uint32(len(ids)), bufio.NewWriterSize(data, 1<<20), bufio.NewWriterSize(directory, 64<<10), errAccountRoutingCorrupt)
		cw := &compactRoutingCollapsingWriter{pw: pw, resolver: newCompactRoutingBoundResolver(sourceToTx)}
		merge := &compactRoutingHashMerge{
			ctx:        ctx,
			corruptErr: errAccountRoutingCorrupt,
			old:        compactOld,
			emit: func(keyHash, bound, mask uint64) error {
				return cw.put(keyHash, min(bound, to), mask)
			},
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
		ref, err = finalizeCompactRoutingFile(ctx, dir, SegmentAccountHistoryRouting, "account-routing", accountRoutingMagicV3, ids, sourceToTx, from, to, pw, directory, data, errAccountRoutingCorrupt)
		if err != nil {
			return SegmentRef{}, false, err
		}
		markVerifiedAccountRoutingVersion(ref.LookupRoot, accountRoutingVersionV3)
		return ref, true, nil
	}
	w := &accountRoutingPageWriter{data: bufio.NewWriterSize(data, 1<<20), directories: bufio.NewWriterSize(directory, 64<<10), maxTx: to}
	merge := &accountRoutingMerge{ctx: ctx, emit: w.put}
	if mergeOld != nil {
		merge.old = &accountRoutingIterator{reader: mergeOld}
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
	h := accountRoutingHeader{version: accountRoutingVersionV2, sources: uint32(len(ids)), rows: w.rows, pages: w.pages, directories: w.dirPages, from: from, to: to}
	if h.metadataBytes() > accountRoutingMaxMetadataBytes || h.fileBytes() > accountRoutingMaxFileBytes {
		return ref, false, nil
	}
	metadata := make([]byte, accountRoutingHeaderBytes)
	copy(metadata, accountRoutingMagicV2[:])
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
	ref = SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccountHistoryRouting, Rows: h.rows, FromTxNum: from, ToTxNum: to, Size: h.fileBytes(), LookupRoot: fmt.Sprintf("sha256:%x", root)}
	if _, err = decodeAccountRoutingHeader(metadata[:accountRoutingHeaderBytes], ref); err != nil {
		return SegmentRef{}, false, err
	}
	if _, err = decodeAccountRoutingMetadata(metadata, h); err != nil {
		return SegmentRef{}, false, err
	}
	output, err := os.CreateTemp(filepath.Join(dir, "history"), ".account-routing-output-*.tmp")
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
	ref.Path = fmt.Sprintf("history/account-routing-%d-%d-%x.route", from, to, hash.Sum(nil))
	ownerScope := pendingOutputScopeFromContext(ctx)
	if outcome, err := installImmutableSnapshotFile(dir, ref.Path, name, ref.Size, ref.Checksum, ownerScope); err != nil {
		if ownerScope == nil && outcome.Created {
			queueOrReclaimUnreferencedBuiltOutcome(ctx, dir, nil, ref, outcome)
		}
		return ref, false, err
	}
	markVerifiedAccountRoutingV2(ref.LookupRoot)
	return ref, true, nil
}

func checkAccountHistoryRoutingContext(ctx context.Context, dir string, manifest *Manifest, ref SegmentRef) error {
	r, err := openAccountHistoryRouting(ctx, dir, ref)
	if err != nil {
		return err
	}
	defer r.Close()
	// Whole-file authentication remains mandatory for strict snapshot import.
	if _, err := r.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	hash := sha256.New()
	if _, err := copyHistoryRoutingPooled(hash, contextReader{ctx: ctx, r: r.file}); err != nil {
		return err
	}
	if fmt.Sprintf("sha256:%x", hash.Sum(nil)) != ref.Checksum {
		return errAccountRoutingCorrupt
	}
	collector, err := etl.NewCollector(etl.Options{TempDir: filepath.Join(dir, "etl"), BufferLimit: 32 << 20})
	if err != nil {
		return err
	}
	defer collector.Close()
	manifest = manifestLookupView(manifest)
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	isV2 := r.metadata.header.version >= accountRoutingVersionV2
	isCompact := r.metadata.compact != nil
	checkHistory := func(history SegmentRef) error {
		accessor, ok := cfg.HistoryAccessorRef(manifest, history)
		if !ok {
			return nil
		}
		srcIdx, covered := r.metadata.covered[systemHistoryRoutingPairID(history, accessor)]
		if !covered {
			return nil
		}
		if history.FromTxNum < ref.FromTxNum || history.ToTxNum > ref.ToTxNum {
			return errAccountRoutingCorrupt
		}
		bit := uint64(1)
		if isV2 {
			bucket := uint(srcIdx) / accountRoutingBucketSources
			if bucket >= 64 {
				return errAccountRoutingCorrupt
			}
			bit = uint64(1) << bucket
		}
		return iterateHistoryRoutingSourceKeys(ctx, dir, history, accessor, func(key []byte) error {
			if !accountRoutingKey(key) {
				return nil
			}
			if isCompact {
				kh := accountRoutingKeyHashV3(key)
				return collector.PutEncoded(compactRoutingETLRecordBytes, 0, func(out, _ []byte) {
					binary.BigEndian.PutUint64(out[0:8], kh)
					binary.BigEndian.PutUint64(out[8:16], history.ToTxNum)
					binary.BigEndian.PutUint64(out[16:24], bit)
				})
			}
			return collector.PutEncoded(accountRoutingRecordBytesV2, 0, func(out, _ []byte) {
				copy(out[:accountRoutingKeyBytes], key)
				binary.BigEndian.PutUint64(out[accountRoutingKeyBytes:accountRoutingKeyBytes+8], history.ToTxNum)
				binary.BigEndian.PutUint64(out[accountRoutingKeyBytes+8:accountRoutingRecordBytesV2], bit)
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
	it := &accountRoutingIterator{reader: r}
	if isCompact {
		var curHash, curBound, curMask uint64
		var present bool
		advance := func() error { var e error; curHash, curBound, curMask, present, e = it.nextCompact(ctx); return e }
		if err := advance(); err != nil {
			return err
		}
		checker := &compactRoutingHashMerge{ctx: ctx, corruptErr: errAccountRoutingCorrupt, emit: func(keyHash, wantBound, wantMask uint64) error {
			for present && curHash < keyHash {
				if err := advance(); err != nil {
					return err
				}
			}
			if !present || curHash != keyHash || curBound < wantBound || (curMask&wantMask) != wantMask {
				return errors.New("snapshots: account history routing omitted or underestimated a covered key")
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
	var current [21]byte
	var bound, mask uint64
	var present bool
	advance := func() error { var e error; current, bound, mask, present, e = it.next(ctx); return e }
	if err := advance(); err != nil {
		return err
	}
	checker := &accountRoutingMerge{ctx: ctx, emit: func(key []byte, wantBound, wantMask uint64) error {
		for present && bytes.Compare(current[:], key) < 0 {
			if err := advance(); err != nil {
				return err
			}
		}
		if !present || !bytes.Equal(current[:], key) || bound < wantBound || (mask&wantMask) != wantMask {
			return errors.New("snapshots: account history routing omitted or underestimated a covered key")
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

func CheckAccountHistoryRouting(dir string, ref SegmentRef) error {
	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		return err
	}
	return checkAccountHistoryRoutingContext(context.Background(), dir, manifest, ref)
}

func upgradeNewestAccountHistoryRoutingV1Shard(ctx context.Context, dir string, manifest *Manifest, shards []SegmentRef) (SegmentRef, bool, error) {
	if err := contextError(ctx); err != nil {
		return SegmentRef{}, false, err
	}
	if len(shards) == 0 {
		return SegmentRef{}, false, nil
	}
	var sources []accountRoutingHistorySource
	sourcesLoaded := false
	for i := len(shards) - 1; i >= 0; i-- {
		if err := contextError(ctx); err != nil {
			return SegmentRef{}, false, err
		}
		shard := shards[i]
		ver, err := accountRoutingShardVersion(ctx, dir, shard)
		if err != nil {
			return SegmentRef{}, false, err
		}
		if ver >= accountRoutingVersionV2 {
			continue
		}
		if !sourcesLoaded {
			sources, err = collectAccountRoutingSources(ctx, manifest)
			if err != nil {
				return SegmentRef{}, false, err
			}
			sourcesLoaded = true
		}
		ref, built, err := buildAccountHistoryRoutingShard(
			ctx,
			dir,
			sources,
			shard.FromTxNum,
			shard.ToTxNum,
			accountRoutingShardMaxSources,
			nil,
			accountRoutingDictionaryBudget{remaining: ^uint64(0)},
			accountRoutingIdleWorkers,
		)
		if err != nil || built {
			return ref, built, err
		}
	}
	return SegmentRef{}, false, nil
}

type accountRoutingRefreshLimits struct {
	baseKeys, extraKeys, expansionMinRows uint64
}

func defaultAccountRoutingRefreshLimits() accountRoutingRefreshLimits {
	return accountRoutingRefreshLimits{
		baseKeys:         accountRoutingNewDictionaryKeys,
		extraKeys:        accountRoutingExpandedDictionaryKeys - accountRoutingNewDictionaryKeys,
		expansionMinRows: accountRoutingExpansionMinRows,
	}
}

func refreshAccountHistoryRoutingWithExpansionContext(ctx context.Context, dir string, busy bool, permitExtra func() bool, limits accountRoutingRefreshLimits) (bool, error) {
	return refreshAccountHistoryRoutingWithPolicyContext(ctx, dir, busy, permitExtra, limits, defaultAccountRoutingShardPolicy())
}

func refreshAccountHistoryRoutingWithPolicyContext(ctx context.Context, dir string, busy bool, permitExtra func() bool, limits accountRoutingRefreshLimits, policy accountRoutingShardPolicy) (bool, error) {
	failedCleanup := &deferredFailedOutputCleanup{dir: dir}
	defer failedCleanup.Run()
	maybeDrainSaturatedAbandonedOutputs(dir)

	if !historyReadLeaseGate.TryRLock() {
		return false, nil
	}
	defer historyReadLeaseGate.RUnlock()
	ctx = withDeferredFailedOutputCleanup(ctx, failedCleanup)
	ctx, releasePending := withPendingOutputScope(ctx, dir)
	pendingScope := pendingOutputScopeFromContext(ctx)
	defer releasePending()
	manifest, err := loadProductionManifestReadOnly(dir)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	manifest = manifestLookupView(manifest)
	shards := accountRoutingShards(manifest)
	var lastOld *accountHistoryRoutingReader
	coveredSets := make([]map[[32]byte]uint16, len(shards))
	for i, shard := range shards {
		r, err := openAccountHistoryRouting(ctx, dir, shard)
		if err != nil {
			if lastOld != nil {
				_ = lastOld.Close()
			}
			return false, err
		}
		coveredSets[i] = r.metadata.covered
		if i == len(shards)-1 {
			lastOld = r
		} else {
			_ = r.Close()
		}
	}
	if lastOld != nil {
		defer lastOld.Close()
	}

	count, uncovered, tailUncovered := 0, 0, 0
	var lastTo uint64
	if len(shards) > 0 {
		lastTo = shards[len(shards)-1].ToTxNum
	}
	if t := manifestHistorySources(manifest); t != nil {
		for _, s := range t.sources {
			count++
			if !s.paired {
				continue
			}
			if len(shards) == 0 {
				uncovered++
				tailUncovered++
				continue
			}
			history := manifest.Segments[s.row]
			if history.FromTxNum > lastTo {
				uncovered++
				tailUncovered++
				continue
			}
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
				tailUncovered++
				continue
			}
			if history.FromTxNum > lastTo {
				uncovered++
				tailUncovered++
				continue
			}
			id := systemHistoryRoutingPairID(history, accessor)
			idx := sort.Search(len(shards), func(i int) bool { return shards[i].ToTxNum >= history.FromTxNum })
			if idx == len(shards) || shards[idx].FromTxNum > history.FromTxNum || shards[idx].ToTxNum < history.ToTxNum {
				uncovered++
				continue
			}
			if _, ok := coveredSets[idx][id]; !ok {
				uncovered++
			}
		}
	}
	canRunPriority1 := !(count < systemHistoryRoutingMaxNewSources && len(shards) == 0) &&
		uncovered > 0 &&
		(!busy || uncovered >= systemHistoryRoutingMaxNewSources)
	idleUpgradeEligible := !busy && limits.baseKeys >= accountRoutingNewDictionaryKeys && len(shards) > 0
	if !canRunPriority1 && !idleUpgradeEligible {
		return false, nil
	}

	var (
		ref   SegmentRef
		built bool
	)
	cleanupCreated := func() {
		created := pendingScope.ReleaseForCleanup()
		failedCleanup.AddCandidates(manifest, created...)
	}
	if canRunPriority1 {
		// Keep busy sync conservative. When idle with production default limits,
		// widen batch & dictionary budgets (0x02 storage blocks are skipped during
		// .kv scanning) so a 512 MiB shard builds and seals in 1-2 passes instead
		// of 10-16 quadratic rewrites.
		maxNew := systemHistoryRoutingMaxNewSources
		budget := accountRoutingDictionaryBudget{remaining: limits.baseKeys}
		if busy {
			if tailUncovered > 0 && limits.baseKeys >= accountRoutingNewDictionaryKeys {
				maxNew = accountRoutingTailShardMaxNewSources
				if budget.remaining < accountRoutingTailShardDictionaryKeys {
					budget.remaining = accountRoutingTailShardDictionaryKeys
				}
			}
		} else if limits.baseKeys >= accountRoutingNewDictionaryKeys {
			maxNew = accountRoutingIdleMaxNewSources
			if budget.remaining < accountRoutingIdleDictionaryKeys {
				budget.remaining = accountRoutingIdleDictionaryKeys
			}
		}
		if busy && lastOld != nil && lastOld.metadata.header.rows >= limits.expansionMinRows &&
			lastOld.metadata.header.rows <= accountRoutingMaxRows-accountRoutingExpandedDictionaryKeys &&
			len(lastOld.metadata.covered) <= systemHistoryRoutingMaxSources-systemHistoryRoutingMaxNewSources {
			budget.extra = limits.extraKeys
			budget.permitExtra = permitExtra
		}
		ref, built, err = buildAccountHistoryRoutingWithPolicy(ctx, dir, manifest, maxNew, budget, policy, !busy)
		if err != nil {
			cleanupCreated()
			return false, err
		}
	}
	if !built && idleUpgradeEligible {
		// Priority 2 (idle only, once Priority 1 coverage/repair has no work):
		// upgrade one legacy v1 shard to v2 per idle turn, newest-first.
		ref, built, err = upgradeNewestAccountHistoryRoutingV1Shard(ctx, dir, manifest, shards)
		if err != nil {
			cleanupCreated()
			return false, err
		}
	}
	if !built {
		return false, nil
	}
	if err := contextError(ctx); err != nil {
		cleanupCreated()
		return false, err
	}
	if _, err = NewAggregator(dir).integrateWithPhysicalCheck(manifest.VisibleTxStart, manifest.VisibleTxEnd, []SegmentRef{ref}); err != nil {
		if !isManifestPostRenameSyncError(err) {
			cleanupCreated()
		} else {
			releasePending()
		}
		return false, err
	}
	return true, nil
}
