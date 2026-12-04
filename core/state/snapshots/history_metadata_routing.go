package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const metadataRoutingPageSources = 256
const metadataRoutingMaxShardSources = 2048
const metadataRoutingBloomBytes = 1024
const metadataRoutingHeaderBytes = 32
const metadataRoutingMaxPageBytes = metadataRoutingHeaderBytes + metadataRoutingMaxShardSources*(40+metadataRoutingBloomBytes)
const metadataRoutingSharedCachePages = 64
const metadataRoutingRequestCachePages = 128
const metadataRoutingPrefetchWorkers = 16
const metadataRoutingCoalesceMinExcess = 8
const metadataRoutingCoalesceMaxShardsPerPass = 8
const metadataRoutingCoalesceMaxInputPagesPerPass = 2048
const metadataRoutingCoalesceMaxDuration = 2 * time.Second

var metadataRoutingMagic = [8]byte{'G', 'T', 'M', 'E', 'T', 'R', '0', '1'}

type metadataRoutingCacheKey struct {
	digest    [sha256.Size]byte
	rows      uint64
	fromTxNum uint64
	toTxNum   uint64
}

type metadataRoutingPageCache struct {
	mu      sync.Mutex
	entries map[metadataRoutingCacheKey]map[[32]byte]metadataSourceFilter
	fifo    []metadataRoutingCacheKey
	next    int
	limit   int
}

var sharedMetadataHistoryRouting = &metadataRoutingPageCache{limit: metadataRoutingSharedCachePages}

func (c *metadataRoutingPageCache) get(key metadataRoutingCacheKey) (map[[32]byte]metadataSourceFilter, bool) {
	if c == nil || c.limit <= 0 {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	rows, ok := c.entries[key]
	return rows, ok
}

func (c *metadataRoutingPageCache) put(key metadataRoutingCacheKey, rows map[[32]byte]metadataSourceFilter) {
	if c == nil || c.limit <= 0 || rows == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[metadataRoutingCacheKey]map[[32]byte]metadataSourceFilter, c.limit)
	}
	if _, ok := c.entries[key]; ok {
		return
	}
	if len(c.fifo) < c.limit {
		c.fifo = append(c.fifo, key)
	} else {
		delete(c.entries, c.fifo[c.next])
		c.fifo[c.next] = key
		c.next = (c.next + 1) % c.limit
	}
	c.entries[key] = rows
}

var metadataRoutingRefreshCursor struct {
	sync.Mutex
	dir    string
	nextTx uint64
}

type metadataSourceFilter struct {
	count uint64
	bits  []byte
}

func metadataRoutingKey(key []byte) bool {
	return len(key) >= 31 && key[0] == byte(rawdb.StateFlatDomainKVLatest) && kvdomains.KVDomain(binary.BigEndian.Uint16(key[29:31])) == kvdomains.ContractMetadata
}

func (f metadataSourceFilter) mayContain(key []byte) bool {
	if f.count == 0 {
		return false
	}
	h := sha256.Sum256(key)
	for i := 0; i < 6; i++ {
		bit := binary.BigEndian.Uint32(h[i*4:]) % (metadataRoutingBloomBytes * 8)
		if f.bits[bit/8]&(1<<uint(bit%8)) == 0 {
			return false
		}
	}
	return true
}

func (f *metadataSourceFilter) add(key []byte) {
	if !metadataRoutingKey(key) {
		return
	}
	if f.bits == nil {
		f.bits = make([]byte, metadataRoutingBloomBytes)
	}
	f.count++
	h := sha256.Sum256(key)
	for i := 0; i < 6; i++ {
		bit := binary.BigEndian.Uint32(h[i*4:]) % (metadataRoutingBloomBytes * 8)
		f.bits[bit/8] |= 1 << uint(bit%8)
	}
}

func metadataHistorySourceFilter(ctx context.Context, dir string, h, a SegmentRef) (metadataSourceFilter, error) {
	var f metadataSourceFilter
	err := iterateHistoryRoutingSourceKeys(ctx, dir, h, a, func(key []byte) error {
		if err := contextError(ctx); err != nil {
			return err
		}
		f.add(key)
		return nil
	})
	return f, err
}

func readMetadataHistoryRouting(ctx context.Context, dir string, ref SegmentRef) (map[[32]byte]metadataSourceFilter, error) {
	if ref.Kind != SegmentMetadataHistoryRouting || ref.normalizedDataset() != SegmentDatasetStateDomainChange || ref.Rows == 0 || ref.Rows > metadataRoutingMaxShardSources || ref.Size < metadataRoutingHeaderBytes || ref.Size > metadataRoutingMaxPageBytes {
		return nil, errors.New("snapshots: invalid metadata routing reference")
	}
	if err := validateSegmentRef(ref); err != nil {
		return nil, err
	}
	f, err := os.Open(filepath.Join(dir, ref.Path))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if uint64(stat.Size()) != ref.Size {
		return nil, errors.New("snapshots: metadata routing size mismatch")
	}
	data := make([]byte, ref.Size)
	if _, err := io.ReadFull(contextReader{ctx: ctx, r: f}, data); err != nil {
		return nil, err
	}
	sum := sha256.Sum256(data)
	if fmt.Sprintf("sha256:%x", sum) != ref.Checksum {
		return nil, errors.New("snapshots: metadata routing checksum mismatch")
	}
	cacheKey := metadataRoutingCacheKey{digest: sum, rows: ref.Rows, fromTxNum: ref.FromTxNum, toTxNum: ref.ToTxNum}
	if cached, ok := sharedMetadataHistoryRouting.get(cacheKey); ok {
		return cached, nil
	}
	if !bytes.Equal(data[:8], metadataRoutingMagic[:]) || binary.BigEndian.Uint32(data[8:12]) != 1 || binary.BigEndian.Uint32(data[12:16]) != uint32(ref.Rows) || binary.BigEndian.Uint64(data[16:24]) != ref.FromTxNum || binary.BigEndian.Uint64(data[24:32]) != ref.ToTxNum {
		return nil, errors.New("snapshots: metadata routing header mismatch")
	}
	rows := make(map[[32]byte]metadataSourceFilter, ref.Rows)
	pos := metadataRoutingHeaderBytes
	var prior [32]byte
	for i := uint64(0); i < ref.Rows; i++ {
		if err := contextError(ctx); err != nil {
			return nil, err
		}
		if len(data)-pos < 40 {
			return nil, io.ErrUnexpectedEOF
		}
		var id [32]byte
		copy(id[:], data[pos:pos+32])
		if i > 0 && bytes.Compare(prior[:], id[:]) >= 0 {
			return nil, errors.New("snapshots: unordered metadata routing source")
		}
		prior = id
		row := metadataSourceFilter{count: binary.BigEndian.Uint64(data[pos+32 : pos+40])}
		pos += 40
		if row.count > 0 {
			if len(data)-pos < metadataRoutingBloomBytes {
				return nil, io.ErrUnexpectedEOF
			}
			row.bits = data[pos : pos+metadataRoutingBloomBytes]
			pos += metadataRoutingBloomBytes
		}
		rows[id] = row
	}
	if pos != len(data) {
		return nil, errors.New("snapshots: trailing metadata routing data")
	}
	sharedMetadataHistoryRouting.put(cacheKey, rows)
	return rows, nil
}

// A request keeps a bounded cache of authenticated pages in FIFO order so multi-key
// batches across newHistoryCandidatePlan and FirstStateDomainChangesContext never
// repeatedly reopen or re-parse the same routing pages. When an opt-in
// ImmutableReadCache is attached to the Manager, verified pages are served directly
// from that bounded in-process cache without per-query openat/read/sha256.
type metadataHistoryRoutingReader struct {
	manifest       *Manifest
	rows           []uint32
	refs           []SegmentRef
	immutableCache *ImmutableReadCache
	pages          map[string]map[[32]byte]metadataSourceFilter
	order          []string
}

func newMetadataHistoryRoutingReader(manifest *Manifest) *metadataHistoryRoutingReader {
	return newMetadataHistoryRoutingReaderWithCache(manifest, nil)
}

func newMetadataHistoryRoutingReaderWithCache(manifest *Manifest, cache *ImmutableReadCache) *metadataHistoryRoutingReader {
	r := &metadataHistoryRoutingReader{
		manifest:       manifest,
		immutableCache: cache,
	}
	if manifest == nil {
		return r
	}
	if rows, ok := manifestMetadataRoutingRows(manifest); ok {
		r.rows = rows
		return r
	}
	for _, ref := range manifest.Segments {
		if ref.Kind == SegmentMetadataHistoryRouting {
			r.refs = append(r.refs, ref)
		}
	}
	sort.Slice(r.refs, func(i, j int) bool { return r.refs[i].FromTxNum < r.refs[j].FromTxNum })
	return r
}

func (r *metadataHistoryRoutingReader) count() int {
	if r == nil {
		return 0
	}
	if r.rows != nil {
		return len(r.rows)
	}
	return len(r.refs)
}

func (r *metadataHistoryRoutingReader) refAt(i int) SegmentRef {
	if r.rows != nil {
		return r.manifest.Segments[r.rows[i]]
	}
	return r.refs[i]
}

func (r *metadataHistoryRoutingReader) rememberLocalPage(path string, rows map[[32]byte]metadataSourceFilter) {
	if r.pages == nil {
		r.pages = make(map[string]map[[32]byte]metadataSourceFilter)
	}
	if _, exists := r.pages[path]; exists {
		return
	}
	if len(r.order) >= metadataRoutingRequestCachePages {
		evict := r.order[0]
		r.order = r.order[1:]
		delete(r.pages, evict)
	}
	r.pages[path] = rows
	r.order = append(r.order, path)
}

// prefetchRange warms uncached metadata-history-routing pages overlapping
// [from, to] in parallel using a bounded worker pool so a cold-restart query
// does not stall on thousands of serial QD=1 openat syscalls. Page read errors
// are intentionally suppressed here so demand-order lookups decide whether an
// unreadable page belongs to a needed source.
func (r *metadataHistoryRoutingReader) prefetchRange(ctx context.Context, dir string, from, to uint64) {
	if r == nil || dir == "" || to < from {
		return
	}
	n := r.count()
	if n == 0 {
		return
	}
	first := sort.Search(n, func(i int) bool { return r.refAt(i).ToTxNum >= from })
	if first >= n {
		return
	}
	scope := routingReadScope(ctx)
	var missing []SegmentRef
	for i := first; i < n; i++ {
		ref := r.refAt(i)
		if ref.FromTxNum > to {
			break
		}
		if r.immutableCache != nil && r.immutableCache.hasMetadataRouting(ref) {
			continue
		}
		if _, ok := r.pages[ref.Path]; ok {
			continue
		}
		if scope != nil {
			if _, ok := scope.getMetadataPage(historyRoutingReadKey{dir: dir, ref: ref}); ok {
				continue
			}
		}
		missing = append(missing, ref)
	}
	if len(missing) < 2 {
		return
	}
	workers := min(len(missing), metadataRoutingPrefetchWorkers)
	var localLoaded []map[[32]byte]metadataSourceFilter
	if r.immutableCache == nil && scope == nil {
		localLoaded = make([]map[[32]byte]metadataSourceFilter, len(missing))
	}
	var next atomic.Uint64
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				if err := contextError(ctx); err != nil {
					return
				}
				idx := int(next.Add(1) - 1)
				if idx >= len(missing) {
					return
				}
				ref := missing[idx]
				rows, err := readMetadataHistoryRouting(ctx, dir, ref)
				if err != nil {
					// Defer unreadable pages to demand order.
					continue
				}
				if r.immutableCache != nil {
					r.immutableCache.putMetadataRouting(ref, rows)
				}
				if scope != nil {
					scope.putMetadataPage(historyRoutingReadKey{dir: dir, ref: ref}, rows)
				}
				if localLoaded != nil {
					localLoaded[idx] = rows
				}
			}
		}()
	}
	wg.Wait()
	if localLoaded != nil {
		for i, rows := range localLoaded {
			if rows == nil {
				continue
			}
			if len(r.order) >= metadataRoutingRequestCachePages {
				break
			}
			r.rememberLocalPage(missing[i].Path, rows)
		}
	}
}

func (r *metadataHistoryRoutingReader) loadPageRows(ctx context.Context, dir string, ref SegmentRef) (map[[32]byte]metadataSourceFilter, error) {
	if r.immutableCache != nil {
		if err := contextError(ctx); err != nil {
			return nil, err
		}
		if rows, ok := r.immutableCache.getMetadataRouting(ref); ok {
			return rows, nil
		}
		rows, err := readMetadataHistoryRouting(ctx, dir, ref)
		if err != nil {
			return nil, err
		}
		r.immutableCache.putMetadataRouting(ref, rows)
		return rows, nil
	}
	rows, ok := r.pages[ref.Path]
	if !ok {
		scope := routingReadScope(ctx)
		scopeKey := historyRoutingReadKey{dir: dir, ref: ref}
		if scopedRows, hit := scope.getMetadataPage(scopeKey); hit {
			if err := contextError(ctx); err != nil {
				return nil, err
			}
			rows = scopedRows
		} else {
			var err error
			rows, err = readMetadataHistoryRouting(ctx, dir, ref)
			if err != nil {
				return nil, err
			}
			scope.putMetadataPage(scopeKey, rows)
		}
		r.rememberLocalPage(ref.Path, rows)
	}
	return rows, nil
}

// metadataShardScanCursor caches the current active metadata-routing shard map
// across monotonic segment scans so ContractMetadata candidate planning avoids
// per-segment binary search and ImmutableReadCache mutex contention.
type metadataShardScanCursor struct {
	reader    *metadataHistoryRoutingReader
	dir       string
	monotonic bool
	shardIdx  int
	hasLoaded bool
	loadedIdx int
	rows      map[[32]byte]metadataSourceFilter
	loadErr   error
}

func (r *metadataHistoryRoutingReader) newScanCursor(dir string, monotonic bool) metadataShardScanCursor {
	return metadataShardScanCursor{
		reader:    r,
		dir:       dir,
		monotonic: monotonic,
		loadedIdx: -1,
	}
}

func (c *metadataShardScanCursor) source(ctx context.Context, h SegmentRef, id [32]byte) (metadataSourceFilter, bool, error) {
	if c.reader == nil {
		return metadataSourceFilter{}, false, nil
	}
	if !c.monotonic {
		return c.reader.source(ctx, c.dir, h, id)
	}
	n := c.reader.count()
	for c.shardIdx < n && c.reader.refAt(c.shardIdx).ToTxNum < h.FromTxNum {
		c.shardIdx++
	}
	if c.shardIdx >= n {
		return metadataSourceFilter{}, false, nil
	}
	ref := c.reader.refAt(c.shardIdx)
	if ref.FromTxNum > h.FromTxNum || ref.ToTxNum < h.ToTxNum {
		return metadataSourceFilter{}, false, nil
	}
	if !c.hasLoaded || c.loadedIdx != c.shardIdx {
		c.rows, c.loadErr = c.reader.loadPageRows(ctx, c.dir, ref)
		c.hasLoaded = true
		c.loadedIdx = c.shardIdx
	}
	if c.loadErr != nil {
		return metadataSourceFilter{}, false, c.loadErr
	}
	f, found := c.rows[id]
	return f, found, nil
}

func (r *metadataHistoryRoutingReader) source(ctx context.Context, dir string, h SegmentRef, id [32]byte) (metadataSourceFilter, bool, error) {
	if r == nil {
		return metadataSourceFilter{}, false, nil
	}
	n := r.count()
	i := sort.Search(n, func(i int) bool { return r.refAt(i).ToTxNum >= h.FromTxNum })
	if i == n {
		return metadataSourceFilter{}, false, nil
	}
	ref := r.refAt(i)
	if ref.FromTxNum > h.FromTxNum || ref.ToTxNum < h.ToTxNum {
		return metadataSourceFilter{}, false, nil
	}
	rows, err := r.loadPageRows(ctx, dir, ref)
	if err != nil {
		return metadataSourceFilter{}, false, err
	}
	f, found := rows[id]
	return f, found, nil
}

// BuildMetadataHistoryRoutingContext completes one independent, bounded page.
// Existing pages are not rewritten. If a canonical merge replaces sources,
// rebuilding that range retires the old page; uncovered neighbors fall back.
func BuildMetadataHistoryRoutingContext(ctx context.Context, dir string, manifest *Manifest, maxNew int) (SegmentRef, bool, error) {
	return buildMetadataHistoryRoutingContext(ctx, dir, manifest, maxNew, 0, nil)
}

func buildMetadataHistoryRoutingContext(ctx context.Context, dir string, manifest *Manifest, maxNew int, startTx uint64, nextTx *uint64) (SegmentRef, bool, error) {
	return buildMetadataHistoryRoutingWithBudget(ctx, dir, manifest, maxNew, startTx, nextTx, smallSystemRoutingWorkLimit{})
}

func buildMetadataHistoryRoutingWithBudget(ctx context.Context, dir string, manifest *Manifest, maxNew int, startTx uint64, nextTx *uint64, work smallSystemRoutingWorkLimit) (SegmentRef, bool, error) {
	return buildMetadataHistoryRoutingWithOptions(ctx, dir, manifest, maxNew, startTx, nextTx, work, 0)
}

func buildMetadataHistoryRoutingWithOptions(ctx context.Context, dir string, manifest *Manifest, maxNew int, startTx uint64, nextTx *uint64, work smallSystemRoutingWorkLimit, minTailRows int) (SegmentRef, bool, error) {
	if manifest == nil || maxNew < 1 {
		return SegmentRef{}, false, nil
	}
	manifest = manifestLookupView(manifest)
	reader := newMetadataHistoryRoutingReader(manifest)
	var maxCoveredToTx uint64
	tailUncovered := 0
	if minTailRows > 0 {
		for i := 0; i < reader.count(); i++ {
			ref := reader.refAt(i)
			if ref.ToTxNum > maxCoveredToTx {
				maxCoveredToTx = ref.ToTxNum
			}
		}
		for _, h := range manifest.Segments {
			if h.Kind != SegmentHistory || h.normalizedDataset() != SegmentDatasetStateDomainChange || !isStateDomainChangeBinarySegmentPath(h.Path) {
				continue
			}
			if h.FromTxNum > maxCoveredToTx {
				tailUncovered++
			}
		}
	}
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	rows := make(map[[32]byte]metadataSourceFilter)
	var from, to uint64
	attempts := 0
	var bootstrap *historyRoutingBootstrap
	bootstrapLoaded := false
	var readBytes uint64
	readSources := 0
	started := time.Now()
	if nextTx != nil {
		*nextTx = 0
	}
	for _, h := range manifest.Segments {
		if err := contextError(ctx); err != nil {
			return SegmentRef{}, false, err
		}
		if h.Kind != SegmentHistory || h.normalizedDataset() != SegmentDatasetStateDomainChange || !isStateDomainChangeBinarySegmentPath(h.Path) {
			continue
		}
		if h.ToTxNum < startTx {
			continue
		}
		if minTailRows > 0 && len(rows) == 0 && h.FromTxNum > maxCoveredToTx && tailUncovered < minTailRows {
			if nextTx != nil {
				*nextTx = h.FromTxNum
			}
			break
		}
		a, ok := cfg.HistoryAccessorRef(manifest, h)
		if !ok {
			return SegmentRef{}, false, errors.New("snapshots: metadata source missing accessor")
		}
		id := systemHistoryRoutingPairID(h, a)
		_, covered, err := reader.source(ctx, dir, h, id)
		if err != nil {
			return SegmentRef{}, false, err
		}
		if covered {
			if len(rows) > 0 {
				break // Never span a retained page, even after a source replacement.
			}
			continue
		}
		if !bootstrapLoaded {
			bootstrap, err = loadHistoryRoutingBootstrap(ctx, dir, manifest)
			if err != nil {
				return SegmentRef{}, false, err
			}
			bootstrapLoaded = true
		}
		var row metadataSourceFilter
		seeded := false
		if bootstrap != nil {
			if column, ok := bootstrap.columns[id]; ok && !bootstrap.metadataNonempty[column] {
				seeded = true
			}
		}
		if !seeded {
			// Page capacity is not a heavy-I/O budget. Zero-I/O broad
			// migrations can fill a page; uncached dictionaries remain bounded.
			if readSources > 0 && (work.bytes > 0 && (readBytes >= work.bytes || a.Size > work.bytes-readBytes) || work.duration > 0 && time.Since(started) >= work.duration) {
				break
			}
			readSources++
			readBytes += a.Size
			row, err = metadataHistorySourceFilter(ctx, dir, h, a)
		}
		attempts++
		if nextTx != nil && h.ToTxNum != ^uint64(0) {
			*nextTx = h.ToTxNum + 1
		}
		if errors.Is(err, errSystemHistoryRoutingBudget) {
			// Unsupported/oversized sources remain unknown. Never repeatedly
			// block other routing families and canonical compaction on them.
			if attempts >= min(maxNew, metadataRoutingPageSources) {
				break
			}
			continue
		}
		if err != nil {
			return SegmentRef{}, false, err
		}
		if len(rows) == 0 {
			from = h.FromTxNum
		}
		to = h.ToTxNum
		rows[id] = row
		if attempts >= min(maxNew, metadataRoutingPageSources) {
			break
		}
	}
	if len(rows) == 0 {
		return SegmentRef{}, false, nil
	}
	return writeMetadataHistoryRoutingPage(ctx, dir, from, to, rows)
}

func writeMetadataHistoryRoutingPage(ctx context.Context, dir string, from, to uint64, rows map[[32]byte]metadataSourceFilter) (SegmentRef, bool, error) {
	if from > to || len(rows) < 1 || len(rows) > metadataRoutingMaxShardSources {
		return SegmentRef{}, false, errors.New("snapshots: invalid metadata page build bounds")
	}
	ids := make([][32]byte, 0, len(rows))
	for id := range rows {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return bytes.Compare(ids[i][:], ids[j][:]) < 0 })
	data := make([]byte, metadataRoutingHeaderBytes)
	copy(data, metadataRoutingMagic[:])
	binary.BigEndian.PutUint32(data[8:12], 1)
	binary.BigEndian.PutUint32(data[12:16], uint32(len(ids)))
	binary.BigEndian.PutUint64(data[16:24], from)
	binary.BigEndian.PutUint64(data[24:32], to)
	for _, id := range ids {
		row := rows[id]
		if row.count == 0 && len(row.bits) != 0 || row.count != 0 && len(row.bits) != metadataRoutingBloomBytes {
			return SegmentRef{}, false, errors.New("snapshots: invalid metadata filter build size")
		}
		data = append(data, id[:]...)
		data = binary.BigEndian.AppendUint64(data, row.count)
		data = append(data, row.bits...)
	}
	sum := sha256.Sum256(data)
	ref := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentMetadataHistoryRouting, FromTxNum: from, ToTxNum: to, Rows: uint64(len(ids)), Size: uint64(len(data)), Checksum: fmt.Sprintf("sha256:%x", sum)}
	ref.Path = fmt.Sprintf("history/metadata-routing-%d-%d-%x.route", from, to, sum)
	if err := os.MkdirAll(filepath.Join(dir, "history"), 0755); err != nil {
		return SegmentRef{}, false, err
	}
	f, err := os.CreateTemp(filepath.Join(dir, "history"), ".metadata-routing-*.tmp")
	if err != nil {
		return SegmentRef{}, false, err
	}
	name := f.Name()
	defer os.Remove(name)
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return SegmentRef{}, false, err
	}
	if err = contextError(ctx); err != nil {
		return SegmentRef{}, false, err
	}
	if err = os.Rename(name, filepath.Join(dir, ref.Path)); err != nil {
		return SegmentRef{}, false, err
	}
	if err = syncSnapshotDir(filepath.Join(dir, "history")); err != nil {
		return SegmentRef{}, false, err
	}
	return ref, true, nil
}

func checkMetadataHistoryRoutingContext(ctx context.Context, dir string, manifest *Manifest, ref SegmentRef) error {
	rows, err := readMetadataHistoryRouting(ctx, dir, ref)
	if err != nil {
		return err
	}
	manifest = manifestLookupView(manifest)
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if table := manifestHistorySources(manifest); table != nil {
		for id, want := range rows {
			if err := contextError(ctx); err != nil {
				return err
			}
			idx, ok := table.byID[id]
			if !ok {
				continue
			}
			h := manifest.Segments[table.sources[idx].row]
			a, ok := cfg.HistoryAccessorRef(manifest, h)
			if !ok {
				continue
			}
			if h.FromTxNum < ref.FromTxNum || h.ToTxNum > ref.ToTxNum {
				return errors.New("snapshots: metadata source outside page")
			}
			actual, err := metadataHistorySourceFilter(ctx, dir, h, a)
			if err != nil {
				return err
			}
			if actual.count != want.count || !bytes.Equal(actual.bits, want.bits) {
				return errors.New("snapshots: metadata routing source proof mismatch")
			}
		}
		return contextError(ctx)
	}
	for _, h := range manifest.Segments {
		if h.Kind != SegmentHistory || h.normalizedDataset() != SegmentDatasetStateDomainChange {
			continue
		}
		a, ok := cfg.HistoryAccessorRef(manifest, h)
		if !ok {
			continue
		}
		id := systemHistoryRoutingPairID(h, a)
		want, covered := rows[id]
		if !covered {
			continue
		}
		if h.FromTxNum < ref.FromTxNum || h.ToTxNum > ref.ToTxNum {
			return errors.New("snapshots: metadata source outside page")
		}
		actual, err := metadataHistorySourceFilter(ctx, dir, h, a)
		if err != nil {
			return err
		}
		if actual.count != want.count || !bytes.Equal(actual.bits, want.bits) {
			return errors.New("snapshots: metadata routing source proof mismatch")
		}
	}
	return contextError(ctx)
}

func CheckMetadataHistoryRouting(dir string, ref SegmentRef) error {
	m, err := LoadProductionManifest(dir)
	if err != nil {
		return err
	}
	return checkMetadataHistoryRoutingContext(context.Background(), dir, m, ref)
}

// coalesceMetadataHistoryRoutingContext merges fragmented adjacent small
// metadata-routing pages into range-partitioned shards of up to
// metadataRoutingMaxShardSources active sources without reopening any .kv
// accessors. Stale rows whose history sources were compacted away are dropped.
func coalesceMetadataHistoryRoutingContext(ctx context.Context, dir string, manifest *Manifest, maxShards, maxInputPages int, maxDuration time.Duration) ([]SegmentRef, bool, error) {
	if err := contextError(ctx); err != nil {
		return nil, false, err
	}
	if manifest == nil || maxShards < 1 || maxInputPages < 2 {
		return nil, false, nil
	}
	manifest = manifestLookupView(manifest)
	pageIndices, ok := manifestMetadataRoutingRows(manifest)
	if !ok || len(pageIndices) < 2 {
		return nil, false, nil
	}
	table := manifestHistorySources(manifest)
	if table == nil {
		return nil, false, nil
	}

	smallPages := 0
	for _, rowIdx := range pageIndices {
		if manifest.Segments[rowIdx].Rows < metadataRoutingMaxShardSources {
			smallPages++
		}
	}
	if smallPages < metadataRoutingCoalesceMinExcess {
		return nil, false, nil
	}

	started := time.Now()
	var builtRefs []SegmentRef
	consumedPages := 0
	cleanupBuilt := func() {
		for _, ref := range builtRefs {
			removeUnreferencedBuiltRoutingFile(dir, manifest, ref)
		}
	}

	for i := 0; i < len(pageIndices) && len(builtRefs) < maxShards && consumedPages < maxInputPages; {
		if len(builtRefs) > 0 && maxDuration > 0 && time.Since(started) >= maxDuration {
			break
		}
		if err := contextError(ctx); err != nil {
			cleanupBuilt()
			return nil, false, err
		}
		first := manifest.Segments[pageIndices[i]]
		if first.Rows >= metadataRoutingMaxShardSources {
			i++
			continue
		}
		if i+1 >= len(pageIndices) || manifest.Segments[pageIndices[i+1]].Rows >= metadataRoutingMaxShardSources {
			i++
			continue
		}

		merged := make(map[[32]byte]metadataSourceFilter)
		groupStart := i
		groupFrom := first.FromTxNum
		groupTo := first.ToTxNum
		groupPages := 0

		for i < len(pageIndices) && consumedPages+groupPages < maxInputPages {
			if groupPages >= 2 && maxDuration > 0 && time.Since(started) >= maxDuration {
				break
			}
			ref := manifest.Segments[pageIndices[i]]
			if ref.Rows >= metadataRoutingMaxShardSources {
				break
			}
			pageRows, err := readMetadataHistoryRouting(ctx, dir, ref)
			if err != nil {
				cleanupBuilt()
				return nil, false, err
			}
			candTo := max(groupTo, ref.ToTxNum)
			activeRows := make(map[[32]byte]metadataSourceFilter, len(pageRows))
			for id, f := range pageRows {
				srcIdx, ok := table.byID[id]
				if !ok {
					continue
				}
				h := manifest.Segments[table.sources[srcIdx].row]
				if h.FromTxNum < groupFrom || h.ToTxNum > candTo {
					continue
				}
				activeRows[id] = f
			}
			if groupPages > 0 && len(merged)+len(activeRows) > metadataRoutingMaxShardSources {
				break
			}
			for id, f := range activeRows {
				merged[id] = f
			}
			groupTo = candTo
			groupPages++
			i++
			if len(merged) >= metadataRoutingMaxShardSources {
				break
			}
		}

		if groupPages < 2 || len(merged) == 0 {
			if i == groupStart {
				i++
			}
			continue
		}
		shardRef, ok, err := writeMetadataHistoryRoutingPage(ctx, dir, groupFrom, groupTo, merged)
		if err != nil {
			cleanupBuilt()
			return nil, false, err
		}
		if ok {
			builtRefs = append(builtRefs, shardRef)
			consumedPages += groupPages
		}
	}

	if len(builtRefs) == 0 {
		return nil, false, nil
	}
	return builtRefs, true, nil
}

func refreshMetadataHistoryRoutingContext(ctx context.Context, dir string, busy bool) (bool, error) {
	if !historyReadLeaseGate.TryRLock() {
		return false, nil
	}
	defer historyReadLeaseGate.RUnlock()
	m, err := loadProductionManifestReadOnly(dir)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	count, indexed := 0, false
	for _, ref := range m.Segments {
		if ref.Kind == SegmentMetadataHistoryRouting {
			indexed = true
		}
		if ref.Kind == SegmentHistory && ref.normalizedDataset() == SegmentDatasetStateDomainChange {
			count++
		}
	}
	if count < systemHistoryRoutingMaxNewSources && !indexed {
		return false, nil
	}
	if !busy && indexed {
		coalesced, ok, err := coalesceMetadataHistoryRoutingContext(
			ctx,
			dir,
			m,
			metadataRoutingCoalesceMaxShardsPerPass,
			metadataRoutingCoalesceMaxInputPagesPerPass,
			metadataRoutingCoalesceMaxDuration,
		)
		if err != nil {
			return false, err
		}
		if ok {
			if err := contextError(ctx); err != nil {
				for _, ref := range coalesced {
					removeUnreferencedBuiltRoutingFile(dir, m, ref)
				}
				return false, err
			}
			if _, err := NewAggregator(dir).Integrate(m.VisibleTxStart, m.VisibleTxEnd, coalesced); err != nil {
				for _, ref := range coalesced {
					removeUnreferencedBuiltRoutingFile(dir, m, ref)
				}
				return false, err
			}
			return true, nil
		}
	}
	metadataRoutingRefreshCursor.Lock()
	start := uint64(0)
	if metadataRoutingRefreshCursor.dir == dir {
		start = metadataRoutingRefreshCursor.nextTx
	}
	metadataRoutingRefreshCursor.Unlock()
	next := start
	minTailRows := 0
	if busy {
		minTailRows = systemHistoryRoutingMaxNewSources
	}
	ref, built, err := buildMetadataHistoryRoutingWithOptions(ctx, dir, m, metadataRoutingPageSources, start, &next, smallSystemRoutingWorkLimit{bytes: 128 << 20, duration: 2 * time.Second}, minTailRows)
	if err == nil {
		metadataRoutingRefreshCursor.Lock()
		metadataRoutingRefreshCursor.dir, metadataRoutingRefreshCursor.nextTx = dir, next
		metadataRoutingRefreshCursor.Unlock()
	}
	if err != nil || !built {
		return false, err
	}
	if err := contextError(ctx); err != nil {
		removeUnreferencedBuiltRoutingFile(dir, m, ref)
		return false, err
	}
	if _, err = NewAggregator(dir).Integrate(m.VisibleTxStart, m.VisibleTxEnd, []SegmentRef{ref}); err != nil {
		removeUnreferencedBuiltRoutingFile(dir, m, ref)
		return false, err
	}
	return true, nil
}
