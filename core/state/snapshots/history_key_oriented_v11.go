package snapshots

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"os"
	"sort"
	"sync"
)

const stateDomainChangeBinaryAccessorVersionV11 = uint32(11)
const stateDomainChangeBinaryAccessorVersionV12 = uint32(12)

func isHistoryTxAccessor(version uint32) bool {
	return version == stateDomainChangeBinaryAccessorVersionV11 || version == stateDomainChangeBinaryAccessorVersionV12
}

func isHistoryCompactSingletonAccessor(version uint32) bool {
	return version == stateDomainChangeBinaryAccessorVersionV12
}

const historyTxPageRuns = uint64(256)
const historyTxEntrySize = uint64(32)
const historyTxFooterSize = uint64(64)

// 16 MiB supports up to 524,288 directory pages = 134,217,728 distinct tx runs,
// covering every Stage-2 segment up to the 128M-record cap (even at 1 record/tx).
// Directories larger than historyTxDirectoryInlineLimit are stream-authenticated
// once on open and indexed via a compact stride-128 sparse table (16 B per 4 KiB
// directory block, <= 64 KiB in RAM per open accessor).
const historyTxDirectoryLimit = 16 << 20
const historyTxDirectoryInlineLimit = 256 << 10
const historyTxSparseStride = uint64(128) // 128 * 32 B = 4 KiB per sparse block
const historyTxDirectoryVerifyChunk = 64 << 10
const historyTxPageMaxBytes = int(historyTxPageRuns) * 15
const historyTxDecodedCacheLimit = 2 << 20

var historyTxMagic = [8]byte{'G', 'T', 'T', 'R', 'U', 'N', '1', '1'}

type historyTxRun struct {
	tx           uint64
	first, count uint32
}
type historyTxPage struct {
	firstTx      uint64
	first, rows  uint32
	off          uint64
	length, runs uint16
	crc          uint32
}
type historyTxSparseEntry struct {
	firstTx uint64
	first   uint32
	page    uint32
}
type historyTxTable struct {
	r                                                io.ReaderAt
	prefix, dataLen, runCount, recordCount, from, to uint64
	numPages                                         uint64
	owners                                           bool
	pages                                            []historyTxPage
	sparse                                           []historyTxSparseEntry
	mu                                               sync.Mutex
	cache                                            map[int][]historyTxRun
	order                                            []int
	cacheBytes                                       int
}

func (t *historyTxTable) pageCount() uint64 {
	if t == nil {
		return 0
	}
	if t.numPages > 0 {
		return t.numPages
	}
	return uint64(len(t.pages))
}

func (t *historyTxTable) endOffset() uint64 {
	if t == nil {
		return 0
	}
	return t.prefix + t.dataLen + t.pageCount()*historyTxEntrySize + historyTxFooterSize
}

// cloneForReader returns a lightweight copy sharing the immutable directory
// metadata while binding page reads to r (or nil when sanitizing for descriptor caching).
func (t *historyTxTable) cloneForReader(r io.ReaderAt) *historyTxTable {
	if t == nil {
		return nil
	}
	return &historyTxTable{
		r:           r,
		prefix:      t.prefix,
		dataLen:     t.dataLen,
		runCount:    t.runCount,
		recordCount: t.recordCount,
		from:        t.from,
		to:          t.to,
		numPages:    t.numPages,
		owners:      t.owners,
		pages:       t.pages,
		sparse:      t.sparse,
	}
}

func historyTxPageCRC(index uint64, entry, raw []byte) uint32 {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], index)
	sum := crc32.Update(crc32.ChecksumIEEE(b[:]), crc32.IEEETable, entry[:28])
	return crc32.Update(sum, crc32.IEEETable, raw)
}
func encodeHistoryTxEntry(p historyTxPage) ([32]byte, error) {
	var b [32]byte
	binary.BigEndian.PutUint64(b[:8], p.firstTx)
	binary.BigEndian.PutUint32(b[8:12], p.first)
	binary.BigEndian.PutUint32(b[12:16], p.rows)
	if err := putStateDomainChangeBinaryAccessorV5Offset(b[16:22], p.off); err != nil {
		return b, err
	}
	binary.BigEndian.PutUint16(b[22:24], p.length)
	binary.BigEndian.PutUint16(b[24:26], p.runs)
	binary.BigEndian.PutUint32(b[28:], p.crc)
	return b, nil
}

func decodeHistoryTxEntryBytes(e []byte, t *historyTxTable) (historyTxPage, error) {
	if len(e) != int(historyTxEntrySize) {
		return historyTxPage{}, errors.New("snapshots: invalid V11 transaction directory entry")
	}
	at, err := stateDomainChangeBinaryAccessorV5Offset(e[16:22])
	p := historyTxPage{
		firstTx: binary.BigEndian.Uint64(e[:8]),
		first:   binary.BigEndian.Uint32(e[8:12]),
		rows:    binary.BigEndian.Uint32(e[12:16]),
		off:     at,
		length:  binary.BigEndian.Uint16(e[22:24]),
		runs:    binary.BigEndian.Uint16(e[24:26]),
		crc:     binary.BigEndian.Uint32(e[28:]),
	}
	if err != nil || e[26] != 0 || e[27] != 0 ||
		p.firstTx < t.from || p.firstTx > t.to ||
		p.rows == 0 || uint64(p.first) > t.recordCount || uint64(p.rows) > t.recordCount-uint64(p.first) ||
		p.length == 0 || int(p.length) > historyTxPageMaxBytes || p.off > t.dataLen || uint64(p.length) > t.dataLen-p.off ||
		p.runs == 0 || uint64(p.runs) > historyTxPageRuns || uint64(p.rows) < uint64(p.runs) {
		return historyTxPage{}, errors.New("snapshots: invalid V11 transaction directory entry")
	}
	return p, nil
}

func validateHistoryTxDirEntry(e []byte, index uint64, t *historyTxTable, prevFirstTx, rows, off, runs uint64) (historyTxPage, error) {
	p, err := decodeHistoryTxEntryBytes(e, t)
	if err != nil {
		return historyTxPage{}, err
	}
	want := min(historyTxPageRuns, t.runCount-runs)
	if (index > 0 && p.firstTx <= prevFirstTx) || uint64(p.first) != rows || p.off != off || uint64(p.runs) != want {
		return historyTxPage{}, errors.New("snapshots: invalid V11 transaction directory entry")
	}
	return p, nil
}

// The whole bounded routing directory is authenticated before binary search.
// A corrupt unvisited first-Tx value must not silently turn a hit into a miss.
func decodeHistoryTxFooter(r io.ReaderAt, size uint64, h stateDomainChangeBinaryAccessorV6Header) (*historyTxTable, error) {
	return decodeHistoryTxFooterWithCache(r, size, h, sharedHistoryTxDirectories)
}

func decodeHistoryTxFooterWithCache(r io.ReaderAt, size uint64, h stateDomainChangeBinaryAccessorV6Header, cache *historyTxMetadataCache[historyTxDirectoryKey, historyTxPage]) (*historyTxTable, error) {
	if size < historyTxFooterSize || size > math.MaxInt64 {
		return nil, io.ErrUnexpectedEOF
	}
	var b [64]byte
	if _, err := r.ReadAt(b[:], int64(size-64)); err != nil {
		return nil, err
	}
	if !bytes.Equal(b[:8], historyTxMagic[:]) || binary.BigEndian.Uint32(b[40:44]) != uint32(historyTxPageRuns) || binary.BigEndian.Uint32(b[44:48]) != uint32(historyTxEntrySize) || binary.BigEndian.Uint32(b[48:52]) > 1 || binary.BigEndian.Uint32(b[56:60]) != 0 || binary.BigEndian.Uint32(b[60:]) != crc32.ChecksumIEEE(b[:60]) {
		return nil, errors.New("snapshots: invalid V11 transaction footer")
	}
	t := &historyTxTable{r: r, prefix: binary.BigEndian.Uint64(b[8:16]), dataLen: binary.BigEndian.Uint64(b[16:24]), runCount: binary.BigEndian.Uint64(b[32:40]), recordCount: h.recordCount, from: h.fromTxNum, to: h.toTxNum, owners: binary.BigEndian.Uint32(b[48:52]) == 1}
	dirLen := binary.BigEndian.Uint64(b[24:32])
	if t.prefix < 120+historyOffsetFooterSize || t.prefix > size-64 || t.runCount > h.recordCount || (t.runCount == 0) != (h.recordCount == 0) || dirLen > historyTxDirectoryLimit || dirLen != ceilDiv(t.runCount, historyTxPageRuns)*32 {
		return nil, errors.New("snapshots: invalid V11 transaction counts")
	}
	remain := size - 64 - t.prefix
	if t.dataLen > remain || remain-t.dataLen != dirLen {
		return nil, errors.New("snapshots: invalid V11 transaction section length")
	}
	numPages := dirLen / historyTxEntrySize
	t.numPages = numPages
	wantCRC := binary.BigEndian.Uint32(b[52:56])

	if dirLen <= historyTxDirectoryInlineLimit {
		raw := sharedHistoryTxScratch.take(int(dirLen))
		defer sharedHistoryTxScratch.release(raw)
		if _, err := r.ReadAt(raw, int64(t.prefix+t.dataLen)); err != nil {
			return nil, err
		}
		if crc32.ChecksumIEEE(raw) != wantCRC {
			return nil, errors.New("snapshots: V11 transaction directory checksum mismatch")
		}
		key := historyTxDirectoryKey{footer: b, records: h.recordCount, from: h.fromTxNum, to: h.toTxNum}
		if pages, ok := cache.get(key, raw); ok {
			t.pages = pages
			return t, nil
		}
		// The footer bounds the exact number of entries before allocation. Keep the
		// complete CRC and coverage validation, but avoid growing/copying this slice
		// repeatedly on every fresh descriptor, including negative/inline lookups.
		t.pages = make([]historyTxPage, 0, numPages)
		var rows, off, runs, prevFirstTx uint64
		for i := uint64(0); i < numPages; i++ {
			p, err := validateHistoryTxDirEntry(raw[i*32:(i+1)*32], i, t, prevFirstTx, rows, off, runs)
			if err != nil {
				return nil, err
			}
			t.pages = append(t.pages, p)
			prevFirstTx = p.firstTx
			rows += uint64(p.rows)
			off += uint64(p.length)
			runs += uint64(p.runs)
		}
		if rows != h.recordCount || runs != t.runCount || off != t.dataLen {
			return nil, errors.New("snapshots: V11 transaction directory coverage mismatch")
		}
		cache.put(key, raw, t.pages)
		return t, nil
	}

	// Large directory (> 256 KiB): stream-authenticate every entry and the full
	// directory CRC in 64 KiB chunks, retaining only a stride-128 sparse index
	// (16 B per 4 KiB directory block, <= 64 KiB for a 16 MiB directory).
	chunkCap := int(min(dirLen, uint64(historyTxDirectoryVerifyChunk)))
	buf := sharedHistoryTxScratch.take(chunkCap)
	defer sharedHistoryTxScratch.release(buf)
	dirCRC := crc32.NewIEEE()
	sparse := make([]historyTxSparseEntry, 0, ceilDiv(numPages, historyTxSparseStride))
	var rows, off, runs, prevFirstTx, idx uint64
	dirBase := t.prefix + t.dataLen
	for dirPos := uint64(0); dirPos < dirLen; {
		n := min(uint64(chunkCap), dirLen-dirPos)
		chunk := buf[:n]
		if _, err := r.ReadAt(chunk, int64(dirBase+dirPos)); err != nil {
			return nil, err
		}
		_, _ = dirCRC.Write(chunk)
		for pos := uint64(0); pos < n; pos += historyTxEntrySize {
			p, err := validateHistoryTxDirEntry(chunk[pos:pos+historyTxEntrySize], idx, t, prevFirstTx, rows, off, runs)
			if err != nil {
				return nil, err
			}
			if idx%historyTxSparseStride == 0 {
				sparse = append(sparse, historyTxSparseEntry{firstTx: p.firstTx, first: p.first, page: uint32(idx)})
			}
			prevFirstTx = p.firstTx
			rows += uint64(p.rows)
			off += uint64(p.length)
			runs += uint64(p.runs)
			idx++
		}
		dirPos += n
	}
	if dirCRC.Sum32() != wantCRC {
		return nil, errors.New("snapshots: V11 transaction directory checksum mismatch")
	}
	if rows != h.recordCount || runs != t.runCount || off != t.dataLen || idx != numPages {
		return nil, errors.New("snapshots: V11 transaction directory coverage mismatch")
	}
	t.sparse = sparse
	return t, nil
}

func (t *historyTxTable) readDirEntry(index int) (historyTxPage, error) {
	if t == nil || index < 0 || uint64(index) >= t.pageCount() {
		return historyTxPage{}, errors.New("snapshots: transaction page outside table")
	}
	if len(t.pages) > 0 {
		return t.pages[index], nil
	}
	if t.r == nil {
		return historyTxPage{}, errors.New("snapshots: transaction table reader detached")
	}
	var raw [historyTxEntrySize]byte
	if _, err := t.r.ReadAt(raw[:], int64(t.prefix+t.dataLen+uint64(index)*historyTxEntrySize)); err != nil {
		return historyTxPage{}, err
	}
	return decodeHistoryTxEntryBytes(raw[:], t)
}

func (t *historyTxTable) page(index int) ([]historyTxRun, error) {
	if t == nil || index < 0 || uint64(index) >= t.pageCount() {
		return nil, errors.New("snapshots: transaction page outside table")
	}
	t.mu.Lock()
	if v, ok := t.cache[index]; ok {
		t.mu.Unlock()
		return v, nil
	}
	t.mu.Unlock()

	p, err := t.readDirEntry(index)
	if err != nil {
		return nil, err
	}
	var nextTx uint64
	nextIdx := uint64(index) + 1
	if nextIdx < t.pageCount() {
		if len(t.pages) > 0 {
			nextTx = t.pages[nextIdx].firstTx
		} else if nextIdx%historyTxSparseStride == 0 && int(nextIdx/historyTxSparseStride) < len(t.sparse) {
			nextTx = t.sparse[nextIdx/historyTxSparseStride].firstTx
		} else {
			np, err := t.readDirEntry(int(nextIdx))
			if err != nil {
				return nil, err
			}
			nextTx = np.firstTx
		}
	}
	return t.pageWithEntry(index, p, nextTx)
}

func (t *historyTxTable) pageWithEntry(index int, p historyTxPage, nextTx uint64) ([]historyTxRun, error) {
	if t == nil || index < 0 || uint64(index) >= t.pageCount() {
		return nil, errors.New("snapshots: transaction page outside table")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if v, ok := t.cache[index]; ok {
		return v, nil
	}
	if t.r == nil {
		return nil, errors.New("snapshots: transaction table reader detached")
	}
	raw := sharedHistoryTxScratch.take(int(p.length))
	defer sharedHistoryTxScratch.release(raw)
	if _, err := t.r.ReadAt(raw, int64(t.prefix+p.off)); err != nil {
		return nil, err
	}
	entry, err := encodeHistoryTxEntry(p)
	if err != nil {
		return nil, err
	}
	if historyTxPageCRC(uint64(index), entry[:], raw) != p.crc {
		return nil, errors.New("snapshots: V11 transaction page checksum mismatch")
	}
	key := historyTxRunKey{entry: entry, index: uint64(index), records: t.recordCount, to: t.to, nextTx: nextTx}
	if runs, ok := sharedHistoryTxRuns.get(key, raw); ok {
		t.rememberPage(index, runs)
		return runs, nil
	}
	runs := make([]historyTxRun, 0, p.runs)
	pos := 0
	tx := p.firstTx
	first := uint64(p.first)
	read := func() (uint64, error) {
		if pos >= len(raw) {
			return 0, io.ErrUnexpectedEOF
		}
		v, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return 0, errors.New("snapshots: invalid transaction varint")
		}
		pos += n
		return v, nil
	}
	hasNext := uint64(index)+1 < t.pageCount()
	for i := uint16(0); i < p.runs; i++ {
		delta, err := read()
		if err != nil {
			return nil, err
		}
		count, err := read()
		if err != nil {
			return nil, err
		}
		if i == 0 && delta != 0 || i > 0 && delta == 0 || delta > math.MaxUint64-tx || count == 0 || count > math.MaxUint32 || first > t.recordCount || count > t.recordCount-first {
			return nil, errors.New("snapshots: invalid transaction run")
		}
		tx += delta
		if tx > t.to || hasNext && tx >= nextTx {
			return nil, errors.New("snapshots: transaction run outside page bounds")
		}
		runs = append(runs, historyTxRun{tx: tx, first: uint32(first), count: uint32(count)})
		first += count
	}
	if pos != len(raw) || first != uint64(p.first)+uint64(p.rows) {
		return nil, errors.New("snapshots: transaction page row coverage mismatch")
	}
	sharedHistoryTxRuns.put(key, raw, runs)
	t.rememberPage(index, runs)
	return runs, nil
}

// Caller holds t.mu. Cross-open cache values contain only immutable runs; the
// mutable working set and all following reads belong to this current reader.
func (t *historyTxTable) rememberPage(index int, runs []historyTxRun) {
	cost := len(runs) * 16
	for t.cacheBytes+cost > historyTxDecodedCacheLimit && len(t.order) > 0 {
		old := t.order[0]
		t.order = t.order[1:]
		t.cacheBytes -= len(t.cache[old]) * 16
		delete(t.cache, old)
	}
	if t.cache == nil {
		t.cache = make(map[int][]historyTxRun)
	}
	t.cache[index] = runs
	t.order = append(t.order, index)
	t.cacheBytes += cost
}
func (t *historyTxTable) TxNum(ordinal uint32) (uint64, error) {
	if t == nil || uint64(ordinal) >= t.recordCount {
		return 0, errors.New("snapshots: transaction ordinal outside table")
	}
	var rows []historyTxRun
	var err error
	if len(t.pages) > 0 {
		i := sort.Search(len(t.pages), func(i int) bool { return t.pages[i].first > ordinal }) - 1
		rows, err = t.page(i)
	} else {
		rows, err = t.sparsePageByOrdinal(ordinal)
	}
	if err != nil {
		return 0, err
	}
	j := sort.Search(len(rows), func(j int) bool { return uint64(rows[j].first)+uint64(rows[j].count) > uint64(ordinal) })
	if j == len(rows) || rows[j].first > ordinal {
		return 0, errors.New("snapshots: uncovered transaction ordinal")
	}
	return rows[j].tx, nil
}

func (t *historyTxTable) sparsePageByOrdinal(ordinal uint32) ([]historyTxRun, error) {
	if len(t.sparse) == 0 || t.r == nil {
		return nil, errors.New("snapshots: transaction page outside table")
	}
	sb := sort.Search(len(t.sparse), func(i int) bool { return t.sparse[i].first > ordinal }) - 1
	if sb < 0 {
		return nil, errors.New("snapshots: transaction page outside table")
	}
	startPage := uint64(t.sparse[sb].page)
	count := min(historyTxSparseStride, t.pageCount()-startPage)
	var dirBuf [historyTxSparseStride * historyTxEntrySize]byte
	rawDir := dirBuf[:count*historyTxEntrySize]
	if _, err := t.r.ReadAt(rawDir, int64(t.prefix+t.dataLen+startPage*historyTxEntrySize)); err != nil {
		return nil, err
	}
	local := sort.Search(int(count), func(i int) bool {
		return binary.BigEndian.Uint32(rawDir[i*32+8:i*32+12]) > ordinal
	}) - 1
	if local < 0 {
		return nil, errors.New("snapshots: transaction page outside table")
	}
	p, err := decodeHistoryTxEntryBytes(rawDir[local*32:(local+1)*32], t)
	if err != nil {
		return nil, err
	}
	var nextTx uint64
	if uint64(local+1) < count {
		nextTx = binary.BigEndian.Uint64(rawDir[(local+1)*32 : (local+1)*32+8])
	} else if sb+1 < len(t.sparse) {
		nextTx = t.sparse[sb+1].firstTx
	}
	return t.pageWithEntry(int(startPage)+local, p, nextTx)
}

func (t *historyTxTable) bound(tx uint64, strict bool) (uint64, error) {
	if t == nil {
		return 0, errors.New("snapshots: missing transaction table")
	}
	if t.pageCount() == 0 {
		return 0, nil
	}
	var p historyTxPage
	var runs []historyTxRun
	var err error
	if len(t.pages) > 0 {
		i := sort.Search(len(t.pages), func(i int) bool { return t.pages[i].firstTx > tx }) - 1
		if i < 0 {
			return 0, nil
		}
		p = t.pages[i]
		runs, err = t.page(i)
	} else {
		var found bool
		p, runs, found, err = t.sparsePageByTx(tx)
		if err != nil {
			return 0, err
		}
		if !found {
			return 0, nil
		}
	}
	if err != nil {
		return 0, err
	}
	j := sort.Search(len(runs), func(j int) bool {
		if strict {
			return runs[j].tx > tx
		}
		return runs[j].tx >= tx
	})
	if j < len(runs) {
		return uint64(runs[j].first), nil
	}
	return uint64(p.first) + uint64(p.rows), nil
}

func (t *historyTxTable) sparsePageByTx(tx uint64) (historyTxPage, []historyTxRun, bool, error) {
	if len(t.sparse) == 0 {
		return historyTxPage{}, nil, false, nil
	}
	if t.r == nil {
		return historyTxPage{}, nil, false, errors.New("snapshots: transaction table reader detached")
	}
	sb := sort.Search(len(t.sparse), func(i int) bool { return t.sparse[i].firstTx > tx }) - 1
	if sb < 0 {
		return historyTxPage{}, nil, false, nil
	}
	startPage := uint64(t.sparse[sb].page)
	count := min(historyTxSparseStride, t.pageCount()-startPage)
	var dirBuf [historyTxSparseStride * historyTxEntrySize]byte
	rawDir := dirBuf[:count*historyTxEntrySize]
	if _, err := t.r.ReadAt(rawDir, int64(t.prefix+t.dataLen+startPage*historyTxEntrySize)); err != nil {
		return historyTxPage{}, nil, false, err
	}
	local := sort.Search(int(count), func(i int) bool {
		return binary.BigEndian.Uint64(rawDir[i*32:i*32+8]) > tx
	}) - 1
	if local < 0 {
		return historyTxPage{}, nil, false, nil
	}
	p, err := decodeHistoryTxEntryBytes(rawDir[local*32:(local+1)*32], t)
	if err != nil {
		return historyTxPage{}, nil, false, err
	}
	var nextTx uint64
	if uint64(local+1) < count {
		nextTx = binary.BigEndian.Uint64(rawDir[(local+1)*32 : (local+1)*32+8])
	} else if sb+1 < len(t.sparse) {
		nextTx = t.sparse[sb+1].firstTx
	}
	runs, err := t.pageWithEntry(int(startPage)+local, p, nextTx)
	if err != nil {
		return historyTxPage{}, nil, false, err
	}
	return p, runs, true, nil
}

func (t *historyTxTable) Bounds(from, to uint64) (uint64, uint64, error) {
	if from > to {
		return 0, 0, errors.New("snapshots: inverted transaction range")
	}
	a, err := t.bound(from, false)
	if err != nil {
		return 0, 0, err
	}
	b, err := t.bound(to, true)
	return a, b, err
}

// IterateRange streams every chronological transaction run with tx in [fromTx, toTx].
// It works seamlessly on both inline (<=256 KiB) and sparse (>256 KiB) GTTRUN11 directories.
func (t *historyTxTable) IterateRange(fromTx, toTx uint64, fn func(historyTxRun) (bool, error)) error {
	if t == nil {
		return errors.New("snapshots: missing transaction table")
	}
	if fromTx > toTx {
		return errors.New("snapshots: inverted transaction range")
	}
	total := t.pageCount()
	if total == 0 || toTx < t.from || fromTx > t.to {
		return nil
	}
	startPage := uint64(0)
	if len(t.pages) > 0 {
		i := sort.Search(len(t.pages), func(i int) bool { return t.pages[i].firstTx > fromTx }) - 1
		if i > 0 {
			startPage = uint64(i)
		}
	} else if len(t.sparse) > 0 {
		sb := sort.Search(len(t.sparse), func(i int) bool { return t.sparse[i].firstTx > fromTx }) - 1
		if sb >= 0 {
			blockStart := uint64(t.sparse[sb].page)
			count := min(historyTxSparseStride, total-blockStart)
			var dirBuf [historyTxSparseStride * historyTxEntrySize]byte
			rawDir := dirBuf[:count*historyTxEntrySize]
			if _, err := t.r.ReadAt(rawDir, int64(t.prefix+t.dataLen+blockStart*historyTxEntrySize)); err != nil {
				return err
			}
			local := sort.Search(int(count), func(i int) bool {
				return binary.BigEndian.Uint64(rawDir[i*32:i*32+8]) > fromTx
			}) - 1
			if local > 0 {
				startPage = blockStart + uint64(local)
			} else {
				startPage = blockStart
			}
		}
	}
	for pageIdx := startPage; pageIdx < total; pageIdx++ {
		runs, err := t.page(int(pageIdx))
		if err != nil {
			return err
		}
		if len(runs) == 0 {
			continue
		}
		if runs[0].tx > toTx {
			return nil
		}
		startRun := 0
		if pageIdx == startPage && runs[0].tx < fromTx {
			startRun = sort.Search(len(runs), func(j int) bool { return runs[j].tx >= fromTx })
		}
		for j := startRun; j < len(runs); j++ {
			r := runs[j]
			if r.tx > toTx {
				return nil
			}
			if r.tx < fromTx {
				continue
			}
			cont, err := fn(r)
			if err != nil || !cont {
				return err
			}
		}
	}
	return nil
}
func (t *historyTxTable) Check() error {
	if len(t.pages) > 0 {
		for i := range t.pages {
			if _, err := t.page(i); err != nil {
				return err
			}
		}
		return nil
	}
	total := t.pageCount()
	if total == 0 {
		return nil
	}
	if t.r == nil {
		return errors.New("snapshots: transaction table reader detached")
	}
	var dirBuf [historyTxSparseStride * historyTxEntrySize]byte
	for startPage := uint64(0); startPage < total; startPage += historyTxSparseStride {
		count := min(historyTxSparseStride, total-startPage)
		rawDir := dirBuf[:count*historyTxEntrySize]
		if _, err := t.r.ReadAt(rawDir, int64(t.prefix+t.dataLen+startPage*historyTxEntrySize)); err != nil {
			return err
		}
		sb := int(startPage / historyTxSparseStride)
		for j := uint64(0); j < count; j++ {
			p, err := decodeHistoryTxEntryBytes(rawDir[j*32:(j+1)*32], t)
			if err != nil {
				return err
			}
			var nextTx uint64
			if j+1 < count {
				nextTx = binary.BigEndian.Uint64(rawDir[(j+1)*32 : (j+1)*32+8])
			} else if sb+1 < len(t.sparse) {
				nextTx = t.sparse[sb+1].firstTx
			}
			if _, err := t.pageWithEntry(int(startPage+j), p, nextTx); err != nil {
				return err
			}
		}
	}
	return nil
}

// Chronological build scratch; an oversized routing directory disables V11
// before posting ETL is consumed, retaining the ordinary V10 build path.
type historyTxBuilder struct {
	file                     *os.File
	writer                   *bufio.Writer
	name                     string
	pages                    []historyTxPage
	current                  []historyTxRun
	rows, runs, dataLen      uint64
	lastTx                   uint64
	pending                  historyTxRun
	have, finished, tooLarge bool
}

func newHistoryTxBuilder(dir, base string) (*historyTxBuilder, error) {
	f, n, err := createStateDomainChangeBinaryTempFileInDir(dir, base+".tx-runs")
	if err != nil {
		return nil, err
	}
	return &historyTxBuilder{file: f, name: n, writer: bufio.NewWriterSize(f, 64<<10)}, nil
}
func (b *historyTxBuilder) AddRun(tx uint64, ordinal, count uint32) error {
	if b == nil || b.finished || count == 0 || uint64(ordinal) != b.rows || uint64(count) > math.MaxUint32-b.rows || (b.have && tx <= b.lastTx) {
		return errors.New("snapshots: invalid chronological transaction run")
	}
	if b.have {
		if err := b.finishRun(); err != nil {
			return err
		}
	}
	b.pending = historyTxRun{tx: tx, first: ordinal, count: count}
	b.have = true
	b.rows += uint64(count)
	b.lastTx = tx
	return nil
}
func (b *historyTxBuilder) Add(tx uint64, ordinal uint32) error {
	if b == nil || b.finished || uint64(ordinal) != b.rows || b.rows == math.MaxUint32 || b.have && tx < b.lastTx {
		return errors.New("snapshots: invalid chronological transaction run")
	}
	if !b.have {
		b.pending = historyTxRun{tx: tx, first: ordinal, count: 1}
		b.have = true
	} else if tx == b.lastTx {
		b.pending.count++
	} else {
		if err := b.finishRun(); err != nil {
			return err
		}
		b.pending = historyTxRun{tx: tx, first: ordinal, count: 1}
	}
	b.rows++
	b.lastTx = tx
	return nil
}
func (b *historyTxBuilder) finishRun() error {
	b.runs++
	if b.tooLarge {
		return nil
	}
	b.current = append(b.current, b.pending)
	if len(b.current) == int(historyTxPageRuns) {
		return b.flush()
	}
	return nil
}
func (b *historyTxBuilder) flush() error {
	if len(b.current) == 0 {
		return nil
	}
	if (len(b.pages)+1)*32 > historyTxDirectoryLimit {
		b.tooLarge = true
		b.current = nil
		return nil
	}
	p := historyTxPage{firstTx: b.current[0].tx, first: b.current[0].first, off: b.dataLen, runs: uint16(len(b.current))}
	var raw []byte
	previous := p.firstTx
	for _, r := range b.current {
		raw = binary.AppendUvarint(raw, r.tx-previous)
		raw = binary.AppendUvarint(raw, uint64(r.count))
		previous = r.tx
		p.rows += r.count
	}
	p.length = uint16(len(raw))
	entry, err := encodeHistoryTxEntry(p)
	if err != nil {
		return err
	}
	p.crc = historyTxPageCRC(uint64(len(b.pages)), entry[:], raw)
	if _, err := b.writer.Write(raw); err != nil {
		return err
	}
	b.dataLen += uint64(len(raw))
	b.pages = append(b.pages, p)
	b.current = b.current[:0]
	return nil
}
func (b *historyTxBuilder) Finish() error {
	if b == nil {
		return errors.New("snapshots: nil transaction builder")
	}
	if b.finished {
		return nil
	}
	if b.have {
		if err := b.finishRun(); err != nil {
			return err
		}
	}
	if err := b.flush(); err != nil {
		return err
	}
	if err := b.writer.Flush(); err != nil {
		return err
	}
	b.finished = true
	return nil
}
func (b *historyTxBuilder) AppendTo(w io.Writer, prefix uint64, owners bool) error {
	if err := b.Finish(); err != nil {
		return err
	}
	if b.tooLarge {
		return errors.New("snapshots: transaction directory exceeds bound")
	}
	if _, err := b.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if _, err := io.Copy(w, b.file); err != nil {
		return err
	}
	var dirBatch [historyTxSparseStride * historyTxEntrySize]byte
	dirCRC := crc32.NewIEEE()
	dirPos := 0
	for _, p := range b.pages {
		e, err := encodeHistoryTxEntry(p)
		if err != nil {
			return err
		}
		copy(dirBatch[dirPos:dirPos+int(historyTxEntrySize)], e[:])
		dirPos += int(historyTxEntrySize)
		if dirPos == len(dirBatch) {
			_, _ = dirCRC.Write(dirBatch[:dirPos])
			if _, err := w.Write(dirBatch[:dirPos]); err != nil {
				return err
			}
			dirPos = 0
		}
	}
	if dirPos > 0 {
		_, _ = dirCRC.Write(dirBatch[:dirPos])
		if _, err := w.Write(dirBatch[:dirPos]); err != nil {
			return err
		}
	}
	dirLen := uint64(len(b.pages)) * historyTxEntrySize
	var footer [64]byte
	copy(footer[:8], historyTxMagic[:])
	binary.BigEndian.PutUint64(footer[8:16], prefix)
	binary.BigEndian.PutUint64(footer[16:24], b.dataLen)
	binary.BigEndian.PutUint64(footer[24:32], dirLen)
	binary.BigEndian.PutUint64(footer[32:40], b.runs)
	binary.BigEndian.PutUint32(footer[40:44], uint32(historyTxPageRuns))
	binary.BigEndian.PutUint32(footer[44:48], 32)
	if owners {
		binary.BigEndian.PutUint32(footer[48:52], 1)
	}
	binary.BigEndian.PutUint32(footer[52:56], dirCRC.Sum32())
	binary.BigEndian.PutUint32(footer[60:], crc32.ChecksumIEEE(footer[:60]))
	_, err := w.Write(footer[:])
	return err
}
func (b *historyTxBuilder) Close() error {
	if b == nil || b.file == nil {
		return nil
	}
	err := errors.Join(b.file.Close(), os.Remove(b.name))
	b.file = nil
	b.name = ""
	return err
}

// A batch/prefix iterator shares one resolver, so its transaction interval is
// translated only once even when many logical keys land in the same segment.
func (r *historyAccessorOffsetResolver) TxBounds(from, to uint64) (uint64, uint64, error) {
	if r.boundsHave && r.boundsFrom == from && r.boundsTo == to {
		return r.boundsLower, r.boundsUpper, nil
	}
	lower, upper, err := r.h.txRuns.Bounds(from, to)
	if err != nil {
		return 0, 0, err
	}
	r.boundsHave = true
	r.boundsFrom = from
	r.boundsTo = to
	r.boundsLower = lower
	r.boundsUpper = upper
	return lower, upper, nil
}

// Joint publication validation reads the authoritative .seg in ordinal order.
// Include inline singleton ordinals: range pruning also depends on their runs.
type historyTxSequentialCursor struct {
	table     *historyTxTable
	page, run int
	rows      []historyTxRun
	next      uint64
}

func (c *historyTxSequentialCursor) Next(ordinal uint64) (uint64, error) {
	if c.table == nil || ordinal != c.next || ordinal >= c.table.recordCount {
		return 0, errors.New("snapshots: invalid sequential transaction ordinal")
	}
	for c.rows == nil || c.run == len(c.rows) || ordinal >= uint64(c.rows[c.run].first)+uint64(c.rows[c.run].count) {
		if c.rows != nil && c.run < len(c.rows) {
			c.run++
			continue
		}
		var err error
		c.rows, err = c.table.page(c.page)
		if err != nil {
			return 0, err
		}
		c.page++
		c.run = 0
	}
	r := c.rows[c.run]
	if ordinal < uint64(r.first) {
		return 0, errors.New("snapshots: sequential transaction coverage gap")
	}
	c.next++
	return r.tx, nil
}
