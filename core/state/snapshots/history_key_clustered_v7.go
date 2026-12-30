package snapshots

import (
	"bufio"
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"os"
	"sort"
	"sync"
	"unsafe"

	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

const (
	// stateDomainChangeBinaryAccessorVersionV13 is the ultra-compact key-dictionary
	// companion for key-clustered V7 (.seg gtkcseg1) segments. It stores only sorted
	// keys + (versionCount, firstSegPage, segPageSpan, minTx, maxTx), with zero
	// postings, zero GTOFFS09, zero GTOWNR10, and zero GTTRUN11.
	stateDomainChangeBinaryAccessorVersionV13   = uint32(13)
	stateDomainChangeBinaryAccessorV13BlockKeys = uint32(512)
	historyAccessorV13SparseStride              = uint64(64)
	historyAccessorV13DirectoryReadLimit        = uint64(256 << 10)
	historyAccessorV13MaxRawBlockBytes          = uint64(40 << 20)

	historyKeyClusteredFormatVersion               = uint32(1)
	historyKeyClusteredHeaderSize                  = uint64(80)
	historyKeyClusteredFooterSize                  = uint64(64)
	historyKeyClusteredPageDirEntrySize            = uint64(48)
	historyKeyClusteredMaxPageDirBytes             = uint64(64 << 20)
	historyKeyClusteredPageTargetBytes             = 256 << 10
	historyKeyClusteredPageMaxRecords              = 8192
	historyKeyClusteredPageMaxRawBytes             = uint64(64 << 20)
	historyKeyClusteredStoredRaw                   = uint32(1 << 31)
	historyKeyClusteredChronoETLBuffer             = 16 << 20
	historyKeyClusteredInlineMaxRecords            = 4096
	historyKeyClusteredInlineMaxBytes              = 2 << 20
	historyKeyClusteredCompanionInlineOrdinalLimit = 262144
	stateDomainChangeV7VerificationBufferLimit     = 32 << 20
	v7CompressedBufPoolMaxCap                      = 1 << 20 // 1 MiB drax-0 pool retention cap
	v7StreamMaxRetainedScratch                     = 1 << 20 // 1 MiB cap for sequential page/writer scratch
)

func putCBCompressedBuf(bufPtr *[]byte, stored []byte) {
	if bufPtr == nil || cap(stored) > v7CompressedBufPoolMaxCap {
		return
	}
	*bufPtr = stored[:0]
	cbCompressedBufPool.Put(bufPtr)
}

type historyChronoETLOptionsContextKey struct{}

func withHistoryChronoETLOptions(ctx context.Context, opts RestoreETLOptions) context.Context {
	if opts.TempDir == "" && opts.BufferLimit == 0 && opts.BatchSize == 0 {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, historyChronoETLOptionsContextKey{}, opts)
}

func historyChronoETLOptions(ctx context.Context) RestoreETLOptions {
	if ctx == nil {
		return RestoreETLOptions{}
	}
	v, _ := ctx.Value(historyChronoETLOptionsContextKey{}).(RestoreETLOptions)
	return v
}

var (
	historyKeyClusteredSegmentMagic = [8]byte{'g', 't', 'k', 'c', 's', 'e', 'g', '1'}
	historyKeyClusteredFooterMagic  = [8]byte{'g', 't', 'k', 'c', 'e', 'n', 'd', '1'}
	historyKeyClusteredCastagnoli   = crc32.MakeTable(crc32.Castagnoli)
)

func isHistoryKeyClusteredAccessor(version uint32) bool {
	return version == stateDomainChangeBinaryAccessorVersionV13
}

func isHistoryKeyClusteredSegmentVersion(version uint32) bool {
	return version == stateDomainChangeBinaryVersionV7
}

func isHistorySelfIndexedFormat(segVersion, accVersion uint32) bool {
	return segVersion == stateDomainChangeBinaryVersionV7 && isHistoryKeyClusteredAccessor(accVersion)
}

func historyAccessorSupportsSparse(version uint32) bool {
	return isHistoryKeyClusteredAccessor(version)
}

func (h stateDomainChangeBinaryAccessorV6Header) effectiveBlockKeys() uint32 {
	if h.blockKeys != 0 {
		return h.blockKeys
	}
	return stateDomainChangeBinaryAccessorV13BlockKeys
}

func (h stateDomainChangeBinaryAccessorV6Header) sparseStride() uint64 {
	return historyAccessorV13SparseStride
}

func (h stateDomainChangeBinaryAccessorV6Header) sparseReadLimit() uint64 {
	return historyAccessorV13DirectoryReadLimit
}

func historyAccessorFileEnd(h stateDomainChangeBinaryAccessorV6Header) uint64 {
	return h.headerSize + h.blockDirLen + h.keyDataLen
}

// historyKeyClusteredPageDirEntry describes one contiguous key-clustered page
// inside a V7 (.seg gtkcseg1) container.
type historyKeyClusteredPageDirEntry struct {
	firstKeyID uint32
	lastKeyID  uint32
	minTx      uint64
	maxTx      uint64
	physOff    uint64
	storedLen  uint32 // bit 31 = historyKeyClusteredStoredRaw
	rawLen     uint32
	crc32c     uint32
	recCount   uint32
}

type historyKeyClusteredCacheItem struct {
	pageIdx int
	raw     []byte
}

// historyKeyClusteredSegmentReader serves random key lookups, chronological
// scans, and StateTxRange queries from a V7 key-clustered .seg file.
type historyKeyClusteredSegmentReader struct {
	f             historySegmentReader
	physSize      uint64
	header        stateDomainChangeBinaryHeader
	keyCount      uint64
	dictDigest    [sha256.Size]byte
	txRangeCount  uint64
	payloadStart  uint64
	pageDirOff    uint64
	logicalSize   uint64
	totalKeyBytes uint64
	pages         []historyKeyClusteredPageDirEntry

	mu            sync.Mutex
	cacheLimit    int
	cacheBytes    int
	cacheMaxBytes int
	cacheEntries  map[int]*list.Element
	cacheLRU      *list.List
	sharedBlocks  *compressedBlockSharedCache
	sharedID      uint64
	closed        bool
}

func readHistoryKeyClusteredLogicalBytes(r io.ReaderAt, physSize uint64) (uint64, error) {
	if physSize < historyKeyClusteredHeaderSize+historyKeyClusteredFooterSize+8 {
		return 0, errors.New("snapshots: truncated key-clustered V7 history segment")
	}
	var hdr [historyKeyClusteredHeaderSize]byte
	if _, err := r.ReadAt(hdr[:], 0); err != nil {
		return 0, err
	}
	if !bytes.Equal(hdr[:8], historyKeyClusteredSegmentMagic[:]) ||
		binary.BigEndian.Uint32(hdr[8:12]) != historyKeyClusteredFormatVersion ||
		binary.BigEndian.Uint32(hdr[12:16]) != stateDomainChangeBinaryVersionV7 {
		return 0, errors.New("snapshots: invalid key-clustered V7 history header")
	}
	var ftr [historyKeyClusteredFooterSize]byte
	if _, err := r.ReadAt(ftr[:], int64(physSize-historyKeyClusteredFooterSize)); err != nil {
		return 0, err
	}
	if !bytes.Equal(ftr[:8], historyKeyClusteredFooterMagic[:]) {
		return 0, errors.New("snapshots: invalid key-clustered V7 history footer magic")
	}
	if binary.BigEndian.Uint32(ftr[60:64]) != crc32.Checksum(ftr[:60], historyKeyClusteredCastagnoli) {
		return 0, errors.New("snapshots: key-clustered V7 history footer checksum mismatch")
	}
	if binary.BigEndian.Uint32(ftr[44:48]) != crc32.Checksum(hdr[:], historyKeyClusteredCastagnoli) {
		return 0, errors.New("snapshots: key-clustered V7 history header checksum mismatch")
	}
	for i := 56; i < 60; i++ {
		if ftr[i] != 0 {
			return 0, errors.New("snapshots: key-clustered V7 history footer reserved bytes non-zero")
		}
	}
	return binary.BigEndian.Uint64(ftr[32:40]), nil
}

// openHistoryKeyClusteredSegmentFromFileContext takes ownership of file on both
// success and error paths and validates the complete header, footer, and page
// directory before returning.
func openHistoryKeyClusteredSegmentFromFileContext(ctx context.Context, file *os.File, stat os.FileInfo, cacheLimit int) (*historyKeyClusteredSegmentReader, error) {
	if stat.Size() < 0 {
		_ = file.Close()
		return nil, errors.New("snapshots: negative key-clustered V7 segment size")
	}
	physSize := uint64(stat.Size())
	phys := newHistoryPhysicalPages(ctx, file, physSize, historyDirectoryPageSize)
	r, err := openHistoryKeyClusteredSegmentReaderContext(ctx, phys, physSize, cacheLimit)
	if err != nil {
		_ = phys.Close()
		return nil, err
	}
	return r, nil
}

func openHistoryKeyClusteredSegmentReaderContext(ctx context.Context, f historySegmentReader, physSize uint64, cacheLimit int) (*historyKeyClusteredSegmentReader, error) {
	if physSize < historyKeyClusteredHeaderSize+historyKeyClusteredFooterSize+8 || physSize > math.MaxInt64 {
		return nil, errors.New("snapshots: invalid key-clustered V7 segment file size")
	}
	readerAt := contextReaderAt{ctx: ctx, r: f}

	var hdr [historyKeyClusteredHeaderSize]byte
	if _, err := readerAt.ReadAt(hdr[:], 0); err != nil {
		return nil, err
	}
	if !bytes.Equal(hdr[:8], historyKeyClusteredSegmentMagic[:]) {
		return nil, errors.New("snapshots: invalid key-clustered V7 magic")
	}
	formatVer := binary.BigEndian.Uint32(hdr[8:12])
	logicalVer := binary.BigEndian.Uint32(hdr[12:16])
	if formatVer != historyKeyClusteredFormatVersion || logicalVer != stateDomainChangeBinaryVersionV7 {
		return nil, fmt.Errorf("snapshots: unsupported key-clustered segment format=%d logical=%d", formatVer, logicalVer)
	}
	fromTx := binary.BigEndian.Uint64(hdr[16:24])
	toTx := binary.BigEndian.Uint64(hdr[24:32])
	recCount := binary.BigEndian.Uint64(hdr[32:40])
	keyCount := binary.BigEndian.Uint64(hdr[40:48])
	if fromTx > toTx || recCount > math.MaxUint32 || keyCount > math.MaxUint32 || (recCount == 0) != (keyCount == 0) || keyCount > recCount {
		return nil, errors.New("snapshots: invalid key-clustered V7 header counts/range")
	}
	var dictDigest [sha256.Size]byte
	copy(dictDigest[:], hdr[48:80])

	var ftr [historyKeyClusteredFooterSize]byte
	if _, err := readerAt.ReadAt(ftr[:], int64(physSize-historyKeyClusteredFooterSize)); err != nil {
		return nil, err
	}
	if !bytes.Equal(ftr[:8], historyKeyClusteredFooterMagic[:]) {
		return nil, errors.New("snapshots: invalid key-clustered V7 footer magic")
	}
	if binary.BigEndian.Uint32(ftr[60:64]) != crc32.Checksum(ftr[:60], historyKeyClusteredCastagnoli) {
		return nil, errors.New("snapshots: key-clustered V7 footer checksum mismatch")
	}
	if binary.BigEndian.Uint32(ftr[44:48]) != crc32.Checksum(hdr[:], historyKeyClusteredCastagnoli) {
		return nil, errors.New("snapshots: key-clustered V7 header checksum mismatch")
	}
	totalKeyBytes := binary.BigEndian.Uint64(ftr[48:56])
	for i := 56; i < 60; i++ {
		if ftr[i] != 0 {
			return nil, errors.New("snapshots: key-clustered V7 footer reserved bytes non-zero")
		}
	}
	if recCount == 0 {
		if totalKeyBytes != 0 {
			return nil, errors.New("snapshots: empty key-clustered V7 segment has non-zero totalKeyBytes")
		}
	} else if totalKeyBytes < recCount || totalKeyBytes > recCount*uint64(math.MaxUint16) {
		return nil, errors.New("snapshots: key-clustered V7 footer totalKeyBytes out of bounds")
	}

	pageCount := binary.BigEndian.Uint64(ftr[8:16])
	pageDirOff := binary.BigEndian.Uint64(ftr[16:24])
	pageDirLen := binary.BigEndian.Uint64(ftr[24:32])
	totalUncompressed := binary.BigEndian.Uint64(ftr[32:40])
	pageDirCRC := binary.BigEndian.Uint32(ftr[40:44])

	if (pageCount == 0) != (recCount == 0) {
		return nil, errors.New("snapshots: key-clustered V7 page count mismatch with record count")
	}
	if pageCount > historyKeyClusteredMaxPageDirBytes/historyKeyClusteredPageDirEntrySize ||
		pageDirLen != pageCount*historyKeyClusteredPageDirEntrySize {
		return nil, errors.New("snapshots: key-clustered V7 page directory size invalid or excessive")
	}
	dirEnd, overflow := checkedAdd(pageDirOff, pageDirLen)
	if overflow || dirEnd+historyKeyClusteredFooterSize != physSize {
		return nil, errors.New("snapshots: key-clustered V7 page directory bounds mismatch")
	}

	var txCountRaw [8]byte
	if _, err := readerAt.ReadAt(txCountRaw[:], int64(historyKeyClusteredHeaderSize)); err != nil {
		return nil, err
	}
	txRangeCount := binary.BigEndian.Uint64(txCountRaw[:])
	if txRangeCount > (math.MaxUint64-historyKeyClusteredHeaderSize-8)/stateDomainChangeBinaryTxRangeSize {
		return nil, errors.New("snapshots: key-clustered V7 tx-range count overflow")
	}
	payloadStart := historyKeyClusteredHeaderSize + 8 + txRangeCount*stateDomainChangeBinaryTxRangeSize
	if payloadStart > pageDirOff {
		return nil, errors.New("snapshots: key-clustered V7 tx-range table overlaps page directory")
	}

	pages := make([]historyKeyClusteredPageDirEntry, pageCount)
	var sumRaw uint64 = payloadStart
	if pageCount > 0 {
		dirBytes := make([]byte, pageDirLen)
		if _, err := readerAt.ReadAt(dirBytes, int64(pageDirOff)); err != nil {
			return nil, err
		}
		if crc32.Checksum(dirBytes, historyKeyClusteredCastagnoli) != pageDirCRC {
			return nil, errors.New("snapshots: key-clustered V7 page directory checksum mismatch")
		}
		expectedPhys := payloadStart
		var sumRecs uint64
		for i := uint64(0); i < pageCount; i++ {
			off := i * historyKeyClusteredPageDirEntrySize
			e := historyKeyClusteredPageDirEntry{
				firstKeyID: binary.BigEndian.Uint32(dirBytes[off : off+4]),
				lastKeyID:  binary.BigEndian.Uint32(dirBytes[off+4 : off+8]),
				minTx:      binary.BigEndian.Uint64(dirBytes[off+8 : off+16]),
				maxTx:      binary.BigEndian.Uint64(dirBytes[off+16 : off+24]),
				physOff:    binary.BigEndian.Uint64(dirBytes[off+24 : off+32]),
				storedLen:  binary.BigEndian.Uint32(dirBytes[off+32 : off+36]),
				rawLen:     binary.BigEndian.Uint32(dirBytes[off+36 : off+40]),
				crc32c:     binary.BigEndian.Uint32(dirBytes[off+40 : off+44]),
				recCount:   binary.BigEndian.Uint32(dirBytes[off+44 : off+48]),
			}
			storedBytes := uint64(e.storedLen &^ historyKeyClusteredStoredRaw)
			isRaw := e.storedLen&historyKeyClusteredStoredRaw != 0
			if e.physOff != expectedPhys || storedBytes == 0 || storedBytes > pageDirOff-expectedPhys {
				return nil, errors.New("snapshots: key-clustered V7 page physical bounds invalid")
			}
			if e.rawLen == 0 || uint64(e.rawLen) > historyKeyClusteredPageMaxRawBytes || storedBytes > historyKeyClusteredPageMaxRawBytes+1024 || (isRaw && storedBytes != uint64(e.rawLen)) {
				return nil, errors.New("snapshots: key-clustered V7 page raw length invalid")
			}
			if e.recCount == 0 || uint64(e.recCount) > uint64(e.rawLen) || e.firstKeyID > e.lastKeyID || uint64(e.lastKeyID) >= keyCount {
				return nil, errors.New("snapshots: key-clustered V7 page key/record range invalid")
			}
			if e.minTx < fromTx || e.minTx > e.maxTx || e.maxTx > toTx {
				return nil, errors.New("snapshots: key-clustered V7 page tx range invalid")
			}
			if i == 0 {
				if e.firstKeyID != 0 {
					return nil, errors.New("snapshots: key-clustered V7 first page must start at keyID 0")
				}
			} else {
				prev := pages[i-1]
				if e.firstKeyID != prev.lastKeyID && e.firstKeyID != prev.lastKeyID+1 {
					return nil, errors.New("snapshots: key-clustered V7 page keyIDs are not contiguous")
				}
				if e.firstKeyID == prev.lastKeyID && prev.firstKeyID == prev.lastKeyID && e.firstKeyID == e.lastKeyID && e.minTx < prev.maxTx {
					return nil, errors.New("snapshots: key-clustered V7 multi-page hot key tx bounds regressed")
				}
			}
			expectedPhys += storedBytes
			sumRecs += uint64(e.recCount)
			sumRaw, overflow = checkedAdd(sumRaw, uint64(e.rawLen))
			if overflow {
				return nil, errors.New("snapshots: key-clustered V7 logical size overflow")
			}
			pages[i] = e
		}
		if expectedPhys != pageDirOff {
			return nil, errors.New("snapshots: key-clustered V7 page coverage gap before directory")
		}
		if sumRecs != recCount || uint64(pages[pageCount-1].lastKeyID)+1 != keyCount {
			return nil, errors.New("snapshots: key-clustered V7 page summary counts mismatch header")
		}
	} else {
		if payloadStart != pageDirOff || crc32.Checksum(nil, historyKeyClusteredCastagnoli) != pageDirCRC {
			return nil, errors.New("snapshots: empty key-clustered V7 segment has unexpected payload/CRC")
		}
	}
	if sumRaw != totalUncompressed {
		return nil, errors.New("snapshots: key-clustered V7 uncompressed size mismatch footer")
	}

	if cacheLimit < 0 {
		cacheLimit = 0
	}
	r := &historyKeyClusteredSegmentReader{
		f:        f,
		physSize: physSize,
		header: stateDomainChangeBinaryHeader{
			version:   stateDomainChangeBinaryVersionV7,
			fromTxNum: fromTx,
			toTxNum:   toTx,
			count:     recCount,
		},
		keyCount:      keyCount,
		dictDigest:    dictDigest,
		txRangeCount:  txRangeCount,
		payloadStart:  payloadStart,
		pageDirOff:    pageDirOff,
		logicalSize:   totalUncompressed,
		totalKeyBytes: totalKeyBytes,
		pages:         pages,
		cacheLimit:    cacheLimit,
		cacheMaxBytes: cacheLimit * historyKeyClusteredPageTargetBytes,
	}
	if cacheLimit > 0 {
		r.cacheEntries = make(map[int]*list.Element, min(cacheLimit, 16))
		r.cacheLRU = list.New()
	}
	return r, nil
}

func (r *historyKeyClusteredSegmentReader) BinaryHeader() stateDomainChangeBinaryHeader {
	return r.header
}

func (r *historyKeyClusteredSegmentReader) LogicalSize() uint64 {
	return r.logicalSize
}

func (r *historyKeyClusteredSegmentReader) DictionaryDigest() [sha256.Size]byte {
	return r.dictDigest
}

func (r *historyKeyClusteredSegmentReader) detachContext() {
	if r == nil {
		return
	}
	if pages, ok := r.f.(*historyAccessorPages); ok {
		pages.detachContext()
	}
}

func (r *historyKeyClusteredSegmentReader) attachSharedBlockCache(cache *compressedBlockSharedCache) bool {
	if r == nil || cache == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return false
	}
	if r.sharedID == 0 {
		r.sharedID = nextCompressedBlockReaderID.Add(1)
	}
	r.sharedBlocks = cache
	r.cacheLimit = 0
	r.cacheBytes = 0
	r.cacheMaxBytes = 0
	r.cacheEntries = nil
	r.cacheLRU = nil
	return true
}

// metadataChargeBytes returns the true resident memory footprint of this V7
// reader (its private page directory + descriptor overhead, plus bounded
// private page LRU capacity if not backed by the shared decoded-block cache).
func (r *historyKeyClusteredSegmentReader) metadataChargeBytes() int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	shared := r.sharedBlocks != nil
	maxBytes := r.cacheMaxBytes
	if maxBytes <= 0 && r.cacheLimit > 0 {
		maxBytes = r.cacheLimit * historyKeyClusteredPageTargetBytes
	}
	r.mu.Unlock()
	charge := cap(r.pages)*int(unsafe.Sizeof(historyKeyClusteredPageDirEntry{})) + (64 << 10)
	if !shared && maxBytes > 0 {
		charge += maxBytes
	}
	return charge
}

// ReadAt serves the unencrypted header and StateTxRange table [0..payloadStart)
// directly so all existing StateTxRange table helpers work transparently.
func (r *historyKeyClusteredSegmentReader) ReadAt(p []byte, off int64) (int, error) {
	if r == nil {
		return 0, os.ErrClosed
	}
	if off < 0 {
		return 0, errors.New("snapshots: negative offset on key-clustered V7 segment")
	}
	if len(p) == 0 {
		return 0, nil
	}
	if uint64(off) >= r.payloadStart || uint64(len(p)) > r.payloadStart-uint64(off) {
		return 0, errors.New("snapshots: raw ReadAt beyond key-clustered V7 StateTxRange table is unsupported")
	}
	return r.f.ReadAt(p, off)
}

func (r *historyKeyClusteredSegmentReader) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	shared := r.sharedBlocks
	sharedID := r.sharedID
	r.sharedBlocks = nil
	r.cacheEntries = nil
	r.cacheLRU = nil
	r.cacheBytes = 0
	f := r.f
	r.mu.Unlock()

	if shared != nil && sharedID != 0 {
		shared.purgeReader(sharedID)
	}
	if f != nil {
		return f.Close()
	}
	return nil
}

func unwrapHistoryKeyClusteredSegmentReader(r io.ReaderAt) *historyKeyClusteredSegmentReader {
	for {
		switch v := r.(type) {
		case nil:
			return nil
		case *historyKeyClusteredSegmentReader:
			return v
		case contextReaderAt:
			r = v.r
		case *stateDomainChangeHistoryReader:
			r = v.historySegmentReader
		case *borrowedHistorySegmentReader:
			if v.entry == nil || v.closed.Load() {
				return nil
			}
			r = v.entry.reader
		default:
			return nil
		}
	}
}

func (r *historyKeyClusteredSegmentReader) readPageRaw(ctx context.Context, pageIdx int) ([]byte, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	if pageIdx < 0 || pageIdx >= len(r.pages) {
		return nil, fmt.Errorf("snapshots: key-clustered V7 page %d out of range [0,%d)", pageIdx, len(r.pages))
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, os.ErrClosed
	}
	shared := r.sharedBlocks
	sharedID := r.sharedID
	if shared == nil && r.cacheEntries != nil {
		if elem, ok := r.cacheEntries[pageIdx]; ok {
			r.cacheLRU.MoveToFront(elem)
			raw := elem.Value.(*historyKeyClusteredCacheItem).raw
			r.mu.Unlock()
			return raw, nil
		}
	}
	r.mu.Unlock()

	if shared != nil && sharedID != 0 {
		if raw, ok := shared.get(sharedID, pageIdx); ok {
			return raw, nil
		}
	}

	entry := r.pages[pageIdx]
	storedBytes := int(entry.storedLen &^ historyKeyClusteredStoredRaw)
	isRaw := entry.storedLen&historyKeyClusteredStoredRaw != 0

	var raw []byte
	if isRaw {
		raw = make([]byte, storedBytes)
		if _, err := (contextReaderAt{ctx: ctx, r: r.f}).ReadAt(raw, int64(entry.physOff)); err != nil {
			return nil, err
		}
	} else {
		bufPtr := cbCompressedBufPool.Get().(*[]byte)
		stored := *bufPtr
		if cap(stored) < storedBytes {
			stored = make([]byte, storedBytes)
		} else {
			stored = stored[:storedBytes]
		}
		_, err := (contextReaderAt{ctx: ctx, r: r.f}).ReadAt(stored, int64(entry.physOff))
		if err != nil {
			putCBCompressedBuf(bufPtr, stored)
			return nil, err
		}
		_, dec, decErr := cbCodec()
		if decErr != nil {
			putCBCompressedBuf(bufPtr, stored)
			return nil, decErr
		}
		raw, err = dec.DecodeAll(stored, make([]byte, 0, entry.rawLen))
		putCBCompressedBuf(bufPtr, stored)
		if err != nil {
			return nil, fmt.Errorf("snapshots: decode key-clustered V7 page %d: %w", pageIdx, err)
		}
	}
	if uint64(len(raw)) != uint64(entry.rawLen) {
		return nil, fmt.Errorf("snapshots: key-clustered V7 page %d raw length %d != expected %d", pageIdx, len(raw), entry.rawLen)
	}
	if crc32.Checksum(raw, historyKeyClusteredCastagnoli) != entry.crc32c {
		return nil, fmt.Errorf("snapshots: key-clustered V7 page %d CRC32C mismatch", pageIdx)
	}

	if shared != nil && sharedID != 0 {
		shared.put(sharedID, pageIdx, raw)
	} else {
		r.mu.Lock()
		if !r.closed && r.cacheLimit > 0 && r.cacheEntries != nil {
			maxBytes := r.cacheMaxBytes
			if maxBytes <= 0 {
				maxBytes = r.cacheLimit * historyKeyClusteredPageTargetBytes
			}
			// KC-12: Strictly bound resident private decoded-page bytes to the
			// charged ceiling so oversized pages (>256 KiB, up to 64 MiB) can
			// never silently blow past ImmutableReadCache budgets.
			if len(raw) <= maxBytes {
				if _, exists := r.cacheEntries[pageIdx]; !exists {
					for r.cacheLRU.Len() >= r.cacheLimit || (r.cacheLRU.Len() > 0 && r.cacheBytes+len(raw) > maxBytes) {
						back := r.cacheLRU.Back()
						item := back.Value.(*historyKeyClusteredCacheItem)
						r.cacheLRU.Remove(back)
						delete(r.cacheEntries, item.pageIdx)
						r.cacheBytes -= len(item.raw)
					}
					elem := r.cacheLRU.PushFront(&historyKeyClusteredCacheItem{pageIdx: pageIdx, raw: raw})
					r.cacheEntries[pageIdx] = elem
					r.cacheBytes += len(raw)
				}
			}
		}
		r.mu.Unlock()
	}
	return raw, nil
}

// readPageRawInto decodes pageIdx directly into caller-owned scratch dst,
// bypassing BOTH sharedBlocks and the private page LRU so sequential
// compaction and verification scans neither allocate per page nor evict hot
// RPC cache entries. Returned bytes alias dst until the next call.
func (r *historyKeyClusteredSegmentReader) readPageRawInto(ctx context.Context, pageIdx int, dst []byte) ([]byte, error) {
	if err := contextError(ctx); err != nil {
		return dst[:0], err
	}
	if pageIdx < 0 || pageIdx >= len(r.pages) {
		return dst[:0], fmt.Errorf("snapshots: key-clustered V7 page %d out of range [0,%d)", pageIdx, len(r.pages))
	}
	r.mu.Lock()
	closed := r.closed
	r.mu.Unlock()
	if closed {
		return dst[:0], os.ErrClosed
	}

	entry := r.pages[pageIdx]
	storedBytes := int(entry.storedLen &^ historyKeyClusteredStoredRaw)
	isRaw := entry.storedLen&historyKeyClusteredStoredRaw != 0
	rawLen := int(entry.rawLen)

	var raw []byte
	if isRaw {
		if cap(dst) < storedBytes {
			dst = make([]byte, storedBytes)
		} else {
			dst = dst[:storedBytes]
		}
		if _, err := (contextReaderAt{ctx: ctx, r: r.f}).ReadAt(dst, int64(entry.physOff)); err != nil {
			return dst[:0], err
		}
		raw = dst
	} else {
		bufPtr := cbCompressedBufPool.Get().(*[]byte)
		stored := *bufPtr
		if cap(stored) < storedBytes {
			stored = make([]byte, storedBytes)
		} else {
			stored = stored[:storedBytes]
		}
		_, err := (contextReaderAt{ctx: ctx, r: r.f}).ReadAt(stored, int64(entry.physOff))
		if err != nil {
			putCBCompressedBuf(bufPtr, stored)
			return dst[:0], err
		}
		_, dec, decErr := cbCodec()
		if decErr != nil {
			putCBCompressedBuf(bufPtr, stored)
			return dst[:0], decErr
		}
		if cap(dst) < rawLen {
			dst = make([]byte, 0, rawLen)
		}
		raw, err = dec.DecodeAll(stored, dst[:0:rawLen])
		putCBCompressedBuf(bufPtr, stored)
		if err != nil {
			return dst[:0], fmt.Errorf("snapshots: decode key-clustered V7 page %d: %w", pageIdx, err)
		}
		// Restore full backing capacity on the returned slice (keeping len == len(raw))
		// so sequential callers reusing pageRaw never lose high-water capacity after
		// decoding a smaller page.
		if len(raw) > 0 && cap(dst) >= len(raw) && &raw[0] == &dst[:1][0] {
			raw = dst[:len(raw)]
		}
	}
	if uint64(len(raw)) != uint64(entry.rawLen) {
		return raw[:0], fmt.Errorf("snapshots: key-clustered V7 page %d raw length %d != expected %d", pageIdx, len(raw), entry.rawLen)
	}
	if crc32.Checksum(raw, historyKeyClusteredCastagnoli) != entry.crc32c {
		return raw[:0], fmt.Errorf("snapshots: key-clustered V7 page %d CRC32C mismatch", pageIdx)
	}
	return raw, nil
}

type historyKeyClusteredParsedPage struct {
	keySlots      uint64
	countsStream  []byte
	txStream      []byte
	subFlagStream []byte
	prevLenStream []byte
	prevValStream []byte
}

func parseHistoryKeyClusteredPage(raw []byte, entry historyKeyClusteredPageDirEntry) (historyKeyClusteredParsedPage, error) {
	var p historyKeyClusteredParsedPage
	pos := 0
	readUvar := func() (uint64, error) {
		if pos >= len(raw) {
			return 0, io.ErrUnexpectedEOF
		}
		v, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return 0, errors.New("snapshots: malformed key-clustered V7 page header varint")
		}
		pos += n
		return v, nil
	}
	var err error
	if p.keySlots, err = readUvar(); err != nil {
		return p, err
	}
	wantSlots := uint64(entry.lastKeyID) - uint64(entry.firstKeyID) + 1
	if p.keySlots != wantSlots {
		return p, fmt.Errorf("snapshots: key-clustered V7 page keySlots %d != expected %d", p.keySlots, wantSlots)
	}
	countsLen, err := readUvar()
	if err != nil {
		return p, err
	}
	txLen, err := readUvar()
	if err != nil {
		return p, err
	}
	subFlagLen, err := readUvar()
	if err != nil {
		return p, err
	}
	prevLenLen, err := readUvar()
	if err != nil {
		return p, err
	}
	rem := uint64(len(raw) - pos)
	if countsLen > rem || txLen > rem-countsLen || subFlagLen > rem-countsLen-txLen || prevLenLen > rem-countsLen-txLen-subFlagLen {
		return p, errors.New("snapshots: key-clustered V7 page stream lengths exceed payload")
	}
	p.countsStream = raw[pos : pos+int(countsLen)]
	pos += int(countsLen)
	p.txStream = raw[pos : pos+int(txLen)]
	pos += int(txLen)
	p.subFlagStream = raw[pos : pos+int(subFlagLen)]
	pos += int(subFlagLen)
	p.prevLenStream = raw[pos : pos+int(prevLenLen)]
	pos += int(prevLenLen)
	p.prevValStream = raw[pos:]
	return p, nil
}

func skipUvarints(buf []byte, count uint64) (int, error) {
	pos := 0
	for rem := count; rem > 0; rem-- {
		if pos >= len(buf) {
			return 0, io.ErrUnexpectedEOF
		}
		if buf[pos] < 0x80 {
			pos++
			continue
		}
		_, n := binary.Uvarint(buf[pos:])
		if n <= 0 {
			return 0, errors.New("snapshots: malformed varint in key-clustered V7 stream")
		}
		pos += n
	}
	return pos, nil
}

func sumUvarints(buf []byte, count uint64) (pos int, total uint64, err error) {
	for rem := count; rem > 0; rem-- {
		if pos >= len(buf) {
			return 0, 0, io.ErrUnexpectedEOF
		}
		var v uint64
		if buf[pos] < 0x80 {
			v = uint64(buf[pos])
			pos++
		} else {
			var n int
			v, n = binary.Uvarint(buf[pos:])
			if n <= 0 {
				return 0, 0, errors.New("snapshots: malformed varint in key-clustered V7 stream")
			}
			pos += n
		}
		var overflow bool
		total, overflow = checkedAdd(total, v)
		if overflow {
			return 0, 0, errors.New("snapshots: key-clustered V7 stream sum overflow")
		}
	}
	return pos, total, nil
}

func extractKeyRecordsFromClusteredPage(
	raw []byte,
	entry historyKeyClusteredPageDirEntry,
	keyID uint32,
	fromTx, toTx uint64,
	visit func(txNum uint64, txSubSeq uint32, prevExists bool, prev []byte) (bool, error),
) (stopped bool, lastTx uint64, err error) {
	if keyID < entry.firstKeyID || keyID > entry.lastKeyID {
		return false, 0, fmt.Errorf("snapshots: keyID %d outside page range [%d,%d]", keyID, entry.firstKeyID, entry.lastKeyID)
	}
	p, err := parseHistoryKeyClusteredPage(raw, entry)
	if err != nil {
		return false, 0, err
	}
	slot := uint64(keyID - entry.firstKeyID)

	// Sum countsStream[0..slot-1] (each stored as recsInSlot - 1).
	countsPos, minusOnes, err := sumUvarints(p.countsStream, slot)
	if err != nil {
		return false, 0, err
	}
	skipRecs, overflow := checkedAdd(minusOnes, slot)
	if overflow || skipRecs >= uint64(entry.recCount) {
		return false, 0, errors.New("snapshots: key-clustered V7 slot skip exceeds page records")
	}
	slotRecsMinus1, n := binary.Uvarint(p.countsStream[countsPos:])
	if n <= 0 {
		return false, 0, errors.New("snapshots: malformed key-clustered V7 slot count")
	}
	slotRecs, overflow := checkedAdd(slotRecsMinus1, 1)
	if overflow || slotRecs > uint64(entry.recCount)-skipRecs {
		return false, 0, errors.New("snapshots: key-clustered V7 slot record count exceeds page records")
	}

	txPos, err := skipUvarints(p.txStream, skipRecs)
	if err != nil {
		return false, 0, err
	}
	subPos, err := skipUvarints(p.subFlagStream, skipRecs)
	if err != nil {
		return false, 0, err
	}
	prevLenPos, prevByteOff, err := sumUvarints(p.prevLenStream, skipRecs)
	if err != nil {
		return false, 0, err
	}
	if prevByteOff > uint64(len(p.prevValStream)) {
		return false, 0, errors.New("snapshots: key-clustered V7 prev offset exceeds page payload")
	}

	var curTx uint64
	var prevSubSeq uint32
	for j := uint64(0); j < slotRecs; j++ {
		if txPos >= len(p.txStream) || subPos >= len(p.subFlagStream) || prevLenPos >= len(p.prevLenStream) {
			return false, 0, io.ErrUnexpectedEOF
		}
		txDelta, tn := binary.Uvarint(p.txStream[txPos:])
		if tn <= 0 {
			return false, 0, errors.New("snapshots: malformed key-clustered V7 tx varint")
		}
		txPos += tn

		subFlag, sn := binary.Uvarint(p.subFlagStream[subPos:])
		if sn <= 0 {
			return false, 0, errors.New("snapshots: malformed key-clustered V7 subFlag varint")
		}
		subPos += sn

		prevLen, pn := binary.Uvarint(p.prevLenStream[prevLenPos:])
		if pn <= 0 {
			return false, 0, errors.New("snapshots: malformed key-clustered V7 prevLen varint")
		}
		prevLenPos += pn

		if prevLen > uint64(len(p.prevValStream))-prevByteOff {
			return false, 0, errors.New("snapshots: key-clustered V7 prev value exceeds page payload")
		}
		prevBytes := p.prevValStream[prevByteOff : prevByteOff+prevLen]
		prevByteOff += prevLen

		if subFlag>>1 > math.MaxUint32 {
			return false, 0, errors.New("snapshots: key-clustered V7 txSubSeq exceeds uint32")
		}
		txSubSeq := uint32(subFlag >> 1)
		prevExists := (subFlag & 1) != 0

		if j == 0 {
			if txDelta > entry.maxTx-entry.minTx {
				return false, 0, errors.New("snapshots: key-clustered V7 base txNum exceeds page maxTx")
			}
			curTx = entry.minTx + txDelta
		} else {
			if txDelta > entry.maxTx-curTx {
				return false, 0, errors.New("snapshots: key-clustered V7 delta txNum exceeds page maxTx")
			}
			curTx += txDelta
			if txDelta == 0 && txSubSeq <= prevSubSeq {
				return false, 0, errors.New("snapshots: key-clustered V7 duplicate/out-of-order txSubSeq")
			}
		}
		prevSubSeq = txSubSeq
		lastTx = curTx

		if curTx < fromTx {
			continue
		}
		if curTx > toTx {
			return true, lastTx, nil
		}
		cont, err := visit(curTx, txSubSeq, prevExists, prevBytes)
		if err != nil {
			return false, lastTx, err
		}
		if !cont {
			return true, lastTx, nil
		}
	}
	return false, lastTx, nil
}

// iterateClusteredPageRecords validates and streams every record in raw page
// in strict (keyID, txNum, txSubSeq) order.
func iterateClusteredPageRecords(
	raw []byte,
	entry historyKeyClusteredPageDirEntry,
	visit func(keyID uint32, txNum uint64, txSubSeq uint32, prevExists bool, prev []byte) error,
) error {
	p, err := parseHistoryKeyClusteredPage(raw, entry)
	if err != nil {
		return err
	}
	countsPos, txPos, subPos, prevLenPos := 0, 0, 0, 0
	var prevByteOff uint64
	var totalRecs uint64
	var obsMinTx uint64 = math.MaxUint64
	var obsMaxTx uint64

	for slot := uint64(0); slot < p.keySlots; slot++ {
		if countsPos >= len(p.countsStream) {
			return io.ErrUnexpectedEOF
		}
		cntM1, cn := binary.Uvarint(p.countsStream[countsPos:])
		if cn <= 0 {
			return errors.New("snapshots: malformed key-clustered V7 slot count")
		}
		countsPos += cn
		slotRecs, overflow := checkedAdd(cntM1, 1)
		if overflow || slotRecs > uint64(entry.recCount)-totalRecs {
			return errors.New("snapshots: key-clustered V7 slot count exceeds page recCount")
		}
		keyID := entry.firstKeyID + uint32(slot)
		var curTx uint64
		var prevSubSeq uint32
		for j := uint64(0); j < slotRecs; j++ {
			if txPos >= len(p.txStream) || subPos >= len(p.subFlagStream) || prevLenPos >= len(p.prevLenStream) {
				return io.ErrUnexpectedEOF
			}
			txDelta, tn := binary.Uvarint(p.txStream[txPos:])
			if tn <= 0 {
				return errors.New("snapshots: malformed key-clustered V7 tx varint")
			}
			txPos += tn

			subFlag, sn := binary.Uvarint(p.subFlagStream[subPos:])
			if sn <= 0 {
				return errors.New("snapshots: malformed key-clustered V7 subFlag varint")
			}
			subPos += sn

			prevLen, pn := binary.Uvarint(p.prevLenStream[prevLenPos:])
			if pn <= 0 {
				return errors.New("snapshots: malformed key-clustered V7 prevLen varint")
			}
			prevLenPos += pn

			if prevLen > uint64(len(p.prevValStream))-prevByteOff {
				return errors.New("snapshots: key-clustered V7 prev value exceeds page payload")
			}
			prevBytes := p.prevValStream[prevByteOff : prevByteOff+prevLen]
			prevByteOff += prevLen

			if subFlag>>1 > math.MaxUint32 {
				return errors.New("snapshots: key-clustered V7 txSubSeq exceeds uint32")
			}
			txSubSeq := uint32(subFlag >> 1)
			prevExists := (subFlag & 1) != 0

			if j == 0 {
				if txDelta > entry.maxTx-entry.minTx {
					return errors.New("snapshots: key-clustered V7 base txNum exceeds page maxTx")
				}
				curTx = entry.minTx + txDelta
			} else {
				if txDelta > entry.maxTx-curTx {
					return errors.New("snapshots: key-clustered V7 delta txNum exceeds page maxTx")
				}
				curTx += txDelta
				if txDelta == 0 && txSubSeq <= prevSubSeq {
					return errors.New("snapshots: key-clustered V7 duplicate/out-of-order txSubSeq")
				}
			}
			prevSubSeq = txSubSeq
			if curTx < obsMinTx {
				obsMinTx = curTx
			}
			if curTx > obsMaxTx {
				obsMaxTx = curTx
			}
			if visit != nil {
				if err := visit(keyID, curTx, txSubSeq, prevExists, prevBytes); err != nil {
					return err
				}
			}
		}
		totalRecs += slotRecs
	}
	if totalRecs != uint64(entry.recCount) ||
		countsPos != len(p.countsStream) ||
		txPos != len(p.txStream) ||
		subPos != len(p.subFlagStream) ||
		prevLenPos != len(p.prevLenStream) ||
		prevByteOff != uint64(len(p.prevValStream)) {
		return errors.New("snapshots: key-clustered V7 page stream trailing bytes or record count mismatch")
	}
	if obsMinTx != entry.minTx || obsMaxTx != entry.maxTx {
		return errors.New("snapshots: key-clustered V7 page minTx/maxTx mismatch directory")
	}
	return nil
}

func hydrateHistoryKeyClusteredChange(
	kc *historyKeyClusteredSegmentReader,
	histReader *stateDomainChangeHistoryReader,
	key []byte,
	txNum uint64,
	txSubSeq uint32,
	prevExists bool,
	prev []byte,
	hydrateBlock bool,
) (*rawdb.StateDomainChange, error) {
	change := &rawdb.StateDomainChange{
		TxNum:      txNum,
		PrevExists: prevExists,
	}
	if len(prev) > 0 {
		change.Prev = append([]byte(nil), prev...)
	}
	if err := decodeStateDomainChangeBinaryAccessorKey(key, change); err != nil {
		return nil, err
	}
	if !hydrateBlock {
		change.Seq = uint64(txSubSeq) + 1
		return change, nil
	}
	var (
		row *rawdb.StateTxRange
		err error
	)
	if histReader != nil {
		row, err = histReader.txRangeForTxNum(txNum)
	} else {
		ref := SegmentRef{FromTxNum: kc.header.fromTxNum, ToTxNum: kc.header.toTxNum}
		row, err = findStateDomainChangeBinaryTxRangeForTxNum(kc, kc.logicalSize, ref, kc.header, txNum)
	}
	if err != nil {
		return nil, err
	}
	if err := hydrateStateDomainChangeBinaryRecordV5FromRange(row, uint64(txSubSeq), change); err != nil {
		return nil, err
	}
	return change, nil
}

// LookupKeyRecords streams all records for one dictionary key in [fromTx, toTx]
// from the key-clustered V7 segment, touching only overlapping pages.
func (r *historyKeyClusteredSegmentReader) LookupKeyRecords(
	ctx context.Context,
	key []byte,
	keyID uint32,
	firstPage, pageSpan uint32,
	fromTx, toTx uint64,
	hydrateBlock bool,
	histReader *stateDomainChangeHistoryReader,
	fn func(*rawdb.StateDomainChange) (bool, error),
) error {
	if fromTx > toTx || pageSpan == 0 {
		return nil
	}
	if uint64(firstPage) >= uint64(len(r.pages)) || uint64(pageSpan) > uint64(len(r.pages))-uint64(firstPage) {
		return errors.New("snapshots: V13 accessor page span outside V7 segment page directory")
	}
	lastPage := firstPage + pageSpan - 1
	if keyID < r.pages[firstPage].firstKeyID || keyID > r.pages[firstPage].lastKeyID ||
		keyID < r.pages[lastPage].firstKeyID || keyID > r.pages[lastPage].lastKeyID {
		return errors.New("snapshots: V13 accessor page span does not contain keyID")
	}

	visitPage := func(pageIdx uint32) (bool, uint64, error) {
		entry := r.pages[pageIdx]
		if entry.maxTx < fromTx || entry.minTx > toTx {
			return false, 0, nil
		}
		raw, err := r.readPageRaw(ctx, int(pageIdx))
		if err != nil {
			return false, 0, err
		}
		return extractKeyRecordsFromClusteredPage(raw, entry, keyID, fromTx, toTx, func(txNum uint64, txSubSeq uint32, prevExists bool, prev []byte) (bool, error) {
			change, err := hydrateHistoryKeyClusteredChange(r, histReader, key, txNum, txSubSeq, prevExists, prev, hydrateBlock)
			if err != nil {
				return false, err
			}
			return fn(change)
		})
	}

	if pageSpan == 1 {
		_, _, err := visitPage(firstPage)
		return err
	}
	if pageSpan == 2 {
		stopped, lastTx, err := visitPage(firstPage)
		if err != nil || stopped || (lastTx != 0 && lastTx > toTx) {
			return err
		}
		_, _, err = visitPage(lastPage)
		return err
	}

	// pageSpan >= 3: every middle page m in [firstPage+1 .. lastPage-1] contains
	// exclusively keyID (firstKeyID == lastKeyID == keyID), so page[m].minTx and
	// page[m].maxTx are exact bounds for keyID on page m and monotonically ordered.
	firstMid := firstPage + 1
	lastMid := lastPage - 1
	if r.pages[firstMid].firstKeyID != keyID || r.pages[firstMid].lastKeyID != keyID ||
		r.pages[lastMid].firstKeyID != keyID || r.pages[lastMid].lastKeyID != keyID {
		return errors.New("snapshots: V7 multi-page hot key middle page mismatch")
	}

	// 1. First page: all records of keyID on firstPage have tx <= pages[firstMid].minTx.
	if fromTx <= r.pages[firstMid].minTx {
		stopped, lastTx, err := visitPage(firstPage)
		if err != nil || stopped || (lastTx != 0 && lastTx > toTx) {
			return err
		}
	}

	// 2. Binary search middle pages [firstMid .. lastMid] for first page with maxTx >= fromTx.
	midCount := int(lastMid - firstMid + 1)
	startRel := sort.Search(midCount, func(i int) bool {
		return r.pages[firstMid+uint32(i)].maxTx >= fromTx
	})
	for m := firstMid + uint32(startRel); m <= lastMid; m++ {
		if r.pages[m].minTx > toTx {
			return nil
		}
		stopped, lastTx, err := visitPage(m)
		if err != nil || stopped || (lastTx != 0 && lastTx > toTx) {
			return err
		}
	}

	// 3. Last page: all records of keyID on lastPage have tx >= pages[lastMid].maxTx.
	if r.pages[lastMid].maxTx <= toTx {
		_, _, err := visitPage(lastPage)
		return err
	}
	return nil
}

// IterateChronological streams all records in [fromTx, toTx] in exact
// chronological (txNum, txSubSeq) order via bounded external sort over only
// overlapping V7 pages.
func (r *historyKeyClusteredSegmentReader) IterateChronological(
	ctx context.Context,
	etlDir string,
	accReader io.ReaderAt,
	accSize uint64,
	fromTx, toTx uint64,
	hydrateBlock bool,
	histReader *stateDomainChangeHistoryReader,
	fn func(*rawdb.StateDomainChange, uint32) (bool, error),
) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	if fromTx > toTx {
		return fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTx, toTx)
	}
	if r.header.count == 0 || len(r.pages) == 0 || toTx < r.header.fromTxNum || fromTx > r.header.toTxNum {
		return nil
	}

	// Identify overlapping pages up front.
	overlapping := make([]int, 0, min(len(r.pages), 64))
	for i, p := range r.pages {
		if p.maxTx >= fromTx && p.minTx <= toTx {
			overlapping = append(overlapping, i)
		}
	}
	if len(overlapping) == 0 {
		return nil
	}

	v13Header, err := decodeStateDomainChangeBinaryAccessorV13Header(accReader, accSize)
	if err != nil {
		return err
	}
	if v13Header.dictionaryDigest != r.dictDigest ||
		v13Header.keyCount != r.keyCount ||
		v13Header.recordCount != r.header.count ||
		v13Header.fromTxNum != r.header.fromTxNum ||
		v13Header.toTxNum != r.header.toTxNum {
		return errors.New("snapshots: V7/V13 header or dictionary commitment mismatch")
	}

	blockKeys := uint64(v13Header.effectiveBlockKeys())
	var cachedBlockIdx uint64 = math.MaxUint64
	var cachedRecords []stateDomainChangeBinaryAccessorV6Record
	var v13Scratch v13BlockDecodeScratch
	defer v13Scratch.reset()
	keyByID := func(keyID uint32) ([]byte, error) {
		if uint64(keyID) >= v13Header.keyCount {
			return nil, errors.New("snapshots: V7 keyID outside V13 dictionary")
		}
		bi := uint64(keyID) / blockKeys
		if bi != cachedBlockIdx {
			blk, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectoryEntry(accReader, v13Header, bi)
			if err != nil {
				return nil, err
			}
			cachedBlockIdx = math.MaxUint64
			cachedRecords = nil
			recs, err := stateDomainChangeBinaryAccessorV6ReadBlockInto(accReader, accSize, v13Header, blk, uint32(bi*blockKeys), &v13Scratch)
			if err != nil {
				return nil, err
			}
			cachedBlockIdx = bi
			cachedRecords = recs
		}
		within := int(uint64(keyID) % blockKeys)
		if within >= len(cachedRecords) {
			return nil, errors.New("snapshots: V7 keyID outside V13 block")
		}
		return cachedRecords[within].key, nil
	}

	// Keep small chronological ranges completely in memory (zero scratch
	// directories on read-only filesystems); spill lazily to caller's ETL
	// scratch directory (or os.TempDir()) only above the inline cap.
	type inlineChronoRow struct {
		txNum      uint64
		txSubSeq   uint32
		keyID      uint32
		key        []byte
		prevExists bool
		prev       []byte
	}
	var (
		inlineRows  []inlineChronoRow
		inlineBytes int
		collector   *etl.Collector
		etlKey      [16]byte
		etlVal      []byte
		collected   uint64
	)
	defer func() {
		if collector != nil {
			collector.Close()
		}
	}()
	putETL := func(txNum uint64, txSubSeq, keyID uint32, keyBytes []byte, prevExists bool, prev []byte) error {
		binary.BigEndian.PutUint64(etlKey[0:8], txNum)
		binary.BigEndian.PutUint32(etlKey[8:12], txSubSeq)
		binary.BigEndian.PutUint32(etlKey[12:16], keyID)
		need := 2 + len(keyBytes) + 1 + len(prev)
		if cap(etlVal) < need {
			etlVal = make([]byte, need)
		} else {
			etlVal = etlVal[:need]
		}
		binary.BigEndian.PutUint16(etlVal[0:2], uint16(len(keyBytes)))
		copy(etlVal[2:2+len(keyBytes)], keyBytes)
		if prevExists {
			etlVal[2+len(keyBytes)] = 1
		} else {
			etlVal[2+len(keyBytes)] = 0
		}
		copy(etlVal[3+len(keyBytes):], prev)
		return collector.Put(etlKey[:], etlVal)
	}
	ensureCollector := func() error {
		if collector != nil {
			return nil
		}
		callerOpts := historyChronoETLOptions(ctx).collectorOptions()
		if callerOpts.BufferLimit <= 0 {
			callerOpts.BufferLimit = historyKeyClusteredChronoETLBuffer
		}
		// Never write temporary ETL files into the (potentially read-only)
		// snapshot directory; callerOpts.TempDir defaults to os.TempDir().
		_ = etlDir
		var cErr error
		collector, cErr = etl.NewCollector(callerOpts)
		if cErr != nil {
			return cErr
		}
		for _, row := range inlineRows {
			if err := putETL(row.txNum, row.txSubSeq, row.keyID, row.key, row.prevExists, row.prev); err != nil {
				return err
			}
		}
		inlineRows = nil
		inlineBytes = 0
		return nil
	}

	var pageRaw []byte
	for _, pageIdx := range overlapping {
		if err := contextError(ctx); err != nil {
			return err
		}
		entry := r.pages[pageIdx]
		if cap(pageRaw) > v7StreamMaxRetainedScratch {
			pageRaw = nil
		}
		raw, err := r.readPageRawInto(ctx, pageIdx, pageRaw)
		if err != nil {
			return err
		}
		pageRaw = raw
		var lastKeyID uint32 = math.MaxUint32
		var lastKeyBytes []byte
		err = iterateClusteredPageRecords(raw, entry, func(keyID uint32, txNum uint64, txSubSeq uint32, prevExists bool, prev []byte) error {
			if txNum < fromTx || txNum > toTx {
				return nil
			}
			if keyID != lastKeyID {
				k, err := keyByID(keyID)
				if err != nil {
					return err
				}
				lastKeyID = keyID
				lastKeyBytes = k
			}
			collected++
			rowBytes := len(lastKeyBytes) + len(prev) + 64
			if collector == nil && len(inlineRows) < historyKeyClusteredInlineMaxRecords && inlineBytes+rowBytes <= historyKeyClusteredInlineMaxBytes {
				var prevCopy []byte
				if len(prev) > 0 {
					prevCopy = append([]byte(nil), prev...)
				}
				inlineRows = append(inlineRows, inlineChronoRow{
					txNum:      txNum,
					txSubSeq:   txSubSeq,
					keyID:      keyID,
					key:        append([]byte(nil), lastKeyBytes...),
					prevExists: prevExists,
					prev:       prevCopy,
				})
				inlineBytes += rowBytes
				return nil
			}
			if err := ensureCollector(); err != nil {
				return err
			}
			return putETL(txNum, txSubSeq, keyID, lastKeyBytes, prevExists, prev)
		})
		if err != nil {
			return err
		}
	}
	if collected == 0 {
		return nil
	}

	// Sequential StateTxRange cursor for fast O(1) amortized hydration in
	// monotonic txNum order.
	var rangeCursor *stateDomainChangeTxRangeCursor
	if hydrateBlock {
		ref := SegmentRef{FromTxNum: r.header.fromTxNum, ToTxNum: r.header.toTxNum}
		rangeCursor, err = newStateDomainChangeTxRangeCursor(r, r.logicalSize, ref, r.header)
		if err != nil {
			return err
		}
	}

	var (
		emitted        uint64
		prevTx         uint64
		expectedSubSeq uint32
		stoppedEarly   bool
	)
	emitRow := func(txNum uint64, txSubSeq uint32, keyBytes []byte, prevExists bool, prevBytes []byte) (bool, error) {
		if emitted == 0 || txNum != prevTx {
			if emitted > 0 && txNum < prevTx {
				return false, errors.New("snapshots: V7 chronological txNum regressed")
			}
			if txSubSeq != 0 {
				return false, fmt.Errorf("snapshots: V7 chronological tx %d starts at ordinal %d, want 0", txNum, txSubSeq)
			}
			prevTx = txNum
			expectedSubSeq = 1
		} else {
			if txSubSeq != expectedSubSeq {
				return false, fmt.Errorf("snapshots: V7 chronological tx %d ordinal %d, want %d (duplicate or gap)", txNum, txSubSeq, expectedSubSeq)
			}
			expectedSubSeq++
		}
		emitted++

		change := &rawdb.StateDomainChange{
			TxNum:      txNum,
			PrevExists: prevExists,
		}
		if len(prevBytes) > 0 {
			change.Prev = append([]byte(nil), prevBytes...)
		}
		if err := decodeStateDomainChangeBinaryAccessorKey(keyBytes, change); err != nil {
			return false, err
		}
		if hydrateBlock {
			row, err := rangeCursor.txRangeForTxNum(txNum)
			if err != nil {
				return false, err
			}
			if err := hydrateStateDomainChangeBinaryRecordV5FromRange(row, uint64(txSubSeq), change); err != nil {
				return false, err
			}
		} else {
			change.Seq = uint64(txSubSeq) + 1
		}
		return fn(change, txSubSeq)
	}

	if collector == nil {
		sort.Slice(inlineRows, func(i, j int) bool {
			if inlineRows[i].txNum != inlineRows[j].txNum {
				return inlineRows[i].txNum < inlineRows[j].txNum
			}
			if inlineRows[i].txSubSeq != inlineRows[j].txSubSeq {
				return inlineRows[i].txSubSeq < inlineRows[j].txSubSeq
			}
			return inlineRows[i].keyID < inlineRows[j].keyID
		})
		for _, row := range inlineRows {
			if err := contextError(ctx); err != nil {
				return err
			}
			cont, err := emitRow(row.txNum, row.txSubSeq, row.key, row.prevExists, row.prev)
			if err != nil {
				return err
			}
			if !cont {
				stoppedEarly = true
				break
			}
		}
		if !stoppedEarly && emitted != collected {
			return fmt.Errorf("snapshots: V7 chronological emitted %d records, want %d", emitted, collected)
		}
		return nil
	}

	stopErr := errors.New("snapshots: stop chronological iteration")
	writer := &funcETLWriter{
		put: func(k, v []byte) error {
			if err := contextError(ctx); err != nil {
				return err
			}
			if len(k) != 16 || len(v) < 3 {
				return errors.New("snapshots: corrupt V7 chronological ETL entry")
			}
			txNum := binary.BigEndian.Uint64(k[0:8])
			txSubSeq := binary.BigEndian.Uint32(k[8:12])
			keyLen := int(binary.BigEndian.Uint16(v[0:2]))
			if keyLen == 0 || 3+keyLen > len(v) {
				return errors.New("snapshots: corrupt V7 chronological ETL key length")
			}
			keyBytes := v[2 : 2+keyLen]
			prevExists := v[2+keyLen] == 1
			prevBytes := v[3+keyLen:]

			cont, err := emitRow(txNum, txSubSeq, keyBytes, prevExists, prevBytes)
			if err != nil {
				return err
			}
			if !cont {
				stoppedEarly = true
				return stopErr
			}
			return nil
		},
	}
	_, loadErr := loadHistoryETLContext(ctx, collector, writer)
	if errors.Is(loadErr, stopErr) {
		return nil
	}
	if loadErr != nil {
		return loadErr
	}
	if !stoppedEarly && emitted != collected {
		return fmt.Errorf("snapshots: V7 chronological ETL collapsed duplicates (emitted=%d collected=%d)", emitted, collected)
	}
	return nil
}

type funcETLWriter struct {
	put func(k, v []byte) error
}

func (w *funcETLWriter) Put(key, value []byte) error { return w.put(key, value) }
func (w *funcETLWriter) Delete([]byte) error         { return nil }

// --- V13 Accessor Header, Block & Lookup Codec ---

func decodeStateDomainChangeBinaryAccessorV13Header(r io.ReaderAt, fileSize uint64) (stateDomainChangeBinaryAccessorV6Header, error) {
	if h, ok, err := cachedHistoryFramedHeader(r, fileSize); ok || err != nil {
		return h, err
	}
	if fileSize > math.MaxInt64 {
		return stateDomainChangeBinaryAccessorV6Header{}, errors.New("snapshots: V13 accessor size exceeds int64")
	}
	if fileSize < stateDomainChangeBinaryAccessorV7HeaderSize {
		return stateDomainChangeBinaryAccessorV6Header{}, io.ErrUnexpectedEOF
	}
	var raw [stateDomainChangeBinaryAccessorV7HeaderSize]byte
	if _, err := r.ReadAt(raw[:], 0); err != nil {
		return stateDomainChangeBinaryAccessorV6Header{}, err
	}
	version := binary.BigEndian.Uint32(raw[8:12])
	if !bytes.Equal(raw[:8], stateDomainChangeBinaryAccessorMagic[:]) || !isHistoryKeyClusteredAccessor(version) {
		return stateDomainChangeBinaryAccessorV6Header{}, errors.New("snapshots: invalid V13 accessor magic/version")
	}
	blockKeys := binary.BigEndian.Uint32(raw[36:40])
	if blockKeys != stateDomainChangeBinaryAccessorV13BlockKeys {
		return stateDomainChangeBinaryAccessorV6Header{}, fmt.Errorf("snapshots: invalid V13 accessor blockKeys %d", blockKeys)
	}
	if binary.BigEndian.Uint32(raw[112:116]) != stateDomainChangeAccessorHeaderCRC(raw[:], version) {
		return stateDomainChangeBinaryAccessorV6Header{}, errors.New("snapshots: invalid V13 accessor header checksum")
	}
	if binary.BigEndian.Uint64(raw[104:112]) != 0 {
		return stateDomainChangeBinaryAccessorV6Header{}, errors.New("snapshots: V13 accessor must have zero postingLen")
	}
	h := stateDomainChangeBinaryAccessorV6Header{
		version:     version,
		headerSize:  stateDomainChangeBinaryAccessorV7HeaderSize,
		blockKeys:   blockKeys,
		fromTxNum:   binary.BigEndian.Uint64(raw[12:20]),
		toTxNum:     binary.BigEndian.Uint64(raw[20:28]),
		recordCount: binary.BigEndian.Uint64(raw[28:36]),
		keyCount:    binary.BigEndian.Uint64(raw[40:48]),
		blockCount:  binary.BigEndian.Uint64(raw[48:56]),
		blockDirLen: binary.BigEndian.Uint64(raw[56:64]),
		keyDataLen:  binary.BigEndian.Uint64(raw[64:72]),
		sparseLen:   uint64(binary.BigEndian.Uint32(raw[116:120])),
	}
	copy(h.dictionaryDigest[:], raw[72:104])
	if h.fromTxNum > h.toTxNum ||
		h.sparseLen > historyAccessorV13DirectoryReadLimit ||
		h.sparseLen > h.blockDirLen ||
		(h.sparseLen != 0 && (h.sparseLen < 8 || h.blockCount <= historyAccessorV13SparseStride)) {
		return h, errors.New("snapshots: invalid V13 sparse directory header")
	}
	if h.recordCount > math.MaxUint32 ||
		h.keyCount > math.MaxUint32 ||
		(h.recordCount == 0) != (h.keyCount == 0) ||
		h.keyCount > h.recordCount ||
		h.blockCount != ceilDiv(h.keyCount, uint64(h.blockKeys)) ||
		h.blockCount > math.MaxUint64/8 ||
		h.blockDirLen-h.sparseLen < h.blockCount*8 {
		return h, errors.New("snapshots: invalid V13 accessor counts")
	}
	total, overflow := checkedAdd(h.headerSize, h.blockDirLen)
	if !overflow {
		total, overflow = checkedAdd(total, h.keyDataLen)
	}
	if overflow || total != fileSize {
		return h, errors.New("snapshots: invalid V13 accessor file length")
	}
	rememberHistoryFramedHeader(r, fileSize, h)
	return h, nil
}

type historyAccessorV13KeyEntry struct {
	key          []byte
	versionCount uint32
	firstSegPage uint32
	segPageSpan  uint32
	minTxNum     uint64
	maxTxNum     uint64
}

type v13BlockEncodeScratch struct {
	keysStream   []byte
	countsStream []byte
	pagesStream  []byte
	spansStream  []byte
	minTxStream  []byte
	spanTxStream []byte
	raw          []byte
}

func (s *v13BlockEncodeScratch) reset() {
	if s == nil {
		return
	}
	s.keysStream = nil
	s.countsStream = nil
	s.pagesStream = nil
	s.spansStream = nil
	s.minTxStream = nil
	s.spanTxStream = nil
	s.raw = nil
}

func (s *v13BlockEncodeScratch) trimOversized() {
	if s == nil {
		return
	}
	if cap(s.keysStream) > v7StreamMaxRetainedScratch {
		s.keysStream = nil
	}
	if cap(s.countsStream) > v7StreamMaxRetainedScratch {
		s.countsStream = nil
	}
	if cap(s.pagesStream) > v7StreamMaxRetainedScratch {
		s.pagesStream = nil
	}
	if cap(s.spansStream) > v7StreamMaxRetainedScratch {
		s.spansStream = nil
	}
	if cap(s.minTxStream) > v7StreamMaxRetainedScratch {
		s.minTxStream = nil
	}
	if cap(s.spanTxStream) > v7StreamMaxRetainedScratch {
		s.spanTxStream = nil
	}
	if cap(s.raw) > v7StreamMaxRetainedScratch {
		s.raw = nil
	}
}

func encodeStateDomainChangeBinaryAccessorV13Block(keys []historyAccessorV13KeyEntry, fromTxNum uint64) ([]byte, error) {
	return encodeStateDomainChangeBinaryAccessorV13BlockInto(keys, fromTxNum, nil)
}

func encodeStateDomainChangeBinaryAccessorV13BlockInto(keys []historyAccessorV13KeyEntry, fromTxNum uint64, scratch *v13BlockEncodeScratch) ([]byte, error) {
	if len(keys) == 0 || uint32(len(keys)) > stateDomainChangeBinaryAccessorV13BlockKeys {
		return nil, errors.New("snapshots: invalid V13 key block count")
	}
	var keysStream, countsStream, pagesStream, spansStream, minTxStream, spanTxStream []byte
	if scratch != nil {
		keysStream = scratch.keysStream[:0]
		countsStream = scratch.countsStream[:0]
		pagesStream = scratch.pagesStream[:0]
		spansStream = scratch.spansStream[:0]
		minTxStream = scratch.minTxStream[:0]
		spanTxStream = scratch.spanTxStream[:0]
	}
	var prevKey []byte
	var prevPage uint32
	for i, k := range keys {
		if len(k.key) == 0 || len(k.key) > math.MaxUint16 {
			return nil, errors.New("snapshots: invalid V13 key length")
		}
		if i > 0 && bytes.Compare(prevKey, k.key) >= 0 {
			return nil, errors.New("snapshots: V13 keys not sorted")
		}
		if k.versionCount == 0 || k.segPageSpan == 0 || k.minTxNum < fromTxNum || k.maxTxNum < k.minTxNum {
			return nil, errors.New("snapshots: invalid V13 key metadata")
		}
		if i > 0 && k.firstSegPage < prevPage {
			return nil, errors.New("snapshots: V13 firstSegPage regressed")
		}
		prefix := commonPrefixLength(prevKey, k.key)
		keysStream = binary.AppendUvarint(keysStream, uint64(prefix))
		keysStream = binary.AppendUvarint(keysStream, uint64(len(k.key)-prefix))
		keysStream = append(keysStream, k.key[prefix:]...)

		countsStream = binary.AppendUvarint(countsStream, uint64(k.versionCount-1))
		if i == 0 {
			pagesStream = binary.AppendUvarint(pagesStream, uint64(k.firstSegPage))
		} else {
			pagesStream = binary.AppendUvarint(pagesStream, uint64(k.firstSegPage-prevPage))
		}
		spansStream = binary.AppendUvarint(spansStream, uint64(k.segPageSpan-1))
		minTxStream = binary.AppendUvarint(minTxStream, k.minTxNum-fromTxNum)
		if k.versionCount > 1 {
			spanTxStream = binary.AppendUvarint(spanTxStream, k.maxTxNum-k.minTxNum)
		}

		prevKey = k.key
		prevPage = k.firstSegPage
	}

	needRaw := 1 + 5*binary.MaxVarintLen64 + len(keysStream) + len(countsStream) + len(pagesStream) + len(spansStream) + len(minTxStream) + len(spanTxStream)
	var raw []byte
	if scratch != nil {
		if cap(scratch.raw) < needRaw {
			scratch.raw = make([]byte, 0, needRaw)
		}
		raw = scratch.raw[:0]
	} else {
		raw = make([]byte, 0, needRaw)
	}
	raw = append(raw, 0) // flags = 0
	raw = binary.AppendUvarint(raw, uint64(len(keysStream)))
	raw = binary.AppendUvarint(raw, uint64(len(countsStream)))
	raw = binary.AppendUvarint(raw, uint64(len(pagesStream)))
	raw = binary.AppendUvarint(raw, uint64(len(spansStream)))
	raw = binary.AppendUvarint(raw, uint64(len(minTxStream)))
	raw = append(raw, keysStream...)
	raw = append(raw, countsStream...)
	raw = append(raw, pagesStream...)
	raw = append(raw, spansStream...)
	raw = append(raw, minTxStream...)
	raw = append(raw, spanTxStream...)
	if scratch != nil {
		scratch.keysStream = keysStream[:0]
		scratch.countsStream = countsStream[:0]
		scratch.pagesStream = pagesStream[:0]
		scratch.spansStream = spansStream[:0]
		scratch.minTxStream = minTxStream[:0]
		scratch.spanTxStream = spanTxStream[:0]
		scratch.raw = raw
	}
	return raw, nil
}

func parseV13KeyBlockStreams(decoded []byte) (keysStream, countsStream, pagesStream, spansStream, minTxStream, spanTxStream []byte, err error) {
	if len(decoded) < 6 || decoded[0] != 0 {
		return nil, nil, nil, nil, nil, nil, errors.New("snapshots: invalid V13 key block header/flags")
	}
	pos := 1
	readLen := func() (uint64, error) {
		if pos >= len(decoded) {
			return 0, io.ErrUnexpectedEOF
		}
		v, n := binary.Uvarint(decoded[pos:])
		if n <= 0 {
			return 0, errors.New("snapshots: malformed V13 key block length varint")
		}
		pos += n
		return v, nil
	}
	kLen, err := readLen()
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	cLen, err := readLen()
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	pLen, err := readLen()
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	sLen, err := readLen()
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	mLen, err := readLen()
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	rem := uint64(len(decoded) - pos)
	if kLen > rem || cLen > rem-kLen || pLen > rem-kLen-cLen || sLen > rem-kLen-cLen-pLen || mLen > rem-kLen-cLen-pLen-sLen {
		return nil, nil, nil, nil, nil, nil, errors.New("snapshots: V13 key block stream lengths exceed payload")
	}
	keysStream = decoded[pos : pos+int(kLen)]
	pos += int(kLen)
	countsStream = decoded[pos : pos+int(cLen)]
	pos += int(cLen)
	pagesStream = decoded[pos : pos+int(pLen)]
	pos += int(pLen)
	spansStream = decoded[pos : pos+int(sLen)]
	pos += int(sLen)
	minTxStream = decoded[pos : pos+int(mLen)]
	pos += int(mLen)
	spanTxStream = decoded[pos:]
	return keysStream, countsStream, pagesStream, spansStream, minTxStream, spanTxStream, nil
}

func decodeStateDomainChangeBinaryAccessorV13Block(decoded []byte, h stateDomainChangeBinaryAccessorV6Header, block stateDomainChangeBinaryAccessorV6Block, firstKeyID uint32) ([]stateDomainChangeBinaryAccessorV6Record, error) {
	return decodeStateDomainChangeBinaryAccessorV13BlockInto(decoded, h, block, firstKeyID, nil)
}

// decodeStateDomainChangeBinaryAccessorV13BlockInto reconstructs keys in a key arena.
// With non-nil scratch, the records and keys borrow scratch.records and
// scratch.keyArena until the next block decode or reset on the same scratch.
func decodeStateDomainChangeBinaryAccessorV13BlockInto(decoded []byte, h stateDomainChangeBinaryAccessorV6Header, block stateDomainChangeBinaryAccessorV6Block, firstKeyID uint32, scratch *v13BlockDecodeScratch) (retRecords []stateDomainChangeBinaryAccessorV6Record, retErr error) {
	keysStream, countsStream, pagesStream, spansStream, minTxStream, spanTxStream, err := parseV13KeyBlockStreams(decoded)
	if err != nil {
		return nil, err
	}
	var records []stateDomainChangeBinaryAccessorV6Record
	if scratch != nil {
		if cap(scratch.records) < int(block.keyCount) {
			scratch.records = make([]stateDomainChangeBinaryAccessorV6Record, block.keyCount)
		} else {
			scratch.records = scratch.records[:block.keyCount]
			clear(scratch.records)
		}
		records = scratch.records
		defer func() {
			if retErr != nil {
				clear(scratch.records)
				scratch.records = scratch.records[:0]
			}
		}()
	} else {
		records = make([]stateDomainChangeBinaryAccessorV6Record, block.keyCount)
	}

	// Pass 1: validate and collect prefix/suffix bounds in keysStream for a single arena allocation.
	var prefixes [stateDomainChangeBinaryAccessorV13BlockKeys]uint16
	var prevLen uint64
	kPos := 0
	totalKeyBytes := 0
	for i := uint32(0); i < block.keyCount; i++ {
		if kPos >= len(keysStream) {
			return nil, io.ErrUnexpectedEOF
		}
		prefix, pn := binary.Uvarint(keysStream[kPos:])
		if pn <= 0 || prefix > prevLen {
			return nil, errors.New("snapshots: invalid V13 key prefix")
		}
		kPos += pn
		if kPos >= len(keysStream) {
			return nil, io.ErrUnexpectedEOF
		}
		suffix, sn := binary.Uvarint(keysStream[kPos:])
		if sn <= 0 || suffix > uint64(len(keysStream)-kPos-sn) || prefix+suffix == 0 || prefix+suffix > math.MaxUint16 {
			return nil, errors.New("snapshots: invalid V13 key suffix")
		}
		kPos += sn
		records[i].key = keysStream[kPos : kPos+int(suffix) : kPos+int(suffix)]
		kPos += int(suffix)
		prefixes[i] = uint16(prefix)
		prevLen = prefix + suffix
		totalKeyBytes += int(prevLen)
	}
	if kPos != len(keysStream) {
		return nil, errors.New("snapshots: V13 keysStream trailing bytes")
	}

	var keyArena []byte
	if scratch != nil {
		if cap(scratch.keyArena) < totalKeyBytes {
			scratch.keyArena = make([]byte, totalKeyBytes)
		} else {
			scratch.keyArena = scratch.keyArena[:totalKeyBytes]
		}
		keyArena = scratch.keyArena
	} else {
		keyArena = make([]byte, totalKeyBytes)
	}
	keyAt := 0
	var previous []byte
	cPos, pPos, sPos, mPos, stPos := 0, 0, 0, 0, 0
	var curPage uint64
	maxTxSpan := h.toTxNum - h.fromTxNum

	for i := uint32(0); i < block.keyCount; i++ {
		prefix := int(prefixes[i])
		suffix := records[i].key
		end := keyAt + prefix + len(suffix)
		key := keyArena[keyAt:end:end]
		copy(key, previous[:prefix])
		copy(key[prefix:], suffix)
		if i == 0 && !bytes.Equal(key, block.firstKey) {
			return nil, errors.New("snapshots: V13 block firstKey mismatch")
		}
		if i > 0 && bytes.Compare(previous, key) >= 0 {
			return nil, errors.New("snapshots: V13 block keys not sorted")
		}
		previous, keyAt = key, end

		if cPos >= len(countsStream) || pPos >= len(pagesStream) || sPos >= len(spansStream) || mPos >= len(minTxStream) {
			return nil, io.ErrUnexpectedEOF
		}
		cntM1, cn := binary.Uvarint(countsStream[cPos:])
		if cn <= 0 || cntM1 >= math.MaxUint32 {
			return nil, errors.New("snapshots: invalid V13 versionCount")
		}
		cPos += cn
		verCount := uint32(cntM1 + 1)

		pageDelta, pn := binary.Uvarint(pagesStream[pPos:])
		if pn <= 0 || pageDelta > math.MaxUint32-curPage {
			return nil, errors.New("snapshots: invalid V13 firstSegPage")
		}
		pPos += pn
		curPage += pageDelta

		spanM1, sn := binary.Uvarint(spansStream[sPos:])
		if sn <= 0 || spanM1 >= math.MaxUint32 {
			return nil, errors.New("snapshots: invalid V13 segPageSpan")
		}
		sPos += sn
		pageSpan := uint32(spanM1 + 1)

		minOff, mn := binary.Uvarint(minTxStream[mPos:])
		if mn <= 0 || minOff > maxTxSpan {
			return nil, errors.New("snapshots: invalid V13 minTx")
		}
		mPos += mn
		minTx := h.fromTxNum + minOff
		maxTx := minTx
		if verCount > 1 {
			if stPos >= len(spanTxStream) {
				return nil, io.ErrUnexpectedEOF
			}
			txSpan, stn := binary.Uvarint(spanTxStream[stPos:])
			if stn <= 0 || txSpan > h.toTxNum-minTx {
				return nil, errors.New("snapshots: invalid V13 maxTx span")
			}
			stPos += stn
			maxTx = minTx + txSpan
		}

		records[i] = stateDomainChangeBinaryAccessorV6Record{
			key:          key,
			keyID:        firstKeyID + i,
			postings:     verCount,
			firstSegPage: uint32(curPage),
			segPageSpan:  pageSpan,
			minTxNum:     minTx,
			maxTxNum:     maxTx,
		}
	}
	if cPos != len(countsStream) || pPos != len(pagesStream) || sPos != len(spansStream) || mPos != len(minTxStream) || stPos != len(spanTxStream) {
		return nil, errors.New("snapshots: V13 key block metadata trailing bytes")
	}
	return records, nil
}

// decodeHistoryAccessorV13KeysOnly decodes ONLY keysStream from a verified V13
// key block (skipping all page/tx metadata) for fast routing scans.
func decodeHistoryAccessorV13KeysOnly(decoded []byte, block stateDomainChangeBinaryAccessorV6Block, prevKey, curKey *[]byte, visit func([]byte) error) error {
	keysStream, _, _, _, _, _, err := parseV13KeyBlockStreams(decoded)
	if err != nil {
		return err
	}
	*prevKey = (*prevKey)[:0]
	pos := 0
	for i := uint32(0); i < block.keyCount; i++ {
		if pos >= len(keysStream) {
			return io.ErrUnexpectedEOF
		}
		prefix, pn := binary.Uvarint(keysStream[pos:])
		if pn <= 0 || prefix > uint64(len(*prevKey)) {
			return errors.New("snapshots: invalid V13 key prefix")
		}
		pos += pn
		if pos >= len(keysStream) {
			return io.ErrUnexpectedEOF
		}
		suffix, sn := binary.Uvarint(keysStream[pos:])
		if sn <= 0 || suffix > uint64(len(keysStream)-pos-sn) || prefix+suffix == 0 || prefix+suffix > math.MaxUint16 {
			return errors.New("snapshots: invalid V13 key suffix")
		}
		pos += sn
		fullLen := int(prefix + suffix)
		if cap(*curKey) < fullLen {
			*curKey = make([]byte, fullLen)
		} else {
			*curKey = (*curKey)[:fullLen]
		}
		copy(*curKey, (*prevKey)[:prefix])
		copy((*curKey)[prefix:], keysStream[pos:pos+int(suffix)])
		pos += int(suffix)
		if i == 0 && !bytes.Equal(*curKey, block.firstKey) {
			return errors.New("snapshots: V13 block firstKey mismatch")
		}
		if i > 0 && bytes.Compare(*prevKey, *curKey) >= 0 {
			return errors.New("snapshots: V13 block keys not sorted")
		}
		if err := visit(*curKey); err != nil {
			return err
		}
		*prevKey, *curKey = *curKey, *prevKey
	}
	if pos != len(keysStream) {
		return errors.New("snapshots: V13 keysStream trailing bytes")
	}
	return nil
}

// --- V13 + V7 Point/Batch/Prefix Lookup Paths ---

func iterateHistoryKeyClusteredByAccessorKeysLazyContext(
	ctx context.Context,
	openSegment func() (io.ReaderAt, uint64, error),
	accessor io.ReaderAt,
	accessorSize uint64,
	lookupKeys [][]byte,
	fromTxNum, toTxNum uint64,
	fn func([]byte, *rawdb.StateDomainChange) (bool, error),
) error {
	if len(lookupKeys) == 0 {
		return nil
	}
	if err := contextError(ctx); err != nil {
		return err
	}
	h, err := decodeStateDomainChangeBinaryAccessorV13Header(accessor, accessorSize)
	if err != nil {
		return err
	}
	if h.keyCount == 0 || h.recordCount == 0 || toTxNum < h.fromTxNum || fromTxNum > h.toTxNum {
		return nil
	}

	keys := make([][]byte, len(lookupKeys))
	copy(keys, lookupKeys)
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i], keys[j]) < 0 })

	pages := acquireHistoryDirectoryPages(ctx, accessor, h.headerSize, h.blockDirLen)
	defer releaseHistoryDirectoryPages(pages)

	blockKeys := uint64(h.effectiveBlockKeys())
	var (
		haveCachedBlock bool
		cachedBlockIdx  uint64
		cachedRecords   []stateDomainChangeBinaryAccessorV6Record
		v13Scratch      v13BlockDecodeScratch
	)
	defer v13Scratch.reset()
	search := historyAccessorKeySearch{r: pages, h: h}

	hydrateMinTx := coldHydrateMinTxNum(ctx)
	hydrateBlock := hydrateMinTx == 0 || h.toTxNum >= hydrateMinTx

	var (
		kc         *historyKeyClusteredSegmentReader
		histReader *stateDomainChangeHistoryReader
	)
	ensureSegment := func() error {
		if kc != nil {
			return nil
		}
		seg, _, err := openSegment()
		if err != nil {
			return err
		}
		histReader, _ = seg.(*stateDomainChangeHistoryReader)
		kc = unwrapHistoryKeyClusteredSegmentReader(seg)
		if kc == nil {
			return errors.New("snapshots: V13 accessor requires key-clustered V7 segment")
		}
		if kc.dictDigest != h.dictionaryDigest || kc.keyCount != h.keyCount || kc.header.count != h.recordCount {
			return errors.New("snapshots: V7/V13 dictionary commitment or count mismatch")
		}
		return nil
	}

	for _, lookupKey := range keys {
		if err := contextError(ctx); err != nil {
			return err
		}
		block, blockIndex, found, err := search.find(lookupKey)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		if !haveCachedBlock || cachedBlockIdx != blockIndex {
			haveCachedBlock = false
			cachedRecords = nil
			cachedRecords, err = stateDomainChangeBinaryAccessorV6ReadBlockInto(accessor, accessorSize, h, block, uint32(blockIndex*blockKeys), &v13Scratch)
			if err != nil {
				return err
			}
			cachedBlockIdx = blockIndex
			haveCachedBlock = true
		}
		records := cachedRecords
		pos := sort.Search(len(records), func(i int) bool { return bytes.Compare(records[i].key, lookupKey) >= 0 })
		if pos == len(records) || !bytes.Equal(records[pos].key, lookupKey) {
			continue
		}
		rec := records[pos]
		// O(1) range pruning before ever opening or touching .seg!
		if rec.maxTxNum < fromTxNum || rec.minTxNum > toTxNum {
			continue
		}
		if err := ensureSegment(); err != nil {
			return err
		}
		if err := kc.LookupKeyRecords(ctx, rec.key, rec.keyID, rec.firstSegPage, rec.segPageSpan, fromTxNum, toTxNum, hydrateBlock, histReader, func(change *rawdb.StateDomainChange) (bool, error) {
			if err := contextError(ctx); err != nil {
				return false, err
			}
			return fn(lookupKey, change)
		}); err != nil {
			return err
		}
	}
	return contextError(ctx)
}

func iterateHistoryKeyClusteredByAccessorKey(
	segment io.ReaderAt,
	accessor io.ReaderAt,
	accessorSize uint64,
	lookupKey []byte,
	fromTxNum, toTxNum uint64,
	fn func(*rawdb.StateDomainChange) (bool, error),
) error {
	return iterateHistoryKeyClusteredByAccessorKeysLazyContext(
		context.Background(),
		func() (io.ReaderAt, uint64, error) { return segment, 0, nil },
		accessor,
		accessorSize,
		[][]byte{lookupKey},
		fromTxNum,
		toTxNum,
		func(_ []byte, change *rawdb.StateDomainChange) (bool, error) {
			return fn(change)
		},
	)
}

func iterateHistoryKeyClusteredByAccessorPrefix(
	ctx context.Context,
	segment io.ReaderAt,
	accessor io.ReaderAt,
	accessorSize uint64,
	lookupPrefix []byte,
	fromTxNum, toTxNum uint64,
	fn func(*rawdb.StateDomainChange) (bool, error),
) error {
	return iterateHistoryKeyClusteredByAccessorPrefixLazyContext(
		ctx,
		func() (io.ReaderAt, uint64, error) { return segment, 0, nil },
		accessor,
		accessorSize,
		lookupPrefix,
		fromTxNum,
		toTxNum,
		false,
		nil,
		fn,
	)
}

func iterateHistoryKeyClusteredByAccessorPrefixLazyContext(
	ctx context.Context,
	openSegment func() (io.ReaderAt, uint64, error),
	accessor io.ReaderAt,
	accessorSize uint64,
	lookupPrefix []byte,
	fromTxNum, toTxNum uint64,
	firstOnlyPerKey bool,
	skipAccessorKey func([]byte) bool,
	fn func(*rawdb.StateDomainChange) (bool, error),
) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	h, err := decodeStateDomainChangeBinaryAccessorV13Header(accessor, accessorSize)
	if err != nil {
		return err
	}
	if h.keyCount == 0 || h.recordCount == 0 || toTxNum < h.fromTxNum || fromTxNum > h.toTxNum {
		return nil
	}

	hydrateMinTx := coldHydrateMinTxNum(ctx)
	hydrateBlock := hydrateMinTx == 0 || h.toTxNum >= hydrateMinTx

	var (
		kc         *historyKeyClusteredSegmentReader
		histReader *stateDomainChangeHistoryReader
	)
	ensureSegment := func() error {
		if kc != nil {
			return nil
		}
		seg, _, err := openSegment()
		if err != nil {
			return err
		}
		histReader, _ = seg.(*stateDomainChangeHistoryReader)
		kc = unwrapHistoryKeyClusteredSegmentReader(seg)
		if kc == nil {
			return errors.New("snapshots: V13 accessor requires key-clustered V7 segment")
		}
		if kc.dictDigest != h.dictionaryDigest || kc.keyCount != h.keyCount || kc.header.count != h.recordCount {
			return errors.New("snapshots: V7/V13 dictionary commitment or count mismatch")
		}
		return nil
	}

	_, start, _, err := findHistoryAccessorKeyBlock(accessor, h, lookupPrefix)
	if err != nil {
		return err
	}
	blockKeys := uint64(h.effectiveBlockKeys())
	var v13Scratch v13BlockDecodeScratch
	defer v13Scratch.reset()
	for blockIndex := start; blockIndex < h.blockCount; blockIndex++ {
		if err := contextError(ctx); err != nil {
			return err
		}
		block, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectoryEntry(accessor, h, blockIndex)
		if err != nil {
			return err
		}
		records, err := stateDomainChangeBinaryAccessorV6ReadBlockInto(accessor, accessorSize, h, block, uint32(blockIndex*blockKeys), &v13Scratch)
		if err != nil {
			return err
		}
		for _, rec := range records {
			if bytes.Compare(rec.key, lookupPrefix) < 0 {
				continue
			}
			if !bytes.HasPrefix(rec.key, lookupPrefix) {
				return nil
			}
			if rec.maxTxNum < fromTxNum || rec.minTxNum > toTxNum {
				continue
			}
			if skipAccessorKey != nil && skipAccessorKey(rec.key) {
				continue
			}
			if err := ensureSegment(); err != nil {
				return err
			}
			stopped := false
			if err := kc.LookupKeyRecords(ctx, rec.key, rec.keyID, rec.firstSegPage, rec.segPageSpan, fromTxNum, toTxNum, hydrateBlock, histReader, func(change *rawdb.StateDomainChange) (bool, error) {
				if err := contextError(ctx); err != nil {
					return false, err
				}
				cont, err := fn(change)
				if err != nil {
					return false, err
				}
				if !cont {
					if !firstOnlyPerKey {
						stopped = true
					}
					return false, nil
				}
				return true, nil
			}); err != nil {
				return err
			}
			if stopped {
				return nil
			}
		}
	}
	return contextError(ctx)
}

// --- Structural Validation & Lockstep Companion Verification ---

func checkHistoryKeyClusteredSegment(ctx context.Context, r io.ReaderAt, ref SegmentRef) error {
	kc := unwrapHistoryKeyClusteredSegmentReader(r)
	if kc == nil {
		return errors.New("snapshots: expected key-clustered V7 segment reader")
	}
	if _, err := validateStateDomainChangeBinaryTxRangeTableAt(r, kc.logicalSize, ref, kc.header); err != nil {
		return err
	}
	var totalRecs uint64
	var lastKey uint32
	var lastTx uint64
	var lastSub uint32
	havePrev := false
	var pageRaw []byte
	for i, entry := range kc.pages {
		if err := contextError(ctx); err != nil {
			return err
		}
		if cap(pageRaw) > v7StreamMaxRetainedScratch {
			pageRaw = nil
		}
		raw, err := kc.readPageRawInto(ctx, i, pageRaw)
		if err != nil {
			return fmt.Errorf("snapshots: V7 segment %q page %d: %w", ref.Path, i, err)
		}
		pageRaw = raw
		if err := iterateClusteredPageRecords(raw, entry, func(keyID uint32, txNum uint64, txSubSeq uint32, _ bool, _ []byte) error {
			if havePrev {
				if keyID < lastKey {
					return errors.New("snapshots: V7 segment keyID regressed")
				}
				if keyID == lastKey && (txNum < lastTx || (txNum == lastTx && txSubSeq <= lastSub)) {
					return errors.New("snapshots: V7 segment record order regressed across pages")
				}
			}
			lastKey, lastTx, lastSub, havePrev = keyID, txNum, txSubSeq, true
			totalRecs++
			return nil
		}); err != nil {
			return fmt.Errorf("snapshots: V7 segment %q page %d: %w", ref.Path, i, err)
		}
	}
	if totalRecs != kc.header.count {
		return fmt.Errorf("snapshots: V7 segment %q decoded %d records, want %d", ref.Path, totalRecs, kc.header.count)
	}
	return nil
}

func validateTrustedBuiltHistoryKeyClusteredSegment(ctx context.Context, r io.ReaderAt, ref SegmentRef, expectedLogicalEnd, expectedRecords, expectedTxRanges uint64) error {
	kc := unwrapHistoryKeyClusteredSegmentReader(r)
	if kc == nil {
		return errors.New("snapshots: trusted V7 segment reader unavailable")
	}
	if kc.header.count != expectedRecords {
		return fmt.Errorf("snapshots: trusted V7 record count %d, want %d", kc.header.count, expectedRecords)
	}
	if kc.logicalSize != expectedLogicalEnd {
		return fmt.Errorf("snapshots: trusted V7 logical size %d, want %d", kc.logicalSize, expectedLogicalEnd)
	}
	txRangeCount, _, err := stateDomainChangeBinaryTxRangeTableBoundsAt(r, kc.logicalSize, ref, kc.header)
	if err != nil {
		return err
	}
	if txRangeCount != expectedTxRanges {
		return fmt.Errorf("snapshots: trusted V7 tx-range count %d, want %d", txRangeCount, expectedTxRanges)
	}
	if _, err := validateStateDomainChangeBinaryTxRangeTableAt(r, kc.logicalSize, ref, kc.header); err != nil {
		return err
	}
	if len(kc.pages) == 0 {
		return nil
	}
	samples := []int{0, len(kc.pages) / 2, len(kc.pages) - 1}
	seen := make(map[int]struct{}, len(samples))
	var pageRaw []byte
	for _, idx := range samples {
		if _, dup := seen[idx]; dup {
			continue
		}
		seen[idx] = struct{}{}
		if cap(pageRaw) > v7StreamMaxRetainedScratch {
			pageRaw = nil
		}
		raw, err := kc.readPageRawInto(ctx, idx, pageRaw)
		if err != nil {
			return fmt.Errorf("snapshots: trusted V7 sample page %d: %w", idx, err)
		}
		pageRaw = raw
		if err := iterateClusteredPageRecords(raw, kc.pages[idx], nil); err != nil {
			return fmt.Errorf("snapshots: trusted V7 sample page %d parse: %w", idx, err)
		}
	}
	return nil
}

func checkStateDomainChangeBinaryAccessorV13(ctx context.Context, r io.ReaderAt, fileSize uint64) error {
	h, err := decodeStateDomainChangeBinaryAccessorV13Header(r, fileSize)
	if err != nil {
		return err
	}
	blocks, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectory(r, h)
	if err != nil {
		return err
	}
	if err := verifyHistoryAccessorSparseDirectory(r, h, blocks); err != nil {
		return err
	}
	blockKeys := uint64(h.effectiveBlockKeys())
	dictHash := sha256.New()
	var lenBuf [4]byte
	var prevKey []byte
	var prevFirstPage uint32
	var seenKeys, seenRecs uint64
	var v13Scratch v13BlockDecodeScratch
	defer v13Scratch.reset()
	for bi, blk := range blocks {
		if err := contextError(ctx); err != nil {
			return err
		}
		recs, err := stateDomainChangeBinaryAccessorV6ReadBlockInto(r, fileSize, h, blk, uint32(uint64(bi)*blockKeys), &v13Scratch)
		if err != nil {
			return err
		}
		for _, rec := range recs {
			if seenKeys > 0 {
				if bytes.Compare(prevKey, rec.key) >= 0 {
					return errors.New("snapshots: V13 accessor keys not strictly sorted")
				}
				if rec.firstSegPage < prevFirstPage {
					return errors.New("snapshots: V13 accessor firstSegPage regressed across blocks")
				}
			}
			binary.BigEndian.PutUint32(lenBuf[:], uint32(len(rec.key)))
			_, _ = dictHash.Write(lenBuf[:])
			_, _ = dictHash.Write(rec.key)
			// Copy prevKey out of v13Scratch.keyArena so cross-block sortedness
			// comparisons never alias the next block's overwritten arena.
			prevKey = append(prevKey[:0], rec.key...)
			prevFirstPage = rec.firstSegPage
			seenKeys++
			seenRecs += uint64(rec.postings)
		}
	}
	if seenKeys != h.keyCount || seenRecs != h.recordCount {
		return fmt.Errorf("snapshots: V13 accessor counts keys=%d/%d records=%d/%d", seenKeys, h.keyCount, seenRecs, h.recordCount)
	}
	var gotDigest [sha256.Size]byte
	copy(gotDigest[:], dictHash.Sum(nil))
	if gotDigest != h.dictionaryDigest {
		return errors.New("snapshots: V13 accessor dictionary digest mismatch")
	}
	return nil
}

// verifyHistoryKeyClusteredCompanionPair proves exact 1-to-1 correspondence
// between a V7 .seg and its V13 .kv in ONE lockstep streaming pass, including
// transaction-wide (txNum, txSubSeq) uniqueness and dense 0..k-1 ordinal checks.
func verifyHistoryKeyClusteredCompanionPair(ctx context.Context, kc *historyKeyClusteredSegmentReader, accReader io.ReaderAt, accSize uint64) error {
	return verifyHistoryKeyClusteredCompanionPairWithOptions(ctx, kc, accReader, accSize, true)
}

func verifyHistoryKeyClusteredCompanionPairWithOptions(ctx context.Context, kc *historyKeyClusteredSegmentReader, accReader io.ReaderAt, accSize uint64, verifyTxOrdinals bool) error {
	if kc == nil {
		return errors.New("snapshots: nil V7 segment reader in companion verification")
	}
	h, err := decodeStateDomainChangeBinaryAccessorV13Header(accReader, accSize)
	if err != nil {
		return err
	}
	if h.dictionaryDigest != kc.dictDigest ||
		h.keyCount != kc.keyCount ||
		h.recordCount != kc.header.count ||
		h.fromTxNum != kc.header.fromTxNum ||
		h.toTxNum != kc.header.toTxNum {
		return errors.New("snapshots: V7/V13 header or dictionary digest mismatch")
	}
	blocks, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectory(accReader, h)
	if err != nil {
		return err
	}
	if err := verifyHistoryAccessorSparseDirectory(accReader, h, blocks); err != nil {
		return err
	}
	if h.keyCount == 0 {
		if len(kc.pages) != 0 {
			return errors.New("snapshots: empty V7/V13 pair has non-empty pages")
		}
		return nil
	}

	// Optional transaction-wide (txNum, txSubSeq) uniqueness & dense 0..k-1
	// ordinal verifier (KC-03). Stays completely in-memory with zero scratch
	// files for <= historyKeyClusteredCompanionInlineOrdinalLimit records;
	// spills lazily to caller/OS temp dir above.
	const inlineTxOrdLimit = historyKeyClusteredCompanionInlineOrdinalLimit
	type txOrdItem struct {
		txNum    uint64
		txSubSeq uint32
		keyID    uint32
	}
	var (
		inlineTxOrds []txOrdItem
		txOrdETL     *etl.Collector
		txOrdKey     [16]byte
	)
	if verifyTxOrdinals && h.recordCount <= inlineTxOrdLimit {
		inlineTxOrds = make([]txOrdItem, 0, int(h.recordCount))
	}
	defer func() {
		if txOrdETL != nil {
			txOrdETL.Close()
		}
	}()
	recordTxOrd := func(txNum uint64, txSubSeq, keyID uint32) error {
		if !verifyTxOrdinals {
			return nil
		}
		if txOrdETL == nil && len(inlineTxOrds) < inlineTxOrdLimit {
			inlineTxOrds = append(inlineTxOrds, txOrdItem{txNum: txNum, txSubSeq: txSubSeq, keyID: keyID})
			return nil
		}
		if txOrdETL == nil {
			opts := historyChronoETLOptions(ctx).collectorOptions()
			if opts.BufferLimit <= 0 {
				opts.BufferLimit = stateDomainChangeV7VerificationBufferLimit
			}
			var cErr error
			txOrdETL, cErr = etl.NewCollector(opts)
			if cErr != nil {
				return cErr
			}
			for _, it := range inlineTxOrds {
				binary.BigEndian.PutUint64(txOrdKey[0:8], it.txNum)
				binary.BigEndian.PutUint32(txOrdKey[8:12], it.txSubSeq)
				binary.BigEndian.PutUint32(txOrdKey[12:16], it.keyID)
				if err := txOrdETL.Put(txOrdKey[:], nil); err != nil {
					return err
				}
			}
			inlineTxOrds = nil
		}
		binary.BigEndian.PutUint64(txOrdKey[0:8], txNum)
		binary.BigEndian.PutUint32(txOrdKey[8:12], txSubSeq)
		binary.BigEndian.PutUint32(txOrdKey[12:16], keyID)
		return txOrdETL.Put(txOrdKey[:], nil)
	}

	// Stream V13 keys on demand in strict keyID order while streaming V7 pages.
	blockKeys := uint64(h.effectiveBlockKeys())
	curBlockIdx := -1
	var curBlockRecs []stateDomainChangeBinaryAccessorV6Record
	var v13Scratch v13BlockDecodeScratch
	defer v13Scratch.reset()
	dictHash := sha256.New()
	var lenBuf [4]byte
	var prevDictKey []byte
	var prevFirstPage uint32
	var nextKeyID uint64
	nextAccRecord := func() (stateDomainChangeBinaryAccessorV6Record, error) {
		if nextKeyID >= h.keyCount {
			return stateDomainChangeBinaryAccessorV6Record{}, io.EOF
		}
		bi := int(nextKeyID / blockKeys)
		if bi != curBlockIdx {
			curBlockIdx = -1
			curBlockRecs = nil
			recs, err := stateDomainChangeBinaryAccessorV6ReadBlockInto(accReader, accSize, h, blocks[bi], uint32(uint64(bi)*blockKeys), &v13Scratch)
			if err != nil {
				return stateDomainChangeBinaryAccessorV6Record{}, err
			}
			curBlockIdx = bi
			curBlockRecs = recs
		}
		within := int(nextKeyID % blockKeys)
		if within >= len(curBlockRecs) {
			return stateDomainChangeBinaryAccessorV6Record{}, errors.New("snapshots: V13 dictionary block shorter than expected")
		}
		rec := curBlockRecs[within]
		if nextKeyID > 0 {
			if bytes.Compare(prevDictKey, rec.key) >= 0 {
				return stateDomainChangeBinaryAccessorV6Record{}, errors.New("snapshots: V13 dictionary keys not sorted")
			}
			if rec.firstSegPage < prevFirstPage {
				return stateDomainChangeBinaryAccessorV6Record{}, errors.New("snapshots: V13 firstSegPage regressed")
			}
		}
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(rec.key)))
		_, _ = dictHash.Write(lenBuf[:])
		_, _ = dictHash.Write(rec.key)
		// Copy prevDictKey out of v13Scratch.keyArena so cross-block sortedness
		// checks never alias the next block's overwritten arena.
		prevDictKey = append(prevDictKey[:0], rec.key...)
		prevFirstPage = rec.firstSegPage
		nextKeyID++
		return rec, nil
	}

	var (
		haveActive       bool
		activeKeyID      uint32
		activeFirstPg    uint32
		activeLastPg     uint32
		activeCount      uint32
		activeMinTx      uint64
		activeMaxTx      uint64
		activeLastTx     uint64
		activeLastSub    uint32
		verifiedKeys     uint64
		verifiedRecs     uint64
		verifiedKeyBytes uint64
	)
	flushActive := func() error {
		if !haveActive {
			return nil
		}
		rec, err := nextAccRecord()
		if err != nil {
			return err
		}
		wantSpan := activeLastPg - activeFirstPg + 1
		if rec.keyID != activeKeyID ||
			rec.postings != activeCount ||
			rec.firstSegPage != activeFirstPg ||
			rec.segPageSpan != wantSpan ||
			rec.minTxNum != activeMinTx ||
			rec.maxTxNum != activeMaxTx {
			return fmt.Errorf("snapshots: V7/V13 companion mismatch for keyID %d (seg count=%d page=%d span=%d tx=[%d,%d], kv count=%d page=%d span=%d tx=[%d,%d])",
				activeKeyID, activeCount, activeFirstPg, wantSpan, activeMinTx, activeMaxTx,
				rec.postings, rec.firstSegPage, rec.segPageSpan, rec.minTxNum, rec.maxTxNum)
		}
		verifiedKeys++
		verifiedRecs += uint64(activeCount)
		verifiedKeyBytes += uint64(activeCount) * uint64(len(rec.key))
		haveActive = false
		return nil
	}

	var pageRaw []byte
	for pageIdx, entry := range kc.pages {
		if err := contextError(ctx); err != nil {
			return err
		}
		if cap(pageRaw) > v7StreamMaxRetainedScratch {
			pageRaw = nil
		}
		raw, err := kc.readPageRawInto(ctx, pageIdx, pageRaw)
		if err != nil {
			return err
		}
		pageRaw = raw
		if err := iterateClusteredPageRecords(raw, entry, func(keyID uint32, txNum uint64, txSubSeq uint32, _ bool, _ []byte) error {
			if err := recordTxOrd(txNum, txSubSeq, keyID); err != nil {
				return err
			}
			if !haveActive {
				if keyID != 0 {
					return errors.New("snapshots: V7 companion check first keyID != 0")
				}
				haveActive = true
				activeKeyID = keyID
				activeFirstPg = uint32(pageIdx)
				activeLastPg = uint32(pageIdx)
				activeCount = 1
				activeMinTx = txNum
				activeMaxTx = txNum
				activeLastTx = txNum
				activeLastSub = txSubSeq
				return nil
			}
			if keyID == activeKeyID {
				if txNum < activeLastTx || (txNum == activeLastTx && txSubSeq <= activeLastSub) {
					return errors.New("snapshots: V7 record order regressed across page boundary")
				}
				activeLastPg = uint32(pageIdx)
				activeCount++
				if txNum > activeMaxTx {
					activeMaxTx = txNum
				}
				activeLastTx = txNum
				activeLastSub = txSubSeq
				return nil
			}
			if keyID != activeKeyID+1 {
				return errors.New("snapshots: V7 keyIDs are not contiguous across pages")
			}
			if err := flushActive(); err != nil {
				return err
			}
			haveActive = true
			activeKeyID = keyID
			activeFirstPg = uint32(pageIdx)
			activeLastPg = uint32(pageIdx)
			activeCount = 1
			activeMinTx = txNum
			activeMaxTx = txNum
			activeLastTx = txNum
			activeLastSub = txSubSeq
			return nil
		}); err != nil {
			return err
		}
	}
	if err := flushActive(); err != nil {
		return err
	}
	if verifiedKeys != h.keyCount || verifiedRecs != h.recordCount || nextKeyID != h.keyCount {
		return fmt.Errorf("snapshots: V7/V13 companion counts keys=%d/%d records=%d/%d", verifiedKeys, h.keyCount, verifiedRecs, h.recordCount)
	}
	if verifiedKeyBytes != kc.totalKeyBytes {
		return fmt.Errorf("snapshots: V7/V13 companion totalKeyBytes=%d, footer=%d", verifiedKeyBytes, kc.totalKeyBytes)
	}
	var gotDigest [sha256.Size]byte
	copy(gotDigest[:], dictHash.Sum(nil))
	if gotDigest != h.dictionaryDigest {
		return errors.New("snapshots: V13 dictionary digest mismatch during companion verification")
	}
	if verifyTxOrdinals {
		var (
			haveOrd   bool
			prevTxOrd uint64
			nextSub   uint32
			checked   uint64
		)
		checkOne := func(txNum uint64, txSubSeq uint32) error {
			if !haveOrd || txNum != prevTxOrd {
				if haveOrd && txNum < prevTxOrd {
					return errors.New("snapshots: V7 companion txNum regressed during ordinal verification")
				}
				if txSubSeq != 0 {
					return fmt.Errorf("snapshots: V7 companion tx %d starts at txSubSeq %d, want 0", txNum, txSubSeq)
				}
				prevTxOrd = txNum
				nextSub = 1
				haveOrd = true
			} else {
				if txSubSeq != nextSub {
					return fmt.Errorf("snapshots: V7 companion tx %d has duplicate or non-contiguous txSubSeq %d, want %d", txNum, txSubSeq, nextSub)
				}
				nextSub++
			}
			checked++
			return nil
		}
		if txOrdETL == nil {
			sort.Slice(inlineTxOrds, func(i, j int) bool {
				if inlineTxOrds[i].txNum != inlineTxOrds[j].txNum {
					return inlineTxOrds[i].txNum < inlineTxOrds[j].txNum
				}
				if inlineTxOrds[i].txSubSeq != inlineTxOrds[j].txSubSeq {
					return inlineTxOrds[i].txSubSeq < inlineTxOrds[j].txSubSeq
				}
				return inlineTxOrds[i].keyID < inlineTxOrds[j].keyID
			})
			for _, it := range inlineTxOrds {
				if err := checkOne(it.txNum, it.txSubSeq); err != nil {
					return err
				}
			}
		} else {
			loadOut := &funcETLWriter{
				put: func(k, _ []byte) error {
					if len(k) != 16 {
						return errors.New("snapshots: corrupt V7 companion ordinal verification entry")
					}
					return checkOne(binary.BigEndian.Uint64(k[0:8]), binary.BigEndian.Uint32(k[8:12]))
				},
			}
			if _, err := loadHistoryETLContext(ctx, txOrdETL, loadOut); err != nil {
				return err
			}
		}
		if checked != h.recordCount {
			return fmt.Errorf("snapshots: V7 companion ordinal verification checked %d records, want %d (duplicate key/txSubSeq)", checked, h.recordCount)
		}
	}
	return nil
}

// --- Streaming Key-Clustered V7 + V13 Writer ---

type historyKeyClusteredWriterOptions struct {
	Dir                  string
	BaseName             string
	FromTxNum            uint64
	ToTxNum              uint64
	KnownRecordCount     uint64 // optional (0 = patch at Finish)
	KnownKeyCount        uint64 // optional (0 = patch at Finish)
	KnownDictDigest      *[sha256.Size]byte
	UseBetterCompression bool
	CompressionWorkers   int // <= 1 synchronous; > 1 bounded ordered parallel page compression
}

type historyKeyClusteredPendingRecord struct {
	keyID      uint32
	txNum      uint64
	txSubSeq   uint32
	prevExists bool
	prevOff    int
	prevLen    int
}

type historyKeyClusteredWriter struct {
	ctx  context.Context
	opts historyKeyClusteredWriterOptions

	segFile      *os.File
	segTmpPath   string
	segBuf       *bufio.Writer
	segMeta      *snapshotMetadataWriter
	segPhysOff   uint64
	payloadStart uint64
	txRangeCount uint64
	needPatch    bool

	kvKeyFile    *os.File
	kvKeyTmpPath string
	kvKeyBuf     *bufio.Writer
	kvKeyOff     uint64
	kvBlocks     []stateDomainChangeBinaryAccessorV6Block
	kvPending    []historyAccessorV13KeyEntry
	kvKeyArena   []byte // growing block-scoped arena for kvPending[].key (never aliased by prevKey)
	kvEncScratch v13BlockEncodeScratch

	dictHash      hash.Hash
	pageDir       []historyKeyClusteredPageDirEntry
	nextPageIdx   uint32
	sumPageRaw    uint64
	totalRecords  uint64
	totalKeys     uint64
	totalKeyBytes uint64
	prevKey       []byte

	pipe *v7PageCompressPipeline

	// Active key state
	inKey         bool
	curKey        []byte
	curKeyID      uint32
	curKeyFirstPg uint32
	curKeyLastPg  uint32
	curKeyRecs    uint32
	curKeyMinTx   uint64
	curKeyMaxTx   uint64
	curKeyLastTx  uint64
	curKeyLastSub uint32

	// Active page buffer (bounded O(256 KiB))
	pendingRecs   []historyKeyClusteredPendingRecord
	pendingPrev   []byte
	pendingEstRaw int

	// Reusable encode buffers
	countsScratch  []byte
	txScratch      []byte
	subFlagScratch []byte
	prevLenScratch []byte
	pageRawScratch []byte
	pageCmpScratch []byte
	kvCmpScratch   []byte
}

type historyKeyClusteredBuiltFiles struct {
	SegTmpPath   string
	SegSize      uint64
	SegChecksum  string
	SegLogical   uint64
	AccTmpPath   string
	AccSize      uint64
	AccChecksum  string
	RecordCount  uint64
	KeyCount     uint64
	TxRangeCount uint64
	PageCount    uint64
	DictDigest   [sha256.Size]byte
}

func newHistoryKeyClusteredWriter(ctx context.Context, opts historyKeyClusteredWriterOptions, writeTxRanges func(io.Writer) (uint64, error)) (*historyKeyClusteredWriter, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	if opts.FromTxNum > opts.ToTxNum {
		return nil, fmt.Errorf("snapshots: inverted V7 writer range [%d,%d]", opts.FromTxNum, opts.ToTxNum)
	}
	segFile, segTmpPath, err := createStateDomainChangeBinaryTempFileInDir(opts.Dir, opts.BaseName+".v7.seg")
	if err != nil {
		return nil, err
	}
	kvKeyFile, kvKeyTmpPath, err := createStateDomainChangeBinaryTempFileInDir(opts.Dir, opts.BaseName+".v13.keys")
	if err != nil {
		_ = segFile.Close()
		_ = os.Remove(segTmpPath)
		return nil, err
	}

	w := &historyKeyClusteredWriter{
		ctx:          ctx,
		opts:         opts,
		segFile:      segFile,
		segTmpPath:   segTmpPath,
		segBuf:       bufio.NewWriterSize(contextWriter{ctx: ctx, w: segFile}, 1<<20),
		kvKeyFile:    kvKeyFile,
		kvKeyTmpPath: kvKeyTmpPath,
		kvKeyBuf:     bufio.NewWriterSize(contextWriter{ctx: ctx, w: kvKeyFile}, 1<<20),
		kvPending:    make([]historyAccessorV13KeyEntry, 0, stateDomainChangeBinaryAccessorV13BlockKeys),
		dictHash:     sha256.New(),
		needPatch:    opts.KnownDictDigest == nil || opts.KnownKeyCount == 0 && opts.KnownRecordCount == 0,
	}
	if opts.KnownDictDigest != nil {
		w.needPatch = false
		w.segMeta = newSnapshotMetadataWriter(w.segBuf)
	}

	// Write 80-byte V7 header.
	var hdr [historyKeyClusteredHeaderSize]byte
	copy(hdr[0:8], historyKeyClusteredSegmentMagic[:])
	binary.BigEndian.PutUint32(hdr[8:12], historyKeyClusteredFormatVersion)
	binary.BigEndian.PutUint32(hdr[12:16], stateDomainChangeBinaryVersionV7)
	binary.BigEndian.PutUint64(hdr[16:24], opts.FromTxNum)
	binary.BigEndian.PutUint64(hdr[24:32], opts.ToTxNum)
	binary.BigEndian.PutUint64(hdr[32:40], opts.KnownRecordCount)
	binary.BigEndian.PutUint64(hdr[40:48], opts.KnownKeyCount)
	if opts.KnownDictDigest != nil {
		copy(hdr[48:80], opts.KnownDictDigest[:])
	}
	if err := w.writeSeg(hdr[:]); err != nil {
		w.Abort()
		return nil, err
	}

	// Write StateTxRange table: collect into a buffer first if count isn't known upfront
	// so we stream cleanly with zero seeking through segMeta.
	var txBuf bytes.Buffer
	txCount, err := writeTxRanges(&txBuf)
	if err != nil {
		w.Abort()
		return nil, err
	}
	if uint64(txBuf.Len()) != txCount*stateDomainChangeBinaryTxRangeSize {
		w.Abort()
		return nil, errors.New("snapshots: V7 writer txRange byte length mismatch")
	}
	var countRaw [8]byte
	binary.BigEndian.PutUint64(countRaw[:], txCount)
	if err := w.writeSeg(countRaw[:]); err != nil {
		w.Abort()
		return nil, err
	}
	if txBuf.Len() > 0 {
		if err := w.writeSeg(txBuf.Bytes()); err != nil {
			w.Abort()
			return nil, err
		}
	}
	w.txRangeCount = txCount
	w.payloadStart = w.segPhysOff
	if opts.CompressionWorkers > 1 {
		pipe, err := newV7PageCompressPipeline(w, opts.CompressionWorkers)
		if err != nil {
			w.Abort()
			return nil, err
		}
		w.pipe = pipe
	}
	return w, nil
}

func (w *historyKeyClusteredWriter) writeSeg(p []byte) error {
	var err error
	if w.segMeta != nil {
		_, err = w.segMeta.Write(p)
	} else {
		_, err = w.segBuf.Write(p)
	}
	if err != nil {
		return err
	}
	w.segPhysOff += uint64(len(p))
	return nil
}

func (w *historyKeyClusteredWriter) releaseScratch() {
	if w == nil {
		return
	}
	clear(w.kvPending)
	w.kvPending = nil
	w.kvKeyArena = nil
	w.kvEncScratch.reset()
	w.prevKey = nil
	w.curKey = nil
	w.pendingRecs = nil
	w.pendingPrev = nil
	w.countsScratch = nil
	w.txScratch = nil
	w.subFlagScratch = nil
	w.prevLenScratch = nil
	w.pageRawScratch = nil
	w.pageCmpScratch = nil
	w.kvCmpScratch = nil
}

func (w *historyKeyClusteredWriter) Abort() {
	if w == nil {
		return
	}
	if w.pipe != nil {
		w.pipe.abort()
		w.pipe = nil
	}
	if w.segFile != nil {
		_ = w.segFile.Close()
		w.segFile = nil
	}
	if w.segTmpPath != "" {
		_ = os.Remove(w.segTmpPath)
		w.segTmpPath = ""
	}
	if w.kvKeyFile != nil {
		_ = w.kvKeyFile.Close()
		w.kvKeyFile = nil
	}
	if w.kvKeyTmpPath != "" {
		_ = os.Remove(w.kvKeyTmpPath)
		w.kvKeyTmpPath = ""
	}
	w.releaseScratch()
}

func (w *historyKeyClusteredWriter) BeginKey(key []byte) error {
	if w.inKey {
		return errors.New("snapshots: V7 writer BeginKey called while key already open")
	}
	if len(key) == 0 || len(key) > math.MaxUint16 {
		return fmt.Errorf("snapshots: V7 writer invalid key length %d", len(key))
	}
	if w.totalKeys >= math.MaxUint32 {
		return errors.New("snapshots: V7 writer key count exceeds uint32")
	}
	if w.totalKeys > 0 && bytes.Compare(w.prevKey, key) >= 0 {
		return errors.New("snapshots: V7 writer keys must be strictly sorted")
	}
	// If current pending page is already full, flush before assigning curKeyFirstPg.
	if len(w.pendingRecs) >= historyKeyClusteredPageMaxRecords ||
		(len(w.pendingRecs) > 0 && w.pendingEstRaw >= historyKeyClusteredPageTargetBytes) {
		if err := w.flushPage(); err != nil {
			return err
		}
	}
	w.curKey = append(w.curKey[:0], key...)
	w.curKeyID = uint32(w.totalKeys)
	w.curKeyFirstPg = w.nextPageIdx
	w.curKeyLastPg = w.curKeyFirstPg
	w.curKeyRecs = 0
	w.curKeyMinTx = math.MaxUint64
	w.curKeyMaxTx = 0
	w.curKeyLastTx = 0
	w.curKeyLastSub = 0
	w.inKey = true
	return nil
}

func (w *historyKeyClusteredWriter) AddRecord(txNum uint64, txSubSeq uint32, prevExists bool, prev []byte) error {
	if !w.inKey {
		return errors.New("snapshots: V7 writer AddRecord called without BeginKey")
	}
	if txNum < w.opts.FromTxNum || txNum > w.opts.ToTxNum {
		return fmt.Errorf("snapshots: V7 writer txNum %d outside [%d,%d]", txNum, w.opts.FromTxNum, w.opts.ToTxNum)
	}
	if w.totalRecords >= math.MaxUint32 {
		return errors.New("snapshots: V7 writer record count exceeds uint32")
	}
	if w.curKeyRecs > 0 {
		if txNum < w.curKeyLastTx || (txNum == w.curKeyLastTx && txSubSeq <= w.curKeyLastSub) {
			return errors.New("snapshots: V7 writer key records not strictly ordered by (txNum, txSubSeq)")
		}
	}

	estRecBytes := 16 + len(prev)
	if len(w.pendingRecs) > 0 &&
		(len(w.pendingRecs) >= historyKeyClusteredPageMaxRecords || w.pendingEstRaw+estRecBytes > historyKeyClusteredPageTargetBytes) {
		if err := w.flushPage(); err != nil {
			return err
		}
		if w.curKeyRecs == 0 {
			w.curKeyFirstPg = w.nextPageIdx
		}
	}

	pageIdx := w.nextPageIdx
	prevOff := len(w.pendingPrev)
	if len(prev) > 0 {
		w.pendingPrev = append(w.pendingPrev, prev...)
	}
	w.pendingRecs = append(w.pendingRecs, historyKeyClusteredPendingRecord{
		keyID:      w.curKeyID,
		txNum:      txNum,
		txSubSeq:   txSubSeq,
		prevExists: prevExists,
		prevOff:    prevOff,
		prevLen:    len(prev),
	})
	w.pendingEstRaw += estRecBytes
	w.totalRecords++
	w.totalKeyBytes += uint64(len(w.curKey))

	if w.curKeyRecs == 0 {
		w.curKeyFirstPg = pageIdx
		w.curKeyMinTx = txNum
	}
	w.curKeyLastPg = pageIdx
	w.curKeyRecs++
	if txNum > w.curKeyMaxTx {
		w.curKeyMaxTx = txNum
	}
	w.curKeyLastTx = txNum
	w.curKeyLastSub = txSubSeq
	return nil
}

func (w *historyKeyClusteredWriter) EndKey() error {
	if !w.inKey {
		return errors.New("snapshots: V7 writer EndKey called without BeginKey")
	}
	if w.curKeyRecs == 0 {
		return errors.New("snapshots: V7 writer key has zero records")
	}
	w.inKey = false

	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(w.curKey)))
	_, _ = w.dictHash.Write(lenBuf[:])
	_, _ = w.dictHash.Write(w.curKey)

	// Keep w.prevKey strictly independent from w.kvKeyArena so flushKVBlock
	// resetting kvKeyArena never aliases or overwrites the cross-block sort key.
	w.prevKey = append(w.prevKey[:0], w.curKey...)
	w.totalKeys++

	keyStart := len(w.kvKeyArena)
	w.kvKeyArena = append(w.kvKeyArena, w.curKey...)
	keyEnd := len(w.kvKeyArena)
	w.kvPending = append(w.kvPending, historyAccessorV13KeyEntry{
		key:          w.kvKeyArena[keyStart:keyEnd:keyEnd],
		versionCount: w.curKeyRecs,
		firstSegPage: w.curKeyFirstPg,
		segPageSpan:  w.curKeyLastPg - w.curKeyFirstPg + 1,
		minTxNum:     w.curKeyMinTx,
		maxTxNum:     w.curKeyMaxTx,
	})
	if uint32(len(w.kvPending)) == stateDomainChangeBinaryAccessorV13BlockKeys {
		return w.flushKVBlock()
	}
	return nil
}

func (w *historyKeyClusteredWriter) flushPage() error {
	if len(w.pendingRecs) == 0 {
		return nil
	}
	if err := contextError(w.ctx); err != nil {
		return err
	}
	firstKeyID := w.pendingRecs[0].keyID
	lastKeyID := w.pendingRecs[len(w.pendingRecs)-1].keyID
	keySlots := uint64(lastKeyID) - uint64(firstKeyID) + 1

	minTx := uint64(math.MaxUint64)
	var maxTx uint64
	for _, rec := range w.pendingRecs {
		if rec.txNum < minTx {
			minTx = rec.txNum
		}
		if rec.txNum > maxTx {
			maxTx = rec.txNum
		}
	}

	w.countsScratch = w.countsScratch[:0]
	w.txScratch = w.txScratch[:0]
	w.subFlagScratch = w.subFlagScratch[:0]
	w.prevLenScratch = w.prevLenScratch[:0]

	recIdx := 0
	for slot := uint64(0); slot < keySlots; slot++ {
		wantKeyID := firstKeyID + uint32(slot)
		slotStart := recIdx
		for recIdx < len(w.pendingRecs) && w.pendingRecs[recIdx].keyID == wantKeyID {
			recIdx++
		}
		slotCount := recIdx - slotStart
		if slotCount == 0 {
			return errors.New("snapshots: V7 writer gap in page keyIDs")
		}
		w.countsScratch = binary.AppendUvarint(w.countsScratch, uint64(slotCount-1))
		var prevTx uint64
		for j := slotStart; j < recIdx; j++ {
			rec := w.pendingRecs[j]
			if j == slotStart {
				w.txScratch = binary.AppendUvarint(w.txScratch, rec.txNum-minTx)
			} else {
				w.txScratch = binary.AppendUvarint(w.txScratch, rec.txNum-prevTx)
			}
			prevTx = rec.txNum
			subFlag := uint64(rec.txSubSeq) << 1
			if rec.prevExists {
				subFlag |= 1
			}
			w.subFlagScratch = binary.AppendUvarint(w.subFlagScratch, subFlag)
			w.prevLenScratch = binary.AppendUvarint(w.prevLenScratch, uint64(rec.prevLen))
		}
	}
	if recIdx != len(w.pendingRecs) {
		return errors.New("snapshots: V7 writer page slot walk mismatch")
	}

	if w.pipe != nil {
		estLen := 50 + len(w.countsScratch) + len(w.txScratch) + len(w.subFlagScratch) + len(w.prevLenScratch) + len(w.pendingPrev)
		raw := w.pipe.getBuf(estLen)[:0]
		raw = binary.AppendUvarint(raw, keySlots)
		raw = binary.AppendUvarint(raw, uint64(len(w.countsScratch)))
		raw = binary.AppendUvarint(raw, uint64(len(w.txScratch)))
		raw = binary.AppendUvarint(raw, uint64(len(w.subFlagScratch)))
		raw = binary.AppendUvarint(raw, uint64(len(w.prevLenScratch)))
		raw = append(raw, w.countsScratch...)
		raw = append(raw, w.txScratch...)
		raw = append(raw, w.subFlagScratch...)
		raw = append(raw, w.prevLenScratch...)
		raw = append(raw, w.pendingPrev...)
		if uint64(len(raw)) > historyKeyClusteredPageMaxRawBytes {
			w.pipe.putBuf(raw)
			return fmt.Errorf("snapshots: V7 page raw size %d exceeds max %d", len(raw), historyKeyClusteredPageMaxRawBytes)
		}
		recCount := uint32(len(w.pendingRecs))
		w.pendingRecs = w.pendingRecs[:0]
		w.pendingPrev = w.pendingPrev[:0]
		w.pendingEstRaw = 0
		w.nextPageIdx++
		return w.pipe.submit(raw, firstKeyID, lastKeyID, minTx, maxTx, recCount)
	}

	raw := w.pageRawScratch[:0]
	raw = binary.AppendUvarint(raw, keySlots)
	raw = binary.AppendUvarint(raw, uint64(len(w.countsScratch)))
	raw = binary.AppendUvarint(raw, uint64(len(w.txScratch)))
	raw = binary.AppendUvarint(raw, uint64(len(w.subFlagScratch)))
	raw = binary.AppendUvarint(raw, uint64(len(w.prevLenScratch)))
	raw = append(raw, w.countsScratch...)
	raw = append(raw, w.txScratch...)
	raw = append(raw, w.subFlagScratch...)
	raw = append(raw, w.prevLenScratch...)
	raw = append(raw, w.pendingPrev...)
	w.pageRawScratch = raw

	if uint64(len(raw)) > historyKeyClusteredPageMaxRawBytes {
		return fmt.Errorf("snapshots: V7 page raw size %d exceeds max %d", len(raw), historyKeyClusteredPageMaxRawBytes)
	}
	pageCRC := crc32.Checksum(raw, historyKeyClusteredCastagnoli)

	var stored []byte
	var storedFlag uint32
	if w.opts.UseBetterCompression {
		enc, _, err := cbBetterCodec()
		if err != nil {
			return err
		}
		w.pageCmpScratch = enc.EncodeAll(raw, w.pageCmpScratch[:0])
	} else {
		enc, _, err := cbCodec()
		if err != nil {
			return err
		}
		w.pageCmpScratch = enc.EncodeAll(raw, w.pageCmpScratch[:0])
	}
	if len(w.pageCmpScratch) < len(raw) && uint32(len(w.pageCmpScratch)) < historyKeyClusteredStoredRaw {
		stored = w.pageCmpScratch
		storedFlag = uint32(len(stored))
	} else {
		stored = raw
		storedFlag = uint32(len(raw)) | historyKeyClusteredStoredRaw
	}

	physOff := w.segPhysOff
	if err := w.writeSeg(stored); err != nil {
		return err
	}
	w.pageDir = append(w.pageDir, historyKeyClusteredPageDirEntry{
		firstKeyID: firstKeyID,
		lastKeyID:  lastKeyID,
		minTx:      minTx,
		maxTx:      maxTx,
		physOff:    physOff,
		storedLen:  storedFlag,
		rawLen:     uint32(len(raw)),
		crc32c:     pageCRC,
		recCount:   uint32(len(w.pendingRecs)),
	})
	w.nextPageIdx++
	w.sumPageRaw += uint64(len(raw))

	w.pendingRecs = w.pendingRecs[:0]
	w.pendingPrev = w.pendingPrev[:0]
	w.pendingEstRaw = 0
	return nil
}

func (w *historyKeyClusteredWriter) flushKVBlock() error {
	if len(w.kvPending) == 0 {
		return nil
	}
	if err := contextError(w.ctx); err != nil {
		return err
	}
	raw, err := encodeStateDomainChangeBinaryAccessorV13BlockInto(w.kvPending, w.opts.FromTxNum, &w.kvEncScratch)
	if err != nil {
		return err
	}
	if uint64(len(raw)) > historyAccessorV13MaxRawBlockBytes || uint32(len(raw)) >= stateDomainChangeBinaryAccessorV6StoredRaw {
		return fmt.Errorf("snapshots: V13 key block raw size %d exceeds limit", len(raw))
	}
	var comp []byte
	if w.opts.UseBetterCompression {
		enc, _, err := cbBetterCodec()
		if err != nil {
			return err
		}
		w.kvCmpScratch = enc.EncodeAll(raw, w.kvCmpScratch[:0])
		comp = w.kvCmpScratch
	} else {
		enc, _, err := cbCodec()
		if err != nil {
			return err
		}
		w.kvCmpScratch = enc.EncodeAll(raw, w.kvCmpScratch[:0])
		comp = w.kvCmpScratch
	}
	stored := raw
	dataLen := uint32(len(raw)) | stateDomainChangeBinaryAccessorV6StoredRaw
	if len(comp) < len(raw) {
		stored = comp
		dataLen = uint32(len(comp))
	}
	if _, err := w.kvKeyBuf.Write(stored); err != nil {
		return err
	}
	if cap(w.kvCmpScratch) > 1<<20 {
		w.kvCmpScratch = nil
	}
	w.kvBlocks = append(w.kvBlocks, stateDomainChangeBinaryAccessorV6Block{
		firstKey: append([]byte(nil), w.kvPending[0].key...),
		dataOff:  w.kvKeyOff,
		dataLen:  dataLen,
		rawLen:   uint32(len(raw)),
		checksum: crc32.ChecksumIEEE(raw),
		keyCount: uint32(len(w.kvPending)),
	})
	w.kvKeyOff += uint64(len(stored))
	// Clear pending slice headers and reset/trim block-scoped key arena strictly
	// AFTER firstKey was cloned and raw checksum/write completed.
	clear(w.kvPending)
	w.kvPending = w.kvPending[:0]
	if cap(w.kvKeyArena) > v7StreamMaxRetainedScratch {
		w.kvKeyArena = nil
	} else {
		w.kvKeyArena = w.kvKeyArena[:0]
	}
	w.kvEncScratch.trimOversized()
	return nil
}

func (w *historyKeyClusteredWriter) Finish() (historyKeyClusteredBuiltFiles, error) {
	if w.inKey {
		return historyKeyClusteredBuiltFiles{}, errors.New("snapshots: V7 writer Finish called with open key")
	}
	if err := w.flushPage(); err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}
	if w.pipe != nil {
		pipe := w.pipe
		w.pipe = nil
		if err := pipe.finish(); err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
	}
	if err := w.flushKVBlock(); err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}
	w.releaseScratch()

	var dictDigest [sha256.Size]byte
	copy(dictDigest[:], w.dictHash.Sum(nil))
	if w.opts.KnownDictDigest != nil {
		if dictDigest != *w.opts.KnownDictDigest || w.totalKeys != w.opts.KnownKeyCount || w.totalRecords != w.opts.KnownRecordCount {
			return historyKeyClusteredBuiltFiles{}, fmt.Errorf("snapshots: V7 writer counts/digest mismatch known metadata (keys=%d/%d recs=%d/%d)",
				w.totalKeys, w.opts.KnownKeyCount, w.totalRecords, w.opts.KnownRecordCount)
		}
	}

	// Build exact final 80B header for headerCRC32C and optional backpatch.
	var finalHdr [historyKeyClusteredHeaderSize]byte
	copy(finalHdr[0:8], historyKeyClusteredSegmentMagic[:])
	binary.BigEndian.PutUint32(finalHdr[8:12], historyKeyClusteredFormatVersion)
	binary.BigEndian.PutUint32(finalHdr[12:16], stateDomainChangeBinaryVersionV7)
	binary.BigEndian.PutUint64(finalHdr[16:24], w.opts.FromTxNum)
	binary.BigEndian.PutUint64(finalHdr[24:32], w.opts.ToTxNum)
	binary.BigEndian.PutUint64(finalHdr[32:40], w.totalRecords)
	binary.BigEndian.PutUint64(finalHdr[40:48], w.totalKeys)
	copy(finalHdr[48:80], dictDigest[:])
	headerCRC := crc32.Checksum(finalHdr[:], historyKeyClusteredCastagnoli)

	// Write page directory.
	pageDirOff := w.segPhysOff
	pageDirLen := uint64(len(w.pageDir)) * historyKeyClusteredPageDirEntrySize
	if pageDirLen > historyKeyClusteredMaxPageDirBytes {
		return historyKeyClusteredBuiltFiles{}, errors.New("snapshots: V7 page directory exceeds maximum size")
	}
	dirCRC := crc32.New(historyKeyClusteredCastagnoli)
	var dirEntry [historyKeyClusteredPageDirEntrySize]byte
	for _, e := range w.pageDir {
		binary.BigEndian.PutUint32(dirEntry[0:4], e.firstKeyID)
		binary.BigEndian.PutUint32(dirEntry[4:8], e.lastKeyID)
		binary.BigEndian.PutUint64(dirEntry[8:16], e.minTx)
		binary.BigEndian.PutUint64(dirEntry[16:24], e.maxTx)
		binary.BigEndian.PutUint64(dirEntry[24:32], e.physOff)
		binary.BigEndian.PutUint32(dirEntry[32:36], e.storedLen)
		binary.BigEndian.PutUint32(dirEntry[36:40], e.rawLen)
		binary.BigEndian.PutUint32(dirEntry[40:44], e.crc32c)
		binary.BigEndian.PutUint32(dirEntry[44:48], e.recCount)
		_, _ = dirCRC.Write(dirEntry[:])
		if err := w.writeSeg(dirEntry[:]); err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
	}

	totalLogical := w.payloadStart + w.sumPageRaw
	var ftr [historyKeyClusteredFooterSize]byte
	copy(ftr[0:8], historyKeyClusteredFooterMagic[:])
	binary.BigEndian.PutUint64(ftr[8:16], uint64(len(w.pageDir)))
	binary.BigEndian.PutUint64(ftr[16:24], pageDirOff)
	binary.BigEndian.PutUint64(ftr[24:32], pageDirLen)
	binary.BigEndian.PutUint64(ftr[32:40], totalLogical)
	binary.BigEndian.PutUint32(ftr[40:44], dirCRC.Sum32())
	binary.BigEndian.PutUint32(ftr[44:48], headerCRC)
	binary.BigEndian.PutUint64(ftr[48:56], w.totalKeyBytes)
	// ftr[56:60] reserved zeroes
	binary.BigEndian.PutUint32(ftr[60:64], crc32.Checksum(ftr[:60], historyKeyClusteredCastagnoli))
	if err := w.writeSeg(ftr[:]); err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}
	if err := w.segBuf.Flush(); err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}

	var segSize uint64
	var segChecksum string
	if w.needPatch {
		if _, err := w.segFile.WriteAt(finalHdr[:], 0); err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
		if err := w.segFile.Sync(); err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
		if err := w.segFile.Close(); err != nil {
			w.segFile = nil
			return historyKeyClusteredBuiltFiles{}, err
		}
		w.segFile = nil
		var err error
		segSize, segChecksum, err = stateDomainChangeBinaryFileMetadata(w.segTmpPath)
		if err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
	} else {
		if err := w.segFile.Sync(); err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
		if err := w.segFile.Close(); err != nil {
			w.segFile = nil
			return historyKeyClusteredBuiltFiles{}, err
		}
		w.segFile = nil
		meta := w.segMeta.Metadata()
		segSize = meta.size
		segChecksum = "sha256:" + hex.EncodeToString(meta.checksum[:])
	}

	// Assemble V13 .kv companion file.
	if err := w.kvKeyBuf.Flush(); err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}
	kvKeyStat, err := w.kvKeyFile.Stat()
	if err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}
	if uint64(kvKeyStat.Size()) != w.kvKeyOff {
		return historyKeyClusteredBuiltFiles{}, errors.New("snapshots: V13 key data size mismatch")
	}

	dirLen := uint64(len(w.kvBlocks)) * 8
	for _, b := range w.kvBlocks {
		dirLen += 2 + uint64(len(b.firstKey)) + stateDomainChangeBinaryAccessorV6BlockTail
	}
	sparse := encodeHistoryAccessorSparseDirectoryWithParams(w.kvBlocks, historyAccessorV13SparseStride, historyAccessorV13DirectoryReadLimit)
	dirLen += uint64(len(sparse))

	accFile, accTmpPath, err := createStateDomainChangeBinaryTempFileInDir(w.opts.Dir, w.opts.BaseName+".v13.kv")
	if err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}
	accKeep := false
	defer func() {
		if !accKeep {
			if accFile != nil {
				_ = accFile.Close()
			}
			_ = os.Remove(accTmpPath)
		}
	}()

	accOut := bufio.NewWriterSize(contextWriter{ctx: w.ctx, w: accFile}, 1<<20)
	accMeta := newSnapshotMetadataWriter(accOut)

	var accHdr [stateDomainChangeBinaryAccessorV7HeaderSize]byte
	copy(accHdr[:8], stateDomainChangeBinaryAccessorMagic[:])
	binary.BigEndian.PutUint32(accHdr[8:12], stateDomainChangeBinaryAccessorVersionV13)
	binary.BigEndian.PutUint64(accHdr[12:20], w.opts.FromTxNum)
	binary.BigEndian.PutUint64(accHdr[20:28], w.opts.ToTxNum)
	binary.BigEndian.PutUint64(accHdr[28:36], w.totalRecords)
	binary.BigEndian.PutUint32(accHdr[36:40], stateDomainChangeBinaryAccessorV13BlockKeys)
	binary.BigEndian.PutUint64(accHdr[40:48], w.totalKeys)
	binary.BigEndian.PutUint64(accHdr[48:56], uint64(len(w.kvBlocks)))
	binary.BigEndian.PutUint64(accHdr[56:64], dirLen)
	binary.BigEndian.PutUint64(accHdr[64:72], w.kvKeyOff)
	copy(accHdr[72:104], dictDigest[:])
	binary.BigEndian.PutUint64(accHdr[104:112], 0) // postingLen = 0
	binary.BigEndian.PutUint32(accHdr[116:120], uint32(len(sparse)))
	binary.BigEndian.PutUint32(accHdr[112:116], stateDomainChangeAccessorHeaderCRC(accHdr[:], stateDomainChangeBinaryAccessorVersionV13))
	if _, err := accMeta.Write(accHdr[:]); err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}

	keyDataBase := stateDomainChangeBinaryAccessorV7HeaderSize + dirLen
	entryOffset := stateDomainChangeBinaryAccessorV7HeaderSize + uint64(len(w.kvBlocks))*8
	var offsetRaw [8]byte
	for _, b := range w.kvBlocks {
		binary.BigEndian.PutUint64(offsetRaw[:], entryOffset)
		if _, err := accMeta.Write(offsetRaw[:]); err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
		entryOffset += 2 + uint64(len(b.firstKey)) + stateDomainChangeBinaryAccessorV6BlockTail
	}
	var tail [stateDomainChangeBinaryAccessorV6BlockTail]byte
	for _, b := range w.kvBlocks {
		var l [2]byte
		binary.BigEndian.PutUint16(l[:], uint16(len(b.firstKey)))
		if _, err := accMeta.Write(l[:]); err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
		if _, err := accMeta.Write(b.firstKey); err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
		binary.BigEndian.PutUint64(tail[0:8], keyDataBase+b.dataOff)
		binary.BigEndian.PutUint32(tail[8:12], b.dataLen)
		binary.BigEndian.PutUint32(tail[12:16], b.rawLen)
		binary.BigEndian.PutUint32(tail[16:20], b.checksum)
		binary.BigEndian.PutUint32(tail[20:24], b.keyCount)
		c := crc32.NewIEEE()
		_, _ = c.Write(b.firstKey)
		_, _ = c.Write(tail[:24])
		binary.BigEndian.PutUint32(tail[24:28], c.Sum32())
		if _, err := accMeta.Write(tail[:]); err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
	}
	if len(sparse) > 0 {
		if _, err := accMeta.Write(sparse); err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
	}
	if _, err := w.kvKeyFile.Seek(0, io.SeekStart); err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}
	if _, err := copyStateDomainChangeHistoryData(accMeta, contextReader{ctx: w.ctx, r: w.kvKeyFile}); err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}
	if err := accOut.Flush(); err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}
	if err := accFile.Sync(); err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}
	if err := accFile.Close(); err != nil {
		accFile = nil
		return historyKeyClusteredBuiltFiles{}, err
	}
	accFile = nil

	// Clean up scratch key-data file.
	_ = w.kvKeyFile.Close()
	w.kvKeyFile = nil
	_ = os.Remove(w.kvKeyTmpPath)
	w.kvKeyTmpPath = ""

	accMetaRes := accMeta.Metadata()
	segPath := w.segTmpPath
	w.segTmpPath = "" // ownership transferred to caller
	accKeep = true

	return historyKeyClusteredBuiltFiles{
		SegTmpPath:   segPath,
		SegSize:      segSize,
		SegChecksum:  segChecksum,
		SegLogical:   totalLogical,
		AccTmpPath:   accTmpPath,
		AccSize:      accMetaRes.size,
		AccChecksum:  "sha256:" + hex.EncodeToString(accMetaRes.checksum[:]),
		RecordCount:  w.totalRecords,
		KeyCount:     w.totalKeys,
		TxRangeCount: w.txRangeCount,
		PageCount:    uint64(len(w.pageDir)),
		DictDigest:   dictDigest,
	}, nil
}

// --- Streaming Key-Clustered Source Cursor (for zero-ETL V7+V7 compaction) ---

type historyKeyClusteredStreamRecord struct {
	key        []byte
	txNum      uint64
	txSubSeq   uint32
	prevExists bool
	prev       []byte
}

type historyKeyClusteredPageRecord struct {
	keyID      uint32
	txNum      uint64
	txSubSeq   uint32
	prevExists bool
	prev       []byte // borrows from stream.pageRaw for the current page only
}

type historyKeyClusteredStream struct {
	ctx        context.Context
	kc         *historyKeyClusteredSegmentReader
	accReader  io.ReaderAt
	accSize    uint64
	v13Header  stateDomainChangeBinaryAccessorV6Header
	accBlocks  []stateDomainChangeBinaryAccessorV6Block
	accBlkIdx  int
	accBlkRecs []stateDomainChangeBinaryAccessorV6Record
	v13Scratch v13BlockDecodeScratch // strictly per-stream; never shared across streams
	blockKeys  uint64

	pageIdx    int
	pageRaw    []byte
	pageBuf    []historyKeyClusteredPageRecord
	pagePos    int
	lastKeyID  uint32
	lastKey    []byte
	haveLastID bool
	err        error // latched terminal stream error
	closed     bool
	closers    []func() error
}

func openHistoryKeyClusteredStream(ctx context.Context, dir string, source stateDomainChangeBinaryCompactionSource) (*historyKeyClusteredStream, error) {
	// Sequential compaction reads every V7 page once via readPageRawInto and
	// never consults or populates the private page LRU (cacheLimit = 0).
	segReader, segHeader, _, err := openStateDomainChangeBinarySegmentReaderWithCacheLimitContext(ctx, dir, source.history, 0)
	if err != nil {
		return nil, err
	}
	if segHeader != source.segmentHeader || segHeader.version != stateDomainChangeBinaryVersionV7 {
		_ = segReader.Close()
		return nil, fmt.Errorf("snapshots: compaction source %q is not key-clustered V7", source.history.Path)
	}
	kc := unwrapHistoryKeyClusteredSegmentReader(segReader)
	if kc == nil {
		_ = segReader.Close()
		return nil, errors.New("snapshots: V7 compaction source missing key-clustered reader")
	}
	accReader, accHeader, accSize, err := openStateDomainChangeBinaryAccessorReaderContext(ctx, dir, source.accessor)
	if err != nil {
		_ = segReader.Close()
		return nil, err
	}
	if !isHistoryKeyClusteredAccessor(accHeader.version) ||
		accHeader.fromTxNum != segHeader.fromTxNum ||
		accHeader.toTxNum != segHeader.toTxNum ||
		accHeader.count != segHeader.count {
		_ = accReader.Close()
		_ = segReader.Close()
		return nil, fmt.Errorf("snapshots: V7 compaction source %q accessor mismatch", source.accessor.Path)
	}
	v13Header, err := decodeStateDomainChangeBinaryAccessorV13Header(contextReaderAt{ctx: ctx, r: accReader}, accSize)
	if err != nil {
		_ = accReader.Close()
		_ = segReader.Close()
		return nil, err
	}
	if v13Header.dictionaryDigest != kc.dictDigest || v13Header.keyCount != kc.keyCount {
		_ = accReader.Close()
		_ = segReader.Close()
		return nil, errors.New("snapshots: V7/V13 compaction source dictionary commitment mismatch")
	}
	accBlocks, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectory(contextReaderAt{ctx: ctx, r: accReader}, v13Header)
	if err != nil {
		_ = accReader.Close()
		_ = segReader.Close()
		return nil, err
	}
	return &historyKeyClusteredStream{
		ctx:       ctx,
		kc:        kc,
		accReader: contextReaderAt{ctx: ctx, r: accReader},
		accSize:   accSize,
		v13Header: v13Header,
		accBlocks: accBlocks,
		accBlkIdx: -1,
		blockKeys: uint64(v13Header.effectiveBlockKeys()),
		closers:   []func() error{accReader.Close, segReader.Close},
	}, nil
}

func (s *historyKeyClusteredStream) clearBuffers() {
	if s == nil {
		return
	}
	clear(s.pageBuf)
	s.pageBuf = nil
	s.pagePos = 0
	s.pageRaw = nil
	s.accBlkIdx = -1
	s.accBlkRecs = nil
	s.lastKeyID = 0
	s.lastKey = nil
	s.haveLastID = false
	s.v13Scratch.reset()
}

func (s *historyKeyClusteredStream) fail(err error) error {
	if s != nil {
		if s.err == nil {
			s.err = err
		}
		s.clearBuffers()
		return s.err
	}
	return err
}

func (s *historyKeyClusteredStream) Close() error {
	if s == nil || s.closed {
		return nil
	}
	s.closed = true
	s.clearBuffers()
	var err error
	for _, fn := range s.closers {
		err = errors.Join(err, fn())
	}
	return err
}

// keyByID returns a key borrowed from the stream's keyArena until the next
// dictionary block decode or stream reset.
func (s *historyKeyClusteredStream) keyByID(keyID uint32) ([]byte, error) {
	if uint64(keyID) >= s.v13Header.keyCount {
		return nil, errors.New("snapshots: V7 stream keyID outside V13 dictionary")
	}
	if s.haveLastID && keyID == s.lastKeyID {
		return s.lastKey, nil
	}
	bi := int(uint64(keyID) / s.blockKeys)
	if bi < 0 || bi >= len(s.accBlocks) {
		return nil, errors.New("snapshots: V7 stream keyID outside V13 blocks")
	}
	if bi != s.accBlkIdx {
		s.accBlkIdx = -1
		s.accBlkRecs = nil
		s.haveLastID = false
		s.lastKey = nil
		recs, err := stateDomainChangeBinaryAccessorV6ReadBlockInto(s.accReader, s.accSize, s.v13Header, s.accBlocks[bi], uint32(uint64(bi)*s.blockKeys), &s.v13Scratch)
		if err != nil {
			s.v13Scratch.reset()
			return nil, err
		}
		s.accBlkIdx = bi
		s.accBlkRecs = recs
	}
	within := int(uint64(keyID) % s.blockKeys)
	if within >= len(s.accBlkRecs) {
		return nil, errors.New("snapshots: V7 stream keyID outside V13 block")
	}
	s.lastKeyID = keyID
	s.lastKey = s.accBlkRecs[within].key
	s.haveLastID = true
	return s.lastKey, nil
}

// Next returns the next record in (key, txNum, txSubSeq) order.
// Returned rec.key and rec.prev borrow stream-owned scratch buffers and remain
// valid ONLY until the next Next() or Close() call on this stream.
func (s *historyKeyClusteredStream) Next() (historyKeyClusteredStreamRecord, bool, error) {
	if s == nil || s.closed {
		return historyKeyClusteredStreamRecord{}, false, os.ErrClosed
	}
	if s.err != nil {
		return historyKeyClusteredStreamRecord{}, false, s.err
	}
	for {
		if s.pagePos < len(s.pageBuf) {
			pr := s.pageBuf[s.pagePos]
			k, err := s.keyByID(pr.keyID)
			if err != nil {
				return historyKeyClusteredStreamRecord{}, false, s.fail(err)
			}
			s.pagePos++
			return historyKeyClusteredStreamRecord{
				key:        k,
				txNum:      pr.txNum,
				txSubSeq:   pr.txSubSeq,
				prevExists: pr.prevExists,
				prev:       pr.prev,
			}, true, nil
		}
		// Clear previously populated page records before resetting so hidden
		// capacity never pins references to oversized pages.
		clear(s.pageBuf)
		s.pageBuf = s.pageBuf[:0]
		s.pagePos = 0

		if s.pageIdx >= len(s.kc.pages) {
			s.clearBuffers()
			return historyKeyClusteredStreamRecord{}, false, nil
		}
		if err := contextError(s.ctx); err != nil {
			return historyKeyClusteredStreamRecord{}, false, s.fail(err)
		}
		entry := s.kc.pages[s.pageIdx]
		if uint64(entry.lastKeyID) >= s.v13Header.keyCount || int(uint64(entry.lastKeyID)/s.blockKeys) >= len(s.accBlocks) {
			return historyKeyClusteredStreamRecord{}, false, s.fail(errors.New("snapshots: V7 stream page keyID outside V13 blocks"))
		}
		if cap(s.pageRaw) > v7StreamMaxRetainedScratch {
			s.pageRaw = nil
		}
		raw, err := s.kc.readPageRawInto(s.ctx, s.pageIdx, s.pageRaw)
		if err != nil {
			return historyKeyClusteredStreamRecord{}, false, s.fail(err)
		}
		s.pageRaw = raw
		s.pageIdx++
		if err := iterateClusteredPageRecords(raw, entry, func(keyID uint32, txNum uint64, txSubSeq uint32, prevExists bool, prev []byte) error {
			if uint64(keyID) >= s.v13Header.keyCount {
				return errors.New("snapshots: V7 stream record keyID outside V13 dictionary")
			}
			var prevSlice []byte
			if len(prev) > 0 {
				prevSlice = prev
			}
			s.pageBuf = append(s.pageBuf, historyKeyClusteredPageRecord{
				keyID:      keyID,
				txNum:      txNum,
				txSubSeq:   txSubSeq,
				prevExists: prevExists,
				prev:       prevSlice,
			})
			return nil
		}); err != nil {
			return historyKeyClusteredStreamRecord{}, false, s.fail(err)
		}
	}
}
