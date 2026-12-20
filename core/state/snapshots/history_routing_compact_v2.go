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
	"math/bits"
	"os"
	"path/filepath"
	"sort"
	"sync/atomic"
)

const (
	compactRoutingHeaderBytes      = 64
	compactRoutingFormatVersion    = uint32(2)
	compactRoutingSourceEntryBytes = 40 // pairID(32) + toTxNum(8)
	compactRoutingRootEntryBytes   = 40 // firstKeyHash(8) + dirPageSHA256(32)
	compactRoutingDirPageBytes     = 4096
	compactRoutingDirEntryBytes    = 56 // firstKeyHash(8) + dataRelOff(8) + compLen(4) + rawLen(4) + pageSHA256(32)
	compactRoutingDirEntries       = compactRoutingDirPageBytes / compactRoutingDirEntryBytes // 73 exact (4088B + 8B zero pad)
	compactRoutingPageRecords      = 1024
	compactRoutingPageStoredRaw    = uint32(1 << 31)
	compactRoutingPageMaxRawBytes  = 128 << 10
	compactRoutingMaxSources       = 64 * hashedRoutingBucketSources // 2048
	compactRoutingMaxRows          = uint64(1 << 30)
	compactRoutingMaxMetadataBytes = 16 << 20
	compactRoutingMaxFileBytes     = uint64(8 << 30)

	accountRoutingKeyDomainSepV3 = "go-tron/account-history-routing/key/v3\x00"
)

var (
	storageRoutingMagicV2 = [8]byte{'G', 'T', 'S', 'T', 'R', 'T', '0', '2'}
	auxKVRoutingMagicV2   = [8]byte{'G', 'T', 'A', 'U', 'X', 'R', '0', '2'}
	accountRoutingMagicV3 = [8]byte{'G', 'T', 'A', 'C', 'R', 'T', '0', '3'}

	accountRoutingKeyDomainSepV3Bytes = []byte(accountRoutingKeyDomainSepV3)
	compactRoutingV2Enabled           atomic.Bool
)

type compactRoutingV2CtxKey struct{}

func withCompactRoutingV2(ctx context.Context, enabled bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, compactRoutingV2CtxKey{}, enabled)
}

func compactRoutingV2EnabledForContext(ctx context.Context) bool {
	if ctx != nil {
		if v, ok := ctx.Value(compactRoutingV2CtxKey{}).(bool); ok {
			return v
		}
	}
	return CompactRoutingV2Enabled()
}

// SetCompactRoutingV2Enabled toggles whether newly built storage, auxiliary-KV,
// and account history routing shards use the compact V2/V3 columnar Zstd format
// (GTSTRT02 / GTAUXR02 / GTACRT03). Readers always support both legacy and
// compact formats unconditionally regardless of this setting.
func SetCompactRoutingV2Enabled(enabled bool) {
	compactRoutingV2Enabled.Store(enabled)
}

// CompactRoutingV2Enabled reports whether new routing shards emit compact V2/V3.
func CompactRoutingV2Enabled() bool {
	return compactRoutingV2Enabled.Load()
}

func hashedRoutingKeyHash64(h [hashedRoutingKeyHashBytes]byte) uint64 {
	return binary.BigEndian.Uint64(h[:8])
}

func accountRoutingKeyHashV3(key []byte) uint64 {
	h := sha256.New()
	_, _ = h.Write(accountRoutingKeyDomainSepV3Bytes)
	_, _ = h.Write(key)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return binary.BigEndian.Uint64(sum[:8])
}

func compactRoutingMaskBytes(sources uint32) int {
	buckets := (uint64(sources) + hashedRoutingBucketSources - 1) / hashedRoutingBucketSources
	if buckets == 0 {
		return 1
	}
	return int((buckets + 7) / 8)
}

func compactRoutingSrcIdxBytes(sources uint32) int {
	if sources <= 256 {
		return 1
	}
	return 2
}

type compactRoutingHeader struct {
	magic       [8]byte
	sources     uint32
	rows        uint64
	pages       uint64
	directories uint64
	from        uint64
	to          uint64
	dataBytes   uint64
}

func (h compactRoutingHeader) metadataBytes() uint64 {
	return compactRoutingHeaderBytes + uint64(h.sources)*compactRoutingSourceEntryBytes + h.directories*compactRoutingRootEntryBytes
}

func (h compactRoutingHeader) dirOffset() uint64 {
	return h.metadataBytes()
}

func (h compactRoutingHeader) dataOffset() uint64 {
	return h.metadataBytes() + h.directories*compactRoutingDirPageBytes
}

func (h compactRoutingHeader) fileBytes() uint64 {
	return h.dataOffset() + h.dataBytes
}

type compactRoutingMetadata struct {
	header      compactRoutingHeader
	raw         []byte
	sources     [][32]byte
	sourceToTx  []uint64
	sourceIndex map[[32]byte]uint16
}

func (m *compactRoutingMetadata) rootEntry(i uint64) []byte {
	off := compactRoutingHeaderBytes + uint64(m.header.sources)*compactRoutingSourceEntryBytes + i*compactRoutingRootEntryBytes
	return m.raw[off : off+compactRoutingRootEntryBytes]
}

func (m *compactRoutingMetadata) rootFirstHash(i uint64) uint64 {
	return binary.BigEndian.Uint64(m.rootEntry(i)[:8])
}

func decodeCompactRoutingHeader(raw []byte, wantMagic [8]byte, ref SegmentRef, corruptErr error) (compactRoutingHeader, error) {
	if len(raw) != compactRoutingHeaderBytes ||
		!bytes.Equal(raw[:8], wantMagic[:]) ||
		binary.BigEndian.Uint32(raw[8:12]) != compactRoutingFormatVersion {
		return compactRoutingHeader{}, corruptErr
	}
	h := compactRoutingHeader{
		magic:       wantMagic,
		sources:     binary.BigEndian.Uint32(raw[12:16]),
		rows:        binary.BigEndian.Uint64(raw[16:24]),
		pages:       binary.BigEndian.Uint64(raw[24:32]),
		directories: binary.BigEndian.Uint64(raw[32:40]),
		from:        binary.BigEndian.Uint64(raw[40:48]),
		to:          binary.BigEndian.Uint64(raw[48:56]),
		dataBytes:   binary.BigEndian.Uint64(raw[56:64]),
	}
	if h.sources == 0 || h.sources > compactRoutingMaxSources || h.rows > compactRoutingMaxRows ||
		h.pages != ceilDiv(h.rows, compactRoutingPageRecords) ||
		h.directories != ceilDiv(h.pages, compactRoutingDirEntries) ||
		(h.pages == 0 && h.dataBytes != 0) ||
		(h.pages > 0 && h.dataBytes == 0) ||
		h.rows != ref.Rows || h.from != ref.FromTxNum || h.to != ref.ToTxNum || h.to < h.from {
		return compactRoutingHeader{}, corruptErr
	}
	metaBytes := h.metadataBytes()
	if metaBytes > compactRoutingMaxMetadataBytes {
		return compactRoutingHeader{}, corruptErr
	}
	dirBytes, ov1 := checkedMul(h.directories, compactRoutingDirPageBytes)
	dataStart, ov2 := checkedAdd(metaBytes, dirBytes)
	totalSize, ov3 := checkedAdd(dataStart, h.dataBytes)
	if ov1 || ov2 || ov3 || totalSize > compactRoutingMaxFileBytes || totalSize != ref.Size {
		return compactRoutingHeader{}, corruptErr
	}
	return h, nil
}

func decodeCompactRoutingMetadata(raw []byte, h compactRoutingHeader, corruptErr error) (*compactRoutingMetadata, error) {
	if uint64(len(raw)) != h.metadataBytes() {
		return nil, corruptErr
	}
	m := &compactRoutingMetadata{
		header:      h,
		raw:         raw,
		sources:     make([][32]byte, h.sources),
		sourceToTx:  make([]uint64, h.sources),
		sourceIndex: make(map[[32]byte]uint16, h.sources),
	}
	for i := uint32(0); i < h.sources; i++ {
		off := compactRoutingHeaderBytes + uint64(i)*compactRoutingSourceEntryBytes
		var id [32]byte
		copy(id[:], raw[off:off+32])
		toTx := binary.BigEndian.Uint64(raw[off+32 : off+40])
		if toTx > h.to {
			return nil, corruptErr
		}
		if _, dup := m.sourceIndex[id]; dup {
			return nil, corruptErr
		}
		m.sources[i] = id
		m.sourceToTx[i] = toTx
		m.sourceIndex[id] = uint16(i)
	}
	var prevHash uint64
	for i := uint64(0); i < h.directories; i++ {
		firstHash := m.rootFirstHash(i)
		if i > 0 && firstHash <= prevHash {
			return nil, corruptErr
		}
		prevHash = firstHash
	}
	return m, nil
}

type compactRoutingDirEntry struct {
	firstKeyHash uint64
	dataRelOff   uint64
	compLen      uint32
	rawLen       uint32
	storedRaw    bool
	pageSHA256   [32]byte
}

func parseCompactRoutingDirEntry(dirPage []byte, slot int) compactRoutingDirEntry {
	off := slot * compactRoutingDirEntryBytes
	rawLenField := binary.BigEndian.Uint32(dirPage[off+20 : off+24])
	var sum [32]byte
	copy(sum[:], dirPage[off+24:off+56])
	return compactRoutingDirEntry{
		firstKeyHash: binary.BigEndian.Uint64(dirPage[off : off+8]),
		dataRelOff:   binary.BigEndian.Uint64(dirPage[off+8 : off+16]),
		compLen:      binary.BigEndian.Uint32(dirPage[off+16 : off+20]),
		rawLen:       rawLenField &^ compactRoutingPageStoredRaw,
		storedRaw:    rawLenField&compactRoutingPageStoredRaw != 0,
		pageSHA256:   sum,
	}
}

func validateCompactRoutingDirectoryPage(meta *compactRoutingMetadata, index uint64, page []byte, corruptErr error) error {
	h := meta.header
	if index >= h.directories || len(page) != compactRoutingDirPageBytes {
		return corruptErr
	}
	expected := meta.rootEntry(index)
	sum := sha256.Sum256(page)
	if !bytes.Equal(sum[:], expected[8:40]) || !bytes.Equal(page[:8], expected[:8]) {
		return corruptErr
	}
	n := int(min(uint64(compactRoutingDirEntries), h.pages-index*compactRoutingDirEntries))
	if n <= 0 {
		return corruptErr
	}
	var prevHash uint64
	var expectedNextOff uint64
	for i := 0; i < n; i++ {
		e := parseCompactRoutingDirEntry(page, i)
		if i > 0 && e.firstKeyHash <= prevHash {
			return corruptErr
		}
		if e.compLen == 0 || e.rawLen == 0 || e.rawLen > compactRoutingPageMaxRawBytes {
			return corruptErr
		}
		if e.storedRaw && e.compLen != e.rawLen {
			return corruptErr
		}
		endOff, ov := checkedAdd(e.dataRelOff, uint64(e.compLen))
		if ov || endOff > h.dataBytes {
			return corruptErr
		}
		if i == 0 && index == 0 && e.dataRelOff != 0 {
			return corruptErr
		}
		if i > 0 && e.dataRelOff != expectedNextOff {
			return corruptErr
		}
		if index+1 == h.directories && i == n-1 && endOff != h.dataBytes {
			return corruptErr
		}
		prevHash = e.firstKeyHash
		expectedNextOff = endOff
	}
	if !allZeroRoutingBytes(page[n*compactRoutingDirEntryBytes:]) {
		return corruptErr
	}
	if index+1 < h.directories && prevHash >= meta.rootFirstHash(index+1) {
		return corruptErr
	}
	return nil
}

func decodeAndValidateCompactRoutingDataPage(
	meta *compactRoutingMetadata,
	dirPage []byte,
	pageIndex uint64,
	stored []byte,
	corruptErr error,
) ([]byte, error) {
	h := meta.header
	if pageIndex >= h.pages || len(dirPage) != compactRoutingDirPageBytes {
		return nil, corruptErr
	}
	slot := int(pageIndex % compactRoutingDirEntries)
	entry := parseCompactRoutingDirEntry(dirPage, slot)
	if uint64(len(stored)) != uint64(entry.compLen) {
		return nil, corruptErr
	}
	sum := sha256.Sum256(stored)
	if sum != entry.pageSHA256 {
		return nil, corruptErr
	}
	var raw []byte
	if entry.storedRaw {
		raw = stored
	} else {
		_, dec, err := cbCodec()
		if err != nil {
			return nil, err
		}
		raw, err = dec.DecodeAll(stored, make([]byte, 0, int(entry.rawLen)))
		if err != nil || uint32(len(raw)) != entry.rawLen {
			return nil, corruptErr
		}
	}
	n := int(min(uint64(compactRoutingPageRecords), h.rows-pageIndex*compactRoutingPageRecords))
	var hasNext bool
	var nextFirstHash uint64
	if pageIndex+1 < h.pages {
		hasNext = true
		if (pageIndex+1)%compactRoutingDirEntries == 0 {
			nextFirstHash = meta.rootFirstHash((pageIndex + 1) / compactRoutingDirEntries)
		} else {
			nextFirstHash = parseCompactRoutingDirEntry(dirPage, slot+1).firstKeyHash
		}
	}
	if err := validateCompactRoutingRawPage(meta, raw, n, entry.firstKeyHash, hasNext, nextFirstHash, corruptErr); err != nil {
		return nil, err
	}
	return raw, nil
}

// Uncompressed columnar page layout:
//   [0:2]                      col2Offset (uint16 BE, byte offset where Col 2 starts)
//   [2:10]                     firstKeyHash (uint64 BE)
//   [10:col2Offset]            (n-1) uvarints: delta_i = hash[i] - hash[i-1] - 1
//   [col2Offset:col3Offset]    n * srcIdxBytes (1B if sources<=256, else 2B BE)
//   [col3Offset:col4Offset]    ceil(n/8) bytes: singleBucket bitmap (bit i == 1 => mask == 1<<(maxSrcIdx[i]/32))
//   [col4Offset:len(raw)]      excCount * maskBytes (LE uint64 truncated to maskBytes) for rows with bit i == 0
func validateCompactRoutingRawPage(
	meta *compactRoutingMetadata,
	raw []byte,
	n int,
	wantFirstHash uint64,
	hasNext bool,
	nextFirstHash uint64,
	corruptErr error,
) error {
	if n <= 0 || n > compactRoutingPageRecords || len(raw) < 10 {
		return corruptErr
	}
	col2Off := int(binary.BigEndian.Uint16(raw[0:2]))
	if col2Off < 10 || col2Off > len(raw) {
		return corruptErr
	}
	curHash := binary.BigEndian.Uint64(raw[2:10])
	if curHash != wantFirstHash {
		return corruptErr
	}
	pos := 10
	for i := 1; i < n; i++ {
		delta, readN := binary.Uvarint(raw[pos:col2Off])
		if readN <= 0 {
			return corruptErr
		}
		pos += readN
		if delta == math.MaxUint64 || math.MaxUint64-curHash < delta+1 {
			return corruptErr
		}
		curHash += delta + 1
	}
	if pos != col2Off {
		return corruptErr
	}
	if hasNext && curHash >= nextFirstHash {
		return corruptErr
	}

	h := meta.header
	srcIdxBytes := compactRoutingSrcIdxBytes(h.sources)
	bitmapBytes := (n + 7) / 8
	col3Off := col2Off + n*srcIdxBytes
	col4Off := col3Off + bitmapBytes
	if col4Off > len(raw) {
		return corruptErr
	}

	// Trailing unused bits in the final bitmap byte must be zero.
	if rem := n % 8; rem != 0 {
		if raw[col4Off-1]&(^byte((1<<rem)-1)) != 0 {
			return corruptErr
		}
	}

	validMask := hashedRoutingValidBucketMask(h.sources)
	maskBytes := compactRoutingMaskBytes(h.sources)
	excPos := col4Off
	for i := 0; i < n; i++ {
		var srcIdx uint16
		if srcIdxBytes == 1 {
			srcIdx = uint16(raw[col2Off+i])
		} else {
			srcIdx = binary.BigEndian.Uint16(raw[col2Off+i*2 : col2Off+i*2+2])
		}
		if uint32(srcIdx) >= h.sources {
			return corruptErr
		}
		single := (raw[col3Off+i/8] & (1 << uint(i%8))) != 0
		if !single {
			if excPos+maskBytes > len(raw) {
				return corruptErr
			}
			mask := decodeCompactMaskLE(raw[excPos : excPos+maskBytes])
			excPos += maskBytes
			singleBit := uint64(1) << uint(srcIdx/hashedRoutingBucketSources)
			if mask == 0 || (mask&^validMask) != 0 || mask == singleBit {
				return corruptErr
			}
		}
	}
	if excPos != len(raw) {
		return corruptErr
	}
	return nil
}

func decodeCompactMaskLE(b []byte) uint64 {
	var v uint64
	for i := len(b) - 1; i >= 0; i-- {
		v = (v << 8) | uint64(b[i])
	}
	return v
}

func encodeCompactMaskLE(dst []byte, v uint64) {
	for i := range dst {
		dst[i] = byte(v)
		v >>= 8
	}
}

func lookupInCompactRoutingRawPage(meta *compactRoutingMetadata, raw []byte, n int, target uint64) (bound uint64, mask uint64, found bool, err error) {
	if n <= 0 || len(raw) < 10 {
		return 0, 0, false, errors.New("snapshots: corrupt compact routing page")
	}
	col2Off := int(binary.BigEndian.Uint16(raw[0:2]))
	curHash := binary.BigEndian.Uint64(raw[2:10])
	if target < curHash {
		return 0, 0, false, nil
	}
	matchIdx := -1
	if target == curHash {
		matchIdx = 0
	} else {
		pos := 10
		for i := 1; i < n; i++ {
			delta, readN := binary.Uvarint(raw[pos:col2Off])
			if readN <= 0 {
				return 0, 0, false, errors.New("snapshots: corrupt compact routing delta")
			}
			pos += readN
			curHash += delta + 1
			if curHash == target {
				matchIdx = i
				break
			}
			if curHash > target {
				return 0, 0, false, nil
			}
		}
	}
	if matchIdx < 0 {
		return 0, 0, false, nil
	}
	h := meta.header
	srcIdxBytes := compactRoutingSrcIdxBytes(h.sources)
	var srcIdx uint16
	if srcIdxBytes == 1 {
		srcIdx = uint16(raw[col2Off+matchIdx])
	} else {
		srcIdx = binary.BigEndian.Uint16(raw[col2Off+matchIdx*2 : col2Off+matchIdx*2+2])
	}
	if uint32(srcIdx) >= h.sources {
		return 0, 0, false, errors.New("snapshots: compact routing source index out of bounds")
	}
	bound = meta.sourceToTx[srcIdx]

	bitmapBytes := (n + 7) / 8
	col3Off := col2Off + n*srcIdxBytes
	col4Off := col3Off + bitmapBytes
	if (raw[col3Off+matchIdx/8] & (1 << uint(matchIdx%8))) != 0 {
		mask = uint64(1) << uint(srcIdx/hashedRoutingBucketSources)
		return bound, mask, true, nil
	}
	// Count zero bits strictly before matchIdx to locate this row's exception mask in O(1).
	excIdx := 0
	fullBytes := matchIdx / 8
	for b := 0; b < fullBytes; b++ {
		excIdx += 8 - bits.OnesCount8(raw[col3Off+b])
	}
	if rem := matchIdx % 8; rem > 0 {
		lowMask := byte((1 << rem) - 1)
		excIdx += rem - bits.OnesCount8(raw[col3Off+fullBytes]&lowMask)
	}
	maskBytes := compactRoutingMaskBytes(h.sources)
	excOff := col4Off + excIdx*maskBytes
	mask = decodeCompactMaskLE(raw[excOff : excOff+maskBytes])
	return bound, mask, true, nil
}

func lookupCompactRoutingInMetaAndPagesWithDir(
	ctx context.Context,
	meta *compactRoutingMetadata,
	getDir func(context.Context, uint64) ([]byte, error),
	getPageWithDir func(context.Context, uint64, []byte) ([]byte, error),
	targetHash uint64,
	corruptErr error,
) (uint64, uint64, bool, error) {
	if err := contextError(ctx); err != nil {
		return 0, 0, false, err
	}
	h := meta.header
	if h.rows == 0 {
		return 0, 0, false, nil
	}
	pos := sort.Search(int(h.directories), func(i int) bool {
		return meta.rootFirstHash(uint64(i)) > targetHash
	})
	if pos == 0 {
		return 0, 0, false, nil
	}
	dirIndex := uint64(pos - 1)
	dir, err := getDir(ctx, dirIndex)
	if err != nil {
		return 0, 0, false, err
	}
	nDirs := int(min(uint64(compactRoutingDirEntries), h.pages-dirIndex*compactRoutingDirEntries))
	pos = sort.Search(nDirs, func(i int) bool {
		return binary.BigEndian.Uint64(dir[i*compactRoutingDirEntryBytes:i*compactRoutingDirEntryBytes+8]) > targetHash
	})
	if pos == 0 {
		return 0, 0, false, corruptErr
	}
	pageIndex := dirIndex*compactRoutingDirEntries + uint64(pos-1)
	raw, err := getPageWithDir(ctx, pageIndex, dir)
	if err != nil {
		return 0, 0, false, err
	}
	nRows := int(min(uint64(compactRoutingPageRecords), h.rows-pageIndex*compactRoutingPageRecords))
	bound, mask, found, err := lookupInCompactRoutingRawPage(meta, raw, nRows, targetHash)
	if err != nil {
		return 0, 0, false, corruptErr
	}
	return bound, mask, found, nil
}

// compactRoutingPageDecoder decodes all n rows of a validated uncompressed
// compact routing page sequentially for fast streaming iteration and merging.
type compactRoutingPageRows struct {
	hashes  []uint64
	srcIdxs []uint16
	masks   []uint64
}

func decodeCompactRoutingRawPageAll(meta *compactRoutingMetadata, raw []byte, n int, dst *compactRoutingPageRows) error {
	if n <= 0 || len(raw) < 10 {
		return errors.New("snapshots: corrupt compact routing page")
	}
	col2Off := int(binary.BigEndian.Uint16(raw[0:2]))
	if cap(dst.hashes) < n {
		dst.hashes = make([]uint64, n)
		dst.srcIdxs = make([]uint16, n)
		dst.masks = make([]uint64, n)
	} else {
		dst.hashes = dst.hashes[:n]
		dst.srcIdxs = dst.srcIdxs[:n]
		dst.masks = dst.masks[:n]
	}
	curHash := binary.BigEndian.Uint64(raw[2:10])
	dst.hashes[0] = curHash
	pos := 10
	for i := 1; i < n; i++ {
		delta, readN := binary.Uvarint(raw[pos:col2Off])
		if readN <= 0 {
			return errors.New("snapshots: corrupt compact routing delta")
		}
		pos += readN
		curHash += delta + 1
		dst.hashes[i] = curHash
	}
	h := meta.header
	srcIdxBytes := compactRoutingSrcIdxBytes(h.sources)
	bitmapBytes := (n + 7) / 8
	col3Off := col2Off + n*srcIdxBytes
	col4Off := col3Off + bitmapBytes
	maskBytes := compactRoutingMaskBytes(h.sources)
	excPos := col4Off
	for i := 0; i < n; i++ {
		var srcIdx uint16
		if srcIdxBytes == 1 {
			srcIdx = uint16(raw[col2Off+i])
		} else {
			srcIdx = binary.BigEndian.Uint16(raw[col2Off+i*2 : col2Off+i*2+2])
		}
		dst.srcIdxs[i] = srcIdx
		if (raw[col3Off+i/8] & (1 << uint(i%8))) != 0 {
			dst.masks[i] = uint64(1) << uint(srcIdx/hashedRoutingBucketSources)
		} else {
			dst.masks[i] = decodeCompactMaskLE(raw[excPos : excPos+maskBytes])
			excPos += maskBytes
		}
	}
	return nil
}

// compactRoutingBoundResolver maps a sound upper-bound (boundTx, mask) onto the
// tightest sound maxSrcIdx in [0, len(sourceToTx)-1]. Preferring a source whose
// bucket bit is already set in mask maximizes single-bucket bitmap hits (~85%).
type compactRoutingBoundResolver struct {
	sourceToTx []uint64
	order      []uint16 // source indices sorted by ascending sourceToTx, then ascending index
}

func newCompactRoutingBoundResolver(sourceToTx []uint64) *compactRoutingBoundResolver {
	order := make([]uint16, len(sourceToTx))
	for i := range sourceToTx {
		order[i] = uint16(i)
	}
	sort.Slice(order, func(i, j int) bool {
		a, b := sourceToTx[order[i]], sourceToTx[order[j]]
		if a == b {
			return order[i] < order[j]
		}
		return a < b
	})
	return &compactRoutingBoundResolver{sourceToTx: sourceToTx, order: order}
}

func (r *compactRoutingBoundResolver) resolve(boundTx, mask uint64) (uint16, error) {
	if len(r.order) == 0 {
		return 0, errors.New("snapshots: compact routing has zero sources")
	}
	pos := sort.Search(len(r.order), func(i int) bool {
		return r.sourceToTx[r.order[i]] >= boundTx
	})
	if pos >= len(r.order) {
		return 0, fmt.Errorf("snapshots: routing bound %d exceeds max source toTx %d", boundTx, r.sourceToTx[r.order[len(r.order)-1]])
	}
	// Prefer an index at the exact tightest bound whose bucket bit is in mask.
	best := r.order[pos]
	bestTx := r.sourceToTx[best]
	for i := pos; i < len(r.order) && r.sourceToTx[r.order[i]] == bestTx; i++ {
		idx := r.order[i]
		if (mask & (uint64(1) << uint(idx/hashedRoutingBucketSources))) != 0 {
			return idx, nil
		}
	}
	return best, nil
}

type compactRoutingPageWriter struct {
	corruptErr   error
	sources      uint32
	validMask    uint64
	srcIdxBytes  int
	maskBytes    int
	data         *bufio.Writer
	directories  *bufio.Writer
	dataRelOff   uint64
	rows         uint64
	pages        uint64
	dirPages     uint64
	dirBuf       [compactRoutingDirPageBytes]byte
	dirEntries   int
	roots        []byte
	hashes       []uint64
	srcIdxs      []uint16
	masks        []uint64
	prevHash     uint64
	havePrevious bool
	rawScratch   []byte
	compScratch  []byte
}

func newCompactRoutingPageWriter(sources uint32, data, directories *bufio.Writer, corruptErr error) *compactRoutingPageWriter {
	return &compactRoutingPageWriter{
		corruptErr:  corruptErr,
		sources:     sources,
		validMask:   hashedRoutingValidBucketMask(sources),
		srcIdxBytes: compactRoutingSrcIdxBytes(sources),
		maskBytes:   compactRoutingMaskBytes(sources),
		data:        data,
		directories: directories,
		hashes:      make([]uint64, 0, compactRoutingPageRecords),
		srcIdxs:     make([]uint16, 0, compactRoutingPageRecords),
		masks:       make([]uint64, 0, compactRoutingPageRecords),
	}
}

func (w *compactRoutingPageWriter) put(keyHash uint64, maxSrcIdx uint16, mask uint64) error {
	if w.rows >= compactRoutingMaxRows || uint32(maxSrcIdx) >= w.sources || mask == 0 || (mask&^w.validMask) != 0 {
		return w.corruptErr
	}
	if w.havePrevious && keyHash <= w.prevHash {
		return w.corruptErr
	}
	w.hashes = append(w.hashes, keyHash)
	w.srcIdxs = append(w.srcIdxs, maxSrcIdx)
	w.masks = append(w.masks, mask)
	w.prevHash = keyHash
	w.havePrevious = true
	w.rows++
	if len(w.hashes) == compactRoutingPageRecords {
		return w.flushPage()
	}
	return nil
}

func (w *compactRoutingPageWriter) flushPage() error {
	n := len(w.hashes)
	if n == 0 {
		return nil
	}
	raw := w.rawScratch[:0]
	raw = append(raw, 0, 0) // placeholder for col2Offset
	raw = binary.BigEndian.AppendUint64(raw, w.hashes[0])
	for i := 1; i < n; i++ {
		raw = binary.AppendUvarint(raw, w.hashes[i]-w.hashes[i-1]-1)
	}
	col2Off := len(raw)
	if col2Off > math.MaxUint16 {
		return w.corruptErr
	}
	binary.BigEndian.PutUint16(raw[0:2], uint16(col2Off))

	// Col 2: maxSrcIdx.
	if w.srcIdxBytes == 1 {
		for _, idx := range w.srcIdxs {
			raw = append(raw, byte(idx))
		}
	} else {
		for _, idx := range w.srcIdxs {
			raw = binary.BigEndian.AppendUint16(raw, idx)
		}
	}

	// Col 3: singleBucket bitmap.
	bitmapBytes := (n + 7) / 8
	col3Off := len(raw)
	for i := 0; i < bitmapBytes; i++ {
		raw = append(raw, 0)
	}
	var maskScratch [8]byte
	for i := 0; i < n; i++ {
		singleBit := uint64(1) << uint(w.srcIdxs[i]/hashedRoutingBucketSources)
		if w.masks[i] == singleBit {
			raw[col3Off+i/8] |= 1 << uint(i%8)
		} else {
			encodeCompactMaskLE(maskScratch[:w.maskBytes], w.masks[i])
			raw = append(raw, maskScratch[:w.maskBytes]...)
		}
	}
	w.rawScratch = raw
	if len(raw) > compactRoutingPageMaxRawBytes {
		return w.corruptErr
	}

	enc, _, err := cbBetterCodec()
	if err != nil {
		return err
	}
	comp := enc.EncodeAll(raw, w.compScratch[:0])
	w.compScratch = comp

	stored := comp
	rawLenField := uint32(len(raw))
	if len(comp) >= len(raw) {
		stored = raw
		rawLenField |= compactRoutingPageStoredRaw
	}
	if _, err := w.data.Write(stored); err != nil {
		return err
	}
	sum := sha256.Sum256(stored)
	off := w.dirEntries * compactRoutingDirEntryBytes
	binary.BigEndian.PutUint64(w.dirBuf[off:off+8], w.hashes[0])
	binary.BigEndian.PutUint64(w.dirBuf[off+8:off+16], w.dataRelOff)
	binary.BigEndian.PutUint32(w.dirBuf[off+16:off+20], uint32(len(stored)))
	binary.BigEndian.PutUint32(w.dirBuf[off+20:off+24], rawLenField)
	copy(w.dirBuf[off+24:off+56], sum[:])
	w.dataRelOff += uint64(len(stored))
	w.dirEntries++
	w.pages++
	w.hashes = w.hashes[:0]
	w.srcIdxs = w.srcIdxs[:0]
	w.masks = w.masks[:0]
	if w.dirEntries == compactRoutingDirEntries {
		return w.flushDirectory()
	}
	return nil
}

func (w *compactRoutingPageWriter) flushDirectory() error {
	if _, err := w.directories.Write(w.dirBuf[:]); err != nil {
		return err
	}
	sum := sha256.Sum256(w.dirBuf[:])
	w.roots = append(w.roots, w.dirBuf[:8]...)
	w.roots = append(w.roots, sum[:]...)
	w.dirEntries = 0
	w.dirPages++
	clear(w.dirBuf[:])
	return nil
}

func (w *compactRoutingPageWriter) finish() error {
	if len(w.hashes) > 0 {
		if err := w.flushPage(); err != nil {
			return err
		}
	}
	if w.dirEntries > 0 {
		if err := w.flushDirectory(); err != nil {
			return err
		}
	}
	if err := w.data.Flush(); err != nil {
		return err
	}
	return w.directories.Flush()
}

// finalizeCompactRoutingFile assembles metadata + directories + data into a
// content-addressed immutable routing shard and installs it under dir.
func finalizeCompactRoutingFile(
	ctx context.Context,
	dir string,
	kind SegmentKind,
	fileStem string,
	magic [8]byte,
	ids [][32]byte,
	sourceToTx []uint64,
	from, to uint64,
	w *compactRoutingPageWriter,
	directory, data *os.File,
	corruptErr error,
) (SegmentRef, error) {
	if len(ids) == 0 || len(ids) != len(sourceToTx) {
		return SegmentRef{}, corruptErr
	}
	h := compactRoutingHeader{
		magic:       magic,
		sources:     uint32(len(ids)),
		rows:        w.rows,
		pages:       w.pages,
		directories: w.dirPages,
		from:        from,
		to:          to,
		dataBytes:   w.dataRelOff,
	}
	if h.metadataBytes() > compactRoutingMaxMetadataBytes || h.fileBytes() > compactRoutingMaxFileBytes {
		return SegmentRef{}, fmt.Errorf("snapshots: compact routing %s exceeds size limits (meta=%d file=%d)", fileStem, h.metadataBytes(), h.fileBytes())
	}
	metadata := make([]byte, compactRoutingHeaderBytes, h.metadataBytes())
	copy(metadata[:8], magic[:])
	binary.BigEndian.PutUint32(metadata[8:12], compactRoutingFormatVersion)
	binary.BigEndian.PutUint32(metadata[12:16], h.sources)
	binary.BigEndian.PutUint64(metadata[16:24], h.rows)
	binary.BigEndian.PutUint64(metadata[24:32], h.pages)
	binary.BigEndian.PutUint64(metadata[32:40], h.directories)
	binary.BigEndian.PutUint64(metadata[40:48], h.from)
	binary.BigEndian.PutUint64(metadata[48:56], h.to)
	binary.BigEndian.PutUint64(metadata[56:64], h.dataBytes)
	for i, id := range ids {
		metadata = append(metadata, id[:]...)
		metadata = binary.BigEndian.AppendUint64(metadata, sourceToTx[i])
	}
	metadata = append(metadata, w.roots...)
	root := sha256.Sum256(metadata)
	ref := SegmentRef{
		Dataset:    SegmentDatasetStateDomainChange,
		Kind:       kind,
		Rows:       h.rows,
		FromTxNum:  from,
		ToTxNum:    to,
		Size:       h.fileBytes(),
		LookupRoot: fmt.Sprintf("sha256:%x", root),
	}
	if _, err := decodeCompactRoutingHeader(metadata[:compactRoutingHeaderBytes], magic, ref, corruptErr); err != nil {
		return SegmentRef{}, err
	}
	if _, err := decodeCompactRoutingMetadata(metadata, h, corruptErr); err != nil {
		return SegmentRef{}, err
	}

	output, err := os.CreateTemp(filepath.Join(dir, "history"), "."+fileStem+"-compact-output-*.tmp")
	if err != nil {
		return SegmentRef{}, err
	}
	name := output.Name()
	defer func() { _ = output.Close(); _ = os.Remove(name) }()

	fileHash := sha256.New()
	dst := contextWriter{ctx: ctx, w: io.MultiWriter(output, fileHash)}
	if _, err := dst.Write(metadata); err != nil {
		return SegmentRef{}, err
	}
	for _, input := range []*os.File{directory, data} {
		if _, err := input.Seek(0, io.SeekStart); err != nil {
			return SegmentRef{}, err
		}
		if _, err := copyHistoryRoutingPooled(dst, contextReader{ctx: ctx, r: input}); err != nil {
			return SegmentRef{}, err
		}
	}
	if err := output.Sync(); err != nil {
		return SegmentRef{}, err
	}
	if err := output.Close(); err != nil {
		return SegmentRef{}, err
	}
	if err := contextError(ctx); err != nil {
		return SegmentRef{}, err
	}
	sum := fileHash.Sum(nil)
	ref.Checksum = fmt.Sprintf("sha256:%x", sum)
	ref.Path = fmt.Sprintf("history/%s-%d-%d-%x.route", fileStem, from, to, sum)
	ownerScope := pendingOutputScopeFromContext(ctx)
	if outcome, err := installImmutableSnapshotFile(dir, ref.Path, name, ref.Size, ref.Checksum, ownerScope); err != nil {
		if ownerScope == nil && outcome.Created {
			queueOrReclaimUnreferencedBuiltOutcome(ctx, dir, nil, ref, outcome)
		}
		return SegmentRef{}, err
	}
	return ref, nil
}

// compactRoutingCollapsingWriter wraps compactRoutingPageWriter to automatically
// merge identical 64-bit keyHash collisions via max(bound) and OR(mask) before
// emitting strictly increasing hashes to the underlying page writer.
type compactRoutingCollapsingWriter struct {
	pw       *compactRoutingPageWriter
	resolver *compactRoutingBoundResolver
	have     bool
	curHash  uint64
	curBound uint64
	curMask  uint64
}

func (c *compactRoutingCollapsingWriter) put(keyHash, bound, mask uint64) error {
	if c.have {
		if keyHash < c.curHash {
			return c.pw.corruptErr
		}
		if keyHash == c.curHash {
			if bound > c.curBound {
				c.curBound = bound
			}
			c.curMask |= mask
			return nil
		}
		if err := c.flushPending(); err != nil {
			return err
		}
	}
	c.have = true
	c.curHash = keyHash
	c.curBound = bound
	c.curMask = mask
	return nil
}

func (c *compactRoutingCollapsingWriter) flushPending() error {
	if !c.have {
		return nil
	}
	srcIdx, err := c.resolver.resolve(c.curBound, c.curMask)
	if err != nil {
		return err
	}
	c.have = false
	return c.pw.put(c.curHash, srcIdx, c.curMask)
}

func (c *compactRoutingCollapsingWriter) finish() error {
	if err := c.flushPending(); err != nil {
		return err
	}
	return c.pw.finish()
}

const compactRoutingETLRecordBytes = 8 + 8 + 8 // keyHash64(8) + bound(8) + mask(8)

type compactRoutingRowIterator interface {
	nextCompact(ctx context.Context) (keyHash, bound, mask uint64, ok bool, err error)
}

// compactRoutingHashMerge merges an externally sorted ETL stream of 24-byte
// (keyHash64, bound, mask) records with an optional sorted compactRoutingRowIterator
// and emits merged rows in non-decreasing keyHash64 order.
type compactRoutingHashMerge struct {
	ctx              context.Context
	corruptErr       error
	old              compactRoutingRowIterator
	oldHash          uint64
	oldBound         uint64
	oldMask          uint64
	oldOK, oldLoaded bool
	pendingHash      uint64
	pendingBound     uint64
	pendingMask      uint64
	havePending      bool
	emit             func(keyHash, bound, mask uint64) error
}

func (m *compactRoutingHashMerge) advance() error {
	m.oldLoaded = true
	if m.old == nil {
		m.oldOK = false
		return nil
	}
	var err error
	m.oldHash, m.oldBound, m.oldMask, m.oldOK, err = m.old.nextCompact(m.ctx)
	return err
}

func (m *compactRoutingHashMerge) flush() error {
	if !m.havePending {
		return nil
	}
	if !m.oldLoaded {
		if err := m.advance(); err != nil {
			return err
		}
	}
	for m.oldOK && m.oldHash < m.pendingHash {
		if err := m.emit(m.oldHash, m.oldBound, m.oldMask); err != nil {
			return err
		}
		if err := m.advance(); err != nil {
			return err
		}
	}
	bound := m.pendingBound
	mask := m.pendingMask
	if m.oldOK && m.oldHash == m.pendingHash {
		if m.oldBound > bound {
			bound = m.oldBound
		}
		mask |= m.oldMask
		if err := m.advance(); err != nil {
			return err
		}
	}
	if err := m.emit(m.pendingHash, bound, mask); err != nil {
		return err
	}
	m.havePending = false
	return nil
}

func (m *compactRoutingHashMerge) Put(key, value []byte) error {
	if err := contextError(m.ctx); err != nil {
		return err
	}
	if len(key) != compactRoutingETLRecordBytes || len(value) != 0 {
		return m.corruptErr
	}
	h := binary.BigEndian.Uint64(key[0:8])
	bound := binary.BigEndian.Uint64(key[8:16])
	mask := binary.BigEndian.Uint64(key[16:24])
	if mask == 0 {
		return m.corruptErr
	}
	if m.havePending {
		if h == m.pendingHash {
			if bound > m.pendingBound {
				m.pendingBound = bound
			}
			m.pendingMask |= mask
			return nil
		}
		if h < m.pendingHash {
			return m.corruptErr
		}
		if err := m.flush(); err != nil {
			return err
		}
	}
	m.pendingHash, m.pendingBound, m.pendingMask, m.havePending = h, bound, mask, true
	return nil
}

func (m *compactRoutingHashMerge) Delete([]byte) error {
	return m.corruptErr
}

func (m *compactRoutingHashMerge) finish() error {
	if err := m.flush(); err != nil {
		return err
	}
	if !m.oldLoaded {
		if err := m.advance(); err != nil {
			return err
		}
	}
	for m.oldOK {
		if err := m.emit(m.oldHash, m.oldBound, m.oldMask); err != nil {
			return err
		}
		if err := m.advance(); err != nil {
			return err
		}
	}
	return contextError(m.ctx)
}

func hashedRoutingBuildAdmissionBudget(dictBudget uint64, policy hashedRoutingShardPolicy) uint64 {
	if policy.targetRows == 0 || policy.targetRows > math.MaxUint64/2 {
		return dictBudget
	}
	if capBudget := policy.targetRows * 2; capBudget < dictBudget {
		return capBudget
	}
	return dictBudget
}

func hashedRoutingAppendAdmissionBudget(freshBudget, existingRows uint64) uint64 {
	if existingRows >= freshBudget {
		return 1
	}
	return freshBudget - existingRows
}
