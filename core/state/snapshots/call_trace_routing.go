package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

const (
	callTraceRoutingKeyDomainSep    = "go-tron/call-trace-routing/key/v1\x00"
	callTraceRoutingVersion         = uint32(1)
	callTraceRoutingHeaderBytes     = 64
	callTraceRoutingSourceEntry     = 40 // sha256(sourcePath/checksum)(32) + toBlock(8)
	callTraceRoutingRootEntry       = 40 // firstKeyHash(8) + dirPageSHA256(32)
	callTraceRoutingDirPageBytes    = 4096
	callTraceRoutingDirEntry        = 56                                                      // firstKeyHash(8) + dataRelOff(8) + compLen(4) + rawLen(4) + pageSHA256(32)
	callTraceRoutingDirEntries      = callTraceRoutingDirPageBytes / callTraceRoutingDirEntry // 73
	callTraceRoutingPageRecords     = 1024
	callTraceRoutingMaxSources      = 2048
	callTraceRoutingBucketSpan      = 32 // 64 buckets * 32 sources = 2048 max sources per shard
	callTraceRoutingETLBufferLimit  = 64 << 20
	callTraceRoutingDedupFlushLimit = 262_144
)

var (
	callTraceRoutingMagic      = [8]byte{'G', 'T', 'C', 'T', 'R', 'T', '0', '1'}
	callTraceRoutingDomainSepB = []byte(callTraceRoutingKeyDomainSep)
)

// CallTraceRoutingEntry is one merged hash-routed summary record inside a
// GTCTRT01 (.ctr) routing shard. Collisions merge min(FirstSegIdx),
// max(LastSegIdx), OR(BucketMask), and OR(AggRoleMask) so the filter is 100%
// sound (zero false negatives).
type CallTraceRoutingEntry struct {
	KeyHash     uint64
	FirstSegIdx uint16
	LastSegIdx  uint16
	BucketMask  uint64
	AggRoleMask rawdb.CallTraceRole
}

const callTraceRoutingRecBytes = 21 // keyHash(8) + firstSeg(2) + lastSeg(2) + bucketMask(8) + aggRole(1)

func callTraceRoutingKeyHash(addr common.AccountID) uint64 {
	h := sha256.New()
	_, _ = h.Write(callTraceRoutingDomainSepB)
	_, _ = h.Write(addr[:])
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return binary.BigEndian.Uint64(sum[:8])
}

func callTraceRoutingSourceID(ref SegmentRef) [32]byte {
	h := sha256.New()
	_, _ = h.Write([]byte("go-tron/call-trace-routing/source/v1\x00"))
	_, _ = h.Write([]byte(ref.Path))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(ref.Checksum))
	var sum [32]byte
	h.Sum(sum[:0])
	return sum
}

// CallTraceRoutingRelPath builds the canonical relative path for a .ctr shard.
func CallTraceRoutingRelPath(fromBlock, toBlock uint64, lookupRootHex string) string {
	short := lookupRootHex
	if len(short) > 16 {
		short = short[:16]
	}
	return filepath.ToSlash(filepath.Join("traces", fmt.Sprintf("call-trace-routing-%010d-%010d-%s.ctr", fromBlock, toBlock, short)))
}

// BuildCallTraceRoutingShard builds an authenticated GTCTRT01 (.ctr) Merkle-page
// routing shard covering up to 2,048 sorted .cti source segments using bounded-
// memory disk-backed ETL so 300M+ mainnet addresses stay well under ~96 MiB RAM.
func BuildCallTraceRoutingShard(ctx context.Context, dir string, sources []SegmentRef) (SegmentRef, error) {
	if len(sources) == 0 || len(sources) > callTraceRoutingMaxSources {
		return SegmentRef{}, fmt.Errorf("snapshots: call-trace routing requires 1..%d sources, got %d", callTraceRoutingMaxSources, len(sources))
	}

	tracesDir := filepath.Join(dir, "traces")
	if err := os.MkdirAll(tracesDir, 0o755); err != nil {
		return SegmentRef{}, err
	}

	collector, err := etl.NewCollector(etl.Options{
		TempDir:     filepath.Join(dir, "etl"),
		BufferLimit: callTraceRoutingETLBufferLimit,
	})
	if err != nil {
		return SegmentRef{}, err
	}
	defer collector.Close()

	dedup := make(map[uint64]CallTraceRoutingEntry, 4096)
	flushDedup := func() error {
		for _, e := range dedup {
			if err := collector.PutEncoded(callTraceRoutingRecBytes, 0, func(k, _ []byte) {
				binary.BigEndian.PutUint64(k[0:8], e.KeyHash)
				binary.BigEndian.PutUint16(k[8:10], e.FirstSegIdx)
				binary.BigEndian.PutUint16(k[10:12], e.LastSegIdx)
				binary.BigEndian.PutUint64(k[12:20], e.BucketMask)
				k[20] = byte(e.AggRoleMask)
			}); err != nil {
				return err
			}
		}
		clear(dedup)
		return nil
	}

	sourceIDs := make([][32]byte, len(sources))
	sourceToBlock := make([]uint64, len(sources))

	for segIdx, ref := range sources {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return SegmentRef{}, err
			}
		}
		if segIdx > 0 && ref.FromTxNum <= sources[segIdx-1].ToTxNum {
			return SegmentRef{}, errors.New("snapshots: call-trace routing sources must be strictly ordered and non-overlapping")
		}
		sourceIDs[segIdx] = callTraceRoutingSourceID(ref)
		sourceToBlock[segIdx] = ref.ToTxNum

		seg, err := OpenCallTraceSegment(dir, ref)
		if err != nil {
			return SegmentRef{}, err
		}
		bucketBit := uint64(1) << uint(segIdx/callTraceRoutingBucketSpan)
		err = seg.ForEachKey(func(addr common.AccountID, aggRole rawdb.CallTraceRole) error {
			kh := callTraceRoutingKeyHash(addr)
			if cur, exists := dedup[kh]; exists {
				if uint16(segIdx) < cur.FirstSegIdx {
					cur.FirstSegIdx = uint16(segIdx)
				}
				if uint16(segIdx) > cur.LastSegIdx {
					cur.LastSegIdx = uint16(segIdx)
				}
				cur.BucketMask |= bucketBit
				cur.AggRoleMask |= aggRole
				dedup[kh] = cur
			} else {
				dedup[kh] = CallTraceRoutingEntry{
					KeyHash:     kh,
					FirstSegIdx: uint16(segIdx),
					LastSegIdx:  uint16(segIdx),
					BucketMask:  bucketBit,
					AggRoleMask: aggRole,
				}
			}
			if len(dedup) >= callTraceRoutingDedupFlushLimit {
				if ctx != nil {
					if cerr := ctx.Err(); cerr != nil {
						return cerr
					}
				}
				return flushDedup()
			}
			return nil
		})
		_ = seg.Close()
		if err != nil {
			return SegmentRef{}, err
		}
	}
	if err := flushDedup(); err != nil {
		return SegmentRef{}, err
	}
	dedup = nil

	fromBlock := sources[0].FromTxNum
	toBlock := sources[len(sources)-1].ToTxNum

	dataTmp, err := os.CreateTemp(tracesDir, ".ctr-data-*.tmp")
	if err != nil {
		return SegmentRef{}, err
	}
	dataTmpName := dataTmp.Name()
	defer func() { _ = dataTmp.Close(); _ = os.Remove(dataTmpName) }()

	var (
		dirPages  [][]byte
		rows      uint64
		pages     uint64
		dataBytes uint64
		pageBuf   = make([]CallTraceRoutingEntry, 0, callTraceRoutingPageRecords)
	)

	flushPage := func() error {
		if len(pageBuf) == 0 {
			return nil
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		raw := make([]byte, len(pageBuf)*callTraceRoutingRecBytes)
		for i, rec := range pageBuf {
			off := i * callTraceRoutingRecBytes
			binary.BigEndian.PutUint64(raw[off:off+8], rec.KeyHash)
			binary.BigEndian.PutUint16(raw[off+8:off+10], rec.FirstSegIdx)
			binary.BigEndian.PutUint16(raw[off+10:off+12], rec.LastSegIdx)
			binary.BigEndian.PutUint64(raw[off+12:off+20], rec.BucketMask)
			raw[off+20] = byte(rec.AggRoleMask)
		}
		pageSum := sha256.Sum256(raw)
		stored, storedLen, err := compressCallTracePayload(raw)
		if err != nil {
			return err
		}
		if _, err := dataTmp.Write(stored); err != nil {
			return err
		}
		compLen := storedLen &^ callTraceStoredRawBit
		rawLenField := uint32(len(raw))
		if storedLen&callTraceStoredRawBit != 0 {
			rawLenField |= compactRoutingPageStoredRaw
		}

		dirIdx := int(pages / callTraceRoutingDirEntries)
		slot := int(pages % callTraceRoutingDirEntries)
		for len(dirPages) <= dirIdx {
			dirPages = append(dirPages, make([]byte, callTraceRoutingDirPageBytes))
		}
		off := slot * callTraceRoutingDirEntry
		dp := dirPages[dirIdx]
		binary.BigEndian.PutUint64(dp[off:off+8], pageBuf[0].KeyHash)
		binary.BigEndian.PutUint64(dp[off+8:off+16], dataBytes)
		binary.BigEndian.PutUint32(dp[off+16:off+20], compLen)
		binary.BigEndian.PutUint32(dp[off+20:off+24], rawLenField)
		copy(dp[off+24:off+56], pageSum[:])

		dataBytes += uint64(compLen)
		rows += uint64(len(pageBuf))
		pages++
		pageBuf = pageBuf[:0]
		return nil
	}

	var (
		hasCur bool
		cur    CallTraceRoutingEntry
	)
	if _, err := collector.Iterate(func(k, _ []byte) error {
		if len(k) != callTraceRoutingRecBytes {
			return fmt.Errorf("snapshots: corrupt call-trace routing ETL record length %d", len(k))
		}
		rec := CallTraceRoutingEntry{
			KeyHash:     binary.BigEndian.Uint64(k[0:8]),
			FirstSegIdx: binary.BigEndian.Uint16(k[8:10]),
			LastSegIdx:  binary.BigEndian.Uint16(k[10:12]),
			BucketMask:  binary.BigEndian.Uint64(k[12:20]),
			AggRoleMask: rawdb.CallTraceRole(k[20]),
		}
		if hasCur && rec.KeyHash == cur.KeyHash {
			if rec.FirstSegIdx < cur.FirstSegIdx {
				cur.FirstSegIdx = rec.FirstSegIdx
			}
			if rec.LastSegIdx > cur.LastSegIdx {
				cur.LastSegIdx = rec.LastSegIdx
			}
			cur.BucketMask |= rec.BucketMask
			cur.AggRoleMask |= rec.AggRoleMask
			return nil
		}
		if hasCur {
			pageBuf = append(pageBuf, cur)
			if len(pageBuf) == callTraceRoutingPageRecords {
				if err := flushPage(); err != nil {
					return err
				}
			}
		}
		cur = rec
		hasCur = true
		return nil
	}); err != nil {
		return SegmentRef{}, err
	}
	if hasCur {
		pageBuf = append(pageBuf, cur)
		if err := flushPage(); err != nil {
			return SegmentRef{}, err
		}
	}

	dirs := uint64(len(dirPages))
	rootEntries := make([][callTraceRoutingRootEntry]byte, int(dirs))
	for d := uint64(0); d < dirs; d++ {
		sum := sha256.Sum256(dirPages[d])
		copy(rootEntries[d][:8], dirPages[d][:8])
		copy(rootEntries[d][8:40], sum[:])
	}

	// Build authenticated metadata block (header + source list + root list).
	metaLen := callTraceRoutingHeaderBytes + len(sources)*callTraceRoutingSourceEntry + len(rootEntries)*callTraceRoutingRootEntry
	meta := make([]byte, metaLen)
	copy(meta[0:8], callTraceRoutingMagic[:])
	binary.BigEndian.PutUint32(meta[8:12], callTraceRoutingVersion)
	binary.BigEndian.PutUint32(meta[12:16], uint32(len(sources)))
	binary.BigEndian.PutUint64(meta[16:24], rows)
	binary.BigEndian.PutUint64(meta[24:32], pages)
	binary.BigEndian.PutUint64(meta[32:40], dirs)
	binary.BigEndian.PutUint64(meta[40:48], fromBlock)
	binary.BigEndian.PutUint64(meta[48:56], toBlock)
	binary.BigEndian.PutUint64(meta[56:64], dataBytes)

	pos := callTraceRoutingHeaderBytes
	for i := range sources {
		copy(meta[pos:pos+32], sourceIDs[i][:])
		binary.BigEndian.PutUint64(meta[pos+32:pos+40], sourceToBlock[i])
		pos += callTraceRoutingSourceEntry
	}
	for i := range rootEntries {
		copy(meta[pos:pos+callTraceRoutingRootEntry], rootEntries[i][:])
		pos += callTraceRoutingRootEntry
	}
	lookupRootSum := sha256.Sum256(meta)
	lookupRootHex := hex.EncodeToString(lookupRootSum[:])

	outTmp, err := os.CreateTemp(tracesDir, ".call-trace-routing-*.ctr.tmp")
	if err != nil {
		return SegmentRef{}, err
	}
	outTmpName := outTmp.Name()
	defer func() {
		if outTmp != nil {
			_ = outTmp.Close()
		}
		if outTmpName != "" {
			_ = os.Remove(outTmpName)
		}
	}()

	mw := newSnapshotMetadataWriter(outTmp)
	if _, err := mw.Write(meta); err != nil {
		return SegmentRef{}, err
	}
	for _, dp := range dirPages {
		if _, err := mw.Write(dp); err != nil {
			return SegmentRef{}, err
		}
	}
	if err := copyTempFileToWriter(dataTmp, mw); err != nil {
		return SegmentRef{}, err
	}
	if err := outTmp.Sync(); err != nil {
		return SegmentRef{}, err
	}
	if err := outTmp.Close(); err != nil {
		outTmp = nil
		return SegmentRef{}, err
	}
	outTmp = nil

	fileMeta := mw.Metadata()
	checksumHex := hex.EncodeToString(fileMeta.checksum[:])
	relPath := CallTraceRoutingRelPath(fromBlock, toBlock, lookupRootHex)
	ref := SegmentRef{
		Rows:       rows,
		Dataset:    SegmentDatasetCallTraces,
		Kind:       SegmentCallTraceRouting,
		FromTxNum:  fromBlock,
		ToTxNum:    toBlock,
		Path:       relPath,
		Size:       fileMeta.size,
		Checksum:   "sha256:" + checksumHex,
		LookupRoot: "sha256:" + lookupRootHex,
	}
	return installCallTraceOutput(ctx, dir, ref, outTmpName)
}

// CallTraceRoutingReader is an authenticated, pread-only reader over a .ctr
// (GTCTRT01) routing shard.
type CallTraceRoutingReader struct {
	file       *os.File
	ref        SegmentRef
	sources    [][32]byte
	sourceTo   []uint64
	rows       uint64
	pages      uint64
	dirs       uint64
	fromBlock  uint64
	toBlock    uint64
	dataBytes  uint64
	dirOffset  uint64
	dataOffset uint64
	roots      [][callTraceRoutingRootEntry]byte
}

const callTraceRoutingBaseChargeBytes = 16 << 10

// CachedBytes returns an estimated Go heap footprint for r.
func (r *CallTraceRoutingReader) CachedBytes() int {
	if r == nil {
		return 0
	}
	return callTraceRoutingBaseChargeBytes +
		len(r.sources)*32 +
		len(r.sourceTo)*8 +
		len(r.roots)*callTraceRoutingRootEntry
}

// OpenCallTraceRouting opens and verifies a .ctr routing shard against ref.LookupRoot.
func OpenCallTraceRouting(dir string, ref SegmentRef) (*CallTraceRoutingReader, error) {
	if ref.Kind != SegmentCallTraceRouting {
		return nil, fmt.Errorf("snapshots: expected %s segment, got %s", SegmentCallTraceRouting, ref.Kind)
	}
	abs := filepath.Join(dir, filepath.FromSlash(ref.Path))
	f, err := os.Open(abs)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	size := uint64(info.Size())
	if size < callTraceRoutingHeaderBytes || (ref.Size > 0 && size != ref.Size) {
		_ = f.Close()
		return nil, fmt.Errorf("snapshots: invalid call-trace routing size %d", size)
	}
	var hdr [callTraceRoutingHeaderBytes]byte
	if _, err := f.ReadAt(hdr[:], 0); err != nil {
		_ = f.Close()
		return nil, err
	}
	if !bytes.Equal(hdr[0:8], callTraceRoutingMagic[:]) || binary.BigEndian.Uint32(hdr[8:12]) != callTraceRoutingVersion {
		_ = f.Close()
		return nil, errors.New("snapshots: invalid call-trace routing header")
	}
	srcCount := binary.BigEndian.Uint32(hdr[12:16])
	rows := binary.BigEndian.Uint64(hdr[16:24])
	pages := binary.BigEndian.Uint64(hdr[24:32])
	dirs := binary.BigEndian.Uint64(hdr[32:40])
	fromBlock := binary.BigEndian.Uint64(hdr[40:48])
	toBlock := binary.BigEndian.Uint64(hdr[48:56])
	dataBytes := binary.BigEndian.Uint64(hdr[56:64])

	if srcCount == 0 || srcCount > callTraceRoutingMaxSources ||
		pages != ceilDiv(rows, callTraceRoutingPageRecords) ||
		dirs != ceilDiv(pages, callTraceRoutingDirEntries) ||
		fromBlock != ref.FromTxNum || toBlock != ref.ToTxNum {
		_ = f.Close()
		return nil, errors.New("snapshots: corrupt call-trace routing geometry")
	}
	metaLen := uint64(callTraceRoutingHeaderBytes) + uint64(srcCount)*callTraceRoutingSourceEntry + dirs*callTraceRoutingRootEntry
	dirOffset := metaLen
	dataOffset := dirOffset + dirs*callTraceRoutingDirPageBytes
	if metaLen > math.MaxInt || dataOffset < dirOffset || dataOffset > size || dataBytes != size-dataOffset {
		_ = f.Close()
		return nil, errors.New("snapshots: call-trace routing file length mismatch")
	}
	meta := make([]byte, int(metaLen))
	if _, err := f.ReadAt(meta, 0); err != nil {
		_ = f.Close()
		return nil, err
	}
	sum := sha256.Sum256(meta)
	gotRoot := "sha256:" + hex.EncodeToString(sum[:])
	if ref.LookupRoot != "" && gotRoot != ref.LookupRoot {
		_ = f.Close()
		return nil, fmt.Errorf("snapshots: call-trace routing lookupRoot mismatch %s != %s", gotRoot, ref.LookupRoot)
	}

	sources := make([][32]byte, srcCount)
	sourceTo := make([]uint64, srcCount)
	pos := callTraceRoutingHeaderBytes
	for i := uint32(0); i < srcCount; i++ {
		copy(sources[i][:], meta[pos:pos+32])
		sourceTo[i] = binary.BigEndian.Uint64(meta[pos+32 : pos+40])
		pos += callTraceRoutingSourceEntry
	}
	roots := make([][callTraceRoutingRootEntry]byte, int(dirs))
	for i := 0; i < int(dirs); i++ {
		copy(roots[i][:], meta[pos:pos+callTraceRoutingRootEntry])
		pos += callTraceRoutingRootEntry
	}

	return &CallTraceRoutingReader{
		file:       f,
		ref:        ref,
		sources:    sources,
		sourceTo:   sourceTo,
		rows:       rows,
		pages:      pages,
		dirs:       dirs,
		fromBlock:  fromBlock,
		toBlock:    toBlock,
		dataBytes:  dataBytes,
		dirOffset:  dirOffset,
		dataOffset: dataOffset,
		roots:      roots,
	}, nil
}

func (r *CallTraceRoutingReader) Close() error {
	if r == nil || r.file == nil {
		return nil
	}
	err := r.file.Close()
	r.file = nil
	return err
}

// MatchesSources checks whether this routing shard exactly binds the supplied
// slice of .cti SegmentRefs.
func (r *CallTraceRoutingReader) MatchesSources(segs []SegmentRef) bool {
	if r == nil || len(segs) != len(r.sources) {
		return false
	}
	for i, seg := range segs {
		if callTraceRoutingSourceID(seg) != r.sources[i] {
			return false
		}
	}
	return true
}

// Lookup looks up addr in the Merkle-verified GTCTRT01 routing shard.
func (r *CallTraceRoutingReader) Lookup(addr common.AccountID) (CallTraceRoutingEntry, bool, error) {
	if r == nil || r.rows == 0 || r.dirs == 0 {
		return CallTraceRoutingEntry{}, false, nil
	}
	kh := callTraceRoutingKeyHash(addr)
	dirIdx := sort.Search(len(r.roots), func(i int) bool {
		return binary.BigEndian.Uint64(r.roots[i][:8]) > kh
	}) - 1
	if dirIdx < 0 {
		return CallTraceRoutingEntry{}, false, nil
	}
	dirPage := make([]byte, callTraceRoutingDirPageBytes)
	if _, err := r.file.ReadAt(dirPage, int64(r.dirOffset+uint64(dirIdx)*callTraceRoutingDirPageBytes)); err != nil {
		return CallTraceRoutingEntry{}, false, err
	}
	dpSum := sha256.Sum256(dirPage)
	if !bytes.Equal(dpSum[:], r.roots[dirIdx][8:40]) {
		return CallTraceRoutingEntry{}, false, errors.New("snapshots: call-trace routing directory page hash mismatch")
	}
	nEntries := int(min(uint64(callTraceRoutingDirEntries), r.pages-uint64(dirIdx)*callTraceRoutingDirEntries))
	slot := sort.Search(nEntries, func(i int) bool {
		off := i * callTraceRoutingDirEntry
		return binary.BigEndian.Uint64(dirPage[off:off+8]) > kh
	}) - 1
	if slot < 0 {
		return CallTraceRoutingEntry{}, false, nil
	}
	off := slot * callTraceRoutingDirEntry
	raw, err := r.readPage(dirPage, off)
	if err != nil {
		return CallTraceRoutingEntry{}, false, err
	}
	recCount := len(raw) / callTraceRoutingRecBytes
	idx := sort.Search(recCount, func(i int) bool {
		return binary.BigEndian.Uint64(raw[i*callTraceRoutingRecBytes:i*callTraceRoutingRecBytes+8]) >= kh
	})
	if idx >= recCount {
		return CallTraceRoutingEntry{}, false, nil
	}
	recOff := idx * callTraceRoutingRecBytes
	if binary.BigEndian.Uint64(raw[recOff:recOff+8]) != kh {
		return CallTraceRoutingEntry{}, false, nil
	}
	return CallTraceRoutingEntry{
		KeyHash:     kh,
		FirstSegIdx: binary.BigEndian.Uint16(raw[recOff+8 : recOff+10]),
		LastSegIdx:  binary.BigEndian.Uint16(raw[recOff+10 : recOff+12]),
		BucketMask:  binary.BigEndian.Uint64(raw[recOff+12 : recOff+20]),
		AggRoleMask: rawdb.CallTraceRole(raw[recOff+20]),
	}, true, nil
}

// CheckCallTraceRouting validates a .ctr file checksum, metadata root, and
// directory page hashes.
func CheckCallTraceRouting(dir string, ref SegmentRef) error {
	abs := filepath.Join(dir, filepath.FromSlash(ref.Path))
	if ref.Checksum != "" {
		f, err := os.Open(abs)
		if err != nil {
			return err
		}
		h := sha256.New()
		n, err := io.Copy(h, f)
		closeErr := f.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		if ref.Size > 0 && uint64(n) != ref.Size {
			return fmt.Errorf("snapshots: call-trace routing size mismatch %d != %d", n, ref.Size)
		}
		want := "sha256:" + hex.EncodeToString(h.Sum(nil))
		if want != ref.Checksum {
			return fmt.Errorf("snapshots: call-trace routing checksum mismatch %s != %s", want, ref.Checksum)
		}
	}
	r, err := OpenCallTraceRouting(dir, ref)
	if err != nil {
		return err
	}
	defer r.Close()
	dirPage := make([]byte, callTraceRoutingDirPageBytes)
	var rows, offset uint64
	for d := uint64(0); d < r.dirs; d++ {
		if _, err := r.file.ReadAt(dirPage, int64(r.dirOffset+d*callTraceRoutingDirPageBytes)); err != nil {
			return err
		}
		sum := sha256.Sum256(dirPage)
		if !bytes.Equal(sum[:], r.roots[d][8:40]) {
			return fmt.Errorf("snapshots: call-trace routing directory page %d checksum mismatch", d)
		}
		n := min(uint64(callTraceRoutingDirEntries), r.pages-d*callTraceRoutingDirEntries)
		for i := 0; i < int(n); i++ {
			off := i * callTraceRoutingDirEntry
			raw, err := r.readPage(dirPage, off)
			if err != nil {
				return err
			}
			if binary.BigEndian.Uint64(dirPage[off+8:]) != offset || !bytes.Equal(raw[:8], dirPage[off:off+8]) || (i == 0 && !bytes.Equal(raw[:8], r.roots[d][:8])) {
				return errors.New("snapshots: invalid call-trace routing page boundary")
			}
			offset += uint64(binary.BigEndian.Uint32(dirPage[off+16:]))
			rows += uint64(len(raw) / callTraceRoutingRecBytes)
		}
	}
	if rows != r.rows || offset != r.dataBytes {
		return errors.New("snapshots: incomplete call-trace routing data")
	}
	return nil
}

func (r *CallTraceRoutingReader) readPage(dirPage []byte, off int) ([]byte, error) {
	dataRelOff := binary.BigEndian.Uint64(dirPage[off+8 : off+16])
	compLen := binary.BigEndian.Uint32(dirPage[off+16 : off+20])
	rawLenField := binary.BigEndian.Uint32(dirPage[off+20 : off+24])
	storedRaw := rawLenField&compactRoutingPageStoredRaw != 0
	rawLen := rawLenField &^ compactRoutingPageStoredRaw
	wantPageSum := dirPage[off+24 : off+56]

	if compLen == 0 || rawLen == 0 || rawLen > callTraceRoutingPageRecords*callTraceRoutingRecBytes || compLen > rawLen ||
		dataRelOff > r.dataBytes || uint64(compLen) > r.dataBytes-dataRelOff || r.dataOffset > math.MaxInt64 || dataRelOff > math.MaxInt64-r.dataOffset {
		return nil, errors.New("snapshots: call-trace routing data page outside file")
	}
	stored := make([]byte, compLen)
	if _, err := r.file.ReadAt(stored, int64(r.dataOffset+dataRelOff)); err != nil {
		return nil, err
	}
	var raw []byte
	if storedRaw {
		raw = stored
	} else {
		_, dec, err := cbBetterCodec()
		if err != nil {
			return nil, err
		}
		raw, err = dec.DecodeAll(stored, make([]byte, 0, rawLen))
		if err != nil {
			return nil, fmt.Errorf("snapshots: decompress call-trace routing page: %w", err)
		}
	}
	if uint32(len(raw)) != rawLen || len(raw)%callTraceRoutingRecBytes != 0 {
		return nil, errors.New("snapshots: corrupt call-trace routing page length")
	}
	gotSum := sha256.Sum256(raw)
	if !bytes.Equal(gotSum[:], wantPageSum) {
		return nil, errors.New("snapshots: call-trace routing data page hash mismatch")
	}

	return raw, nil
}
