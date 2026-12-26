package freezer

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
)

const maxPooledTransactionIndexBucketBytes = 256 << 10

var transactionIndexBucketBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 4096)
		return &b
	},
}

func acquireTransactionIndexBucketBuf(size int) (*[]byte, []byte) {
	if size > maxPooledTransactionIndexBucketBytes {
		return nil, make([]byte, size)
	}
	bufPtr := transactionIndexBucketBufPool.Get().(*[]byte)
	buf := *bufPtr
	if cap(buf) < size {
		buf = make([]byte, size)
		*bufPtr = buf
	} else {
		buf = buf[:size]
	}
	return bufPtr, buf
}

func releaseTransactionIndexBucketBuf(bufPtr *[]byte) {
	if bufPtr == nil || cap(*bufPtr) > maxPooledTransactionIndexBucketBytes {
		return
	}
	*bufPtr = (*bufPtr)[:0]
	transactionIndexBucketBufPool.Put(bufPtr)
}

const (
	transactionIndexMagic                  = "gtxi0001"
	transactionIndexVersionV4              = uint32(4)
	transactionIndexVersion                = transactionIndexVersionV4
	transactionIndexHeaderSize             = uint32(128)
	transactionIndexV3BucketHeaderSize     = uint64(8)
	transactionIndexDefaultPrefixBits      = uint32(20)
	transactionIndexV4TotalFingerprintBits = uint32(48)
	transactionIndexMinPrefixBits          = uint32(8)
	transactionIndexMaxPrefixBits          = uint32(24)
	transactionIndexAdaptiveMinBits        = uint32(12)
	transactionIndexTargetBucketRows       = uint64(64)
	transactionIndexMaxBucketRows          = uint64(1 << 20)
	transactionIndexDirectoryEntryBytes    = uint64(8)
	transactionIndexV3RawLocationOrdBits   = uint32(31)
	transactionIndexV3MaxPackedBlockBits   = uint32(47)
	transactionIndexV3MaxPackedOrdBits     = uint32(16)
	transactionIndexV3RowsMask             = uint32((1 << 21) - 1)
	transactionLocationMarker              = uint64(1) << 63
	transactionLocationOrdinalBits         = uint64(16)
)

var transactionIndexCRC = crc32.MakeTable(crc32.Castagnoli)

// AdaptiveTransactionIndexPrefixBits treats configuredMax as a lookup-latency
// ceiling rather than forcing every immutable run to reserve the same fixed
// directory. Small 65k-block runs otherwise each spend 8 MiB on a 20-bit
// directory even when they contain only a few hundred thousand transactions.
//
// The 64-bit fingerprint is unchanged. Reducing the routed prefix only grows
// the checksummed candidate bucket; callers still verify the full transaction
// hash. A 12-bit production floor also keeps a future billion-row geometric
// merge below the on-disk bucket safety limit. Explicit test/special-purpose
// configurations below 12 bits retain their requested ceiling.
func AdaptiveTransactionIndexPrefixBits(rows uint64, configuredMax uint32) uint32 {
	if configuredMax == 0 {
		configuredMax = transactionIndexDefaultPrefixBits
	}
	if configuredMax < transactionIndexMinPrefixBits {
		return transactionIndexMinPrefixBits
	}
	if configuredMax > transactionIndexMaxPrefixBits {
		configuredMax = transactionIndexMaxPrefixBits
	}
	floor := min(configuredMax, transactionIndexAdaptiveMinBits)
	wantedBuckets := ceilDivUint64(rows, transactionIndexTargetBucketRows)
	bits := uint32(0)
	for buckets := uint64(1); buckets < wantedBuckets && bits < transactionIndexMaxPrefixBits; buckets <<= 1 {
		bits++
	}
	if bits < floor {
		bits = floor
	}
	if bits > configuredMax {
		bits = configuredMax
	}
	return bits
}

func ceilDivUint64(value, divisor uint64) uint64 {
	if value == 0 {
		return 0
	}
	return 1 + (value-1)/divisor
}

// TransactionIndexEntry is one hash-sorted immutable transaction locator.
// Location retains rawdb's eight-byte encoding so both legacy block-only and
// packed block/ordinal values can be represented without translation.
type TransactionIndexEntry struct {
	Hash     [32]byte
	Location uint64
}

// TransactionIndexIterator must emit entries in strictly increasing full-hash
// order. BuildTransactionIndexRun consumes it once and streams completed
// prefix buckets directly to the destination's reserved data region.
type TransactionIndexIterator func(yield func(TransactionIndexEntry) error) error

// TransactionIndexBuildOptions configures an immutable transaction-index run.
type TransactionIndexBuildOptions struct {
	Context    context.Context
	PrefixBits uint32
	StartBlock uint64
	EndBlock   uint64
	Iterate    TransactionIndexIterator
}

// TransactionIndexBuildResult summarizes a published immutable run.
type TransactionIndexBuildResult struct {
	Path          string
	Rows          uint64
	StartBlock    uint64
	EndBlock      uint64
	PrefixBits    uint32
	Buckets       uint64
	NonEmpty      uint64
	MaxBucketRows uint64
	FileBytes     uint64
}

// TransactionIndexRun is a concurrency-safe reader for one immutable run.
// Directory offsets are validated during OpenTransactionIndexRun and read on
// demand from the OS page cache instead of retaining up to ~1 GiB of Go heap
// slices across compacted runs. Bucket payloads are checksummed and read on
// demand from the file.
type TransactionIndexRun struct {
	mu              sync.RWMutex
	path            string
	version         uint32
	file            *os.File
	mmapData        []byte
	prefixBits      uint32
	fingerprintBits uint32
	startBlock      uint64
	endBlock        uint64
	rows            uint64
	fileBytes       uint64
	dirOffset       uint64
	dirEntries      uint64
	dataOffset      uint64
}

// BuildTransactionIndexRun writes a checksummed immutable V4 transaction index
// and publishes it with an atomic rename. The destination must not exist.
func BuildTransactionIndexRun(path string, opts TransactionIndexBuildOptions) (TransactionIndexBuildResult, error) {
	var result TransactionIndexBuildResult
	if opts.Context == nil {
		opts.Context = context.Background()
	}
	if err := opts.Context.Err(); err != nil {
		return result, err
	}
	if opts.Iterate == nil {
		return result, errors.New("transaction index: iterator is required")
	}
	if opts.EndBlock <= opts.StartBlock {
		return result, fmt.Errorf("transaction index: invalid block range [%d,%d)", opts.StartBlock, opts.EndBlock)
	}
	prefixBits := opts.PrefixBits
	if prefixBits == 0 {
		prefixBits = transactionIndexDefaultPrefixBits
	}
	if prefixBits < transactionIndexMinPrefixBits || prefixBits > transactionIndexMaxPrefixBits {
		return result, fmt.Errorf("transaction index: prefix bits %d outside [%d,%d]", prefixBits, transactionIndexMinPrefixBits, transactionIndexMaxPrefixBits)
	}
	fingerprintBits := transactionIndexV4TotalFingerprintBits - prefixBits
	if _, err := os.Stat(path); err == nil {
		return result, fmt.Errorf("transaction index: destination %q already exists", path)
	} else if !os.IsNotExist(err) {
		return result, err
	}
	bucketCount := uint64(1) << prefixBits
	directoryBytes, ok := checkedMul(bucketCount+1, transactionIndexDirectoryEntryBytes)
	if !ok {
		return result, errors.New("transaction index: directory size overflow")
	}
	dataOffset, ok := checkedAdd(uint64(transactionIndexHeaderSize), directoryBytes)
	if !ok {
		return result, errors.New("transaction index: data offset overflow")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return result, err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".tx-index-*.tmp")
	if err != nil {
		return result, err
	}
	tempName := file.Name()
	defer func() {
		_ = file.Close()
		_ = os.Remove(tempName)
	}()
	if err := file.Truncate(int64(dataOffset)); err != nil {
		return result, err
	}
	if _, err := file.Seek(int64(dataOffset), io.SeekStart); err != nil {
		return result, err
	}
	dataWriter := bufio.NewWriterSize(file, 4<<20)

	directory := make([]uint64, int(bucketCount+1))
	cursor := dataOffset
	nextDirectory := uint64(0)
	currentPrefix := uint32(0)
	haveBucket := false
	var fingerprints, locations []uint64
	var bucketData []byte
	var rows, nonEmpty, maxBucketRows uint64
	flushBucket := func() error {
		if !haveBucket {
			return nil
		}
		if len(fingerprints) != len(locations) {
			return fmt.Errorf("transaction index: bucket %d fingerprint/location mismatch", currentPrefix)
		}
		for nextDirectory <= uint64(currentPrefix) {
			directory[nextDirectory] = cursor
			nextDirectory++
		}
		var err error
		bucketData, err = encodeV4Bucket(bucketData, fingerprints, locations, opts.StartBlock, fingerprintBits)
		if err != nil {
			return err
		}
		if _, err := dataWriter.Write(bucketData); err != nil {
			return err
		}
		var ok bool
		cursor, ok = checkedAdd(cursor, uint64(len(bucketData)))
		if !ok || cursor > math.MaxInt64 {
			return errors.New("transaction index: file size overflow")
		}
		nonEmpty++
		if uint64(len(fingerprints)) > maxBucketRows {
			maxBucketRows = uint64(len(fingerprints))
		}
		fingerprints = fingerprints[:0]
		locations = locations[:0]
		return nil
	}
	if err := visitTransactionIndexEntries(opts.Iterate, prefixBits, func(prefix uint32, fingerprint uint64, entry TransactionIndexEntry) error {
		if rows&4095 == 0 {
			if err := opts.Context.Err(); err != nil {
				return err
			}
		}
		block := transactionIndexLocationBlock(entry.Location)
		if block < opts.StartBlock || block >= opts.EndBlock {
			return fmt.Errorf("location block %d is outside run range [%d,%d)", block, opts.StartBlock, opts.EndBlock)
		}
		if haveBucket && prefix == currentPrefix && len(fingerprints) == int(transactionIndexMaxBucketRows) {
			return fmt.Errorf("transaction index: bucket %d exceeds %d rows; increase prefix bits", prefix, transactionIndexMaxBucketRows)
		}
		if !haveBucket || prefix != currentPrefix {
			if err := flushBucket(); err != nil {
				return err
			}
			currentPrefix = prefix
			haveBucket = true
		}
		fingerprints = append(fingerprints, fingerprint)
		locations = append(locations, entry.Location)
		rows++
		return nil
	}); err != nil {
		return result, fmt.Errorf("transaction index build: %w", err)
	}
	if err := opts.Context.Err(); err != nil {
		return result, err
	}
	if err := flushBucket(); err != nil {
		return result, err
	}
	for nextDirectory <= bucketCount {
		directory[nextDirectory] = cursor
		nextDirectory++
	}
	if err := dataWriter.Flush(); err != nil {
		return result, err
	}
	directoryData := make([]byte, len(directory)*8)
	for i, offset := range directory {
		binary.BigEndian.PutUint64(directoryData[i*8:(i+1)*8], offset)
	}
	if _, err := file.WriteAt(directoryData, int64(transactionIndexHeaderSize)); err != nil {
		return result, err
	}

	header := make([]byte, transactionIndexHeaderSize)
	copy(header[:8], transactionIndexMagic)
	binary.BigEndian.PutUint32(header[8:12], transactionIndexVersionV4)
	binary.BigEndian.PutUint32(header[12:16], transactionIndexHeaderSize)
	binary.BigEndian.PutUint32(header[16:20], prefixBits)
	binary.BigEndian.PutUint32(header[20:24], fingerprintBits)
	binary.BigEndian.PutUint64(header[24:32], opts.StartBlock)
	binary.BigEndian.PutUint64(header[32:40], opts.EndBlock)
	binary.BigEndian.PutUint64(header[40:48], rows)
	binary.BigEndian.PutUint64(header[48:56], uint64(transactionIndexHeaderSize))
	binary.BigEndian.PutUint64(header[56:64], bucketCount+1)
	binary.BigEndian.PutUint64(header[64:72], dataOffset)
	binary.BigEndian.PutUint64(header[72:80], cursor)
	binary.BigEndian.PutUint32(header[80:84], crc32.Checksum(directoryData, transactionIndexCRC))
	binary.BigEndian.PutUint32(header[84:88], crc32.Checksum(header[:84], transactionIndexCRC))
	if _, err := file.WriteAt(header, 0); err != nil {
		return result, err
	}
	if err := opts.Context.Err(); err != nil {
		return result, err
	}
	if err := file.Sync(); err != nil {
		return result, err
	}
	if err := file.Close(); err != nil {
		return result, err
	}
	if err := opts.Context.Err(); err != nil {
		return result, err
	}
	if err := atomicRename(tempName, path); err != nil {
		return result, err
	}
	result = TransactionIndexBuildResult{
		Path:          path,
		Rows:          rows,
		StartBlock:    opts.StartBlock,
		EndBlock:      opts.EndBlock,
		PrefixBits:    prefixBits,
		Buckets:       bucketCount,
		NonEmpty:      nonEmpty,
		MaxBucketRows: maxBucketRows,
		FileBytes:     cursor,
	}
	return result, nil
}

const transactionIndexDirectoryChunkEntries = 8192

// OpenTransactionIndexRun validates the fixed header and directory. Bucket
// checksums are verified lazily by Candidates and eagerly by Verify.
func OpenTransactionIndexRun(path string) (*TransactionIndexRun, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*TransactionIndexRun, error) {
		_ = file.Close()
		return nil, err
	}
	var header [transactionIndexHeaderSize]byte
	if _, err := io.ReadFull(file, header[:]); err != nil {
		return fail(fmt.Errorf("transaction index header: %w", err))
	}
	version := binary.BigEndian.Uint32(header[8:12])
	if string(header[:8]) != transactionIndexMagic || version != transactionIndexVersionV4 {
		return fail(fmt.Errorf("transaction index: unsupported magic or legacy version %d (v1.0 requires V4; upgrade with archive/pre-v1-legacy-cleanup)", version))
	}
	if binary.BigEndian.Uint32(header[12:16]) != transactionIndexHeaderSize {
		return fail(errors.New("transaction index: invalid header size"))
	}
	if crc32.Checksum(header[:84], transactionIndexCRC) != binary.BigEndian.Uint32(header[84:88]) {
		return fail(errors.New("transaction index: header checksum mismatch"))
	}
	for _, b := range header[88:] {
		if b != 0 {
			return fail(errors.New("transaction index: nonzero reserved header"))
		}
	}
	prefixBits := binary.BigEndian.Uint32(header[16:20])
	fpBits := binary.BigEndian.Uint32(header[20:24])
	if prefixBits < transactionIndexMinPrefixBits || prefixBits > transactionIndexMaxPrefixBits || fpBits != transactionIndexV4TotalFingerprintBits-prefixBits {
		return fail(errors.New("transaction index: unsupported directory or fingerprint width"))
	}
	bucketCount := uint64(1) << prefixBits
	startBlock := binary.BigEndian.Uint64(header[24:32])
	endBlock := binary.BigEndian.Uint64(header[32:40])
	if endBlock < startBlock {
		return fail(errors.New("transaction index: invalid block range"))
	}
	directoryOffset := binary.BigEndian.Uint64(header[48:56])
	directoryEntries := binary.BigEndian.Uint64(header[56:64])
	dataOffset := binary.BigEndian.Uint64(header[64:72])
	fileBytes := binary.BigEndian.Uint64(header[72:80])
	if directoryOffset != uint64(transactionIndexHeaderSize) || directoryEntries != bucketCount+1 {
		return fail(errors.New("transaction index: invalid directory metadata"))
	}
	directoryBytes, ok := checkedMul(directoryEntries, transactionIndexDirectoryEntryBytes)
	if !ok || dataOffset != directoryOffset+directoryBytes || directoryBytes > uint64(^uint(0)>>1) {
		return fail(errors.New("transaction index: invalid directory size"))
	}
	stat, err := file.Stat()
	if err != nil {
		return fail(err)
	}
	if fileBytes != uint64(stat.Size()) || fileBytes < dataOffset {
		return fail(errors.New("transaction index: file size mismatch"))
	}
	dirHasher := crc32.New(transactionIndexCRC)
	var dirChunkBuf [transactionIndexDirectoryChunkEntries * int(transactionIndexDirectoryEntryBytes)]byte
	var prevOffset uint64
	for entryIdx := uint64(0); entryIdx < directoryEntries; {
		chunkEntries := min(uint64(transactionIndexDirectoryChunkEntries), directoryEntries-entryIdx)
		chunk := dirChunkBuf[:int(chunkEntries*transactionIndexDirectoryEntryBytes)]
		if _, err := file.ReadAt(chunk, int64(directoryOffset+entryIdx*transactionIndexDirectoryEntryBytes)); err != nil {
			return fail(fmt.Errorf("transaction index directory: %w", err))
		}
		_, _ = dirHasher.Write(chunk)
		for i := uint64(0); i < chunkEntries; i++ {
			offset := binary.BigEndian.Uint64(chunk[i*8 : (i+1)*8])
			globalIdx := entryIdx + i
			if globalIdx == 0 && offset != dataOffset {
				return fail(errors.New("transaction index: invalid first bucket offset"))
			}
			if globalIdx > 0 && offset < prevOffset {
				return fail(errors.New("transaction index: decreasing bucket offsets"))
			}
			if offset > fileBytes {
				return fail(errors.New("transaction index: bucket offset exceeds file size"))
			}
			prevOffset = offset
		}
		entryIdx += chunkEntries
	}
	if dirHasher.Sum32() != binary.BigEndian.Uint32(header[80:84]) {
		return fail(errors.New("transaction index: directory checksum mismatch"))
	}
	if prevOffset != fileBytes {
		return fail(errors.New("transaction index: invalid final bucket offset"))
	}
	mmapData := mmapTransactionIndexFile(file, fileBytes)
	if uint64(len(mmapData)) != fileBytes {
		_ = munmapTransactionIndexFile(mmapData)
		mmapData = nil
	}
	return &TransactionIndexRun{
		path:            path,
		version:         version,
		file:            file,
		mmapData:        mmapData,
		prefixBits:      prefixBits,
		fingerprintBits: fpBits,
		startBlock:      startBlock,
		endBlock:        endBlock,
		rows:            binary.BigEndian.Uint64(header[40:48]),
		fileBytes:       fileBytes,
		dirOffset:       directoryOffset,
		dirEntries:      directoryEntries,
		dataOffset:      dataOffset,
	}, nil
}

func (r *TransactionIndexRun) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.file == nil {
		return nil
	}
	var unmapErr error
	if r.mmapData != nil {
		unmapErr = munmapTransactionIndexFile(r.mmapData)
		r.mmapData = nil
	}
	closeErr := r.file.Close()
	r.file = nil
	return errors.Join(unmapErr, closeErr)
}

func (r *TransactionIndexRun) Path() string       { return r.path }
func (r *TransactionIndexRun) Version() uint32    { return r.version }
func (r *TransactionIndexRun) StartBlock() uint64 { return r.startBlock }
func (r *TransactionIndexRun) EndBlock() uint64   { return r.endBlock }
func (r *TransactionIndexRun) Rows() uint64       { return r.rows }
func (r *TransactionIndexRun) PrefixBits() uint32 { return r.prefixBits }
func (r *TransactionIndexRun) Size() uint64       { return r.fileBytes }

func (r *TransactionIndexRun) dirLen() int {
	return int(r.dirEntries)
}

func (r *TransactionIndexRun) bucketOffset(prefix uint32) uint64 {
	if r == nil || r.file == nil || uint64(prefix) >= r.dirEntries {
		return 0
	}
	off := r.dirOffset + uint64(prefix)*transactionIndexDirectoryEntryBytes
	if r.mmapData != nil {
		return binary.BigEndian.Uint64(r.mmapData[off : off+8])
	}
	var raw [8]byte
	if _, err := r.file.ReadAt(raw[:], int64(off)); err != nil {
		return 0
	}
	return binary.BigEndian.Uint64(raw[:])
}

func (r *TransactionIndexRun) bucketBounds(prefix uint32) (uint64, uint64, error) {
	if r == nil || r.file == nil {
		return 0, 0, errors.New("transaction index: closed reader")
	}
	if uint64(prefix)+1 >= r.dirEntries {
		return 0, 0, errors.New("transaction index: bucket outside directory")
	}
	off := r.dirOffset + uint64(prefix)*transactionIndexDirectoryEntryBytes
	var start, end uint64
	if r.mmapData != nil {
		start = binary.BigEndian.Uint64(r.mmapData[off : off+8])
		end = binary.BigEndian.Uint64(r.mmapData[off+8 : off+16])
	} else {
		var raw [16]byte
		if _, err := r.file.ReadAt(raw[:], int64(off)); err != nil {
			return 0, 0, err
		}
		start = binary.BigEndian.Uint64(raw[:8])
		end = binary.BigEndian.Uint64(raw[8:16])
	}
	if start < r.dataOffset || start > end || end > r.fileBytes {
		return 0, 0, errors.New("transaction index: corrupt directory bounds")
	}
	return start, end, nil
}

func (r *TransactionIndexRun) bucketHeaderSize() uint64 {
	return transactionIndexV3BucketHeaderSize
}

func (r *TransactionIndexRun) CoversBlock(number uint64) bool {
	return r != nil && number >= r.startBlock && number < r.endBlock
}

// Candidates returns every packed location whose routed fingerprint equals the
// requested transaction hash. Callers must verify each candidate against the
// complete hash in the canonical block body before treating it as a hit.
func (r *TransactionIndexRun) Candidates(hash [32]byte) ([]uint64, error) {
	if r == nil {
		return nil, errors.New("transaction index: closed reader")
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.file == nil {
		return nil, errors.New("transaction index: closed reader")
	}
	prefix, suffix := transactionIndexV4PrefixSuffix(hash, r.prefixBits)
	bufPtr, locData, first, last, blockBits, ordBits, err := r.searchEncodedV4BucketPooled(prefix, suffix)
	if bufPtr != nil {
		defer releaseTransactionIndexBucketBuf(bufPtr)
	}
	if err != nil || first >= last {
		return nil, err
	}
	result := make([]uint64, last-first)
	for i := range result {
		location, err := r.decodeV3Location(locData, first+i, blockBits, ordBits)
		if err != nil {
			return nil, err
		}
		result[i] = location
	}
	return result, nil
}

// Verify reads and checksums every non-empty bucket.
func (r *TransactionIndexRun) Verify() error {
	return r.VerifyContext(context.Background())
}

// VerifyContext reads and checksums every non-empty bucket while allowing
// online maintenance to yield promptly when historical sync starts.
func (r *TransactionIndexRun) VerifyContext(ctx context.Context) error {
	if r == nil {
		return errors.New("transaction index: closed reader")
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.file == nil {
		return errors.New("transaction index: closed reader")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var rows uint64
	if r.dirEntries < 2 {
		if rows != r.rows {
			return fmt.Errorf("transaction index: verified %d rows, header declares %d", rows, r.rows)
		}
		return nil
	}
	var chunkBuf [transactionIndexDirectoryChunkEntries * int(transactionIndexDirectoryEntryBytes)]byte
	var prevOffset uint64
	prefix := uint64(0)
	for entryIdx := uint64(0); entryIdx < r.dirEntries; {
		chunkEntries := min(uint64(transactionIndexDirectoryChunkEntries), r.dirEntries-entryIdx)
		chunk := chunkBuf[:int(chunkEntries*transactionIndexDirectoryEntryBytes)]
		if _, err := r.file.ReadAt(chunk, int64(r.dirOffset+entryIdx*transactionIndexDirectoryEntryBytes)); err != nil {
			return fmt.Errorf("transaction index bucket %d: %w", prefix, err)
		}
		for i := uint64(0); i < chunkEntries; i++ {
			offset := binary.BigEndian.Uint64(chunk[i*8 : (i+1)*8])
			if entryIdx == 0 && i == 0 {
				if offset != r.dataOffset {
					return fmt.Errorf("transaction index bucket 0: invalid first bucket offset")
				}
				prevOffset = offset
				continue
			}
			if prefix&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if offset < prevOffset || offset > r.fileBytes {
				return fmt.Errorf("transaction index bucket %d: corrupt directory bounds", prefix)
			}
			if offset > prevOffset {
				fingerprints, _, err := r.readBucketBounds(prevOffset, offset)
				if err != nil {
					return fmt.Errorf("transaction index bucket %d: %w", prefix, err)
				}
				rows += uint64(len(fingerprints) / 8)
			}
			prevOffset = offset
			prefix++
		}
		entryIdx += chunkEntries
	}
	if rows != r.rows {
		return fmt.Errorf("transaction index: verified %d rows, header declares %d", rows, r.rows)
	}
	return nil
}

func visitTransactionIndexEntries(iterate TransactionIndexIterator, prefixBits uint32, visit func(uint32, uint64, TransactionIndexEntry) error) error {
	var previous [32]byte
	seen := false
	return iterate(func(entry TransactionIndexEntry) error {
		if seen && bytes.Compare(previous[:], entry.Hash[:]) >= 0 {
			return errors.New("entries are not in strictly increasing hash order")
		}
		previous = entry.Hash
		seen = true
		prefix, fingerprint := transactionIndexV4PrefixSuffix(entry.Hash, prefixBits)
		return visit(prefix, fingerprint, entry)
	})
}

func transactionIndexV3BucketCRC(header4, payload []byte) uint32 {
	crc := crc32.Update(0, transactionIndexCRC, header4)
	return crc32.Update(crc, transactionIndexCRC, payload)
}

func bitPackedBytes(rows uint64, bitWidth uint32) (uint64, bool) {
	if bitWidth == 0 {
		return 0, true
	}
	totalBits, ok := checkedMul(rows, uint64(bitWidth))
	if !ok || totalBits > math.MaxUint64-7 {
		return 0, false
	}
	return (totalBits + 7) / 8, true
}

func writeBitPackedUint64(dst []byte, bitPos uint64, width uint32, val uint64) {
	if width == 0 {
		return
	}
	if width > 56 {
		hiWidth := width - 32
		writeBitPackedUint64(dst, bitPos, hiWidth, val>>32)
		writeBitPackedUint64(dst, bitPos+uint64(hiWidth), 32, uint64(uint32(val)))
		return
	}
	bytePos := bitPos >> 3
	bitOff := uint(bitPos & 7)
	shift := 64 - bitOff - uint(width)
	word := val << shift
	nBytes := (bitOff + uint(width) + 7) >> 3
	for b := uint(0); b < nBytes; b++ {
		dst[bytePos+uint64(b)] |= byte(word >> (56 - 8*b))
	}
}

func readBitPackedUint64(src []byte, bitPos uint64, width uint32) uint64 {
	if width == 0 {
		return 0
	}
	if width > 56 {
		hiWidth := width - 32
		hi := readBitPackedUint64(src, bitPos, hiWidth)
		lo := readBitPackedUint64(src, bitPos+uint64(hiWidth), 32)
		return (hi << 32) | lo
	}
	bytePos := bitPos >> 3
	bitOff := uint(bitPos & 7)
	shift := 64 - bitOff - uint(width)
	mask := (uint64(1) << width) - 1
	var word uint64
	if bytePos+8 <= uint64(len(src)) {
		word = binary.BigEndian.Uint64(src[bytePos : bytePos+8])
	} else {
		var tmp [8]byte
		copy(tmp[:], src[bytePos:])
		word = binary.BigEndian.Uint64(tmp[:])
	}
	return (word >> shift) & mask
}

func checkTrailingZeroBits(buf []byte, totalBits uint64) bool {
	rem := totalBits & 7
	if rem == 0 || len(buf) == 0 {
		return true
	}
	return buf[len(buf)-1]&((byte(1)<<(8-rem))-1) == 0
}

func transactionIndexLocationBlock(location uint64) uint64 {
	if location&transactionLocationMarker == 0 {
		return location
	}
	return (location &^ transactionLocationMarker) >> transactionLocationOrdinalBits
}

func checkedAdd(a, b uint64) (uint64, bool) {
	if math.MaxUint64-a < b {
		return 0, false
	}
	return a + b, true
}

func checkedMul(a, b uint64) (uint64, bool) {
	if a != 0 && b > math.MaxUint64/a {
		return 0, false
	}
	return a * b, true
}

// readBucket exposes canonical 64-bit locations to merge/verification callers.
func (r *TransactionIndexRun) readBucket(prefix uint32) ([]byte, []byte, error) {
	if r == nil {
		return nil, nil, errors.New("transaction index: closed reader")
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	start, end, err := r.bucketBounds(prefix)
	if err != nil || start == end {
		return nil, nil, err
	}
	return r.readBucketBounds(start, end)
}

func (r *TransactionIndexRun) readBucketBounds(start, end uint64) ([]byte, []byte, error) {
	suffixes, locData, blockBits, ordBits, err := r.readEncodedV4BucketBounds(start, end)
	if err != nil || len(suffixes) == 0 {
		return nil, nil, err
	}
	rows := len(suffixes)
	fps := make([]byte, rows*8)
	locations := make([]byte, rows*8)
	for i, suffix := range suffixes {
		binary.BigEndian.PutUint64(fps[i*8:], (suffix<<16)<<r.prefixBits)
		location, err := r.decodeV3Location(locData, i, blockBits, ordBits)
		if err != nil {
			return nil, nil, err
		}
		binary.BigEndian.PutUint64(locations[i*8:], location)
	}
	return fps, locations, nil
}

func (r *TransactionIndexRun) decodeV3Location(locData []byte, index int, blockBits, ordBits uint32) (uint64, error) {
	var location uint64
	if ordBits == transactionIndexV3RawLocationOrdBits && blockBits == 0 {
		location = binary.BigEndian.Uint64(locData[index*8 : (index+1)*8])
	} else {
		locBits := blockBits + ordBits
		var relLoc uint64
		if locBits > 0 {
			relLoc = readBitPackedUint64(locData, uint64(index)*uint64(locBits), locBits)
		}
		relativeBlock := relLoc >> ordBits
		ordinal := relLoc & ((uint64(1) << ordBits) - 1)
		if relativeBlock >= r.endBlock-r.startBlock || r.startBlock+relativeBlock >= (uint64(1)<<47) {
			return 0, errors.New("transaction index: invalid relative location")
		}
		location = transactionLocationMarker | ((r.startBlock + relativeBlock) << 16) | ordinal
	}
	block := transactionIndexLocationBlock(location)
	if block < r.startBlock || block >= r.endBlock {
		return 0, errors.New("transaction index: location outside run")
	}
	return location, nil
}
