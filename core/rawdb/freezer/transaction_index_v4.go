package freezer

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gofrs/flock"
)

const transactionIndexV4UpgradeTempPrefix = ".upgrade-v4-"

var transactionIndexV4UpgradeSyncDir = syncDir

// transactionIndexV4PrefixSuffix splits the top 48 bits of a 32-byte
// transaction hash into a prefixBits-wide directory index and a
// (48 - prefixBits)-wide sorted Elias-Fano suffix.
func transactionIndexV4PrefixSuffix(hash [32]byte, prefixBits uint32) (uint32, uint64) {
	high := binary.BigEndian.Uint64(hash[:8])
	prefix := uint32(high >> (64 - prefixBits))
	suffixBits := transactionIndexV4TotalFingerprintBits - prefixBits
	suffix := (high >> (64 - transactionIndexV4TotalFingerprintBits)) & ((uint64(1) << suffixBits) - 1)
	return prefix, suffix
}

// transactionIndexV4EFParams computes the deterministic Elias-Fano layout for
// a V4 bucket given its row count and suffix bit width.
func transactionIndexV4EFParams(rows uint64, suffixBits uint32) (hiBits, lowBits uint32, lowBytes, upperBitLen, upperBytes uint64, ok bool) {
	if rows == 0 || rows > transactionIndexMaxBucketRows || suffixBits == 0 || suffixBits > 64 {
		return 0, 0, 0, 0, 0, false
	}
	hiBits = uint32(bits.Len64(rows) - 1)
	if hiBits > suffixBits {
		hiBits = suffixBits
	}
	lowBits = suffixBits - hiBits
	lowBytes, ok = bitPackedBytes(rows, lowBits)
	if !ok {
		return 0, 0, 0, 0, 0, false
	}
	if hiBits >= 63 {
		return 0, 0, 0, 0, 0, false
	}
	upperZeros := uint64(1) << hiBits
	upperBitLen, ok = checkedAdd(rows, upperZeros)
	if !ok || upperBitLen > math.MaxUint64-7 {
		return 0, 0, 0, 0, 0, false
	}
	upperBytes = (upperBitLen + 7) / 8
	return hiBits, lowBits, lowBytes, upperBitLen, upperBytes, true
}

// checkV4UpperTrailingBits validates that all unused bits (>= upperBitLen) in
// the final byte of an LSB-first Elias-Fano upper bitset AND the sentinel bit
// (upperBitLen - 1) are zero.
func checkV4UpperTrailingBits(upperData []byte, upperBitLen uint64) bool {
	if upperBitLen == 0 || uint64(len(upperData)) != (upperBitLen+7)/8 {
		return false
	}
	lastByte := upperData[len(upperData)-1]
	rem := uint(upperBitLen & 7)
	if rem == 0 {
		return lastByte&0x80 == 0
	}
	return lastByte&(byte(0xff)<<(rem-1)) == 0
}

func countV4UpperOnes(upperData []byte) uint64 {
	var ones uint64
	i := 0
	for ; i+8 <= len(upperData); i += 8 {
		ones += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(upperData[i : i+8])))
	}
	for ; i < len(upperData); i++ {
		ones += uint64(bits.OnesCount8(upperData[i]))
	}
	return ones
}

// select0V4Upper returns the bit index immediately following the rank-th
// zero-bit (1-indexed) in upperData[0:upperBitLen), or 0 when rank == 0.
func select0V4Upper(upperData []byte, upperBitLen, rank uint64) (uint64, bool) {
	if rank == 0 {
		if upperBitLen == 0 {
			return 0, false
		}
		return 0, true
	}
	remaining := rank
	var bitBase uint64
	for bitBase < upperBitLen {
		byteOff := bitBase >> 3
		remBits := upperBitLen - bitBase
		var word uint64
		if byteOff+8 <= uint64(len(upperData)) {
			word = binary.LittleEndian.Uint64(upperData[byteOff : byteOff+8])
		} else {
			var tmp [8]byte
			copy(tmp[:], upperData[byteOff:])
			word = binary.LittleEndian.Uint64(tmp[:])
		}
		zeros := ^word
		if remBits < 64 {
			zeros &= (uint64(1) << remBits) - 1
		}
		c := uint64(bits.OnesCount64(zeros))
		if remaining > c {
			remaining -= c
			bitBase += 64
			continue
		}
		for remaining > 1 {
			zeros &= zeros - 1
			remaining--
		}
		pos := bitBase + uint64(bits.TrailingZeros64(zeros))
		if pos >= upperBitLen {
			return 0, false
		}
		return pos + 1, true
	}
	return 0, false
}

// countV4UpperConsecutiveOnes returns the number of consecutive 1-bits
// starting at startBit within upperData[0:upperBitLen).
func countV4UpperConsecutiveOnes(upperData []byte, upperBitLen, startBit uint64) uint64 {
	if startBit >= upperBitLen {
		return 0
	}
	var count uint64
	bitPos := startBit
	for bitPos < upperBitLen {
		byteOff := bitPos >> 3
		bitOff := uint(bitPos & 7)
		var word uint64
		if byteOff+8 <= uint64(len(upperData)) {
			word = binary.LittleEndian.Uint64(upperData[byteOff : byteOff+8])
		} else {
			var tmp [8]byte
			copy(tmp[:], upperData[byteOff:])
			word = binary.LittleEndian.Uint64(tmp[:])
		}
		word >>= bitOff
		avail := uint64(64 - bitOff)
		if rem := upperBitLen - bitPos; rem < avail {
			avail = rem
		}
		ones := uint64(bits.TrailingZeros64(^word))
		if ones > avail {
			ones = avail
		}
		count += ones
		if ones < avail {
			break
		}
		bitPos += ones
	}
	return count
}

// encodeV4Bucket encodes a sorted bucket of (suffix, location) pairs into V4
// Elias-Fano wire format, reusing bucketData capacity when possible.
func encodeV4Bucket(bucketData []byte, suffixes, locations []uint64, startBlock uint64, suffixBits uint32) ([]byte, error) {
	rows := uint64(len(suffixes))
	if rows == 0 || rows > transactionIndexMaxBucketRows {
		return nil, fmt.Errorf("transaction index: invalid v4 bucket row count %d", rows)
	}
	if len(suffixes) != len(locations) {
		return nil, errors.New("transaction index: v4 bucket suffix/location mismatch")
	}
	_, lowBits, lowBytes, upperBitLen, upperBytes, ok := transactionIndexV4EFParams(rows, suffixBits)
	if !ok {
		return nil, errors.New("transaction index: v4 bucket elias-fano parameter overflow")
	}
	var suffixLimit uint64
	if suffixBits < 64 {
		suffixLimit = uint64(1) << suffixBits
	}
	for i, suffix := range suffixes {
		if suffixBits < 64 && suffix >= suffixLimit {
			return nil, fmt.Errorf("transaction index: v4 suffix %#x exceeds %d bits", suffix, suffixBits)
		}
		if i > 0 && suffix < suffixes[i-1] {
			return nil, errors.New("transaction index: unsorted v4 bucket suffixes")
		}
	}

	rawLoc := false
	var maxRelBlock, maxOrdinal uint64
	for _, loc := range locations {
		if loc&transactionLocationMarker == 0 {
			rawLoc = true
			break
		}
		block := transactionIndexLocationBlock(loc)
		if block < startBlock {
			return nil, fmt.Errorf("transaction index: location block %d precedes start block %d", block, startBlock)
		}
		relBlock := block - startBlock
		ordinal := loc & 65535
		if relBlock > (uint64(1)<<transactionIndexV3MaxPackedBlockBits)-1 || startBlock+relBlock >= (uint64(1)<<47) {
			rawLoc = true
			break
		}
		if relBlock > maxRelBlock {
			maxRelBlock = relBlock
		}
		if ordinal > maxOrdinal {
			maxOrdinal = ordinal
		}
	}

	var blockBits, ordBits uint32
	var locBytes uint64
	if rawLoc {
		ordBits = transactionIndexV3RawLocationOrdBits
		blockBits = 0
		var locOK bool
		locBytes, locOK = checkedMul(rows, 8)
		if !locOK {
			return nil, errors.New("transaction index: bucket location size overflow")
		}
	} else {
		blockBits = uint32(bits.Len64(maxRelBlock))
		ordBits = uint32(bits.Len64(maxOrdinal))
		var locOK bool
		locBytes, locOK = bitPackedBytes(rows, blockBits+ordBits)
		if !locOK {
			return nil, errors.New("transaction index: bucket location size overflow")
		}
	}

	payloadBytes, ok := checkedAdd(lowBytes, upperBytes)
	if ok {
		payloadBytes, ok = checkedAdd(payloadBytes, locBytes)
	}
	if !ok || payloadBytes > uint64(math.MaxInt)-transactionIndexV3BucketHeaderSize {
		return nil, errors.New("transaction index: bucket size overflow")
	}
	bucketBytes := int(transactionIndexV3BucketHeaderSize + payloadBytes)
	if cap(bucketData) < bucketBytes {
		bucketData = make([]byte, bucketBytes)
	} else {
		bucketData = bucketData[:bucketBytes]
		clear(bucketData)
	}

	lowData := bucketData[transactionIndexV3BucketHeaderSize : transactionIndexV3BucketHeaderSize+lowBytes]
	upperData := bucketData[transactionIndexV3BucketHeaderSize+lowBytes : transactionIndexV3BucketHeaderSize+lowBytes+upperBytes]
	locData := bucketData[transactionIndexV3BucketHeaderSize+lowBytes+upperBytes:]

	var lowMask uint64
	if lowBits > 0 {
		lowMask = (uint64(1) << lowBits) - 1
	}
	locBits := blockBits + ordBits
	for i, suffix := range suffixes {
		if lowBits > 0 {
			writeBitPackedUint64(lowData, uint64(i)*uint64(lowBits), lowBits, suffix&lowMask)
		}
		hi := suffix >> lowBits
		bitPos := uint64(i) + hi
		if bitPos >= upperBitLen-1 {
			return nil, errors.New("transaction index: v4 elias-fano upper bit out of bounds")
		}
		upperData[bitPos>>3] |= 1 << uint(bitPos&7)

		loc := locations[i]
		if rawLoc {
			binary.BigEndian.PutUint64(locData[i*8:(i+1)*8], loc)
		} else if locBits > 0 {
			relBlock := transactionIndexLocationBlock(loc) - startBlock
			ordinal := loc & 65535
			writeBitPackedUint64(locData, uint64(i)*uint64(locBits), locBits, (relBlock<<ordBits)|ordinal)
		}
	}

	meta := uint32(rows) | (ordBits << 21) | (blockBits << 26)
	binary.BigEndian.PutUint32(bucketData[0:4], meta)
	binary.BigEndian.PutUint32(bucketData[4:8], transactionIndexV3BucketCRC(bucketData[0:4], bucketData[8:]))
	return bucketData, nil
}

func (r *TransactionIndexRun) readEncodedV4BucketHeaderAndValidate(start, end uint64, pooled bool) (
	bufPtr *[]byte,
	lowData, upperData, locData []byte,
	rows int,
	hiBits, lowBits uint32,
	upperBitLen uint64,
	blockBits, ordBits uint32,
	err error,
) {
	span := end - start
	if span < transactionIndexV3BucketHeaderSize {
		return nil, nil, nil, nil, 0, 0, 0, 0, 0, 0, errors.New("transaction index: invalid bucket span")
	}
	if span > transactionIndexV3BucketHeaderSize+transactionIndexMaxBucketRows*15 || span > uint64(^uint(0)>>1) {
		return nil, nil, nil, nil, 0, 0, 0, 0, 0, 0, errors.New("transaction index: bucket exceeds safety limit")
	}
	var data []byte
	if r.mmapData != nil {
		data = r.mmapData[start:end]
	} else {
		if pooled {
			bufPtr, data = acquireTransactionIndexBucketBuf(int(span))
		} else {
			data = make([]byte, int(span))
		}
		if _, err := r.file.ReadAt(data, int64(start)); err != nil {
			releaseTransactionIndexBucketBuf(bufPtr)
			return nil, nil, nil, nil, 0, 0, 0, 0, 0, 0, err
		}
	}
	if transactionIndexV3BucketCRC(data[0:4], data[8:]) != binary.BigEndian.Uint32(data[4:8]) {
		releaseTransactionIndexBucketBuf(bufPtr)
		return nil, nil, nil, nil, 0, 0, 0, 0, 0, 0, errors.New("transaction index: bucket checksum mismatch")
	}
	meta := binary.BigEndian.Uint32(data[0:4])
	rowCount := uint64(meta & transactionIndexV3RowsMask)
	ordBits = (meta >> 21) & 0x1F
	blockBits = (meta >> 26) & 0x3F
	if rowCount == 0 || rowCount > transactionIndexMaxBucketRows {
		releaseTransactionIndexBucketBuf(bufPtr)
		return nil, nil, nil, nil, 0, 0, 0, 0, 0, 0, errors.New("transaction index: invalid bucket row count")
	}
	rawLoc := ordBits == transactionIndexV3RawLocationOrdBits && blockBits == 0
	if !rawLoc && (ordBits > transactionIndexV3MaxPackedOrdBits || blockBits > transactionIndexV3MaxPackedBlockBits) {
		releaseTransactionIndexBucketBuf(bufPtr)
		return nil, nil, nil, nil, 0, 0, 0, 0, 0, 0, errors.New("transaction index: invalid location bit width")
	}
	var lowBytes, upperBytes uint64
	var efOK bool
	hiBits, lowBits, lowBytes, upperBitLen, upperBytes, efOK = transactionIndexV4EFParams(rowCount, r.fingerprintBits)
	var locBytes uint64
	var locOK bool
	if rawLoc {
		locBytes, locOK = checkedMul(rowCount, 8)
	} else {
		locBytes, locOK = bitPackedBytes(rowCount, blockBits+ordBits)
	}
	payloadBytes, sumOK := checkedAdd(lowBytes, upperBytes)
	if sumOK {
		payloadBytes, sumOK = checkedAdd(payloadBytes, locBytes)
	}
	if !efOK || !locOK || !sumOK || span-transactionIndexV3BucketHeaderSize != payloadBytes {
		releaseTransactionIndexBucketBuf(bufPtr)
		return nil, nil, nil, nil, 0, 0, 0, 0, 0, 0, errors.New("transaction index: invalid location width/span")
	}
	lowData = data[transactionIndexV3BucketHeaderSize : transactionIndexV3BucketHeaderSize+lowBytes]
	upperData = data[transactionIndexV3BucketHeaderSize+lowBytes : transactionIndexV3BucketHeaderSize+lowBytes+upperBytes]
	locData = data[transactionIndexV3BucketHeaderSize+lowBytes+upperBytes:]
	if !checkTrailingZeroBits(lowData, rowCount*uint64(lowBits)) {
		releaseTransactionIndexBucketBuf(bufPtr)
		return nil, nil, nil, nil, 0, 0, 0, 0, 0, 0, errors.New("transaction index: nonzero fingerprint padding")
	}
	if !checkV4UpperTrailingBits(upperData, upperBitLen) {
		releaseTransactionIndexBucketBuf(bufPtr)
		return nil, nil, nil, nil, 0, 0, 0, 0, 0, 0, errors.New("transaction index: nonzero elias-fano upper padding")
	}
	if countV4UpperOnes(upperData) != rowCount {
		releaseTransactionIndexBucketBuf(bufPtr)
		return nil, nil, nil, nil, 0, 0, 0, 0, 0, 0, errors.New("transaction index: elias-fano upper bit count mismatch")
	}
	if !rawLoc && !checkTrailingZeroBits(locData, rowCount*uint64(blockBits+ordBits)) {
		releaseTransactionIndexBucketBuf(bufPtr)
		return nil, nil, nil, nil, 0, 0, 0, 0, 0, 0, errors.New("transaction index: nonzero location padding")
	}
	return bufPtr, lowData, upperData, locData, int(rowCount), hiBits, lowBits, upperBitLen, blockBits, ordBits, nil
}

func (r *TransactionIndexRun) searchEncodedV4BucketPooled(prefix uint32, suffix uint64) (*[]byte, []byte, int, int, uint32, uint32, error) {
	start, end, err := r.bucketBounds(prefix)
	if err != nil || start == end {
		return nil, nil, 0, 0, 0, 0, err
	}
	bufPtr, lowData, upperData, locData, rows, hiBits, lowBits, upperBitLen, blockBits, ordBits, err := r.readEncodedV4BucketHeaderAndValidate(start, end, true)
	if err != nil {
		return nil, nil, 0, 0, 0, 0, err
	}
	targetHi := suffix >> lowBits
	if targetHi >= (uint64(1) << hiBits) {
		releaseTransactionIndexBucketBuf(bufPtr)
		return nil, nil, 0, 0, 0, 0, errors.New("transaction index: suffix exceeds fingerprint width")
	}
	var targetLow uint64
	if lowBits > 0 {
		targetLow = suffix & ((uint64(1) << lowBits) - 1)
	}
	startBit, ok := select0V4Upper(upperData, upperBitLen, targetHi)
	if !ok || startBit < targetHi || startBit >= upperBitLen {
		releaseTransactionIndexBucketBuf(bufPtr)
		return nil, nil, 0, 0, 0, 0, errors.New("transaction index: corrupt elias-fano upper bits")
	}
	firstIdx := startBit - targetHi
	runLen := countV4UpperConsecutiveOnes(upperData, upperBitLen, startBit)
	if firstIdx > uint64(rows) || runLen > uint64(rows)-firstIdx {
		releaseTransactionIndexBucketBuf(bufPtr)
		return nil, nil, 0, 0, 0, 0, errors.New("transaction index: corrupt elias-fano bucket run")
	}
	if runLen == 0 {
		releaseTransactionIndexBucketBuf(bufPtr)
		return nil, nil, 0, 0, 0, 0, nil
	}
	first := -1
	last := 0
	var prevLo uint64
	bitPos := firstIdx * uint64(lowBits)
	for j := uint64(0); j < runLen; j++ {
		lo := readBitPackedUint64(lowData, bitPos, lowBits)
		bitPos += uint64(lowBits)
		if j > 0 && lo < prevLo {
			releaseTransactionIndexBucketBuf(bufPtr)
			return nil, nil, 0, 0, 0, 0, errors.New("transaction index: unsorted fingerprints")
		}
		if lo == targetLow {
			idx := int(firstIdx + j)
			if first < 0 {
				first = idx
			}
			last = idx + 1
		}
		prevLo = lo
	}
	if first < 0 {
		releaseTransactionIndexBucketBuf(bufPtr)
		return nil, nil, 0, 0, 0, 0, nil
	}
	return bufPtr, locData, first, last, blockBits, ordBits, nil
}

func decodeV4BucketSuffixes(lowData, upperData []byte, rows int, hiBits, lowBits uint32, upperBitLen uint64) ([]uint64, error) {
	suffixes := make([]uint64, rows)
	maxHi := uint64(1) << hiBits
	var (
		hi         uint64
		rowIdx     int
		zerosSeen  uint64
		lowBitPos  uint64
		prevSuffix uint64
	)
	for bitPos := uint64(0); bitPos < upperBitLen; {
		byteVal := upperData[bitPos>>3]
		bitsInByte := uint64(8)
		if rem := upperBitLen - bitPos; rem < bitsInByte {
			bitsInByte = rem
		}
		if byteVal == 0 {
			hi += bitsInByte
			zerosSeen += bitsInByte
			bitPos += bitsInByte
			continue
		}
		for b := uint64(0); b < bitsInByte; b++ {
			if (byteVal>>b)&1 != 0 {
				if rowIdx >= rows {
					return nil, errors.New("transaction index: elias-fano upper bit count mismatch")
				}
				if hi >= maxHi {
					return nil, errors.New("transaction index: elias-fano upper value out of range")
				}
				lo := readBitPackedUint64(lowData, lowBitPos, lowBits)
				lowBitPos += uint64(lowBits)
				suffix := (hi << lowBits) | lo
				if rowIdx > 0 && suffix < prevSuffix {
					return nil, errors.New("transaction index: unsorted fingerprints")
				}
				suffixes[rowIdx] = suffix
				prevSuffix = suffix
				rowIdx++
			} else {
				hi++
				zerosSeen++
			}
		}
		bitPos += bitsInByte
	}
	if rowIdx != rows || zerosSeen != maxHi {
		return nil, errors.New("transaction index: elias-fano upper bit count mismatch")
	}
	return suffixes, nil
}

func (r *TransactionIndexRun) readEncodedV4Bucket(prefix uint32) ([]uint64, []byte, uint32, uint32, error) {
	start, end, err := r.bucketBounds(prefix)
	if err != nil || start == end {
		return nil, nil, 0, 0, err
	}
	return r.readEncodedV4BucketBounds(start, end)
}

func (r *TransactionIndexRun) readEncodedV4BucketBounds(start, end uint64) ([]uint64, []byte, uint32, uint32, error) {
	_, lowData, upperData, locData, rows, hiBits, lowBits, upperBitLen, blockBits, ordBits, err := r.readEncodedV4BucketHeaderAndValidate(start, end, false)
	if err != nil {
		return nil, nil, 0, 0, err
	}
	suffixes, err := decodeV4BucketSuffixes(lowData, upperData, rows, hiBits, lowBits, upperBitLen)
	if err != nil {
		return nil, nil, 0, 0, err
	}
	return suffixes, locData, blockBits, ordBits, nil
}

// TransactionIndexV4UpgradeProgress reports completion of one run during
// UpgradeTransactionIndexRunsV4Context.
type TransactionIndexV4UpgradeProgress struct {
	File        string
	StartBlock  uint64
	EndBlock    uint64
	Rows        uint64
	FromVersion uint32
	BytesBefore uint64
	BytesAfter  uint64
	Completed   int
	Total       int
	Elapsed     time.Duration
}

// TransactionIndexV4UpgradeOptions configures offline parallel V1/V2/V3 -> V4
// run upgrades.
type TransactionIndexV4UpgradeOptions struct {
	Workers  int
	DryRun   bool
	Progress func(TransactionIndexV4UpgradeProgress)
}

// TransactionIndexV4UpgradeRunResult describes one legacy run inspected or
// upgraded to V4.
type TransactionIndexV4UpgradeRunResult struct {
	File        string `json:"file"`
	StartBlock  uint64 `json:"start_block"`
	EndBlock    uint64 `json:"end_block"`
	Rows        uint64 `json:"rows"`
	FromVersion uint32 `json:"from_version"`
	ToVersion   uint32 `json:"to_version"`
	PrefixBits  uint32 `json:"prefix_bits"`
	BytesBefore uint64 `json:"bytes_before"`
	BytesAfter  uint64 `json:"bytes_after"`
}

// TransactionIndexV4UpgradeResult summarizes an offline tx-index V4 upgrade.
type TransactionIndexV4UpgradeResult struct {
	AncientDir        string                               `json:"ancient_dir"`
	DryRun            bool                                 `json:"dry_run"`
	TotalRuns         int                                  `json:"total_runs"`
	AlreadyV4Runs     int                                  `json:"already_v4_runs"`
	CandidateRuns     int                                  `json:"candidate_runs"`
	UpgradedRuns      int                                  `json:"upgraded_runs"`
	TotalRowsUpgraded uint64                               `json:"total_rows_upgraded"`
	BytesBefore       uint64                               `json:"bytes_before"`
	BytesAfter        uint64                               `json:"bytes_after"`
	ReclaimedBytes    uint64                               `json:"reclaimed_bytes"`
	Runs              []TransactionIndexV4UpgradeRunResult `json:"runs"`
	Elapsed           time.Duration                        `json:"-"`
}

// UpgradeTransactionIndexRunsV4Context upgrades every legacy (V1/V2/V3) run
// listed in ancientDir/tx-index/manifest.json in-place to V4 in parallel.
//
// Each legacy run is streamed bucket-by-bucket in O(1) RAM (preserving
// startBlock, endBlock, prefixBits, and exact row count) into a sibling temp
// file, fsynced, reopened and fully verified via VerifyContext, and atomically
// renamed into place followed by syncDir(runsDir). Because manifest.json does
// not record run version or file size, each run replacement is crash-safe and
// idempotent without mutating the manifest.
//
// Non-dry-run execution acquires an exclusive FLOCK on ancientDir/FLOCK (the
// same lock file used by NewFreezer) and rejects execution if a live gtron
// node or another freezer writer/reader holds the lock.
func UpgradeTransactionIndexRunsV4Context(ctx context.Context, ancientDir string, opts TransactionIndexV4UpgradeOptions) (TransactionIndexV4UpgradeResult, error) {
	started := time.Now()
	if ctx == nil {
		ctx = context.Background()
	}
	cleanDir := filepath.Clean(ancientDir)
	result := TransactionIndexV4UpgradeResult{
		AncientDir: cleanDir,
		DryRun:     opts.DryRun,
	}
	if err := ctx.Err(); err != nil {
		result.Elapsed = time.Since(started)
		return result, err
	}
	if ancientDir == "" {
		result.Elapsed = time.Since(started)
		return result, errors.New("transaction index v4 upgrade: ancient directory is required")
	}
	info, err := os.Lstat(cleanDir)
	if err != nil {
		result.Elapsed = time.Since(started)
		return result, fmt.Errorf("transaction index v4 upgrade: stat ancient directory %q: %w", cleanDir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		result.Elapsed = time.Since(started)
		return result, fmt.Errorf("transaction index v4 upgrade: %w", errSymlinkDatadir)
	}
	if !info.IsDir() {
		result.Elapsed = time.Since(started)
		return result, fmt.Errorf("transaction index v4 upgrade: %q is not a directory", cleanDir)
	}
	absDir, absErr := filepath.Abs(cleanDir)
	if absErr != nil {
		result.Elapsed = time.Since(started)
		return result, fmt.Errorf("transaction index v4 upgrade: resolve absolute ancient directory %q: %w", cleanDir, absErr)
	}
	cleanDir = absDir
	result.AncientDir = cleanDir

	if !opts.DryRun {
		if lookupOpenWritableFreezer(cleanDir) != nil {
			result.Elapsed = time.Since(started)
			return result, fmt.Errorf("transaction index v4 upgrade: ancient directory %q is open in-process (stop gtron before upgrading)", cleanDir)
		}
		flockPath := filepath.Join(cleanDir, "FLOCK")
		if fInfo, fErr := os.Lstat(flockPath); fErr == nil {
			if !fInfo.Mode().IsRegular() {
				result.Elapsed = time.Since(started)
				return result, fmt.Errorf("transaction index v4 upgrade: %q FLOCK is not a regular file", cleanDir)
			}
		} else if !errors.Is(fErr, os.ErrNotExist) {
			result.Elapsed = time.Since(started)
			return result, fmt.Errorf("transaction index v4 upgrade: stat FLOCK: %w", fErr)
		}
		lock := flock.New(flockPath)
		locked, lockErr := lock.TryLock()
		if lockErr != nil {
			result.Elapsed = time.Since(started)
			return result, fmt.Errorf("transaction index v4 upgrade: lock ancient directory: %w", lockErr)
		}
		if !locked {
			result.Elapsed = time.Since(started)
			return result, fmt.Errorf("transaction index v4 upgrade: ancient directory %q is locked (stop gtron before upgrading)", cleanDir)
		}
		defer func() {
			_ = lock.Unlock()
		}()
	}

	base := filepath.Join(cleanDir, transactionIndexDirectoryName)
	manifest, err := readTransactionIndexManifest(base)
	if errors.Is(err, os.ErrNotExist) {
		result.Elapsed = time.Since(started)
		return result, nil
	}
	if err != nil {
		result.Elapsed = time.Since(started)
		return result, err
	}
	if err := validateTransactionIndexManifestContext(ctx, manifest); err != nil {
		result.Elapsed = time.Since(started)
		return result, err
	}

	runsDir := filepath.Join(base, transactionIndexRunsDirectory)
	protected := protectedTransactionIndexRunNames(manifest.Runs)
	if !opts.DryRun {
		if err := cleanupTransactionIndexV4UpgradeTemps(runsDir, protected); err != nil {
			result.Elapsed = time.Since(started)
			return result, err
		}
	}

	type candidateRun struct {
		decl        transactionIndexManifestRun
		fromVersion uint32
		prefixBits  uint32
		bytesBefore uint64
	}
	result.TotalRuns = len(manifest.Runs)
	candidates := make([]candidateRun, 0, len(manifest.Runs))
	for _, decl := range manifest.Runs {
		if err := ctx.Err(); err != nil {
			result.Elapsed = time.Since(started)
			return result, err
		}
		runPath := filepath.Join(runsDir, decl.File)
		run, err := OpenTransactionIndexRun(runPath)
		if err != nil {
			result.Elapsed = time.Since(started)
			return result, fmt.Errorf("transaction index v4 upgrade: open run %q: %w", decl.File, err)
		}
		if run.StartBlock() != decl.StartBlock || run.EndBlock() != decl.EndBlock || run.Rows() != decl.Rows {
			_ = run.Close()
			result.Elapsed = time.Since(started)
			return result, fmt.Errorf("transaction index v4 upgrade: run %q metadata mismatch with manifest", decl.File)
		}
		ver := run.Version()
		prefixBits := run.PrefixBits()
		size := run.Size()
		if err := run.Close(); err != nil {
			result.Elapsed = time.Since(started)
			return result, fmt.Errorf("transaction index v4 upgrade: close inspected run %q: %w", decl.File, err)
		}
		if ver >= transactionIndexVersionV4 {
			result.AlreadyV4Runs++
			continue
		}
		candidates = append(candidates, candidateRun{
			decl:        decl,
			fromVersion: ver,
			prefixBits:  prefixBits,
			bytesBefore: size,
		})
	}

	result.CandidateRuns = len(candidates)
	result.Runs = make([]TransactionIndexV4UpgradeRunResult, len(candidates))
	for i, cand := range candidates {
		result.Runs[i] = TransactionIndexV4UpgradeRunResult{
			File:        cand.decl.File,
			StartBlock:  cand.decl.StartBlock,
			EndBlock:    cand.decl.EndBlock,
			Rows:        cand.decl.Rows,
			FromVersion: cand.fromVersion,
			ToVersion:   transactionIndexVersionV4,
			PrefixBits:  cand.prefixBits,
			BytesBefore: cand.bytesBefore,
		}
		result.BytesBefore += cand.bytesBefore
	}
	if opts.DryRun {
		result.Elapsed = time.Since(started)
		return result, nil
	}
	if len(candidates) == 0 {
		// Retry after a post-rename directory sync failure sees all runs
		// already at V4 (len(candidates) == 0). Complete the runs-directory
		// sync barrier before reporting success.
		if result.AlreadyV4Runs > 0 {
			if err := transactionIndexV4UpgradeSyncDir(runsDir); err != nil {
				result.Elapsed = time.Since(started)
				return result, fmt.Errorf("transaction index v4 upgrade: sync runs directory: %w", err)
			}
		}
		result.Elapsed = time.Since(started)
		return result, nil
	}

	workers := opts.Workers
	if workers <= 0 {
		workers = 4
	}
	if workers > len(candidates) {
		workers = len(candidates)
	}

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan int)
	upgradedFlags := make([]bool, len(candidates))
	var (
		wg         sync.WaitGroup
		errMu      sync.Mutex
		firstErr   error
		progressMu sync.Mutex
		completed  int
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil || (errors.Is(firstErr, context.Canceled) && !errors.Is(err, context.Canceled)) {
			firstErr = err
			cancel()
		}
		errMu.Unlock()
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if workCtx.Err() != nil {
					return
				}
				cand := candidates[idx]
				afterBytes, renamed, err := upgradeSingleTransactionIndexRunV4(workCtx, runsDir, cand.decl, protected)
				if renamed {
					result.Runs[idx].BytesAfter = afterBytes
					upgradedFlags[idx] = true
				}
				if err != nil {
					recordErr(err)
					return
				}
				progressMu.Lock()
				completed++
				doneCount := completed
				if opts.Progress != nil {
					opts.Progress(TransactionIndexV4UpgradeProgress{
						File:        cand.decl.File,
						StartBlock:  cand.decl.StartBlock,
						EndBlock:    cand.decl.EndBlock,
						Rows:        cand.decl.Rows,
						FromVersion: cand.fromVersion,
						BytesBefore: cand.bytesBefore,
						BytesAfter:  afterBytes,
						Completed:   doneCount,
						Total:       len(candidates),
						Elapsed:     time.Since(started),
					})
				}
				progressMu.Unlock()
			}
		}()
	}

enqueueLoop:
	for idx := range candidates {
		select {
		case <-workCtx.Done():
			break enqueueLoop
		case jobs <- idx:
		}
	}
	close(jobs)
	wg.Wait()

	// Recompute aggregate counters and filter result.Runs strictly to runs
	// atomically replaced on disk in deterministic order so len(result.Runs) ==
	// result.UpgradedRuns and BytesBefore - BytesAfter == ReclaimedBytes hold
	// even on partial failure, cancellation, or post-rename syncDir error.
	var upgradedBefore, upgradedAfter uint64
	upgradedRuns := make([]TransactionIndexV4UpgradeRunResult, 0, len(candidates))
	for i, done := range upgradedFlags {
		if !done {
			continue
		}
		runRes := result.Runs[i]
		upgradedRuns = append(upgradedRuns, runRes)
		result.UpgradedRuns++
		result.TotalRowsUpgraded += runRes.Rows
		upgradedBefore += runRes.BytesBefore
		upgradedAfter += runRes.BytesAfter
	}
	result.Runs = upgradedRuns
	result.BytesBefore = upgradedBefore
	result.BytesAfter = upgradedAfter
	if upgradedBefore > upgradedAfter {
		result.ReclaimedBytes = upgradedBefore - upgradedAfter
	}

	if firstErr == nil && ctx.Err() != nil {
		firstErr = ctx.Err()
	}
	if firstErr != nil {
		_ = cleanupTransactionIndexV4UpgradeTemps(runsDir, protected)
		result.Elapsed = time.Since(started)
		return result, firstErr
	}
	if err := transactionIndexV4UpgradeSyncDir(runsDir); err != nil {
		result.Elapsed = time.Since(started)
		return result, fmt.Errorf("transaction index v4 upgrade: sync runs directory: %w", err)
	}
	result.Elapsed = time.Since(started)
	return result, nil
}

func protectedTransactionIndexRunNames(runs []transactionIndexManifestRun) map[string]struct{} {
	protected := make(map[string]struct{}, len(runs)*2)
	for _, run := range runs {
		if run.File == "" {
			continue
		}
		protected[run.File] = struct{}{}
		protected[filepath.Base(run.File)] = struct{}{}
	}
	return protected
}

func protectedTransactionIndexStoreRunNames(store *TransactionIndexStore) map[string]struct{} {
	if store == nil {
		return nil
	}
	protected := protectedTransactionIndexRunNames(store.manifestRuns)
	for _, run := range store.runs {
		if run == nil {
			continue
		}
		base := filepath.Base(run.Path())
		if base != "" {
			protected[base] = struct{}{}
		}
	}
	return protected
}

func cleanupTransactionIndexV4UpgradeTemps(runsDir string, protected map[string]struct{}) error {
	entries, err := os.ReadDir(runsDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("transaction index v4 upgrade: read runs directory: %w", err)
	}
	removed := false
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, transactionIndexV4UpgradeTempPrefix) || !strings.HasSuffix(name, ".tmp") {
			continue
		}
		if entry.IsDir() {
			continue
		}
		if _, ok := protected[name]; ok {
			continue
		}
		if _, ok := protected[filepath.Base(name)]; ok {
			continue
		}
		if err := os.Remove(filepath.Join(runsDir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("transaction index v4 upgrade: remove stale temp %q: %w", name, err)
		}
		removed = true
	}
	if removed {
		if err := transactionIndexV4UpgradeSyncDir(runsDir); err != nil {
			return fmt.Errorf("transaction index v4 upgrade: sync runs directory after temp cleanup: %w", err)
		}
	}
	return nil
}

func upgradeSingleTransactionIndexRunV4(ctx context.Context, runsDir string, decl transactionIndexManifestRun, protected map[string]struct{}) (uint64, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	finalPath := filepath.Join(runsDir, decl.File)

	src, err := OpenTransactionIndexRun(finalPath)
	if err != nil {
		return 0, false, fmt.Errorf("upgrade run %q: open source: %w", decl.File, err)
	}
	srcClosed := false
	closeSrc := func() error {
		if srcClosed {
			return nil
		}
		srcClosed = true
		return src.Close()
	}
	defer func() {
		_ = closeSrc()
	}()

	if src.StartBlock() != decl.StartBlock || src.EndBlock() != decl.EndBlock || src.Rows() != decl.Rows {
		return 0, false, fmt.Errorf("upgrade run %q: source metadata mismatch with manifest", decl.File)
	}
	if src.Version() >= transactionIndexVersionV4 {
		return src.Size(), false, nil
	}

	prefixBits := src.PrefixBits()
	suffixBits := transactionIndexV4TotalFingerprintBits - prefixBits
	bucketCount := uint64(1) << prefixBits
	directoryBytes, ok := checkedMul(bucketCount+1, transactionIndexDirectoryEntryBytes)
	if !ok {
		return 0, false, fmt.Errorf("upgrade run %q: directory size overflow", decl.File)
	}
	dataOffset, ok := checkedAdd(uint64(transactionIndexHeaderSize), directoryBytes)
	if !ok {
		return 0, false, fmt.Errorf("upgrade run %q: data offset overflow", decl.File)
	}

	outFile, err := os.CreateTemp(runsDir, transactionIndexV4UpgradeTempPrefix+"*.tmp")
	if err != nil {
		return 0, false, fmt.Errorf("upgrade run %q: create temp file: %w", decl.File, err)
	}
	tmpPath := outFile.Name()
	tmpBase := filepath.Base(tmpPath)
	if _, isProtected := protected[tmpBase]; isProtected || tmpBase == decl.File || tmpBase == filepath.Base(decl.File) {
		_ = outFile.Close()
		return 0, false, fmt.Errorf("upgrade run %q: temp file %q collided with protected run", decl.File, tmpBase)
	}
	outClosed := false
	renamed := false
	defer func() {
		if !outClosed {
			_ = outFile.Close()
		}
		if !renamed {
			if _, isProtected := protected[tmpBase]; !isProtected {
				_ = os.Remove(tmpPath)
			}
		}
	}()

	if err := outFile.Truncate(int64(dataOffset)); err != nil {
		return 0, false, fmt.Errorf("upgrade run %q: reserve header/directory: %w", decl.File, err)
	}
	if _, err := outFile.Seek(int64(dataOffset), io.SeekStart); err != nil {
		return 0, false, fmt.Errorf("upgrade run %q: seek data region: %w", decl.File, err)
	}
	dataWriter := bufio.NewWriterSize(outFile, 4<<20)

	directory := make([]uint64, int(bucketCount+1))
	cursor := dataOffset
	var (
		suffixes    []uint64
		locations   []uint64
		bucketData  []byte
		writtenRows uint64
	)

	srcVersion := src.Version()
	for prefix := uint32(0); uint64(prefix) < bucketCount; prefix++ {
		if prefix&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return 0, false, err
			}
		}
		directory[prefix] = cursor
		bStart, bEnd, err := src.bucketBounds(prefix)
		if err != nil {
			return 0, false, fmt.Errorf("upgrade run %q bucket %d: %w", decl.File, prefix, err)
		}
		if bStart == bEnd {
			continue
		}
		suffixes = suffixes[:0]
		locations = locations[:0]
		if srcVersion == transactionIndexVersionV3 {
			bufPtr, fpData, locData, rows, blockBits, ordBits, err := src.readEncodedV3BucketBoundsPooled(bStart, bEnd)
			if err != nil {
				return 0, false, fmt.Errorf("upgrade run %q bucket %d: %w", decl.File, prefix, err)
			}
			v3SuffixBits := src.fingerprintBits
			if cap(suffixes) < rows {
				suffixes = make([]uint64, rows)
				locations = make([]uint64, rows)
			} else {
				suffixes = suffixes[:rows]
				locations = locations[:rows]
			}
			var bitPos uint64
			for i := 0; i < rows; i++ {
				v3Suffix := readBitPackedUint64(fpData, bitPos, v3SuffixBits)
				bitPos += uint64(v3SuffixBits)
				suffixes[i] = v3Suffix >> 16
				loc, err := src.decodeV3Location(locData, i, blockBits, ordBits)
				if err != nil {
					releaseTransactionIndexBucketBuf(bufPtr)
					return 0, false, fmt.Errorf("upgrade run %q bucket %d row %d: %w", decl.File, prefix, i, err)
				}
				locations[i] = loc
			}
			releaseTransactionIndexBucketBuf(bufPtr)
		} else {
			// V1 or V2 source: 64-bit routed fingerprint after prefixBits.
			bufPtr, fpData, locData, width, err := src.readEncodedBucketBoundsPooled(bStart, bEnd)
			if err != nil {
				return 0, false, fmt.Errorf("upgrade run %q bucket %d: %w", decl.File, prefix, err)
			}
			rows := len(fpData) / 8
			if cap(suffixes) < rows {
				suffixes = make([]uint64, rows)
				locations = make([]uint64, rows)
			} else {
				suffixes = suffixes[:rows]
				locations = locations[:rows]
			}
			shift := 16 + prefixBits
			for i := 0; i < rows; i++ {
				fp := binary.BigEndian.Uint64(fpData[i*8 : (i+1)*8])
				suffixes[i] = fp >> shift
				loc, err := src.decodeLocation(locData[i*width:(i+1)*width], width)
				if err != nil {
					releaseTransactionIndexBucketBuf(bufPtr)
					return 0, false, fmt.Errorf("upgrade run %q bucket %d row %d: %w", decl.File, prefix, i, err)
				}
				locations[i] = loc
			}
			releaseTransactionIndexBucketBuf(bufPtr)
		}
		bucketData, err = encodeV4Bucket(bucketData, suffixes, locations, src.StartBlock(), suffixBits)
		if err != nil {
			return 0, false, fmt.Errorf("upgrade run %q bucket %d encode v4: %w", decl.File, prefix, err)
		}
		if _, err := dataWriter.Write(bucketData); err != nil {
			return 0, false, fmt.Errorf("upgrade run %q bucket %d write: %w", decl.File, prefix, err)
		}
		cursor, ok = checkedAdd(cursor, uint64(len(bucketData)))
		if !ok || cursor > math.MaxInt64 {
			return 0, false, fmt.Errorf("upgrade run %q: file size overflow", decl.File)
		}
		writtenRows += uint64(len(suffixes))
	}
	if writtenRows != src.Rows() {
		return 0, false, fmt.Errorf("upgrade run %q: streamed %d rows, source declares %d", decl.File, writtenRows, src.Rows())
	}
	directory[bucketCount] = cursor
	if err := dataWriter.Flush(); err != nil {
		return 0, false, fmt.Errorf("upgrade run %q: flush data: %w", decl.File, err)
	}
	directoryData := make([]byte, len(directory)*8)
	for i, offset := range directory {
		binary.BigEndian.PutUint64(directoryData[i*8:(i+1)*8], offset)
	}
	if _, err := outFile.WriteAt(directoryData, int64(transactionIndexHeaderSize)); err != nil {
		return 0, false, fmt.Errorf("upgrade run %q: write directory: %w", decl.File, err)
	}

	header := make([]byte, transactionIndexHeaderSize)
	copy(header[:8], transactionIndexMagic)
	binary.BigEndian.PutUint32(header[8:12], transactionIndexVersionV4)
	binary.BigEndian.PutUint32(header[12:16], transactionIndexHeaderSize)
	binary.BigEndian.PutUint32(header[16:20], prefixBits)
	binary.BigEndian.PutUint32(header[20:24], suffixBits)
	binary.BigEndian.PutUint64(header[24:32], src.StartBlock())
	binary.BigEndian.PutUint64(header[32:40], src.EndBlock())
	binary.BigEndian.PutUint64(header[40:48], writtenRows)
	binary.BigEndian.PutUint64(header[48:56], uint64(transactionIndexHeaderSize))
	binary.BigEndian.PutUint64(header[56:64], bucketCount+1)
	binary.BigEndian.PutUint64(header[64:72], dataOffset)
	binary.BigEndian.PutUint64(header[72:80], cursor)
	binary.BigEndian.PutUint32(header[80:84], crc32.Checksum(directoryData, transactionIndexCRC))
	binary.BigEndian.PutUint32(header[84:88], crc32.Checksum(header[:84], transactionIndexCRC))
	if _, err := outFile.WriteAt(header, 0); err != nil {
		return 0, false, fmt.Errorf("upgrade run %q: write header: %w", decl.File, err)
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	if err := outFile.Sync(); err != nil {
		return 0, false, fmt.Errorf("upgrade run %q: fsync temp file: %w", decl.File, err)
	}
	if err := outFile.Close(); err != nil {
		return 0, false, fmt.Errorf("upgrade run %q: close temp file: %w", decl.File, err)
	}
	outClosed = true

	verified, err := OpenTransactionIndexRun(tmpPath)
	if err != nil {
		return 0, false, fmt.Errorf("upgrade run %q: reopen temp v4 run: %w", decl.File, err)
	}
	verifyErr := verified.VerifyContext(ctx)
	if verifyErr == nil {
		if verified.Version() != transactionIndexVersionV4 ||
			verified.StartBlock() != src.StartBlock() ||
			verified.EndBlock() != src.EndBlock() ||
			verified.PrefixBits() != prefixBits ||
			verified.Rows() != src.Rows() ||
			verified.Size() != cursor {
			verifyErr = fmt.Errorf("verified metadata mismatch: v=%d [%d,%d) prefix=%d rows=%d size=%d",
				verified.Version(), verified.StartBlock(), verified.EndBlock(), verified.PrefixBits(), verified.Rows(), verified.Size())
		}
	}
	closeVerifyErr := verified.Close()
	if verifyErr != nil {
		return 0, false, fmt.Errorf("upgrade run %q: verify v4 run: %w", decl.File, verifyErr)
	}
	if closeVerifyErr != nil {
		return 0, false, fmt.Errorf("upgrade run %q: close verified v4 run: %w", decl.File, closeVerifyErr)
	}

	if err := closeSrc(); err != nil {
		return 0, false, fmt.Errorf("upgrade run %q: close source run: %w", decl.File, err)
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return 0, false, fmt.Errorf("upgrade run %q: atomic rename: %w", decl.File, err)
	}
	renamed = true
	if err := transactionIndexV4UpgradeSyncDir(runsDir); err != nil {
		return cursor, true, fmt.Errorf("upgrade run %q: sync runs directory: %w", decl.File, err)
	}
	return cursor, true, nil
}
