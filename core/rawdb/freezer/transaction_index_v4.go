package freezer

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
)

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

