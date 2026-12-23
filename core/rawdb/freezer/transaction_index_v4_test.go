package freezer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

func buildOrderedV4TestEntries(count int, startBlock, span uint64, maxOrd uint64, salt byte) []TransactionIndexEntry {
	entries := make([]TransactionIndexEntry, count)
	var seed [32]byte
	seed[0] = salt
	for i := range entries {
		binary.BigEndian.PutUint64(seed[1:9], uint64(i))
		h := sha256.Sum256(seed[:])
		block := startBlock + (uint64(i)*37)%span
		ord := uint64(i) % maxOrd
		entries[i] = TransactionIndexEntry{
			Hash:     h,
			Location: transactionLocationMarker | (block << transactionLocationOrdinalBits) | ord,
		}
	}
	sort.Slice(entries, func(i, j int) bool {
		return bytes.Compare(entries[i].Hash[:], entries[j].Hash[:]) < 0
	})
	return entries
}

// buildV1RunForTest converts a freshly built V2 run into a valid V1 run on disk.
func buildV1RunForTest(t *testing.T, path string, opts TransactionIndexBuildOptions) TransactionIndexBuildResult {
	t.Helper()
	res, err := buildTransactionIndexRunWithVersion(path, opts, transactionIndexVersionV2)
	if err != nil {
		t.Fatalf("build V2 base for V1 conversion: %v", err)
	}
	v2Run, err := OpenTransactionIndexRun(path)
	if err != nil {
		t.Fatalf("open V2 base: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		_ = v2Run.Close()
		t.Fatalf("read V2 base: %v", err)
	}
	dirOffset := binary.BigEndian.Uint64(raw[48:56])
	dirEntries := binary.BigEndian.Uint64(raw[56:64])
	dataOffset := binary.BigEndian.Uint64(raw[64:72])
	var out bytes.Buffer
	out.Write(raw[:dataOffset])
	newDir := make([]uint64, dirEntries)
	for i := uint64(0); i+1 < dirEntries; i++ {
		newDir[i] = uint64(out.Len())
		start := binary.BigEndian.Uint64(raw[dirOffset+i*8 : dirOffset+(i+1)*8])
		end := binary.BigEndian.Uint64(raw[dirOffset+(i+1)*8 : dirOffset+(i+2)*8])
		if end == start {
			continue
		}
		fpData, locData, width, err := v2Run.readEncodedBucketBounds(start, end)
		if err != nil {
			_ = v2Run.Close()
			t.Fatalf("read V2 bucket %d: %v", i, err)
		}
		rows := len(fpData) / 8
		loc8 := make([]byte, rows*8)
		for r := 0; r < rows; r++ {
			loc, err := v2Run.decodeLocation(locData[r*width:(r+1)*width], width)
			if err != nil {
				_ = v2Run.Close()
				t.Fatalf("decode V2 location: %v", err)
			}
			binary.BigEndian.PutUint64(loc8[r*8:(r+1)*8], loc)
		}
		var bhdr [transactionIndexBucketHeaderSize]byte
		binary.BigEndian.PutUint32(bhdr[0:4], uint32(rows))
		binary.BigEndian.PutUint32(bhdr[4:8], crc32.Checksum(fpData, transactionIndexCRC))
		binary.BigEndian.PutUint32(bhdr[8:12], crc32.Checksum(loc8, transactionIndexCRC))
		binary.BigEndian.PutUint32(bhdr[12:16], crc32.Checksum(bhdr[:12], transactionIndexCRC))
		out.Write(bhdr[:])
		out.Write(fpData)
		out.Write(loc8)
	}
	_ = v2Run.Close()
	newDir[dirEntries-1] = uint64(out.Len())
	v1Bytes := out.Bytes()
	for i, off := range newDir {
		binary.BigEndian.PutUint64(v1Bytes[dirOffset+uint64(i)*8:dirOffset+uint64(i+1)*8], off)
	}
	binary.BigEndian.PutUint32(v1Bytes[8:12], 1)
	binary.BigEndian.PutUint64(v1Bytes[72:80], uint64(len(v1Bytes)))
	binary.BigEndian.PutUint32(v1Bytes[80:84], crc32.Checksum(v1Bytes[dirOffset:dataOffset], transactionIndexCRC))
	binary.BigEndian.PutUint32(v1Bytes[84:88], crc32.Checksum(v1Bytes[:84], transactionIndexCRC))
	if err := os.WriteFile(path, v1Bytes, 0o644); err != nil {
		t.Fatalf("write V1 run: %v", err)
	}
	res.FileBytes = uint64(len(v1Bytes))
	return res
}

func TestTransactionIndexV4PrefixSuffixAndRoute(t *testing.T) {
	var hash [32]byte
	copy(hash[:8], []byte{0xab, 0xcd, 0xef, 0x12, 0x34, 0x56, 0x78, 0x9a})
	wantTop48 := uint64(0xabcdef123456) << 16

	for _, prefixBits := range []uint32{8, 12, 16, 20, 24} {
		prefix, suffix := transactionIndexV4PrefixSuffix(hash, prefixBits)
		fp := (suffix << 16) << prefixBits
		high, next := transactionIndexRoute(prefix, fp, prefixBits)
		if high != wantTop48 {
			t.Fatalf("prefixBits=%d reconstructed high=%#016x, want %#016x", prefixBits, high, wantTop48)
		}
		if next != 0 {
			t.Fatalf("prefixBits=%d reconstructed next=%#016x, want 0", prefixBits, next)
		}
		reHash := syntheticTransactionIndexRouteHash(high, next, 0)
		for _, targetPrefixBits := range []uint32{8, 12, 16, 20, 24} {
			gotP, gotS := transactionIndexV4PrefixSuffix(reHash, targetPrefixBits)
			wantP, wantS := transactionIndexV4PrefixSuffix(hash, targetPrefixBits)
			if gotP != wantP || gotS != wantS {
				t.Fatalf("rebucket %d->%d got (%#x,%#x), want (%#x,%#x)",
					prefixBits, targetPrefixBits, gotP, gotS, wantP, wantS)
			}
		}
	}
}

func TestTransactionIndexV4Select0AndBitHelpers(t *testing.T) {
	for _, tc := range []struct {
		name string
		hi   []uint64
		bits uint32
	}{
		{name: "single_zero", hi: []uint64{0}, bits: 0},
		{name: "two_zeros", hi: []uint64{0, 0}, bits: 1},
		{name: "two_ones", hi: []uint64{1, 1}, bits: 1},
		{name: "two_split", hi: []uint64{0, 1}, bits: 1},
		{name: "word_boundary_64", hi: func() []uint64 {
			s := make([]uint64, 65)
			for i := range s {
				s[i] = uint64(i % 64)
			}
			sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
			return s
		}(), bits: 6},
		{name: "long_run_spanning_words", hi: func() []uint64 {
			s := make([]uint64, 300)
			for i := 0; i < 150; i++ {
				s[i] = 3
			}
			for i := 150; i < 300; i++ {
				s[i] = 250
			}
			return s
		}(), bits: 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := uint64(len(tc.hi))
			upperZeros := uint64(1) << tc.bits
			upperBitLen := rows + upperZeros
			upperData := make([]byte, (upperBitLen+7)/8)
			for i, h := range tc.hi {
				bitPos := uint64(i) + h
				upperData[bitPos>>3] |= 1 << uint(bitPos&7)
			}
			if !checkV4UpperTrailingBits(upperData, upperBitLen) {
				t.Fatalf("valid upper bitset rejected by checkV4UpperTrailingBits")
			}
			if got := countV4UpperOnes(upperData); got != rows {
				t.Fatalf("countV4UpperOnes=%d, want %d", got, rows)
			}
			for targetHi := uint64(0); targetHi < upperZeros; targetHi++ {
				startBit, ok := select0V4Upper(upperData, upperBitLen, targetHi)
				if !ok {
					t.Fatalf("select0(%d) failed", targetHi)
				}
				firstIdx := startBit - targetHi
				runLen := countV4UpperConsecutiveOnes(upperData, upperBitLen, startBit)
				var wantFirst, wantCount uint64
				wantFirst = rows
				for i, h := range tc.hi {
					if h == targetHi {
						if wantFirst == rows {
							wantFirst = uint64(i)
						}
						wantCount++
					}
				}
				if runLen != wantCount {
					t.Fatalf("targetHi=%d runLen=%d, want %d", targetHi, runLen, wantCount)
				}
				if wantCount > 0 && firstIdx != wantFirst {
					t.Fatalf("targetHi=%d firstIdx=%d, want %d", targetHi, firstIdx, wantFirst)
				}
			}
			// Rank past upperZeros must fail closed.
			if _, ok := select0V4Upper(upperData, upperBitLen, upperZeros+1); ok {
				t.Fatalf("select0 accepted out-of-range rank %d", upperZeros+1)
			}
		})
	}
}

func TestTransactionIndexV4RoundTripAllPrefixWidthsAndBucketSizes(t *testing.T) {
	for _, prefixBits := range []uint32{8, 12, 16, 20, 24} {
		t.Run("prefix_"+string(rune('A'+prefixBits-8)), func(t *testing.T) {
			suffixBits := transactionIndexV4TotalFingerprintBits - prefixBits
			// Pack controlled bucket row counts into distinct prefixes.
			counts := []int{1, 2, 3, 7, 8, 15, 16, 63, 64, 65, 130}
			startBlock := uint64(75_000_000)
			endBlock := startBlock + 65_536
			var entries []TransactionIndexEntry
			var expectedPayloadBytes uint64
			for pIdx, cnt := range counts {
				prefix := uint32(pIdx + 1)
				for r := 0; r < cnt; r++ {
					var h [32]byte
					// Spread suffixes monotonically across the full suffixBits space.
					suffix := (uint64(r) * ((uint64(1) << suffixBits) / uint64(cnt+1)))
					if r == cnt-1 {
						suffix = (uint64(1) << suffixBits) - 1
					}
					high := (uint64(prefix) << (64 - prefixBits)) | (suffix << 16) | uint64(r&0xffff)
					binary.BigEndian.PutUint64(h[:8], high)
					binary.BigEndian.PutUint64(h[24:], uint64(r))
					relBlock := uint64((pIdx*100 + r*13) % 65_536)
					ord := uint64(r % 256)
					loc := transactionLocationMarker | ((startBlock + relBlock) << transactionLocationOrdinalBits) | ord
					entries = append(entries, TransactionIndexEntry{Hash: h, Location: loc})
				}
				_, _, lowBytes, _, upperBytes, ok := transactionIndexV4EFParams(uint64(cnt), suffixBits)
				if !ok {
					t.Fatalf("ef params failed for cnt=%d suffixBits=%d", cnt, suffixBits)
				}
				var maxRel, maxOrd uint64
				for r := 0; r < cnt; r++ {
					relBlock := uint64((pIdx*100 + r*13) % 65_536)
					ord := uint64(r % 256)
					if relBlock > maxRel {
						maxRel = relBlock
					}
					if ord > maxOrd {
						maxOrd = ord
					}
				}
				locBytes, _ := bitPackedBytes(uint64(cnt), uint32(bitsLen64ForTest(maxRel))+uint32(bitsLen64ForTest(maxOrd)))
				expectedPayloadBytes += transactionIndexV3BucketHeaderSize + lowBytes + upperBytes + locBytes
			}
			sort.Slice(entries, func(i, j int) bool {
				return bytes.Compare(entries[i].Hash[:], entries[j].Hash[:]) < 0
			})

			path := filepath.Join(t.TempDir(), "v4.gtxi")
			res, err := BuildTransactionIndexRun(path, TransactionIndexBuildOptions{
				PrefixBits: prefixBits,
				StartBlock: startBlock,
				EndBlock:   endBlock,
				Iterate:    transactionIndexTestIterator(entries),
			})
			if err != nil {
				t.Fatalf("build V4 prefixBits=%d: %v", prefixBits, err)
			}
			wantFileBytes := uint64(transactionIndexHeaderSize) + ((uint64(1)<<prefixBits)+1)*8 + expectedPayloadBytes
			if res.FileBytes != wantFileBytes {
				t.Fatalf("prefixBits=%d fileBytes=%d, want exact %d", prefixBits, res.FileBytes, wantFileBytes)
			}

			run, err := OpenTransactionIndexRun(path)
			if err != nil {
				t.Fatalf("open V4: %v", err)
			}
			defer run.Close()
			if run.Version() != transactionIndexVersionV4 || run.fingerprintBits != suffixBits || run.Rows() != uint64(len(entries)) {
				t.Fatalf("metadata version=%d fpBits=%d rows=%d", run.Version(), run.fingerprintBits, run.Rows())
			}
			if err := run.Verify(); err != nil {
				t.Fatalf("verify V4: %v", err)
			}

			checkLookups := func(label string) {
				for i, e := range entries {
					got, err := run.Candidates(e.Hash)
					if err != nil {
						t.Fatalf("%s entry %d err: %v", label, i, err)
					}
					if len(got) != 1 || got[0] != e.Location {
						t.Fatalf("%s entry %d got=%v, want [%d]", label, i, got, e.Location)
					}
				}
				// Flip bit 47 (LSB of byte 5) -> must miss.
				miss := entries[0].Hash
				miss[5] ^= 0x01
				if got, err := run.Candidates(miss); err != nil || len(got) != 0 {
					t.Fatalf("%s miss bit47 got=%v err=%v", label, got, err)
				}
				// Empty bucket miss.
				var emptyHash [32]byte
				emptyHash[0] = 0xff
				if got, err := run.Candidates(emptyHash); err != nil || len(got) != 0 {
					t.Fatalf("%s empty bucket got=%v err=%v", label, got, err)
				}
			}
			checkLookups("mmap")
			if run.mmapData != nil {
				if err := munmapTransactionIndexFile(run.mmapData); err != nil {
					t.Fatalf("munmap: %v", err)
				}
				run.mmapData = nil
				checkLookups("pread")
			}
		})
	}
}

func bitsLen64ForTest(x uint64) int {
	n := 0
	for x > 0 {
		n++
		x >>= 1
	}
	return n
}

func TestTransactionIndexV4LocationEdgesAndDuplicateSuffixes(t *testing.T) {
	t.Run("zero_width_location_block0_ord0", func(t *testing.T) {
		var e TransactionIndexEntry
		e.Hash[0] = 0x11
		e.Hash[5] = 0x22
		e.Location = transactionLocationMarker | (uint64(500) << transactionLocationOrdinalBits) | 0
		path := filepath.Join(t.TempDir(), "zero_loc.gtxi")
		if _, err := BuildTransactionIndexRun(path, TransactionIndexBuildOptions{
			PrefixBits: 8,
			StartBlock: 500,
			EndBlock:   600,
			Iterate:    transactionIndexTestIterator([]TransactionIndexEntry{e}),
		}); err != nil {
			t.Fatal(err)
		}
		run, err := OpenTransactionIndexRun(path)
		if err != nil {
			t.Fatal(err)
		}
		defer run.Close()
		_, locData, blockBits, ordBits, err := run.readEncodedV4Bucket(0x11)
		if err != nil || blockBits != 0 || ordBits != 0 || len(locData) != 0 {
			t.Fatalf("zero loc bucket blockBits=%d ordBits=%d len(locData)=%d err=%v", blockBits, ordBits, len(locData), err)
		}
		if err := run.Verify(); err != nil {
			t.Fatal(err)
		}
		got, err := run.Candidates(e.Hash)
		if err != nil || !reflect.DeepEqual(got, []uint64{e.Location}) {
			t.Fatalf("got=%v err=%v, want [%d]", got, err, e.Location)
		}
	})

	t.Run("max_packed_and_raw_fallback", func(t *testing.T) {
		for _, useRaw := range []bool{false, true} {
			start := uint64(100)
			end := start + (uint64(1) << 46) + 10
			var entries [3]TransactionIndexEntry
			for i := range entries {
				entries[i].Hash[0] = 0x2a
				entries[i].Hash[5] = byte(i + 1)
			}
			if useRaw {
				entries[0].Location = start + 1
				entries[1].Location = transactionLocationMarker | ((start + 5) << transactionLocationOrdinalBits) | 9
				entries[2].Location = transactionLocationMarker | ((end - 1) << transactionLocationOrdinalBits) | 65535
			} else {
				entries[0].Location = transactionLocationMarker | (start << transactionLocationOrdinalBits) | 0
				entries[1].Location = transactionLocationMarker | ((start + 123456) << transactionLocationOrdinalBits) | 512
				entries[2].Location = transactionLocationMarker | ((end - 1) << transactionLocationOrdinalBits) | 65535
			}
			path := filepath.Join(t.TempDir(), "edge.gtxi")
			if _, err := BuildTransactionIndexRun(path, TransactionIndexBuildOptions{
				PrefixBits: 8,
				StartBlock: start,
				EndBlock:   end,
				Iterate:    transactionIndexTestIterator(entries[:]),
			}); err != nil {
				t.Fatalf("raw=%t build: %v", useRaw, err)
			}
			run, err := OpenTransactionIndexRun(path)
			if err != nil {
				t.Fatalf("raw=%t open: %v", useRaw, err)
			}
			_, _, blockBits, ordBits, err := run.readEncodedV4Bucket(0x2a)
			if err != nil {
				run.Close()
				t.Fatalf("raw=%t readEncodedV4Bucket: %v", useRaw, err)
			}
			if useRaw && (ordBits != transactionIndexV3RawLocationOrdBits || blockBits != 0) {
				run.Close()
				t.Fatalf("raw fallback got (%d,%d), want (0,31)", blockBits, ordBits)
			}
			if !useRaw && (blockBits != 47 || ordBits != 16) {
				run.Close()
				t.Fatalf("max packed got (%d,%d), want (47,16)", blockBits, ordBits)
			}
			if err := run.Verify(); err != nil {
				run.Close()
				t.Fatalf("raw=%t verify: %v", useRaw, err)
			}
			for _, e := range entries {
				got, err := run.Candidates(e.Hash)
				if err != nil || !reflect.DeepEqual(got, []uint64{e.Location}) {
					run.Close()
					t.Fatalf("raw=%t got=%v err=%v, want [%d]", useRaw, got, err, e.Location)
				}
			}
			run.Close()
		}
	})

	t.Run("thousand_identical_zero_and_max_suffixes", func(t *testing.T) {
		for _, suffixByte := range []byte{0x00, 0x7f, 0xff} {
			const count = 1000
			entries := make([]TransactionIndexEntry, count)
			wantLocs := make([]uint64, count)
			for i := 0; i < count; i++ {
				entries[i].Hash[0] = 0x55
				for b := 1; b < 6; b++ {
					entries[i].Hash[b] = suffixByte
				}
				// Differ only in bytes 6..7 (outside 48-bit fingerprint).
				binary.BigEndian.PutUint16(entries[i].Hash[6:8], uint16(i))
				loc := transactionLocationMarker | (uint64(1000+i) << transactionLocationOrdinalBits) | uint64(i%10)
				entries[i].Location = loc
				wantLocs[i] = loc
			}
			path := filepath.Join(t.TempDir(), "dup.gtxi")
			if _, err := BuildTransactionIndexRun(path, TransactionIndexBuildOptions{
				PrefixBits: 8,
				StartBlock: 1000,
				EndBlock:   3000,
				Iterate:    transactionIndexTestIterator(entries),
			}); err != nil {
				t.Fatalf("suffixByte=%#x build: %v", suffixByte, err)
			}
			run, err := OpenTransactionIndexRun(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := run.Verify(); err != nil {
				run.Close()
				t.Fatalf("suffixByte=%#x verify: %v", suffixByte, err)
			}
			got, err := run.Candidates(entries[0].Hash)
			if err != nil || !reflect.DeepEqual(got, wantLocs) {
				run.Close()
				t.Fatalf("suffixByte=%#x got %d locs err=%v, want %d", suffixByte, len(got), err, len(wantLocs))
			}
			miss := entries[0].Hash
			miss[5] ^= 0x01
			if gotMiss, err := run.Candidates(miss); err != nil || len(gotMiss) != 0 {
				run.Close()
				t.Fatalf("suffixByte=%#x miss got=%v err=%v", suffixByte, gotMiss, err)
			}
			run.Close()
		}
	})
}

func TestTransactionIndexV4FailClosedCorruptions(t *testing.T) {
	// Build a baseline V4 run with one bucket of 5 entries (hiBits=2, lowBits=38,
	// upperBitLen=5+4=9 -> 2 bytes, sentinel bit is bit 0 of byte 1, padding bits 1..7 of byte 1).
	buildBaseline := func(t *testing.T) (string, []TransactionIndexEntry, uint64, uint64) {
		t.Helper()
		entries := make([]TransactionIndexEntry, 5)
		for i := range entries {
			entries[i].Hash[0] = 0x33
			// Distinct high bits (top 2 bits of byte 1) and low bits.
			entries[i].Hash[1] = byte(i/2) << 6
			entries[i].Hash[5] = byte(i + 1)
			entries[i].Location = transactionLocationMarker | (uint64(100+i) << transactionLocationOrdinalBits) | uint64(i+1)
		}
		path := filepath.Join(t.TempDir(), "base.gtxi")
		if _, err := BuildTransactionIndexRun(path, TransactionIndexBuildOptions{
			PrefixBits: 8,
			StartBlock: 100,
			EndBlock:   200,
			Iterate:    transactionIndexTestIterator(entries),
		}); err != nil {
			t.Fatal(err)
		}
		run, err := OpenTransactionIndexRun(path)
		if err != nil {
			t.Fatal(err)
		}
		bStart, bEnd, err := run.bucketBounds(0x33)
		if err != nil {
			run.Close()
			t.Fatal(err)
		}
		run.Close()
		return path, entries, bStart, bEnd
	}

	writeModified := func(t *testing.T, basePath string, mutate func([]byte) []byte) string {
		t.Helper()
		raw, err := os.ReadFile(basePath)
		if err != nil {
			t.Fatal(err)
		}
		out := mutate(append([]byte(nil), raw...))
		p := filepath.Join(t.TempDir(), "mutated.gtxi")
		if err := os.WriteFile(p, out, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}

	recomputeHeaderCRCs := func(raw []byte) {
		dirOff := binary.BigEndian.Uint64(raw[48:56])
		dataOff := binary.BigEndian.Uint64(raw[64:72])
		binary.BigEndian.PutUint32(raw[80:84], crc32.Checksum(raw[dirOff:dataOff], transactionIndexCRC))
		binary.BigEndian.PutUint32(raw[84:88], crc32.Checksum(raw[:84], transactionIndexCRC))
	}

	basePath, entries, bStart, bEnd := buildBaseline(t)

	// 1. Header corruptions must fail OpenTransactionIndexRun.
	headerCases := []struct {
		name   string
		mutate func([]byte) []byte
	}{
		{
			name: "unsupported_version_5",
			mutate: func(raw []byte) []byte {
				binary.BigEndian.PutUint32(raw[8:12], 5)
				recomputeHeaderCRCs(raw)
				return raw
			},
		},
		{
			name: "wrong_fpBits_v3_width",
			mutate: func(raw []byte) []byte {
				binary.BigEndian.PutUint32(raw[20:24], 56) // 64 - 8 instead of 48 - 8
				recomputeHeaderCRCs(raw)
				return raw
			},
		},
		{
			name: "wrong_fpBits_64",
			mutate: func(raw []byte) []byte {
				binary.BigEndian.PutUint32(raw[20:24], 64)
				recomputeHeaderCRCs(raw)
				return raw
			},
		},
		{
			name: "nonzero_reserved_header",
			mutate: func(raw []byte) []byte {
				raw[88] = 1
				return raw
			},
		},
		{
			name: "prefixBits_too_small",
			mutate: func(raw []byte) []byte {
				binary.BigEndian.PutUint32(raw[16:20], 7)
				binary.BigEndian.PutUint32(raw[20:24], 41)
				recomputeHeaderCRCs(raw)
				return raw
			},
		},
		{
			name: "prefixBits_too_large",
			mutate: func(raw []byte) []byte {
				binary.BigEndian.PutUint32(raw[16:20], 25)
				binary.BigEndian.PutUint32(raw[20:24], 23)
				recomputeHeaderCRCs(raw)
				return raw
			},
		},
	}
	for _, tc := range headerCases {
		t.Run("header_"+tc.name, func(t *testing.T) {
			p := writeModified(t, basePath, tc.mutate)
			if run, err := OpenTransactionIndexRun(p); err == nil {
				run.Close()
				t.Fatalf("expected OpenTransactionIndexRun to reject %s", tc.name)
			}
		})
	}

	// 2. Bucket CRC flip at every region (meta, crc, lowData, upperData, locData).
	for _, offset := range []uint64{bStart, bStart + 4, bStart + 8, bEnd - 1} {
		t.Run("bad_crc", func(t *testing.T) {
			p := writeModified(t, basePath, func(raw []byte) []byte {
				raw[offset] ^= 0x01
				return raw
			})
			run, err := OpenTransactionIndexRun(p)
			if err != nil {
				t.Fatal(err)
			}
			defer run.Close()
			if _, err := run.Candidates(entries[0].Hash); err == nil {
				t.Fatalf("Candidates accepted bad CRC at offset %d", offset)
			}
			if err := run.Verify(); err == nil {
				t.Fatalf("Verify accepted bad CRC at offset %d", offset)
			}
		})
	}

	// Compute layout offsets inside bucket for forged-CRC tests.
	const rows = 5
	const suffixBits = 40
	_, lowBits, lowBytes, upperBitLen, upperBytes, _ := transactionIndexV4EFParams(rows, suffixBits)
	lowOff := bStart + transactionIndexV3BucketHeaderSize
	upperOff := lowOff + lowBytes
	locOff := upperOff + upperBytes

	recomputeBucketCRC := func(raw []byte, start, end uint64) {
		binary.BigEndian.PutUint32(raw[start+4:start+8], transactionIndexV3BucketCRC(raw[start:start+4], raw[start+8:end]))
	}

	forgedCases := []struct {
		name      string
		queryHash [32]byte
		mutate    func([]byte) []byte
	}{
		{
			name:      "rows_zero",
			queryHash: entries[0].Hash,
			mutate: func(raw []byte) []byte {
				meta := binary.BigEndian.Uint32(raw[bStart : bStart+4])
				meta &^= transactionIndexV3RowsMask
				binary.BigEndian.PutUint32(raw[bStart:bStart+4], meta)
				recomputeBucketCRC(raw, bStart, bEnd)
				return raw
			},
		},
		{
			name:      "invalid_ordBits_17",
			queryHash: entries[0].Hash,
			mutate: func(raw []byte) []byte {
				meta := uint32(rows) | (uint32(17) << 21) | (uint32(3) << 26)
				binary.BigEndian.PutUint32(raw[bStart:bStart+4], meta)
				recomputeBucketCRC(raw, bStart, bEnd)
				return raw
			},
		},
		{
			name:      "invalid_rawLoc_with_nonzero_blockBits",
			queryHash: entries[0].Hash,
			mutate: func(raw []byte) []byte {
				meta := uint32(rows) | (transactionIndexV3RawLocationOrdBits << 21) | (uint32(1) << 26)
				binary.BigEndian.PutUint32(raw[bStart:bStart+4], meta)
				recomputeBucketCRC(raw, bStart, bEnd)
				return raw
			},
		},
		{
			name:      "invalid_blockBits_48",
			queryHash: entries[0].Hash,
			mutate: func(raw []byte) []byte {
				meta := uint32(rows) | (uint32(3) << 21) | (uint32(48) << 26)
				binary.BigEndian.PutUint32(raw[bStart:bStart+4], meta)
				recomputeBucketCRC(raw, bStart, bEnd)
				return raw
			},
		},
		{
			name:      "nonzero_lowData_padding",
			queryHash: entries[0].Hash,
			mutate: func(raw []byte) []byte {
				// 5 * 38 = 190 bits -> 24 bytes, low 2 bits of byte 23 are padding.
				raw[lowOff+lowBytes-1] |= 0x01
				recomputeBucketCRC(raw, bStart, bEnd)
				return raw
			},
		},
		{
			name:      "nonzero_upperData_padding",
			queryHash: entries[0].Hash,
			mutate: func(raw []byte) []byte {
				// upperBitLen = 9 -> byte 1 bit 7 is unused padding.
				raw[upperOff+upperBytes-1] |= 0x80
				recomputeBucketCRC(raw, bStart, bEnd)
				return raw
			},
		},
		{
			name:      "nonzero_upperData_sentinel_bit",
			queryHash: entries[0].Hash,
			mutate: func(raw []byte) []byte {
				// upperBitLen = 9 -> bit 8 (byte 1 bit 0) is sentinel upperBitLen-1.
				raw[upperOff+upperBytes-1] |= 0x01
				recomputeBucketCRC(raw, bStart, bEnd)
				return raw
			},
		},
		{
			name:      "upperData_too_few_ones",
			queryHash: entries[0].Hash,
			mutate: func(raw []byte) []byte {
				// Clear one 1-bit in byte 0 while keeping trailing/sentinel bits zero.
				raw[upperOff] &= raw[upperOff] - 1
				recomputeBucketCRC(raw, bStart, bEnd)
				return raw
			},
		},
		{
			name:      "upperData_too_many_ones",
			queryHash: entries[0].Hash,
			mutate: func(raw []byte) []byte {
				// Set an extra 1-bit in byte 0 (still < upperBitLen-1=8).
				raw[upperOff] |= ^raw[upperOff] & (raw[upperOff] + 1)
				recomputeBucketCRC(raw, bStart, bEnd)
				return raw
			},
		},
		{
			name:      "unsorted_lowData_within_same_hi_group",
			queryHash: entries[0].Hash,
			mutate: func(raw []byte) []byte {
				// entries[0] and entries[1] both have hi == 0; swap their low values so low[0] > low[1].
				lo0 := readBitPackedUint64(raw[lowOff:lowOff+lowBytes], 0, lowBits)
				lo1 := readBitPackedUint64(raw[lowOff:lowOff+lowBytes], uint64(lowBits), lowBits)
				lo2 := readBitPackedUint64(raw[lowOff:lowOff+lowBytes], 2*uint64(lowBits), lowBits)
				lo3 := readBitPackedUint64(raw[lowOff:lowOff+lowBytes], 3*uint64(lowBits), lowBits)
				lo4 := readBitPackedUint64(raw[lowOff:lowOff+lowBytes], 4*uint64(lowBits), lowBits)
				clear(raw[lowOff : lowOff+lowBytes])
				for i, v := range []uint64{lo1, lo0, lo2, lo3, lo4} {
					writeBitPackedUint64(raw[lowOff:lowOff+lowBytes], uint64(i)*uint64(lowBits), lowBits, v)
				}
				recomputeBucketCRC(raw, bStart, bEnd)
				return raw
			},
		},
		{
			name:      "nonzero_locData_padding",
			queryHash: entries[0].Hash,
			mutate: func(raw []byte) []byte {
				// blockBits=3, ordBits=3 -> 5*6 = 30 bits -> 4 bytes, low 2 bits of byte 3 are padding.
				raw[bEnd-1] |= 0x01
				recomputeBucketCRC(raw, bStart, bEnd)
				return raw
			},
		},
		{
			name:      "overlong_bucket_span",
			queryHash: entries[0].Hash,
			mutate: func(raw []byte) []byte {
				raw = append(raw, 0x00)
				newEnd := uint64(len(raw))
				dirOff := binary.BigEndian.Uint64(raw[48:56])
				dirEntries := binary.BigEndian.Uint64(raw[56:64])
				for i := uint64(0x33) + 1; i < dirEntries; i++ {
					binary.BigEndian.PutUint64(raw[dirOff+i*8:dirOff+(i+1)*8], newEnd)
				}
				binary.BigEndian.PutUint64(raw[72:80], newEnd)
				recomputeBucketCRC(raw, bStart, newEnd)
				recomputeHeaderCRCs(raw)
				return raw
			},
		},
		{
			name:      "out_of_range_relative_location",
			queryHash: entries[0].Hash,
			mutate: func(raw []byte) []byte {
				// Lower endBlock to 101 so entries[4] (relBlock=4 -> block 104) is out of range!
				binary.BigEndian.PutUint64(raw[32:40], 101)
				recomputeHeaderCRCs(raw)
				return raw
			},
		},
	}

	_ = upperBitLen
	_ = locOff

	for _, tc := range forgedCases {
		t.Run("forged_"+tc.name, func(t *testing.T) {
			p := writeModified(t, basePath, tc.mutate)
			run, err := OpenTransactionIndexRun(p)
			if err != nil {
				// Open rejection is also valid fail-closed behavior.
				return
			}
			defer run.Close()
			if err := run.Verify(); err == nil {
				t.Fatalf("Verify accepted forged corruption %s", tc.name)
			}
			if tc.name != "out_of_range_relative_location" {
				if _, err := run.Candidates(tc.queryHash); err == nil {
					t.Fatalf("Candidates accepted forged corruption %s", tc.name)
				}
			} else {
				if _, err := run.Candidates(entries[4].Hash); err == nil {
					t.Fatalf("Candidates accepted out-of-range location")
				}
			}
		})
	}
}

func TestTransactionIndexV4MixedMergesAndRebucketing(t *testing.T) {
	dir := t.TempDir()
	entriesA := buildOrderedV4TestEntries(500, 0, 100, 32, 1)
	entriesB := buildOrderedV4TestEntries(500, 100, 100, 32, 2)
	entriesC := buildOrderedV4TestEntries(500, 200, 100, 32, 3)
	entriesD := buildOrderedV4TestEntries(500, 300, 100, 32, 4)

	// Inject a deliberate 48-bit prefix collision between V3 (entriesC) and V4 (entriesD)!
	sharedHashV3 := entriesC[10].Hash
	sharedHashV4 := sharedHashV3
	sharedHashV4[6] ^= 0xff // same top 48 bits, different bits 48..63
	sharedHashV4[31] ^= 0x01
	collLocV3 := entriesC[10].Location
	collLocV4 := transactionLocationMarker | (uint64(350) << transactionLocationOrdinalBits) | 7
	entriesD = append(entriesD, TransactionIndexEntry{Hash: sharedHashV4, Location: collLocV4})
	sort.Slice(entriesD, func(i, j int) bool {
		return bytes.Compare(entriesD[i].Hash[:], entriesD[j].Hash[:]) < 0
	})

	// Build V1 (prefix 8), V2 (prefix 12), V3 (prefix 10), V4 (prefix 14).
	specs := []struct {
		start, end uint64
		version    uint32
		prefixBits uint32
		entries    []TransactionIndexEntry
	}{
		{0, 100, 1, 8, entriesA},
		{100, 200, transactionIndexVersionV2, 12, entriesB},
		{200, 300, transactionIndexVersionV3, 10, entriesC},
		{300, 400, transactionIndexVersionV4, 14, entriesD},
	}
	for _, sp := range specs {
		p := TransactionIndexRunPath(dir, sp.start, sp.end)
		opts := TransactionIndexBuildOptions{
			PrefixBits: sp.prefixBits,
			StartBlock: sp.start,
			EndBlock:   sp.end,
			Iterate:    transactionIndexTestIterator(sp.entries),
		}
		var res TransactionIndexBuildResult
		var err error
		if sp.version == 1 {
			res = buildV1RunForTest(t, p, opts)
		} else {
			res, err = buildTransactionIndexRunWithVersion(p, opts, sp.version)
			if err != nil {
				t.Fatalf("build v%d: %v", sp.version, err)
			}
		}
		if err := PublishTransactionIndexRun(dir, res); err != nil {
			t.Fatalf("publish v%d: %v", sp.version, err)
		}
	}

	merges := 0
	for {
		_, _, merged, err := CompactTransactionIndexTail(dir)
		if err != nil {
			t.Fatalf("merge %d: %v", merges, err)
		}
		if !merged {
			break
		}
		merges++
	}
	if merges != 3 {
		t.Fatalf("merges=%d, want 3", merges)
	}

	store, err := OpenTransactionIndexStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if len(store.runs) != 1 || store.runs[0].Version() != transactionIndexVersionV4 {
		t.Fatalf("final runs=%d version=%d, want 1/4", len(store.runs), store.runs[0].Version())
	}
	if err := store.runs[0].Verify(); err != nil {
		t.Fatalf("verify merged V4 run: %v", err)
	}

	for _, batch := range [][]TransactionIndexEntry{entriesA, entriesB, entriesC, entriesD} {
		for _, e := range batch {
			locs, err := store.Candidates(e.Hash)
			if err != nil {
				t.Fatalf("Candidates err: %v", err)
			}
			found := false
			for _, l := range locs {
				if l == e.Location {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("missing location %d in candidates %v", e.Location, locs)
			}
		}
	}

	// Verify 48-bit collision across V3+V4 returns BOTH locations!
	collLocs, err := store.Candidates(sharedHashV3)
	if err != nil {
		t.Fatal(err)
	}
	hasV3, hasV4 := false, false
	for _, l := range collLocs {
		if l == collLocV3 {
			hasV3 = true
		}
		if l == collLocV4 {
			hasV4 = true
		}
	}
	if !hasV3 || !hasV4 {
		t.Fatalf("V3+V4 48-bit collision candidates=%v, want both %d and %d", collLocs, collLocV3, collLocV4)
	}
}

func TestTransactionIndexV4Recovery(t *testing.T) {
	t.Run("merge_recovery_accepts_valid_v4_and_replaces_legacy_v3", func(t *testing.T) {
		dir := t.TempDir()
		leftEntries := buildOrderedV4TestEntries(200, 0, 100, 16, 21)
		rightEntries := buildOrderedV4TestEntries(200, 100, 100, 16, 22)
		leftRes, err := BuildTransactionIndexRun(TransactionIndexRunPath(dir, 0, 100), TransactionIndexBuildOptions{
			PrefixBits: 8, StartBlock: 0, EndBlock: 100, Iterate: transactionIndexTestIterator(leftEntries),
		})
		if err != nil {
			t.Fatal(err)
		}
		rightRes, err := BuildTransactionIndexRun(TransactionIndexRunPath(dir, 100, 200), TransactionIndexBuildOptions{
			PrefixBits: 8, StartBlock: 100, EndBlock: 200, Iterate: transactionIndexTestIterator(rightEntries),
		})
		if err != nil {
			t.Fatal(err)
		}
		left, err := OpenTransactionIndexRun(leftRes.Path)
		if err != nil {
			t.Fatal(err)
		}
		defer left.Close()
		right, err := OpenTransactionIndexRun(rightRes.Path)
		if err != nil {
			t.Fatal(err)
		}
		defer right.Close()

		mergedPath := TransactionIndexRunPath(dir, 0, 200)
		mergedBits := mergedTransactionIndexPrefixBits(left, right)

		// 1. Pre-plant a valid V4 merged run -> must recover in-place without rebuilding.
		if _, err := BuildTransactionIndexRun(mergedPath, TransactionIndexBuildOptions{
			PrefixBits: mergedBits,
			StartBlock: 0,
			EndBlock:   200,
			Iterate:    mergeTransactionIndexIterator(left, right),
		}); err != nil {
			t.Fatal(err)
		}
		infoBefore, err := os.Stat(mergedPath)
		if err != nil {
			t.Fatal(err)
		}
		res, err := buildOrRecoverMergedTransactionIndexContext(context.Background(), mergedPath, left, right)
		if err != nil {
			t.Fatalf("recover valid V4 merged run: %v", err)
		}
		infoAfter, err := os.Stat(mergedPath)
		if err != nil {
			t.Fatal(err)
		}
		if !os.SameFile(infoBefore, infoAfter) || res.Rows != 400 {
			t.Fatalf("expected in-place recovery of valid V4 run, sameFile=%t rows=%d", os.SameFile(infoBefore, infoAfter), res.Rows)
		}

		// 2. Replace with an unpublished V3 merged run -> must refuse recovery and rebuild as V4!
		if err := os.Remove(mergedPath); err != nil {
			t.Fatal(err)
		}
		if _, err := buildTransactionIndexRunWithVersion(mergedPath, TransactionIndexBuildOptions{
			PrefixBits: mergedBits,
			StartBlock: 0,
			EndBlock:   200,
			Iterate:    mergeTransactionIndexIterator(left, right),
		}, transactionIndexVersionV3); err != nil {
			t.Fatal(err)
		}
		res, err = buildOrRecoverMergedTransactionIndexContext(context.Background(), mergedPath, left, right)
		if err != nil {
			t.Fatalf("replace unpublished V3 merged run: %v", err)
		}
		rebuilt, err := OpenTransactionIndexRun(mergedPath)
		if err != nil {
			t.Fatal(err)
		}
		defer rebuilt.Close()
		if rebuilt.Version() != transactionIndexVersionV4 || rebuilt.Rows() != 400 {
			t.Fatalf("rebuilt version=%d rows=%d, want 4/400", rebuilt.Version(), rebuilt.Rows())
		}
	})

	t.Run("etl_collector_recovery_v4_match_and_mismatch", func(t *testing.T) {
		dir := t.TempDir()
		entries := buildOrderedV4TestEntries(300, 1000, 100, 16, 33)
		newCollector := func() *etl.Collector {
			t.Helper()
			c, err := etl.NewCollector(etl.Options{TempDir: t.TempDir(), BufferLimit: 1 << 20})
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range entries {
				e := e
				if err := c.PutEncoded(40, 0, func(key, _ []byte) {
					copy(key[:32], e.Hash[:])
					binary.BigEndian.PutUint64(key[32:], e.Location)
				}); err != nil {
					t.Fatal(err)
				}
			}
			return c
		}

		runPath := TransactionIndexRunPath(dir, 1000, 1100)
		// First build produces V4.
		c1 := newCollector()
		defer c1.Close()
		res1, rec1, err := BuildOrRecoverTransactionIndexRun(context.Background(), runPath, 1000, 1100, 8, c1, nil, nil)
		if err != nil || rec1 || res1.Rows != uint64(len(entries)) {
			t.Fatalf("initial build res=%+v rec=%t err=%v", res1, rec1, err)
		}
		// Second call recovers the matching V4 run and delivers every entry to onEntry.
		c2 := newCollector()
		defer c2.Close()
		var visited int
		res2, rec2, err := BuildOrRecoverTransactionIndexRun(context.Background(), runPath, 1000, 1100, 8, c2, func(TransactionIndexEntry) error {
			visited++
			return nil
		}, nil)
		if err != nil || !rec2 || visited != len(entries) || res2.Rows != uint64(len(entries)) {
			t.Fatalf("recovery res=%+v rec=%t visited=%d err=%v", res2, rec2, visited, err)
		}

		// Plant a mismatched V4 run with same row count/range -> must call onReset and rebuild using the same collector.
		otherEntries := buildOrderedV4TestEntries(300, 1000, 100, 16, 99)
		if err := os.Remove(runPath); err != nil {
			t.Fatal(err)
		}
		if _, err := BuildTransactionIndexRun(runPath, TransactionIndexBuildOptions{
			PrefixBits: 8, StartBlock: 1000, EndBlock: 1100, Iterate: transactionIndexTestIterator(otherEntries),
		}); err != nil {
			t.Fatal(err)
		}
		c3 := newCollector()
		defer c3.Close()
		resetCalled := false
		visited = 0
		res3, rec3, err := BuildOrRecoverTransactionIndexRun(context.Background(), runPath, 1000, 1100, 8, c3, func(TransactionIndexEntry) error {
			visited++
			return nil
		}, func() {
			resetCalled = true
			visited = 0
		})
		if err != nil || rec3 || !resetCalled || visited != len(entries) || res3.Rows != uint64(len(entries)) {
			t.Fatalf("mismatch rebuild res=%+v rec=%t reset=%t visited=%d err=%v", res3, rec3, resetCalled, visited, err)
		}
	})
}

func TestTransactionIndexV4SizeAndLookupComparison(t *testing.T) {
	const (
		rows       = 100_000
		spanBlocks = uint64(65_536)
		startBlock = uint64(80_000_000)
	)
	entries := buildOrderedV4TestEntries(rows, startBlock, spanBlocks, 1024, 77)
	prefixBits := AdaptiveTransactionIndexPrefixBits(rows, transactionIndexDefaultPrefixBits)
	dir := t.TempDir()

	buildVer := func(name string, ver uint32) (TransactionIndexBuildResult, *TransactionIndexRun) {
		p := filepath.Join(dir, name)
		res, err := buildTransactionIndexRunWithVersion(p, TransactionIndexBuildOptions{
			PrefixBits: prefixBits,
			StartBlock: startBlock,
			EndBlock:   startBlock + spanBlocks,
			Iterate:    transactionIndexTestIterator(entries),
		}, ver)
		if err != nil {
			t.Fatalf("build %s: %v", name, err)
		}
		run, err := OpenTransactionIndexRun(p)
		if err != nil {
			t.Fatalf("open %s: %v", name, err)
		}
		return res, run
	}

	v2Res, r2 := buildVer("v2.gtxi", transactionIndexVersionV2)
	defer r2.Close()
	v3Res, r3 := buildVer("v3.gtxi", transactionIndexVersionV3)
	defer r3.Close()
	v4Res, r4 := buildVer("v4.gtxi", transactionIndexVersionV4)
	defer r4.Close()

	if !(v4Res.FileBytes < v3Res.FileBytes && v3Res.FileBytes < v2Res.FileBytes) {
		t.Fatalf("expected V4 (%d) < V3 (%d) < V2 (%d)", v4Res.FileBytes, v3Res.FileBytes, v2Res.FileBytes)
	}
	t.Logf("[rows=%d prefix=%d] V2=%d B (%.2f B/row), V3=%d B (%.2f B/row), V4=%d B (%.2f B/row), V4 vs V3=-%.2f%%",
		rows, prefixBits,
		v2Res.FileBytes, float64(v2Res.FileBytes)/rows,
		v3Res.FileBytes, float64(v3Res.FileBytes)/rows,
		v4Res.FileBytes, float64(v4Res.FileBytes)/rows,
		100*float64(v3Res.FileBytes-v4Res.FileBytes)/float64(v3Res.FileBytes))

	for i := 0; i < rows; i += 97 {
		got3, err := r3.Candidates(entries[i].Hash)
		if err != nil {
			t.Fatal(err)
		}
		got4, err := r4.Candidates(entries[i].Hash)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got3, got4) {
			t.Fatalf("row %d candidates mismatch V3=%v V4=%v", i, got3, got4)
		}
	}
}

func TestUpgradeTransactionIndexRunsV4Context(t *testing.T) {
	t.Run("missing_manifest_is_noop", func(t *testing.T) {
		dir := t.TempDir()
		res, err := UpgradeTransactionIndexRunsV4Context(context.Background(), dir, TransactionIndexV4UpgradeOptions{Workers: 2})
		if err != nil {
			t.Fatalf("missing manifest err: %v", err)
		}
		if res.TotalRuns != 0 || res.UpgradedRuns != 0 || res.CandidateRuns != 0 {
			t.Fatalf("unexpected result: %+v", res)
		}
	})

	t.Run("mixed_v1_v2_v3_v4_dryrun_upgrade_and_idempotent", func(t *testing.T) {
		dir := t.TempDir()
		entriesV1 := buildOrderedV4TestEntries(400, 0, 100, 32, 1)
		entriesV2 := buildOrderedV4TestEntries(400, 100, 100, 32, 2)
		entriesV3 := buildOrderedV4TestEntries(800, 200, 100, 64, 3)
		// Add a raw-location entry and duplicate-48-bit-suffix entries in a V3 run.
		entriesV3Edge := []TransactionIndexEntry{
			{Hash: [32]byte{0x44, 0x01, 0x02, 0x03, 0x04, 0x05, 0x00, 0x01}, Location: 305},
			{Hash: [32]byte{0x44, 0x01, 0x02, 0x03, 0x04, 0x05, 0x00, 0x02}, Location: transactionLocationMarker | (uint64(310) << transactionLocationOrdinalBits) | 9},
		}
		entriesV4 := buildOrderedV4TestEntries(400, 500, 100, 32, 5)

		specs := []struct {
			start, end uint64
			ver        uint32
			prefixBits uint32
			entries    []TransactionIndexEntry
		}{
			{0, 100, 1, 8, entriesV1},
			{100, 200, transactionIndexVersionV2, 10, entriesV2},
			{200, 300, transactionIndexVersionV3, 12, entriesV3},
			{300, 400, transactionIndexVersionV3, 8, entriesV3Edge},
			{400, 500, transactionIndexVersionV3, 8, nil}, // 0-row run
			{500, 600, transactionIndexVersionV4, 10, entriesV4},
		}
		for _, sp := range specs {
			p := TransactionIndexRunPath(dir, sp.start, sp.end)
			opts := TransactionIndexBuildOptions{
				PrefixBits: sp.prefixBits,
				StartBlock: sp.start,
				EndBlock:   sp.end,
				Iterate:    transactionIndexTestIterator(sp.entries),
			}
			var res TransactionIndexBuildResult
			var err error
			if sp.ver == 1 {
				res = buildV1RunForTest(t, p, opts)
			} else {
				res, err = buildTransactionIndexRunWithVersion(p, opts, sp.ver)
				if err != nil {
					t.Fatalf("build v%d [%d,%d): %v", sp.ver, sp.start, sp.end, err)
				}
			}
			if err := PublishTransactionIndexRun(dir, res); err != nil {
				t.Fatalf("publish [%d,%d): %v", sp.start, sp.end, err)
			}
		}

		// Plant a stale .upgrade-v4-*.tmp file to ensure startup cleanup removes it.
		runsDir := filepath.Join(dir, transactionIndexDirectoryName, transactionIndexRunsDirectory)
		staleTmp := filepath.Join(runsDir, ".upgrade-v4-stale.gtxi.tmp")
		if err := os.WriteFile(staleTmp, []byte("stale"), 0o600); err != nil {
			t.Fatal(err)
		}

		v4RunPath := TransactionIndexRunPath(dir, 500, 600)
		v4StatBefore, err := os.Stat(v4RunPath)
		if err != nil {
			t.Fatal(err)
		}
		v3RunPath := TransactionIndexRunPath(dir, 200, 300)
		v3BytesBefore, err := os.ReadFile(v3RunPath)
		if err != nil {
			t.Fatal(err)
		}

		// 1. Dry-run must inspect without mutating any file or creating FLOCK.
		dryRes, err := UpgradeTransactionIndexRunsV4Context(context.Background(), dir, TransactionIndexV4UpgradeOptions{
			Workers: 4,
			DryRun:  true,
		})
		if err != nil {
			t.Fatalf("dry-run err: %v", err)
		}
		if dryRes.TotalRuns != 6 || dryRes.AlreadyV4Runs != 1 || dryRes.CandidateRuns != 5 || dryRes.UpgradedRuns != 0 || dryRes.ReclaimedBytes != 0 {
			t.Fatalf("unexpected dry-run result: %+v", dryRes)
		}
		v3BytesAfterDry, err := os.ReadFile(v3RunPath)
		if err != nil || !bytes.Equal(v3BytesBefore, v3BytesAfterDry) {
			t.Fatalf("dry-run modified legacy run")
		}
		if _, err := os.Stat(filepath.Join(dir, "FLOCK")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("dry-run unexpectedly created FLOCK: %v", err)
		}

		// 2. Live upgrade with 4 parallel workers and progress tracking.
		var progressCount int
		res, err := UpgradeTransactionIndexRunsV4Context(context.Background(), dir, TransactionIndexV4UpgradeOptions{
			Workers: 4,
			Progress: func(p TransactionIndexV4UpgradeProgress) {
				progressCount++
				if p.Total != 5 || p.Completed != progressCount {
					t.Errorf("unexpected progress %+v (progressCount=%d)", p, progressCount)
				}
			},
		})
		if err != nil {
			t.Fatalf("upgrade err: %v", err)
		}
		if res.TotalRuns != 6 || res.AlreadyV4Runs != 1 || res.CandidateRuns != 5 || res.UpgradedRuns != 5 {
			t.Fatalf("unexpected upgrade summary: %+v", res)
		}
		if res.TotalRowsUpgraded != uint64(len(entriesV1)+len(entriesV2)+len(entriesV3)+len(entriesV3Edge)) {
			t.Fatalf("TotalRowsUpgraded=%d", res.TotalRowsUpgraded)
		}
		if res.BytesAfter >= res.BytesBefore || res.ReclaimedBytes != res.BytesBefore-res.BytesAfter {
			t.Fatalf("expected reclaimed bytes: before=%d after=%d reclaimed=%d", res.BytesBefore, res.BytesAfter, res.ReclaimedBytes)
		}
		if progressCount != 5 {
			t.Fatalf("progressCount=%d, want 5", progressCount)
		}
		if _, err := os.Stat(staleTmp); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("stale temp file survived upgrade: %v", err)
		}
		v4StatAfter, err := os.Stat(v4RunPath)
		if err != nil || !os.SameFile(v4StatBefore, v4StatAfter) {
			t.Fatalf("already-V4 run was unexpectedly rewritten")
		}

		// Verify every run in store is now V4, passes Verify, preserves prefixBits, and resolves every entry.
		store, err := OpenTransactionIndexStore(dir)
		if err != nil {
			t.Fatalf("open upgraded store: %v", err)
		}
		defer store.Close()
		if len(store.runs) != len(specs) {
			t.Fatalf("store runs=%d, want %d", len(store.runs), len(specs))
		}
		for i, run := range store.runs {
			if run.Version() != transactionIndexVersionV4 {
				t.Fatalf("run %d version=%d, want 4", i, run.Version())
			}
			if run.PrefixBits() != specs[i].prefixBits {
				t.Fatalf("run %d prefixBits=%d, want %d", i, run.PrefixBits(), specs[i].prefixBits)
			}
			if err := run.Verify(); err != nil {
				t.Fatalf("run %d verify: %v", i, err)
			}
		}
		for _, sp := range specs {
			for _, e := range sp.entries {
				locs, err := store.Candidates(e.Hash)
				if err != nil {
					t.Fatalf("Candidates err: %v", err)
				}
				found := false
				for _, l := range locs {
					if l == e.Location {
						found = true
						break
					}
				}
				if !found {
					t.Fatalf("upgraded store missing location %d for hash %x (got %v)", e.Location, e.Hash[:8], locs)
				}
			}
		}
		store.Close()

		// 3. Re-running upgrade is idempotent.
		rerun, err := UpgradeTransactionIndexRunsV4Context(context.Background(), dir, TransactionIndexV4UpgradeOptions{Workers: 4})
		if err != nil {
			t.Fatalf("idempotent rerun err: %v", err)
		}
		if rerun.TotalRuns != 6 || rerun.AlreadyV4Runs != 6 || rerun.CandidateRuns != 0 || rerun.UpgradedRuns != 0 {
			t.Fatalf("unexpected idempotent rerun result: %+v", rerun)
		}
	})

	t.Run("corrupt_source_fails_closed_and_cleans_temp", func(t *testing.T) {
		dir := t.TempDir()
		entries := buildOrderedV4TestEntries(200, 0, 100, 16, 44)
		runPath := TransactionIndexRunPath(dir, 0, 100)
		res, err := buildTransactionIndexRunWithVersion(runPath, TransactionIndexBuildOptions{
			PrefixBits: 8, StartBlock: 0, EndBlock: 100, Iterate: transactionIndexTestIterator(entries),
		}, transactionIndexVersionV3)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishTransactionIndexRun(dir, res); err != nil {
			t.Fatal(err)
		}
		// Flip last byte (corrupts bucket payload CRC while header/directory remain valid).
		raw, err := os.ReadFile(runPath)
		if err != nil {
			t.Fatal(err)
		}
		raw[len(raw)-1] ^= 0xff
		if err := os.WriteFile(runPath, raw, 0o644); err != nil {
			t.Fatal(err)
		}

		if _, err := UpgradeTransactionIndexRunsV4Context(context.Background(), dir, TransactionIndexV4UpgradeOptions{Workers: 2}); err == nil {
			t.Fatal("expected corrupt V3 source run upgrade to fail closed")
		}
		// Source file must remain untouched and no temp file may remain.
		after, err := os.ReadFile(runPath)
		if err != nil || !bytes.Equal(raw, after) {
			t.Fatal("failed upgrade mutated source run file")
		}
		runsDir := filepath.Join(dir, transactionIndexDirectoryName, transactionIndexRunsDirectory)
		matches, err := filepath.Glob(filepath.Join(runsDir, ".upgrade-v4-*.tmp"))
		if err != nil || len(matches) != 0 {
			t.Fatalf("leftover temp files after failed upgrade: %v %v", matches, err)
		}
	})

	t.Run("cancellation_cleans_temps_and_is_resumable", func(t *testing.T) {
		dir := t.TempDir()
		for seg := uint64(0); seg < 4; seg++ {
			start, end := seg*100, seg*100+100
			entries := buildOrderedV4TestEntries(20_000, start, 100, 16, byte(50+seg))
			res, err := buildTransactionIndexRunWithVersion(TransactionIndexRunPath(dir, start, end), TransactionIndexBuildOptions{
				PrefixBits: 10, StartBlock: start, EndBlock: end, Iterate: transactionIndexTestIterator(entries),
			}, transactionIndexVersionV3)
			if err != nil {
				t.Fatal(err)
			}
			if err := PublishTransactionIndexRun(dir, res); err != nil {
				t.Fatal(err)
			}
		}

		// Pre-canceled context fails immediately without touching files.
		preCtx, preCancel := context.WithCancel(context.Background())
		preCancel()
		if _, err := UpgradeTransactionIndexRunsV4Context(preCtx, dir, TransactionIndexV4UpgradeOptions{Workers: 2}); !errors.Is(err, context.Canceled) {
			t.Fatalf("pre-canceled err=%v, want context.Canceled", err)
		}

		// Mid-upgrade cancellation after first run completes via Progress callback.
		ctx, cancel := context.WithCancel(context.Background())
		var completed atomic.Int32
		_, err := UpgradeTransactionIndexRunsV4Context(ctx, dir, TransactionIndexV4UpgradeOptions{
			Workers: 1,
			Progress: func(TransactionIndexV4UpgradeProgress) {
				if completed.Add(1) == 1 {
					cancel()
				}
			},
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("mid-upgrade cancel err=%v, want context.Canceled", err)
		}
		runsDir := filepath.Join(dir, transactionIndexDirectoryName, transactionIndexRunsDirectory)
		matches, err := filepath.Glob(filepath.Join(runsDir, ".upgrade-v4-*.tmp"))
		if err != nil || len(matches) != 0 {
			t.Fatalf("leftover temp files after cancel: %v %v", matches, err)
		}

		// Resume completes the remaining 3 runs cleanly.
		resumed, err := UpgradeTransactionIndexRunsV4Context(context.Background(), dir, TransactionIndexV4UpgradeOptions{Workers: 2})
		if err != nil {
			t.Fatalf("resume upgrade err: %v", err)
		}
		if resumed.TotalRuns != 4 || resumed.AlreadyV4Runs != 1 || resumed.UpgradedRuns != 3 {
			t.Fatalf("unexpected resumed result: %+v", resumed)
		}
		store, err := OpenTransactionIndexStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		for i, run := range store.runs {
			if run.Version() != transactionIndexVersionV4 {
				t.Fatalf("resumed run %d version=%d, want 4", i, run.Version())
			}
			if err := run.Verify(); err != nil {
				t.Fatalf("resumed run %d verify: %v", i, err)
			}
		}
	})

	t.Run("exclusive_flock_rejects_live_freezer", func(t *testing.T) {
		dir := t.TempDir()
		tables := map[string]TableConfig{
			"bodies":      {NoSnappy: false, Prunable: true},
			"tx_infos":    {NoSnappy: false, Prunable: true},
			"state_roots": {NoSnappy: true, Prunable: true},
		}
		seed, err := NewFreezer(dir, "", false, 2049, tables)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := seed.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				if err := op.AppendRaw("bodies", n, []byte{byte(n + 1)}); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, []byte{byte(n + 2)}); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, make([]byte, 32)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			seed.Close()
			t.Fatal(err)
		}
		if _, err := seed.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   1,
		}); err != nil {
			seed.Close()
			t.Fatal(err)
		}
		if err := seed.Close(); err != nil {
			t.Fatal(err)
		}

		entries := buildOrderedV4TestEntries(100, 0, 8, 8, 66)
		res, err := buildTransactionIndexRunWithVersion(TransactionIndexRunPath(dir, 0, 8), TransactionIndexBuildOptions{
			PrefixBits: 8, StartBlock: 0, EndBlock: 8, Iterate: transactionIndexTestIterator(entries),
		}, transactionIndexVersionV3)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishTransactionIndexRun(dir, res); err != nil {
			t.Fatal(err)
		}

		// 1. Open writable freezer -> holds exclusive FLOCK and in-process registry entry.
		f, err := NewFreezer(dir, "", false, 2049, tables)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := UpgradeTransactionIndexRunsV4Context(context.Background(), dir, TransactionIndexV4UpgradeOptions{Workers: 1}); err == nil {
			f.Close()
			t.Fatal("upgrade succeeded while writable NewFreezer held FLOCK")
		}
		// Dry-run still works read-only.
		if dry, err := UpgradeTransactionIndexRunsV4Context(context.Background(), dir, TransactionIndexV4UpgradeOptions{DryRun: true}); err != nil || dry.CandidateRuns != 1 {
			f.Close()
			t.Fatalf("dry-run while locked got res=%+v err=%v", dry, err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}

		// 2. Open read-only freezer -> holds shared RLock on FLOCK, must still block exclusive upgrade!
		ro, err := NewFreezer(dir, "", true, 2049, tables)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := UpgradeTransactionIndexRunsV4Context(context.Background(), dir, TransactionIndexV4UpgradeOptions{Workers: 1}); err == nil || !strings.Contains(err.Error(), "locked") {
			ro.Close()
			t.Fatalf("expected locked error while readonly NewFreezer open, got %v", err)
		}
		if err := ro.Close(); err != nil {
			t.Fatal(err)
		}

		// 3. After closing freezer, upgrade succeeds!
		up, err := UpgradeTransactionIndexRunsV4Context(context.Background(), dir, TransactionIndexV4UpgradeOptions{Workers: 1})
		if err != nil || up.UpgradedRuns != 1 {
			t.Fatalf("upgrade after close got res=%+v err=%v", up, err)
		}
	})

	t.Run("retry_zero_candidate_syncDir_barrier_and_post_rename_accounting", func(t *testing.T) {
		dir := t.TempDir()
		entries := buildOrderedV4TestEntries(300, 0, 100, 32, 71)
		res, err := buildTransactionIndexRunWithVersion(TransactionIndexRunPath(dir, 0, 100), TransactionIndexBuildOptions{
			PrefixBits: 8, StartBlock: 0, EndBlock: 100, Iterate: transactionIndexTestIterator(entries),
		}, transactionIndexVersionV3)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishTransactionIndexRun(dir, res); err != nil {
			t.Fatal(err)
		}

		origSyncDir := transactionIndexV4UpgradeSyncDir
		defer func() { transactionIndexV4UpgradeSyncDir = origSyncDir }()

		injectedSyncErr := errors.New("injected runs dir sync failure")
		var syncCalls atomic.Int32
		var failSync atomic.Bool
		failSync.Store(true)
		transactionIndexV4UpgradeSyncDir = func(name string) error {
			syncCalls.Add(1)
			if failSync.Load() {
				return injectedSyncErr
			}
			return origSyncDir(name)
		}

		// 1. Rename succeeds, then post-rename syncDir fails: error MUST propagate,
		// AND accounting MUST reflect the atomically replaced run consistently.
		upRes, err := UpgradeTransactionIndexRunsV4Context(context.Background(), dir, TransactionIndexV4UpgradeOptions{Workers: 1})
		if !errors.Is(err, injectedSyncErr) {
			t.Fatalf("expected injected sync error, got %v", err)
		}
		if upRes.UpgradedRuns != 1 || upRes.TotalRowsUpgraded != uint64(len(entries)) {
			t.Fatalf("post-rename syncDir failure lost upgraded count: %+v", upRes)
		}
		if upRes.BytesBefore != res.FileBytes || upRes.BytesAfter == 0 || upRes.BytesAfter >= upRes.BytesBefore || upRes.BytesBefore-upRes.BytesAfter != upRes.ReclaimedBytes {
			t.Fatalf("post-rename syncDir failure inconsistent byte accounting: %+v", upRes)
		}

		// 2. Dry-run must NOT call syncDir.
		callsBeforeDry := syncCalls.Load()
		dryRes, err := UpgradeTransactionIndexRunsV4Context(context.Background(), dir, TransactionIndexV4UpgradeOptions{DryRun: true})
		if err != nil || dryRes.AlreadyV4Runs != 1 || syncCalls.Load() != callsBeforeDry {
			t.Fatalf("dry-run unexpected sync or result: res=%+v err=%v calls=%d->%d", dryRes, err, callsBeforeDry, syncCalls.Load())
		}

		// 3. Retry with syncDir STILL failing sees 0 candidates (AlreadyV4Runs == 1)
		// and MUST still invoke syncDir(runsDir) and fail closed!
		callsBeforeRetryFail := syncCalls.Load()
		retryFail, err := UpgradeTransactionIndexRunsV4Context(context.Background(), dir, TransactionIndexV4UpgradeOptions{Workers: 1})
		if !errors.Is(err, injectedSyncErr) {
			t.Fatalf("retry with failing syncDir err=%v, want injectedSyncErr", err)
		}
		if retryFail.AlreadyV4Runs != 1 || retryFail.CandidateRuns != 0 || syncCalls.Load() != callsBeforeRetryFail+1 {
			t.Fatalf("retry zero-candidate did not invoke syncDir barrier: res=%+v calls=%d->%d", retryFail, callsBeforeRetryFail, syncCalls.Load())
		}

		// 4. Retry once syncDir recovers completes the durability barrier cleanly.
		failSync.Store(false)
		callsBeforeRetryOK := syncCalls.Load()
		retryOK, err := UpgradeTransactionIndexRunsV4Context(context.Background(), dir, TransactionIndexV4UpgradeOptions{Workers: 1})
		if err != nil || retryOK.AlreadyV4Runs != 1 || retryOK.CandidateRuns != 0 || syncCalls.Load() != callsBeforeRetryOK+1 {
			t.Fatalf("retry zero-candidate ok failed: res=%+v err=%v calls=%d->%d", retryOK, err, callsBeforeRetryOK, syncCalls.Load())
		}
	})

	t.Run("non_regular_and_symlink_FLOCK_rejected", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			setup func(t *testing.T, dir string)
		}{
			{
				name: "symlink_to_regular_file",
				setup: func(t *testing.T, dir string) {
					target := filepath.Join(t.TempDir(), "outside-lock")
					if err := os.WriteFile(target, nil, 0o644); err != nil {
						t.Fatal(err)
					}
					if err := os.Symlink(target, filepath.Join(dir, "FLOCK")); err != nil {
						t.Fatal(err)
					}
				},
			},
			{
				name: "dangling_symlink",
				setup: func(t *testing.T, dir string) {
					if err := os.Symlink(filepath.Join(t.TempDir(), "missing"), filepath.Join(dir, "FLOCK")); err != nil {
						t.Fatal(err)
					}
				},
			},
			{
				name: "directory_flock",
				setup: func(t *testing.T, dir string) {
					if err := os.Mkdir(filepath.Join(dir, "FLOCK"), 0o755); err != nil {
						t.Fatal(err)
					}
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				entries := buildOrderedV4TestEntries(50, 0, 10, 8, 72)
				res, err := buildTransactionIndexRunWithVersion(TransactionIndexRunPath(dir, 0, 10), TransactionIndexBuildOptions{
					PrefixBits: 8, StartBlock: 0, EndBlock: 10, Iterate: transactionIndexTestIterator(entries),
				}, transactionIndexVersionV3)
				if err != nil {
					t.Fatal(err)
				}
				if err := PublishTransactionIndexRun(dir, res); err != nil {
					t.Fatal(err)
				}
				tc.setup(t, dir)
				if _, err := UpgradeTransactionIndexRunsV4Context(context.Background(), dir, TransactionIndexV4UpgradeOptions{Workers: 1}); err == nil || !strings.Contains(err.Error(), "not a regular file") {
					t.Fatalf("%s: expected non-regular FLOCK rejection, got %v", tc.name, err)
				}
				// Verify source run was untouched and remains V3.
				run, err := OpenTransactionIndexRun(res.Path)
				if err != nil {
					t.Fatal(err)
				}
				ver := run.Version()
				run.Close()
				if ver != transactionIndexVersionV3 {
					t.Fatalf("%s: run version changed to %d after FLOCK rejection", tc.name, ver)
				}
			})
		}
	})

	t.Run("new_freezer_startup_cleans_orphan_v4_upgrade_temps", func(t *testing.T) {
		dir := t.TempDir()
		tables := map[string]TableConfig{
			"bodies":      {NoSnappy: false, Prunable: true},
			"tx_infos":    {NoSnappy: false, Prunable: true},
			"state_roots": {NoSnappy: true, Prunable: true},
		}
		seed, err := NewFreezer(dir, "", false, 2049, tables)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := seed.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				if err := op.AppendRaw("bodies", n, []byte{byte(n + 1)}); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, []byte{byte(n + 2)}); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, make([]byte, 32)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			seed.Close()
			t.Fatal(err)
		}
		if _, err := seed.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   1,
		}); err != nil {
			seed.Close()
			t.Fatal(err)
		}
		if err := seed.Close(); err != nil {
			t.Fatal(err)
		}

		entries := buildOrderedV4TestEntries(80, 0, 8, 8, 73)
		runPath := TransactionIndexRunPath(dir, 0, 8)
		res, err := BuildTransactionIndexRun(runPath, TransactionIndexBuildOptions{
			PrefixBits: 8, StartBlock: 0, EndBlock: 8, Iterate: transactionIndexTestIterator(entries),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishTransactionIndexRun(dir, res); err != nil {
			t.Fatal(err)
		}

		runsDir := filepath.Join(dir, transactionIndexDirectoryName, transactionIndexRunsDirectory)
		orphanTmp := filepath.Join(runsDir, ".upgrade-v4-"+filepath.Base(runPath)+".tmp")
		keepNote := filepath.Join(runsDir, "operator-note.txt")
		if err := os.WriteFile(orphanTmp, []byte("crashed-upgrade-bytes"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(keepNote, []byte("preserve"), 0o644); err != nil {
			t.Fatal(err)
		}

		// Read-only NewFreezer must NOT remove files.
		ro, err := NewFreezer(dir, "", true, 2049, tables)
		if err != nil {
			t.Fatal(err)
		}
		if err := ro.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(orphanTmp); err != nil {
			t.Fatalf("readonly NewFreezer unexpectedly removed temp file: %v", err)
		}

		// Writable NewFreezer must clean orphan .upgrade-v4-*.tmp while keeping active run & unrelated file.
		rw, err := NewFreezer(dir, "", false, 2049, tables)
		if err != nil {
			t.Fatal(err)
		}
		if err := rw.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(orphanTmp); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("writable NewFreezer left orphan v4 upgrade temp behind: %v", err)
		}
		for _, kept := range []string{runPath, keepNote} {
			if _, err := os.Stat(kept); err != nil {
				t.Fatalf("writable NewFreezer removed protected file %q: %v", kept, err)
			}
		}
	})

	t.Run("partial_failure_keeps_bytes_invariant_consistent", func(t *testing.T) {
		dir := t.TempDir()
		entries0 := buildOrderedV4TestEntries(300, 0, 100, 32, 74)
		entries1 := buildOrderedV4TestEntries(300, 100, 100, 32, 75)
		res0, err := buildTransactionIndexRunWithVersion(TransactionIndexRunPath(dir, 0, 100), TransactionIndexBuildOptions{
			PrefixBits: 8, StartBlock: 0, EndBlock: 100, Iterate: transactionIndexTestIterator(entries0),
		}, transactionIndexVersionV3)
		if err != nil {
			t.Fatal(err)
		}
		res1, err := buildTransactionIndexRunWithVersion(TransactionIndexRunPath(dir, 100, 200), TransactionIndexBuildOptions{
			PrefixBits: 8, StartBlock: 100, EndBlock: 200, Iterate: transactionIndexTestIterator(entries1),
		}, transactionIndexVersionV3)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishTransactionIndexRun(dir, res0); err != nil {
			t.Fatal(err)
		}
		if err := PublishTransactionIndexRun(dir, res1); err != nil {
			t.Fatal(err)
		}
		// Corrupt run 1's bucket payload CRC (header/dir still valid so inspection passes,
		// run 0 upgrades cleanly under workers=1, and run 1 fails pre-rename).
		raw1, err := os.ReadFile(res1.Path)
		if err != nil {
			t.Fatal(err)
		}
		raw1[len(raw1)-1] ^= 0xff
		if err := os.WriteFile(res1.Path, raw1, 0o644); err != nil {
			t.Fatal(err)
		}

		partial, err := UpgradeTransactionIndexRunsV4Context(context.Background(), dir, TransactionIndexV4UpgradeOptions{Workers: 1})
		if err == nil {
			t.Fatal("expected partial upgrade to fail on corrupt run 1")
		}
		if partial.CandidateRuns != 2 || partial.UpgradedRuns != 1 || partial.TotalRowsUpgraded != uint64(len(entries0)) {
			t.Fatalf("unexpected partial counts: %+v", partial)
		}
		if partial.BytesBefore != res0.FileBytes || partial.BytesAfter == 0 || partial.BytesAfter >= partial.BytesBefore {
			t.Fatalf("unexpected partial byte totals: %+v (run0 before=%d)", partial, res0.FileBytes)
		}
		if partial.BytesBefore-partial.BytesAfter != partial.ReclaimedBytes {
			t.Fatalf("invariant broken: BytesBefore(%d) - BytesAfter(%d) != ReclaimedBytes(%d)",
				partial.BytesBefore, partial.BytesAfter, partial.ReclaimedBytes)
		}
		if len(partial.Runs) != partial.UpgradedRuns || partial.Runs[0].BytesBefore != partial.BytesBefore || partial.Runs[0].BytesAfter != partial.BytesAfter || partial.Runs[0].Rows != partial.TotalRowsUpgraded {
			t.Fatalf("partial Runs slice inconsistent with aggregates: runs=%+v agg=%+v", partial.Runs, partial)
		}

		// Re-running with only the corrupt run left fails with 0 upgraded runs and 0/0/0 bytes invariant.
		zeroRes, err := UpgradeTransactionIndexRunsV4Context(context.Background(), dir, TransactionIndexV4UpgradeOptions{Workers: 1})
		if err == nil {
			t.Fatal("expected corrupt run 1 to still fail")
		}
		if zeroRes.CandidateRuns != 1 || zeroRes.UpgradedRuns != 0 || len(zeroRes.Runs) != 0 || zeroRes.BytesBefore != 0 || zeroRes.BytesAfter != 0 || zeroRes.ReclaimedBytes != 0 {
			t.Fatalf("expected 0 upgraded, empty Runs, and 0/0/0 bytes on zero-progress failure: %+v", zeroRes)
		}
	})

	t.Run("protected_manifest_run_matching_temp_pattern_survives_upgrade_and_startup", func(t *testing.T) {
		dir := t.TempDir()
		tables := map[string]TableConfig{
			"bodies":      {NoSnappy: false, Prunable: true},
			"tx_infos":    {NoSnappy: false, Prunable: true},
			"state_roots": {NoSnappy: true, Prunable: true},
		}
		seed, err := NewFreezer(dir, "", false, 2049, tables)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := seed.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				if err := op.AppendRaw("bodies", n, []byte{byte(n + 1)}); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, []byte{byte(n + 2)}); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, make([]byte, 32)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			seed.Close()
			t.Fatal(err)
		}
		if _, err := seed.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   1,
		}); err != nil {
			seed.Close()
			t.Fatal(err)
		}
		if err := seed.Close(); err != nil {
			t.Fatal(err)
		}

		// Publish a valid V3 run whose basename matches the .upgrade-v4-*.tmp pattern.
		runsDir := filepath.Join(dir, transactionIndexDirectoryName, transactionIndexRunsDirectory)
		liveRunName := ".upgrade-v4-live.gtxi.tmp"
		liveRunPath := filepath.Join(runsDir, liveRunName)
		entries := buildOrderedV4TestEntries(120, 0, 8, 16, 79)
		res, err := buildTransactionIndexRunWithVersion(liveRunPath, TransactionIndexBuildOptions{
			PrefixBits: 8, StartBlock: 0, EndBlock: 8, Iterate: transactionIndexTestIterator(entries),
		}, transactionIndexVersionV3)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishTransactionIndexRun(dir, res); err != nil {
			t.Fatal(err)
		}

		// Plant an unreferenced orphan temp alongside the active run.
		staleTmp := filepath.Join(runsDir, ".upgrade-v4-stale.tmp")
		if err := os.WriteFile(staleTmp, []byte("orphan"), 0o644); err != nil {
			t.Fatal(err)
		}

		// 1. Offline V4 upgrade must preserve and upgrade the active run while removing the orphan.
		upRes, err := UpgradeTransactionIndexRunsV4Context(context.Background(), dir, TransactionIndexV4UpgradeOptions{Workers: 2})
		if err != nil {
			t.Fatalf("upgrade with temp-named active run: %v", err)
		}
		if upRes.TotalRuns != 1 || upRes.UpgradedRuns != 1 || upRes.Runs[0].File != liveRunName {
			t.Fatalf("unexpected upgrade result: %+v", upRes)
		}
		if _, err := os.Stat(staleTmp); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("orphan temp %q survived upgrade: %v", staleTmp, err)
		}
		if _, err := os.Stat(liveRunPath); err != nil {
			t.Fatalf("active run %q missing after upgrade: %v", liveRunPath, err)
		}
		run, err := OpenTransactionIndexRun(liveRunPath)
		if err != nil {
			t.Fatalf("open upgraded active run: %v", err)
		}
		if run.Version() != transactionIndexVersionV4 {
			run.Close()
			t.Fatalf("upgraded active run version=%d, want 4", run.Version())
		}
		run.Close()

		// 2. Writable NewFreezer startup must clean a new unreferenced orphan temp while
		// preserving the manifest-selected .upgrade-v4-live.gtxi.tmp across restart!
		staleTmp2 := filepath.Join(runsDir, ".upgrade-v4-stale2.tmp")
		if err := os.WriteFile(staleTmp2, []byte("orphan2"), 0o644); err != nil {
			t.Fatal(err)
		}
		rw, err := NewFreezer(dir, "", false, 2049, tables)
		if err != nil {
			t.Fatalf("writable NewFreezer startup: %v", err)
		}
		if _, err := os.Stat(staleTmp2); !errors.Is(err, os.ErrNotExist) {
			rw.Close()
			t.Fatalf("orphan temp %q survived writable startup: %v", staleTmp2, err)
		}
		if _, err := os.Stat(liveRunPath); err != nil {
			rw.Close()
			t.Fatalf("active run %q was unlinked during writable startup: %v", liveRunPath, err)
		}
		if err := rw.Close(); err != nil {
			t.Fatal(err)
		}

		// 3. Restart NewFreezer and verify every entry still resolves cleanly.
		restarted, err := NewFreezer(dir, "", false, 2049, tables)
		if err != nil {
			t.Fatalf("restart NewFreezer after cleanup: %v", err)
		}
		defer restarted.Close()
		for i := 0; i < len(entries); i += 11 {
			cands, err := restarted.TransactionIndexCandidates(entries[i].Hash)
			if err != nil || len(cands) == 0 || cands[0] != entries[i].Location {
				t.Fatalf("restarted lookup %d got=%v err=%v, want %d", i, cands, err, entries[i].Location)
			}
		}

		// 4. Corrupt manifest must fail closed BEFORE running any temp cleanup.
		corruptDir := t.TempDir()
		corruptRunsDir := filepath.Join(corruptDir, transactionIndexDirectoryName, transactionIndexRunsDirectory)
		if err := os.MkdirAll(corruptRunsDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(corruptDir, transactionIndexDirectoryName, transactionIndexManifestName), []byte("{corrupt"), 0o644); err != nil {
			t.Fatal(err)
		}
		keepOnBadManifest := filepath.Join(corruptRunsDir, ".upgrade-v4-keep.tmp")
		if err := os.WriteFile(keepOnBadManifest, []byte("keep"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := UpgradeTransactionIndexRunsV4Context(context.Background(), corruptDir, TransactionIndexV4UpgradeOptions{Workers: 1}); err == nil {
			t.Fatal("expected corrupt manifest to fail closed")
		}
		if _, err := os.Stat(keepOnBadManifest); err != nil {
			t.Fatalf("temp file was deleted despite unreadable manifest: %v", err)
		}
	})
}

func TestTransactionIndexV4ConcurrentReaders(t *testing.T) {
	dir := t.TempDir()
	entries := buildOrderedV4TestEntries(4096, 50_000_000, 65_536, 128, 88)
	path := filepath.Join(dir, "concurrent.gtxi")
	if _, err := BuildTransactionIndexRun(path, TransactionIndexBuildOptions{
		PrefixBits: 12,
		StartBlock: 50_000_000,
		EndBlock:   50_065_536,
		Iterate:    transactionIndexTestIterator(entries),
	}); err != nil {
		t.Fatal(err)
	}
	run, err := OpenTransactionIndexRun(path)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()

	runParallel := func(label string) {
		var wg sync.WaitGroup
		errCh := make(chan error, 8)
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func(seed int) {
				defer wg.Done()
				for i := 0; i < 200; i++ {
					e := entries[(seed*31+i*17)%len(entries)]
					got, err := run.Candidates(e.Hash)
					if err != nil || len(got) == 0 || got[0] != e.Location {
						errCh <- errors.New(label + ": lookup mismatch")
						return
					}
				}
			}(g)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
	}

	runParallel("mmap")
	if run.mmapData != nil {
		if err := munmapTransactionIndexFile(run.mmapData); err != nil {
			t.Fatal(err)
		}
		run.mmapData = nil
		runParallel("pread")
	}
}
