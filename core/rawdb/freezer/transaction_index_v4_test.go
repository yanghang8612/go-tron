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

		// 2. Replace with a legacy V3 header file -> must refuse recovery and rebuild as V4!
		rawV4, err := os.ReadFile(mergedPath)
		if err != nil {
			t.Fatal(err)
		}
		binary.BigEndian.PutUint32(rawV4[8:12], 3)
		binary.BigEndian.PutUint32(rawV4[84:88], crc32.Checksum(rawV4[:84], transactionIndexCRC))
		if err := os.WriteFile(mergedPath, rawV4, 0644); err != nil {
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

func TestOpenTransactionIndexRunRejectsLegacyVersions(t *testing.T) {
	dir := t.TempDir()
	entries := buildOrderedV4TestEntries(32, 0, 16, 4, 7)
	validPath := filepath.Join(dir, "valid.gtxi")
	if _, err := BuildTransactionIndexRun(validPath, TransactionIndexBuildOptions{
		PrefixBits: 8, StartBlock: 0, EndBlock: 16, Iterate: transactionIndexTestIterator(entries),
	}); err != nil {
		t.Fatal(err)
	}
	baseRaw, err := os.ReadFile(validPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, legacyVer := range []uint32{1, 2, 3} {
		raw := bytes.Clone(baseRaw)
		binary.BigEndian.PutUint32(raw[8:12], legacyVer)
		binary.BigEndian.PutUint32(raw[84:88], crc32.Checksum(raw[:84], transactionIndexCRC))
		p := filepath.Join(dir, "legacy.gtxi")
		if err := os.WriteFile(p, raw, 0644); err != nil {
			t.Fatal(err)
		}
		run, err := OpenTransactionIndexRun(p)
		if err == nil {
			_ = run.Close()
			t.Fatalf("OpenTransactionIndexRun unexpectedly accepted legacy version %d", legacyVer)
		}
		if !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
			t.Fatalf("legacy version %d error %q missing migration guidance", legacyVer, err)
		}
	}
}
