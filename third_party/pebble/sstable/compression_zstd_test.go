package sstable

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"sync"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func TestZstdEncoderConcurrency(t *testing.T) {
	tests := []struct {
		procs int
		want  int
	}{
		{procs: -8, want: 2},
		{procs: 0, want: 2},
		{procs: 1, want: 2},
		{procs: 2, want: 2},
		{procs: 3, want: 2},
		{procs: 4, want: 2},
		{procs: 5, want: 3},
		{procs: 8, want: 4},
		{procs: 16, want: 8},
		{procs: 31, want: 16},
		{procs: 32, want: 16},
		{procs: 64, want: 16},
		{procs: math.MaxInt, want: 16},
	}
	for _, tc := range tests {
		if got := zstdEncoderConcurrency(tc.procs); got != tc.want {
			t.Errorf("zstdEncoderConcurrency(%d) = %d, want %d", tc.procs, got, tc.want)
		}
	}
}

func makeCompressibleBlock(seed uint64, size int) []byte {
	buf := make([]byte, size)
	var input [16]byte
	binary.LittleEndian.PutUint64(input[0:8], seed)
	pos := 0
	for rec := uint64(0); pos < size; rec++ {
		binary.LittleEndian.PutUint64(input[8:16], rec)
		h := sha256.Sum256(input[:])
		var row [48]byte
		copy(row[0:8], []byte("GTRC\x02\x00\x00\x01"))
		copy(row[8:24], h[:16])
		copy(row[24:32], []byte("GTRC\x02\x00\x00\x01"))
		copy(row[32:48], h[16:32])
		pos += copy(buf[pos:], row[:])
	}
	return buf
}

func TestZstdBlockRoundTripAcrossSizes(t *testing.T) {
	// Include empty, tiny, standard 16 KiB SST blocks, 128 KiB single-block
	// boundary, 256 KiB window boundary, and 512 KiB cross-window blocks.
	sizes := []int{0, 1, 128, 16 << 10, 128 << 10, 256 << 10, 512 << 10}

	// Independent upstream-default zstd decoder verifies standard RFC 8878 wire
	// compatibility (rollback safety with older/upstream Pebble readers).
	extDec, err := zstd.NewReader(nil)
	if err != nil {
		t.Fatalf("zstd.NewReader: %v", err)
	}
	defer extDec.Close()

	for _, better := range []bool{false, true} {
		for i, size := range sizes {
			src := makeCompressibleBlock(uint64(i+1), size)
			typ, compressed := compressBlockWithLevel(ZstdCompression, better, src, nil)
			if typ != zstdCompressionBlockType {
				t.Fatalf("better=%v size=%d: blockType = %v, want zstd", better, size, typ)
			}

			decodedLen, prefixLen, err := decompressedLen(typ, compressed)
			if err != nil {
				t.Fatalf("better=%v size=%d: decompressedLen: %v", better, size, err)
			}
			if decodedLen != len(src) {
				t.Fatalf("better=%v size=%d: decodedLen = %d, want %d", better, size, decodedLen, len(src))
			}

			gotBuf := make([]byte, decodedLen)
			got, err := decompressInto(typ, compressed[prefixLen:], gotBuf)
			if err != nil {
				t.Fatalf("better=%v size=%d: decompressInto: %v", better, size, err)
			}
			if !bytes.Equal(got, src) {
				t.Fatalf("better=%v size=%d: Pebble decode mismatch", better, size)
			}

			extGot, err := extDec.DecodeAll(compressed[prefixLen:], nil)
			if err != nil {
				t.Fatalf("better=%v size=%d: external DecodeAll: %v", better, size, err)
			}
			if !bytes.Equal(extGot, src) {
				t.Fatalf("better=%v size=%d: external zstd decode mismatch", better, size)
			}
		}
	}
}

func TestZstdBlockConcurrentRoundTrip(t *testing.T) {
	// Drive more goroutines than zstdMaxEncoderConcurrency to exercise encoder
	// pool contention and channel handoff safely under -race.
	const workers = 24
	small := makeCompressibleBlock(101, 16<<10)
	large := makeCompressibleBlock(202, 300<<10)

	var wg sync.WaitGroup
	errCh := make(chan error, workers*2)
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			better := id%2 == 1
			var compBuf, decBuf []byte
			for round := 0; round < 6; round++ {
				src := small
				if round == 0 {
					src = large
				}
				typ, compressed := compressBlockWithLevel(ZstdCompression, better, src, compBuf[:0])
				compBuf = compressed
				decodedLen, prefixLen, err := decompressedLen(typ, compressed)
				if err != nil {
					errCh <- err
					return
				}
				if cap(decBuf) < decodedLen {
					decBuf = make([]byte, decodedLen)
				} else {
					decBuf = decBuf[:decodedLen]
				}
				got, err := decompressInto(typ, compressed[prefixLen:], decBuf)
				if err != nil {
					errCh <- err
					return
				}
				if !bytes.Equal(got, src) {
					errCh <- zstd.ErrCRCMismatch
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent zstd roundtrip failed: %v", err)
	}
}
