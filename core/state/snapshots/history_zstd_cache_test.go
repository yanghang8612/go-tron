package snapshots

import (
	"bytes"
	"math/rand"
	"sync"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/tronprotocol/go-tron/internal/historychunk"
)

func TestSnapshotZstdEncoderConcurrencyBounds(t *testing.T) {
	cases := []struct {
		procs int
		want  int
	}{
		{0, 2},
		{1, 2},
		{2, 2},
		{3, 2},
		{4, 2},
		{5, 3},
		{8, 4},
		{16, 8},
		{32, 8},
		{64, 8},
	}
	for _, tc := range cases {
		if got := snapshotZstdEncoderConcurrency(tc.procs); got != tc.want {
			t.Fatalf("snapshotZstdEncoderConcurrency(%d) = %d, want %d", tc.procs, got, tc.want)
		}
	}
}

func TestSnapshotBoundedZstdCodecsWireCompatibilityAndDeterminism(t *testing.T) {
	encDefault, decShared, err := cbCodec()
	if err != nil {
		t.Fatalf("cbCodec: %v", err)
	}
	encBetter, decBetter, err := cbBetterCodec()
	if err != nil {
		t.Fatalf("cbBetterCodec: %v", err)
	}
	if encDefault.MaxEncodedSize(historychunk.MaxSize) > cdcMaxEncodedChunk {
		t.Fatalf("cbEnc MaxEncodedSize(%d) = %d > cdcMaxEncodedChunk (%d)", historychunk.MaxSize, encDefault.MaxEncodedSize(historychunk.MaxSize), cdcMaxEncodedChunk)
	}
	if encBetter.MaxEncodedSize(historychunk.MaxSize) > cdcMaxEncodedChunk {
		t.Fatalf("cbBetterEnc MaxEncodedSize(%d) = %d > cdcMaxEncodedChunk (%d)", historychunk.MaxSize, encBetter.MaxEncodedSize(historychunk.MaxSize), cdcMaxEncodedChunk)
	}

	// Independent default Zstd reader verifies strict RFC 8878 wire compatibility.
	freshDec, err := zstd.NewReader(nil)
	if err != nil {
		t.Fatalf("zstd.NewReader: %v", err)
	}
	defer freshDec.Close()

	rng := rand.New(rand.NewSource(20261225))
	sizes := []int{0, 1, 255, 1 << 10, 128 << 10, 256 << 10, 512 << 10, 1 << 20, 4 << 20}
	for _, sz := range sizes {
		patterns := []struct {
			name string
			data []byte
		}{
			{
				name: "repeated",
				data: bytes.Repeat([]byte{0x00, 0x00, 0x41, 0xab, 0xcd, 0xef, 0x01, 0x02}, (sz+7)/8)[:sz],
			},
			{
				name: "random",
				data: func() []byte {
					b := make([]byte, sz)
					rng.Read(b)
					return b
				}(),
			},
		}
		for _, pat := range patterns {
			for _, codec := range []struct {
				name string
				enc  *zstd.Encoder
				dec  *zstd.Decoder
			}{
				{"default", encDefault, decShared},
				{"better", encBetter, decBetter},
			} {
				comp1 := codec.enc.EncodeAll(pat.data, nil)
				comp2 := codec.enc.EncodeAll(pat.data, nil)
				if !bytes.Equal(comp1, comp2) {
					t.Fatalf("%s/%s size=%d: non-deterministic zstd output", codec.name, pat.name, sz)
				}
				gotShared, err := codec.dec.DecodeAll(comp1, make([]byte, 0, len(pat.data)))
				if err != nil || !bytes.Equal(gotShared, pat.data) {
					t.Fatalf("%s/%s size=%d: shared decode mismatch err=%v", codec.name, pat.name, sz, err)
				}
				gotFresh, err := freshDec.DecodeAll(comp1, nil)
				if err != nil || !bytes.Equal(gotFresh, pat.data) {
					t.Fatalf("%s/%s size=%d: fresh RFC 8878 decode mismatch err=%v", codec.name, pat.name, sz, err)
				}
			}
		}
	}

	// Concurrent safety & determinism under -race.
	payload := make([]byte, 300<<10)
	for i := range payload {
		payload[i] = byte((i * 31) ^ (i >> 7))
	}
	wantDefault := encDefault.EncodeAll(payload, nil)
	wantBetter := encBetter.EncodeAll(payload, nil)

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 4; i++ {
				if id%2 == 0 {
					got := encDefault.EncodeAll(payload, nil)
					if !bytes.Equal(got, wantDefault) {
						t.Errorf("concurrent cbEnc output diverged")
					}
					dec, err := decShared.DecodeAll(got, make([]byte, 0, len(payload)))
					if err != nil || !bytes.Equal(dec, payload) {
						t.Errorf("concurrent cbDec failed: %v", err)
					}
				} else {
					got := encBetter.EncodeAll(payload, nil)
					if !bytes.Equal(got, wantBetter) {
						t.Errorf("concurrent cbBetterEnc output diverged")
					}
					dec, err := decBetter.DecodeAll(got, make([]byte, 0, len(payload)))
					if err != nil || !bytes.Equal(dec, payload) {
						t.Errorf("concurrent cbBetterDec failed: %v", err)
					}
				}
			}
		}(g)
	}
	wg.Wait()
}
