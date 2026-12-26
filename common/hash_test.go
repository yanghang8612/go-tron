package common

import (
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"testing"

	"golang.org/x/crypto/sha3"
)

func TestHashSize(t *testing.T) {
	var h Hash
	if len(h) != HashLength {
		t.Fatalf("expected %d, got %d", HashLength, len(h))
	}
}

func TestBytesToHash(t *testing.T) {
	b := make([]byte, 32)
	b[31] = 0xff
	h := BytesToHash(b)
	if h[31] != 0xff {
		t.Fatal("expected last byte 0xff")
	}
}

func TestHashHex(t *testing.T) {
	b := make([]byte, 32)
	b[0] = 0xab
	h := BytesToHash(b)
	if h.Hex()[:2] != "ab" {
		t.Fatalf("expected prefix ab, got %s", h.Hex()[:2])
	}
}

func TestHexToHash(t *testing.T) {
	hexStr := "e58f33f9baf9305dc6f82b9f1934ea8f0ade2defb951258d50167028c780351f"
	h := HexToHash(hexStr)
	if hex.EncodeToString(h[:]) != hexStr {
		t.Fatal("round trip failed")
	}
	if got := h.TerminalString(); got != "e58f33..80351f" {
		t.Fatalf("TerminalString = %q, want %q", got, "e58f33..80351f")
	}
}

func TestHashFormat(t *testing.T) {
	hexStr := "000000005480d3a5e58f33f9baf9305dc6f82b9f1934ea8f0ade2defb951258d"
	h := HexToHash(hexStr)
	upper := strings.ToUpper(hexStr)

	cases := []struct {
		verb string
		want string
	}{
		{"%x", hexStr},
		{"%X", upper},
		{"%#x", "0x" + hexStr},
		{"%#X", "0X" + upper},
		{"%.4x", hexStr[:8]},
		{"%s", hexStr},
		{"%v", hexStr},
		{"%+v", hexStr},
		{"%q", `"` + hexStr + `"`},
	}
	for _, tc := range cases {
		if got := fmt.Sprintf(tc.verb, h); got != tc.want {
			t.Errorf("fmt.Sprintf(%q, h) = %q, want %q", tc.verb, got, tc.want)
		}
	}
	if got := fmt.Sprintf("%#v", h); !strings.HasPrefix(got, "common.Hash{") {
		t.Errorf("fmt.Sprintf(\"%%#v\", h) = %q, want common.Hash{...}", got)
	}
}

func TestKeccak256PooledMatchesReferenceAndConcurrent(t *testing.T) {
	ref := func(b []byte) Hash {
		h := sha3.NewLegacyKeccak256()
		_, _ = h.Write(b)
		var out Hash
		h.Sum(out[:0])
		return out
	}
	inputs := [][]byte{
		nil,
		{},
		[]byte("hello tron"),
		make([]byte, 1024),
	}
	for i := range inputs[3] {
		inputs[3][i] = byte(i * 31)
	}
	for _, in := range inputs {
		if got, want := Keccak256(in), ref(in); got != want {
			t.Fatalf("Keccak256(%x) = %x, want %x", in, got, want)
		}
	}

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			buf := make([]byte, 64)
			for i := range 200 {
				buf[0] = byte(id)
				buf[1] = byte(i)
				if got, want := Keccak256(buf), ref(buf); got != want {
					t.Errorf("concurrent Keccak256 mismatch: got %x want %x", got, want)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	// Verify exact parity across staging buffer boundaries (rate=136B, in=544B).
	for _, n := range []int{0, 1, 32, 64, 135, 136, 137, 543, 544, 545, 1088, 1089, 2048} {
		buf := make([]byte, n)
		for i := range buf {
			buf[i] = byte(i*29 + 7)
		}
		if got, want := Keccak256(buf), ref(buf); got != want {
			t.Fatalf("Keccak256(len=%d) = %x, want %x", n, got, want)
		}
	}

	// Warm pool and verify 0 allocs/op on pooled Keccak256, including stack-allocated arrays.
	sample := []byte("benchmark-keccak-payload")
	_ = Keccak256(sample)
	if allocs := testing.AllocsPerRun(100, func() {
		_ = Keccak256(sample)
	}); allocs != 0 {
		t.Fatalf("Keccak256 allocs/op = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		var local [64]byte
		local[0] = 0x42
		_ = Keccak256(local[:])
	}); allocs != 0 {
		t.Fatalf("Keccak256(stack array) allocs/op = %v, want 0", allocs)
	}
}

func BenchmarkKeccak256(b *testing.B) {
	payload := make([]byte, 64)
	for i := range payload {
		payload[i] = byte(i * 17)
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sink Hash
	for i := 0; i < b.N; i++ {
		sink = Keccak256(payload)
	}
	if sink.IsEmpty() {
		b.Fatal("unexpected empty hash")
	}
}
