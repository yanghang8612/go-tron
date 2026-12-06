package common

import (
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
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
