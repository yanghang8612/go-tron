package common

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
)

func TestAddressSize(t *testing.T) {
	var addr Address
	if len(addr) != AddressLength {
		t.Fatalf("expected %d, got %d", AddressLength, len(addr))
	}
}

func TestBytesToAddress(t *testing.T) {
	b, _ := hex.DecodeString("41a614f803b6fd780986a42c78ec9c7f77e6ded13c")
	addr := BytesToAddress(b)
	if addr[0] != 0x41 {
		t.Fatalf("expected prefix 0x41, got 0x%x", addr[0])
	}
	if hex.EncodeToString(addr[:]) != "41a614f803b6fd780986a42c78ec9c7f77e6ded13c" {
		t.Fatalf("unexpected address: %x", addr)
	}
}

func TestAddressHex(t *testing.T) {
	b, _ := hex.DecodeString("41a614f803b6fd780986a42c78ec9c7f77e6ded13c")
	addr := BytesToAddress(b)
	if addr.Hex() != "41a614f803b6fd780986a42c78ec9c7f77e6ded13c" {
		t.Fatalf("expected 41a614f803b6fd780986a42c78ec9c7f77e6ded13c, got %s", addr.Hex())
	}
	if got := addr.TerminalString(); got != "41a614..ded13c" {
		t.Fatalf("Address.TerminalString = %q, want %q", got, "41a614..ded13c")
	}
	if got := addr.AccountID().TerminalString(); got != "a614f8..ded13c" {
		t.Fatalf("AccountID.TerminalString = %q, want %q", got, "a614f8..ded13c")
	}
}

func TestEmptyAddress(t *testing.T) {
	var addr Address
	if !addr.IsEmpty() {
		t.Fatal("zero address should be empty")
	}
	b, _ := hex.DecodeString("41a614f803b6fd780986a42c78ec9c7f77e6ded13c")
	addr = BytesToAddress(b)
	if addr.IsEmpty() {
		t.Fatal("non-zero address should not be empty")
	}
}

func TestAddressAccountID(t *testing.T) {
	var addr Address
	addr[0] = AddressPrefixMainnet
	for i := 1; i < AddressLength; i++ {
		addr[i] = byte(i)
	}
	id := addr.AccountID()
	if len(id.Bytes()) != AccountIDLength {
		t.Fatalf("AccountID len = %d, want %d", len(id.Bytes()), AccountIDLength)
	}
	if !bytes.Equal(id.Bytes(), addr[1:]) {
		t.Fatalf("AccountID = %x, want %x", id.Bytes(), addr[1:])
	}
}

func TestAccountIDRoundTrip(t *testing.T) {
	var addr Address
	addr[0] = AddressPrefixMainnet
	for i := 1; i < AddressLength; i++ {
		addr[i] = byte(0xF0 + i)
	}
	got := addr.AccountID().Address(AddressPrefixMainnet)
	if got != addr {
		t.Fatalf("round-trip = %x, want %x", got.Bytes(), addr.Bytes())
	}
}

func TestValidPrefixRejectsNonMainnet(t *testing.T) {
	var mainnet Address
	mainnet[0] = AddressPrefixMainnet
	if !mainnet.ValidPrefix() {
		t.Fatal("0x41 prefix must be valid")
	}
	// Only 0x41 is accepted; the legacy 0xa0 testnet prefix and any other byte
	// are rejected, so distinct addresses can never collide on one AccountID.
	for _, p := range []byte{0xa0, 0x00, 0x42} {
		var addr Address
		addr[0] = p
		if addr.ValidPrefix() {
			t.Fatalf("prefix %#x must be rejected (only 0x41 is valid)", p)
		}
	}
}

func TestAddressFormat(t *testing.T) {
	hexStr := "41a614f803b6fd780986a42c78ec9c7f77e6ded13c"
	b, _ := hex.DecodeString(hexStr)
	addr := BytesToAddress(b)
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
		if got := fmt.Sprintf(tc.verb, addr); got != tc.want {
			t.Errorf("fmt.Sprintf(%q, addr) = %q, want %q", tc.verb, got, tc.want)
		}
	}
	if got := fmt.Sprintf("%#v", addr); !strings.HasPrefix(got, "common.Address{") {
		t.Errorf("fmt.Sprintf(\"%%#v\", addr) = %q, want common.Address{...}", got)
	}
}
