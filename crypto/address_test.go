package crypto

import (
	"crypto/ecdsa"
	"encoding/hex"
	"testing"

	"github.com/tronprotocol/go-tron/common"
)

func TestPubkeyToAddress(t *testing.T) {
	key, _ := GenerateKey()
	addr := PubkeyToAddress(&key.PublicKey)
	if len(addr) != common.AddressLength {
		t.Fatalf("expected %d bytes, got %d", common.AddressLength, len(addr))
	}
	if addr[0] != common.AddressPrefixMainnet {
		t.Fatalf("expected prefix 0x41, got 0x%x", addr[0])
	}
}

func TestAddressFromKnownKey(t *testing.T) {
	privHex := "da146374a75310b9666e834ee4ad0866d6f4035967bfc76217c5a495fff9f0d0"
	privBytes, _ := hex.DecodeString(privHex)
	key, err := BytesToPrivateKey(privBytes)
	if err != nil {
		t.Fatal(err)
	}
	addr := PubkeyToAddress(&key.PublicKey)
	if addr[0] != 0x41 {
		t.Fatalf("expected 0x41 prefix, got 0x%x", addr[0])
	}
	addr2 := PubkeyToAddress(&key.PublicKey)
	if addr != addr2 {
		t.Fatal("address derivation is not deterministic")
	}
}

func TestBase58CheckEncodeDecode(t *testing.T) {
	addrHex := "41a614f803b6fd780986a42c78ec9c7f77e6ded13c"
	addrBytes, _ := hex.DecodeString(addrHex)
	addr := common.BytesToAddress(addrBytes)
	encoded := AddressToBase58(addr)
	if len(encoded) != 34 || encoded[0] != 'T' {
		t.Fatalf("invalid TRON encoding %q", encoded)
	}
	decoded, err := Base58ToAddress(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if decoded != addr {
		t.Fatalf("round trip failed: got %s, want %s", decoded.Hex(), addr.Hex())
	}
}

func TestPubkeyToAddressEmpty(t *testing.T) {
	for _, pub := range []*ecdsa.PublicKey{nil, {}} {
		if got := PubkeyToAddress(pub); got != (common.Address{}) {
			t.Errorf("empty public key returned %x", got)
		}
	}
}

func TestBase58ToAddressRejectsInvalidAddresses(t *testing.T) {
	reject := func(s string) {
		t.Helper()
		if got, err := Base58ToAddress(s); err == nil || got != (common.Address{}) {
			t.Errorf("Base58ToAddress(%q) = %x, %v", s, got, err)
		}
	}
	for _, prefix := range []byte{0x42, 0x43} {
		encoded := AddressToBase58(common.Address{prefix})
		if len(encoded) != 34 || encoded[0] != 'T' {
			t.Fatalf("expected T-prefixed 34-character test address, got %q", encoded)
		}
		reject(encoded)
	}
	reject("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa") // Bitcoin, version 0
	short := AddressToBase58(common.Address{})
	if len(short) == 34 {
		t.Fatal("expected a short Base58Check address")
	}
	reject(short)
	reject(AddressToBase58(common.Address{0xff})) // 35 characters
	reject("T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwc")  // final b changed to c
}
