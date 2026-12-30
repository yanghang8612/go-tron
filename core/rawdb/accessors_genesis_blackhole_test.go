package rawdb

import (
	"bytes"
	"testing"

	"github.com/tronprotocol/go-tron/common"
)

func TestGenesisBlackholeProtectedMetadata(t *testing.T) {
	db := NewMemoryDatabase()
	defer db.Close()
	key := genesisBlackholeAddrKey
	if _, ok, err := ReadGenesisBlackholeAddressStrict(db); ok || err != nil {
		t.Fatal(ok, err)
	}
	if _, ok := LookupRootedStateKey(key); ok || !IsProtectedStateMutationKey(key) || ClassifyPhysicalKeyString(string(key)) != PhysicalKeyFamilyChainMetadata {
		t.Fatal("incorrect genesis metadata classification")
	}
	for _, prefix := range StateCommitmentSourcePrefixes() {
		if bytes.HasPrefix(key, prefix) {
			t.Fatal("rooted genesis address")
		}
	}
	if WriteGenesisBlackholeAddress(db, common.Address{}) == nil {
		t.Fatal("invalid prefix")
	}
	for _, raw := range [][]byte{{}, {0x41}, make([]byte, 21), make([]byte, 22)} {
		if err := db.Put(key, raw); err != nil {
			t.Fatal(err)
		}
		if _, _, err := ReadGenesisBlackholeAddressStrict(db); err == nil {
			t.Fatalf("accepted %x", raw)
		}
		if _, ok := ReadGenesisBlackholeAddress(db); ok {
			t.Fatal("accepted invalid value")
		}
	}
	addr := common.Address{0x41, 1}
	if err := WriteGenesisBlackholeAddress(db, addr); err != nil {
		t.Fatal(err)
	}
	if err := ResetMutableState(db); err != nil {
		t.Fatal(err)
	}
	if got, ok := ReadGenesisBlackholeAddress(db); !ok || got != addr {
		t.Fatal(got, ok)
	}
}
