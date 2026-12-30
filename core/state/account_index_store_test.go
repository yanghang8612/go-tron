package state

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/params"
)

// TestAccountNameIndexRoundTrip exercises write/read/has/delete and confirms the
// name index is case-sensitive (java-tron AccountIndexStore stores name bytes
// verbatim, unlike the lower-cased id index).
func TestAccountNameIndexRoundTrip(t *testing.T) {
	sdb := newTestStateDB(t)
	owner := testAddr(0xaa)

	if sdb.HasAccountNameIndex([]byte("alice")) {
		t.Fatal("absent name reports present")
	}
	if got := sdb.ReadAccountNameIndex([]byte("alice")); got != nil {
		t.Fatalf("absent: got %x, want nil", got)
	}
	if got, ok, err := sdb.ReadAccountNameIndexStrict([]byte("alice")); got != nil || ok || err != nil {
		t.Fatalf("strict absent name: got %x ok=%v err=%v, want nil false nil", got, ok, err)
	}

	if err := sdb.WriteAccountNameIndex([]byte("alice"), owner); err != nil {
		t.Fatal(err)
	}
	if !sdb.HasAccountNameIndex([]byte("alice")) {
		t.Fatal("after write: Has returned false")
	}
	if got := sdb.ReadAccountNameIndex([]byte("alice")); !bytes.Equal(got, owner.Bytes()) {
		t.Fatalf("read: got %x, want %x", got, owner.Bytes())
	}
	if got, ok, err := sdb.ReadAccountNameIndexStrict([]byte("alice")); err != nil || !ok || !bytes.Equal(got, owner.Bytes()) {
		t.Fatalf("strict read: got %x ok=%v err=%v, want %x true nil", got, ok, err, owner.Bytes())
	}
	if ok, err := sdb.HasAccountNameIndexStrict([]byte("alice")); err != nil || !ok {
		t.Fatalf("strict has: got %v err=%v, want true nil", ok, err)
	}
	// Case-sensitive: "Alice" is a distinct key from "alice".
	if sdb.HasAccountNameIndex([]byte("Alice")) {
		t.Fatal("name index must be case-sensitive")
	}
	if ok, err := sdb.HasAccountNameIndexStrict([]byte("Alice")); err != nil || ok {
		t.Fatalf("strict has mixed case: got %v err=%v, want false nil", ok, err)
	}

	if err := sdb.DeleteAccountNameIndex([]byte("alice")); err != nil {
		t.Fatal(err)
	}
	if sdb.HasAccountNameIndex([]byte("alice")) {
		t.Fatal("after delete: Has returned true")
	}
}

func TestBlackholeAddressIgnoresMutableName(t *testing.T) {
	s := newTestStateDB(t)
	if err := s.WriteAccountNameIndex([]byte("Blackhole"), testAddr(5)); err != nil {
		t.Fatal(err)
	}
	if s.BlackholeAddress() != params.BlackholeAddress {
		t.Fatal("uncommitted name redirected burn")
	}
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := New(root, s.db)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.BlackholeAddress() != params.BlackholeAddress || reopened.Error() != nil {
		t.Fatal("committed name redirected burn", reopened.Error())
	}
}

func TestBlackholeAddressCacheLifecycleAndInvalidation(t *testing.T) {
	s := newTestStateDB(t)
	want := testAddr(6)
	s.SetBlackholeAddress(want)
	for _, copyState := range []func() (*StateDB, error){s.Copy, s.CopyBlockExecutionBase} {
		cp, err := copyState()
		if err != nil {
			t.Fatal(err)
		}
		cp.FinalizeTransaction()
		cp.SetHistoricalLatestView(newHistoryFixture(t).reader(), 1)
		db := rawdb.NewMemoryDatabase()
		defer db.Close()
		if err := rawdb.WriteGenesisBlackholeAddress(db, testAddr(7)); err != nil {
			t.Fatal(err)
		}
		cp.SetAccountKVIndexStore(db)
		if cp.BlackholeAddress() != want {
			t.Fatal("lost explicit address")
		}
		cp.SetBlackholeAddress(tcommon.Address{})
		if cp.BlackholeAddress() != testAddr(7) {
			t.Fatal("missing singleton")
		}
		cp.SetAccountKVIndexStore(s.db.DiskDB())
		if cp.BlackholeAddress() != params.BlackholeAddress {
			t.Fatal("stale singleton")
		}
	}
}

func TestBlackholeAddressGenesisRecipe(t *testing.T) {
	custom := testAddr(9)
	payload, err := json.Marshal(params.Genesis{Accounts: []params.GenesisAccount{{Address: custom, AccountName: "Blackhole"}}})
	if err != nil {
		t.Fatal(err)
	}
	nile, err := hex.DecodeString("412576ed42ef309f840211bae07c859ef1f2c2dabd")
	if err != nil {
		t.Fatal(err)
	}
	for hash, want := range map[tcommon.Hash]tcommon.Address{
		params.NileGenesisHash:    tcommon.BytesToAddress(nile),
		params.MainnetGenesisHash: params.BlackholeAddress,
		{1}:                       custom,
	} {
		s := newTestStateDB(t)
		if err := rawdb.WriteStateGenesisRecipe(s.db.DiskDB(), hash, payload); err != nil {
			t.Fatal(err)
		}
		if got := s.BlackholeAddress(); got != want || s.Error() != nil {
			t.Fatal(got, want, s.Error())
		}
	}
	s := newTestStateDB(t)
	if err := rawdb.WriteStateGenesisRecipe(s.db.DiskDB(), tcommon.Hash{2}, []byte("{")); err != nil {
		t.Fatal(err)
	}
	if s.BlackholeAddress() != params.BlackholeAddress || s.Error() == nil || s.blackholeAddrCached {
		t.Fatal("cached invalid recipe")
	}
}

func TestAccountIDLocaleRoot(t *testing.T) {
	if !bytes.Equal(accountIdIndexKVKey([]byte("İ")), accountIdIndexKVKey([]byte("i\u0307"))) {
		t.Fatal("missing combining dot")
	}
	if got := accountIdIndexKVKey([]byte{0xff, 'A'}); !bytes.Equal(got, []byte{accountIdIndexTag, 0xff, 'a'}) {
		t.Fatal(got)
	}
}

func BenchmarkBlackholeAddress(b *testing.B) {
	sdb, err := New(tcommon.Hash(ethtypes.EmptyRootHash), NewDatabase(ethrawdb.NewMemoryDatabase()))
	if err != nil {
		b.Fatal(err)
	}
	want := params.BlackholeAddress
	if err := sdb.WriteAccountNameIndex([]byte("Blackhole"), want); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if got := sdb.BlackholeAddress(); got != want {
			b.Fatalf("blackhole address = %s, want %s", got.Hex(), want.Hex())
		}
	}
}

func BenchmarkBlackholeAddressCommitted(b *testing.B) {
	sdb, err := New(tcommon.Hash(ethtypes.EmptyRootHash), NewDatabase(ethrawdb.NewMemoryDatabase()))
	if err != nil {
		b.Fatal(err)
	}
	want := params.BlackholeAddress
	if err := sdb.WriteAccountNameIndex([]byte("Blackhole"), want); err != nil {
		b.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if got := sdb.BlackholeAddress(); got != want {
			b.Fatalf("blackhole address = %s, want %s", got.Hex(), want.Hex())
		}
	}
}

// TestAccountIdIndexCaseInsensitive ports the java-parity case-insensitivity
// contract from the old flat accessor: ids are lower-cased at the store
// boundary, so any-case lookups resolve the same entry.
func TestAccountIdIndexCaseInsensitive(t *testing.T) {
	sdb := newTestStateDB(t)
	owner := testAddr(0xbb)

	if err := sdb.WriteAccountIdIndex([]byte("AliceID1"), owner); err != nil {
		t.Fatal(err)
	}
	if !sdb.HasAccountIdIndex([]byte("aliceid1")) {
		t.Fatal("lower-case lookup missing")
	}
	if got := sdb.ReadAccountIdIndex([]byte("ALICEID1")); !bytes.Equal(got, owner.Bytes()) {
		t.Fatalf("upper-case lookup: got %x, want %x", got, owner.Bytes())
	}
	if got, ok, err := sdb.ReadAccountIdIndexStrict([]byte("ALICEID1")); err != nil || !ok || !bytes.Equal(got, owner.Bytes()) {
		t.Fatalf("strict upper-case lookup: got %x ok=%v err=%v, want %x true nil", got, ok, err, owner.Bytes())
	}
	if ok, err := sdb.HasAccountIdIndexStrict([]byte("ALICEID1")); err != nil || !ok {
		t.Fatalf("strict has account id: got %v err=%v, want true nil", ok, err)
	}
	if err := sdb.DeleteAccountIdIndex([]byte("aLiCeId1")); err != nil {
		t.Fatal(err)
	}
	if sdb.HasAccountIdIndex([]byte("AliceID1")) {
		t.Fatal("after case-insensitive delete: Has returned true")
	}
}

func TestAccountIndexRejectsMalformedAddressValues(t *testing.T) {
	sdb := newTestStateDB(t)
	if err := sdb.SystemKVPut(kvdomains.SystemAccountIndex, accountNameIndexKVKey([]byte("alice")), []byte("short")); err != nil {
		t.Fatalf("write malformed account name index: %v", err)
	}
	if err := sdb.SystemKVPut(kvdomains.SystemAccountIndex, accountIdIndexKVKey([]byte("aliceid1")), []byte("short")); err != nil {
		t.Fatalf("write malformed account id index: %v", err)
	}

	if got := sdb.ReadAccountNameIndex([]byte("alice")); got != nil {
		t.Fatalf("ReadAccountNameIndex malformed = %x, want nil", got)
	}
	gotName, nameOK, nameErr := sdb.ReadAccountNameIndexStrict([]byte("alice"))
	if nameErr == nil || !nameOK || gotName != nil || !strings.Contains(nameErr.Error(), "account name index") {
		t.Fatalf("ReadAccountNameIndexStrict malformed = %x ok=%v err=%v, want nil true malformed length", gotName, nameOK, nameErr)
	}
	if ok, err := sdb.HasAccountNameIndexStrict([]byte("alice")); err == nil || ok || !strings.Contains(err.Error(), "account name index") {
		t.Fatalf("HasAccountNameIndexStrict malformed = %v err=%v, want false malformed length", ok, err)
	}
	if got := sdb.ReadAccountIdIndex([]byte("aliceid1")); got != nil {
		t.Fatalf("ReadAccountIdIndex malformed = %x, want nil", got)
	}
	got, ok, err := sdb.ReadAccountIdIndexStrict([]byte("aliceid1"))
	if err == nil || !ok || got != nil || !strings.Contains(err.Error(), "malformed length") {
		t.Fatalf("ReadAccountIdIndexStrict malformed = %x ok=%v err=%v, want nil true malformed length", got, ok, err)
	}
	if ok, err := sdb.HasAccountIdIndexStrict([]byte("aliceid1")); err == nil || ok || !strings.Contains(err.Error(), "account id index") {
		t.Fatalf("HasAccountIdIndexStrict malformed = %v err=%v, want false malformed length", ok, err)
	}
}

func TestAccountIdIndexAtSurfacesMalformedAddressValue(t *testing.T) {
	f := newHistoryFixture(t)
	f.applyBlock(tcommon.Hash{0x01}, func(s *StateDB) {
		if err := s.SystemKVPut(kvdomains.SystemAccountIndex, accountIdIndexKVKey([]byte("aliceid1")), []byte("short")); err != nil {
			t.Fatalf("write malformed account id index: %v", err)
		}
	})
	f.applyBlock(tcommon.Hash{0x02}, func(*StateDB) {})

	got, ok, err := f.reader().AccountIdIndexAt([]byte("ALICEID1"), 1)
	if err == nil || ok || got != nil || !strings.Contains(err.Error(), "account id index at block 1") {
		t.Fatalf("AccountIdIndexAt malformed = %x ok=%v err=%v, want nil false block decode error", got, ok, err)
	}
}

// TestAccountIndexTagDisambiguation confirms the name and id key-spaces never
// collide inside the shared SystemAccountIndex domain even for identical bytes.
func TestAccountIndexTagDisambiguation(t *testing.T) {
	sdb := newTestStateDB(t)
	nameOwner := testAddr(0x11)
	idOwner := testAddr(0x22)

	// Same bytes "shared" written to both key-spaces. The id is stored
	// lower-cased, so use an already-lower-case value to make the bytes equal.
	if err := sdb.WriteAccountNameIndex([]byte("shared"), nameOwner); err != nil {
		t.Fatal(err)
	}
	if err := sdb.WriteAccountIdIndex([]byte("shared"), idOwner); err != nil {
		t.Fatal(err)
	}
	if got := sdb.ReadAccountNameIndex([]byte("shared")); !bytes.Equal(got, nameOwner.Bytes()) {
		t.Fatalf("name lookup polluted by id: got %x, want %x", got, nameOwner.Bytes())
	}
	if got := sdb.ReadAccountIdIndex([]byte("shared")); !bytes.Equal(got, idOwner.Bytes()) {
		t.Fatalf("id lookup polluted by name: got %x, want %x", got, idOwner.Bytes())
	}
}

// TestAccountIndexAnchorAndRewind is the state-layer gate for this phase:
// rooting an account-index change moves the state root (anchor), and reopening
// an old root recovers the old name+id mappings (rewind). Mirrors applyBlock's
// per-block parent-root open with a fresh StateDB per commit.
func TestAccountIndexAnchorAndRewind(t *testing.T) {
	sdb := newTestStateDB(t)
	ownerA := testAddr(0x01)
	ownerB := testAddr(0x02)

	// R1: name "alice"->A, id "userone1"->A.
	if err := sdb.WriteAccountNameIndex([]byte("alice"), ownerA); err != nil {
		t.Fatal(err)
	}
	if err := sdb.WriteAccountIdIndex([]byte("userone1"), ownerA); err != nil {
		t.Fatal(err)
	}
	r1, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit R1: %v", err)
	}

	// R2 built on R1 via a fresh StateDB: add name "bob"->B and id "usertwo2"->B.
	sdb2, err := New(r1, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	if err := sdb2.WriteAccountNameIndex([]byte("bob"), ownerB); err != nil {
		t.Fatal(err)
	}
	if err := sdb2.WriteAccountIdIndex([]byte("usertwo2"), ownerB); err != nil {
		t.Fatal(err)
	}
	r2, err := sdb2.Commit()
	if err != nil {
		t.Fatalf("commit R2: %v", err)
	}

	if r1 == r2 {
		t.Fatal("anchor: account-index change did not move the state root")
	}

	// Flat latest is authoritative: opening an older root reads the current
	// latest-domain rows. Historical reads must use domain history, not New(root).
	atR1, err := New(r1, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	if got := atR1.ReadAccountNameIndex([]byte("alice")); !bytes.Equal(got, ownerA.Bytes()) {
		t.Fatalf("R1-open name alice: got %x", got)
	}
	if got := atR1.ReadAccountNameIndex([]byte("bob")); !bytes.Equal(got, ownerB.Bytes()) {
		t.Fatalf("R1-open latest name bob: got %x", got)
	}
	if got := atR1.ReadAccountIdIndex([]byte("usertwo2")); !bytes.Equal(got, ownerB.Bytes()) {
		t.Fatalf("R1-open latest id usertwo2: got %x", got)
	}

	atR2, err := New(r2, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	if got := atR2.ReadAccountNameIndex([]byte("bob")); !bytes.Equal(got, ownerB.Bytes()) {
		t.Fatalf("R2 name bob: got %x", got)
	}
	if got := atR2.ReadAccountIdIndex([]byte("userone1")); !bytes.Equal(got, ownerA.Bytes()) {
		t.Fatalf("R2 id userone1: got %x", got)
	}
	if got := atR2.ReadAccountIdIndex([]byte("usertwo2")); !bytes.Equal(got, ownerB.Bytes()) {
		t.Fatalf("R2 id usertwo2: got %x", got)
	}
}

// TestAccountIndexValueIsAddress confirms the stored value is the raw 21-byte
// owner address, matching the prior flat on-disk format.
func TestAccountIndexValueIsAddress(t *testing.T) {
	sdb := newTestStateDB(t)
	owner := testAddr(0x7e)
	if err := sdb.WriteAccountNameIndex([]byte("name"), owner); err != nil {
		t.Fatal(err)
	}
	got := sdb.ReadAccountNameIndex([]byte("name"))
	if len(got) != tcommon.AddressLength {
		t.Fatalf("value length: got %d, want %d", len(got), tcommon.AddressLength)
	}
	if tcommon.BytesToAddress(got) != owner {
		t.Fatalf("value decode: got %x, want %x", got, owner.Bytes())
	}
}
