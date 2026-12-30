package conformance

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"path/filepath"
	"slices"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestR2Batch1FixtureRoundTrip(t *testing.T) {
	a, b := tcommon.Address{0x41, 1}, tcommon.Address{0x41, 2}
	acc := &corepb.Account{Address: a[:], Balance: 60, AssetV2: map[string]int64{"1000001": 9},
		FrozenV2:        []*corepb.Account_FreezeV2{{Type: corepb.ResourceCode_ENERGY, Amount: 7}},
		Frozen:          []*corepb.Account_Frozen{{FrozenBalance: 10, ExpireTime: 120}, {FrozenBalance: 2, ExpireTime: 140}},
		FrozenSupply:    []*corepb.Account_Frozen{{FrozenBalance: 11, ExpireTime: 150}},
		Votes:           []*corepb.Vote{{VoteAddress: b[:], VoteCount: 2}},
		AccountResource: &corepb.Account_AccountResource{EnergyUsage: 10, DelegatedFrozenV2BalanceForEnergy: 5},
		OwnerPermission: &corepb.Permission{Threshold: 1, Keys: []*corepb.Key{{Address: a[:], Weight: 1}}}}
	pack := func(m proto.Message) json.RawMessage {
		data, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(data)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	cs, err := types.NewContractState(7).Bytes()
	if err != nil {
		t.Fatal(err)
	}
	slot, v, h := tcommon.Hash{31: 4}, tcommon.Hash{31: 6}, tcommon.Hash{31: 7}
	seed := Seed{Schema: SchemaVersion, ClosureAddresses: []string{a.Hex(), b.Hex()},
		Accounts:        []SeedAccount{{Address: a.Hex(), Raw: pack(acc)}},
		Contracts:       []SeedContract{{Address: b.Hex(), CodeHex: "6001", Raw: pack(&contractpb.SmartContract{ContractAddress: b[:], OriginAddress: a[:]})}},
		ContractStorage: []SnapshotStorage{{Address: b.Hex(), Key: slot.Hex(), Value: v.Hex()}},
		BlockHashes:     map[uint64]string{2: h.Hex()},
		ContractStates:  []SnapshotContractState{{Address: b.Hex(), ContractStateProto: base64.StdEncoding.EncodeToString(cs)}}}
	path := filepath.Join(t.TempDir(), "seed.json")
	writeJSON(t, path, seed)
	l, err := LoadSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	check := func(l *Loaded) [32]byte {
		s := l.StateDB
		if s.GetTRC10Balance(a, 1000001) != 9 || s.GetEnergyUsage(a) != 10 || len(s.GetVotes(a)) != 1 {
			t.Fatalf("lost split fields: %v", s.GetAccount(a).Proto())
		}
		if f, err := s.GetAccountFrozenBandwidthV1(a); err != nil || f != 12 {
			t.Fatalf("frozen=%d: %v", f, err)
		}
		if got := s.GetAccount(a).Proto(); !proto.Equal(got, acc) {
			t.Fatalf("account %v want %v", got, acc)
		}
		if !bytes.Equal(s.GetContract(b).GetOriginAddress(), a[:]) || s.ReadContractState(b).UpdateCycle() != 7 || s.GetState(b, slot) != v {
			t.Fatal("missing contract metadata, state or storage")
		}
		if hash, ok, err := vm.BlockHashByNumberStrict(l.DiskDB, 2); err != nil || !ok || hash != h {
			t.Fatalf("block hash: %v %v %v", hash, ok, err)
		}
		d, err := DigestBStrict(s, l.DiskDB, l.Closure, l.DynProps)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	before := check(l)
	snap, err := DumpSnapshot(l, 4)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(snap)
	if err != nil {
		t.Fatal(err)
	}
	other, _, err := LoadSnapshot(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if check(other) != before {
		t.Fatal("snapshot digest drift")
	}
	l.StateDB.SetState(b, slot, h)
	if after := DigestB(l.StateDB, l.DiskDB, l.Closure, l.DynProps); after == before {
		t.Fatal("dirty slot absent from digest")
	}
	trigger, err := anypb.New(&contractpb.TriggerSmartContract{ContractAddress: b[:]})
	if err != nil {
		t.Fatal(err)
	}
	block := types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{}}, Transactions: []*corepb.Transaction{{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TriggerSmartContract, Parameter: trigger}}}}}})
	addrs, _, err := ComputeClosureWithState([]*types.Block{block}, nil, l.StateDB)
	if err != nil || !slices.Contains(addrs, a) || !slices.Contains(addrs, l.StateDB.BlackholeAddress()) {
		t.Fatalf("incomplete closure: %v %v", addrs, err)
	}
}

func TestR2Batch1StrictDiagnostics(t *testing.T) {
	s, db, dp, addrs := newDigestFixture(t)
	a := addrs[0]
	dp.SetString(string([]byte{0xff}), "one")
	before := DigestC(s, db, addrs, dp)
	pb := s.GetAccount(a).Proto()
	pb.Balance++
	pb.NetWindowSize++
	pb.FrozenV2 = []*corepb.Account_FreezeV2{{Amount: 2}, {Amount: 3}}
	dp.SetString(string([]byte{0xfe}), "two")
	after := DigestC(s, db, addrs, dp)
	if diffs := diffC(after, before); len(diffs) < 4 {
		t.Fatalf("masked differences: %v", diffs)
	}
	if diffs := diffC([]byte("{"), before); len(diffs) != 1 || diffs[0].Field != "_invalidDiagnostic" {
		t.Fatal("malformed diagnostics accepted")
	}
	pb.Asset = map[string]int64{string([]byte{0xff}): 1}
	if _, err := DigestBStrict(s, db, addrs, dp); err == nil {
		t.Fatal("invalid protobuf marshaled")
	}
}

func TestR2Batch1AllowlistAndWitness(t *testing.T) {
	p := filepath.Join(t.TempDir(), "exceptions.json")
	entries := []AllowlistEntry{{BlockNum: 2, Field: "b"}, {BlockNum: 1, Field: "c"}, {BlockNum: 1, Field: "a", ExpiresIsoDate: "2025-01-01"}}
	writeJSON(t, p, entries)
	al, err := LoadAllowlist(p)
	if err != nil {
		t.Fatal(err)
	}
	stale := al.Stale()
	if len(stale) != 3 || stale[0].Field != "a" || stale[1].Field != "c" || stale[2].Field != "b" {
		t.Fatalf("stale order %v", stale)
	}
	if al.isAllowedAt(1, "a", time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC).UnixMilli()) {
		t.Fatal("expired entry used")
	}
	entries[0].ExpiresIsoDate = "2025-02-29"
	writeJSON(t, p, entries)
	if _, err := LoadAllowlist(p); err == nil {
		t.Fatal("malformed date accepted")
	}
	s, _, _, addrs := newDigestFixture(t)
	w, err := types.NewWitness(addrs[0], "test").Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if err := applySeedWitness(s, addrs[1], SeedWitness{Address: addrs[1].Hex(), WitnessProto: base64.StdEncoding.EncodeToString(w)}); err == nil {
		t.Fatal("witness address mismatch accepted")
	}
}
