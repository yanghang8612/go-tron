package state

import (
	"bytes"
	"strings"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestAppendAccountLatestObjectPreparedOwnsProtoInFinalArena(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x10)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	sdb.AddBalance(addr, 987654)
	obj := sdb.getStateObject(addr)
	wantProto, err := obj.account.MarshalStorageCoreV4(addr)
	if err != nil {
		t.Fatal(err)
	}
	obj.accountProto = nil
	encodedSize, protoSize, prepared, hasPrepared, exists, err := accountLatestObjectEncodedSize(obj, true)
	if err != nil || !exists {
		t.Fatalf("size: exists=%v err=%v", exists, err)
	}
	if protoSize != len(wantProto) {
		t.Fatalf("proto size = %d, want %d", protoSize, len(wantProto))
	}
	got, exists, freshEncoded, err := appendAccountLatestObjectPrepared(make([]byte, 0, encodedSize), obj, true, protoSize, prepared, hasPrepared)
	if err != nil || !exists || !freshEncoded {
		t.Fatalf("append: exists=%v freshEncoded=%v err=%v", exists, freshEncoded, err)
	}
	want := appendStateAccountV3Fields(nil, StateAccountVersion, wantProto, EmptyKVRoot, obj.accountKVGeneration, obj.codeHash)
	if !bytes.Equal(got, want) {
		t.Fatalf("prepared envelope = %x, want %x", got, want)
	}
	if !bytes.Equal(obj.accountProto, wantProto) || cap(obj.accountProto) != len(obj.accountProto) {
		t.Fatalf("cached proto = %x len/cap=%d/%d", obj.accountProto, len(obj.accountProto), cap(obj.accountProto))
	}
	protoOffset := bytes.Index(got, wantProto)
	if protoOffset < 0 || len(wantProto) == 0 || &got[protoOffset] != &obj.accountProto[0] {
		t.Fatal("cached account proto does not share the final envelope arena")
	}
}

func TestAppendAccountLatestObjectPreparedMinimumV4Core(t *testing.T) {
	account := types.NewAccountFromPB(&corepb.Account{})
	account.Proto().ProtoReflect().SetUnknown([]byte{0x08})
	obj := &stateObject{account: account, accountKVRoot: EmptyKVRoot}
	wantProto, err := account.MarshalStorageCoreV4()
	if err != nil {
		t.Fatal(err)
	}
	encodedSize, protoSize, prepared, hasPrepared, exists, err := accountLatestObjectEncodedSize(obj, true)
	if err != nil || !exists || protoSize != len(wantProto) {
		t.Fatalf("size fallback = encoded:%d proto:%d exists:%v cache:%x err:%v", encodedSize, protoSize, exists, obj.accountProto, err)
	}
	got, exists, freshEncoded, err := appendAccountLatestObjectPrepared(make([]byte, 0, encodedSize), obj, true, protoSize, prepared, hasPrepared)
	if err != nil || !exists || !freshEncoded {
		t.Fatalf("append fallback: exists=%v freshEncoded=%v err=%v", exists, freshEncoded, err)
	}
	want := appendStateAccountV3Fields(nil, StateAccountVersion, wantProto, EmptyKVRoot, 0, obj.codeHash)
	if !bytes.Equal(got, want) {
		t.Fatalf("one-byte envelope = %x, want %x", got, want)
	}
}

func TestCommitWritesV2Envelope(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x11)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	sdb.AddBalance(addr, 1234)
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	raw, ok, err := rawdb.ReadStateAccountLatest(reopened.accountKVIndex(), addr)
	if err != nil || !ok {
		t.Fatalf("account latest: ok=%v err=%v", ok, err)
	}
	v, err := DecodeStateAccountV3(raw)
	if err != nil {
		t.Fatalf("account latest value is not a StateAccountV3 envelope: %v", err)
	}
	if v.Version != StateAccountVersion {
		t.Fatalf("version = %d", v.Version)
	}
}

func TestCorruptRootedAccountPoisonsStateAndBlocksCommit(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x12)
	if err := rawdb.WriteStateAccountLatest(sdb.accountKVIndex(), addr, []byte{0x80}); err != nil {
		t.Fatal(err)
	}

	if sdb.AccountExists(addr) {
		t.Fatal("corrupt rooted account was reported as existing")
	}
	if err := sdb.Error(); err == nil || !strings.Contains(err.Error(), "decode rooted account envelope") {
		t.Fatalf("state error = %v, want rooted account decode failure", err)
	}

	// Even a caller that mistakes the semantic nil for absence cannot publish an
	// empty replacement over the corrupt durable account.
	sdb.CreateAccountWithTime(addr, corepb.AccountType_Normal, 123)
	if _, err := sdb.Commit(); err == nil || !strings.Contains(err.Error(), "prior read failure") {
		t.Fatalf("commit error = %v, want fail-closed state error", err)
	}
}

func TestSinglePassCachedProtoDriftCheckAndPreparedEquivalence(t *testing.T) {
	// Part 1: Verify AppendPreparedStorageCoreV4 produces byte-identical output
	// to AppendStorageCoreV4 across varied account shapes, and verify
	// appendAccountLatestObjectPrepared returns freshEncoded=true ONLY when
	// freshly encoded from live obj.account (false on cached-proto fast path).
	accounts := []struct {
		name  string
		addr  tcommon.Address
		setup func(*types.Account)
	}{
		{
			name: "normal_rich",
			addr: testAddr(0x31),
			setup: func(a *types.Account) {
				a.SetBalance(123456789)
				a.SetAccountName("alice")
				a.SetCreateTime(1_700_000_000_000)
				a.SetNetUsage(42)
				a.Proto().AssetV2 = map[string]int64{"1000001": 999, "1000002": 1}
			},
		},
		{
			name: "contract_with_codehash",
			addr: testAddr(0x32),
			setup: func(a *types.Account) {
				a.Proto().Type = corepb.AccountType_Contract
				a.Proto().CodeHash = bytes.Repeat([]byte{0xab}, 32)
				a.SetBalance(55)
			},
		},
		{
			name: "empty_with_unknown_bytes",
			addr: testAddr(0x33),
			setup: func(a *types.Account) {
				a.Proto().ProtoReflect().SetUnknown([]byte{0x08, 0x01})
			},
		},
	}

	for _, tc := range accounts {
		t.Run(tc.name, func(t *testing.T) {
			acc := types.NewAccount(tc.addr, corepb.AccountType_Normal)
			tc.setup(acc)

			prepared, err := acc.PrepareStorageCoreV4(tc.addr)
			if err != nil {
				t.Fatalf("PrepareStorageCoreV4: %v", err)
			}
			gotPrepared, err := acc.AppendPreparedStorageCoreV4(nil, prepared)
			if err != nil {
				t.Fatalf("AppendPreparedStorageCoreV4: %v", err)
			}
			gotDirect, err := acc.AppendStorageCoreV4(nil, tc.addr)
			if err != nil {
				t.Fatalf("AppendStorageCoreV4: %v", err)
			}
			if !bytes.Equal(gotPrepared, gotDirect) {
				t.Fatalf("AppendPreparedStorageCoreV4 != AppendStorageCoreV4:\nprepared=%x\ndirect  =%x", gotPrepared, gotDirect)
			}

			obj := &stateObject{address: tc.addr, account: acc, accountKVRoot: EmptyKVRoot}
			encSize, protoSize, prep, hasPrep, exists, err := accountLatestObjectEncodedSize(obj, true)
			if err != nil || !exists {
				t.Fatalf("size (uncached): exists=%v err=%v", exists, err)
			}
			outFresh, exists, freshEncoded, err := appendAccountLatestObjectPrepared(make([]byte, 0, encSize), obj, true, protoSize, prep, hasPrep)
			if err != nil || !exists || !freshEncoded {
				t.Fatalf("append (uncached): exists=%v freshEncoded=%v err=%v", exists, freshEncoded, err)
			}
			// Now obj.accountProto is cached: second call MUST take the cached
			// fast path and report freshEncoded=false while emitting identical bytes.
			encSize2, protoSize2, prep2, hasPrep2, exists2, err := accountLatestObjectEncodedSize(obj, true)
			if err != nil || !exists2 {
				t.Fatalf("size (cached): exists=%v err=%v", exists2, err)
			}
			outCached, exists2, freshEncoded2, err := appendAccountLatestObjectPrepared(make([]byte, 0, encSize2), obj, true, protoSize2, prep2, hasPrep2)
			if err != nil || !exists2 || freshEncoded2 {
				t.Fatalf("append (cached): exists=%v freshEncoded=%v err=%v", exists2, freshEncoded2, err)
			}
			if !bytes.Equal(outFresh, outCached) {
				t.Fatalf("fresh vs cached envelope mismatch:\nfresh =%x\ncached=%x", outFresh, outCached)
			}
		})
	}

	// Part 2: Verify cached-proto path (freshEncoded=false) STILL executes the
	// live-vs-cached AppendStorageCoreV4 drift check under single-pass capture.
	disk := ethrawdb.NewMemoryDatabase()
	defer disk.Close()
	db := NewDatabase(disk)
	sdb, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	addr := testAddr(0x34)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	sdb.AddBalance(addr, 1000)
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	sdb, err = New(root, db)
	if err != nil {
		t.Fatal(err)
	}
	txRange := &rawdb.StateTxRange{
		BlockNum:   2,
		BlockHash:  tcommon.HexToHash("0x02"),
		BeginTxNum: 10,
		EndTxNum:   12,
	}
	cfg := DefaultStateDomainChangePublicationConfig()
	cfg.SinglePassCommit = true
	stage, err := sdb.BeginDomainChangeStageWithConfig(disk, txRange, cfg)
	if err != nil {
		t.Fatalf("BeginDomainChangeStageWithConfig: %v", err)
	}
	m0 := stage.JournalMark()
	sdb.AddBalance(addr, 500)
	if err := stage.FlushOrdinal(m0, 0); err != nil {
		t.Fatalf("FlushOrdinal: %v", err)
	}
	if err := stage.FlushFinal(); err != nil {
		t.Fatalf("FlushFinal: %v", err)
	}

	// Simulate a cached V4 accountProto matching the finalized single-pass hash,
	// then mutate live obj.account WITHOUT invalidating obj.accountProto. Commit
	// takes the cached fast path (freshEncoded=false) and MUST still run the
	// live-vs-cached AppendStorageCoreV4 drift check and reject the commit.
	obj := sdb.getStateObject(addr)
	if obj == nil {
		t.Fatal("expected state object for addr")
	}
	cachedCore, err := obj.account.MarshalStorageCoreV4(addr)
	if err != nil {
		t.Fatalf("MarshalStorageCoreV4: %v", err)
	}
	obj.accountProto = cachedCore
	obj.account.SetBalance(obj.account.Balance() + 1)

	_, err = sdb.Commit()
	if err == nil || !strings.Contains(err.Error(), "live account diverged from cached encoding") {
		t.Fatalf("Commit with stale cached proto under single-pass err = %v, want live-vs-cached divergence error", err)
	}
}
