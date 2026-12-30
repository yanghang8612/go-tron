package state

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"unsafe"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	statedomains "github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

var (
	benchmarkDomainCommitmentTouchCount int
	benchmarkDomainCommitmentUpdates    []rawdb.StateCommitmentUpdate
)

func BenchmarkDomainCommitmentRecordTouches(b *testing.B) {
	const count = 1024
	owner := testAddr(0x7e)
	keys := make([][]byte, count)
	for i := range keys {
		keys[i] = make([]byte, 32)
		binary.BigEndian.PutUint64(keys[i][24:], uint64(i))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		commitment := NewDomainCommitmentState(&StateDB{})
		for _, key := range keys {
			commitment.recordKVLatestTouch(owner, 7, kvdomains.ContractStorage, key)
		}
		benchmarkDomainCommitmentTouchCount = len(commitment.touches)
	}
}

func BenchmarkDomainCommitmentRecordTouchesReserved(b *testing.B) {
	const count = 1024
	owner := testAddr(0x7e)
	keys := make([][]byte, count)
	for i := range keys {
		keys[i] = make([]byte, 32)
		binary.BigEndian.PutUint64(keys[i][24:], uint64(i))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		commitment := NewDomainCommitmentState(&StateDB{})
		commitment.reserveTouches(count)
		for _, key := range keys {
			commitment.recordKVLatestTouch(owner, 7, kvdomains.ContractStorage, key)
		}
		benchmarkDomainCommitmentTouchCount = len(commitment.touches)
	}
}

func BenchmarkDomainCommitmentRecordRepeatedTouch(b *testing.B) {
	owner := testAddr(0x7e)
	key := make([]byte, 32)
	commitment := NewDomainCommitmentState(&StateDB{})
	commitment.recordKVLatestTouch(owner, 7, kvdomains.ContractStorage, key)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		commitment.recordKVLatestTouch(owner, 7, kvdomains.ContractStorage, key)
	}
}

func BenchmarkDomainCommitmentRecordEncodedTouches(b *testing.B) {
	const count = 1024
	owner := testAddr(0x7e)
	keys := make([][]byte, count)
	values := make([][]byte, count)
	for i := range keys {
		keys[i] = make([]byte, 32)
		binary.BigEndian.PutUint64(keys[i][24:], uint64(i))
		values[i] = rawdb.EncodeStateKVLatestValue([]byte{byte(i)})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		commitment := NewDomainCommitmentState(&StateDB{})
		commitment.reserveTouches(count)
		for i := range keys {
			commitment.recordKVLatestEncodedValue(owner, 7, kvdomains.ContractStorage, keys[i], values[i])
		}
		benchmarkDomainCommitmentTouchCount = len(commitment.touches)
	}
}

func BenchmarkDomainCommitmentRecordEncodedTouchesReused(b *testing.B) {
	const count = 1024
	owner := testAddr(0x7e)
	keys := make([][]byte, count)
	values := make([][]byte, count)
	for i := range keys {
		keys[i] = make([]byte, 32)
		binary.BigEndian.PutUint64(keys[i][24:], uint64(i))
		values[i] = rawdb.EncodeStateKVLatestValue([]byte{byte(i)})
	}
	commitment := NewDomainCommitmentState(&StateDB{})
	commitment.reserveTouches(count)
	commitment.finishCommit()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		commitment.resetForCommit(commitment.state, nil)
		commitment.reserveTouches(count)
		for i := range keys {
			commitment.recordKVLatestEncodedValue(owner, 7, kvdomains.ContractStorage, keys[i], values[i])
		}
		benchmarkDomainCommitmentTouchCount = len(commitment.touches)
		commitment.finishCommit()
	}
}

func BenchmarkDomainCommitmentLatestUpdatesFromCapturedTouches(b *testing.B) {
	const count = 1024
	owner := testAddr(0x7e)
	commitment := NewDomainCommitmentState(&StateDB{})
	for i := range count {
		key := make([]byte, 32)
		binary.BigEndian.PutUint64(key[24:], uint64(i))
		commitment.recordTouchWithValue(domainCommitmentTouch{
			flatDomain: rawdb.StateFlatDomainKVLatest,
			owner:      owner.AccountID(),
			generation: 7,
			domain:     kvdomains.ContractStorage,
			key:        string(key),
		}, domainCommitmentCapturedValue{
			loaded:       true,
			exists:       true,
			encodedValue: rawdb.EncodeStateKVLatestValue([]byte{byte(i)}),
		})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		updates, err := commitment.latestUpdatesFromTouches()
		if err != nil {
			b.Fatal(err)
		}
		benchmarkDomainCommitmentUpdates = updates
	}
}

func TestDomainCommitmentStateReusableContainers(t *testing.T) {
	state := &StateDB{}
	generation := func(tcommon.Address) (uint64, error) { return 7, nil }
	commitment := NewDomainCommitmentStateWithGenerationResolver(state, generation)
	commitment.reserveTouches(8)
	owner := testAddr(0x7e)
	key := []byte("slot")
	value := rawdb.EncodeStateKVLatestValue([]byte("value"))
	commitment.recordKVLatestEncodedValue(owner, 7, kvdomains.ContractStorage, key, value)
	if len(commitment.touches) != 1 || len(commitment.touchValues) != 1 {
		t.Fatalf("captured containers = %d/%d, want 1/1", len(commitment.touches), len(commitment.touchValues))
	}
	originalValueCap := cap(commitment.touchValues)

	// Growing after a touch is present must preserve its index and captured
	// value, even though production reserves before recording any touches.
	commitment.reserveTouches(16)
	index, ok := commitment.kvLatestTouchIndex(owner.AccountID(), 7, kvdomains.ContractStorage, key)
	if !ok || index != 0 {
		t.Fatalf("touch after reserve growth = index:%d ok:%v, want 0/true", index, ok)
	}
	if !bytes.Equal(commitment.touchValues[index].encodedValue, value) {
		t.Fatalf("touch after reserve growth value = %x, want %x", commitment.touchValues[index].encodedValue, value)
	}

	commitment.finishCommit()
	if len(commitment.touches) != 0 || len(commitment.touchValues) != 0 {
		t.Fatalf("finished containers = %d/%d, want 0/0", len(commitment.touches), len(commitment.touchValues))
	}
	if commitment.generation != nil || commitment.latestReader != nil {
		t.Fatal("finish retained per-block resolver or reader")
	}
	if cap(commitment.touchValues) < originalValueCap {
		t.Fatalf("finish dropped reusable value capacity: got %d, want >= %d", cap(commitment.touchValues), originalValueCap)
	}

	commitment.resetForCommit(state, generation)
	commitment.reserveTouches(8)
	commitment.recordKVLatestEncodedValue(owner, 7, kvdomains.ContractStorage, key, value)
	if len(commitment.touches) != 1 || len(commitment.touchValues) != 1 {
		t.Fatalf("reused containers = %d/%d, want 1/1", len(commitment.touches), len(commitment.touchValues))
	}

	// Do not retain a one-off giant block's containers for a much smaller tail.
	commitment.finishCommit()
	commitment.reserveTouches(8192)
	commitment.finishCommit()
	commitment.reserveTouches(16)
	if commitment.touchCapacityHint != 16 || cap(commitment.touchValues) != 16 {
		t.Fatalf("oversized containers retained: map hint=%d value cap=%d, want 16/16", commitment.touchCapacityHint, cap(commitment.touchValues))
	}

	commitment.release()
	if commitment.state != nil || commitment.touches != nil || commitment.touchValues != nil {
		t.Fatal("release retained scope-owned commitment storage")
	}
}

func TestDomainCommitmentTouchesPreserveRootedIdentityAndCallerKey(t *testing.T) {
	commitment := NewDomainCommitmentState(&StateDB{})
	owner := testAddr(0x7e)
	alias := owner
	alias[0] = 0xa0
	key := []byte("slot/original")
	original := append([]byte(nil), key...)

	commitment.recordKVLatestTouch(owner, 7, kvdomains.ContractStorage, key)
	key[0] = 'X'
	commitment.recordKVLatestTouch(alias, 7, kvdomains.ContractStorage, original)
	if len(commitment.touches) != 1 {
		t.Fatalf("AccountID alias duplicated original touch: got %d touches", len(commitment.touches))
	}
	commitment.recordKVLatestTouch(owner, 7, kvdomains.ContractStorage, key)
	if len(commitment.touches) != 2 {
		t.Fatalf("caller key mutation changed retained touch: got %d touches, want 2 distinct keys", len(commitment.touches))
	}

	commitment.recordAccountLatestTouch(owner)
	commitment.recordAccountLatestTouch(alias)
	commitment.recordKVGenerationTouch(owner)
	commitment.recordKVGenerationTouch(alias)
	if len(commitment.touches) != 4 {
		t.Fatalf("AccountID alias duplicated account/generation touches: got %d, want 4 total", len(commitment.touches))
	}
}

func TestDomainStateAdaptsAccountKV(t *testing.T) {
	sdb := newTestStateDB(t)
	owner := testAddr(0x77)
	dom := sdb.Domains()

	if err := dom.DomainPut(owner, kvdomains.ContractABI, []byte("abi"), []byte("data")); err != nil {
		t.Fatal(err)
	}
	got, ok, err := sdb.GetAccountKV(owner, kvdomains.ContractABI, []byte("abi"))
	if err != nil || !ok || string(got) != "data" {
		t.Fatalf("StateDB account KV = %q ok=%v err=%v", got, ok, err)
	}

	if err := dom.DomainDel(owner, kvdomains.ContractABI, []byte("abi")); err != nil {
		t.Fatal(err)
	}
	if _, ok, err = dom.GetLatest(owner, kvdomains.ContractABI, []byte("abi")); err != nil || ok {
		t.Fatalf("domain delete still visible: ok=%v err=%v", ok, err)
	}
}

func TestDomainOverlayFlushesToStateDBAdapter(t *testing.T) {
	sdb := newTestStateDB(t)
	owner := testAddr(0x78)
	if err := sdb.SetAccountKV(owner, kvdomains.SystemDelegation, []byte("parent"), []byte("p")); err != nil {
		t.Fatal(err)
	}
	overlay := statedomains.NewOverlay(sdb.Domains())

	got, ok, err := overlay.GetLatest(owner, kvdomains.SystemDelegation, []byte("parent"))
	if err != nil || !ok || string(got) != "p" {
		t.Fatalf("overlay parent read-through = %q ok=%v err=%v", got, ok, err)
	}
	if err := overlay.DomainPut(owner, kvdomains.SystemDelegation, []byte("child"), []byte("c")); err != nil {
		t.Fatal(err)
	}
	if err := overlay.FlushTo(sdb.Domains()); err != nil {
		t.Fatal(err)
	}

	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err = reopened.GetAccountKV(owner, kvdomains.SystemDelegation, []byte("child"))
	if err != nil || !ok || string(got) != "c" {
		t.Fatalf("flushed domain value = %q ok=%v err=%v", got, ok, err)
	}
}

func TestDomainStatePrefixDeleteUsesLatestIndex(t *testing.T) {
	sdb := newTestStateDB(t)
	owner := testAddr(0x79)
	dom := sdb.Domains()
	if err := dom.DomainPut(owner, kvdomains.SystemDelegation, []byte("prefix/1"), []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := dom.DomainPut(owner, kvdomains.SystemDelegation, []byte("prefix/2"), []byte("two")); err != nil {
		t.Fatal(err)
	}
	if err := dom.DomainPut(owner, kvdomains.SystemDelegation, []byte("other"), []byte("keep")); err != nil {
		t.Fatal(err)
	}
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.Domains().DomainDelPrefix(owner, kvdomains.SystemDelegation, []byte("prefix/")); err != nil {
		t.Fatal(err)
	}
	root, err = reopened.Commit()
	if err != nil {
		t.Fatal(err)
	}
	reopened, err = New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := reopened.Domains().GetLatest(owner, kvdomains.SystemDelegation, []byte("prefix/1")); err != nil || ok {
		t.Fatalf("prefix/1 visible after prefix delete: ok=%v err=%v", ok, err)
	}
	if got, ok, err := reopened.Domains().GetLatest(owner, kvdomains.SystemDelegation, []byte("other")); err != nil || !ok || string(got) != "keep" {
		t.Fatalf("other = %q ok=%v err=%v", got, ok, err)
	}
}

func TestStateDBTemporalDomainsReadHistoryCommitmentAndFlush(t *testing.T) {
	sdb := newTestStateDB(t)
	owner := testAddr(0x7a)
	domain := kvdomains.SystemReward
	key := []byte("temporal/reward")
	disk := sdb.db.DiskDB()

	if err := sdb.SetAccountKV(owner, domain, key, []byte("v1")); err != nil {
		t.Fatal(err)
	}
	begin1, end1, err := rawdb.NextStateTxRange(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	sdb.SetDomainChangeSetWriterRange(disk, 1, tcommon.Hash{0x01}, begin1, end1)
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit block 1: %v", err)
	}

	sdb, err = New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	if err := sdb.SetAccountKV(owner, domain, key, []byte("v2")); err != nil {
		t.Fatal(err)
	}
	begin2, end2, err := rawdb.NextStateTxRange(end1, 0)
	if err != nil {
		t.Fatal(err)
	}
	sdb.SetDomainChangeSetWriterRange(disk, 2, tcommon.Hash{0x02}, begin2, end2)
	root, err = sdb.Commit()
	if err != nil {
		t.Fatalf("commit block 2: %v", err)
	}

	head, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	tx := head.TemporalDomains(end2)
	got, ok, err := tx.GetLatest(owner, domain, key)
	if err != nil || !ok || string(got) != "v2" {
		t.Fatalf("latest = %q ok=%v err=%v", got, ok, err)
	}
	got, ok, err = tx.GetAsOf(owner, domain, key, end1)
	if err != nil || !ok || string(got) != "v1" {
		t.Fatalf("as-of block 1 = %q ok=%v err=%v", got, ok, err)
	}
	txNum, blockNum, err := tx.SeekCommitment(context.Background())
	if err != nil {
		t.Fatalf("seek commitment: %v", err)
	}
	if txNum != 0 || blockNum != 0 {
		t.Fatalf("unexpected checkpoint tx=%d block=%d", txNum, blockNum)
	}
	computedRoot, err := tx.ComputeCommitment(context.Background(), 2, end2)
	if err != nil {
		t.Fatalf("compute commitment: %v", err)
	}
	if computedRoot != root {
		t.Fatalf("computed root = %x, want committed root %x", computedRoot, root)
	}

	if err := tx.DomainPut(owner, domain, key, []byte("v3")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	root, err = head.Commit()
	if err != nil {
		t.Fatalf("commit flushed temporal write: %v", err)
	}
	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err = reopened.GetAccountKV(owner, domain, key)
	if err != nil || !ok || string(got) != "v3" {
		t.Fatalf("flushed temporal latest = %q ok=%v err=%v", got, ok, err)
	}
}

func TestStateDBMissingCommitmentRootFailsClosed(t *testing.T) {
	sdb := newTestStateDB(t)
	owner := testAddr(0x7b)
	key := []byte("missing/root")
	if err := sdb.SetAccountKV(owner, kvdomains.SystemReward, key, []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	disk := sdb.db.DiskDB()
	if err := rawdb.DeleteStateCommitmentDomain(disk, rawdb.LatestDomainCommitmentRootLogicalKey()); err != nil {
		t.Fatal(err)
	}
	if err := sdb.SetAccountKV(owner, kvdomains.SystemReward, key, []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err == nil {
		t.Fatal("missing root silently repaired")
	}
	got, ok, err := rawdb.ReadStateKVLatest(disk, owner, 0, kvdomains.SystemReward, key)
	if err != nil || !ok || string(got) != "v1" {
		t.Fatal("failed commit published source")
	}
}

func TestDomainCommitmentStateRecordsLogicalDomainTouches(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	sdb, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	owner := testAddr(0x7b)
	domain := kvdomains.SystemReward
	for key, value := range map[string]string{
		"prefix/1": "one",
		"prefix/2": "two",
		"keep":     "keep",
	} {
		if err := rawdb.WriteStateKVLatest(disk, owner, 0, domain, []byte(key), []byte(value)); err != nil {
			t.Fatalf("write latest %s: %v", key, err)
		}
	}
	initialRoot, err := statedomains.RebuildMuHashCommitment(disk)
	if err != nil {
		t.Fatalf("initial commitment: %v", err)
	}

	commitment := NewDomainCommitmentState(sdb)
	for _, key := range []string{"prefix/1", "prefix/2", "prefix/3"} {
		capturePhysicalFixture(t, commitment, disk, rawdb.StateKVLatestCommitmentKey(owner, 0, domain, []byte(key)))
	}
	flat := statedomains.NewFlatStore(disk, 0)
	tx := statedomains.NewSharedDomainTx(statedomains.SharedDomainTxConfig{
		Latest:     flat,
		Writer:     flat,
		Commitment: commitment,
	})
	if err := tx.DomainDelPrefix(owner, domain, []byte("prefix/")); err != nil {
		t.Fatal(err)
	}
	if err := tx.DomainPut(owner, domain, []byte("prefix/3"), []byte("three")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Flush(context.Background()); err != nil {
		t.Fatalf("flush temporal domain tx: %v", err)
	}
	updates, err := commitment.latestUpdatesFromTouches()
	if err != nil {
		t.Fatalf("commitment updates from touches: %v", err)
	}
	if len(updates) != 3 {
		t.Fatalf("touch-derived updates = %+v, want deletes for prefix/1,prefix/2 and put for prefix/3", updates)
	}
	updatedRoot, err := statedomains.ApplyMuHashCommitment(disk, updates, statedomains.CommitmentIdentity{})
	if err != nil {
		t.Fatalf("update commitment from touches: %v", err)
	}
	rebuiltRoot, err := statedomains.RebuildMuHashCommitment(disk)
	if err != nil {
		t.Fatalf("rebuild commitment: %v", err)
	}
	if updatedRoot != rebuiltRoot {
		t.Fatalf("touch-derived root = %x, rebuilt root = %x", updatedRoot, rebuiltRoot)
	}
	if updatedRoot == initialRoot {
		t.Fatalf("commitment root did not change after prefix delete/put: %x", updatedRoot)
	}
	if _, ok, err := rawdb.ReadStateKVLatest(disk, owner, 0, domain, []byte("prefix/1")); err != nil || ok {
		t.Fatalf("prefix/1 after flush ok=%v err=%v", ok, err)
	}
	if got, ok, err := rawdb.ReadStateKVLatest(disk, owner, 0, domain, []byte("prefix/3")); err != nil || !ok || string(got) != "three" {
		t.Fatalf("prefix/3 after flush = %q ok=%v err=%v", got, ok, err)
	}
}

func TestDomainCommitmentStateRecordsAccountAndGenerationTouches(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	sdb, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	owner := testAddr(0x7c)
	if err := rawdb.WriteStateAccountLatest(disk, owner, []byte("account-v1")); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVGeneration(disk, owner, 1); err != nil {
		t.Fatal(err)
	}
	initialRoot, err := statedomains.RebuildMuHashCommitment(disk)
	if err != nil {
		t.Fatalf("initial commitment: %v", err)
	}

	commitment := NewDomainCommitmentState(sdb)
	capturePhysicalFixture(t, commitment, disk, rawdb.StateAccountLatestCommitmentKey(owner))
	capturePhysicalFixture(t, commitment, disk, rawdb.StateKVGenerationCommitmentKey(owner))
	if err := rawdb.WriteStateAccountLatest(disk, owner, []byte("account-v2")); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.DeleteStateKVGeneration(disk, owner); err != nil {
		t.Fatal(err)
	}
	commitment.recordAccountLatestTouch(owner)
	commitment.recordKVGenerationTouch(owner)

	updates, err := commitment.latestUpdatesFromTouches()
	if err != nil {
		t.Fatalf("commitment updates from touches: %v", err)
	}
	if len(updates) != 2 {
		t.Fatalf("touch-derived updates = %+v, want account latest put and KV generation delete", updates)
	}
	updatedRoot, err := statedomains.ApplyMuHashCommitment(disk, updates, statedomains.CommitmentIdentity{})
	if err != nil {
		t.Fatalf("update commitment from touches: %v", err)
	}
	rebuiltRoot, err := statedomains.RebuildMuHashCommitment(disk)
	if err != nil {
		t.Fatalf("rebuild commitment: %v", err)
	}
	if updatedRoot != rebuiltRoot {
		t.Fatalf("touch-derived root = %x, rebuilt root = %x", updatedRoot, rebuiltRoot)
	}
	if updatedRoot == initialRoot {
		t.Fatalf("commitment root did not change after account/generation touch: %x", updatedRoot)
	}
}

func TestDomainCommitmentStateUsesStateLatestViewForTouches(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	sdb, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	owner := testAddr(0x7d)
	domain := kvdomains.SystemReward
	view := &commitmentLatestView{
		t:          t,
		owner:      owner,
		domain:     domain,
		account:    []byte("account-v2"),
		generation: 7,
		kv: map[string][]byte{
			"prefix/3": []byte("three"),
		},
		prefixKeys: []string{"prefix/1", "prefix/2"},
	}
	sdb.flatLatestReader = view
	sdb.setAccountKVLatestView(view, view)

	commitment := NewDomainCommitmentState(sdb)
	capturePhysicalFixture(t, commitment, disk, rawdb.StateAccountLatestCommitmentKey(owner))
	capturePhysicalFixture(t, commitment, disk, rawdb.StateKVGenerationCommitmentKey(owner))
	for _, key := range []string{"prefix/1", "prefix/2", "prefix/3"} {
		capturePhysicalFixture(t, commitment, disk, rawdb.StateKVLatestCommitmentKey(owner, 7, domain, []byte(key)))
	}
	commitment.recordAccountLatestTouch(owner)
	commitment.recordKVGenerationTouch(owner)
	if err := commitment.RecordCommitmentMutations(context.Background(), []statedomains.Mutation{
		{Kind: statedomains.MutationDelPrefix, Owner: owner, Domain: domain, Key: []byte("prefix/")},
		{Kind: statedomains.MutationPut, Owner: owner, Domain: domain, Key: []byte("prefix/3"), Value: []byte("three")},
	}); err != nil {
		t.Fatal(err)
	}

	updates, err := commitment.latestUpdatesFromTouches()
	if err != nil {
		t.Fatalf("commitment updates from typed latest view: %v", err)
	}
	if len(updates) != 5 {
		t.Fatalf("typed latest-view updates = %+v, want account, generation, two prefix deletes, one put", updates)
	}
	for i := 1; i < len(updates); i++ {
		if bytes.Compare(updates[i-1].Key, updates[i].Key) >= 0 {
			t.Fatalf("touch-derived updates not strictly sorted at %d: %x >= %x", i, updates[i-1].Key, updates[i].Key)
		}
	}
	byKey := stateCommitmentUpdatesByKey(updates)
	assertCommitmentPut(t, byKey, rawdb.StateAccountLatestCommitmentKey(owner), []byte("account-v2"))
	assertCommitmentPut(t, byKey, rawdb.StateKVGenerationCommitmentKey(owner), rawdb.EncodeStateKVGenerationValue(7))
	assertCommitmentDelete(t, byKey, rawdb.StateKVLatestCommitmentKey(owner, 7, domain, []byte("prefix/1")))
	assertCommitmentDelete(t, byKey, rawdb.StateKVLatestCommitmentKey(owner, 7, domain, []byte("prefix/2")))
	assertCommitmentPut(t, byKey, rawdb.StateKVLatestCommitmentKey(owner, 7, domain, []byte("prefix/3")), rawdb.EncodeStateKVLatestValue([]byte("three")))
	if len(view.prefixGenerations) != 1 || view.prefixGenerations[0] != 7 {
		t.Fatalf("prefix generations = %v, want [7]", view.prefixGenerations)
	}
	for _, generation := range view.kvGenerations {
		if generation != 7 {
			t.Fatalf("kv latest generation = %d, want 7 in %v", generation, view.kvGenerations)
		}
	}
}

func TestDomainCommitmentStateUsesCapturedFinalKVMutations(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	sdb, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	owner := testAddr(0x7e)
	domain := kvdomains.ContractStorage
	view := &commitmentLatestView{
		t:            t,
		owner:        owner,
		domain:       domain,
		generation:   9,
		failKVLatest: true,
	}
	sdb.flatLatestReader = view
	sdb.setAccountKVLatestView(view, view)

	finalValue := []byte("final")
	commitment := NewDomainCommitmentState(sdb)
	for _, key := range []string{"prefix/final", "prefix/gone", "empty"} {
		capturePhysicalFixture(t, commitment, disk, rawdb.StateKVLatestCommitmentKey(owner, 9, domain, []byte(key)))
	}
	if err := commitment.RecordCommitmentMutations(context.Background(), []statedomains.Mutation{
		{Kind: statedomains.MutationPut, Owner: owner, Domain: domain, Key: []byte("prefix/final"), Value: []byte("first")},
		{Kind: statedomains.MutationPut, Owner: owner, Domain: domain, Key: []byte("prefix/gone"), Value: []byte("gone")},
		{Kind: statedomains.MutationDelPrefix, Owner: owner, Domain: domain, Key: []byte("prefix/")},
		{Kind: statedomains.MutationPut, Owner: owner, Domain: domain, Key: []byte("prefix/final"), Value: finalValue},
		{Kind: statedomains.MutationPut, Owner: owner, Domain: domain, Key: []byte("empty"), Value: nil},
	}); err != nil {
		t.Fatal(err)
	}
	// The recorder must own retained bytes because the temporal overlay releases
	// its mutation storage immediately after Flush.
	finalValue[0] = 'X'

	updates, err := commitment.latestUpdatesFromTouches()
	if err != nil {
		t.Fatalf("commitment updates from captured mutations: %v", err)
	}
	if len(updates) != 3 {
		t.Fatalf("captured updates = %+v, want final put, prefix delete, and empty put", updates)
	}
	byKey := stateCommitmentUpdatesByKey(updates)
	assertCommitmentPut(t, byKey, rawdb.StateKVLatestCommitmentKey(owner, 9, domain, []byte("prefix/final")), rawdb.EncodeStateKVLatestValue([]byte("final")))
	assertCommitmentDelete(t, byKey, rawdb.StateKVLatestCommitmentKey(owner, 9, domain, []byte("prefix/gone")))
	assertCommitmentPut(t, byKey, rawdb.StateKVLatestCommitmentKey(owner, 9, domain, []byte("empty")), rawdb.EncodeStateKVLatestValue(nil))
}

type commitmentLatestView struct {
	t                 *testing.T
	owner             tcommon.Address
	domain            kvdomains.KVDomain
	account           []byte
	generation        uint64
	kv                map[string][]byte
	prefixKeys        []string
	kvGenerations     []uint64
	prefixGenerations []uint64
	failKVLatest      bool
}

type borrowingCommitmentLatestView struct {
	*commitmentLatestView
	borrowed      []byte
	ordinaryReads int
	borrowedReads int
}

func (v *borrowingCommitmentLatestView) AccountLatest(owner tcommon.Address) ([]byte, bool, error) {
	v.checkOwner(owner)
	v.ordinaryReads++
	return append([]byte(nil), v.account...), true, nil
}

func (v *borrowingCommitmentLatestView) accountLatestForCommitment(owner tcommon.Address) ([]byte, bool, error) {
	v.checkOwner(owner)
	v.borrowedReads++
	return v.borrowed, true, nil
}

func TestDomainCommitmentPrefersImmutableAccountBorrow(t *testing.T) {
	owner := testAddr(0x7e)
	borrowed := []byte("borrowed-account-envelope")
	reader := &borrowingCommitmentLatestView{
		commitmentLatestView: &commitmentLatestView{t: t, owner: owner, account: []byte("ordinary-copy")},
		borrowed:             borrowed,
	}
	commitment := NewDomainCommitmentState(&StateDB{})
	commitment.latestReader = reader
	// This ownership-only fixture starts from a known empty parent.
	if err := commitment.recordPhysicalBefore(rawdb.StateAccountLatestCommitmentKey(owner), nil, false); err != nil {
		t.Fatal(err)
	}
	commitment.recordAccountLatestTouch(owner)

	updates, err := commitment.latestUpdatesFromTouches()
	if err != nil {
		t.Fatalf("latestUpdatesFromTouches: %v", err)
	}
	if reader.borrowedReads != 1 || reader.ordinaryReads != 0 {
		t.Fatalf("account reads: borrowed=%d ordinary=%d, want 1/0", reader.borrowedReads, reader.ordinaryReads)
	}
	if len(updates) != 1 || len(updates[0].Value) == 0 || &updates[0].Value[0] != &borrowed[0] {
		t.Fatal("commitment update did not retain the borrowed immutable account value")
	}
}

func TestDomainCommitmentRetainsTransferredEncodedKVValue(t *testing.T) {
	owner := testAddr(0x7f)
	key := []byte("encoded-key")
	encoded := rawdb.EncodeStateKVLatestValue([]byte("encoded-kv-value"))
	commitment := NewDomainCommitmentStateWithGenerationResolver(&StateDB{}, func(tcommon.Address) (uint64, error) {
		return 11, nil
	})
	if err := commitment.recordPhysicalBefore(rawdb.StateKVLatestCommitmentKey(owner, 11, kvdomains.SystemReward, key), nil, false); err != nil {
		t.Fatal(err)
	}
	if err := commitment.RecordCommitmentMutations(context.Background(), []statedomains.Mutation{{
		Kind:         statedomains.MutationPut,
		Owner:        owner,
		Domain:       kvdomains.SystemReward,
		Key:          key,
		Value:        []byte("encoded-kv-value"),
		EncodedValue: encoded,
	}}); err != nil {
		t.Fatal(err)
	}
	updates, err := commitment.latestUpdatesFromTouches()
	if err != nil {
		t.Fatal(err)
	}
	if len(updates) != 1 || len(updates[0].Value) == 0 || &updates[0].Value[0] != &encoded[0] {
		t.Fatal("commitment update copied transferred encoded KV value")
	}
	for touch := range commitment.touches {
		if unsafe.StringData(touch.key) != unsafe.SliceData(key) {
			t.Fatal("commitment touch copied transferred logical key")
		}
	}
}

func (v *commitmentLatestView) AccountLatest(owner tcommon.Address) ([]byte, bool, error) {
	v.checkOwner(owner)
	return append([]byte(nil), v.account...), true, nil
}

func (v *commitmentLatestView) KVGeneration(owner tcommon.Address) (uint64, bool, error) {
	v.checkOwner(owner)
	return v.generation, true, nil
}

func (v *commitmentLatestView) KVLatest(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	v.checkOwner(owner)
	v.checkDomain(domain)
	if v.failKVLatest {
		v.t.Fatalf("unexpected KVLatest read for captured mutation %q", key)
	}
	v.kvGenerations = append(v.kvGenerations, generation)
	value, ok := v.kv[string(key)]
	if !ok {
		return nil, false, nil
	}
	return append([]byte(nil), value...), true, nil
}

func (v *commitmentLatestView) KVLatestPrefix(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, fn func(key, value []byte) (bool, error)) error {
	v.checkOwner(owner)
	v.checkDomain(domain)
	v.prefixGenerations = append(v.prefixGenerations, generation)
	for _, key := range v.prefixKeys {
		if len(prefix) > len(key) || string(prefix) != key[:len(prefix)] {
			continue
		}
		cont, err := fn([]byte(key), []byte("old"))
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

func (v *commitmentLatestView) GetLatest(owner tcommon.Address, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	v.t.Helper()
	v.t.Fatalf("unexpected generation-less GetLatest for %s %#04x %q", owner.Hex(), uint16(domain), key)
	return nil, false, nil
}

func (v *commitmentLatestView) DomainIterate(owner tcommon.Address, domain kvdomains.KVDomain, prefix []byte, fn statedomains.IterateFunc) error {
	v.t.Helper()
	v.t.Fatalf("unexpected generation-less DomainIterate for %s %#04x %q", owner.Hex(), uint16(domain), prefix)
	return nil
}

func (v *commitmentLatestView) checkOwner(owner tcommon.Address) {
	v.t.Helper()
	if owner != v.owner {
		v.t.Fatalf("owner = %s, want %s", owner.Hex(), v.owner.Hex())
	}
}

func (v *commitmentLatestView) checkDomain(domain kvdomains.KVDomain) {
	v.t.Helper()
	if domain != v.domain {
		v.t.Fatalf("domain = %#04x, want %#04x", uint16(domain), uint16(v.domain))
	}
}

func TestCommitmentUpdateBatchReleaseClearsReferences(t *testing.T) {
	batch := borrowCommitmentUpdateBatch(2, 64)
	batch.keyArena = batch.keyArena[:64]
	batch.updates[0] = rawdb.NewStateCommitmentPutOwned(batch.keyArena[:32:32], []byte("value"))
	batch.updates[1] = rawdb.NewStateCommitmentDeleteOwned(batch.keyArena[32:64:64])
	batch.release()

	reused := borrowCommitmentUpdateBatch(2, 64)
	defer reused.release()
	for i, update := range reused.updates {
		if update.Key != nil || update.Value != nil {
			t.Fatalf("reused update %d retained key/value references", i)
		}
	}
}

var (
	benchmarkCommitmentUpdateBatchBytes   int
	benchmarkCommitmentUpdateBatchUpdates []rawdb.StateCommitmentUpdate
	benchmarkCommitmentUpdateBatchKeys    []byte
)

func BenchmarkCommitmentUpdateBatchLifecycle(b *testing.B) {
	const (
		updateCount = 256
		keySize     = 64
	)
	value := []byte("stable-value")
	b.Run("heap", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			updates := make([]rawdb.StateCommitmentUpdate, updateCount)
			keys := make([]byte, updateCount*keySize)
			for i := range updates {
				start := i * keySize
				updates[i] = rawdb.NewStateCommitmentPutOwned(keys[start:start+keySize:start+keySize], value)
			}
			benchmarkCommitmentUpdateBatchUpdates = updates
			benchmarkCommitmentUpdateBatchKeys = keys
			benchmarkCommitmentUpdateBatchBytes = len(updates) + len(keys)
		}
	})
	b.Run("pooled", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			batch := borrowCommitmentUpdateBatch(updateCount, updateCount*keySize)
			batch.keyArena = batch.keyArena[:updateCount*keySize]
			for i := range batch.updates {
				start := i * keySize
				batch.updates[i] = rawdb.NewStateCommitmentPutOwned(batch.keyArena[start:start+keySize:start+keySize], value)
			}
			benchmarkCommitmentUpdateBatchBytes = len(batch.updates) + len(batch.keyArena)
			batch.release()
		}
	})
}

func stateCommitmentUpdatesByKey(updates []rawdb.StateCommitmentUpdate) map[string]rawdb.StateCommitmentUpdate {
	out := make(map[string]rawdb.StateCommitmentUpdate, len(updates))
	for _, update := range updates {
		out[string(update.Key)] = update
	}
	return out
}

func assertCommitmentPut(t *testing.T, updates map[string]rawdb.StateCommitmentUpdate, key, value []byte) {
	t.Helper()
	update, ok := updates[string(key)]
	if !ok {
		t.Fatalf("missing commitment put key %x", key)
	}
	if update.Delete || string(update.Value) != string(value) {
		t.Fatalf("commitment update %x = %+v, want put %x", key, update, value)
	}
}

func assertCommitmentDelete(t *testing.T, updates map[string]rawdb.StateCommitmentUpdate, key []byte) {
	t.Helper()
	update, ok := updates[string(key)]
	if !ok {
		t.Fatalf("missing commitment delete key %x", key)
	}
	if !update.Delete {
		t.Fatalf("commitment update %x = %+v, want delete", key, update)
	}
}

func capturePhysicalFixture(t *testing.T, d *DomainCommitmentState, db interface {
	Get([]byte) ([]byte, error)
	Has([]byte) (bool, error)
}, key []byte) {
	t.Helper()
	before, present, err := rawdb.ReadStateCommitmentSource(db, key)
	if err != nil {
		t.Fatal(err)
	}
	if err = d.recordPhysicalBefore(key, before, present); err != nil {
		t.Fatal(err)
	}
}

func TestDomainCommitmentUnsortedBatchMatchesSortedMuHashAndDelPrefixPreservesBefore(t *testing.T) {
	run := func(sorted bool) (tcommon.Hash, tcommon.Hash) {
		disk := ethrawdb.NewMemoryDatabase()
		defer disk.Close()
		db := NewDatabase(disk)
		sdb, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		owner := testAddr(0x88)
		domain := kvdomains.SystemReward
		if err := rawdb.WriteStateAccountLatest(disk, owner, []byte("acc-before")); err != nil {
			t.Fatal(err)
		}
		for k, v := range map[string]string{"prefix/1": "one", "prefix/2": "two"} {
			if err := rawdb.WriteStateKVLatest(disk, owner, 0, domain, []byte(k), []byte(v)); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := statedomains.RebuildMuHashCommitment(disk); err != nil {
			t.Fatal(err)
		}
		commitment := NewDomainCommitmentState(sdb)
		commitment.recordAccountLatestBefore(owner, []byte("acc-before"), true, false)
		commitment.recordKVLatestBefore(owner, 0, domain, []byte("prefix/1"), rawdb.EncodeStateKVLatestValue([]byte("one")), true, false, false)
		commitment.recordKVLatestBefore(owner, 0, domain, []byte("prefix/2"), rawdb.EncodeStateKVLatestValue([]byte("two")), true, false, false)
		commitment.recordKVLatestBefore(owner, 0, domain, []byte("prefix/3"), nil, false, false, false)
		// Mark prefix/1 and prefix/2 as touched+loaded BEFORE MutationDelPrefix so the prefix loop hits existing entries.
		commitment.recordKVLatestValue(owner, 0, domain, []byte("prefix/1"), []byte("tmp"), true, false)
		commitment.recordKVLatestValue(owner, 0, domain, []byte("prefix/2"), []byte("tmp2"), true, false)

		if err := rawdb.WriteStateAccountLatest(disk, owner, []byte("acc-after")); err != nil {
			t.Fatal(err)
		}
		flat := statedomains.NewFlatStore(disk, 0)
		tx := statedomains.NewSharedDomainTx(statedomains.SharedDomainTxConfig{
			Latest:     flat,
			Writer:     flat,
			Commitment: commitment,
		})
		if err := tx.DomainDelPrefix(owner, domain, []byte("prefix/")); err != nil {
			t.Fatal(err)
		}
		if err := tx.DomainPut(owner, domain, []byte("prefix/3"), []byte("three")); err != nil {
			t.Fatal(err)
		}
		if err := tx.Flush(context.Background()); err != nil {
			t.Fatal(err)
		}

		batch, err := commitment.latestUpdateBatchFromTouchesSorted(sorted)
		if err != nil {
			t.Fatal(err)
		}
		defer batch.release()
		root, err := statedomains.ApplyMuHashCommitment(disk, batch.updates, statedomains.CommitmentIdentity{})
		if err != nil {
			t.Fatal(err)
		}
		rebuilt, err := statedomains.RebuildMuHashCommitment(disk)
		if err != nil {
			t.Fatal(err)
		}
		return root, rebuilt
	}

	sortedRoot, sortedRebuilt := run(true)
	unsortedRoot, unsortedRebuilt := run(false)
	if sortedRoot != sortedRebuilt || unsortedRoot != unsortedRebuilt || sortedRoot != unsortedRoot {
		t.Fatalf("root mismatch: sorted=%x (rebuilt=%x) unsorted=%x (rebuilt=%x)", sortedRoot, sortedRebuilt, unsortedRoot, unsortedRebuilt)
	}
}

func BenchmarkStructuredCommitmentBeforeAndBatch(b *testing.B) {
	const count = 256
	owner := testAddr(0x7e)
	keys := make([][]byte, count)
	values := make([][]byte, count)
	for i := range keys {
		keys[i] = make([]byte, 32)
		binary.BigEndian.PutUint64(keys[i][24:], uint64(i))
		values[i] = rawdb.EncodeStateKVLatestValue([]byte{byte(i), 1, 2, 3})
	}
	commitment := NewDomainCommitmentState(&StateDB{})
	commitment.reserveTouches(count)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		commitment.resetForCommit(&StateDB{}, nil)
		for i := range keys {
			commitment.recordKVLatestBefore(owner, 7, kvdomains.ContractStorage, keys[i], values[i], true, true, true)
			commitment.recordKVLatestEncodedValue(owner, 7, kvdomains.ContractStorage, keys[i], values[i])
		}
		batch, err := commitment.latestUpdateBatchFromTouchesSorted(false)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkDomainCommitmentTouchCount = len(batch.updates)
		batch.release()
		commitment.finishCommit()
	}
}

func BenchmarkAppendJournalDomainChanges(b *testing.B) {
	disk := ethrawdb.NewMemoryDatabase()
	defer disk.Close()
	db := NewDatabase(disk)
	owners := make([]tcommon.Address, 64)
	for i := range owners {
		owners[i] = testAddr(byte(i + 1))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		sdb, err := New(tcommon.Hash{}, db)
		if err != nil {
			b.Fatal(err)
		}
		sdb.BeginDomainChangeJournalCapture(disk, 1, tcommon.Hash{1}, 1, 1)
		for i, owner := range owners {
			sdb.CreateAccount(owner, corepb.AccountType_Normal)
			sdb.AddBalance(owner, int64(1000+i))
			_ = sdb.SetAccountKV(owner, kvdomains.AccountAssetV2, []byte("1000001"), []byte{byte(i), 1, 2, 3, 4, 5, 6, 7})
		}
		changes, err := sdb.collectDomainChangesSince(0, 1)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkDomainCommitmentTouchCount = len(changes)
	}
}

// startTestFoldWorker queues captured commits in block order. Callers defer
// finish before producing any blocks and may also call it before reading roots.
func startTestFoldWorker(t *testing.T, buf *blockbuffer.Buffer, roots []tcommon.Hash) (submit func(uint64, *CapturedCommit), finish func()) {
	t.Helper()
	type job struct {
		num    uint64
		commit *CapturedCommit
		layer  blockbuffer.InflightHandle
		view   blockbuffer.LayerView
	}
	jobs := make(chan job, 4)
	done := make(chan struct{})
	var workerErr error // Read only after done closes.
	go func() {
		defer close(done)
		for j := range jobs {
			root, err := j.commit.Fold(&j.view)
			if err == nil {
				err = buf.CommitInflight(j.layer)
			}
			if err != nil {
				workerErr = err
				return
			}
			roots[j.num-1] = root
		}
	}()
	finish = func() {
		t.Helper()
		if jobs == nil {
			return
		}
		close(jobs)
		<-done
		// After a failure there may be queued captures, a failed layer and
		// a foreground layer whose commit was never submitted.
		for j := range jobs {
			j.commit.Release()
		}
		jobs = nil
		for layer, ok := buf.NewestInflight(); ok; layer, ok = buf.NewestInflight() {
			buf.DiscardInflight(layer)
		}
		if workerErr != nil && !t.Failed() {
			t.Fatalf("async fold: %v", workerErr)
		}
	}
	submit = func(num uint64, commit *CapturedCommit) {
		t.Helper()
		layer, active := buf.NewestInflight()
		if !active || layer.Number() != num || commit == nil {
			commit.Release()
			t.Fatalf("block %d missing capture or inflight layer", num)
		}
		j := job{num: num, commit: commit, layer: layer}
		buf.ViewLayerInto(layer, &j.view)
		select {
		case jobs <- j:
		case <-done:
			commit.Release()
			t.Fatalf("async fold before submitting block %d: %v", num, workerErr)
		}
	}
	return submit, finish
}

func TestCommitmentBeforeArenaLifecycleAndOversizedRelease(t *testing.T) {
	// 1. Oversized updates/keyArena early return in commitmentUpdateBatch.release()
	//    MUST still recycle a bounded beforeArena back to commitmentBeforeArenaPool.
	smallArena := make([]byte, 32, 256)
	smallArenaPtr := &smallArena
	oversizedBatch := &commitmentUpdateBatch{
		updates:     make([]rawdb.StateCommitmentUpdate, 0, maxPooledCommitmentUpdates+1),
		keyArena:    make([]byte, 0, maxPooledCommitmentKeyArena+1),
		beforeArena: smallArenaPtr,
	}
	oversizedBatch.release()
	if oversizedBatch.beforeArena != nil {
		t.Fatal("oversized commitmentUpdateBatch.release() failed to clear/release beforeArena")
	}
	if len(*smallArenaPtr) != 0 {
		t.Fatalf("released beforeArena len = %d, want 0", len(*smallArenaPtr))
	}

	// Oversized beforeArena (> maxPooledCommitmentBeforeArena) must NOT be pooled.
	hugeArena := make([]byte, 16, maxPooledCommitmentBeforeArena+1)
	hugeArenaPtr := &hugeArena
	releaseCommitmentBeforeArena(hugeArenaPtr)
	if *hugeArenaPtr != nil {
		t.Fatal("oversized beforeArena was not dropped")
	}

	// 2. Standalone latestUpdatesFromTouches() remains non-pooled (beforeArena == nil).
	standaloneState := newTestStateDB(t)
	owner := testAddr(0x89)
	if err := rawdb.WriteStateAccountLatest(standaloneState.db.DiskDB(), owner, []byte("after-standalone")); err != nil {
		t.Fatal(err)
	}
	commitment := NewDomainCommitmentState(standaloneState)
	commitment.recordAccountLatestBefore(owner, []byte("before-standalone"), true, true)
	commitment.recordAccountLatestTouch(owner)
	batch, err := commitment.latestUpdateBatchFromTouchesSorted(true)
	if err != nil {
		t.Fatalf("latestUpdateBatchFromTouchesSorted: %v", err)
	}
	if batch.beforeArena != nil {
		t.Fatal("standalone latestUpdateBatchFromTouchesSorted unexpectedly attached pooled beforeArena")
	}
	batch.release()
	updates, err := commitment.latestUpdatesFromTouches()
	if err != nil || len(updates) != 1 || string(updates[0].Before) != "before-standalone" || string(updates[0].Value) != "after-standalone" {
		t.Fatalf("standalone latestUpdatesFromTouches = %+v err=%v", updates, err)
	}

	// 3. Error-path commit before ownership transfer to touchBatch must release
	//    pooled beforeArena and clear touchValues[].before without leaking.
	disk := ethrawdb.NewMemoryDatabase()
	defer disk.Close()
	db := NewDatabase(disk)
	sdb, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	addr := testAddr(0x8a)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	sdb.AddBalance(addr, 1000)
	if err := sdb.SetAccountKV(addr, kvdomains.ContractStorage, []byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	root1, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	sdb, err = New(root1, db)
	if err != nil {
		t.Fatal(err)
	}
	scope := sdb.NewCommitScope()
	defer scope.Close()
	sdb.AddBalance(addr, 500)
	if err := sdb.SetAccountKV(addr, kvdomains.ContractStorage, []byte("k1"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	injected := errors.New("injected flush latest error")
	_, _, err = sdb.CommitWithStatsOptionsInScope(scope, CommitOptions{
		FlushLatestDomain: func() error { return injected },
	})
	if !errors.Is(err, injected) {
		t.Fatalf("error-path commit err = %v, want %v", err, injected)
	}
	if scope.commitmentState != nil {
		if len(scope.commitmentState.touchValues) != 0 || len(scope.commitmentState.touchKeys) != 0 {
			t.Fatalf("error-path finishCommit left %d/%d touch entries", len(scope.commitmentState.touchKeys), len(scope.commitmentState.touchValues))
		}
		if cap(scope.commitmentState.touchValues) > 0 {
			if backing := scope.commitmentState.touchValues[:1][0]; backing.before != nil || backing.encodedValue != nil {
				t.Fatalf("error-path finishCommit left uncleared before/value slice: %+v", backing)
			}
		}
	}

	// 4. Concurrent depth-4 deferFold Fold() + Release() under -race must match
	//    a synchronous reference run's MuHash roots bit-for-bit.
	runBlocks := func(t *testing.T, async bool) []tcommon.Hash {
		t.Helper()
		mem := ethrawdb.NewMemoryDatabase()
		defer mem.Close()
		buf := blockbuffer.New(mem)
		if async {
			buf.SetMaxInflight(8)
		}
		stateDB := NewDatabase(mem)
		s, err := New(tcommon.Hash{}, stateDB)
		if err != nil {
			t.Fatal(err)
		}
		s.SetAccountKVIndexStore(buf)
		sc := s.NewCommitScope()
		defer sc.Close()

		const blocks = 16
		roots := make([]tcommon.Hash, blocks)
		addrs := [4]tcommon.Address{testAddr(0x91), testAddr(0x92), testAddr(0x93), testAddr(0x94)}
		var submit func(uint64, *CapturedCommit)
		if async {
			var finish func()
			submit, finish = startTestFoldWorker(t, buf, roots)
			defer finish()
		}

		for i := uint64(1); i <= blocks; i++ {
			blkHash := tcommon.Hash{31: byte(i)}
			parentHash := tcommon.Hash{31: byte(i - 1)}
			buf.BeginBlock(blkHash, i)
			a := addrs[i%uint64(len(addrs))]
			if !s.AccountExists(a) {
				s.CreateAccount(a, corepb.AccountType_Normal)
			}
			s.AddBalance(a, int64(100+i))
			key := []byte{0x01, byte(i % 6)}
			val := []byte{byte(i), byte(i * 3), 0x55}
			if i%5 == 0 {
				if err := s.DeleteAccountKV(a, kvdomains.ContractStorage, key); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := s.SetAccountKV(a, kvdomains.ContractStorage, key, val); err != nil {
					t.Fatal(err)
				}
			}
			if async {
				s.SetDeferFold(true)
			}
			opts := CommitOptions{
				BlockNumber:     i,
				BlockHash:       blkHash,
				ParentHash:      parentHash,
				CommitmentTxNum: i * 10,
			}
			root, _, err := s.CommitWithStatsOptionsInScope(sc, opts)
			if err != nil {
				t.Fatalf("block %d commit: %v", i, err)
			}
			if async {
				submit(i, s.TakeCapturedFold())
			} else {
				buf.CommitBlock()
				roots[i-1] = root
			}
		}
		return roots
	}

	syncRoots := runBlocks(t, false)
	asyncRoots := runBlocks(t, true)
	for i := range syncRoots {
		if syncRoots[i] != asyncRoots[i] {
			t.Fatalf("block %d root mismatch: sync=%x async=%x", i+1, syncRoots[i], asyncRoots[i])
		}
	}
}

func TestDomainCommitmentLinearTouchesAndDelPrefixArenaSize(t *testing.T) {
	sdb := newTestStateDB(t)
	owner := testAddr(0x8b)
	if err := rawdb.WriteStateAccountLatest(sdb.db.DiskDB(), owner, []byte("acc-new")); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVGeneration(sdb.db.DiskDB(), owner, 2); err != nil {
		t.Fatal(err)
	}
	commitment := NewDomainCommitmentState(sdb)

	// 1. Seed AccountLatest, KVGeneration, and KVLatest as before-only (touched=false).
	commitment.recordAccountLatestBefore(owner, []byte("acc-old"), true, false)
	commitment.recordKVGenerationBefore(owner, rawdb.EncodeStateKVGenerationValue(1), true, false)
	commitment.recordKVLatestBefore(owner, 1, kvdomains.SystemReward, []byte("p/1"), rawdb.EncodeStateKVLatestValue([]byte("v1")), true, false, false)
	commitment.recordKVLatestBefore(owner, 1, kvdomains.SystemReward, []byte("p/2"), rawdb.EncodeStateKVLatestValue([]byte("v2")), true, false, false)
	commitment.recordKVLatestBefore(owner, 1, kvdomains.SystemReward, []byte("other"), rawdb.EncodeStateKVLatestValue([]byte("vo")), true, false, false)

	if len(commitment.touchKeys) != len(commitment.touchValues) || len(commitment.touchKeys) != 5 {
		t.Fatalf("parallel slice len mismatch: keys=%d vals=%d, want 5/5", len(commitment.touchKeys), len(commitment.touchValues))
	}
	wantSeedArena := len(rawdb.StateAccountLatestCommitmentKey(owner)) + len(rawdb.StateKVGenerationCommitmentKey(owner))
	if commitment.touchedCount != 2 || commitment.touchedKeyArenaSize != wantSeedArena {
		t.Fatalf("after seed touchedCount/arenaSize = %d/%d, want 2/%d (AccountLatest+KVGen touched, 3 KVLatest before-only)",
			commitment.touchedCount, commitment.touchedKeyArenaSize, wantSeedArena)
	}

	// 2. Re-touch AccountLatest & KVGeneration (already touched -> must NOT double-count)
	//    and touch p/1 directly (false->true); leave p/2 and other before-only.
	commitment.recordAccountLatestTouch(owner)
	commitment.recordKVGenerationTouch(owner)
	commitment.recordKVLatestEncodedValue(owner, 1, kvdomains.SystemReward, []byte("p/1"), rawdb.EncodeStateKVLatestValue([]byte("v1-tmp")))
	// Re-touching p/1 must NOT double-count touchedCount or touchedKeyArenaSize.
	commitment.recordKVLatestEncodedValue(owner, 1, kvdomains.SystemReward, []byte("p/1"), rawdb.EncodeStateKVLatestValue([]byte("v1-tmp2")))

	wantCount := 3
	wantArena := len(rawdb.StateAccountLatestCommitmentKey(owner)) +
		len(rawdb.StateKVGenerationCommitmentKey(owner)) +
		len(rawdb.StateKVLatestCommitmentKey(owner, 1, kvdomains.SystemReward, []byte("p/1")))
	if commitment.touchedCount != wantCount || commitment.touchedKeyArenaSize != wantArena {
		t.Fatalf("after direct touches: count=%d arena=%d, want %d/%d", commitment.touchedCount, commitment.touchedKeyArenaSize, wantCount, wantArena)
	}

	// 3. MutationDelPrefix over "p/" touches p/2 (false->true) and updates p/1
	//    (already true -> must NOT increment count or arena size again!).
	commitment.generation = func(tcommon.Address) (uint64, error) { return 1, nil }
	if err := commitment.RecordCommitmentMutations(context.Background(), []statedomains.Mutation{{
		Kind:   statedomains.MutationDelPrefix,
		Owner:  owner,
		Domain: kvdomains.SystemReward,
		Key:    []byte("p/"),
	}}); err != nil {
		t.Fatalf("RecordCommitmentMutations(MutationDelPrefix): %v", err)
	}
	wantCount++
	wantArena += len(rawdb.StateKVLatestCommitmentKey(owner, 1, kvdomains.SystemReward, []byte("p/2")))
	if commitment.touchedCount != wantCount || commitment.touchedKeyArenaSize != wantArena {
		t.Fatalf("after DelPrefix: count=%d arena=%d, want %d/%d", commitment.touchedCount, commitment.touchedKeyArenaSize, wantCount, wantArena)
	}
	if len(commitment.touchKeys) != len(commitment.touchValues) {
		t.Fatalf("parallel slice desync after DelPrefix: keys=%d vals=%d", len(commitment.touchKeys), len(commitment.touchValues))
	}

	// 4. Both unsorted and sorted batch builders must produce exact keyArena length
	//    matching touchedKeyArenaSize and include p/2 deletion while excluding untouched "other".
	for _, sorted := range []bool{false, true} {
		batch, err := commitment.latestUpdateBatchFromTouchesSorted(sorted)
		if err != nil {
			t.Fatalf("latestUpdateBatchFromTouchesSorted(%v): %v", sorted, err)
		}
		if len(batch.updates) != wantCount {
			t.Fatalf("sorted=%v updates len = %d, want %d", sorted, len(batch.updates), wantCount)
		}
		if len(batch.keyArena) != wantArena {
			t.Fatalf("sorted=%v keyArena len = %d, want %d", sorted, len(batch.keyArena), wantArena)
		}
		byKey := stateCommitmentUpdatesByKey(batch.updates)
		assertCommitmentDelete(t, byKey, rawdb.StateKVLatestCommitmentKey(owner, 1, kvdomains.SystemReward, []byte("p/1")))
		assertCommitmentDelete(t, byKey, rawdb.StateKVLatestCommitmentKey(owner, 1, kvdomains.SystemReward, []byte("p/2")))
		if _, exists := byKey[string(rawdb.StateKVLatestCommitmentKey(owner, 1, kvdomains.SystemReward, []byte("other")))]; exists {
			t.Fatalf("sorted=%v unexpectedly included untouched key 'other'", sorted)
		}
		batch.release()
	}

	// 5. finishCommit must clear parallel touchKeys/touchValues and counters.
	commitment.finishCommit()
	if len(commitment.touchKeys) != 0 || len(commitment.touchValues) != 0 || commitment.touchedCount != 0 || commitment.touchedKeyArenaSize != 0 {
		t.Fatalf("finishCommit left state: keys=%d vals=%d count=%d arena=%d",
			len(commitment.touchKeys), len(commitment.touchValues), commitment.touchedCount, commitment.touchedKeyArenaSize)
	}
	if cap(commitment.touchKeys) > 0 && commitment.touchKeys[:1][0] != (domainCommitmentTouch{}) {
		t.Fatal("finishCommit left uncleared touchKeys backing entry")
	}
}

func BenchmarkDomainCommitmentLatestUpdateBatchFromTouches(b *testing.B) {
	const count = 1024
	owner := testAddr(0x7f)
	commitment := NewDomainCommitmentState(&StateDB{})
	commitment.reserveTouches(count)
	for i := range count {
		key := make([]byte, 32)
		binary.BigEndian.PutUint64(key[24:], uint64(i))
		value := rawdb.EncodeStateKVLatestValue([]byte{byte(i), 1, 2, 3})
		commitment.recordKVLatestBefore(owner, 7, kvdomains.ContractStorage, key, value, true, true, true)
		commitment.recordKVLatestEncodedValue(owner, 7, kvdomains.ContractStorage, key, value)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		batch, err := commitment.latestUpdateBatchFromTouchesSorted(false)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkDomainCommitmentTouchCount = len(batch.updates)
		batch.release()
	}
}

type countingFailingAccountLatestReader struct {
	accountReads int
}

func (r *countingFailingAccountLatestReader) AccountLatest(tcommon.Address) ([]byte, bool, error) {
	r.accountReads++
	return nil, false, errors.New("unexpected AccountLatest read when captured value is loaded")
}

func (r *countingFailingAccountLatestReader) accountLatestForCommitment(tcommon.Address) ([]byte, bool, error) {
	r.accountReads++
	return nil, false, errors.New("unexpected accountLatestForCommitment read when captured value is loaded")
}

func (r *countingFailingAccountLatestReader) KVGeneration(tcommon.Address) (uint64, bool, error) {
	return 0, false, nil
}

func (r *countingFailingAccountLatestReader) KVLatest(tcommon.Address, uint64, kvdomains.KVDomain, []byte) ([]byte, bool, error) {
	return nil, false, nil
}

func TestDomainCommitmentAccountLatestCapturedValueSkipsReaderLookup(t *testing.T) {
	ownerPut := testAddr(0x8c)
	ownerDel := testAddr(0x8d)
	reader := &countingFailingAccountLatestReader{}
	commitment := NewDomainCommitmentState(&StateDB{})
	commitment.latestReader = reader

	// Pre-populate before-images, then record captured AccountLatest post-images.
	commitment.recordAccountLatestBefore(ownerPut, []byte("acc-before"), true, true)
	commitment.recordAccountLatestValue(ownerPut, []byte("acc-after"), true)
	commitment.recordAccountLatestBefore(ownerDel, []byte("del-before"), true, true)
	commitment.recordAccountLatestValue(ownerDel, nil, false)

	batch, err := commitment.latestUpdateBatchFromTouchesSorted(true)
	if err != nil {
		t.Fatalf("latestUpdateBatchFromTouchesSorted: %v", err)
	}
	defer batch.release()
	if reader.accountReads != 0 {
		t.Fatalf("expected 0 reader lookups for captured AccountLatest values, got %d", reader.accountReads)
	}
	if len(batch.updates) != 2 {
		t.Fatalf("updates len = %d, want 2", len(batch.updates))
	}
	byKey := stateCommitmentUpdatesByKey(batch.updates)
	putUpd := byKey[string(rawdb.StateAccountLatestCommitmentKey(ownerPut))]
	if putUpd.Delete || string(putUpd.Value) != "acc-after" || !putUpd.BeforeKnown || !putUpd.BeforeExists || string(putUpd.Before) != "acc-before" {
		t.Fatalf("unexpected put update: %+v", putUpd)
	}
	delUpd := byKey[string(rawdb.StateAccountLatestCommitmentKey(ownerDel))]
	if !delUpd.Delete || !delUpd.BeforeKnown || !delUpd.BeforeExists || string(delUpd.Before) != "del-before" {
		t.Fatalf("unexpected delete update: %+v", delUpd)
	}

	// Bare recordAccountLatestTouch after recordAccountLatestValue must clear loaded
	// so a stale captured value is never served.
	commitment.recordAccountLatestTouch(ownerPut)
	if _, err := commitment.latestUpdateBatchFromTouchesSorted(true); err == nil {
		t.Fatal("expected bare touch to clear captured loaded flag and consult reader")
	}
	if reader.accountReads != 1 {
		t.Fatalf("reader.accountReads = %d, want 1", reader.accountReads)
	}
}

func TestTemporalDomainsRecreateAndRefold(t *testing.T) {
	for _, durable := range []bool{true, false} {
		s := newTestStateDB(t)
		a := testAddr(0x42)
		k := []byte("key")
		s.CreateAccount(a, 0)
		requireStorageOK(t, s.ResetAccountKV(a))
		_, err := s.Commit()
		requireStorageOK(t, err)
		s.DeleteAccount(a)
		if durable {
			root, err := s.Commit()
			requireStorageOK(t, err)
			s, err = New(root, s.db)
			requireStorageOK(t, err)
		}
		d := NewDomainCommitmentState(s)
		requireStorageOK(t, d.RecordCommitmentMutations(t.Context(), []statedomains.Mutation{{Kind: statedomains.MutationPut, Owner: a, Domain: kvdomains.SystemReward, Key: k, Value: []byte("v")}}))
		var generation, latest bool
		for _, touch := range d.touchKeys {
			if touch.flatDomain == rawdb.StateFlatDomainKVGeneration {
				generation = true
			}
			if touch.flatDomain == rawdb.StateFlatDomainKVLatest && touch.generation == 2 {
				latest = true
			}
		}
		if !generation || !latest {
			t.Fatalf("recreated touches %+v", d.touchKeys)
		}
		tx := s.TemporalDomains(0)
		for i := uint64(1); i <= 2; i++ {
			if i == 1 {
				err = tx.DomainPut(a, kvdomains.SystemReward, k, []byte("v"))
			} else {
				err = tx.DomainDel(a, kvdomains.SystemReward, k)
			}
			requireStorageOK(t, err)
			requireStorageOK(t, tx.Flush(t.Context()))
			_, err = tx.ComputeCommitment(t.Context(), i, i)
			requireStorageOK(t, err)
			verified, err := statedomains.VerifyMuHashCommitment(s.db.DiskDB())
			requireStorageOK(t, err)
			if !verified.Match {
				t.Fatalf("commitment diverged: %+v", verified)
			}
			g, ok, err := rawdb.ReadStateKVGeneration(s.db.DiskDB(), a)
			if err != nil || !ok || g != 2 {
				t.Fatal(g, ok, err)
			}
			_, ok, err = rawdb.ReadStateKVLatest(s.db.DiskDB(), a, 2, kvdomains.SystemReward, k)
			if err != nil || ok != (i == 1) {
				t.Fatal(i, ok, err)
			}
		}
	}
}

func TestDomainCommitmentConsumesBaseline(t *testing.T) {
	s := newTestStateDB(t)
	d := NewDomainCommitmentState(s)
	a := testAddr(0x43)
	k := []byte("key")
	for i, kind := range []statedomains.MutationKind{statedomains.MutationPut, statedomains.MutationDel} {
		requireStorageOK(t, d.RecordCommitmentMutations(t.Context(), []statedomains.Mutation{{Kind: kind, Owner: a, Domain: kvdomains.SystemReward, Key: k, Value: []byte("v")}}))
		_, err := d.ComputeCommitment(t.Context(), uint64(i+1), uint64(i+1))
		requireStorageOK(t, err)
		if d.touchedCount != 0 || len(d.touchKeys) != 0 {
			t.Fatal("retained old touches")
		}
		verified, err := statedomains.VerifyMuHashCommitment(s.db.DiskDB())
		requireStorageOK(t, err)
		if !verified.Match {
			t.Fatalf("commitment diverged: %+v", verified)
		}
	}
}
