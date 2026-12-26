package rawdb_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func TestStorageFilterGCInvisibilityAlignmentAndZeroFalseNegatives(t *testing.T) {
	if rawdb.StorageFilterHasGoPointers() {
		t.Fatal("SolidifiedStorageFilter or storageEnrollSlot contains Go pointers; must be 100% noscan GC-invisible")
	}

	const totalInserted = 20000
	filter := rawdb.NewSolidifiedStorageFilter(totalInserted, 16)
	if !filter.IsCacheLineAligned() {
		t.Fatal("filter words[0] is not 64-byte cache-line aligned")
	}

	owner := (common.Address{0x41, 0x22, 0x33, 0x44}).AccountID()

	// Insert half 32-byte V0 legacy keys and half 48-byte Proposal-102 keys across generations 0..3.
	for i := 0; i < totalInserted; i++ {
		gen := uint64(i & 3)
		if i%2 == 0 {
			var k32 [32]byte
			binary.LittleEndian.PutUint64(k32[0:8], uint64(i)*0x9e3779b97f4a7c15)
			binary.LittleEndian.PutUint64(k32[24:32], uint64(i+1))
			filter.Add(owner, gen, k32[:])
		} else {
			var k48 [48]byte
			binary.LittleEndian.PutUint64(k48[0:8], uint64(i)*0xbf58476d1ce4e5b9)
			binary.LittleEndian.PutUint64(k48[40:48], uint64(i+1))
			filter.Add(owner, gen, k48[:])
		}
	}

	// Prove 0.000% false negatives across every inserted V0 and Proposal-102 key.
	for i := 0; i < totalInserted; i++ {
		gen := uint64(i & 3)
		if i%2 == 0 {
			var k32 [32]byte
			binary.LittleEndian.PutUint64(k32[0:8], uint64(i)*0x9e3779b97f4a7c15)
			binary.LittleEndian.PutUint64(k32[24:32], uint64(i+1))
			if filter.DefinitelyAbsent(owner, gen, k32[:]) {
				t.Fatalf("FALSE NEGATIVE on inserted 32B V0 key %d (gen=%d)", i, gen)
			}
		} else {
			var k48 [48]byte
			binary.LittleEndian.PutUint64(k48[0:8], uint64(i)*0xbf58476d1ce4e5b9)
			binary.LittleEndian.PutUint64(k48[40:48], uint64(i+1))
			if filter.DefinitelyAbsent(owner, gen, k48[:]) {
				t.Fatalf("FALSE NEGATIVE on inserted 48B Proposal-102 key %d (gen=%d)", i, gen)
			}
		}
	}

	// Measure false-positive rate on 50,000 disjoint absent probes (at 16 bits/key, theoretical FPR ~0.06%).
	const negativeProbes = 50000
	falsePositives := 0
	for i := 0; i < negativeProbes; i++ {
		var absent [48]byte
		binary.LittleEndian.PutUint64(absent[0:8], 0xffffffff00000000|uint64(i))
		binary.LittleEndian.PutUint64(absent[40:48], uint64(i)*7919+999983)
		if !filter.DefinitelyAbsent(owner, 0, absent[:]) {
			falsePositives++
		}
	}
	fpr := float64(falsePositives) / float64(negativeProbes)
	if fpr > 0.01 {
		t.Fatalf("false-positive rate too high at 16 bits/key: %.4f%% (%d/%d)", fpr*100, falsePositives, negativeProbes)
	}
}

func TestStorageFilterSidecarSaveLoadAndCRC32C(t *testing.T) {
	dir := t.TempDir()
	sfltPath := filepath.Join(dir, "solidified.sflt")

	disk := rawdb.NewMemoryDatabase()
	tracker := rawdb.NewEmptySloadTracker(rawdb.NewSolidifiedStorageFilter(4096, 16), 0)
	wrapped := rawdb.WrapStoreWithStorageFilter(disk, tracker)

	addr := common.Address{0x41, 0x77, 0x88, 0x99}
	var k32 [32]byte
	k32[31] = 0x42
	var k48 [48]byte
	k48[0] = 0xaa
	k48[47] = 0x99
	if err := rawdb.WriteStateKVLatest(wrapped, addr, 2, kvdomains.ContractStorage, k32[:], bytes.Repeat([]byte{0x11}, 32)); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(wrapped, addr, 2, kvdomains.ContractStorage, k48[:], bytes.Repeat([]byte{0x22}, 32)); err != nil {
		t.Fatal(err)
	}
	if n, err := tracker.EnrollContract(wrapped, addr, 2); err != nil || n != 2 {
		t.Fatalf("EnrollContract = (%d, %v), want (2, nil)", n, err)
	}

	meta := rawdb.StorageFilterMeta{
		SolidifiedBlock: 89138854,
		SolidifiedHash:  common.Keccak256([]byte("solid-anchor")),
	}
	if err := tracker.SaveFile(sfltPath, meta); err != nil {
		t.Fatalf("SaveFile: %v", err)
	}

	loaded, gotMeta, err := rawdb.LoadEmptySloadTrackerFile(sfltPath, 0)
	if err != nil {
		t.Fatalf("LoadEmptySloadTrackerFile: %v", err)
	}
	loaded.SetImmutableSnapshotSafe(true)
	if gotMeta != meta {
		t.Fatalf("loaded meta = %+v, want %+v", gotMeta, meta)
	}
	if !loaded.IsEnrolled(addr.AccountID(), 2) {
		t.Fatal("loaded tracker lost enrolled contract")
	}
	if loaded.DefinitelyAbsentInSolidified(addr.AccountID(), 2, k32[:]) {
		t.Fatal("FALSE NEGATIVE after .sflt reload on k32")
	}
	if loaded.DefinitelyAbsentInSolidified(addr.AccountID(), 2, k48[:]) {
		t.Fatal("FALSE NEGATIVE after .sflt reload on k48")
	}
	if !loaded.DefinitelyAbsentInSolidified(addr.AccountID(), 2, bytes.Repeat([]byte{0xee}, 48)) {
		t.Fatal("expected DefinitelyAbsentInSolidified=true for untouched slot")
	}

	// Corrupt byte -> CRC32C must fail closed.
	raw, err := os.ReadFile(sfltPath)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-10] ^= 0x80
	badPath := filepath.Join(dir, "corrupt.sflt")
	if err := os.WriteFile(badPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := rawdb.LoadEmptySloadTrackerFile(badPath, 0); !errors.Is(err, rawdb.ErrCorruptStorageFilterSidecar) {
		t.Fatalf("corrupt .sflt err = %v, want ErrCorruptStorageFilterSidecar", err)
	}
}

type countingKVStorageReadsDB struct {
	ethdb.KeyValueStore
	storageGets atomic.Int64
}

func isContractStoragePhysicalKey(key []byte) bool {
	if !strings.HasPrefix(string(key), "kv3-") || len(key) <= 4+20+8+2 {
		return false
	}
	return binary.BigEndian.Uint16(key[32:34]) == uint16(kvdomains.ContractStorage)
}

func (c *countingKVStorageReadsDB) Get(key []byte) ([]byte, error) {
	if isContractStoragePhysicalKey(key) {
		c.storageGets.Add(1)
	}
	return c.KeyValueStore.Get(key)
}

func (c *countingKVStorageReadsDB) GetWithPresence(key []byte) ([]byte, bool, error) {
	if isContractStoragePhysicalKey(key) {
		c.storageGets.Add(1)
	}
	if r, ok := c.KeyValueStore.(interface {
		GetWithPresence([]byte) ([]byte, bool, error)
	}); ok {
		return r.GetWithPresence(key)
	}
	v, err := c.KeyValueStore.Get(key)
	return v, err == nil, err
}

func (c *countingKVStorageReadsDB) View(key []byte, fn func([]byte) error) error {
	if isContractStoragePhysicalKey(key) {
		c.storageGets.Add(1)
	}
	v, err := c.KeyValueStore.Get(key)
	if err != nil {
		return err
	}
	return fn(v)
}

// TestStorageFilterEndToEndZeroFalseNegatives_V0_Prop102_SSTORE_Generation_Reorg
// proves 0.000% false negatives across:
//  1. V0 32B legacy keys (pre-102 writes read under V0 AND under Proposal 102 99=0/102=1),
//  2. Proposal-102 48B optimized keys,
//  3. SSTORE(0 -> v -> 0 -> v2 -> 0) across intra-tx revert, unsolidified buffer, and solidified flushes,
//  4. DeleteAccount / SelfDestruct generation bump + recreate,
//  5. switchFork reorgs discarding orphan blockbuffer layers and switching branches.
func TestStorageFilterEndToEndZeroFalseNegatives_V0_Prop102_SSTORE_Generation_Reorg(t *testing.T) {
	pebbleDisk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pebbleDisk.Close() }()

	counted := &countingKVStorageReadsDB{KeyValueStore: pebbleDisk}
	tracker := rawdb.NewEmptySloadTracker(rawdb.NewSolidifiedStorageFilter(16384, 16), 0)
	wrapped := rawdb.WrapStoreWithStorageFilter(counted, tracker)
	buf := blockbuffer.New(wrapped)

	db := state.NewDatabaseWithConfig(rawdb.WrapKeyValueStore(wrapped), state.DatabaseConfig{})
	defer func() { _ = db.Close() }()

	contractAddr := common.Address{0x41, 0x55, 0x66, 0x77}
	v0Slot := common.Hash{0: 0x01, 31: 0x11}
	v0Val := common.Hash{31: 0xaa}
	p102Slot := common.Hash{0: 0x02, 31: 0x22}
	p102Val := common.Hash{31: 0xbb}
	toggleSlot := common.Hash{0: 0x03, 31: 0x33}
	toggleVal1 := common.Hash{31: 0xcc}
	toggleVal2 := common.Hash{31: 0xdd}

	newBufferedState := func(root common.Hash) *state.StateDB {
		s, err := state.New(root, db)
		if err != nil {
			t.Fatalf("state.New: %v", err)
		}
		s.SetAccountKVIndexStore(buf)
		return s
	}

	// Block 1: Create contract (Version 0) and write V0 32-byte legacy storage row.
	buf.BeginBlock(common.Hash{1}, 1)
	s1 := newBufferedState(common.Hash{})
	s1.CreateAccount(contractAddr, corepb.AccountType_Contract)
	s1.SetContract(contractAddr, &contractpb.SmartContract{
		ContractAddress: contractAddr.Bytes(),
		Version:         0,
	})
	v0Storage := &state.TVMStorage{Optimize: false}
	if err := v0Storage.Write(s1, contractAddr, v0Slot, v0Val); err != nil {
		t.Fatal(err)
	}
	s1.FinalizeTransaction()
	root1, _, err := s1.CommitWithStatsOptions(state.CommitOptions{BlockNumber: 1})
	if err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()
	if err := buf.FlushUpTo(1, wrapped); err != nil {
		t.Fatal(err)
	}

	// Block 2: Activate Proposal 102 (Optimize=true, ProtectLegacyReads=true),
	// write p102Slot (48B key) and toggleSlot (0 -> toggleVal1), and solidify.
	buf.BeginBlock(common.Hash{2}, 2)
	s2 := newBufferedState(root1)
	p102 := &state.TVMStorage{Optimize: true, ProtectLegacyReads: true}
	if got, exists, alias, err := p102.Read(s2, contractAddr, v0Slot); err != nil || alias || !exists || got != v0Val {
		t.Fatalf("pre-enroll V0 read under Prop102 = (%x, %t, %t, %v), want %x", got, exists, alias, err, v0Val)
	}
	if err := p102.Write(s2, contractAddr, p102Slot, p102Val); err != nil {
		t.Fatal(err)
	}
	if err := p102.Write(s2, contractAddr, toggleSlot, toggleVal1); err != nil {
		t.Fatal(err)
	}
	s2.FinalizeTransaction()
	root2, _, err := s2.CommitWithStatsOptions(state.CommitOptions{BlockNumber: 2})
	if err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()
	if err := buf.FlushUpTo(2, wrapped); err != nil {
		t.Fatal(err)
	}

	// Enroll contractAddr (generation 0) from solidified chaindata (1 V0 32B row + 2 Prop-102 48B rows = 3 rows).
	scanned, err := tracker.EnrollContract(wrapped, contractAddr, 0)
	if err != nil || scanned != 3 {
		t.Fatalf("EnrollContract(gen=0) = (%d, %v), want (3, nil)", scanned, err)
	}

	// Verify cold empty SLOADs under Proposal 102 hit the filter (0 Pebble KV reads!)
	// while both V0 32B and Prop-102 48B positive keys have 0% false negatives!
	counted.storageGets.Store(0)
	sVerify := newBufferedState(root2)
	p102Verify := &state.TVMStorage{Optimize: true, ProtectLegacyReads: true}
	for i := 0; i < 64; i++ {
		absentSlot := common.Hash{0: 0xfe, 15: byte(i), 31: byte(i ^ 0x5a)}
		got, exists, alias, err := p102Verify.Read(sVerify, contractAddr, absentSlot)
		if err != nil || alias || exists || got != (common.Hash{}) {
			t.Fatalf("empty SLOAD %d = (%x, %t, %t, %v), want empty", i, got, exists, alias, err)
		}
	}
	if pebbleGets := counted.storageGets.Load(); pebbleGets != 0 {
		t.Fatalf("64 negative Prop-102 SLOADs (128 physical probes) issued %d Pebble reads, want 0", pebbleGets)
	}
	// Legacy V0 direct reader path also skips Pebble on negative SLOADs.
	for i := 0; i < 32; i++ {
		absentSlot := common.Hash{0: 0xfd, 20: byte(i), 31: byte(i + 1)}
		_, val, _, _, _, exists, err := sVerify.ReadLegacyTVMStorageSlot(contractAddr, absentSlot)
		if err != nil || exists || val != (common.Hash{}) {
			t.Fatalf("legacy empty SLOAD %d = (%x, %t, %v)", i, val, exists, err)
		}
	}
	if pebbleGets := counted.storageGets.Load(); pebbleGets != 0 {
		t.Fatalf("32 negative legacy SLOADs issued %d Pebble reads, want 0", pebbleGets)
	}

	// Verify positive V0 32B, Prop-102 48B, and toggleSlot reads return exact values!
	for _, tc := range []struct {
		name string
		slot common.Hash
		want common.Hash
	}{
		{"v0-32B", v0Slot, v0Val},
		{"prop102-48B", p102Slot, p102Val},
		{"toggle-v1", toggleSlot, toggleVal1},
	} {
		got, exists, alias, err := p102Verify.Read(sVerify, contractAddr, tc.slot)
		if err != nil || alias || !exists || got != tc.want {
			t.Fatalf("positive read %s = (%x, %t, %t, %v), want %x", tc.name, got, exists, alias, err, tc.want)
		}
	}

	// Test SSTORE(v1 -> 0 -> v2 -> 0) + intra-tx revert + unsolidified buffer + switchFork reorg!
	// Branch A (Block 3a - ORPHANED by switchFork): writes branchASlot = 0x77, clears toggleSlot = 0.
	branchASlot := common.Hash{0: 0x0a, 31: 0xa1}
	branchAVal := common.Hash{31: 0x77}
	hash3A := common.Hash{0x3a}
	buf.BeginBlock(hash3A, 3)
	s3A := newBufferedState(root2)
	p102A := &state.TVMStorage{Optimize: true, ProtectLegacyReads: true}
	if _, _, _, err := p102A.Read(s3A, contractAddr, branchASlot); err != nil {
		t.Fatal(err)
	}
	if err := p102A.Write(s3A, contractAddr, branchASlot, branchAVal); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := p102A.Read(s3A, contractAddr, toggleSlot); err != nil {
		t.Fatal(err)
	}
	if err := p102A.Write(s3A, contractAddr, toggleSlot, common.Hash{}); err != nil {
		t.Fatal(err)
	}
	s3A.FinalizeTransaction()
	root3A, _, err := s3A.CommitWithStatsOptions(state.CommitOptions{BlockNumber: 3})
	if err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()

	// While on unsolidified Branch A, branchASlot MUST read branchAVal (not masked by filter!)
	// and toggleSlot MUST read 0!
	sCheck3A := newBufferedState(root3A)
	pCheck3A := &state.TVMStorage{Optimize: true, ProtectLegacyReads: true}
	if got, exists, _, err := pCheck3A.Read(sCheck3A, contractAddr, branchASlot); err != nil || !exists || got != branchAVal {
		t.Fatalf("unsolidified Branch A slot false negative: got (%x, %t, %v), want %x", got, exists, err, branchAVal)
	}
	if got, exists, _, err := pCheck3A.Read(sCheck3A, contractAddr, toggleSlot); err != nil || exists || got != (common.Hash{}) {
		t.Fatalf("unsolidified Branch A zeroed toggleSlot: got (%x, %t, %v), want 0/false", got, exists, err)
	}

	// Simulate switchFork: discard unsolidified Branch A (hash3A) and apply canonical Branch B (hash3B)!
	buf.DiscardBlock(hash3A)
	branchBSlot := common.Hash{0: 0x0b, 31: 0xb2}
	branchBVal := common.Hash{31: 0x88}
	hash3B := common.Hash{0x3b}
	buf.BeginBlock(hash3B, 3)
	s3B := newBufferedState(root2)
	p102B := &state.TVMStorage{Optimize: true, ProtectLegacyReads: true}

	// Intra-tx reverted write on revertedSlot must roll back cleanly.
	snap := s3B.Snapshot()
	revertedSlot := common.Hash{0: 0x0c, 31: 0xc3}
	if _, _, _, err := p102B.Read(s3B, contractAddr, revertedSlot); err != nil {
		t.Fatal(err)
	}
	if err := p102B.Write(s3B, contractAddr, revertedSlot, common.Hash{31: 0x99}); err != nil {
		t.Fatal(err)
	}
	s3B.RevertToSnapshot(snap)

	// Canonical Branch B writes branchBSlot = branchBVal, and toggles toggleSlot: v1 -> 0 -> toggleVal2!
	if _, _, _, err := p102B.Read(s3B, contractAddr, branchBSlot); err != nil {
		t.Fatal(err)
	}
	if err := p102B.Write(s3B, contractAddr, branchBSlot, branchBVal); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := p102B.Read(s3B, contractAddr, toggleSlot); err != nil {
		t.Fatal(err)
	}
	if err := p102B.Write(s3B, contractAddr, toggleSlot, common.Hash{}); err != nil {
		t.Fatal(err)
	}
	s3B.FinalizeTransaction()
	if _, _, _, err := p102B.Read(s3B, contractAddr, toggleSlot); err != nil {
		t.Fatal(err)
	}
	if err := p102B.Write(s3B, contractAddr, toggleSlot, toggleVal2); err != nil {
		t.Fatal(err)
	}
	s3B.FinalizeTransaction()
	root3B, _, err := s3B.CommitWithStatsOptions(state.CommitOptions{BlockNumber: 3})
	if err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()

	// Solidify Branch B! WrapStoreWithStorageFilter synchronously inserts branchBSlot
	// into SolidifiedStorageFilter BEFORE blockbuffer drops layer 3B!
	if err := buf.FlushUpTo(3, wrapped); err != nil {
		t.Fatal(err)
	}

	sAfterReorg := newBufferedState(root3B)
	pAfterReorg := &state.TVMStorage{Optimize: true, ProtectLegacyReads: true}
	if got, exists, _, err := pAfterReorg.Read(sAfterReorg, contractAddr, branchASlot); err != nil || exists || got != (common.Hash{}) {
		t.Fatalf("orphaned Branch A slot leaked after switchFork: (%x, %t, %v)", got, exists, err)
	}
	if got, exists, _, err := pAfterReorg.Read(sAfterReorg, contractAddr, revertedSlot); err != nil || exists || got != (common.Hash{}) {
		t.Fatalf("reverted slot leaked: (%x, %t, %v)", got, exists, err)
	}
	if got, exists, _, err := pAfterReorg.Read(sAfterReorg, contractAddr, branchBSlot); err != nil || !exists || got != branchBVal {
		t.Fatalf("FALSE NEGATIVE on newly solidified Branch B slot: (%x, %t, %v), want %x", got, exists, err, branchBVal)
	}
	if got, exists, _, err := pAfterReorg.Read(sAfterReorg, contractAddr, toggleSlot); err != nil || !exists || got != toggleVal2 {
		t.Fatalf("FALSE NEGATIVE on SSTORE(v1->0->v2) toggleSlot: (%x, %t, %v), want %x", got, exists, err, toggleVal2)
	}

	// Block 4: DeleteAccount / SelfDestruct + Block 5 recreate (generation bumps 0 -> 1)!
	buf.BeginBlock(common.Hash{4}, 4)
	s4 := newBufferedState(root3B)
	s4.SelfDestruct(contractAddr)
	s4.FinalizeTransaction()
	root4, _, err := s4.CommitWithStatsOptions(state.CommitOptions{BlockNumber: 4})
	if err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()
	if err := buf.FlushUpTo(4, wrapped); err != nil {
		t.Fatal(err)
	}

	gen1Slot := common.Hash{0: 0x11, 31: 0xee}
	gen1Val := common.Hash{31: 0xf1}
	buf.BeginBlock(common.Hash{5}, 5)
	s5 := newBufferedState(root4)
	s5.CreateAccount(contractAddr, corepb.AccountType_Contract)
	s5.SetContract(contractAddr, &contractpb.SmartContract{
		ContractAddress: contractAddr.Bytes(),
		Version:         1,
	})
	p102Gen1 := &state.TVMStorage{Optimize: true, ProtectLegacyReads: true}
	if err := p102Gen1.Write(s5, contractAddr, gen1Slot, gen1Val); err != nil {
		t.Fatal(err)
	}
	s5.FinalizeTransaction()
	root5, _, err := s5.CommitWithStatsOptions(state.CommitOptions{BlockNumber: 5})
	if err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()
	if err := buf.FlushUpTo(5, wrapped); err != nil {
		t.Fatal(err)
	}

	// Generation 1 is NOT enrolled yet (only generation 0 was enrolled):
	// gen1Slot MUST return gen1Val (0% false negatives) and old gen0 slots MUST return 0!
	if tracker.IsEnrolled(contractAddr.AccountID(), 1) {
		t.Fatal("generation 1 must not inherit generation 0 enrollment")
	}
	sVerifyGen1 := newBufferedState(root5)
	pVerifyGen1 := &state.TVMStorage{Optimize: true, ProtectLegacyReads: true}
	if got, exists, _, err := pVerifyGen1.Read(sVerifyGen1, contractAddr, gen1Slot); err != nil || !exists || got != gen1Val {
		t.Fatalf("FALSE NEGATIVE after DeleteAccount generation bump (unenrolled gen=1): (%x, %t, %v), want %x", got, exists, err, gen1Val)
	}
	for _, oldSlot := range []common.Hash{v0Slot, p102Slot, branchBSlot, toggleSlot} {
		if got, exists, _, err := pVerifyGen1.Read(sVerifyGen1, contractAddr, oldSlot); err != nil || exists || got != (common.Hash{}) {
			t.Fatalf("old gen=0 slot %x resurrected in gen=1: (%x, %t, %v)", oldSlot, got, exists, err)
		}
	}

	// Enroll generation 1 and verify both positive gen1Slot and negative old slots!
	if n, err := tracker.EnrollContract(wrapped, contractAddr, 1); err != nil || n != 1 {
		t.Fatalf("EnrollContract(gen=1) = (%d, %v), want (1, nil)", n, err)
	}
	sVerifyGen1Enrolled := newBufferedState(root5)
	pVerifyGen1Enrolled := &state.TVMStorage{Optimize: true, ProtectLegacyReads: true}
	if got, exists, _, err := pVerifyGen1Enrolled.Read(sVerifyGen1Enrolled, contractAddr, gen1Slot); err != nil || !exists || got != gen1Val {
		t.Fatalf("FALSE NEGATIVE after EnrollContract(gen=1): (%x, %t, %v), want %x", got, exists, err, gen1Val)
	}
}

// TestStorageFilterConcurrentFlushUpToZeroRaceWindow hammers FlushUpTo concurrently
// with reader goroutines checking DefinitelyAbsentSolidifiedContractStorage across
// newly committed and concurrently retiring blockbuffer layers, proving ZERO race
// window where a solidified key is visible in neither blockbuffer nor the filter.
func TestStorageFilterConcurrentFlushUpToZeroRaceWindow(t *testing.T) {
	pebbleDisk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pebbleDisk.Close() }()

	tracker := rawdb.NewEmptySloadTracker(rawdb.NewSolidifiedStorageFilter(32768, 16), 0)
	wrapped := rawdb.WrapStoreWithStorageFilter(pebbleDisk, tracker)
	buf := blockbuffer.New(wrapped)
	buf.SetBaseReadCacheSize(1 << 20)

	owner := common.Address{0x41, 0x91, 0x92, 0x93}
	if n, err := tracker.EnrollContract(wrapped, owner, 0); err != nil || n != 0 {
		t.Fatalf("initial EnrollContract = (%d, %v)", n, err)
	}

	const blocks = 160
	const keysPerBlock = 8
	allKeys := make([][48]byte, blocks*keysPerBlock)
	for i := range allKeys {
		binary.BigEndian.PutUint64(allKeys[i][0:8], 0x123456789abcdef0^uint64(i))
		binary.BigEndian.PutUint64(allKeys[i][40:48], uint64(i+1))
	}

	var committedBlock atomic.Int64
	var falseNegatives atomic.Int64
	stopReaders := make(chan struct{})
	var readersWg sync.WaitGroup

	// 6 concurrent reader goroutines continuously probe all keys from blocks <= committedBlock.
	for r := 0; r < 6; r++ {
		readersWg.Add(1)
		go func(readerID int) {
			defer readersWg.Done()
			valScratch := [32]byte{}
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				hi := int(committedBlock.Load())
				if hi <= 0 {
					continue
				}
				limit := hi * keysPerBlock
				for idx := readerID; idx < limit; idx += 6 {
					k := allKeys[idx][:]
					if rawdb.DefinitelyAbsentSolidifiedContractStorage(buf, nil, owner, 0, k) {
						falseNegatives.Add(1)
						return
					}
					// Also verify canonical read through blockbuffer never misses!
					val, ok, err := rawdb.ReadStateKVLatestNoCopyInto(buf, owner, 0, kvdomains.ContractStorage, k, &valScratch)
					if err != nil || !ok || len(val) == 0 {
						falseNegatives.Add(1)
						return
					}
				}
			}
		}(r)
	}

	// Background async flusher continuously flushes solidified layers behind head.
	flushCh := make(chan uint64, blocks)
	var flusherWg sync.WaitGroup
	flusherWg.Add(1)
	go func() {
		defer flusherWg.Done()
		for cutoff := range flushCh {
			if err := buf.FlushUpTo(cutoff, wrapped); err != nil {
				t.Errorf("FlushUpTo(%d): %v", cutoff, err)
				return
			}
		}
	}()

	// Writer commits blocks 1..blocks and signals async flushes.
	var val [32]byte
	val[31] = 1
	for blk := 1; blk <= blocks; blk++ {
		var bh common.Hash
		binary.BigEndian.PutUint64(bh[:8], uint64(blk))
		buf.BeginBlock(bh, uint64(blk))
		base := (blk - 1) * keysPerBlock
		for j := 0; j < keysPerBlock; j++ {
			if err := rawdb.WriteStateKVLatest(buf, owner, 0, kvdomains.ContractStorage, allKeys[base+j][:], val[:]); err != nil {
				t.Fatal(err)
			}
		}
		buf.CommitBlock()
		committedBlock.Store(int64(blk))
		if blk > 2 {
			flushCh <- uint64(blk - 2)
		}
	}
	flushCh <- uint64(blocks)
	close(flushCh)
	flusherWg.Wait()
	close(stopReaders)
	readersWg.Wait()

	if fn := falseNegatives.Load(); fn != 0 {
		t.Fatalf("detected %d concurrent flush race false negatives, want 0", fn)
	}
}

func TestStorageFilterCanonicalStorageReadScopeAndAutoEnroll(t *testing.T) {
	disk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = disk.Close() }()
	history, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = history.Close() }()

	// Auto-enroll after 4 cold durable probes!
	tracker := rawdb.NewEmptySloadTracker(rawdb.NewSolidifiedStorageFilter(8192, 16), 4)
	wrappedDisk := rawdb.WrapStoreWithStorageFilter(disk, tracker)
	store := rawdb.NewDirectHistoryStore(wrappedDisk, history)

	sdb, err := state.New(common.Hash{}, state.NewDatabase(rawdb.WrapKeyValueStore(store)))
	if err != nil {
		t.Fatal(err)
	}
	addr := common.Address{0x41, 0xcc, 0xdd, 0xee}
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	sdb.SetContract(addr, &contractpb.SmartContract{
		ContractAddress: addr.Bytes(),
		Version:         1,
	})
	p102Setup := &state.TVMStorage{Optimize: true, ProtectLegacyReads: true}
	presentSlot := common.Hash{0: 0x05, 31: 0x55}
	presentVal := common.Hash{31: 0x99}
	if err := p102Setup.Write(sdb, addr, presentSlot, presentVal); err != nil {
		t.Fatal(err)
	}
	sdb.FinalizeTransaction()
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	buf := blockbuffer.New(store)
	buf.SetBaseReadCacheSize(1 << 20)
	sdb.SetAccountKVIndexStore(buf)
	commits := sdb.NewCommitScope()
	defer commits.Discard()

	for block := uint64(1); block <= 6; block++ {
		buf.BeginBlock(common.Hash{31: byte(block)}, block)
		closeScope, err := sdb.BeginCanonicalStorageReadScope(block)
		if err != nil {
			t.Fatalf("BeginCanonicalStorageReadScope(%d): %v", block, err)
		}
		p102 := &state.TVMStorage{Optimize: true, ProtectLegacyReads: true}
		// Probe distinct empty slots to trigger auto-enrollment and exercise filter hits.
		for j := 0; j < 8; j++ {
			emptySlot := common.Hash{0: 0xe0, 10: byte(block), 31: byte(j)}
			got, exists, alias, err := p102.Read(sdb, addr, emptySlot)
			if err != nil || alias || exists || got != (common.Hash{}) {
				t.Fatalf("block %d empty read %d = (%x, %t, %t, %v)", block, j, got, exists, alias, err)
			}
		}
		// Write a new slot in each block and immediately read both old and new slots!
		dynSlot := common.Hash{0: 0xd0, 31: byte(block)}
		dynVal := common.Hash{31: byte(0x10 + block)}
		if err := p102.Write(sdb, addr, dynSlot, dynVal); err != nil {
			t.Fatal(err)
		}
		for prev := uint64(1); prev <= block; prev++ {
			ps := common.Hash{0: 0xd0, 31: byte(prev)}
			pv := common.Hash{31: byte(0x10 + prev)}
			if got, exists, _, err := p102.Read(sdb, addr, ps); err != nil || !exists || got != pv {
				t.Fatalf("block %d FALSE NEGATIVE on slot %d: (%x, %t, %v), want %x", block, prev, got, exists, err, pv)
			}
		}
		if got, exists, _, err := p102.Read(sdb, addr, presentSlot); err != nil || !exists || got != presentVal {
			t.Fatalf("block %d FALSE NEGATIVE on initial slot: (%x, %t, %v)", block, got, exists, err)
		}
		sdb.FinalizeTransaction()
		if err := closeScope(); err != nil {
			t.Fatalf("closeScope(%d): %v", block, err)
		}
		if _, _, err := sdb.CommitWithStatsOptionsInScope(commits, state.CommitOptions{BlockNumber: block}); err != nil {
			t.Fatal(err)
		}
		buf.CommitBlock()
		if block >= 2 {
			if err := buf.FlushUpTo(block-1, store); err != nil {
				t.Fatal(err)
			}
		}
	}
	if !tracker.IsEnrolled(addr.AccountID(), 0) {
		t.Fatal("expected hot contract to auto-enroll after cold probe threshold")
	}
	if stats := tracker.Stats(); stats.NegativeHits == 0 {
		t.Fatalf("expected positive NegativeHits under StorageReadScope, got %+v", stats)
	}
}

type unknownPassThroughReader struct {
	ethdb.KeyValueReader
}

// nonComparableValueStore embeds a slice so its Go runtime type is NOT
// comparable (a == b on interface values holding nonComparableValueStore would
// panic without sameInterfaceIdentity's reflect.Type.Comparable() guard).
type nonComparableValueStore struct {
	ethdb.KeyValueStore
	nonComparableTag []byte
}

func (s nonComparableValueStore) Unwrap() ethdb.KeyValueStore {
	return s.KeyValueStore
}

// dynamicNonComparableInterfaceStore reports reflect.Type.Comparable() == true
// at static type level, yet Go panics on a == b when dynamicPayload holds a slice!
type dynamicNonComparableInterfaceStore struct {
	ethdb.KeyValueStore
	dynamicPayload any
}

func (s dynamicNonComparableInterfaceStore) Unwrap() ethdb.KeyValueStore {
	return s.KeyValueStore
}

// TestStorageFilterNestedBuffersUnknownWrappersBoundedEnrollAndResetRace covers
// audit findings P0-1 (nested blockbuffer BuildBlock / rewind false negative +
// unknown wrapper fail-closed), P1-1 (4,096-slot auto-enroll cap, unenrolled
// flushes excluded, 45% saturation guard), P2-1 (Reset vs Write/Read RWMutex),
// and R2-P2-4 / R3-4 (non-comparable value/interface reader & rebound Reset).
func TestStorageFilterNestedBuffersUnknownWrappersBoundedEnrollAndResetRace(t *testing.T) {
	// 0. R2-P2-4 & R3-4: Non-comparable value & dynamic-interface readers never panic,
	// and rebinding a tracker onto disk2 resets disk1 enrollments so keys already
	// present in disk2 never suffer stale false negatives!
	t.Run("non_comparable_value_reader_and_rebound_tracker_fail_closed", func(t *testing.T) {
		disk1, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = disk1.Close() }()
		disk2, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = disk2.Close() }()

		tracker := rawdb.NewEmptySloadTracker(rawdb.NewSolidifiedStorageFilter(4096, 16), 0)
		durable1 := rawdb.WrapStoreWithStorageFilter(disk1, tracker)
		owner := common.Address{0x41, 0x66, 0x01}
		absent := bytes.Repeat([]byte{0x7a}, 48)
		presentInDisk2 := bytes.Repeat([]byte{0x8b}, 48)
		if err := rawdb.WriteStateKVLatest(disk2, owner, 0, kvdomains.ContractStorage, presentInDisk2, []byte{0x42}); err != nil {
			t.Fatal(err)
		}
		if _, err := tracker.EnrollContract(durable1, owner, 0); err != nil {
			t.Fatal(err)
		}
		if !rawdb.DefinitelyAbsentSolidifiedContractStorage(durable1, nil, owner, 0, absent) {
			t.Fatal("expected DefinitelyAbsent=true on bound durable1")
		}

		// Static non-comparable AND dynamic-interface non-comparable value wrappers must never panic!
		nc := nonComparableValueStore{KeyValueStore: durable1, nonComparableTag: []byte{1}}
		dynNC := dynamicNonComparableInterfaceStore{KeyValueStore: durable1, dynamicPayload: []byte{2}}
		for _, candidate := range []ethdb.KeyValueStore{nc, dynNC} {
			rawdb.AttachStorageFilterTracker(candidate, tracker)
			if rawdb.DefinitelyAbsentSolidifiedContractStorage(candidate, nil, owner, 0, absent) {
				t.Fatalf("expected non-comparable value wrapper %T to fail closed", candidate)
			}
			rawdb.InvalidateSidecarsOnDirectMutation(candidate)
		}

		// Re-enroll owner on empty durable1, then rebind tracker onto disk2 (which ALREADY
		// contains presentInDisk2!). R3-4: WrapStoreWithStorageFilter MUST Reset() tracker
		// so durable2 never falsely reports presentInDisk2 absent, and durable1 also fails closed!
		if _, err := tracker.EnrollContract(durable1, owner, 0); err != nil {
			t.Fatal(err)
		}
		durable2 := rawdb.WrapStoreWithStorageFilter(disk2, tracker)
		if rawdb.DefinitelyAbsentSolidifiedContractStorage(durable1, nil, owner, 0, absent) {
			t.Fatal("expected old wrapper durable1 to fail closed after tracker rebound to disk2")
		}
		if rawdb.DefinitelyAbsentSolidifiedContractStorage(durable2, nil, owner, 0, presentInDisk2) {
			t.Fatal("R3-4 FALSE NEGATIVE: key present in disk2 reported absent after rebinding tracker from empty disk1")
		}
		// R4-4: Stale EnrollContract call targeting disk1/durable1 after rebind to disk2
		// MUST fail closed instead of polluting durable2's tracker with disk1's empty prefix!
		if _, err := tracker.EnrollContract(durable1, owner, 0); err == nil {
			t.Fatal("R4-4: expected EnrollContract on stale durable1 after rebind to disk2 to fail")
		}
		if rawdb.DefinitelyAbsentSolidifiedContractStorage(durable2, nil, owner, 0, presentInDisk2) {
			t.Fatal("R4-4 FALSE NEGATIVE: stale durable1 enrollment polluted rebound durable2 tracker")
		}
		// R5-3: Verify Reset/rebind increments rebindGen so an intervening Reset invalidates stale chain checks.
		tracker.Reset()
		if rawdb.DefinitelyAbsentSolidifiedContractStorage(durable2, nil, owner, 0, absent) {
			t.Fatal("R5-3: expected un-enrolled tracker after Reset to return false")
		}
	})
	// 1. P0-1: Nested blockbuffer (child over parent over durable) & unknown wrapper fail-closed.
	t.Run("nested_blockbuffer_and_unknown_wrapper_fail_closed", func(t *testing.T) {
		disk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = disk.Close() }()

		tracker := rawdb.NewEmptySloadTracker(rawdb.NewSolidifiedStorageFilter(4096, 16), 0)
		durable := rawdb.WrapStoreWithStorageFilter(disk, tracker)

		owner := common.Address{0x41, 0x77, 0x01}
		const gen = uint64(0)
		logical32 := make([]byte, 32)
		logical32[31] = 0x11
		logical48 := make([]byte, 48)
		logical48[47] = 0x22
		absent48 := make([]byte, 48)
		absent48[47] = 0x99

		// Enroll contract while keys are not yet durable.
		if _, err := tracker.EnrollContract(durable, owner, gen); err != nil {
			t.Fatal(err)
		}

		parent := blockbuffer.New(durable) // bc.buffer
		parent.BeginBlock(common.Hash{1}, 100)
		if err := rawdb.WriteStateKVLatest(parent, owner, gen, kvdomains.ContractStorage, logical32, []byte{0xaa}); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateKVLatest(parent, owner, gen, kvdomains.ContractStorage, logical48, []byte{0xca, 0xfe}); err != nil {
			t.Fatal(err)
		}
		parent.CommitBlock()

		child := blockbuffer.New(parent) // buildBuf := blockbuffer.New(bc.buffer)
		child.BeginBlock(common.Hash{}, 0)

		for _, key := range [][]byte{logical32, logical48} {
			val, ok, err := rawdb.ReadStateKVLatest(child, owner, gen, kvdomains.ContractStorage, key)
			if err != nil || !ok || len(val) == 0 {
				t.Fatalf("nested buffer failed to read parent unsolidified key len=%d: ok=%v err=%v", len(key), ok, err)
			}
			if rawdb.DefinitelyAbsentSolidifiedContractStorage(child, nil, owner, gen, key) {
				t.Fatalf("P0-1 FALSE NEGATIVE: key len=%d visible in parent buffer reported definitely absent on child buffer", len(key))
			}
		}
		// Genuinely absent key across child + parent + durable still gets a true negative hit!
		if !rawdb.DefinitelyAbsentSolidifiedContractStorage(child, nil, owner, gen, absent48) {
			t.Fatal("expected DefinitelyAbsent=true for key absent in child, parent, and durable")
		}

		// Unknown wrapper hiding between reader and durable MUST fail closed (return false)!
		opaque := unknownPassThroughReader{KeyValueReader: durable}
		if rawdb.DefinitelyAbsentSolidifiedContractStorage(opaque, nil, owner, gen, absent48) {
			t.Fatal("expected unknown wrapper without verified chain to durable store to fail closed")
		}
	})

	// 2. P1-1: Unenrolled contract flushes do not pollute filter; >4096-slot
	// contracts abort synchronous auto-enrollment immediately; >45% bit density disables negatives.
	t.Run("unenrolled_flushes_ignored_4096_cap_and_saturation_guard", func(t *testing.T) {
		disk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = disk.Close() }()

		tracker := rawdb.NewEmptySloadTracker(rawdb.NewSolidifiedStorageFilter(4096, 16), 2)
		durable := rawdb.WrapStoreWithStorageFilter(disk, tracker)

		unenrolled := common.Address{0x41, 0x88, 0x01}
		for i := 0; i < 64; i++ {
			var k [32]byte
			binary.BigEndian.PutUint64(k[24:], uint64(i+1))
			if err := rawdb.WriteStateKVLatest(durable, unenrolled, 0, kvdomains.ContractStorage, k[:], []byte{1}); err != nil {
				t.Fatal(err)
			}
		}
		if added := tracker.Filter().AddedCount(); added != 0 {
			t.Fatalf("unenrolled contract writes polluted filter: AddedCount=%d, want 0", added)
		}

		// Seed an oversized contract with MaxAutoEnrollContractSlots+10 = 4106 rows.
		usdtLike := common.Address{0x41, 0x88, 0x02}
		batch := durable.NewBatch()
		for i := 0; i < rawdb.MaxAutoEnrollContractSlots+10; i++ {
			var k [32]byte
			binary.BigEndian.PutUint64(k[24:], uint64(i+1))
			var phys []byte
			phys = append(phys, "kv3-"...)
			id := usdtLike.AccountID()
			phys = append(phys, id[:]...)
			phys = binary.BigEndian.AppendUint64(phys, 0)
			phys = binary.BigEndian.AppendUint16(phys, uint16(kvdomains.ContractStorage))
			phys = append(phys, k[:]...)
			if err := batch.Put(phys, []byte{0x01}); err != nil {
				t.Fatal(err)
			}
		}
		if err := batch.Write(); err != nil {
			t.Fatal(err)
		}
		// Trigger auto-enrollment threshold (2 probes) -> MUST abort at 4097 without enrolling or adding keys!
		for i := 0; i < 5; i++ {
			if tracker.ObserveContractProbe(usdtLike.AccountID(), 0) {
				t.Fatal("oversized contract (>4096 slots) must never auto-enroll synchronously")
			}
		}
		if tracker.IsEnrolled(usdtLike.AccountID(), 0) {
			t.Fatal("oversized contract wrongly marked enrolled")
		}
		if added := tracker.Filter().AddedCount(); added != 0 {
			t.Fatalf("aborted oversized auto-enroll polluted filter with %d keys, want 0", added)
		}

		// Saturation guard: stuff a minimum-sized filter (4096*16 = 65536 bits) past 45% bit density.
		smallFilter := rawdb.NewSolidifiedStorageFilter(4096, 16)
		satOwner := (common.Address{0x41, 0x88, 0x03}).AccountID()
		for i := 0; i < 8000; i++ {
			var k [32]byte
			binary.BigEndian.PutUint64(k[0:8], uint64(i+1)*0x9e3779b97f4a7c15)
			binary.BigEndian.PutUint64(k[24:32], uint64(i+1))
			smallFilter.Add(satOwner, 0, k[:])
		}
		if !smallFilter.IsSaturated() {
			t.Fatal("expected over-stuffed filter to report IsSaturated() == true")
		}
		if smallFilter.DefinitelyAbsent(satOwner, 0, bytes.Repeat([]byte{0xfe}, 32)) {
			t.Fatal("saturated filter must disable DefinitelyAbsent negative answers")
		}
	})

	// 3. P2-1: Concurrent Reset vs Batch.Write + EnrollContract + DefinitelyAbsent is race-free with 0 false negatives.
	t.Run("concurrent_reset_and_batch_write_zero_false_negatives", func(t *testing.T) {
		disk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = disk.Close() }()

		tracker := rawdb.NewEmptySloadTracker(rawdb.NewSolidifiedStorageFilter(16384, 16), 0)
		durable := rawdb.WrapStoreWithStorageFilter(disk, tracker)
		owner := common.Address{0x41, 0x99, 0x01}
		id := owner.AccountID()

		var wg sync.WaitGroup
		stop := make(chan struct{})
		// Reader + Enroller goroutine checking invariant: any key ALREADY present in disk
		// BEFORE EnrollContract MUST NEVER return DefinitelyAbsent == true!
		seedKey := bytes.Repeat([]byte{0x42}, 32)
		if err := rawdb.WriteStateKVLatest(durable, owner, 0, kvdomains.ContractStorage, seedKey, []byte{0x11}); err != nil {
			t.Fatal(err)
		}

		var falseNeg atomic.Bool
		wg.Add(3)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_, _ = tracker.EnrollContract(durable, owner, 0)
					if rawdb.DefinitelyAbsentSolidifiedContractStorage(durable, nil, owner, 0, seedKey) {
						falseNeg.Store(true)
					}
				}
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				tracker.Reset()
			}
			close(stop)
		}()
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
					var k [32]byte
					binary.BigEndian.PutUint64(k[24:], uint64(i+10))
					b := durable.NewBatch()
					var phys []byte
					phys = append(phys, "kv3-"...)
					phys = append(phys, id[:]...)
					phys = binary.BigEndian.AppendUint64(phys, 0)
					phys = binary.BigEndian.AppendUint16(phys, uint16(kvdomains.ContractStorage))
					phys = append(phys, k[:]...)
					_ = b.Put(phys, []byte{0x01})
					_ = b.Write()
				}
			}
		}()
		wg.Wait()
		if falseNeg.Load() {
			t.Fatal("FALSE NEGATIVE observed on durable seedKey during concurrent Reset/Write/Enroll")
		}
	})
}

var benchStorageFilterSink bool
var benchTVMSloadSink common.Hash

func BenchmarkSolidifiedStorageFilterDefinitelyAbsent(b *testing.B) {
	filter := rawdb.NewSolidifiedStorageFilter(1<<16, 16)
	owner := (common.Address{0x41, 0xde, 0xad, 0xbe, 0xef}).AccountID()
	for i := 0; i < 32768; i++ {
		var k [48]byte
		binary.LittleEndian.PutUint64(k[0:8], uint64(i)*0x9e3779b97f4a7c15)
		binary.LittleEndian.PutUint64(k[40:48], uint64(i+1))
		filter.Add(owner, 0, k[:])
	}
	var probes [1024][48]byte
	for i := range probes {
		binary.LittleEndian.PutUint64(probes[i][0:8], 0xfeedface00000000|uint64(i))
		binary.LittleEndian.PutUint64(probes[i][40:48], uint64(i)*1315423911)
	}
	b.ReportAllocs()
	b.ResetTimer()
	acc := false
	for i := 0; i < b.N; i++ {
		if filter.DefinitelyAbsent(owner, 0, probes[i&1023][:]) {
			acc = !acc
		}
	}
	benchStorageFilterSink = acc
}

func BenchmarkTVMStorageNegativeSLOADProposal102(b *testing.B) {
	for _, useFilter := range []bool{false, true} {
		name := "without_sflt_pebble"
		if useFilter {
			name = "with_sflt_filter"
		}
		b.Run(name, func(b *testing.B) {
			pebbleDisk, err := rawdb.NewPebbleDB(b.TempDir(), 16, 16)
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = pebbleDisk.Close() }()

			var kv ethdb.KeyValueStore = pebbleDisk
			var tracker *rawdb.EmptySloadTracker
			if useFilter {
				tracker = rawdb.NewEmptySloadTracker(rawdb.NewSolidifiedStorageFilter(32768, 16), 0)
				kv = rawdb.WrapStoreWithStorageFilter(pebbleDisk, tracker)
			}
			db := state.NewDatabase(rawdb.WrapKeyValueStore(kv))
			defer func() { _ = db.Close() }()

			addr := common.Address{0x41, 0x71, 0x72, 0x73}
			setup, err := state.New(common.Hash{}, db)
			if err != nil {
				b.Fatal(err)
			}
			setup.CreateAccount(addr, corepb.AccountType_Contract)
			setup.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes(), Version: 0})
			p102Setup := &state.TVMStorage{Optimize: true, ProtectLegacyReads: true}
			for i := 0; i < 2048; i++ {
				var s common.Hash
				binary.BigEndian.PutUint64(s[24:], uint64(i+1))
				if err := p102Setup.Write(setup, addr, s, common.Hash{31: 1}); err != nil {
					b.Fatal(err)
				}
			}
			setup.FinalizeTransaction()
			root, err := setup.Commit()
			if err != nil {
				b.Fatal(err)
			}
			if err := pebbleDisk.Compact(nil, nil); err != nil {
				b.Fatal(err)
			}
			if useFilter {
				if _, err := tracker.EnrollContract(kv, addr, 0); err != nil {
					b.Fatal(err)
				}
			}

			sdb, err := state.New(root, db)
			if err != nil {
				b.Fatal(err)
			}
			// Hydrate contract runtime metadata once before timing distinct cold empty SLOADs.
			warm := &state.TVMStorage{Optimize: true, ProtectLegacyReads: true}
			_, _, _, _ = warm.Read(sdb, addr, common.Hash{0: 0xff, 31: 0xff})

			b.ReportAllocs()
			b.ResetTimer()
			var acc common.Hash
			// Reuse a fresh TVMStorage every 256 probes so TVMStorage.slots map doesn't grow unbounded.
			var tvmSt *state.TVMStorage
			for i := 0; i < b.N; i++ {
				if i&255 == 0 {
					tvmSt = &state.TVMStorage{Optimize: true, ProtectLegacyReads: true}
				}
				var probe common.Hash
				probe[0] = 0xee
				binary.BigEndian.PutUint64(probe[24:], uint64(i+1_000_000))
				v, _, _, err := tvmSt.Read(sdb, addr, probe)
				if err != nil {
					b.Fatal(err)
				}
				acc[0] ^= v[0]
			}
			benchTVMSloadSink = acc
		})
	}
}
