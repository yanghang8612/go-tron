package rawdb_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
)

func makeTestBytecode(seed uint32, length int) ([]byte, common.Hash) {
	code := make([]byte, length)
	for i := range code {
		code[i] = byte((seed*31 + uint32(i)*17 + 0x60) & 0xff)
	}
	return code, common.Keccak256(code)
}

func TestCodeSizeIndexGCInvisibilityAndCRUD(t *testing.T) {
	if rawdb.CodeSizeIndexSlotsHaveGoPointers() {
		t.Fatal("codeSizeSlot contains Go pointers; must be 100% noscan GC-invisible")
	}

	idx := rawdb.NewCodeSizeIndex(128)
	if _, ok := idx.Lookup(common.Hash{}); ok {
		t.Fatal("zero hash must never match")
	}
	idx.Put(common.Hash{}, 99)
	if idx.Len() != 0 {
		t.Fatalf("zero hash inserted: len=%d", idx.Len())
	}

	const count = 4000
	hashes := make([]common.Hash, count)
	sizes := make([]uint32, count)
	for i := 0; i < count; i++ {
		var h common.Hash
		binary.LittleEndian.PutUint64(h[0:8], uint64(i+1)*0x9e3779b97f4a7c15)
		binary.LittleEndian.PutUint64(h[8:16], uint64(i+1)*0xbf58476d1ce4e5b9)
		binary.LittleEndian.PutUint64(h[16:24], uint64(i)^0xdeadbeefcafebabe)
		binary.LittleEndian.PutUint64(h[24:32], uint64(i*7919+13))
		hashes[i] = h
		sizes[i] = uint32(24 + (i % 24576))
		idx.Put(h, sizes[i])
	}
	if idx.Len() != count {
		t.Fatalf("Len() = %d, want %d", idx.Len(), count)
	}

	// Verify exact lookup and overwrite.
	for i := 0; i < count; i++ {
		got, ok := idx.Lookup(hashes[i])
		if !ok || got != sizes[i] {
			t.Fatalf("Lookup(%d) = (%d, %t), want (%d, true)", i, got, ok, sizes[i])
		}
	}
	idx.Put(hashes[0], 12345)
	if got, ok := idx.Lookup(hashes[0]); !ok || got != 12345 {
		t.Fatalf("overwrite Lookup(0) = (%d, %t), want (12345, true)", got, ok)
	}
	sizes[0] = 12345

	// Delete half the entries to exercise Knuth Algorithm R backward-shift probe chains.
	for i := 0; i < count; i += 2 {
		if !idx.Delete(hashes[i]) {
			t.Fatalf("Delete(%d) returned false", i)
		}
		if idx.Delete(hashes[i]) {
			t.Fatalf("duplicate Delete(%d) returned true", i)
		}
	}
	if idx.Len() != count/2 {
		t.Fatalf("post-delete Len() = %d, want %d", idx.Len(), count/2)
	}
	for i := 0; i < count; i++ {
		got, ok := idx.Lookup(hashes[i])
		if i%2 == 0 {
			if ok {
				t.Fatalf("deleted entry %d still present with size %d", i, got)
			}
		} else if !ok || got != sizes[i] {
			t.Fatalf("surviving entry %d lost after backward-shift delete: (%d, %t), want (%d, true)", i, got, ok, sizes[i])
		}
	}
}

func TestCodeSizeIndexSidecarSaveLoadAndCRC32CCorruption(t *testing.T) {
	dir := t.TempDir()
	cidxPath := filepath.Join(dir, "code-size.cidx")

	idx := rawdb.NewCodeSizeIndex(256)
	expected := make(map[common.Hash]uint32, 300)
	for i := uint32(1); i <= 300; i++ {
		_, h := makeTestBytecode(i, int(50+i*13))
		sz := 50 + i*13
		idx.Put(h, sz)
		expected[h] = sz
	}
	if err := idx.SaveFile(cidxPath); err != nil {
		t.Fatalf("SaveFile: %v", err)
	}

	loaded, err := rawdb.LoadCodeSizeIndexFile(cidxPath)
	if err != nil {
		t.Fatalf("LoadCodeSizeIndexFile: %v", err)
	}
	if loaded.Len() != len(expected) {
		t.Fatalf("loaded.Len() = %d, want %d", loaded.Len(), len(expected))
	}
	for h, want := range expected {
		if got, ok := loaded.Lookup(h); !ok || got != want {
			t.Fatalf("loaded.Lookup(%x) = (%d, %t), want (%d, true)", h, got, ok, want)
		}
	}

	// Bit-flip payload byte -> Castagnoli CRC32C must fail closed.
	raw, err := os.ReadFile(cidxPath)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := bytes.Clone(raw)
	corrupt[len(corrupt)/2] ^= 0x01
	corruptPath := filepath.Join(dir, "corrupt.cidx")
	if err := os.WriteFile(corruptPath, corrupt, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := rawdb.LoadCodeSizeIndexFile(corruptPath); !errors.Is(err, rawdb.ErrCorruptCodeSizeSidecar) {
		t.Fatalf("corrupt .cidx err = %v, want ErrCorruptCodeSizeSidecar", err)
	}

	// Truncated file -> fail closed.
	truncPath := filepath.Join(dir, "trunc.cidx")
	if err := os.WriteFile(truncPath, raw[:len(raw)-5], 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := rawdb.LoadCodeSizeIndexFile(truncPath); !errors.Is(err, rawdb.ErrCorruptCodeSizeSidecar) {
		t.Fatalf("truncated .cidx err = %v, want ErrCorruptCodeSizeSidecar", err)
	}
}

func TestCodeSizeIndexBuildFromDBAndChainDBWriteThrough(t *testing.T) {
	disk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = disk.Close() }()

	cdb := rawdb.NewChainDB(disk, rawdb.NoopAncient{})
	cidx := rawdb.NewCodeSizeIndex(64)
	cdb.SetCodeSizeIndex(cidx)

	code1, hash1 := makeTestBytecode(1, 512)
	code2, hash2 := makeTestBytecode(2, 4096)
	if err := rawdb.WriteStateCode(cdb, hash1, code1); err != nil {
		t.Fatal(err)
	}
	if got, ok := cdb.LookupCodeSize(hash1); !ok || got != 512 {
		t.Fatalf("ChainDB write-through LookupCodeSize = (%d, %t), want (512, true)", got, ok)
	}

	// Write code2 directly to raw disk and populate a fresh index via background scan.
	if err := rawdb.WriteStateCode(disk, hash2, code2); err != nil {
		t.Fatal(err)
	}
	scannedIdx := rawdb.NewCodeSizeIndex(64)
	if err := <-scannedIdx.StartBackgroundScan(context.Background(), disk); err != nil {
		t.Fatalf("StartBackgroundScan: %v", err)
	}
	for _, tc := range []struct {
		h    common.Hash
		want uint32
	}{
		{hash1, 512},
		{hash2, 4096},
	} {
		if got, ok := scannedIdx.Lookup(tc.h); !ok || got != tc.want {
			t.Fatalf("scannedIdx.Lookup(%x) = (%d, %t), want (%d, true)", tc.h, got, ok, tc.want)
		}
	}
}

type countingCodeReadStore struct {
	ethdb.KeyValueStore
	codeGets  atomic.Int64
	mu        sync.Mutex
	hashReads map[common.Hash]int
}

func (s *countingCodeReadStore) recordKey(key []byte) {
	if h, ok := rawdb.DecodeStateCodeKey(key); ok {
		s.codeGets.Add(1)
		s.mu.Lock()
		if s.hashReads == nil {
			s.hashReads = make(map[common.Hash]int)
		}
		s.hashReads[h]++
		s.mu.Unlock()
	}
}

func (s *countingCodeReadStore) countForHash(h common.Hash) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hashReads[h]
}

func (s *countingCodeReadStore) resetCounts() {
	s.codeGets.Store(0)
	s.mu.Lock()
	clear(s.hashReads)
	s.mu.Unlock()
}

func (s *countingCodeReadStore) Get(key []byte) ([]byte, error) {
	s.recordKey(key)
	return s.KeyValueStore.Get(key)
}

func (s *countingCodeReadStore) View(key []byte, fn func([]byte) error) error {
	s.recordKey(key)
	val, err := s.KeyValueStore.Get(key)
	if err != nil {
		return err
	}
	return fn(val)
}

func TestCodeSizeStateDBFastPathSkipsPebbleBytecodeReadAndPreservesProposal102(t *testing.T) {
	pebbleDisk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pebbleDisk.Close() }()

	counted := &countingCodeReadStore{KeyValueStore: pebbleDisk}
	cidx := rawdb.NewCodeSizeIndex(64)
	wrapped := rawdb.WrapStoreWithCodeSizeIndex(counted, cidx)

	// Disable StateDB's bytecode LRU cache (CodeCacheSizeBytes: 0) so without
	// CodeSizeIndex every fresh StateDB.GetCodeSize would have to read Pebble!
	db := state.NewDatabaseWithConfig(rawdb.WrapKeyValueStore(wrapped), state.DatabaseConfig{
		CodeCacheSizeBytes: 0,
	})
	defer func() { _ = db.Close() }()

	contractAddr := common.Address{0x41, 0x10, 0x01}
	emptyContractAddr := common.Address{0x41, 0x10, 0x02}
	callerAddr := common.Address{0x41, 0x10, 0x03}
	probeContractAddr := common.Address{0x41, 0x10, 0x04}

	bigCode, bigHash := makeTestBytecode(77, 18432) // 18 KiB contract

	sdb, err := state.New(common.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	sdb.CreateAccount(callerAddr, corepb.AccountType_Normal)
	sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
	sdb.SetCode(contractAddr, bigCode)
	sdb.SetContract(contractAddr, &contractpb.SmartContract{
		OriginAddress:   callerAddr.Bytes(),
		ContractAddress: contractAddr.Bytes(),
		CodeHash:        bigHash.Bytes(),
		Version:         1,
	})

	// Legacy empty-bytecode contract WITHOUT SmartContract.CodeHash persisted:
	// under Proposal 102 (ProtectLegacyStorageReads=true), EXTCODEHASH must
	// return Keccak256(nil) AND MUST NOT cache CodeHash into SmartContract metadata!
	sdb.CreateAccount(emptyContractAddr, corepb.AccountType_Contract)
	sdb.SetCode(emptyContractAddr, nil)
	sdb.SetContract(emptyContractAddr, &contractpb.SmartContract{
		OriginAddress:   callerAddr.Bytes(),
		ContractAddress: emptyContractAddr.Bytes(),
		Version:         0,
	})

	// Probe contract executes:
	//   PUSH21 contractAddr; EXTCODESIZE; PUSH1 0x00; SSTORE
	//   PUSH21 emptyContractAddr; EXTCODESIZE; PUSH1 0x01; SSTORE
	//   PUSH21 emptyContractAddr; EXTCODEHASH; PUSH1 0x02; SSTORE
	//   STOP
	var probeCode []byte
	probeCode = append(probeCode, 0x74) // PUSH21
	probeCode = append(probeCode, contractAddr[:]...)
	probeCode = append(probeCode, 0x3b, 0x60, 0x00, 0x55) // EXTCODESIZE, PUSH1 0, SSTORE
	probeCode = append(probeCode, 0x74)                   // PUSH21
	probeCode = append(probeCode, emptyContractAddr[:]...)
	probeCode = append(probeCode, 0x3b, 0x60, 0x01, 0x55) // EXTCODESIZE, PUSH1 1, SSTORE
	probeCode = append(probeCode, 0x74)                   // PUSH21
	probeCode = append(probeCode, emptyContractAddr[:]...)
	probeCode = append(probeCode, 0x3f, 0x60, 0x02, 0x55, 0x00) // EXTCODEHASH, PUSH1 2, SSTORE, STOP

	sdb.CreateAccount(probeContractAddr, corepb.AccountType_Contract)
	sdb.SetCode(probeContractAddr, probeCode)
	sdb.SetContract(probeContractAddr, &contractpb.SmartContract{
		OriginAddress:   callerAddr.Bytes(),
		ContractAddress: probeContractAddr.Bytes(),
		Version:         1,
	})

	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// Verify write-through already populated bigHash -> 18432 in cidx!
	if sz, ok := cidx.Lookup(bigHash); !ok || int(sz) != len(bigCode) {
		t.Fatalf("cidx missing bigHash after Commit: got (%d, %t), want (%d, true)", sz, ok, len(bigCode))
	}

	// Reset counter and open a brand-new cold StateDB at root.
	counted.resetCounts()
	freshSDB, err := state.New(root, db)
	if err != nil {
		t.Fatal(err)
	}
	for iter := 0; iter < 100; iter++ {
		if got := freshSDB.GetCodeSize(contractAddr); got != len(bigCode) {
			t.Fatalf("GetCodeSize(contractAddr) = %d, want %d", got, len(bigCode))
		}
		if got := freshSDB.GetCodeSize(emptyContractAddr); got != 0 {
			t.Fatalf("GetCodeSize(emptyContractAddr) = %d, want 0", got)
		}
	}
	if reads := counted.codeGets.Load(); reads != 0 {
		t.Fatalf("GetCodeSize issued %d Pebble state-code reads, want 0 (resolved purely from .cidx)", reads)
	}

	// Now execute full TVM under Proposal 102 (OptimizeStorage=true, ProtectLegacyStorageReads=true)
	// and verify EXTCODESIZE + EXTCODEHASH semantics remain 100% preserved!
	cfg := vm.TVMConfig{
		Constantinople:            true,
		Istanbul:                  true,
		OptimizeStorage:           true,
		ProtectLegacyStorageReads: true,
		StorageAliasCheck:         true,
	}
	tvmExec := vm.NewTVM(freshSDB, nil, callerAddr, 1, 1000, common.Address{}, 1, cfg)
	if _, _, err := tvmExec.Call(callerAddr, probeContractAddr, nil, 2_000_000, 0); err != nil {
		t.Fatalf("TVM Call failed: %v", err)
	}

	optReader := &state.TVMStorage{Optimize: true, ProtectLegacyReads: true}
	slot0, _, _, err := optReader.Read(freshSDB, probeContractAddr, common.Hash{31: 0x00})
	if err != nil {
		t.Fatal(err)
	}
	wantSlot0 := common.Hash{}
	binary.BigEndian.PutUint64(wantSlot0[24:], uint64(len(bigCode)))
	if slot0 != wantSlot0 {
		t.Fatalf("TVM EXTCODESIZE(contractAddr) = %x, want %x", slot0, wantSlot0)
	}
	if slot1, _, _, err := optReader.Read(freshSDB, probeContractAddr, common.Hash{31: 0x01}); err != nil || slot1 != (common.Hash{}) {
		t.Fatalf("TVM EXTCODESIZE(emptyContractAddr) = %x (err=%v), want 0", slot1, err)
	}
	if slot2, _, _, err := optReader.Read(freshSDB, probeContractAddr, common.Hash{31: 0x02}); err != nil || slot2 != common.Keccak256(nil) {
		t.Fatalf("TVM EXTCODEHASH(emptyContractAddr) = %x (err=%v), want Keccak256(nil)=%x", slot2, err, common.Keccak256(nil))
	}
	// CRITICAL PROPOSAL 102 GUARD: emptyContractAddr's SmartContract.CodeHash MUST remain empty (un-cached)!
	meta := freshSDB.GetContract(emptyContractAddr)
	if meta == nil {
		t.Fatal("missing emptyContractAddr metadata")
	}
	if len(meta.GetCodeHash()) != 0 {
		t.Fatalf("Proposal 102 violation: empty-code contract persisted SmartContract.CodeHash = %x", meta.GetCodeHash())
	}
	rt, exists := freshSDB.ContractRuntime(emptyContractAddr)
	if !exists || rt.HasCodeHash {
		t.Fatalf("Proposal 102 violation: ContractRuntime.HasCodeHash = %t (exists=%t), want false", rt.HasCodeHash, exists)
	}
	// And bigCode STILL was never read from Pebble because probeContract only ran EXTCODESIZE on contractAddr!
	if bigReads := counted.countForHash(bigHash); bigReads != 0 {
		t.Fatalf("Pebble state-code reads for bigHash during TVM EXTCODESIZE = %d, want 0", bigReads)
	}
}

func TestCodeSizeIndexConcurrentStress(t *testing.T) {
	idx := rawdb.NewCodeSizeIndex(256)
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				var h common.Hash
				binary.LittleEndian.PutUint64(h[0:8], uint64(worker*1000+i+1)*0x9e3779b97f4a7c15)
				binary.LittleEndian.PutUint64(h[8:16], uint64(i+1))
				want := uint32(worker*1000 + i + 1)
				idx.Put(h, want)
				if got, ok := idx.Lookup(h); !ok || got != want {
					t.Errorf("concurrent Lookup mismatch: got (%d, %t), want (%d, true)", got, ok, want)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

var benchCodeSizeSink int

func BenchmarkCodeSizeIndexLookup(b *testing.B) {
	idx := rawdb.NewCodeSizeIndex(65536)
	const n = 16384
	hashes := make([]common.Hash, n)
	for i := 0; i < n; i++ {
		var h common.Hash
		binary.LittleEndian.PutUint64(h[0:8], uint64(i+1)*0x9e3779b97f4a7c15)
		binary.LittleEndian.PutUint64(h[8:16], uint64(i+1)*0xbf58476d1ce4e5b9)
		hashes[i] = h
		idx.Put(h, uint32(1024+(i%16384)))
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sum uint32
	for i := 0; i < b.N; i++ {
		sz, _ := idx.Lookup(hashes[i&(n-1)])
		sum += sz
	}
	benchCodeSizeSink = int(sum)
}

func BenchmarkStateDBGetCodeSizeCidxHit(b *testing.B) {
	pebbleDisk, err := rawdb.NewPebbleDB(b.TempDir(), 16, 16)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = pebbleDisk.Close() }()

	cidx := rawdb.NewCodeSizeIndex(1024)
	wrapped := rawdb.WrapStoreWithCodeSizeIndex(pebbleDisk, cidx)
	db := state.NewDatabaseWithConfig(rawdb.WrapKeyValueStore(wrapped), state.DatabaseConfig{
		CodeCacheSizeBytes: 0, // force cold bytecode cache so .cidx does the heavy lifting
	})
	defer func() { _ = db.Close() }()

	addr := common.Address{0x41, 0xaa, 0xbb}
	bigCode, _ := makeTestBytecode(99, 24000)
	setup, err := state.New(common.Hash{}, db)
	if err != nil {
		b.Fatal(err)
	}
	setup.CreateAccount(addr, corepb.AccountType_Contract)
	setup.SetCode(addr, bigCode)
	root, err := setup.Commit()
	if err != nil {
		b.Fatal(err)
	}

	sdb, err := state.New(root, db)
	if err != nil {
		b.Fatal(err)
	}
	// Warm the account envelope hydration once so steady-state EXTCODESIZE is measured.
	if got := sdb.GetCodeSize(addr); got != len(bigCode) {
		b.Fatalf("GetCodeSize = %d, want %d", got, len(bigCode))
	}
	b.ReportAllocs()
	b.ResetTimer()
	total := 0
	for i := 0; i < b.N; i++ {
		total += sdb.GetCodeSize(addr)
	}
	benchCodeSizeSink = total
}

func BenchmarkStateDBGetCodeSizeColdPebbleDecodeVsCidx(b *testing.B) {
	pebbleDisk, err := rawdb.NewPebbleDB(b.TempDir(), 16, 16)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = pebbleDisk.Close() }()

	const numContracts = 256
	addrs := make([]common.Address, numContracts)
	hashes := make([]common.Hash, numContracts)
	cidx := rawdb.NewCodeSizeIndex(numContracts * 2)
	wrapped := rawdb.WrapStoreWithCodeSizeIndex(pebbleDisk, cidx)
	db := state.NewDatabaseWithConfig(rawdb.WrapKeyValueStore(wrapped), state.DatabaseConfig{
		CodeCacheSizeBytes: 0,
	})
	defer func() { _ = db.Close() }()

	setup, err := state.New(common.Hash{}, db)
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < numContracts; i++ {
		var addr common.Address
		addr[0] = 0x41
		binary.BigEndian.PutUint32(addr[17:], uint32(i+1))
		code, h := makeTestBytecode(uint32(i+100), 20480) // 20 KiB bytecode per contract
		addrs[i] = addr
		hashes[i] = h
		setup.CreateAccount(addr, corepb.AccountType_Contract)
		setup.SetCode(addr, code)
	}
	root, err := setup.Commit()
	if err != nil {
		b.Fatal(err)
	}
	if err := pebbleDisk.Compact(nil, nil); err != nil {
		b.Fatal(err)
	}

	b.Run("pebble_full_bytecode_read", func(b *testing.B) {
		b.ReportAllocs()
		total := 0
		for i := 0; i < b.N; i++ {
			code := rawdb.ReadStateCode(pebbleDisk, hashes[i&(numContracts-1)])
			total += len(code)
		}
		benchCodeSizeSink = total
	})

	b.Run("statedb_cidx_getcodesize", func(b *testing.B) {
		sdb, err := state.New(root, db)
		if err != nil {
			b.Fatal(err)
		}
		for i := 0; i < numContracts; i++ {
			_ = sdb.GetCodeSize(addrs[i])
		}
		b.ReportAllocs()
		b.ResetTimer()
		total := 0
		for i := 0; i < b.N; i++ {
			total += sdb.GetCodeSize(addrs[i&(numContracts-1)])
		}
		benchCodeSizeSink = total
	})
}
