package rawdb

import (
	"encoding/binary"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/ethdb/memorydb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
)

type stubAncientTxIndexReader struct {
	NoopAncient
	tail uint64
	cov  uint64
}

var _ AncientTransactionIndexReader = stubAncientTxIndexReader{}

func (s stubAncientTxIndexReader) TransactionIndexCoverage() uint64 { return s.cov }
func (s stubAncientTxIndexReader) TransactionIndexTail() uint64     { return s.tail }
func (s stubAncientTxIndexReader) TransactionIndexCandidates([32]byte) ([]uint64, error) {
	return nil, nil
}

func TestFallbackAncientReaderCoverageAndTailZeroAllocs(t *testing.T) {
	r := fallbackAncientReader{
		readers: []AncientReader{
			stubAncientTxIndexReader{tail: 100, cov: 500},
			stubAncientTxIndexReader{tail: 400, cov: 900},
			stubAncientTxIndexReader{tail: 50, cov: 120},
		},
	}
	if got := r.TransactionIndexCoverage(); got != 900 {
		t.Fatalf("TransactionIndexCoverage = %d, want 900", got)
	}
	if got := r.TransactionIndexTail(); got != 50 {
		t.Fatalf("TransactionIndexTail = %d, want 50", got)
	}

	covAllocs := testing.AllocsPerRun(100, func() {
		if r.TransactionIndexCoverage() != 900 {
			t.Fatal("unexpected coverage")
		}
	})
	if covAllocs != 0 {
		t.Fatalf("TransactionIndexCoverage allocated %.1f times, want 0", covAllocs)
	}
	tailAllocs := testing.AllocsPerRun(100, func() {
		if r.TransactionIndexTail() != 50 {
			t.Fatal("unexpected tail")
		}
	})
	if tailAllocs != 0 {
		t.Fatalf("TransactionIndexTail allocated %.1f times, want 0", tailAllocs)
	}
}

func TestDerivedIndexCollectorPutTransactionIndexZeroAllocs(t *testing.T) {
	dic, err := NewDerivedIndexCollector(etl.Options{TempDir: t.TempDir(), BufferLimit: 1 << 20})
	if err != nil {
		t.Fatalf("NewDerivedIndexCollector: %v", err)
	}
	defer dic.Close()

	var h common.Hash
	h[0] = 0xde
	h[31] = 0xad
	if err := dic.PutTransactionIndex(h[:], 123456); err != nil {
		t.Fatalf("PutTransactionIndex: %v", err)
	}

	mem := memorydb.New()
	if _, err := dic.Load(mem); err != nil {
		t.Fatalf("Load: %v", err)
	}
	got, ok, err := ReadHotTransactionIndexStrict(mem, h[:])
	if err != nil || !ok || got != 123456 {
		t.Fatalf("ReadHotTransactionIndexStrict = (%d, %v, %v), want (123456, true, nil)", got, ok, err)
	}

	// Steady-state per-entry allocations inside a pre-warmed collector arena.
	dic2, err := NewDerivedIndexCollector(etl.Options{TempDir: t.TempDir(), BufferLimit: 4 << 20})
	if err != nil {
		t.Fatalf("NewDerivedIndexCollector #2: %v", err)
	}
	defer dic2.Close()
	for i := 0; i < 64; i++ {
		h[1] = byte(i)
		if err := dic2.PutTransactionIndex(h[:], uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	allocs := testing.AllocsPerRun(20, func() {
		h[2]++
		if err := dic2.PutTransactionIndex(h[:], 999); err != nil {
			t.Fatal(err)
		}
	})
	if allocs > 0.5 {
		t.Fatalf("DerivedIndexCollector.PutTransactionIndex allocated %.2f times/op, want 0", allocs)
	}
}

func TestPrefixedHash8ReaderParityAndAllocs(t *testing.T) {
	dir := t.TempDir()
	pdb, err := pebbledb.New(dir, 16, 64, "test", false, pebbledb.Options{})
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}
	defer pdb.Close()

	var _ pointread.PrefixedHash8Reader = pdb
	hotHist := NewDirectHistoryStore(pdb, memorydb.New())
	var _ pointread.PrefixedHash8Reader = hotHist
	cdb := NewChainDB(hotHist, NoopAncient{})
	var _ pointread.PrefixedHash8Reader = cdb

	var present, missing, malformed common.Hash
	present[0] = 0x11
	missing[0] = 0x22
	malformed[0] = 0x33

	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], 77777)
	if err := pdb.Put(txKey(present[:]), encoded[:]); err != nil {
		t.Fatalf("Put present: %v", err)
	}
	if err := pdb.Put(txKey(malformed[:]), []byte{1, 2, 3}); err != nil {
		t.Fatalf("Put malformed: %v", err)
	}

	for name, reader := range map[string]*ChainDB{
		"direct_pebble": NewChainDB(pdb, NoopAncient{}),
		"direct_hist":   cdb,
	} {
		num, ok, err := ReadHotTransactionIndexStrict(reader, present[:])
		if err != nil || !ok || num != 77777 {
			t.Fatalf("%s present = (%d, %v, %v), want (77777, true, nil)", name, num, ok, err)
		}
		num, ok, err = ReadHotTransactionIndexStrict(reader, missing[:])
		if err != nil || ok || num != 0 {
			t.Fatalf("%s missing = (%d, %v, %v), want (0, false, nil)", name, num, ok, err)
		}
		if _, _, err := ReadHotTransactionIndexStrict(reader, malformed[:]); err == nil {
			t.Fatalf("%s malformed: expected error, got nil", name)
		}
	}

	// Warm pool and verify key/value path allocates 0 times on Pebble hit/miss.
	_, _, _ = ReadHotTransactionIndexStrict(cdb, present[:])
	_, _, _ = ReadHotTransactionIndexStrict(cdb, missing[:])
	missAllocs := testing.AllocsPerRun(50, func() {
		_, ok, err := ReadHotTransactionIndexStrict(cdb, missing[:])
		if err != nil || ok {
			t.Fatalf("unexpected miss result: ok=%v err=%v", ok, err)
		}
	})
	if missAllocs > 1 {
		t.Fatalf("ReadHotTransactionIndexStrict(miss) allocated %.1f times, want <= 1", missAllocs)
	}

	// Non-exclusive prefixes (e.g. exact-match singleton stage-state-history-index
	// extended by 32 bytes -> hot store) must route by full key, not prefix alone.
	histPebble, err := pebbledb.New(t.TempDir(), 16, 64, "test-hist", false, pebbledb.Options{})
	if err != nil {
		t.Fatalf("pebbledb.New hist: %v", err)
	}
	defer histPebble.Close()
	dual := NewDirectHistoryStore(pdb, histPebble)
	nonExclPrefix := stageProgressKey(StageStateHistoryIndex)
	fullNonExclKey := append(append([]byte(nil), nonExclPrefix...), present[:]...)
	var wantVal [8]byte
	binary.BigEndian.PutUint64(wantVal[:], 424242)
	if err := dual.Put(fullNonExclKey, wantVal[:]); err != nil {
		t.Fatalf("dual.Put non-exclusive key: %v", err)
	}
	gotVal, gotLen, gotFound, err := dual.GetPrefixedHash8(nonExclPrefix, present)
	if err != nil || !gotFound || gotLen != 8 || gotVal != wantVal {
		t.Fatalf("DirectHistoryStore.GetPrefixedHash8(non-exclusive) = (%x, %d, %v, %v), want (%x, 8, true, nil)", gotVal, gotLen, gotFound, err, wantVal)
	}
}

type stubPrefixedHash8ViewStore struct {
	ethdb.KeyValueStore
	prefixedCalls int
	viewCalls     int
	fixedVal      [8]byte
	fixedViewVal  []byte
}

func (s *stubPrefixedHash8ViewStore) GetPrefixedHash8(prefix []byte, hash [32]byte) ([8]byte, int, bool, error) {
	s.prefixedCalls++
	return s.fixedVal, 8, true, nil
}

func (s *stubPrefixedHash8ViewStore) View(key []byte, fn func([]byte) error) error {
	s.viewCalls++
	return fn(s.fixedViewVal)
}

func TestPersistentSidecarsPrefixedHash8AndViewZeroAlloc(t *testing.T) {
	// 1. Strict 0-alloc proof on sidecar wrapper forwarding (both .cidx and .sflt).
	idx := NewCodeSizeIndex(64)
	tracker := NewEmptySloadTracker(NewSolidifiedStorageFilter(64, 16), 4)
	stub := &stubPrefixedHash8ViewStore{
		KeyValueStore: memorydb.New(),
		fixedVal:      [8]byte{0, 0, 0, 0, 0, 0, 0x12, 0x34},
		fixedViewVal:  []byte{0xaa, 0xbb, 0xcc, 0xdd},
	}
	wrapped := &codeSizeIndexStore{
		KeyValueStore: &storageFilterStore{
			KeyValueStore: stub,
			tracker:       tracker,
		},
		idx: idx,
	}

	var txHash [32]byte
	txHash[0] = 0x55
	allocs := testing.AllocsPerRun(50, func() {
		got, gotLen, found, err := wrapped.GetPrefixedHash8(txPrefix, txHash)
		if err != nil || !found || gotLen != 8 || got != stub.fixedVal {
			t.Fatalf("wrapped.GetPrefixedHash8 = (%x, %d, %v, %v)", got, gotLen, found, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("wrapped.GetPrefixedHash8 allocated %.2f times/op, want 0", allocs)
	}
	if stub.prefixedCalls == 0 {
		t.Fatal("expected wrapped.GetPrefixedHash8 to reach underlying PrefixedHash8Reader")
	}

	// Verify codeSizeIndexStore.GetPrefixedHash8 still observes stateCodePrefix if ever used.
	var codeHash common.Hash
	codeHash[0] = 0x99
	if _, gotLen, found, err := wrapped.GetPrefixedHash8(stateCodePrefix, codeHash); err != nil || !found || gotLen != 8 {
		t.Fatalf("GetPrefixedHash8(stateCodePrefix) = (%d, %v, %v)", gotLen, found, err)
	}
	if size, ok := idx.Lookup(codeHash); !ok || size != 8 {
		t.Fatalf("expected codeSizeIndex observation via GetPrefixedHash8, got (%d, %v)", size, ok)
	}

	// Non-code View must bypass closure allocation completely (0 allocs/op).
	nonCodeKey := append([]byte("skv-"), make([]byte, 40)...)
	var seenLen int
	cb := func(val []byte) error {
		seenLen = len(val)
		return nil
	}
	viewAllocs := testing.AllocsPerRun(50, func() {
		if err := wrapped.View(nonCodeKey, cb); err != nil {
			t.Fatalf("wrapped.View(non-code): %v", err)
		}
	})
	if viewAllocs != 0 {
		t.Fatalf("wrapped.View(non-code) allocated %.2f times/op, want 0", viewAllocs)
	}
	if seenLen != len(stub.fixedViewVal) {
		t.Fatalf("wrapped.View saw len=%d, want %d", seenLen, len(stub.fixedViewVal))
	}

	// State-code View must still populate CodeSizeIndex.
	var codeHash2 common.Hash
	codeHash2[0] = 0x77
	codeKey := StateCodeKey(codeHash2)
	if err := wrapped.View(codeKey, cb); err != nil {
		t.Fatalf("wrapped.View(code): %v", err)
	}
	if size, ok := idx.Lookup(codeHash2); !ok || size != uint32(len(stub.fixedViewVal)) {
		t.Fatalf("codeSizeIndex after View(code) = (%d, %v), want (%d, true)", size, ok, len(stub.fixedViewVal))
	}

	// 2. End-to-end production stack: Pebble + DirectHistoryStore + EnablePersistentSidecars.
	for _, tc := range []struct {
		name              string
		enableStorageFilt bool
	}{
		{"cidx_only", false},
		{"cidx_and_sflt", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hotDir := t.TempDir()
			pdb, err := pebbledb.New(hotDir, 16, 64, "test-sidecar", false, pebbledb.Options{})
			if err != nil {
				t.Fatalf("pebbledb.New: %v", err)
			}
			defer pdb.Close()

			dhs := NewDirectHistoryStore(pdb, memorydb.New())
			opts := ProductionPersistentSidecarOptions()
			opts.EnableStorageFilter = tc.enableStorageFilt
			_, sidecars := EnablePersistentSidecars(dhs, opts)
			if sidecars != nil {
				defer sidecars.SaveAndClose(dhs)
			}

			if _, ok := dhs.hot.(pointread.PrefixedHash8Reader); !ok {
				t.Fatalf("dhs.hot (%T) does not implement pointread.PrefixedHash8Reader", dhs.hot)
			}

			cdb := NewChainDB(dhs, NoopAncient{})
			var present, missing, malformed common.Hash
			present[0] = 0x41
			missing[0] = 0x42
			malformed[0] = 0x43
			var encoded [8]byte
			binary.BigEndian.PutUint64(encoded[:], 88888)
			if err := dhs.Put(txKey(present[:]), encoded[:]); err != nil {
				t.Fatalf("Put present: %v", err)
			}
			if err := dhs.Put(txKey(malformed[:]), []byte{1, 2}); err != nil {
				t.Fatalf("Put malformed: %v", err)
			}

			num, ok, err := ReadHotTransactionIndexStrict(cdb, present[:])
			if err != nil || !ok || num != 88888 {
				t.Fatalf("present = (%d, %v, %v), want (88888, true, nil)", num, ok, err)
			}
			num, ok, err = ReadHotTransactionIndexStrict(cdb, missing[:])
			if err != nil || ok || num != 0 {
				t.Fatalf("missing = (%d, %v, %v), want (0, false, nil)", num, ok, err)
			}
			if _, _, err := ReadHotTransactionIndexStrict(cdb, malformed[:]); err == nil {
				t.Fatal("malformed: expected error, got nil")
			}

			// Warm Pebble get-iter pool and check hit/miss alloc bounds.
			_, _, _ = ReadHotTransactionIndexStrict(cdb, present[:])
			_, _, _ = ReadHotTransactionIndexStrict(cdb, missing[:])
			hitAllocs := testing.AllocsPerRun(50, func() {
				gotNum, gotOK, gotErr := ReadHotTransactionIndexStrict(cdb, present[:])
				if gotErr != nil || !gotOK || gotNum != 88888 {
					t.Fatalf("unexpected hit: (%d, %v, %v)", gotNum, gotOK, gotErr)
				}
			})
			if hitAllocs > 1 {
				t.Fatalf("ReadHotTransactionIndexStrict(hit) with sidecars allocated %.1f times, want <= 1", hitAllocs)
			}
			missAllocs := testing.AllocsPerRun(50, func() {
				_, gotOK, gotErr := ReadHotTransactionIndexStrict(cdb, missing[:])
				if gotErr != nil || gotOK {
					t.Fatalf("unexpected miss: (%v, %v)", gotOK, gotErr)
				}
			})
			if missAllocs > 1 {
				t.Fatalf("ReadHotTransactionIndexStrict(miss) with sidecars allocated %.1f times, want <= 1", missAllocs)
			}
		})
	}
}
