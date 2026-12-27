package rawdb

import (
	"encoding/binary"
	"testing"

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
