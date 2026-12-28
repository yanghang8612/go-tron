package rawdb

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
)

func makeCanonicalBlockID(num uint64, variant byte) common.Hash {
	var h common.Hash
	binary.BigEndian.PutUint64(h[:8], num)
	h[8] = variant
	h[31] = 0xAA
	return h
}

func encodeTestBlockNum(num uint64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], num)
	return buf[:]
}

func seedHotBlockPrefixes(t *testing.T, db ethdb.KeyValueWriter, num uint64, blockID common.Hash) {
	t.Helper()
	if err := db.Put(blockKey(num), []byte("body")); err != nil {
		t.Fatal(err)
	}
	if err := db.Put(txInfoBlockKey(num), []byte("txinfo")); err != nil {
		t.Fatal(err)
	}
	if err := db.Put(blockHashKey(blockID.Bytes()), encodeTestBlockNum(num)); err != nil {
		t.Fatal(err)
	}
	var root common.Hash
	binary.BigEndian.PutUint64(root[:8], num+1000)
	if err := db.Put(blockStateRootKey(blockID.Bytes()), root[:]); err != nil {
		t.Fatal(err)
	}
}

type recordedRangeDelete struct {
	start []byte
	end   []byte
}

type o1RangeCountingBatch struct {
	ethdb.Batch
	store *o1RangeCountingStore
}

func (b *o1RangeCountingBatch) Delete(key []byte) error {
	b.store.pointDeletes++
	return b.Batch.Delete(key)
}

func (b *o1RangeCountingBatch) DeleteRange(start, end []byte) error {
	b.store.rangeDeletes = append(b.store.rangeDeletes, recordedRangeDelete{
		start: bytes.Clone(start),
		end:   bytes.Clone(end),
	})
	return nil
}

func (b *o1RangeCountingBatch) Write() error {
	b.store.batchWrites++
	return b.Batch.Write()
}

type o1RangeCountingStore struct {
	ethdb.KeyValueStore
	rangeDeletes []recordedRangeDelete
	pointDeletes int
	batchWrites  int
}

type o1ErrTooManyKeysBatch struct {
	ethdb.Batch
}

func (b *o1ErrTooManyKeysBatch) DeleteRange(start, end []byte) error {
	return ethdb.ErrTooManyKeys
}

type o1ErrTooManyKeysStore struct {
	ethdb.KeyValueStore
}

func (s *o1ErrTooManyKeysStore) NewBatch() ethdb.Batch {
	return &o1ErrTooManyKeysBatch{Batch: s.KeyValueStore.NewBatch()}
}

func (s *o1RangeCountingStore) NewBatch() ethdb.Batch {
	return &o1RangeCountingBatch{Batch: s.KeyValueStore.NewBatch(), store: s}
}

func TestDeleteFrozenBlockRangeO1_FourRangeDeletesAtomic(t *testing.T) {
	mem := NewMemoryDatabase()
	store := &o1RangeCountingStore{
		KeyValueStore: mem,
	}

	const lo, hi, target = uint64(65536), uint64(131071), uint64(131071)
	stageHash := makeCanonicalBlockID(target, 1)

	if err := DeleteFrozenBlockRangeO1(store, lo, hi, target, stageHash); err != nil {
		t.Fatalf("DeleteFrozenBlockRangeO1: %v", err)
	}

	if store.pointDeletes != 0 {
		t.Fatalf("pointDeletes = %d, want 0 (must use O(1) DeleteRange only)", store.pointDeletes)
	}
	if store.batchWrites != 1 {
		t.Fatalf("batchWrites = %d, want 1 atomic batch write", store.batchWrites)
	}
	if len(store.rangeDeletes) != 4 {
		t.Fatalf("rangeDeletes = %d, want exact 4 (b-, tib-, bh-, bsr-)", len(store.rangeDeletes))
	}

	wantRanges := [4][2][]byte{
		{blockKey(lo), blockKey(hi + 1)},
		{txInfoBlockKey(lo), txInfoBlockKey(hi + 1)},
		{append(append([]byte(nil), blockHashPrefix...), encodeTestBlockNum(lo)...), append(append([]byte(nil), blockHashPrefix...), encodeTestBlockNum(hi+1)...)},
		{append(append([]byte(nil), blockStateRootPrefix...), encodeTestBlockNum(lo)...), append(append([]byte(nil), blockStateRootPrefix...), encodeTestBlockNum(hi+1)...)},
	}
	for i, want := range wantRanges {
		got := store.rangeDeletes[i]
		if !bytes.Equal(got.start, want[0]) || !bytes.Equal(got.end, want[1]) {
			t.Fatalf("range[%d] = [%x, %x), want [%x, %x)", i, got.start, got.end, want[0], want[1])
		}
	}

	for _, stage := range []StageID{StageChainFreezer, StageChainFreezerStateRootPrune, StageChainFreezerBlockHashPrune} {
		row, ok, err := ReadStageProgressRow(mem, stage)
		if err != nil || !ok {
			t.Fatalf("ReadStageProgressRow(%s): ok=%v err=%v", stage, ok, err)
		}
		if row.BlockNum != target || !row.HasBlockHash || row.BlockHash != stageHash {
			t.Fatalf("stage %s = (%d, %v, %x), want (%d, true, %x)", stage, row.BlockNum, row.HasBlockHash, row.BlockHash, target, stageHash)
		}
	}
}

func TestDeleteFrozenBlockRangeO1_PebbleRealEndToEnd(t *testing.T) {
	pdb, err := pebbledb.New(t.TempDir(), 16, 64, "o1test", false, pebbledb.Options{})
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}
	defer pdb.Close()

	// Seed blocks 0..15 plus middle segment boundaries 65535..65537 & 131071..131072.
	// Also seed an orphan BlockID at block 5 (same BE64(5) prefix, different hash tail)
	// and an unrelated key to prove zero cross-prefix collateral damage.
	heights := []uint64{0, 1, 2, 5, 10, 11, 15, 65535, 65536, 65537, 131071, 131072}
	canonicalIDs := make(map[uint64]common.Hash, len(heights))
	for _, h := range heights {
		id := makeCanonicalBlockID(h, 1)
		canonicalIDs[h] = id
		seedHotBlockPrefixes(t, pdb, h, id)
	}
	orphan5 := makeCanonicalBlockID(5, 2)
	if err := pdb.Put(blockHashKey(orphan5.Bytes()), encodeTestBlockNum(5)); err != nil {
		t.Fatal(err)
	}
	if err := pdb.Put(blockStateRootKey(orphan5.Bytes()), make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	sentinelKey := []byte("account-sentinel-must-survive")
	if err := pdb.Put(sentinelKey, []byte("ok")); err != nil {
		t.Fatal(err)
	}

	assertExists := func(num uint64, id common.Hash, want bool) {
		t.Helper()
		for name, key := range map[string][]byte{
			"b-":   blockKey(num),
			"tib-": txInfoBlockKey(num),
			"bh-":  blockHashKey(id.Bytes()),
			"bsr-": blockStateRootKey(id.Bytes()),
		} {
			has, err := pdb.Has(key)
			if err != nil {
				t.Fatalf("Has(%s %d): %v", name, num, err)
			}
			if has != want {
				t.Fatalf("key %s block=%d exists=%v, want %v", name, num, has, want)
			}
		}
	}

	// 1) Delete [1, 10] -> MUST preserve genesis #0 AND blocks >= 11, and delete canonical + orphan #5.
	if err := DeleteFrozenBlockRangeO1(pdb, 1, 10, 10, canonicalIDs[10]); err != nil {
		t.Fatalf("DeleteFrozenBlockRangeO1(1,10): %v", err)
	}
	assertExists(0, canonicalIDs[0], true) // Genesis #0 preserved!
	for _, h := range []uint64{1, 2, 5, 10} {
		assertExists(h, canonicalIDs[h], false)
	}
	if has, _ := pdb.Has(blockHashKey(orphan5.Bytes())); has {
		t.Fatal("orphan block #5 bh- key survived DeleteFrozenBlockRangeO1(1,10)")
	}
	if has, _ := pdb.Has(blockStateRootKey(orphan5.Bytes())); has {
		t.Fatal("orphan block #5 bsr- key survived DeleteFrozenBlockRangeO1(1,10)")
	}
	for _, h := range []uint64{11, 15, 65535, 65536, 65537, 131071, 131072} {
		assertExists(h, canonicalIDs[h], true)
	}

	// 2) Delete [65536, 131071] -> MUST preserve exact boundary neighbors 65535 and 131072.
	if err := DeleteFrozenBlockRangeO1(pdb, 65536, 131071, 131071, canonicalIDs[131071]); err != nil {
		t.Fatalf("DeleteFrozenBlockRangeO1(65536,131071): %v", err)
	}
	assertExists(65535, canonicalIDs[65535], true)
	assertExists(65536, canonicalIDs[65536], false)
	assertExists(65537, canonicalIDs[65537], false)
	assertExists(131071, canonicalIDs[131071], false)
	assertExists(131072, canonicalIDs[131072], true)

	// 3) Full [0, 10] delete removes genesis #0 too while leaving 11+ and unrelated prefix intact.
	if err := DeleteFrozenBlockRangeO1(pdb, 0, 10, 131071, canonicalIDs[131071]); err != nil {
		t.Fatalf("DeleteFrozenBlockRangeO1(0,10): %v", err)
	}
	assertExists(0, canonicalIDs[0], false)
	assertExists(11, canonicalIDs[11], true)
	if has, err := pdb.Has(sentinelKey); err != nil || !has {
		t.Fatalf("unrelated key damaged: has=%v err=%v", has, err)
	}

	for _, stage := range []StageID{StageChainFreezer, StageChainFreezerStateRootPrune, StageChainFreezerBlockHashPrune} {
		row, ok, err := ReadStageProgressRow(pdb, stage)
		if err != nil || !ok || row.BlockNum != 131071 || !row.HasBlockHash || row.BlockHash != canonicalIDs[131071] {
			t.Fatalf("Pebble stage %s = (%+v, ok=%v, err=%v)", stage, row, ok, err)
		}
	}
}

func TestDeleteFrozenBlockRangeO1_MemoryDBFallbackAndValidation(t *testing.T) {
	// Validation fail-closed cases.
	validHash := makeCanonicalBlockID(10, 1)
	if err := DeleteFrozenBlockRangeO1(nil, 0, 10, 10, validHash); err == nil {
		t.Fatal("expected error for nil db")
	}
	mem := NewMemoryDatabase()
	if err := DeleteFrozenBlockRangeO1(mem, 11, 10, 11, makeCanonicalBlockID(11, 1)); err == nil {
		t.Fatal("expected error for inverted range")
	}
	if err := DeleteFrozenBlockRangeO1(mem, 0, 10, 9, makeCanonicalBlockID(9, 1)); err == nil {
		t.Fatal("expected error when stageTarget < hi")
	}
	if err := DeleteFrozenBlockRangeO1(mem, 0, 10, 10, common.Hash{}); err == nil {
		t.Fatal("expected error for zero stageHash")
	}
	if err := DeleteFrozenBlockRangeO1(mem, 0, 10, 10, makeCanonicalBlockID(99, 1)); err == nil {
		t.Fatal("expected error for non-matching stageHash height prefix")
	}

	// MaxUint64 upper bound safety (must not wrap to 0).
	bsrStart, bsrLimit := BlockStateRootRangeBounds(100, math.MaxUint64)
	if !bytes.Equal(bsrStart, append(append([]byte(nil), blockStateRootPrefix...), encodeTestBlockNum(100)...)) {
		t.Fatalf("unexpected bsrStart: %x", bsrStart)
	}
	if !bytes.Equal(bsrLimit, prefixUpperBound(blockStateRootPrefix)) {
		t.Fatalf("unexpected bsrLimit for MaxUint64: %x", bsrLimit)
	}

	// Fallback: Batch.DeleteRange returns ErrTooManyKeys -> resets batch and
	// deletes exact [1, 5] via iterator batch, keeping #0 and #6 intact.
	noRange := &o1ErrTooManyKeysStore{KeyValueStore: mem}
	ids := make(map[uint64]common.Hash)
	for h := uint64(0); h <= 6; h++ {
		ids[h] = makeCanonicalBlockID(h, 1)
		seedHotBlockPrefixes(t, mem, h, ids[h])
	}
	if err := DeleteFrozenBlockRangeO1(noRange, 1, 5, 5, ids[5]); err != nil {
		t.Fatalf("ErrTooManyKeys iterator fallback failed: %v", err)
	}
	for h := uint64(0); h <= 6; h++ {
		want := h == 0 || h == 6
		for _, k := range [][]byte{blockKey(h), txInfoBlockKey(h), blockHashKey(ids[h].Bytes()), blockStateRootKey(ids[h].Bytes())} {
			has, err := mem.Has(k)
			if err != nil {
				t.Fatal(err)
			}
			if has != want {
				t.Fatalf("iterator fallback block=%d key=%x has=%v, want %v", h, k, has, want)
			}
		}
	}
	for _, stage := range []StageID{StageChainFreezer, StageChainFreezerStateRootPrune, StageChainFreezerBlockHashPrune} {
		row, ok, err := ReadStageProgressRow(mem, stage)
		if err != nil || !ok || row.BlockNum != 5 || !row.HasBlockHash || row.BlockHash != ids[5] {
			t.Fatalf("iterator fallback stage %s = (%+v, ok=%v, err=%v)", stage, row, ok, err)
		}
	}

	// MemoryDB native Batch.DeleteRange path also deletes [0, 6] cleanly.
	if err := DeleteFrozenBlockRangeO1(mem, 0, 6, 6, ids[6]); err != nil {
		t.Fatalf("memorydb native DeleteRange failed: %v", err)
	}
	for h := uint64(0); h <= 6; h++ {
		for _, k := range [][]byte{blockKey(h), txInfoBlockKey(h), blockHashKey(ids[h].Bytes()), blockStateRootKey(ids[h].Bytes())} {
			has, err := mem.Has(k)
			if err != nil {
				t.Fatal(err)
			}
			if has {
				t.Fatalf("memorydb native DeleteRange left block=%d key=%x", h, k)
			}
		}
	}
}

func TestDeleteFrozenBlockRangeO1_PebbleIteratorFallback(t *testing.T) {
	pdb, err := pebbledb.New(t.TempDir(), 16, 64, "o1pebblefallback", false, pebbledb.Options{})
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}
	defer pdb.Close()

	ids := make(map[uint64]common.Hash)
	for h := uint64(0); h <= 10; h++ {
		ids[h] = makeCanonicalBlockID(h, 1)
		seedHotBlockPrefixes(t, pdb, h, ids[h])
	}
	orphan5 := makeCanonicalBlockID(5, 2)
	if err := pdb.Put(blockHashKey(orphan5.Bytes()), encodeTestBlockNum(5)); err != nil {
		t.Fatal(err)
	}
	if err := pdb.Put(blockStateRootKey(orphan5.Bytes()), make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	sentinel := []byte("unrelated-sentinel-key")
	if err := pdb.Put(sentinel, []byte("keep")); err != nil {
		t.Fatal(err)
	}

	// Force iterator fallback on real Pebble (verifying NewIterator(r.prefix, loBuf[:])
	// seeks accurately to r.prefix || BE64(lo) without double-prefixing).
	noRange := &o1ErrTooManyKeysStore{KeyValueStore: pdb}
	if err := DeleteFrozenBlockRangeO1(noRange, 1, 5, 5, ids[5]); err != nil {
		t.Fatalf("DeleteFrozenBlockRangeO1 pebble fallback: %v", err)
	}
	for h := uint64(0); h <= 10; h++ {
		want := h == 0 || h > 5
		for _, k := range [][]byte{blockKey(h), txInfoBlockKey(h), blockHashKey(ids[h].Bytes()), blockStateRootKey(ids[h].Bytes())} {
			has, err := pdb.Has(k)
			if err != nil {
				t.Fatal(err)
			}
			if has != want {
				t.Fatalf("pebble fallback block=%d key=%x has=%v, want %v", h, k, has, want)
			}
		}
	}
	if has, _ := pdb.Has(blockHashKey(orphan5.Bytes())); has {
		t.Fatal("orphan block #5 bh- survived pebble iterator fallback")
	}
	if has, _ := pdb.Has(blockStateRootKey(orphan5.Bytes())); has {
		t.Fatal("orphan block #5 bsr- survived pebble iterator fallback")
	}
	if has, err := pdb.Has(sentinel); err != nil || !has {
		t.Fatalf("unrelated sentinel damaged: has=%v err=%v", has, err)
	}
}
