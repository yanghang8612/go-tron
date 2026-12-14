package rawdb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

type changeSetDecodeCountingDB struct {
	ethdb.KeyValueStore
	changeSetIterCreates atomic.Int64
	changeSetRowReads    atomic.Int64
	changeSetValueReads  atomic.Int64
	changeSetGetCalls    atomic.Int64
}

type changeSetCountingIter struct {
	ethdb.Iterator
	db *changeSetDecodeCountingDB
}

func (it *changeSetCountingIter) Next() bool {
	if !it.Iterator.Next() {
		return false
	}
	if bytes.HasPrefix(it.Iterator.Key(), stateChangeSetPrefix) {
		it.db.changeSetRowReads.Add(1)
	}
	return true
}

func (it *changeSetCountingIter) Value() []byte {
	if bytes.HasPrefix(it.Iterator.Key(), stateChangeSetPrefix) {
		it.db.changeSetValueReads.Add(1)
	}
	return it.Iterator.Value()
}

func (db *changeSetDecodeCountingDB) NewIterator(prefix, start []byte) ethdb.Iterator {
	it := db.KeyValueStore.NewIterator(prefix, start)
	if bytes.HasPrefix(prefix, stateChangeSetPrefix) {
		db.changeSetIterCreates.Add(1)
		return &changeSetCountingIter{Iterator: it, db: db}
	}
	return it
}

func (db *changeSetDecodeCountingDB) Get(key []byte) ([]byte, error) {
	if bytes.HasPrefix(key, stateChangeSetPrefix) {
		db.changeSetGetCalls.Add(1)
	}
	return db.KeyValueStore.Get(key)
}

// TestReadFirstStateDomainChangeSinglePassDecodeAndSemantics covers STORAGE-06:
// verifies 1 packed-block decode per candidate (not 2), SHA-256 hash-collision
// safety, out-of-window skippedTxWindow tracking (solid-posting cache safety),
// and context cancellation.
func TestReadFirstStateDomainChangeSinglePassDecodeAndSemantics(t *testing.T) {
	base := NewMemoryDatabase()
	counter := &changeSetDecodeCountingDB{KeyValueStore: base}

	owner := common.BytesToAddress([]byte{0x41, 0x11, 0x22, 0x33})
	otherOwner := common.BytesToAddress([]byte{0x41, 0x99, 0x88, 0x77})
	key := []byte("slot-target")
	latestKey := StateKVLatestCommitmentKey(owner, 0, kvdomains.ContractStorage, key)
	targetHash := stateChangePostingHash(latestKey)

	writePackedBlock := func(changes []*StateDomainChange) {
		t.Helper()
		if err := WriteStateDomainChangeBlockRows(base, changes); err != nil {
			t.Fatal(err)
		}
		for _, ch := range changes {
			if err := WriteStateDomainChangePostingIndex(base, ch); err != nil {
				t.Fatal(err)
			}
		}
	}

	// Block 10: unrelated change (otherOwner), plus an injected colliding posting
	// pointing targetHash -> block 10 to exercise SHA-256 collision rejection.
	writePackedBlock([]*StateDomainChange{{
		BlockNum:   10,
		TxNum:      100,
		Seq:        1,
		FlatDomain: StateFlatDomainKVLatest,
		Owner:      otherOwner,
		Generation: 0,
		Domain:     kvdomains.ContractStorage,
		Key:        []byte("slot-other"),
		PrevExists: true,
		Prev:       []byte("other-old"),
	}})
	encoded10, err := encodeStateChangePosting([]uint64{10})
	if err != nil {
		t.Fatal(err)
	}
	if err := base.Put(stateChangePostingV4Key(targetHash, 10), encoded10); err != nil {
		t.Fatal(err)
	}

	// Block 12: target key mutated at TxNum=120 (outside window (125, 200]).
	writePackedBlock([]*StateDomainChange{{
		BlockNum:   12,
		TxNum:      120,
		Seq:        1,
		FlatDomain: StateFlatDomainKVLatest,
		Owner:      owner,
		Generation: 0,
		Domain:     kvdomains.ContractStorage,
		Key:        key,
		PrevExists: true,
		Prev:       []byte("old-12"),
	}})

	// Block 15: target key mutated at TxNum=150 (inside window (125, 200]).
	writePackedBlock([]*StateDomainChange{{
		BlockNum:   15,
		TxNum:      150,
		Seq:        1,
		FlatDomain: StateFlatDomainKVLatest,
		Owner:      owner,
		Generation: 0,
		Domain:     kvdomains.ContractStorage,
		Key:        key,
		PrevExists: true,
		Prev:       []byte("old-15"),
	}})

	// Case 1: direct hit in block 15 starting from block 13 -> exactly 1 changeset
	// iterator and 1 physical changeset row/value decode!
	counter.changeSetIterCreates.Store(0)
	counter.changeSetRowReads.Store(0)
	counter.changeSetValueReads.Store(0)
	got, err := ReadFirstStateDomainChangeByKeyBlockRangeContext(
		context.Background(), counter, 13, 20, 125, 200,
		StateFlatDomainKVLatest, owner, 0, kvdomains.ContractStorage, key,
	)
	if err != nil {
		t.Fatalf("direct hit lookup: %v", err)
	}
	if got == nil || got.BlockNum != 15 || got.TxNum != 150 || !bytes.Equal(got.Prev, []byte("old-15")) {
		t.Fatalf("unexpected direct hit result: %+v", got)
	}
	if counter.changeSetIterCreates.Load() != 1 || counter.changeSetRowReads.Load() != 1 || counter.changeSetValueReads.Load() != 1 {
		t.Fatalf("direct hit counts: iters=%d rows=%d values=%d, want 1/1/1",
			counter.changeSetIterCreates.Load(), counter.changeSetRowReads.Load(), counter.changeSetValueReads.Load())
	}

	// Case 2: scan starting from block 5 traverses:
	//   - block 10 (hash collision -> 1 physical row decode, rejected)
	//   - block 12 (key match outside tx window (125, 200] -> 1 physical row decode, skippedTxWindow=true)
	//   - block 15 (key match inside tx window -> 1 physical row decode, returned)
	// Total = 3 physical row decodes (was 5 before STORAGE-06).
	counter.changeSetIterCreates.Store(0)
	counter.changeSetRowReads.Store(0)
	counter.changeSetValueReads.Store(0)
	got2, err := ReadFirstStateDomainChangeByKeyBlockRangeContext(
		context.Background(), counter, 5, 20, 125, 200,
		StateFlatDomainKVLatest, owner, 0, kvdomains.ContractStorage, key,
	)
	if err != nil {
		t.Fatalf("collision+window lookup: %v", err)
	}
	if got2 == nil || got2.BlockNum != 15 || got2.TxNum != 150 {
		t.Fatalf("unexpected collision+window result: %+v", got2)
	}
	if counter.changeSetIterCreates.Load() != 3 || counter.changeSetRowReads.Load() != 3 || counter.changeSetValueReads.Load() != 3 {
		t.Fatalf("collision+window counts: iters=%d rows=%d values=%d, want 3/3/3",
			counter.changeSetIterCreates.Load(), counter.changeSetRowReads.Load(), counter.changeSetValueReads.Load())
	}

	// Case 3: skippedTxWindow must be reported true so solid-posting cache does
	// not record a window-filtered miss/hit as valid for other tx windows.
	found, skipped, err := firstStateDomainChangeInPostingRangeContext(
		context.Background(), counter, latestKey, 11, 20, 125, 200,
		StateFlatDomainKVLatest, owner, 0, kvdomains.ContractStorage, key,
	)
	if err != nil || found == nil || found.BlockNum != 15 || !skipped {
		t.Fatalf("firstStateDomainChangeInPostingRangeContext = (%+v, skipped=%v, err=%v), want block 15 / skipped=true", found, skipped, err)
	}

	// Case 4: indexed standalone repaired row (seq > 0) alongside a packed seq=0
	// block row in block 18 is decoded once per physical row (2 rows total: 1 packed
	// + 1 repaired, instead of 4 before STORAGE-06) and returns the repaired value.
	repairedKey := []byte("slot-repaired")
	writePackedBlock([]*StateDomainChange{{
		BlockNum:   18,
		TxNum:      180,
		Seq:        1,
		FlatDomain: StateFlatDomainKVLatest,
		Owner:      otherOwner,
		Generation: 0,
		Domain:     kvdomains.ContractStorage,
		Key:        []byte("slot-unrelated-18"),
		PrevExists: true,
		Prev:       []byte("unrelated-18"),
	}})
	if err := WriteStateDomainChange(base, &StateDomainChange{
		BlockNum:   18,
		TxNum:      185,
		Seq:        7,
		FlatDomain: StateFlatDomainKVLatest,
		Owner:      owner,
		Generation: 0,
		Domain:     kvdomains.ContractStorage,
		Key:        repairedKey,
		PrevExists: true,
		Prev:       []byte("repaired-prev-18"),
	}); err != nil {
		t.Fatalf("WriteStateDomainChange repaired row: %v", err)
	}
	counter.changeSetIterCreates.Store(0)
	counter.changeSetRowReads.Store(0)
	counter.changeSetValueReads.Store(0)
	gotRepaired, err := ReadFirstStateDomainChangeByKeyBlockRangeContext(
		context.Background(), counter, 17, 20, 170, 200,
		StateFlatDomainKVLatest, owner, 0, kvdomains.ContractStorage, repairedKey,
	)
	if err != nil {
		t.Fatalf("repaired row lookup: %v", err)
	}
	if gotRepaired == nil || gotRepaired.BlockNum != 18 || gotRepaired.Seq != 7 || !bytes.Equal(gotRepaired.Prev, []byte("repaired-prev-18")) {
		t.Fatalf("unexpected repaired row result: %+v", gotRepaired)
	}
	if counter.changeSetIterCreates.Load() != 1 || counter.changeSetRowReads.Load() != 2 || counter.changeSetValueReads.Load() != 2 {
		t.Fatalf("repaired row counts: iters=%d rows=%d values=%d, want 1/2/2",
			counter.changeSetIterCreates.Load(), counter.changeSetRowReads.Load(), counter.changeSetValueReads.Load())
	}

	// Case 4b: standalone repair row REPLACING an existing packed sequence
	// (accessors_state_changeset.go:940-945) overrides packed Seq=1 with repaired
	// Prev bytes and is decoded in a single pass (1 iter, 2 physical rows).
	overrideKey := []byte("slot-repaired-override")
	writePackedBlock([]*StateDomainChange{
		{
			BlockNum:   19,
			TxNum:      190,
			Seq:        1,
			FlatDomain: StateFlatDomainKVLatest,
			Owner:      owner,
			Generation: 0,
			Domain:     kvdomains.ContractStorage,
			Key:        overrideKey,
			PrevExists: true,
			Prev:       []byte("stale-packed-19"),
		},
		{
			BlockNum:   19,
			TxNum:      191,
			Seq:        2,
			FlatDomain: StateFlatDomainKVLatest,
			Owner:      otherOwner,
			Generation: 0,
			Domain:     kvdomains.ContractStorage,
			Key:        []byte("slot-other-19"),
			PrevExists: true,
			Prev:       []byte("other-19"),
		},
	})
	if err := WriteStateDomainChange(base, &StateDomainChange{
		BlockNum:   19,
		TxNum:      190,
		Seq:        1,
		FlatDomain: StateFlatDomainKVLatest,
		Owner:      owner,
		Generation: 0,
		Domain:     kvdomains.ContractStorage,
		Key:        overrideKey,
		PrevExists: true,
		Prev:       []byte("repaired-override-19"),
	}); err != nil {
		t.Fatalf("WriteStateDomainChange override row: %v", err)
	}
	counter.changeSetIterCreates.Store(0)
	counter.changeSetRowReads.Store(0)
	counter.changeSetValueReads.Store(0)
	gotOverride, err := ReadFirstStateDomainChangeByKeyBlockRangeContext(
		context.Background(), counter, 18, 19, 180, 200,
		StateFlatDomainKVLatest, owner, 0, kvdomains.ContractStorage, overrideKey,
	)
	if err != nil {
		t.Fatalf("repaired override lookup: %v", err)
	}
	if gotOverride == nil || gotOverride.BlockNum != 19 || gotOverride.Seq != 1 || !bytes.Equal(gotOverride.Prev, []byte("repaired-override-19")) {
		t.Fatalf("unexpected repaired override result: %+v", gotOverride)
	}
	if counter.changeSetIterCreates.Load() != 1 || counter.changeSetRowReads.Load() != 2 || counter.changeSetValueReads.Load() != 2 {
		t.Fatalf("repaired override counts: iters=%d rows=%d values=%d, want 1/2/2",
			counter.changeSetIterCreates.Load(), counter.changeSetRowReads.Load(), counter.changeSetValueReads.Load())
	}

	// Case 4c: standalone repair row replacing packed Seq=1 with a different key
	// suppresses the stale packed entry in a single scan pass.
	removedKey := []byte("slot-repaired-away")
	writePackedBlock([]*StateDomainChange{{
		BlockNum:   20,
		TxNum:      200,
		Seq:        1,
		FlatDomain: StateFlatDomainKVLatest,
		Owner:      owner,
		Generation: 0,
		Domain:     kvdomains.ContractStorage,
		Key:        removedKey,
		PrevExists: true,
		Prev:       []byte("stale-removed-20"),
	}})
	if err := WriteStateDomainChange(base, &StateDomainChange{
		BlockNum:   20,
		TxNum:      200,
		Seq:        1,
		FlatDomain: StateFlatDomainKVLatest,
		Owner:      otherOwner,
		Generation: 0,
		Domain:     kvdomains.ContractStorage,
		Key:        []byte("slot-replacement-20"),
		PrevExists: true,
		Prev:       []byte("replacement-20"),
	}); err != nil {
		t.Fatalf("WriteStateDomainChange replacement row: %v", err)
	}
	counter.changeSetIterCreates.Store(0)
	counter.changeSetRowReads.Store(0)
	counter.changeSetValueReads.Store(0)
	gotRemoved, err := ReadFirstStateDomainChangeByKeyBlockRangeContext(
		context.Background(), counter, 19, 20, 190, 210,
		StateFlatDomainKVLatest, owner, 0, kvdomains.ContractStorage, removedKey,
	)
	if err != nil {
		t.Fatalf("repaired-away lookup: %v", err)
	}
	if gotRemoved != nil {
		t.Fatalf("expected nil after packed Seq=1 replaced by another key, got %+v", gotRemoved)
	}
	if counter.changeSetIterCreates.Load() != 1 || counter.changeSetRowReads.Load() != 2 || counter.changeSetValueReads.Load() != 2 {
		t.Fatalf("repaired-away counts: iters=%d rows=%d values=%d, want 1/2/2",
			counter.changeSetIterCreates.Load(), counter.changeSetRowReads.Load(), counter.changeSetValueReads.Load())
	}

	// Case 5: context cancellation fails immediately.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ReadFirstStateDomainChangeByKeyBlockRangeContext(
		ctx, counter, 5, 20, 125, 200,
		StateFlatDomainKVLatest, owner, 0, kvdomains.ContractStorage, key,
	); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled lookup err = %v, want context.Canceled", err)
	}
}

func BenchmarkReadFirstStateDomainChange(b *testing.B) {
	db := NewMemoryDatabase()
	owner := common.BytesToAddress([]byte{0x41, 0xaa, 0xbb, 0xcc})
	targetKey := []byte("bench-slot-0")

	// Write a realistic packed block with 64 changes including the target key.
	changes := make([]*StateDomainChange, 0, 64)
	for i := 0; i < 64; i++ {
		k := []byte{byte(i), 's', 'l', 'o', 't'}
		if i == 32 {
			k = targetKey
		}
		changes = append(changes, &StateDomainChange{
			BlockNum:   100,
			TxNum:      uint64(1000 + i),
			Seq:        uint64(i + 1),
			FlatDomain: StateFlatDomainKVLatest,
			Owner:      owner,
			Generation: 0,
			Domain:     kvdomains.ContractStorage,
			Key:        k,
			PrevExists: true,
			Prev:       bytes.Repeat([]byte{byte(i)}, 32),
		})
	}
	if err := WriteStateDomainChangeBlockRows(db, changes); err != nil {
		b.Fatal(err)
	}
	for _, ch := range changes {
		if err := WriteStateDomainChangePostingIndex(db, ch); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, err := ReadFirstStateDomainChangeByKeyBlockRangeContext(
			context.Background(), db, 50, 200, 500, 2000,
			StateFlatDomainKVLatest, owner, 0, kvdomains.ContractStorage, targetKey,
		)
		if err != nil || got == nil || got.BlockNum != 100 {
			b.Fatalf("unexpected lookup result: %+v err=%v", got, err)
		}
	}
}

// TestReadTransactionInfosAndStateRootRawStrictPresence covers STORAGE-18:
// verifies single GetWithPresence point lookup (0 Has/Get calls), missing-row
// semantics, malformed state-root error, generic Has+Get fallback, and
// concurrent freeze retry to ancient for tx_infos.
func TestReadTransactionInfosAndStateRootRawStrictPresence(t *testing.T) {
	t.Parallel()

	spy := &freezerPresenceSpyReader{KeyValueStore: NewMemoryDatabase()}
	cdb := NewChainDB(spy, nil)

	txBlob := []byte("encoded-tx-ret-blob")
	if err := cdb.Put(txInfoBlockKey(42), txBlob); err != nil {
		t.Fatal(err)
	}
	gotTx, ok, err := ReadTransactionInfosRawStrict(cdb, 42)
	if err != nil || !ok || !bytes.Equal(gotTx, txBlob) {
		t.Fatalf("ReadTransactionInfosRawStrict present = %q/%v/%v", gotTx, ok, err)
	}
	if spy.presenceCalls != 1 || spy.hasCalls != 0 || spy.getCalls != 0 {
		t.Fatalf("tx_infos present counts: presence=%d has=%d get=%d, want 1/0/0", spy.presenceCalls, spy.hasCalls, spy.getCalls)
	}

	// Missing tx_infos row -> single GetWithPresence, (nil, false, nil).
	gotTx, ok, err = ReadTransactionInfosRawStrict(cdb, 43)
	if err != nil || ok || gotTx != nil {
		t.Fatalf("ReadTransactionInfosRawStrict missing = %q/%v/%v", gotTx, ok, err)
	}
	if spy.presenceCalls != 2 || spy.hasCalls != 0 || spy.getCalls != 0 {
		t.Fatalf("tx_infos missing counts: presence=%d has=%d get=%d, want 2/0/0", spy.presenceCalls, spy.hasCalls, spy.getCalls)
	}

	// Present 32-byte state root -> single GetWithPresence.
	blockHash := common.Hash{0x12, 0x34, 0x56, 0x78}
	root := common.Hash{0xaa, 0xbb, 0xcc, 0xdd}
	if err := WriteBlockStateRoot(cdb, blockHash, root); err != nil {
		t.Fatal(err)
	}
	gotRoot, ok, err := ReadBlockStateRootRawStrict(cdb, blockHash)
	if err != nil || !ok || !bytes.Equal(gotRoot, root.Bytes()) {
		t.Fatalf("ReadBlockStateRootRawStrict present = %x/%v/%v", gotRoot, ok, err)
	}
	if spy.presenceCalls != 3 || spy.hasCalls != 0 || spy.getCalls != 0 {
		t.Fatalf("state_root present counts: presence=%d has=%d get=%d, want 3/0/0", spy.presenceCalls, spy.hasCalls, spy.getCalls)
	}

	// Malformed state root length -> found=true + explicit error.
	badHash := common.Hash{0x99, 0x88, 0x77, 0x66}
	if err := cdb.Put(blockStateRootKey(badHash.Bytes()), []byte("too-short")); err != nil {
		t.Fatal(err)
	}
	gotRoot, ok, err = ReadBlockStateRootRawStrict(cdb, badHash)
	if err == nil || !ok || gotRoot != nil || !strings.Contains(err.Error(), "has length") {
		t.Fatalf("malformed state root = %x/%v/%v, want nil/true/length error", gotRoot, ok, err)
	}
	if spy.presenceCalls != 4 || spy.hasCalls != 0 || spy.getCalls != 0 {
		t.Fatalf("state_root malformed counts: presence=%d has=%d get=%d, want 4/0/0", spy.presenceCalls, spy.hasCalls, spy.getCalls)
	}

	// Missing state root -> (nil, false, nil) with 0 Has/Get calls on bsr key.
	missingHash := common.Hash{0x77, 0x66, 0x55, 0x44}
	gotRoot, ok, err = ReadBlockStateRootRawStrict(spy, missingHash)
	if err != nil || ok || gotRoot != nil {
		t.Fatalf("missing state root = %x/%v/%v, want nil/false/nil", gotRoot, ok, err)
	}
	if spy.presenceCalls != 5 || spy.hasCalls != 0 || spy.getCalls != 0 {
		t.Fatalf("state_root missing counts: presence=%d has=%d get=%d, want 5/0/0", spy.presenceCalls, spy.hasCalls, spy.getCalls)
	}

	// Generic reader without GetWithPresence uses Has+Get fallback cleanly.
	mem := NewMemoryDatabase()
	if err := mem.Put(txInfoBlockKey(7), txBlob); err != nil {
		t.Fatal(err)
	}
	if err := WriteBlockStateRoot(mem, blockHash, root); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := ReadTransactionInfosRawStrict(mem, 7); err != nil || !ok || !bytes.Equal(got, txBlob) {
		t.Fatalf("fallback tx_infos = %q/%v/%v", got, ok, err)
	}
	if got, ok, err := ReadTransactionInfosRawStrict(mem, 8); err != nil || ok || got != nil {
		t.Fatalf("fallback missing tx_infos = %q/%v/%v", got, ok, err)
	}
	if got, ok, err := ReadBlockStateRootRawStrict(mem, blockHash); err != nil || !ok || !bytes.Equal(got, root.Bytes()) {
		t.Fatalf("fallback state_root = %x/%v/%v", got, ok, err)
	}
	if got, ok, err := ReadBlockStateRootRawStrict(mem, missingHash); err != nil || ok || got != nil {
		t.Fatalf("fallback missing state_root = %x/%v/%v", got, ok, err)
	}

	// Generic !GetWithPresence fallback must propagate genuine hot-KV I/O errors
	// even if ancient becomes populated concurrently, and only retry ancient when
	// the hot key genuinely vanished between Has and Get (concurrent freeze).
	ancientTx9 := []byte("ancient-tx-info-9")
	ioAncient := newFakeAncient()
	ioErr := errors.New("injected hot disk EIO")
	ioFailHot := &genericStrictFallbackKV{
		KeyValueStore: NewMemoryDatabase(),
		getErr:        ioErr,
		onGet: func() {
			// Populate ancient mid-flight (after the initial ancient miss) so an
			// erroneous retry would mask the genuine hot I/O error.
			ioAncient.put(ancientTxInfos, 9, ancientTx9)
		},
	}
	if err := ioFailHot.Put(txInfoBlockKey(9), txBlob); err != nil {
		t.Fatal(err)
	}
	cdbIOErr := NewChainDB(ioFailHot, ioAncient)
	if got, ok, err := ReadTransactionInfosRawStrict(cdbIOErr, 9); !errors.Is(err, ioErr) || ok || got != nil {
		t.Fatalf("generic fallback masked hot I/O error: got=%q ok=%v err=%v, want err=%v", got, ok, err, ioErr)
	}

	vanishAncient := newFakeAncient()
	vanishingHot := &genericStrictFallbackKV{
		KeyValueStore:   NewMemoryDatabase(),
		deleteBeforeGet: true,
		onGet: func() {
			// Simulate concurrent freeze publishing to ancient right as the hot row vanishes.
			vanishAncient.put(ancientTxInfos, 9, ancientTx9)
		},
	}
	if err := vanishingHot.Put(txInfoBlockKey(9), txBlob); err != nil {
		t.Fatal(err)
	}
	cdbVanish := NewChainDB(vanishingHot, vanishAncient)
	if got, ok, err := ReadTransactionInfosRawStrict(cdbVanish, 9); err != nil || !ok || !bytes.Equal(got, ancientTx9) {
		t.Fatalf("generic fallback vanished key = %q/%v/%v, want ancient row", got, ok, err)
	}

	// Positive cases for cockroachdb/errors-backed pebble.ErrNotFound (which
	// implements Unwrap() error via withStack) both raw and wrapped via fmt.Errorf,
	// on BOTH generic and Pebble-classifier stores: MUST retry ancient and succeed.
	for _, tc := range []struct {
		name      string
		err       error
		pebbleCls bool
	}{
		{name: "genericRawPebbleErrNotFound", err: pebble.ErrNotFound, pebbleCls: false},
		{name: "genericWrappedPebbleErrNotFound", err: fmt.Errorf("read hot txinfo: %w", pebble.ErrNotFound), pebbleCls: false},
		{name: "genericWrappedMemoryDBNotFound", err: fmt.Errorf("read hot txinfo: %w", errors.New("not found")), pebbleCls: false},
		{name: "pebbleClassifierRawPebbleErrNotFound", err: pebble.ErrNotFound, pebbleCls: true},
		{name: "pebbleClassifierWrappedPebbleErrNotFound", err: fmt.Errorf("read hot txinfo: %w", pebble.ErrNotFound), pebbleCls: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			posAncient := newFakeAncient()
			baseHot := genericStrictFallbackKV{
				KeyValueStore:   NewMemoryDatabase(),
				getErr:          tc.err,
				deleteBeforeGet: true,
				onGet: func() {
					posAncient.put(ancientTxInfos, 9, ancientTx9)
				},
			}
			var hotStore ethdb.KeyValueStore = &baseHot
			if tc.pebbleCls {
				hotStore = &pebbleStyleClassifierKV{genericStrictFallbackKV: baseHot}
			}
			if err := hotStore.Put(txInfoBlockKey(9), txBlob); err != nil {
				t.Fatal(err)
			}
			cdbPos := NewChainDB(hotStore, posAncient)
			if got, ok, err := ReadTransactionInfosRawStrict(cdbPos, 9); err != nil || !ok || !bytes.Equal(got, ancientTx9) {
				t.Fatalf("%s failed to retry ancient on genuine pebble.ErrNotFound: got=%q ok=%v err=%v", tc.name, got, ok, err)
			}
		})
	}

	// Combined counterexample: genuine hot I/O error AT THE SAME TIME as the
	// hot key vanishes and ancient becomes populated MUST still propagate ioErr
	// (never infer missing-key from a follow-up Has(key) == false).
	combinedAncient := newFakeAncient()
	combinedHot := &genericStrictFallbackKV{
		KeyValueStore:   NewMemoryDatabase(),
		getErr:          ioErr,
		deleteBeforeGet: true,
		onGet: func() {
			combinedAncient.put(ancientTxInfos, 9, ancientTx9)
		},
	}
	if err := combinedHot.Put(txInfoBlockKey(9), txBlob); err != nil {
		t.Fatal(err)
	}
	cdbCombined := NewChainDB(combinedHot, combinedAncient)
	if got, ok, err := ReadTransactionInfosRawStrict(cdbCombined, 9); !errors.Is(err, ioErr) || ok || got != nil {
		t.Fatalf("combined I/O error + concurrent vanish masked ioErr: got=%q ok=%v err=%v, want err=%v", got, ok, err, ioErr)
	}

	// Unwrapped ChainDB.KeyValueStore implementing IsKeyNotFound(err) == false
	// MUST propagate the error directly even if its message resembles "not found".
	classifiedAncient := newFakeAncient()
	classifiedErr := errors.New("not found")
	classifiedHot := &classifiedStrictFallbackKV{
		genericStrictFallbackKV: genericStrictFallbackKV{
			KeyValueStore:   NewMemoryDatabase(),
			getErr:          classifiedErr,
			deleteBeforeGet: true,
			onGet: func() {
				classifiedAncient.put(ancientTxInfos, 9, ancientTx9)
			},
		},
		notFound: false,
	}
	if err := classifiedHot.Put(txInfoBlockKey(9), txBlob); err != nil {
		t.Fatal(err)
	}
	cdbClassified := NewChainDB(classifiedHot, classifiedAncient)
	if got, ok, err := ReadTransactionInfosRawStrict(cdbClassified, 9); !errors.Is(err, classifiedErr) || ok || got != nil {
		t.Fatalf("classified IsKeyNotFound=false masked error: got=%q ok=%v err=%v", got, ok, err)
	}

	// Joined multi-cause errors (e.g. errors.Join(pebble.ErrNotFound, ioErr) or
	// a wrapped join) MUST NOT be treated as pure key absence even if the hot
	// key also vanished concurrently and ancient now holds the row, both for
	// generic stores and stores implementing Pebble-style IsKeyNotFound.
	for _, tc := range []struct {
		name      string
		err       error
		pebbleCls bool
	}{
		{name: "genericJoinedNotFoundAndIO", err: errors.Join(pebble.ErrNotFound, ioErr), pebbleCls: false},
		{name: "wrappedJoinedNotFoundAndIO", err: fmt.Errorf("read hot txinfo: %w", errors.Join(pebble.ErrNotFound, ioErr)), pebbleCls: false},
		{name: "nonComparableSliceWrappedJoinedIO", err: nonComparableSliceErr{nonComparableSliceErr{errors.Join(pebble.ErrNotFound, ioErr)}}, pebbleCls: false},
		{name: "pebbleClassifierJoinedNotFoundAndIO", err: errors.Join(pebble.ErrNotFound, ioErr), pebbleCls: true},
		{name: "pebbleClassifierWrappedJoinedNotFoundAndIO", err: fmt.Errorf("read hot txinfo: %w", errors.Join(pebble.ErrNotFound, ioErr)), pebbleCls: true},
		{name: "pebbleClassifierNonComparableSliceWrappedIO", err: nonComparableSliceErr{nonComparableSliceErr{ioErr}}, pebbleCls: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			joinAncient := newFakeAncient()
			baseHot := genericStrictFallbackKV{
				KeyValueStore:   NewMemoryDatabase(),
				getErr:          tc.err,
				deleteBeforeGet: true,
				onGet: func() {
					joinAncient.put(ancientTxInfos, 9, ancientTx9)
				},
			}
			var hotStore ethdb.KeyValueStore = &baseHot
			if tc.pebbleCls {
				hotStore = &pebbleStyleClassifierKV{genericStrictFallbackKV: baseHot}
			}
			if err := hotStore.Put(txInfoBlockKey(9), txBlob); err != nil {
				t.Fatal(err)
			}
			cdbJoin := NewChainDB(hotStore, joinAncient)
			if got, ok, err := ReadTransactionInfosRawStrict(cdbJoin, 9); !errors.Is(err, ioErr) || ok || got != nil {
				t.Fatalf("%s masked joined I/O error: got=%q ok=%v err=%v, want err containing %v", tc.name, got, ok, err, ioErr)
			}
		})
	}

	// Deeply nested multi-cause errors (>64 shared unwrap steps) MUST fail
	// closed even when every leaf is pebble.ErrNotFound (no unbounded recursion).
	t.Run("deepNestedJoinExceedingSharedBudgetFailsClosed", func(t *testing.T) {
		deepErr := error(pebble.ErrNotFound)
		for i := 0; i < 70; i++ {
			deepErr = errors.Join(deepErr)
		}
		deepAncient := newFakeAncient()
		deepHot := &genericStrictFallbackKV{
			KeyValueStore:   NewMemoryDatabase(),
			getErr:          deepErr,
			deleteBeforeGet: true,
			onGet: func() {
				deepAncient.put(ancientTxInfos, 9, ancientTx9)
			},
		}
		if err := deepHot.Put(txInfoBlockKey(9), txBlob); err != nil {
			t.Fatal(err)
		}
		cdbDeep := NewChainDB(deepHot, deepAncient)
		if got, ok, err := ReadTransactionInfosRawStrict(cdbDeep, 9); err == nil || ok || got != nil {
			t.Fatalf("70-deep nested Join should fail closed: got=%q ok=%v err=%v", got, ok, err)
		}
	})
}

type classifiedStrictFallbackKV struct {
	genericStrictFallbackKV
	notFound bool
}

func (kv *classifiedStrictFallbackKV) IsKeyNotFound(error) bool { return kv.notFound }

type pebbleStyleClassifierKV struct {
	genericStrictFallbackKV
}

func (*pebbleStyleClassifierKV) IsKeyNotFound(err error) bool {
	return errors.Is(err, pebble.ErrNotFound)
}

// nonComparableSliceErr is a slice-backed error type implementing single-cause
// Unwrap() error to ensure inspectSingleCauseErrorChain never panics on
// interface equality comparison.
type nonComparableSliceErr []error

func (e nonComparableSliceErr) Error() string {
	if len(e) == 0 || e[0] == nil {
		return "empty slice err"
	}
	return "slice-wrap: " + e[0].Error()
}

func (e nonComparableSliceErr) Unwrap() error {
	if len(e) == 0 {
		return nil
	}
	return e[0]
}

type genericStrictFallbackKV struct {
	ethdb.KeyValueStore
	getErr          error
	deleteBeforeGet bool
	onGet           func()
}

func (kv *genericStrictFallbackKV) Get(key []byte) ([]byte, error) {
	if kv.onGet != nil {
		kv.onGet()
	}
	if kv.deleteBeforeGet {
		_ = kv.KeyValueStore.Delete(key)
	}
	if kv.getErr != nil {
		return nil, kv.getErr
	}
	return kv.KeyValueStore.Get(key)
}

// noPresenceKVStore intentionally hides Pebble's GetWithPresence method so
// BenchmarkReadTransactionInfosAndStateRootRawStrict compares Pebble's single
// native GetWithPresence lookup against the generic Has+Get two-lookup path.
type noPresenceKVStore struct {
	ethdb.KeyValueStore
}

func BenchmarkReadTransactionInfosAndStateRootRawStrict(b *testing.B) {
	pebbleDB, err := NewPebbleDB(b.TempDir(), 16, 16)
	if err != nil {
		b.Fatal(err)
	}
	defer pebbleDB.Close()

	txBlob := bytes.Repeat([]byte{0xab}, 256)
	blockHash := common.Hash{0x12, 0x34, 0x56, 0x78}
	root := common.Hash{0xbb, 0xcc, 0xdd, 0xee}
	if err := pebbleDB.Put(txInfoBlockKey(42), txBlob); err != nil {
		b.Fatal(err)
	}
	if err := WriteBlockStateRoot(pebbleDB, blockHash, root); err != nil {
		b.Fatal(err)
	}
	cdbPresence := NewChainDB(pebbleDB, nil)
	cdbFallback := NewChainDB(&noPresenceKVStore{KeyValueStore: pebbleDB}, nil)

	b.Run("TxInfos/GetWithPresence", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, ok, err := ReadTransactionInfosRawStrict(cdbPresence, 42); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})
	b.Run("TxInfos/HasPlusGetFallback", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, ok, err := ReadTransactionInfosRawStrict(cdbFallback, 42); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})
	b.Run("StateRoot/GetWithPresence", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, ok, err := ReadBlockStateRootRawStrict(cdbPresence, blockHash); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})
	b.Run("StateRoot/HasPlusGetFallback", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, ok, err := ReadBlockStateRootRawStrict(cdbFallback, blockHash); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})
}

// TestStateChangePostingV4EpochPruneRangeAndCompactSlices covers STORAGE-19 (rawdb side):
// verifies exact deleted half-open epoch range reporting on PruneStateChangePostingV4EpochsThroughRange,
// StateChangePostingPruneResult, and StateChangePostingPruneChunkResult, plus bounded
// schema-backed V4 epoch compaction slices that strictly exclude active epochs.
func TestStateChangePostingV4EpochPruneRangeAndCompactSlices(t *testing.T) {
	t.Parallel()

	db := NewMemoryDatabase()
	hash := stateChangePostingHash([]byte("acct-v4-compact"))
	putEpoch := func(epoch uint64) {
		t.Helper()
		block := epoch*StateChangePostingEpochBlocks + 7
		val, err := encodeStateChangePosting([]uint64{block})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Put(stateChangePostingV4Key(hash, block), val); err != nil {
			t.Fatal(err)
		}
	}

	// Populate epochs 0, 1, 2, 3, 4, 5.
	for ep := uint64(0); ep < 6; ep++ {
		putEpoch(ep)
	}

	// Prune through the end of epoch 1 -> wholly expired range is [0, 2).
	prunedThrough := 2*StateChangePostingEpochBlocks - 1
	firstEp, endEp, dropped, didRange, err := PruneStateChangePostingV4EpochsThroughRange(context.Background(), db, prunedThrough)
	if err != nil {
		t.Fatalf("PruneStateChangePostingV4EpochsThroughRange: %v", err)
	}
	if !didRange || firstEp != 0 || endEp != 2 || dropped != 2 {
		t.Fatalf("got range=[%d,%d) dropped=%d didRange=%v, want [0,2) dropped=2 true", firstEp, endEp, dropped, didRange)
	}

	// Build bounded V4 epoch compaction slices strictly for [0, 2).
	slices, err := StateHistoryPostingV4EpochCompactSlices(firstEp, endEp)
	if err != nil {
		t.Fatalf("StateHistoryPostingV4EpochCompactSlices: %v", err)
	}
	if len(slices) != 2 {
		t.Fatalf("len(slices) = %d, want 2", len(slices))
	}
	epoch0Prefix := stateChangePostingV4EpochPrefix(0)
	epoch1Prefix := stateChangePostingV4EpochPrefix(1)
	epoch2Prefix := stateChangePostingV4EpochPrefix(2)
	if !bytes.Equal(slices[0].Start, epoch0Prefix) || !bytes.Equal(slices[0].End, epoch1Prefix) {
		t.Fatalf("slice[0] = [%x, %x), want [%x, %x)", slices[0].Start, slices[0].End, epoch0Prefix, epoch1Prefix)
	}
	if !bytes.Equal(slices[1].Start, epoch1Prefix) || !bytes.Equal(slices[1].End, epoch2Prefix) {
		t.Fatalf("slice[1] = [%x, %x), want [%x, %x)", slices[1].Start, slices[1].End, epoch1Prefix, epoch2Prefix)
	}
	for i, s := range slices {
		if !IsValidStateHistoryPostingCompactRange(s.Start, s.End) {
			t.Fatalf("slice[%d] failed IsValidStateHistoryPostingCompactRange", i)
		}
		// Must never overlap retained epochs [2, 6).
		for ep := uint64(2); ep < 6; ep++ {
			activeKey := stateChangePostingV4Key(hash, ep*StateChangePostingEpochBlocks+7)
			if bytes.Compare(activeKey, s.Start) >= 0 && bytes.Compare(activeKey, s.End) < 0 {
				t.Fatalf("slice[%d] overlaps retained epoch %d key", i, ep)
			}
		}
	}

	// Coalesced single slice covers exact [epoch0Prefix, epoch2Prefix).
	single, err := StateHistoryPostingV4EpochCompactSlice(firstEp, endEp)
	if err != nil {
		t.Fatalf("StateHistoryPostingV4EpochCompactSlice: %v", err)
	}
	if !bytes.Equal(single.Start, epoch0Prefix) || !bytes.Equal(single.End, epoch2Prefix) || !IsValidStateHistoryPostingCompactRange(single.Start, single.End) {
		t.Fatalf("unexpected coalesced slice: [%x, %x)", single.Start, single.End)
	}

	// Next prune through end of epoch 3 -> epochs 0..1 already gone, so deleted range is [2, 4).
	res, err := PruneStaleStateChangePostingIndexThroughContext(context.Background(), db, 4*StateChangePostingEpochBlocks-1)
	if err != nil {
		t.Fatalf("PruneStaleStateChangePostingIndexThroughContext: %v", err)
	}
	if res.PostingV4RangeDeletes != 1 || res.PostingV4EpochsDropped != 2 || res.PostingV4DeletedStartEpoch != 2 || res.PostingV4DeletedEndEpoch != 4 {
		t.Fatalf("unexpected PruneResult: %+v, want [2,4) dropped=2", res)
	}

	// Chunked prune through end of epoch 4 -> deleted range is [4, 5).
	chunkRes, err := PruneStaleStateChangePostingChunkContext(context.Background(), db, 5*StateChangePostingEpochBlocks-1, nil, StateChangePostingPruneLimits{
		MaxScannedRows:  1000,
		MaxScannedBytes: 1 << 20,
		MaxDeleteBytes:  1 << 20,
		MaxDuration:     time.Second,
	})
	if err != nil {
		t.Fatalf("PruneStaleStateChangePostingChunkContext: %v", err)
	}
	if chunkRes.V4RangeDeletes != 1 || chunkRes.V4EpochsDropped != 1 || chunkRes.V4DeletedStartEpoch != 4 || chunkRes.V4DeletedEndEpoch != 5 {
		t.Fatalf("unexpected ChunkResult: %+v, want [4,5) dropped=1", chunkRes)
	}

	// Invalid epoch bounds rejected; max-epoch upper bound capped cleanly.
	if _, _, err := StateHistoryPostingV4EpochRangeBounds(3, 3); err == nil {
		t.Fatal("expected error for start == end")
	}
	if _, _, err := StateHistoryPostingV4EpochRangeBounds(stateChangePostingMaxEpoch+1, stateChangePostingMaxEpoch+2); err == nil {
		t.Fatal("expected error for start > maxEpoch")
	}
	maxStart, maxEnd, err := StateHistoryPostingV4EpochRangeBounds(stateChangePostingMaxEpoch, stateChangePostingMaxEpoch+5)
	if err != nil || !IsValidStateHistoryPostingCompactRange(maxStart, maxEnd) {
		t.Fatalf("max epoch range bounds failed: err=%v valid=%v", err, IsValidStateHistoryPostingCompactRange(maxStart, maxEnd))
	}

	// Staging GC Phase-0 V4 epoch DeleteRange telemetry MUST be preserved even
	// when a subsequent V4 scan error or batch Write error occurs.
	t.Run("stagingGCPreservesV4RangeTelemetryOnPostPhase0Error", func(t *testing.T) {
		stageBase := NewMemoryDatabase()
		for ep := uint64(0); ep < 4; ep++ {
			blk := ep*StateChangePostingEpochBlocks + 7
			val, err := encodeStateChangePosting([]uint64{blk})
			if err != nil {
				t.Fatal(err)
			}
			if err := stageBase.Put(stateChangePostingV4Key(hash, blk), val); err != nil {
				t.Fatal(err)
			}
		}
		// Inject a malformed V4 key in epoch 3 (after wholly expired epochs [1,3)
		// are deleted by Phase-0 DeleteRange) so the post-Phase-0 V4 scan fails.
		badKey := append(stateChangePostingV4EpochPrefix(3), 0xff)
		if err := stageBase.Put(badKey, []byte{0x01}); err != nil {
			t.Fatal(err)
		}
		through := 3*StateChangePostingEpochBlocks - 1 // expires epochs [1,3)
		stageRes, err := PruneStagingStateChangePostingChunk(context.Background(), stageBase, through, nil, StateChangePostingPruneLimits{
			MaxScannedRows:  1000,
			MaxScannedBytes: 1 << 20,
			MaxDeleteBytes:  1 << 20,
			MaxDuration:     time.Second,
		})
		if err == nil {
			t.Fatal("expected staging GC scan error on malformed post-Phase-0 key")
		}
		if stageRes.V4RangeDeletes != 1 || stageRes.V4EpochsDropped != 2 || stageRes.V4DeletedStartEpoch != 1 || stageRes.V4DeletedEndEpoch != 3 {
			t.Fatalf("staging GC lost Phase-0 telemetry on error return: %+v (err=%v)", stageRes, err)
		}
	})
}

type batchReservationSpyStore struct {
	ethdb.KeyValueStore
	sizedCalls []int
	unsized    int
	closed     int
}

type batchCloseSpy struct {
	ethdb.Batch
	onClose func()
}

func (b *batchCloseSpy) Close() {
	if b.onClose != nil {
		b.onClose()
	}
	b.Batch.Close()
}

func (s *batchReservationSpyStore) NewBatch() ethdb.Batch {
	s.unsized++
	return &batchCloseSpy{Batch: s.KeyValueStore.NewBatch(), onClose: func() { s.closed++ }}
}

func (s *batchReservationSpyStore) NewBatchWithSize(size int) ethdb.Batch {
	s.sizedCalls = append(s.sizedCalls, size)
	return &batchCloseSpy{Batch: s.KeyValueStore.NewBatchWithSize(size), onClose: func() { s.closed++ }}
}

func (s *batchReservationSpyStore) IsKeyNotFound(err error) bool {
	if checker, ok := s.KeyValueStore.(interface{ IsKeyNotFound(error) bool }); ok {
		return checker.IsKeyNotFound(err)
	}
	return false
}

func (s *batchReservationSpyStore) GetWithPresence(key []byte) ([]byte, bool, error) {
	if reader, ok := s.KeyValueStore.(interface {
		GetWithPresence([]byte) ([]byte, bool, error)
	}); ok {
		return reader.GetWithPresence(key)
	}
	return readPresentValue(s.KeyValueStore, key, "spy store")
}

func (s *batchReservationSpyStore) View(key []byte, fn func([]byte) error) error {
	if viewer, ok := s.KeyValueStore.(interface {
		View([]byte, func([]byte) error) error
	}); ok {
		return viewer.View(key, fn)
	}
	val, err := s.KeyValueStore.Get(key)
	if err != nil {
		return err
	}
	return fn(val)
}

func makeSyncStageTestBlockRaw(t testing.TB, number int64, payloadBytes int) (*types.Block, []byte) {
	t.Helper()
	pb := &corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    number,
				Timestamp: number * 3000,
			},
		},
		Transactions: []*corepb.Transaction{{
			RawData: &corepb.TransactionRaw{
				Timestamp:  number*3000 + 1,
				Expiration: number*3000 + 60000,
				Data:       bytes.Repeat([]byte{0x5a}, payloadBytes),
			},
		}},
	}
	blk := types.NewBlockFromPB(pb)
	raw, err := blk.Marshal()
	if err != nil {
		t.Fatalf("marshal block %d: %v", number, err)
	}
	return blk, raw
}

// TestWriteSyncStagedBlockSplitBatchAndCallerSliceIsolation covers NET-30 & NET-31:
//   - DirectHistoryStore (directly and inside ChainDB) reserves hot batch capacity
//     and 0 history batch capacity, and closes the batch via defer batch.Close();
//   - passing raw directly without an extra full-block copy still isolates stored
//     rows from subsequent caller mutations of the raw slice.
func TestWriteSyncStagedBlockSplitBatchAndCallerSliceIsolation(t *testing.T) {
	t.Parallel()

	for _, wrapChainDB := range []bool{false, true} {
		name := "DirectHistoryStore"
		if wrapChainDB {
			name = "ChainDBWrappingDirectHistoryStore"
		}
		t.Run(name, func(t *testing.T) {
			hotDB, err := NewPebbleDB(t.TempDir(), 16, 16)
			if err != nil {
				t.Fatal(err)
			}
			defer hotDB.Close()
			histDB, err := NewPebbleDB(t.TempDir(), 16, 16)
			if err != nil {
				t.Fatal(err)
			}
			defer histDB.Close()

			hotSpy := &batchReservationSpyStore{KeyValueStore: hotDB}
			histSpy := &batchReservationSpyStore{KeyValueStore: histDB}
			split := NewDirectHistoryStore(hotSpy, histSpy)
			var target ethdb.KeyValueStore = split
			if wrapChainDB {
				target = NewChainDB(split, nil)
			}

			blk, raw := makeSyncStageTestBlockRaw(t, 42, 64<<10)
			origRaw := bytes.Clone(raw)

			res := WriteSyncStagedBlockRawIDAndProgress(target, blk.ID(), raw)
			if res.StageError != nil || res.ProgressWriteError != nil || !res.Staged || !res.ProgressWritten {
				t.Fatalf("WriteSyncStagedBlockRawIDAndProgress failed: %+v", res)
			}

			// Mutate caller's raw slice after return; stored bytes must remain intact.
			for i := range raw {
				raw[i] ^= 0xff
			}
			row, ok, err := ReadSyncStagedBlockRaw(target, 42)
			if err != nil || !ok {
				t.Fatalf("ReadSyncStagedBlockRaw = ok=%v err=%v", ok, err)
			}
			if !bytes.Equal(row.Raw, origRaw) {
				t.Fatal("mutating caller raw slice corrupted stored sync staged block")
			}

			// NET-30: hot side received the sized reservation; history side received 0 sized reservations.
			wantHotSize := len(origRaw) + 64 + common.HashLength
			if len(hotSpy.sizedCalls) != 1 || hotSpy.sizedCalls[0] != wantHotSize {
				t.Fatalf("hot sized batch calls = %v, want [%d]", hotSpy.sizedCalls, wantHotSize)
			}
			if len(histSpy.sizedCalls) != 0 || histSpy.unsized != 1 {
				t.Fatalf("history batch calls = sized:%v unsized:%d, want sized:[] unsized:1", histSpy.sizedCalls, histSpy.unsized)
			}
			if hotSpy.closed != 1 || histSpy.closed != 1 {
				t.Fatalf("batch Close counts: hot=%d history=%d, want 1/1", hotSpy.closed, histSpy.closed)
			}
		})
	}
}

// TestDirectHistoryStoreCloseWaitsForActiveIteratorAndSnapshotWithoutDeadlocking
// covers STORAGE-03 split-storage shutdown safety: DirectHistoryStore.Close()
// must drain active iterators and snapshots OUTSIDE d.mu so active handle
// owners flushing hot/mixed batches or calling SyncKeyValue() never deadlock,
// while nested handle factories fail closed immediately.
func TestDirectHistoryStoreCloseWaitsForActiveIteratorAndSnapshotWithoutDeadlocking(t *testing.T) {
	hotDB, err := NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	histDB, err := NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		_ = hotDB.Close()
		t.Fatal(err)
	}
	store := NewDirectHistoryStore(hotDB, histDB)

	hotKey := append(append([]byte(nil), blockPrefix...), 0, 0, 0, 0, 0, 0, 0, 1)
	histKey := append(append([]byte(nil), stateChangeSetPrefix...), 0, 0, 0, 0, 0, 0, 0, 1)
	if err := store.Put(hotKey, []byte("hot-val")); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Put(histKey, []byte("hist-val")); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}

	it := store.NewIterator(blockPrefix, nil)
	if !it.Next() {
		it.Release()
		_ = store.Close()
		t.Fatalf("expected DirectHistoryStore iterator row, err=%v", it.Error())
	}
	snap, err := store.NewKeyValueSnapshot()
	if err != nil {
		it.Release()
		_ = store.Close()
		t.Fatalf("NewKeyValueSnapshot: %v", err)
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- store.Close()
	}()

	// Wait deterministically until Close() has entered Phase 1 handle drain.
	deadline := time.Now().Add(2 * time.Second)
	for {
		store.handleMu.Lock()
		waiting := store.handleClosed && store.handleDone != nil
		store.handleMu.Unlock()
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			it.Release()
			_ = snap.Close()
			t.Fatal("timed out waiting for DirectHistoryStore.Close() Phase 1 handle drain")
		}
		runtime.Gosched()
	}

	select {
	case err := <-closeDone:
		it.Release()
		_ = snap.Close()
		t.Fatalf("DirectHistoryStore.Close() returned prematurely: %v", err)
	default:
	}

	// Re-entrant hot-only batch.Write (d.mu.RLock), mixed hot+history
	// batch.Write (d.mu.Lock), and SyncKeyValue (d.mu.Lock) MUST NOT deadlock!
	hotBatch := store.NewBatch()
	if err := hotBatch.Put(append(append([]byte(nil), blockPrefix...), 0, 0, 0, 0, 0, 0, 0, 2), []byte("hot-2")); err != nil {
		hotBatch.Close()
		t.Fatal(err)
	}
	if err := hotBatch.Write(); err != nil {
		hotBatch.Close()
		t.Fatalf("re-entrant hot batch.Write deadlocked/failed: %v", err)
	}
	hotBatch.Close()

	mixedBatch := store.NewBatch()
	if err := mixedBatch.Put(append(append([]byte(nil), blockPrefix...), 0, 0, 0, 0, 0, 0, 0, 3), []byte("hot-3")); err != nil {
		mixedBatch.Close()
		t.Fatal(err)
	}
	if err := mixedBatch.Put(append(append([]byte(nil), stateChangeSetPrefix...), 0, 0, 0, 0, 0, 0, 0, 3), []byte("hist-3")); err != nil {
		mixedBatch.Close()
		t.Fatal(err)
	}
	if err := mixedBatch.Write(); err != nil {
		mixedBatch.Close()
		t.Fatalf("re-entrant mixed batch.Write deadlocked/failed: %v", err)
	}
	mixedBatch.Close()

	if err := store.SyncKeyValue(); err != nil {
		t.Fatalf("re-entrant SyncKeyValue failed: %v", err)
	}

	// Nested handle factories fail closed immediately without blocking on d.mu.
	nestedIt := store.NewIterator(blockPrefix, nil)
	if !errors.Is(nestedIt.Error(), errDirectHistoryStoreClosed) {
		nestedIt.Release()
		t.Fatalf("nested NewIterator err = %v, want %v", nestedIt.Error(), errDirectHistoryStoreClosed)
	}
	nestedIt.Release()
	if _, err := store.NewKeyValueSnapshot(); !errors.Is(err, errDirectHistoryStoreClosed) {
		t.Fatalf("nested NewKeyValueSnapshot err = %v, want %v", err, errDirectHistoryStoreClosed)
	}
	if _, err := store.NewStateHistoryReadSnapshot(); !errors.Is(err, errDirectHistoryStoreClosed) {
		t.Fatalf("nested NewStateHistoryReadSnapshot err = %v, want %v", err, errDirectHistoryStoreClosed)
	}
	if _, err := store.NewPointReadView(); !errors.Is(err, errDirectHistoryStoreClosed) {
		t.Fatalf("nested NewPointReadView err = %v, want %v", err, errDirectHistoryStoreClosed)
	}
	if _, err := store.NewPointReadSnapshot(); !errors.Is(err, errDirectHistoryStoreClosed) {
		t.Fatalf("nested NewPointReadSnapshot err = %v, want %v", err, errDirectHistoryStoreClosed)
	}

	// Releasing iterator and snapshot unblocks DirectHistoryStore.Close() cleanly.
	it.Release()
	if err := snap.Close(); err != nil {
		t.Fatalf("snap.Close: %v", err)
	}
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("DirectHistoryStore.Close() failed after handle release: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("DirectHistoryStore.Close() did not complete after handle release")
	}
}

type panickingHistoryStore struct {
	ethdb.KeyValueStore
	panicOnIter         bool
	panicOnKVSnap       bool
	panicOnKVSnapPinned bool
	lastPinnedKVSnap    *panickingPinnedKVSnap
	panicOnPointView    bool
	panicOnPointSnap    bool
	panicOnCursor       bool
	panicOnCloseHandles bool
	panicOnCloseDB      bool
}

func (s *panickingHistoryStore) Close() error {
	if s.panicOnCloseDB {
		_ = s.KeyValueStore.Close()
		panic("injected history DB Close panic")
	}
	return s.KeyValueStore.Close()
}

func (s *panickingHistoryStore) NewIterator(prefix, start []byte) ethdb.Iterator {
	if s.panicOnIter {
		panic("injected history NewIterator panic")
	}
	it := s.KeyValueStore.NewIterator(prefix, start)
	if s.panicOnCloseHandles {
		return &panickingCloseIter{Iterator: it}
	}
	return it
}

func (s *panickingHistoryStore) SupportsKeyValueSnapshots() bool { return true }

func (s *panickingHistoryStore) NewKeyValueSnapshot() (pointread.KeyValueSnapshot, error) {
	if s.panicOnKVSnap {
		panic("injected history NewKeyValueSnapshot panic")
	}
	snap, err := s.KeyValueStore.(pointread.KeyValueSnapshotter).NewKeyValueSnapshot()
	if err != nil {
		return nil, err
	}
	if s.panicOnKVSnapPinned {
		wrapped := &panickingPinnedKVSnap{KeyValueSnapshot: snap}
		s.lastPinnedKVSnap = wrapped
		return wrapped, nil
	}
	if s.panicOnCloseHandles {
		return &panickingCloseKVSnap{KeyValueSnapshot: snap}, nil
	}
	return snap, nil
}

func (s *panickingHistoryStore) NewPointReadView() (pointread.View, error) {
	if s.panicOnPointView {
		panic("injected history NewPointReadView panic")
	}
	view, err := s.KeyValueStore.(pointread.Viewer).NewPointReadView()
	if err != nil {
		return nil, err
	}
	if s.panicOnCloseHandles {
		return &panickingClosePointView{View: view}, nil
	}
	return view, nil
}

func (s *panickingHistoryStore) NewPointReadSnapshot() (pointread.Snapshot, error) {
	if s.panicOnPointSnap {
		panic("injected history NewPointReadSnapshot panic")
	}
	snap, err := s.KeyValueStore.(pointread.Snapshotter).NewPointReadSnapshot()
	if err != nil {
		return nil, err
	}
	if s.panicOnCloseHandles || s.panicOnCursor {
		return &panickingClosePointSnap{
			Snapshot:            snap,
			panicOnCursor:       s.panicOnCursor,
			panicOnCloseHandles: s.panicOnCloseHandles,
		}, nil
	}
	return snap, nil
}

type panickingCloseIter struct{ ethdb.Iterator }

func (it *panickingCloseIter) Release() {
	it.Iterator.Release()
	panic("injected history iter Release panic")
}

type panickingCloseKVSnap struct{ pointread.KeyValueSnapshot }

func (s *panickingCloseKVSnap) Close() error {
	_ = s.KeyValueSnapshot.Close()
	panic("injected history kvSnap Close panic")
}

type panickingPinnedKVSnap struct {
	pointread.KeyValueSnapshot
	closeCalls atomic.Int32
}

func (s *panickingPinnedKVSnap) IsPinnedKeyValueView() bool {
	panic("injected IsPinnedKeyValueView panic after child snapshot creation")
}

func (s *panickingPinnedKVSnap) Close() error {
	s.closeCalls.Add(1)
	return s.KeyValueSnapshot.Close()
}

type panickingClosePointView struct{ pointread.View }

func (v *panickingClosePointView) Close() error {
	_ = v.View.Close()
	panic("injected history pointView Close panic")
}

type panickingClosePointSnap struct {
	pointread.Snapshot
	panicOnCursor       bool
	panicOnCloseHandles bool
}

func (s *panickingClosePointSnap) NewCursor(prefix []byte) (pointread.Cursor, error) {
	if s.panicOnCursor {
		panic("injected history NewCursor panic")
	}
	c, err := s.Snapshot.NewCursor(prefix)
	if err != nil {
		return nil, err
	}
	if s.panicOnCloseHandles {
		return &panickingCloseCursor{Cursor: c}, nil
	}
	return c, nil
}

func (s *panickingClosePointSnap) Close() error {
	_ = s.Snapshot.Close()
	if s.panicOnCloseHandles {
		panic("injected history pointSnap Close panic")
	}
	return nil
}

type panickingCloseCursor struct{ pointread.Cursor }

func (c *panickingCloseCursor) Close() error {
	_ = c.Cursor.Close()
	panic("injected history cursor Close panic")
}

// TestDirectHistoryStorePanicRollbackAndConcurrentDoubleClose covers STORAGE-03:
//   - a panic in history handle construction rolls back both d.mu.RLock(),
//     store.activeHandles, and the already-opened hot Pebble handle;
//   - a panic in history handle Close()/Release() still closes the sibling hot
//     Pebble handle and releases store.activeHandles;
//   - concurrent double-Close()/Release() on all DirectHistoryStore handle types
//     is race-free and leaves activeHandles == 0.
func TestDirectHistoryStorePanicRollbackAndConcurrentDoubleClose(t *testing.T) {
	t.Run("partialConstructionPanicRollback", func(t *testing.T) {
		hotDB, err := NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		histDB, err := NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			_ = hotDB.Close()
			t.Fatal(err)
		}
		panicHist := &panickingHistoryStore{
			KeyValueStore:    histDB,
			panicOnIter:      true,
			panicOnKVSnap:    true,
			panicOnPointView: true,
			panicOnPointSnap: true,
		}
		store := NewDirectHistoryStore(hotDB, panicHist)

		recoverPanic := func(name string, fn func()) {
			t.Helper()
			var got any
			func() {
				defer func() { got = recover() }()
				fn()
			}()
			if got == nil {
				t.Fatalf("%s: expected panic", name)
			}
		}

		// Broad nil prefix forces dual-engine iterator (opens hot first, panics on history).
		recoverPanic("NewIterator", func() { _ = store.NewIterator(nil, nil) })
		recoverPanic("NewKeyValueSnapshot", func() { _, _ = store.NewKeyValueSnapshot() })
		recoverPanic("NewStateHistoryReadSnapshot", func() { _, _ = store.NewStateHistoryReadSnapshot() })
		recoverPanic("NewPointReadView", func() { _, _ = store.NewPointReadView() })
		recoverPanic("NewPointReadSnapshot", func() { _, _ = store.NewPointReadSnapshot() })

		// Also verify NewStateHistoryReadSnapshot closes an already-created child
		// snapshot when IsPinnedKeyValueView() panics after child creation.
		panicHist.panicOnKVSnap = false
		panicHist.panicOnKVSnapPinned = true
		recoverPanic("NewStateHistoryReadSnapshot/IsPinnedPanic", func() { _, _ = store.NewStateHistoryReadSnapshot() })
		panicHist.panicOnKVSnapPinned = false
		if panicHist.lastPinnedKVSnap == nil || panicHist.lastPinnedKVSnap.closeCalls.Load() != 1 {
			t.Fatalf("expected child snapshot closed exactly once on IsPinnedKeyValueView panic, got snap=%v calls=%d",
				panicHist.lastPinnedKVSnap != nil, func() int32 {
					if panicHist.lastPinnedKVSnap == nil {
						return 0
					}
					return panicHist.lastPinnedKVSnap.closeCalls.Load()
				}())
		}

		// Also verify directHistoryPointSnapshot.NewCursor panic rollback.
		panicHist.panicOnPointSnap = false
		panicHist.panicOnCursor = true
		prSnap, err := store.NewPointReadSnapshot()
		if err != nil {
			t.Fatalf("NewPointReadSnapshot for cursor panic: %v", err)
		}
		recoverPanic("NewCursor", func() { _, _ = prSnap.NewCursor(nil) })
		if err := prSnap.Close(); err != nil {
			t.Fatalf("prSnap.Close after NewCursor panic: %v", err)
		}

		// SyncKeyValue acquires d.mu.Lock(); if NewIterator leaked d.mu.RLock()
		// this would deadlock permanently.
		syncDone := make(chan error, 1)
		go func() { syncDone <- store.SyncKeyValue() }()
		select {
		case err := <-syncDone:
			if err != nil {
				t.Fatalf("SyncKeyValue after construction panics: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("SyncKeyValue deadlocked: d.mu.RLock() leaked on construction panic")
		}

		// Close drains both store.activeHandles and hotDB.activeHandles; any
		// leaked child hot handle would block Close indefinitely.
		closeDone := make(chan error, 1)
		go func() { closeDone <- store.Close() }()
		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("Close after construction panics: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Close deadlocked: hot handle leaked on construction panic")
		}
	})

	t.Run("teardownPanicStillClosesHotSibling", func(t *testing.T) {
		hotDB, err := NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		histDB, err := NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			_ = hotDB.Close()
			t.Fatal(err)
		}
		panicHist := &panickingHistoryStore{
			KeyValueStore:       histDB,
			panicOnCloseHandles: true,
		}
		store := NewDirectHistoryStore(hotDB, panicHist)

		it := store.NewIterator(nil, nil)
		kvSnap, err := store.NewKeyValueSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		prView, err := store.NewPointReadView()
		if err != nil {
			t.Fatal(err)
		}
		prSnap, err := store.NewPointReadSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		cursor, err := prSnap.NewCursor(nil)
		if err != nil {
			t.Fatal(err)
		}

		recoverPanic := func(name string, fn func()) {
			t.Helper()
			var got any
			func() {
				defer func() { got = recover() }()
				fn()
			}()
			if got == nil {
				t.Fatalf("%s: expected teardown panic", name)
			}
		}
		recoverPanic("it.Release", func() { it.Release() })
		recoverPanic("kvSnap.Close", func() { _ = kvSnap.Close() })
		recoverPanic("prView.Close", func() { _ = prView.Close() })
		recoverPanic("cursor.Close", func() { _ = cursor.Close() })
		recoverPanic("prSnap.Close", func() { _ = prSnap.Close() })

		// Both hot sibling handles AND store.activeHandles must be fully closed!
		closeDone := make(chan error, 1)
		go func() { closeDone <- store.Close() }()
		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("Close after teardown panics: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Close deadlocked: hot sibling handle leaked on teardown panic")
		}
	})

	t.Run("concurrentHandleDoubleCloseRace", func(t *testing.T) {
		hotDB, err := NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		histDB, err := NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			_ = hotDB.Close()
			t.Fatal(err)
		}
		store := NewDirectHistoryStore(hotDB, histDB)

		it := store.NewIterator(nil, nil)
		kvSnap, err := store.NewKeyValueSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		histSnap, err := store.NewStateHistoryReadSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		prView, err := store.NewPointReadView()
		if err != nil {
			t.Fatal(err)
		}
		prSnap, err := store.NewPointReadSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		cursor, err := prSnap.NewCursor(nil)
		if err != nil {
			t.Fatal(err)
		}

		const workers = 8
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func() {
				defer wg.Done()
				<-start
				it.Release()
				if err := cursor.Close(); err != nil {
					t.Errorf("cursor.Close: %v", err)
				}
				if err := kvSnap.Close(); err != nil {
					t.Errorf("kvSnap.Close: %v", err)
				}
				if err := histSnap.Close(); err != nil {
					t.Errorf("histSnap.Close: %v", err)
				}
				if err := prView.Close(); err != nil {
					t.Errorf("prView.Close: %v", err)
				}
				if err := prSnap.Close(); err != nil {
					t.Errorf("prSnap.Close: %v", err)
				}
			}()
		}
		close(start)
		wg.Wait()

		store.handleMu.Lock()
		active := store.activeHandles
		store.handleMu.Unlock()
		if active != 0 {
			t.Fatalf("store.activeHandles after concurrent double-Close = %d, want 0", active)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("store.Close after concurrent double-Close: %v", err)
		}
	})

	t.Run("viewReentrancyDuringClose", func(t *testing.T) {
		hotDB, err := NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		histDB, err := NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			_ = hotDB.Close()
			t.Fatal(err)
		}
		store := NewDirectHistoryStore(hotDB, histDB)
		viewKey := append(append([]byte(nil), blockPrefix...), 0, 0, 0, 0, 0, 0, 0, 1)
		if err := store.Put(viewKey, []byte("split-view-val")); err != nil {
			_ = store.Close()
			t.Fatal(err)
		}

		inView := make(chan struct{})
		closeQueued := make(chan struct{})
		viewErrCh := make(chan error, 1)
		closeDone := make(chan error, 1)

		go func() {
			viewErrCh <- store.View(viewKey, func(val []byte) error {
				if string(val) != "split-view-val" {
					return fmt.Errorf("unexpected view val %q", val)
				}
				close(inView)
				<-closeQueued
				extraKey := append(append([]byte(nil), blockPrefix...), 0, 0, 0, 0, 0, 0, 0, 2)
				if err := store.Put(extraKey, []byte("reentrant")); err != nil {
					return fmt.Errorf("re-entrant Put: %w", err)
				}
				if err := store.Delete(extraKey); err != nil {
					return fmt.Errorf("re-entrant Delete: %w", err)
				}
				if err := store.SyncKeyValue(); err != nil {
					return fmt.Errorf("re-entrant SyncKeyValue: %w", err)
				}
				return nil
			})
		}()

		<-inView
		go func() { closeDone <- store.Close() }()
		deadline := time.Now().Add(2 * time.Second)
		for {
			store.handleMu.Lock()
			waiting := store.handleClosed && store.handleDone != nil
			store.handleMu.Unlock()
			if waiting {
				break
			}
			if time.Now().After(deadline) {
				close(closeQueued)
				t.Fatal("timed out waiting for DirectHistoryStore.Close() Phase 1 during View")
			}
			runtime.Gosched()
		}
		close(closeQueued)

		select {
		case err := <-viewErrCh:
			if err != nil {
				t.Fatalf("DirectHistoryStore.View failed: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("DirectHistoryStore.View deadlocked during Close")
		}
		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("DirectHistoryStore.Close failed after View: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("DirectHistoryStore.Close did not complete after View")
		}
	})

	t.Run("closeHistoryPanicStillClosesHot", func(t *testing.T) {
		hotDB, err := NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		histDB, err := NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			_ = hotDB.Close()
			t.Fatal(err)
		}
		panicHist := &panickingHistoryStore{
			KeyValueStore:  histDB,
			panicOnCloseDB: true,
		}
		store := NewDirectHistoryStore(hotDB, panicHist)
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_ = store.Close()
		}()
		if recovered == nil {
			t.Fatal("expected panic from history.Close()")
		}
		// hotDB MUST have been closed by DirectHistoryStore.Close()'s defer!
		if _, err := hotDB.Get([]byte("probe")); !errors.Is(err, pebble.ErrClosed) {
			_ = hotDB.Close()
			t.Fatalf("hotDB still open after history.Close() panic: Get err=%v, want pebble.ErrClosed", err)
		}
	})
}

func BenchmarkWriteSyncStagedBlockRawIDAndProgress(b *testing.B) {
	hot, err := NewPebbleDB(b.TempDir(), 16, 16)
	if err != nil {
		b.Fatal(err)
	}
	defer hot.Close()
	history, err := NewPebbleDB(b.TempDir(), 16, 16)
	if err != nil {
		b.Fatal(err)
	}
	defer history.Close()

	store := NewDirectHistoryStore(hot, history)
	const blockCount = 64
	type sample struct {
		id  types.BlockID
		raw []byte
	}
	samples := make([]sample, blockCount)
	for i := 0; i < blockCount; i++ {
		blk, raw := makeSyncStageTestBlockRaw(b, int64(i+1), 128<<10)
		samples[i] = sample{id: blk.ID(), raw: raw}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx := i % blockCount
		if idx == 0 && i > 0 {
			// Reset StageSyncBodies progress outside timer so every measured
			// iteration advances progress and executes the NET-30 split-batch path.
			b.StopTimer()
			if err := WriteStageProgressWithHash(store, StageSyncBodies, 0, common.Hash{}); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
		}
		s := samples[idx]
		res := WriteSyncStagedBlockRawIDAndProgress(store, s.id, s.raw)
		if res.StageError != nil || res.ProgressWriteError != nil || !res.Staged || !res.ProgressWritten {
			b.Fatalf("stage write failed or skipped progress: %+v", res)
		}
	}
}
