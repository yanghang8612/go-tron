package core

// vmKVStore must keep BLOCKHASH resolving after the slice-3 freezer prunes
// hot b-<num> rows: the lookup falls through buffer -> Pebble -> ancient.
// Nile stalled at block 16,745,722 when JustLink VRF asked for
// blockhash(head-211) and the hot row was already pruned (default freezer
// margin 128 < the opcode's 256-block window).

import (
	"bytes"
	"errors"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

type stubAncient struct {
	rawdb.NoopAncient
	blocks map[uint64][]byte
}

func (s stubAncient) Ancient(kind string, number uint64) ([]byte, error) {
	if kind == "bodies" {
		if data, ok := s.blocks[number]; ok {
			return data, nil
		}
	}
	return nil, rawdb.ErrNotInAncient
}

func (s stubAncient) HasAncient(kind string, number uint64) (bool, error) {
	if kind != "bodies" {
		return false, nil
	}
	_, ok := s.blocks[number]
	return ok, nil
}

func testChainBlock(t *testing.T, number uint64) *types.Block {
	t.Helper()
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    int64(number),
				Timestamp: int64(number * 3000),
			},
		},
	})
}

func TestVMKVStoreBlockHashFallsThroughToAncient(t *testing.T) {
	kv := ethrawdb.NewMemoryDatabase()

	hot := testChainBlock(t, 200)
	if err := rawdb.WriteBlock(kv, hot); err != nil {
		t.Fatal(err)
	}

	frozen := testChainBlock(t, 50)
	frozenBytes, err := frozen.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	// Block 50's hot row was pruned by the freezer: present ONLY in ancient.
	anc := stubAncient{blocks: map[uint64][]byte{50: frozenBytes}}

	buffered := testChainBlock(t, 250)
	buf := blockbuffer.New(kv)
	buf.BeginBlock(buffered.Hash(), buffered.Number())
	if err := rawdb.WriteBlock(buf, buffered); err != nil {
		t.Fatal(err)
	}

	store := vmKVStore{BufferedKVStore: buf, chaindb: rawdb.NewChainDB(kv, anc)}

	for _, tc := range []struct {
		name   string
		number uint64
		want   tcommon.Hash
		found  bool
	}{
		{"buffer-only block", 250, buffered.Hash(), true},
		{"hot Pebble block", 200, hot.Hash(), true},
		{"frozen block (hot row pruned)", 50, frozen.Hash(), true},
		{"unknown block", 999, tcommon.Hash{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := store.BlockHashByNumber(tc.number)
			if ok != tc.found || got != tc.want {
				t.Fatalf("BlockHashByNumber(%d) = %x,%v want %x,%v", tc.number, got, ok, tc.want, tc.found)
			}
		})
	}
}

func BenchmarkVMKVStoreBlockHashCompactIndex(b *testing.B) {
	kv := ethrawdb.NewMemoryDatabase()
	pb := &corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 250, Timestamp: 750000}},
		Transactions: make([]*corepb.Transaction, 100),
	}
	for i := range pb.Transactions {
		pb.Transactions[i] = &corepb.Transaction{
			RawData: &corepb.TransactionRaw{Data: bytes.Repeat([]byte{byte(i)}, 1024)},
		}
	}
	block := types.NewBlockFromPB(pb)
	buf := blockbuffer.New(kv)
	buf.SetBaseReadCacheSize(1 << 20)
	buf.BeginBlock(block.Hash(), block.Number())
	if err := rawdb.WriteBlock(buf, block); err != nil {
		b.Fatal(err)
	}
	store := vmKVStore{BufferedKVStore: buf, chaindb: rawdb.NewChainDB(kv, rawdb.NoopAncient{})}
	want := block.Hash()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, ok := store.BlockHashByNumber(block.Number())
		if !ok || got != want {
			b.Fatal("block hash mismatch")
		}
	}
}

type countingStrictBlockHashStore struct {
	*blockbuffer.Buffer
	strictCalls int
	errAt       map[uint64]error
}

func (s *countingStrictBlockHashStore) BlockHashByNumberStrict(number uint64) (tcommon.Hash, bool, error) {
	s.strictCalls++
	if err := s.errAt[number]; err != nil {
		return tcommon.Hash{}, true, err
	}
	return s.Buffer.BlockHashByNumberStrict(number)
}

func TestVMKVStoreBlockHashMemoPerBlockStrict(t *testing.T) {
	kv := ethrawdb.NewMemoryDatabase()
	b99 := testChainBlock(t, 99)
	b100 := testChainBlock(t, 100)
	buf := blockbuffer.New(kv)
	buf.BeginBlock(b99.Hash(), b99.Number())
	if err := rawdb.WriteBlock(buf, b99); err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()
	buf.BeginBlock(b100.Hash(), b100.Number())
	if err := rawdb.WriteBlock(buf, b100); err != nil {
		t.Fatal(err)
	}

	counting := &countingStrictBlockHashStore{
		Buffer: buf,
		errAt:  map[uint64]error{98: rawdb.ErrNotInAncient},
	}
	var memo vmBlockHashMemo
	memo.reset(100)
	store := vmKVStore{
		BufferedKVStore: counting,
		chaindb:         rawdb.NewChainDB(kv, rawdb.NoopAncient{}),
		blockHashMemo:   &memo,
	}

	// Ancestor < 100 hits strict lookup once, then serves from per-block memo.
	for i := 0; i < 5; i++ {
		got, found, err := store.BlockHashByNumberStrict(99)
		if err != nil || !found || got != b99.Hash() {
			t.Fatalf("call %d: got=%x found=%v err=%v", i, got, found, err)
		}
	}
	if counting.strictCalls != 1 {
		t.Fatalf("ancestor strict calls = %d, want 1", counting.strictCalls)
	}

	// Current block (>= 100) must never be served from or stored in the memo.
	for i := 0; i < 2; i++ {
		got, found, err := store.BlockHashByNumberStrict(100)
		if err != nil || !found || got != b100.Hash() {
			t.Fatalf("current block call %d: got=%x found=%v err=%v", i, got, found, err)
		}
	}
	if counting.strictCalls != 3 {
		t.Fatalf("current block must bypass memo: strictCalls=%d, want 3", counting.strictCalls)
	}

	// Strict errors must propagate and never be cached.
	for i := 0; i < 2; i++ {
		if _, _, err := store.BlockHashByNumberStrict(98); err == nil {
			t.Fatalf("expected error on corrupt block 98 (call %d)", i)
		}
	}
	if counting.strictCalls != 5 {
		t.Fatalf("errors must not be cached: strictCalls=%d, want 5", counting.strictCalls)
	}

	// Resetting for the next block invalidates prior entries cleanly.
	memo.reset(101)
	if got, found, err := store.BlockHashByNumberStrict(99); err != nil || !found || got != b99.Hash() {
		t.Fatalf("after reset: got=%x found=%v err=%v", got, found, err)
	}
	if counting.strictCalls != 6 {
		t.Fatalf("after reset strict calls = %d, want 6", counting.strictCalls)
	}
}

func TestVMKVStoreBlockHashMemoSlidingCanonicalRingAndReorgInvalidation(t *testing.T) {
	kv := ethrawdb.NewMemoryDatabase()
	b99 := testChainBlock(t, 99)
	b100 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     100,
				Timestamp:  100 * 3000,
				ParentHash: b99.Hash().Bytes(),
			},
		},
	})
	b101 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     101,
				Timestamp:  101 * 3000,
				ParentHash: b100.Hash().Bytes(),
			},
		},
	})
	buf := blockbuffer.New(kv)
	for _, b := range []*types.Block{b99, b100, b101} {
		buf.BeginBlock(b.Hash(), b.Number())
		if err := rawdb.WriteBlock(buf, b); err != nil {
			t.Fatal(err)
		}
		buf.CommitBlock()
	}

	counting := &countingStrictBlockHashStore{Buffer: buf}
	var memo vmBlockHashMemo
	store := vmKVStore{
		BufferedKVStore: counting,
		chaindb:         rawdb.NewChainDB(kv, rawdb.NoopAncient{}),
		blockHashMemo:   &memo,
	}

	// Block 100 (first block): cold lookup of 99 hits strict DB once.
	memo.prepareBlock(100, b100.ParentHash())
	if got, found, err := store.BlockHashByNumberStrict(99); err != nil || !found || got != b99.Hash() {
		t.Fatalf("block100 lookup 99 = (%x, %v, %v)", got, found, err)
	}
	if counting.strictCalls != 1 {
		t.Fatalf("strict calls after block 100 = %d, want 1", counting.strictCalls)
	}
	memo.markApplied(100, b100.Hash())

	// Block 101 contiguous child: both 99 (retained) and 100 (seeded from markApplied/prepareBlock)
	// must hit the sliding ring with ZERO strict DB calls.
	memo.prepareBlock(101, b101.ParentHash())
	if got, found, err := store.BlockHashByNumberStrict(99); err != nil || !found || got != b99.Hash() {
		t.Fatalf("block101 lookup 99 = (%x, %v, %v)", got, found, err)
	}
	if got, found, err := store.BlockHashByNumberStrict(100); err != nil || !found || got != b100.Hash() {
		t.Fatalf("block101 lookup 100 = (%x, %v, %v)", got, found, err)
	}
	if counting.strictCalls != 1 {
		t.Fatalf("contiguous child unexpectedly hit DB: strictCalls=%d, want 1", counting.strictCalls)
	}
	memo.markApplied(101, b101.Hash())

	// Mismatched parentHash (fork/reorg at block 102) MUST wipe the entire ring.
	memo.prepareBlock(102, tcommon.Hash{0xfa})
	if got, found, err := store.BlockHashByNumberStrict(99); err != nil || !found || got != b99.Hash() {
		t.Fatalf("after fork mismatch lookup 99 = (%x, %v, %v)", got, found, err)
	}
	if counting.strictCalls != 2 {
		t.Fatalf("fork mismatch did not invalidate ring: strictCalls=%d, want 2", counting.strictCalls)
	}

	// Non-contiguous height jump MUST also wipe the ring.
	memo.markApplied(102, tcommon.Hash{0xfb})
	memo.prepareBlock(104, tcommon.Hash{0xfb})
	if got, found, err := store.BlockHashByNumberStrict(99); err != nil || !found || got != b99.Hash() {
		t.Fatalf("after height gap lookup 99 = (%x, %v, %v)", got, found, err)
	}
	if counting.strictCalls != 3 {
		t.Fatalf("height gap did not invalidate ring: strictCalls=%d, want 3", counting.strictCalls)
	}
}

// TestApplyTransactionBlockHashThroughFrozenAncient exercises the real
// applyTransactionWithScratch execution path (wrapped in stickyErrBufferedKV)
// with a contract executing BLOCKHASH(head-211) where block 50 lives ONLY in
// ancient storage, verifying exact hot-vs-frozen consensus parity.
func TestApplyTransactionBlockHashThroughFrozenAncient(t *testing.T) {
	frozen := testChainBlock(t, 50)
	frozenBytes, err := frozen.Marshal()
	if err != nil {
		t.Fatalf("marshal frozen block: %v", err)
	}
	wantHash := frozen.Hash()
	if wantHash == (tcommon.Hash{}) {
		t.Fatal("expected non-zero canonical block hash")
	}

	caller := tcommon.Address{0x41, 0x11, 0x22}
	contractAddr := tcommon.Address{0x41, 0xaa, 0xbb}
	// PUSH1 0x32 (50); BLOCKHASH; PUSH1 0x00; SSTORE; STOP
	runtimeCode := []byte{0x60, 0x32, 0x40, 0x60, 0x00, 0x55, 0x00}

	triggerPB := &contractpb.TriggerSmartContract{
		OwnerAddress:    caller.Bytes(),
		ContractAddress: contractAddr.Bytes(),
	}
	paramAny, err := anypb.New(triggerPB)
	if err != nil {
		t.Fatalf("anypb.New: %v", err)
	}
	tx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			FeeLimit:   100_000_000,
			Timestamp:  261 * 3000,
			Expiration: 261*3000 + 60_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TriggerSmartContract,
				Parameter: paramAny,
			}},
		},
	})
	_ = proto.Size(tx.Proto())

	runCase := func(t *testing.T, hotOnly bool) tcommon.Hash {
		t.Helper()
		kv := ethrawdb.NewMemoryDatabase()
		var anc rawdb.AncientReader = rawdb.NoopAncient{}
		if hotOnly {
			if err := rawdb.WriteBlock(kv, frozen); err != nil {
				t.Fatalf("WriteBlock hot: %v", err)
			}
		} else {
			anc = stubAncient{blocks: map[uint64][]byte{50: frozenBytes}}
		}
		buf := blockbuffer.New(kv)
		buf.BeginBlock(tcommon.Hash{0x01}, 261)

		sdb := state.NewDatabase(kv)
		statedb, err := state.New(tcommon.Hash{}, sdb)
		if err != nil {
			t.Fatalf("state.New: %v", err)
		}
		statedb.CreateAccount(caller, corepb.AccountType_Normal)
		statedb.AddBalance(caller, 1_000_000_000)
		statedb.CreateAccount(contractAddr, corepb.AccountType_Contract)
		statedb.SetCode(contractAddr, runtimeCode)
		statedb.SetContract(contractAddr, &contractpb.SmartContract{
			OriginAddress:   caller.Bytes(),
			ContractAddress: contractAddr.Bytes(),
			Bytecode:        runtimeCode,
		})

		dp := state.NewDynamicProperties()
		dp.Set("allow_creation_of_contracts", 1)
		dp.Set("energy_fee", 100)
		dp.Set("max_fee_limit", 1_000_000_000)

		store := vmKVStore{
			BufferedKVStore: buf,
			chaindb:         rawdb.NewChainDB(kv, anc),
		}
		res, err := applyTransactionWithScratch(
			statedb, dp, tx,
			260*3000, true, 261, 261*3000, 261,
			store, nil, 0, tcommon.Hash{}, caller,
			false, false, false, nil, nil, nil, nil, nil,
		)
		if err != nil {
			t.Fatalf("applyTransactionWithScratch(hotOnly=%v): %v", hotOnly, err)
		}
		if res == nil || res.ContractRet != 1 {
			t.Fatalf("applyTransactionWithScratch(hotOnly=%v) ret=%+v, want SUCCESS", hotOnly, res)
		}
		return statedb.GetState(contractAddr, tcommon.Hash{})
	}

	hotSlot := runCase(t, true)
	frozenSlot := runCase(t, false)
	if hotSlot != wantHash {
		t.Fatalf("hot BLOCKHASH(50) stored %x, want %x", hotSlot, wantHash)
	}
	if frozenSlot != wantHash {
		t.Fatalf("frozen BLOCKHASH(50) stored %x, want %x (stickyErrBufferedKV broke ancient fallback)", frozenSlot, wantHash)
	}
}

type faultInjectBufferedKV struct {
	*blockbuffer.Buffer
	getErr map[string]error
}

func (f *faultInjectBufferedKV) Get(key []byte) ([]byte, error) {
	if err, ok := f.getErr[string(key)]; ok {
		return nil, err
	}
	return f.Buffer.Get(key)
}

func TestStickyErrBufferedKVLatchesTransientGetErrors(t *testing.T) {
	ioErr := errors.New("injected transient Pebble I/O error")
	notFoundErr := errors.New("not found")

	t.Run("transient IO error on existing key with Has=(true,nil)", func(t *testing.T) {
		kv := ethrawdb.NewMemoryDatabase()
		_ = kv.Put([]byte("k-exist"), []byte("val"))
		buf := blockbuffer.New(kv)
		s := &stickyErrBufferedKV{BufferedKVStore: &faultInjectBufferedKV{
			Buffer: buf,
			getErr: map[string]error{"k-exist": ioErr},
		}}
		if _, err := s.Get([]byte("k-exist")); !errors.Is(err, ioErr) {
			t.Fatalf("Get err = %v, want %v", err, ioErr)
		}
		if !errors.Is(s.firstErr, ioErr) {
			t.Fatalf("stickyErrBufferedKV dropped transient IO error when Has=(true,nil): firstErr=%v", s.firstErr)
		}
	})

	t.Run("transient IO error on absent key with Has=(false,nil)", func(t *testing.T) {
		kv := ethrawdb.NewMemoryDatabase()
		buf := blockbuffer.New(kv)
		s := &stickyErrBufferedKV{BufferedKVStore: &faultInjectBufferedKV{
			Buffer: buf,
			getErr: map[string]error{"k-absent": ioErr},
		}}
		if _, err := s.Get([]byte("k-absent")); !errors.Is(err, ioErr) {
			t.Fatalf("Get err = %v, want %v", err, ioErr)
		}
		if !errors.Is(s.firstErr, ioErr) {
			t.Fatalf("stickyErrBufferedKV dropped transient IO error when Has=(false,nil): firstErr=%v", s.firstErr)
		}
	})

	t.Run("genuine missing key is not latched", func(t *testing.T) {
		kv := ethrawdb.NewMemoryDatabase()
		buf := blockbuffer.New(kv)
		s := &stickyErrBufferedKV{BufferedKVStore: &faultInjectBufferedKV{
			Buffer: buf,
			getErr: map[string]error{"k-missing": notFoundErr},
		}}
		_, _ = s.Get([]byte("k-missing"))
		if s.firstErr != nil {
			t.Fatalf("genuine missing key latched unexpected error: %v", s.firstErr)
		}
	})

	t.Run("not-found string on existing key is latched via Has=true", func(t *testing.T) {
		kv := ethrawdb.NewMemoryDatabase()
		_ = kv.Put([]byte("k-stale"), []byte("val"))
		buf := blockbuffer.New(kv)
		s := &stickyErrBufferedKV{BufferedKVStore: &faultInjectBufferedKV{
			Buffer: buf,
			getErr: map[string]error{"k-stale": notFoundErr},
		}}
		_, _ = s.Get([]byte("k-stale"))
		if !errors.Is(s.firstErr, notFoundErr) {
			t.Fatalf("not-found error on existing key was not latched: firstErr=%v", s.firstErr)
		}
	})
}
