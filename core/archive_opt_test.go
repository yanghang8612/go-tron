package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func newPebbleArchiveBackend(t *testing.T) (*TronBackend, tcommon.Address, tcommon.Address) {
	t.Helper()
	kv, err := pebbledb.New(t.TempDir(), 16, 16, "", false, pebbledb.DefaultOptions())
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}
	t.Cleanup(func() { _ = kv.Close() })

	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	witnessAddr := testInsertAddr(1)
	genesis := &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: witnessAddr, Balance: 99_000_000_000_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witnessAddr, VoteCount: 1, URL: "test"},
			{Address: testInsertAddr(20), VoteCount: 1, URL: "sr2"},
			{Address: testInsertAddr(21), VoteCount: 1, URL: "sr3"},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time": 1<<62 - 1,
		},
	}
	if _, _, err := SetupGenesisBlock(kv, genesis); err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	sdb := state.NewDatabaseWithConfig(rawdb.WrapKeyValueStore(kv), state.DatabaseConfig{})
	bc, err := NewBlockChain(kv, sdb, cfg)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	t.Cleanup(func() { bc.Close() })
	return &TronBackend{chain: bc}, witnessAddr, testInsertAddr(2)
}

func TestArchiveQuery_PebbleMVCCSnapshotDoesNotWaitOnChainmu(t *testing.T) {
	b, witness, recipient := newPebbleArchiveBackend(t)
	bc := b.chain

	parent := bc.genesisBlock.Hash()
	want := make([]int64, 5)
	var running int64
	for n := int64(1); n <= 4; n++ {
		amt := n * 1000
		blk := buildTransferBlock(t, n, n*3000, parent, witness, amt)
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock %d: %v", n, err)
		}
		parent = blk.Hash()
		running += amt
		want[n] = running
	}

	// Simulate an active importer or PostingPruneWorker holding BlockChain.chainmu.
	bc.chainmu.Lock()
	unlocked := false
	defer func() {
		if !unlocked {
			bc.chainmu.Unlock()
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			h := uint64(1 + (id % 4))
			got, err := b.GetBalanceAtContext(ctx, recipient, h)
			if err != nil {
				errCh <- fmt.Errorf("height %d: %w", h, err)
				return
			}
			if got != want[h] {
				errCh <- fmt.Errorf("height %d: got %d want %d", h, got, want[h])
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("archive read blocked or failed while chainmu held: %v", err)
	}

	bc.chainmu.Unlock()
	unlocked = true
}

func TestArchiveBatchContextSharesSingleMVCCSnapshot(t *testing.T) {
	b, witness, recipient := newPebbleArchiveBackend(t)
	bc := b.chain

	parent := bc.genesisBlock.Hash()
	want := make([]int64, 4)
	var running int64
	for n := int64(1); n <= 3; n++ {
		amt := n * 500
		blk := buildTransferBlock(t, n, n*3000, parent, witness, amt)
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock %d: %v", n, err)
		}
		parent = blk.Hash()
		running += amt
		want[n] = running
	}

	batchCtx, finishBatch := b.BeginBatchContext(context.Background())
	batchState := archiveBatchFromContext(batchCtx)
	if batchState == nil {
		t.Fatal("BeginBatchContext did not attach archiveBatchSharedState")
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 12)
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			h := uint64(1 + (id % 3))
			got, err := b.GetBalanceAtContext(batchCtx, recipient, h)
			if err != nil {
				errCh <- err
				return
			}
			if got != want[h] {
				errCh <- fmt.Errorf("height %d: got %d want %d", h, got, want[h])
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("batch GetBalanceAtContext: %v", err)
	}

	batchState.mu.Lock()
	hasBase := batchState.base != nil
	refsBefore := batchState.refs
	batchState.mu.Unlock()
	if !hasBase {
		t.Fatal("expected shared MVCC base snapshot to be captured")
	}
	if refsBefore != 0 {
		t.Fatalf("expected 0 active refs after batch workers finished, got %d", refsBefore)
	}

	finishBatch()
	batchState.mu.Lock()
	baseAfter := batchState.base
	closedAfter := batchState.closed
	batchState.mu.Unlock()
	if !closedAfter || baseAfter != nil {
		t.Fatalf("expected shared base closed after finishBatch, closed=%v base=%v", closedAfter, baseAfter)
	}
}

func TestReadBlockHeaderStrictMatchesFullBlock(t *testing.T) {
	b, witness, _ := archiveBackend(t)
	bc := b.chain

	blk := buildTransferBlock(t, 1, 3000, bc.genesisBlock.Hash(), witness, 1000)
	if err := bc.InsertBlock(blk); err != nil {
		t.Fatalf("InsertBlock: %v", err)
	}

	full, ok, err := rawdb.ReadBlockStrict(bc.chaindb, 1)
	if err != nil || !ok {
		t.Fatalf("ReadBlockStrict = (%v, %v, %v)", full, ok, err)
	}
	hdr, ok, err := rawdb.ReadBlockHeaderStrict(bc.chaindb, 1)
	if err != nil || !ok {
		t.Fatalf("ReadBlockHeaderStrict = (%v, %v, %v)", hdr, ok, err)
	}
	if hdr.Number() != full.Number() || hdr.Timestamp() != full.Timestamp() ||
		hdr.Hash() != full.Hash() || hdr.ParentHash() != full.ParentHash() ||
		hdr.WitnessAddress() != full.WitnessAddress() {
		t.Fatalf("header mismatch: got num=%d ts=%d hash=%x parent=%x witness=%x, want num=%d ts=%d hash=%x parent=%x witness=%x",
			hdr.Number(), hdr.Timestamp(), hdr.Hash(), hdr.ParentHash(), hdr.WitnessAddress(),
			full.Number(), full.Timestamp(), full.Hash(), full.ParentHash(), full.WitnessAddress())
	}
	if len(hdr.Transactions()) != 0 {
		t.Fatalf("expected header-only decode to skip transactions, got %d txs", len(hdr.Transactions()))
	}
}

func TestFastHexHelpersAndEstimateRPCLogJSONBytesLowerBound(t *testing.T) {
	for _, v := range []uint64{0, 1, 15, 16, 255, 81_000_000, ^uint64(0)} {
		if got, want := fastHexUint64(v), fmt.Sprintf("0x%x", v); got != want {
			t.Fatalf("fastHexUint64(%d) = %q, want %q", v, got, want)
		}
	}
	for _, b := range [][]byte{nil, {}, {0x00}, {0x0a, 0xbc}, make([]byte, 32), make([]byte, 33)} {
		if len(b) == 32 {
			b[0] = 0xde
			b[31] = 0xad
		}
		if len(b) == 33 {
			b[0] = 0x01
			b[32] = 0xff
		}
		if got, want := fastHexBytes(b), fmt.Sprintf("0x%x", b); got != want {
			t.Fatalf("fastHexBytes(%x) = %q, want %q", b, got, want)
		}
		if got, want := fastHexTopic(b), fmt.Sprintf("0x%064x", b); got != want {
			t.Fatalf("fastHexTopic(%x) = %q, want %q", b, got, want)
		}
	}
	for _, rawAddr := range [][]byte{nil, {0x01, 0x02}, make([]byte, 20), append([]byte{0x41}, make([]byte, 20)...)} {
		start := 0
		if len(rawAddr) > 20 {
			start = len(rawAddr) - 20
		}
		if got, want := rpcLogAddress(rawAddr), fmt.Sprintf("0x%x", rawAddr[start:]); got != want {
			t.Fatalf("rpcLogAddress(%x) = %q, want %q", rawAddr, got, want)
		}
	}

	// Verify estimateRPCLogJSONBytes is ALWAYS <= len(json.Marshal(log)) (strict lower bound).
	samples := []*jsonrpc.RPCLog{
		{Address: "0x", Topics: []string{}, Data: "0x", BlockNumber: "0x0", TransactionHash: "0x", TransactionIndex: "0x0", BlockHash: "0x", LogIndex: "0x0"},
		{
			Address:          "0xa614f803b6fd780986a42c78ec9c7f77e6ded13c",
			Topics:           []string{fastHexTopic([]byte{0xdd, 0xf2}), fastHexTopic([]byte{0x01})},
			Data:             fastHexBytes(make([]byte, 64)),
			BlockNumber:      fastHexUint64(81_000_000),
			BlockTimestamp:   fastHexUint64(1700000000),
			TransactionHash:  fastHexHash(tcommon.Hash{1, 2, 3}),
			TransactionIndex: fastHexUint64(42),
			BlockHash:        fastHexHash(tcommon.Hash{4, 5, 6}),
			LogIndex:         fastHexUint64(99),
		},
	}
	for i, s := range samples {
		marshaled, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		est := estimateRPCLogJSONBytes(s)
		if est > len(marshaled) {
			t.Fatalf("sample %d: estimate %d > actual json.Marshal len %d (would cause false -32003 rejection)", i, est, len(marshaled))
		}
	}
}

func TestRecentLogBloomCacheFinalizedAndReorgSafety(t *testing.T) {
	var cache recentLogBloomCache
	addrA := tcommon.BytesToAddress(append([]byte{0x41}, make([]byte, 20)...))
	addrA[20] = 0xaa
	addrB := tcommon.BytesToAddress(append([]byte{0x41}, make([]byte, 20)...))
	addrB[20] = 0xbb
	topicA := tcommon.Hash{0x11}
	topicB := tcommon.Hash{0x22}
	hash1 := tcommon.Hash{0x01}
	hash2 := tcommon.Hash{0x02}

	infos := []*corepb.TransactionInfo{{
		Log: []*corepb.TransactionInfo_Log{{
			Address: addrA[1:],
			Topics:  [][]byte{topicA[:]},
		}},
	}}
	cache.record(100, hash1, true, infos)
	cache.record(101, hash1, false, infos)

	groupsA := buildLogFilterBloomGroups(jsonrpc.LogFilter{Addresses: []tcommon.Address{addrA}, Topics: [][]tcommon.Hash{{topicA}}})
	groupsB := buildLogFilterBloomGroups(jsonrpc.LogFilter{Addresses: []tcommon.Address{addrB}, Topics: [][]tcommon.Hash{{topicB}}})

	// Solidified block 100 matches A and rejects B without needing a DB hash read.
	if may, known := cache.mayContainSolidified(100, groupsA); !known || !may {
		t.Fatalf("solidified hit A = (%v, %v), want (true, true)", may, known)
	}
	if may, known := cache.mayContainSolidified(100, groupsB); !known || may {
		t.Fatalf("solidified miss B = (%v, %v), want (false, true)", may, known)
	}
	// Unfinalized block 101 must NOT be answered by mayContainSolidified.
	if _, known := cache.mayContainSolidified(101, groupsB); known {
		t.Fatal("unfinalized block must not match mayContainSolidified")
	}
	// Unfinalized block 101 rejects B when hash matches, and returns unknown on reorg hash mismatch.
	if may, known := cache.mayContain(101, hash1, groupsB); !known || may {
		t.Fatalf("unfinalized same-hash B = (%v, %v), want (false, true)", may, known)
	}
	if _, known := cache.mayContain(101, hash2, groupsB); known {
		t.Fatal("reorged block hash must return unknown")
	}

	cache.reset()
	if _, known := cache.mayContainSolidified(100, groupsA); known {
		t.Fatal("expected unknown after reset()")
	}
}

func TestScanLogBlocksContextEarlyCutoffAndCancel(t *testing.T) {
	makeLog := func(blk uint64) *jsonrpc.RPCLog {
		return &jsonrpc.RPCLog{
			Address:          "0xa614f803b6fd780986a42c78ec9c7f77e6ded13c",
			Topics:           []string{fastHexTopic([]byte{1})},
			Data:             fastHexBytes(make([]byte, 128)),
			BlockNumber:      fastHexUint64(blk),
			TransactionHash:  fastHexHash(tcommon.Hash{1}),
			TransactionIndex: "0x0",
			BlockHash:        fastHexHash(tcommon.Hash{2}),
			LogIndex:         "0x0",
		}
	}

	blockNums := make([]uint64, 32)
	for i := range blockNums {
		blockNums[i] = uint64(i + 1)
	}
	var est int64
	_, err := scanLogBlocksContext(context.Background(), blockNums, 4, 600, &est, func(ctx context.Context, num uint64) ([]*jsonrpc.RPCLog, error) {
		return []*jsonrpc.RPCLog{makeLog(num), makeLog(num)}, nil
	})
	if !errors.Is(err, jsonrpc.ErrResponseTooLarge) {
		t.Fatalf("expected ErrResponseTooLarge, got %v", err)
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = scanLogBlocksContext(canceledCtx, blockNums, 4, 0, nil, func(ctx context.Context, num uint64) ([]*jsonrpc.RPCLog, error) {
		return nil, ctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}
