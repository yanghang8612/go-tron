package core

import (
	"errors"
	"strings"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/params"
)

func TestRewindIncrementalRehydratesPendingTxIndex(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	witnessKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	witness := crypto.PubkeyToAddress(&witnessKey.PublicKey)
	senderKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	sender := crypto.PubkeyToAddress(&senderKey.PublicKey)
	receiver := testInsertAddr(0x63)

	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true

	genesis := &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: witness, Balance: 100_000_000_000},
			{Address: sender, Balance: 100_000_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witness, VoteCount: 1000, URL: "http://w"},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time":     1<<62 - 1,
			"change_delegation":         1,
			"current_cycle_number":      7,
			"witness_pay_per_block":     1_000,
			"witness_127_pay_per_block": 1_000,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}

	openChain := func(withEngine bool) *BlockChain {
		t.Helper()
		bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), cfg)
		if err != nil {
			t.Fatalf("NewBlockChain: %v", err)
		}
		if withEngine {
			bc.SetEngine(dpos.New(bc))
		}
		return bc
	}

	bc := openChain(true)
	genBlock := bc.CurrentBlock()
	parent := genBlock
	blocks := make([]*types.Block, 0, 5)
	txs := make([]*types.Transaction, 0, 5)
	for n := uint64(1); n <= 5; n++ {
		tx := makeSignedTransferTxForCompat(t, senderKey, receiver, int64(n)*100_000, genBlock, 600_000, []byte{byte(n)})
		blk := makeSignedBlockForCompat(t, n, int64(n)*int64(params.BlockProducedInterval), parent, witness, witnessKey, tx)
		blocks = append(blocks, blk)
		txs = append(txs, tx)
		parent = blk
	}

	// Deferred-TxLookup bulk sync leaves StageTxLookup at 0 while blocks 1..5 commit.
	if err := bc.InsertSyncBlocksWithStageHook(blocks, nil); err != nil {
		t.Fatalf("InsertSyncBlocksWithStageHook: %v", err)
	}
	if err := bc.Close(); err != nil {
		t.Fatalf("Close after sync: %v", err)
	}

	// Reopen and perform incremental unwind to H=2 with StageTxLookup still at 0.
	bc = openChain(true)
	rowBefore, ok, err := rawdb.ReadStageProgressRow(diskdb, rawdb.StageTxLookup)
	if err != nil || !ok || rowBefore.BlockNum != 0 {
		t.Fatalf("StageTxLookup before unwind = (%+v, %v, %v), want block 0", rowBefore, ok, err)
	}
	for i, tx := range txs {
		if !bc.HasTransaction(tx.Hash()) {
			t.Fatalf("tx %d missing before unwind", i+1)
		}
	}

	if err := bc.RestartSyncFromHeightWithOptions(2, genesis, nil, nil, RestartSyncOptions{RequireIncremental: true}); err != nil {
		t.Fatalf("RestartSyncFromHeightWithOptions(2): %v", err)
	}
	if bc.CurrentBlock().Number() != 2 || bc.CurrentBlock().Hash() != blocks[1].Hash() {
		t.Fatalf("head after unwind = #%d %x, want #2 %x", bc.CurrentBlock().Number(), bc.CurrentBlock().Hash(), blocks[1].Hash())
	}

	// Retained txs in (StageTxLookup=0, H=2] MUST remain visible immediately.
	for i := 0; i < 2; i++ {
		if !bc.HasTransaction(txs[i].Hash()) {
			t.Fatalf("retained block %d tx missing from HasTransaction after incremental unwind", i+1)
		}
	}
	// Orphaned txs in (H=2, oldHead=5] MUST be cleared.
	for i := 2; i < 5; i++ {
		if bc.HasTransaction(txs[i].Hash()) {
			t.Fatalf("orphaned block %d tx still visible after incremental unwind", i+1)
		}
	}

	// Pool duplicate validation MUST reject retained txs in (StageTxLookup, H].
	for i := 0; i < 2; i++ {
		if err := bc.ValidateTransaction(txs[i]); !errors.Is(err, ErrDuplicateTransaction) {
			t.Fatalf("ValidateTransaction(retained block %d tx) = %v, want ErrDuplicateTransaction", i+1, err)
		}
	}

	// Block insertion at H+1 containing a retained tx from (StageTxLookup, H] MUST fail with ErrDuplicateTransaction.
	dupBlock := makeSignedBlockForCompat(t, 3, 3*int64(params.BlockProducedInterval), blocks[1], witness, witnessKey, txs[1])
	if err := bc.InsertBlock(dupBlock); !errors.Is(err, ErrDuplicateTransaction) {
		t.Fatalf("InsertBlock(dup of block 2 tx) = %v, want ErrDuplicateTransaction", err)
	}

	// Close + reopen before StageTxLookup catchup: startup hydration stays consistent.
	if err := bc.Close(); err != nil {
		t.Fatalf("Close after unwind: %v", err)
	}
	bc = openChain(true)
	for i := 0; i < 2; i++ {
		if !bc.HasTransaction(txs[i].Hash()) {
			t.Fatalf("retained block %d tx missing after reopen before catchup", i+1)
		}
		if err := bc.ValidateTransaction(txs[i]); !errors.Is(err, ErrDuplicateTransaction) {
			t.Fatalf("ValidateTransaction(retained block %d tx) after reopen = %v, want ErrDuplicateTransaction", i+1, err)
		}
	}
	for i := 2; i < 5; i++ {
		if bc.HasTransaction(txs[i].Hash()) {
			t.Fatalf("orphaned block %d tx reappeared after reopen before catchup", i+1)
		}
	}

	// Re-including a previously orphaned tx in a new block at H+1 must succeed.
	reincludeBlock := makeSignedBlockForCompat(t, 3, 3*int64(params.BlockProducedInterval), blocks[1], witness, witnessKey, txs[2])
	if err := bc.InsertBlock(reincludeBlock); err != nil {
		t.Fatalf("InsertBlock(re-including orphaned tx 3 at height 3): %v", err)
	}

	// AdvanceTransactionLookupStage catches up durable tx- index cleanly.
	res, err := bc.AdvanceTransactionLookupStage(0)
	if err != nil {
		t.Fatalf("AdvanceTransactionLookupStage: %v", err)
	}
	if !res.Advanced {
		t.Fatal("expected AdvanceTransactionLookupStage to advance lagging watermark")
	}
	for i := 0; i < 3; i++ {
		if !bc.HasTransaction(txs[i].Hash()) {
			t.Fatalf("block %d tx missing after AdvanceTransactionLookupStage", i+1)
		}
	}
	for i := 3; i < 5; i++ {
		if bc.HasTransaction(txs[i].Hash()) {
			t.Fatalf("orphaned block %d tx present after AdvanceTransactionLookupStage", i+1)
		}
	}

	// Duplicate rejection still holds after StageTxLookup catchup and after close+reopen.
	if err := bc.ValidateTransaction(txs[1]); !errors.Is(err, ErrDuplicateTransaction) {
		t.Fatalf("ValidateTransaction(block 2 tx) after catchup = %v, want ErrDuplicateTransaction", err)
	}
	if err := bc.Close(); err != nil {
		t.Fatalf("Close after catchup: %v", err)
	}
	bc = openChain(true)
	defer bc.Close()
	for i := 0; i < 3; i++ {
		if !bc.HasTransaction(txs[i].Hash()) {
			t.Fatalf("block %d tx missing after reopen post-catchup", i+1)
		}
	}
	for i := 3; i < 5; i++ {
		if bc.HasTransaction(txs[i].Hash()) {
			t.Fatalf("orphaned block %d tx present after reopen post-catchup", i+1)
		}
	}
	dupBlock4 := makeSignedBlockForCompat(t, 4, 4*int64(params.BlockProducedInterval), reincludeBlock, witness, witnessKey, txs[0])
	if err := bc.InsertBlock(dupBlock4); !errors.Is(err, ErrDuplicateTransaction) {
		t.Fatalf("InsertBlock(dup of block 1 tx after catchup+reopen) = %v, want ErrDuplicateTransaction", err)
	}
}

func TestHydratePendingTxIndexSurfacesCorruptBlockError(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	witness := testInsertAddr(1)
	owner := testInsertAddr(2)
	receiver := testInsertAddr(3)

	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	genesis := &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: witness, Balance: 1_000_000},
			{Address: owner, Balance: 100_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witness, VoteCount: 1000, URL: "http://w"},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time": 1<<62 - 1,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), cfg)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer bc.Close()

	parent := bc.CurrentBlock().Hash()
	var blocks []*types.Block
	for n := int64(1); n <= 2; n++ {
		blk := buildTransferBlockTo(t, n, n*3000, parent, witness, owner, receiver, n*1000)
		blocks = append(blocks, blk)
		parent = blk.Hash()
	}
	if err := bc.InsertSyncBlocksWithStageHook(blocks, nil); err != nil {
		t.Fatalf("InsertSyncBlocksWithStageHook: %v", err)
	}

	// Corrupt canonical block 1 protobuf payload in storage.
	if err := diskdb.Put(rawdb.BlockStorageKey(1), []byte{0xff, 0xff, 0xff, 0xff}); err != nil {
		t.Fatalf("Put corrupt block: %v", err)
	}

	err = bc.hydratePendingTxIndexLocked()
	if err == nil {
		t.Fatal("hydratePendingTxIndexLocked succeeded on corrupt block row, want decode error")
	}
	if strings.Contains(err.Error(), "missing canonical block") {
		t.Fatalf("corrupt block masked as missing: %v", err)
	}
	if !strings.Contains(err.Error(), "decode") {
		t.Fatalf("hydratePendingTxIndexLocked err = %v, want decode error context", err)
	}
}

func TestRewindIncrementalTruncatesPackedPostingsAndResyncFindsDivergentChange(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	witnessKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	witness := crypto.PubkeyToAddress(&witnessKey.PublicKey)
	senderKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	sender := crypto.PubkeyToAddress(&senderKey.PublicKey)
	receiver := testInsertAddr(0x74)
	other := testInsertAddr(0x75)

	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	genesis := &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: witness, Balance: 100_000_000_000},
			{Address: sender, Balance: 100_000_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witness, VoteCount: 1000, URL: "http://w"},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time":     1<<62 - 1,
			"change_delegation":         1,
			"current_cycle_number":      7,
			"witness_pay_per_block":     1_000,
			"witness_127_pay_per_block": 1_000,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	openChain := func() *BlockChain {
		t.Helper()
		chain, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), cfg)
		if err != nil {
			t.Fatalf("NewBlockChain: %v", err)
		}
		chain.SetEngine(dpos.New(chain))
		return chain
	}
	bc := openChain()
	defer func() {
		if bc != nil {
			_ = bc.Close()
		}
	}()

	genBlock := bc.CurrentBlock()
	parent := genBlock
	blocksA := make([]*types.Block, 0, 6)
	for n := uint64(1); n <= 6; n++ {
		to := other
		if n == 2 || n == 6 {
			to = receiver
		}
		tx := makeSignedTransferTxForCompat(t, senderKey, to, int64(n)*100_000, genBlock, 600_000, []byte{'A', byte(n)})
		blk := makeSignedBlockForCompat(t, n, int64(n)*int64(params.BlockProducedInterval), parent, witness, witnessKey, tx)
		blocksA = append(blocksA, blk)
		parent = blk
	}
	if err := bc.InsertSyncBlocksWithStageHook(blocksA, nil); err != nil {
		t.Fatalf("InsertSyncBlocksWithStageHook branch A: %v", err)
	}
	if err := bc.Close(); err != nil {
		t.Fatalf("Close branch A: %v", err)
	}
	bc = openChain()
	if _, err := bc.AdvanceStateHistoryIndexStage(0); err != nil {
		t.Fatalf("AdvanceStateHistoryIndexStage branch A: %v", err)
	}

	// Verify branch A recorded changes for receiver at blocks 2 and 6.
	txRange2A, ok, err := rawdb.ReadStateTxRange(diskdb, 2)
	if err != nil || !ok {
		t.Fatalf("ReadStateTxRange(2): (%+v, %v, %v)", txRange2A, ok, err)
	}
	txRange6A, ok, err := rawdb.ReadStateTxRange(diskdb, 6)
	if err != nil || !ok {
		t.Fatalf("ReadStateTxRange(6): (%+v, %v, %v)", txRange6A, ok, err)
	}
	chBefore, err := rawdb.ReadFirstStateDomainChangeByKeyBlockRange(
		diskdb, 2, 6, txRange2A.EndTxNum, txRange6A.EndTxNum,
		rawdb.StateFlatDomainAccountLatest, receiver, 0, 0, nil,
	)
	if err != nil || chBefore == nil || chBefore.BlockNum != 6 {
		t.Fatalf("branch A first change (2,6] = (%+v, %v), want block 6", chBefore, err)
	}

	// Incremental unwind to block 2 must truncate the packed [2, 6] frame to [2].
	if err := bc.RestartSyncFromHeightWithOptions(2, genesis, nil, nil, RestartSyncOptions{RequireIncremental: true}); err != nil {
		t.Fatalf("RestartSyncFromHeightWithOptions(2): %v", err)
	}

	// Resync divergent branch B mutating receiver at block 4 (not block 6).
	parent = blocksA[1]
	blocksB := make([]*types.Block, 0, 4)
	for n := uint64(3); n <= 6; n++ {
		to := other
		if n == 4 {
			to = receiver
		}
		tx := makeSignedTransferTxForCompat(t, senderKey, to, int64(n)*100_000, genBlock, 600_000, []byte{'B', byte(n)})
		blk := makeSignedBlockForCompat(t, n, int64(n)*int64(params.BlockProducedInterval), parent, witness, witnessKey, tx)
		blocksB = append(blocksB, blk)
		parent = blk
	}
	if err := bc.InsertSyncBlocksWithStageHook(blocksB, nil); err != nil {
		t.Fatalf("InsertSyncBlocksWithStageHook branch B: %v", err)
	}
	if err := bc.Close(); err != nil {
		t.Fatalf("Close branch B: %v", err)
	}
	bc = openChain()
	if _, err := bc.AdvanceStateHistoryIndexStage(0); err != nil {
		t.Fatalf("AdvanceStateHistoryIndexStage branch B: %v", err)
	}

	for _, toBlock := range []uint64{5, 6} {
		txRangeTo, ok, err := rawdb.ReadStateTxRange(diskdb, toBlock)
		if err != nil || !ok {
			t.Fatalf("ReadStateTxRange(%d): (%+v, %v, %v)", toBlock, txRangeTo, ok, err)
		}
		ch, err := rawdb.ReadFirstStateDomainChangeByKeyBlockRange(
			diskdb, 2, toBlock, txRange2A.EndTxNum, txRangeTo.EndTxNum,
			rawdb.StateFlatDomainAccountLatest, receiver, 0, 0, nil,
		)
		if err != nil {
			t.Fatalf("ReadFirstStateDomainChangeByKeyBlockRange(2..%d): %v", toBlock, err)
		}
		if ch == nil || ch.BlockNum != 4 {
			t.Fatalf("ReadFirstStateDomainChangeByKeyBlockRange(2..%d) = %+v, want block 4", toBlock, ch)
		}
	}

	// Verify historical balances through PersistentHistoryReader across blocks 2..6.
	liveState, err := state.New(bc.HeadStateRoot(), bc.stateDB)
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	histReader := state.NewPersistentHistoryReader(diskdb, liveState, 6)
	wantBalances := map[uint64]int64{
		2: 200_000,
		3: 200_000,
		4: 600_000,
		5: 600_000,
		6: 600_000,
	}
	for blkNum, wantBal := range wantBalances {
		gotBal, err := histReader.BalanceAt(receiver, blkNum)
		if err != nil {
			t.Fatalf("BalanceAt(block %d): %v", blkNum, err)
		}
		if gotBal != wantBal {
			t.Fatalf("BalanceAt(block %d) = %d, want %d", blkNum, gotBal, wantBal)
		}
	}
}
