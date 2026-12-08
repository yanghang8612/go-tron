package core

import (
	"errors"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestRestartSyncFromHeightSurfacesColdBlockReadErrors(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	wantErr := errors.New("cold freezer read failed")
	chain := rawdb.NewChainDB(db, restartSyncFailingAncient{
		kind:   rawdb.AncientBlocksTable,
		number: 2,
		err:    wantErr,
	})
	bc := &BlockChain{
		db:      db,
		chaindb: chain,
		config:  params.MainnetChainConfig,
	}
	bc.currentBlock.Store(testRestartBlock(5))

	err := bc.RestartSyncFromHeight(2, &params.Genesis{Config: params.MainnetChainConfig}, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "cold freezer read failed") {
		t.Fatalf("RestartSyncFromHeight err = %v, want cold freezer read error", err)
	}
	if !strings.Contains(err.Error(), "restart sync: read block 2") {
		t.Fatalf("RestartSyncFromHeight err = %v, want restart read context", err)
	}
}

func TestPreflightRestartSyncBlocksRejectsMissingInteriorBody(t *testing.T) {
	chain := rawdb.NewMemoryChainDB()
	genesis := testRestartBlock(0)
	if err := rawdb.WriteBlock(chain, genesis); err != nil {
		t.Fatal(err)
	}
	if _, err := preflightRestartSyncBlocks(chain, 2, tcommon.Hash{2}); err == nil || !strings.Contains(err.Error(), "canonical block 1 not found") {
		t.Fatalf("preflight error = %v, want missing block 1 before reset", err)
	}
}

func TestReadRestartSyncStateRootSurfacesColdLookupErrors(t *testing.T) {
	chain := rawdb.NewMemoryChainDB()
	wantErr := errors.New("cold chain index corrupt")
	chain.SetChainIndexReader(restartSyncErrChainIndex{err: wantErr})
	block := testRestartBlock(2)

	_, err := readRestartSyncStateRoot(chain, block)
	if err == nil || !strings.Contains(err.Error(), "cold chain index corrupt") {
		t.Fatalf("readRestartSyncStateRoot err = %v, want cold chain index error", err)
	}
	if !strings.Contains(err.Error(), "read state root for block 2") {
		t.Fatalf("readRestartSyncStateRoot err = %v, want state-root context", err)
	}
}

func TestBlockChainRestartSyncFromHeightRebuildsMaterializedState(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	witness := testInsertAddr(1)
	owner := testInsertAddr(2)
	receiver := testInsertAddr(3)
	genesisBalance := int64(100_000_000)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: witness, Balance: 1_000_000},
			{Address: owner, Balance: genesisBalance},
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
	sdb := state.NewDatabase(diskdb)
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}

	blocks := make([]*types.Block, 6)
	blocks[0] = bc.CurrentBlock()
	var tx4Hash tcommon.Hash
	for i := uint64(1); i <= 5; i++ {
		parent := bc.CurrentBlock()
		var txs []*corepb.Transaction
		if i == 4 {
			tx := testRestartTransferTx(t, owner, receiver, 7_000_000)
			tx4Hash = types.NewTransactionFromPB(tx).Hash()
			txs = append(txs, tx)
		}
		block := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         int64(i),
					Timestamp:      int64(i) * 3000,
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: witness.Bytes(),
					Version:        params.BlockVersion,
				},
			},
			Transactions: txs,
		})
		if err := bc.InsertBlock(block); err != nil {
			t.Fatalf("InsertBlock(%d): %v", i, err)
		}
		blocks[i] = block
	}
	if got := bc.CurrentBlock().Number(); got != 5 {
		t.Fatalf("precondition head = %d, want 5", got)
	}
	originalHeadRoot := bc.HeadStateRoot()
	if got := readWitnessLatestBlockAtHead(t, bc, witness); got != 5 {
		t.Fatalf("precondition witness latest = %d, want 5", got)
	}
	if info := rawdb.ReadTransactionInfo(bc.ChainDB(), tx4Hash[:]); info == nil {
		t.Fatal("precondition tx4 info missing")
	}
	rawdb.WriteLatestPbftBlockNum(diskdb, 5)
	if got := rawdb.ReadLatestPbftBlockNum(diskdb); got != 5 {
		t.Fatalf("precondition latest PBFT = %d, want 5", got)
	}
	// An operator requiring a bounded rewind must not silently take this
	// fixture's reset+genesis replay path. Reject before changing the cut.
	err = bc.RestartSyncFromHeightWithOptions(2, genesis, nil, nil, RestartSyncOptions{RequireIncremental: true})
	if err == nil || !strings.Contains(err.Error(), "incremental unwind required") {
		t.Fatalf("required incremental rewind did not reject missing history: %v", err)
	}
	if bc.CurrentBlock().Hash() != blocks[5].Hash() || bc.HeadStateRoot() != originalHeadRoot || rawdb.ReadLatestPbftBlockNum(diskdb) != 5 {
		t.Fatal("refused incremental rewind changed current state")
	}

	var progress []coreRestartEvent
	err = bc.RestartSyncFromHeight(2, genesis, nil, func(p RestartSyncProgress) {
		progress = append(progress, coreRestartEvent{phase: p.Phase, block: p.Block})
	})
	if err != nil {
		t.Fatalf("RestartSyncFromHeight: %v", err)
	}

	if got := bc.CurrentBlock().Number(); got != 2 {
		t.Fatalf("head number = %d, want 2", got)
	}
	if got := bc.CurrentBlock().Hash(); got != blocks[2].Hash() {
		t.Fatalf("head hash = %x, want block2 %x", got, blocks[2].Hash())
	}
	if got := rawdb.ReadHeadBlockHash(diskdb); got != blocks[2].Hash() {
		t.Fatalf("disk head hash = %x, want %x", got, blocks[2].Hash())
	}
	if got := bc.GetBlockByNumber(3); got != nil {
		t.Fatalf("block 3 should be hidden above rewound head, got %x", got.Hash())
	}
	if got := bc.DynProps().LatestBlockHeaderNumber(); got != 2 {
		t.Fatalf("dynprops latest block = %d, want 2", got)
	}
	dpDisk := state.LoadDynamicProperties(diskdb, nil)
	if got := dpDisk.LatestBlockHeaderNumber(); got != 2 {
		t.Fatalf("disk dynprops latest block = %d, want 2", got)
	}
	if got := dpDisk.LatestBlockHeaderTimestamp(); got != blocks[2].Timestamp() {
		t.Fatalf("disk dynprops latest timestamp = %d, want %d", got, blocks[2].Timestamp())
	}
	if got := dpDisk.LatestBlockHeaderHash(); got != blocks[2].Hash() {
		t.Fatalf("disk dynprops latest hash = %x, want %x", got, blocks[2].Hash())
	}
	if got := dpDisk.LatestSolidifiedBlockNum(); got != 2 {
		t.Fatalf("disk dynprops latest solidified = %d, want 2", got)
	}
	if got := readWitnessLatestBlockAtHead(t, bc, witness); got != 2 {
		t.Fatalf("witness latest after rewind = %d, want 2", got)
	}
	w := readWitnessAtHead(t, bc, witness)
	if got := w.TotalProduced(); got != 2 {
		t.Fatalf("witness total produced after rewind = %d, want 2", got)
	}
	if info := rawdb.ReadTransactionInfo(bc.ChainDB(), tx4Hash[:]); info != nil {
		t.Fatalf("future tx info survived rewind: block=%d", info.BlockNumber)
	}
	if idx := rawdb.ReadTransactionIndex(bc.ChainDB(), tx4Hash[:]); idx != nil {
		t.Fatalf("future tx index survived rewind: %d", *idx)
	}
	if got := rawdb.ReadLatestPbftBlockNum(diskdb); got != -1 {
		t.Fatalf("future latest PBFT survived rewind: %d", got)
	}
	for _, stage := range rawdb.CanonicalExecutionStages() {
		got, ok, err := rawdb.ReadStageProgress(diskdb, stage)
		if err != nil || !ok || got != 2 {
			t.Fatalf("%s stage after rewind = %d ok=%v err=%v, want 2", stage, got, ok, err)
		}
	}
	if row, ok, err := rawdb.ReadStageProgressRow(diskdb, rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != 2 || !row.HasBlockHash || row.BlockHash != blocks[2].Hash() {
		t.Fatalf("TxLookup stage after rewind = %+v ok=%v err=%v, want block2 hash-bound", row, ok, err)
	}
	headState, err := bc.openState(bc.HeadStateRoot())
	if err != nil {
		t.Fatalf("open rewound state: %v", err)
	}
	if got := headState.GetBalance(owner); got != genesisBalance {
		t.Fatalf("owner balance after rewind = %d, want genesis balance %d", got, genesisBalance)
	}
	if len(progress) == 0 || progress[len(progress)-1] != (coreRestartEvent{phase: "done", block: 2}) {
		t.Fatalf("progress did not finish at done/2: %+v", progress)
	}
	wantProgress := []coreRestartEvent{
		{phase: "reset", block: 0},
		{phase: "genesis", block: 0},
		{phase: "replay", block: 1},
		{phase: "replay", block: 2},
		{phase: "flush", block: 2},
		{phase: "done", block: 2},
	}
	if len(progress) != len(wantProgress) {
		t.Fatalf("progress = %+v, want %+v", progress, wantProgress)
	}
	for i := range wantProgress {
		if progress[i] != wantProgress[i] {
			t.Fatalf("progress[%d] = %+v, want %+v (all=%+v)", i, progress[i], wantProgress[i], progress)
		}
	}

	progress = progress[:0]
	if err := bc.replayStoredBlocksToHeight(5, 2, func(p RestartSyncProgress) {
		progress = append(progress, coreRestartEvent{phase: p.Phase, block: p.Block})
	}); err != nil {
		t.Fatalf("ReplayStoredBlocksToHeight: %v", err)
	}
	if got := bc.CurrentBlock(); got.Number() != 5 || got.Hash() != blocks[5].Hash() {
		t.Fatalf("stored replay head = #%d %x, want #5 %x", got.Number(), got.Hash(), blocks[5].Hash())
	}
	if got := bc.HeadStateRoot(); got != originalHeadRoot {
		t.Fatalf("stored replay root = %x, want original %x", got, originalHeadRoot)
	}
	if info := rawdb.ReadTransactionInfo(bc.ChainDB(), tx4Hash[:]); info == nil || info.BlockNumber != 4 {
		t.Fatalf("stored replay tx4 info = %+v, want block 4", info)
	}
	wantReplayProgress := []coreRestartEvent{{phase: "replay", block: 4}, {phase: "replay", block: 5}, {phase: "flush", block: 5}, {phase: "done", block: 5}}
	if len(progress) != len(wantReplayProgress) {
		t.Fatalf("stored replay progress = %+v, want %+v", progress, wantReplayProgress)
	}
	for i := range wantReplayProgress {
		if progress[i] != wantReplayProgress[i] {
			t.Fatalf("stored replay progress[%d] = %+v, want %+v", i, progress[i], wantReplayProgress[i])
		}
	}
}

type coreRestartEvent struct {
	phase string
	block uint64
}

func testRestartBlock(number uint64) *types.Block {
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    int64(number),
				Timestamp: int64(number) * 3000,
				Version:   params.BlockVersion,
			},
		},
	})
}

type restartSyncFailingAncient struct {
	kind   string
	number uint64
	err    error
}

func (a restartSyncFailingAncient) Ancient(kind string, number uint64) ([]byte, error) {
	if kind == a.kind && number == a.number {
		return nil, a.err
	}
	return nil, rawdb.ErrNotInAncient
}

func (a restartSyncFailingAncient) AncientRange(string, uint64, uint64, uint64) ([][]byte, error) {
	return nil, rawdb.ErrNotInAncient
}

func (a restartSyncFailingAncient) AncientCount(string) (uint64, error) {
	return 0, nil
}

func (a restartSyncFailingAncient) HasAncient(kind string, number uint64) (bool, error) {
	return kind == a.kind && number == a.number, nil
}

type restartSyncErrChainIndex struct {
	err error
}

func (i restartSyncErrChainIndex) BlockNumberByHash(tcommon.Hash) (uint64, bool, error) {
	return 0, false, i.err
}

func (i restartSyncErrChainIndex) TransactionBlockNumberByHash(tcommon.Hash) (uint64, bool, error) {
	return 0, false, i.err
}

func testRestartTransferTx(t *testing.T, from, to tcommon.Address, amount int64) *corepb.Transaction {
	t.Helper()
	tc := &contractpb.TransferContract{
		OwnerAddress: from.Bytes(),
		ToAddress:    to.Bytes(),
		Amount:       amount,
	}
	param, err := anypb.New(tc)
	if err != nil {
		t.Fatalf("pack transfer: %v", err)
	}
	return &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Expiration: 60_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: param,
			}},
		},
	}
}

// TestRestartSyncFromHeightIncrementalUnwind verifies the fast incremental
// unwind path: with HistoryEnabled=true, RestartSyncFromHeight rewinds via
// inverse-delta commitment unwind (no full Rebuild scan) and leaves the chain
// in byte-equivalent end state to the reset+replay path.
//
// Two invariants are enforced:
//  1. Incrementality: Rebuild is never called (rebuildSpyHook stays false);
//     progress phases contain "unwind", not "genesis"/"replay".
//  2. Equivalence anchor: a second chain built straight to height 2 from the
//     same genesis has the same HeadStateRoot as the rewound chain, proving
//     that no orphan namespace leaked through.
func TestRestartSyncFromHeightIncrementalUnwind(t *testing.T) {
	// -------------------------------------------------------------------
	// Chain setup: same genesis / block structure as the existing
	// reset+replay test, but with HistoryEnabled=true.
	// -------------------------------------------------------------------
	diskdb := ethrawdb.NewMemoryDatabase()
	witness := testInsertAddr(1)
	owner := testInsertAddr(2)
	receiver := testInsertAddr(3)
	genesisBalance := int64(100_000_000)

	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true

	genesis := &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: witness, Balance: 1_000_000},
			{Address: owner, Balance: genesisBalance},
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
	sdb := state.NewDatabase(diskdb)
	bc, err := NewBlockChain(diskdb, sdb, cfg)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer bc.Close()

	blocks := make([]*types.Block, 6)
	blocks[0] = bc.CurrentBlock()
	var tx4Hash tcommon.Hash
	for i := uint64(1); i <= 5; i++ {
		parent := bc.CurrentBlock()
		var txs []*corepb.Transaction
		if i == 4 {
			tx := testRestartTransferTx(t, owner, receiver, 7_000_000)
			tx4Hash = types.NewTransactionFromPB(tx).Hash()
			txs = append(txs, tx)
		}
		block := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         int64(i),
					Timestamp:      int64(i) * 3000,
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: witness.Bytes(),
					Version:        params.BlockVersion,
				},
			},
			Transactions: txs,
		})
		if err := bc.InsertBlock(block); err != nil {
			t.Fatalf("InsertBlock(%d): %v", i, err)
		}
		blocks[i] = block
	}
	if got := bc.CurrentBlock().Number(); got != 5 {
		t.Fatalf("precondition head = %d, want 5", got)
	}
	if pending, ok := bc.cycleRewards.PendingCycleReward(7, witness); !ok || pending != 8_000 {
		t.Fatalf("precondition pending cycle reward = %d ok=%v, want 8000/true", pending, ok)
	}
	rawdb.WriteLatestPbftBlockNum(diskdb, 5)

	// -------------------------------------------------------------------
	// Incrementality spy: assert Rebuild is NEVER called.
	// -------------------------------------------------------------------
	rebuildCalled := false
	domains.SetRebuildSpyHook(func() { rebuildCalled = true })
	defer domains.SetRebuildSpyHook(nil)

	// -------------------------------------------------------------------
	// Invoke RestartSyncFromHeight(2) via the incremental path.
	// -------------------------------------------------------------------
	var progress []coreRestartEvent
	err = bc.RestartSyncFromHeightWithOptions(2, genesis, nil, func(p RestartSyncProgress) {
		progress = append(progress, coreRestartEvent{phase: p.Phase, block: p.Block})
	}, RestartSyncOptions{RequireIncremental: true})
	if err != nil {
		t.Fatalf("RestartSyncFromHeight: %v", err)
	}

	// -------------------------------------------------------------------
	// Incrementality assertions.
	// -------------------------------------------------------------------
	if rebuildCalled {
		t.Error("Rebuild was called during incremental unwind — should never happen")
	}
	// Phase sequence must be: reset/0, unwind/2, flush/2, done/2
	wantProgress := []coreRestartEvent{
		{phase: "reset", block: 0},
		{phase: "unwind", block: 2},
		{phase: "flush", block: 2},
		{phase: "done", block: 2},
	}
	if len(progress) != len(wantProgress) {
		t.Fatalf("progress = %+v, want %+v", progress, wantProgress)
	}
	for i := range wantProgress {
		if progress[i] != wantProgress[i] {
			t.Fatalf("progress[%d] = %+v, want %+v (all=%+v)", i, progress[i], wantProgress[i], progress)
		}
	}
	for _, ev := range progress {
		if ev.phase == "genesis" || ev.phase == "replay" {
			t.Fatalf("incremental path emitted %q phase — should be absent", ev.phase)
		}
	}

	// -------------------------------------------------------------------
	// End-state assertions (identical to the existing reset+replay test).
	// -------------------------------------------------------------------
	if got := bc.CurrentBlock().Number(); got != 2 {
		t.Fatalf("head number = %d, want 2", got)
	}
	if got := bc.CurrentBlock().Hash(); got != blocks[2].Hash() {
		t.Fatalf("head hash = %x, want block2 %x", got, blocks[2].Hash())
	}
	if got := rawdb.ReadHeadBlockHash(diskdb); got != blocks[2].Hash() {
		t.Fatalf("disk head hash = %x, want %x", got, blocks[2].Hash())
	}
	if got := bc.GetBlockByNumber(3); got != nil {
		t.Fatalf("block 3 should be hidden above rewound head, got %x", got.Hash())
	}
	if got := bc.DynProps().LatestBlockHeaderNumber(); got != 2 {
		t.Fatalf("dynprops latest block = %d, want 2", got)
	}
	dpDisk := state.LoadDynamicProperties(diskdb, nil)
	if got := dpDisk.LatestBlockHeaderNumber(); got != 2 {
		t.Fatalf("disk dynprops latest block = %d, want 2", got)
	}
	if got := dpDisk.LatestBlockHeaderTimestamp(); got != blocks[2].Timestamp() {
		t.Fatalf("disk dynprops latest timestamp = %d, want %d", got, blocks[2].Timestamp())
	}
	if got := dpDisk.LatestBlockHeaderHash(); got != blocks[2].Hash() {
		t.Fatalf("disk dynprops latest hash = %x, want %x", got, blocks[2].Hash())
	}
	if got := dpDisk.LatestSolidifiedBlockNum(); got != 2 {
		t.Fatalf("disk dynprops latest solidified = %d, want 2", got)
	}
	if got := readWitnessLatestBlockAtHead(t, bc, witness); got != 2 {
		t.Fatalf("witness latest after rewind = %d, want 2", got)
	}
	w := readWitnessAtHead(t, bc, witness)
	if got := w.TotalProduced(); got != 2 {
		t.Fatalf("witness total produced after rewind = %d, want 2", got)
	}
	if info := rawdb.ReadTransactionInfo(bc.ChainDB(), tx4Hash[:]); info != nil {
		t.Fatalf("future tx info survived rewind: block=%d", info.BlockNumber)
	}
	if idx := rawdb.ReadTransactionIndex(bc.ChainDB(), tx4Hash[:]); idx != nil {
		t.Fatalf("future tx index survived rewind: %d", *idx)
	}
	if got := rawdb.ReadLatestPbftBlockNum(diskdb); got != -1 {
		t.Fatalf("future latest PBFT survived rewind: %d", got)
	}
	if pending, ok := bc.cycleRewards.PendingCycleReward(7, witness); !ok || pending != 3_200 {
		t.Fatalf("pending cycle reward after rewind = %d ok=%v, want 3200/true", pending, ok)
	}
	if cycle, rewards, ok, err := rawdb.ReadCycleRewardPending(diskdb); err != nil || !ok || cycle != 7 || rewards[witness] != 3_200 {
		t.Fatalf("persisted pending cycle reward after rewind: cycle=%d reward=%d ok=%v err=%v, want 7/3200/true", cycle, rewards[witness], ok, err)
	}
	for _, stage := range rawdb.CanonicalExecutionStages() {
		got, ok, err := rawdb.ReadStageProgress(diskdb, stage)
		if err != nil || !ok || got != 2 {
			t.Fatalf("%s stage after rewind = %d ok=%v err=%v, want 2", stage, got, ok, err)
		}
	}
	// Inline inserts had already materialized tx lookup through block 5, so the
	// incremental rewind clamps that complete watermark to the retained canonical
	// head instead of requiring a needless rebuild of the surviving prefix.
	if row, ok, err := rawdb.ReadStageProgressRow(diskdb, rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != 2 || !row.HasBlockHash || row.BlockHash != blocks[2].Hash() {
		t.Fatalf("TxLookup stage after incremental rewind = %+v ok=%v err=%v, want block2 hash-bound", row, ok, err)
	}
	if result, err := bc.AdvanceTransactionLookupStage(10); err != nil || result.Advanced {
		t.Fatalf("advance TxLookup after incremental rewind = %+v err=%v, want already complete", result, err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(diskdb, rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != 2 || !row.HasBlockHash || row.BlockHash != blocks[2].Hash() {
		t.Fatalf("TxLookup stage after incremental verification = %+v ok=%v err=%v, want block2 hash-bound", row, ok, err)
	}
	headState, err := bc.openState(bc.HeadStateRoot())
	if err != nil {
		t.Fatalf("open rewound state: %v", err)
	}
	if got := headState.GetBalance(owner); got != genesisBalance {
		t.Fatalf("owner balance after rewind = %d, want genesis balance %d", got, genesisBalance)
	}

	// Head state root must match the persisted bsr- entry for block 2.
	wantRoot := rawdb.ReadBlockStateRoot(bc.ChainDB(), blocks[2].Hash())
	if got := bc.HeadStateRoot(); got != wantRoot {
		t.Fatalf("HeadStateRoot = %x, want bsr of block2 = %x", got, wantRoot)
	}

	// -------------------------------------------------------------------
	// Equivalence anchor: build a second chain to exactly height 2 and
	// assert it arrives at the same state root, confirming no orphan
	// namespace leaked through.
	// -------------------------------------------------------------------
	diskdb2 := ethrawdb.NewMemoryDatabase()
	if _, _, err := SetupGenesisBlock(diskdb2, genesis); err != nil {
		t.Fatalf("anchor SetupGenesisBlock: %v", err)
	}
	sdb2 := state.NewDatabase(diskdb2)
	bc2, err := NewBlockChain(diskdb2, sdb2, cfg)
	if err != nil {
		t.Fatalf("anchor NewBlockChain: %v", err)
	}
	defer bc2.Close()

	for i := uint64(1); i <= 2; i++ {
		parent := bc2.CurrentBlock()
		block := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         int64(i),
					Timestamp:      int64(i) * 3000,
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: witness.Bytes(),
					Version:        params.BlockVersion,
				},
			},
		})
		if err := bc2.InsertBlock(block); err != nil {
			t.Fatalf("anchor InsertBlock(%d): %v", i, err)
		}
	}
	// Flush anchor chain to disk so the root is persisted.
	bc2.WaitForFlushSettled()
	if err := bc2.buffer.Flush(bc2.db); err != nil {
		t.Fatalf("anchor flush: %v", err)
	}

	anchorRoot := bc2.HeadStateRoot()
	if anchorRoot == (tcommon.Hash{}) {
		t.Fatal("anchor chain HeadStateRoot is zero")
	}
	if got := bc.HeadStateRoot(); got != anchorRoot {
		t.Fatalf("rewound root %x != anchor (straight-to-2) root %x — orphan state leaked", got, anchorRoot)
	}
}

type stubRewindAncientWriter struct {
	v2Coverage   uint64
	tail         uint64
	truncateErr  error
	truncateCall uint64
	truncatedTo  uint64
}

func (s *stubRewindAncientWriter) ModifyAncients(func(rawdb.AncientWriteOp) error) (int64, error) {
	return 0, nil
}
func (s *stubRewindAncientWriter) TruncateHead(items uint64) (uint64, error) {
	s.truncateCall++
	s.truncatedTo = items
	if s.truncateErr != nil {
		return 0, s.truncateErr
	}
	if s.v2Coverage > 0 && items < s.v2Coverage {
		return 0, errors.New("head truncation below immutable V2 coverage")
	}
	return items, nil
}
func (s *stubRewindAncientWriter) Sync() error          { return nil }
func (s *stubRewindAncientWriter) V2Coverage() uint64   { return s.v2Coverage }
func (s *stubRewindAncientWriter) Tail() (uint64, error) { return s.tail, nil }

func setupTestRewindChain(t *testing.T, historyEnabled bool, blocksCount uint64) (ethdb.Database, *BlockChain, *params.Genesis, []*types.Block) {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	witness := testInsertAddr(1)
	owner := testInsertAddr(2)
	receiver := testInsertAddr(3)
	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = historyEnabled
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
	sdb := state.NewDatabase(diskdb)
	bc, err := NewBlockChain(diskdb, sdb, cfg)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	blocks := make([]*types.Block, blocksCount+1)
	blocks[0] = bc.CurrentBlock()
	for i := uint64(1); i <= blocksCount; i++ {
		parent := bc.CurrentBlock()
		var txs []*corepb.Transaction
		if i == 3 {
			txs = append(txs, testRestartTransferTx(t, owner, receiver, 1_000_000))
		}
		block := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         int64(i),
					Timestamp:      int64(i) * 3000,
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: witness.Bytes(),
					Version:        params.BlockVersion,
				},
			},
			Transactions: txs,
		})
		if err := bc.InsertBlock(block); err != nil {
			t.Fatalf("InsertBlock(%d): %v", i, err)
		}
		blocks[i] = block
	}
	bc.WaitForFlushSettled()
	if err := bc.buffer.Flush(bc.db); err != nil {
		t.Fatalf("flush test chain: %v", err)
	}
	return diskdb, bc, genesis, blocks
}

func TestRestartSyncIncrementalUnwindRejectsBelowV2CoverageWithoutBrickingDB(t *testing.T) {
	diskdb, bc, genesis, blocks := setupTestRewindChain(t, true, 5)
	origRoot := bc.HeadStateRoot()

	ancient := &stubRewindAncientWriter{v2Coverage: 4}
	err := bc.RestartSyncFromHeight(2, genesis, ancient, nil)
	if err == nil || !strings.Contains(err.Error(), "below immutable V2 coverage") {
		t.Fatalf("RestartSyncFromHeight(2) err = %v, want V2 coverage error", err)
	}
	if ancient.truncateCall != 0 {
		t.Fatalf("TruncateHead called %d times, want 0", ancient.truncateCall)
	}
	if pending, err := rawdb.StateCommitmentUnwindCleanupPending(diskdb); err != nil || pending {
		t.Fatalf("StateCommitmentUnwindCleanupPending = %v err=%v, want false/nil (must not brick DB)", pending, err)
	}
	if bc.CurrentBlock().Hash() != blocks[5].Hash() || bc.HeadStateRoot() != origRoot {
		t.Fatal("failed rewind mutated live head or root")
	}
	if err := bc.Close(); err != nil {
		t.Fatalf("close chain: %v", err)
	}
	reopened, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), genesis.Config)
	if err != nil {
		t.Fatalf("reopen chain after rejected rewind failed (DB bricked): %v", err)
	}
	defer reopened.Close()
	if reopened.CurrentBlock().Number() != 5 {
		t.Fatalf("reopened head = %d, want 5", reopened.CurrentBlock().Number())
	}
}

func TestRestartSyncRejectsBelowLowestBlockNum(t *testing.T) {
	_, bc, genesis, blocks := setupTestRewindChain(t, true, 5)
	defer bc.Close()
	origRoot := bc.HeadStateRoot()

	if err := rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageChainBlockExpiry, 3, blocks[3].Hash()); err != nil {
		t.Fatalf("write StageChainBlockExpiry: %v", err)
	}
	for _, target := range []uint64{0, 2} {
		err := bc.RestartSyncFromHeight(target, genesis, nil, nil)
		if err == nil || !strings.Contains(err.Error(), "below lowest retained block 3") {
			t.Fatalf("RestartSyncFromHeight(%d) err = %v, want below lowest retained block error", target, err)
		}
	}
	if bc.CurrentBlock().Number() != 5 || bc.HeadStateRoot() != origRoot {
		t.Fatal("rejected expiry-bound rewind mutated head or root")
	}
}

func TestIncrementalUnwindRewindsFreezerStages(t *testing.T) {
	_, bc, genesis, blocks := setupTestRewindChain(t, true, 5)
	defer bc.Close()

	for _, stage := range []rawdb.StageID{
		rawdb.StageChainFreezer,
		rawdb.StageChainFreezerStateRootPrune,
		rawdb.StageChainFreezerBlockHashPrune,
	} {
		if err := rawdb.WriteStageProgressWithHash(bc.db, stage, 5, blocks[5].Hash()); err != nil {
			t.Fatalf("seed %s: %v", stage, err)
		}
	}
	if err := rawdb.WriteStageProgress(bc.db, rawdb.StageFreezerTxIndexPrune, 6); err != nil {
		t.Fatalf("seed StageFreezerTxIndexPrune: %v", err)
	}

	ancient := &stubRewindAncientWriter{}
	if err := bc.RestartSyncFromHeight(2, genesis, ancient, nil); err != nil {
		t.Fatalf("RestartSyncFromHeight(2): %v", err)
	}
	if ancient.truncateCall != 1 || ancient.truncatedTo != 3 {
		t.Fatalf("ancient truncate = calls:%d to:%d, want 1/3", ancient.truncateCall, ancient.truncatedTo)
	}
	for _, stage := range []rawdb.StageID{
		rawdb.StageChainFreezer,
		rawdb.StageChainFreezerStateRootPrune,
		rawdb.StageChainFreezerBlockHashPrune,
	} {
		row, ok, err := rawdb.ReadStageProgressRow(bc.db, stage)
		if err != nil || !ok || row.BlockNum != 2 || !row.HasBlockHash || row.BlockHash != blocks[2].Hash() {
			t.Fatalf("%s after unwind = %+v ok=%v err=%v, want block 2 hash-bound", stage, row, ok, err)
		}
	}
	if got, ok, err := rawdb.ReadStageProgress(bc.db, rawdb.StageFreezerTxIndexPrune); err != nil || !ok || got != 3 {
		t.Fatalf("StageFreezerTxIndexPrune after unwind = %d ok=%v err=%v, want 3", got, ok, err)
	}
	rows := make(map[rawdb.StageID]rawdb.StageProgress)
	for _, stage := range rawdb.KnownStageProgressStages() {
		if row, ok, err := rawdb.ReadStageProgressRow(bc.db, stage); err != nil {
			t.Fatalf("ReadStageProgressRow(%s): %v", stage, err)
		} else if ok {
			rows[stage] = row
		}
	}
	if issues := rawdb.CheckStageProgressOrder(rows); len(issues) != 0 {
		t.Fatalf("CheckStageProgressOrder issues after unwind = %+v, want none", issues)
	}
}

func TestReplayStoredBlocksPreflightRejectsInteriorGapBeforeMutation(t *testing.T) {
	_, bc, genesis, blocks := setupTestRewindChain(t, true, 5)
	defer bc.Close()

	if err := bc.RestartSyncFromHeight(1, genesis, nil, nil); err != nil {
		t.Fatalf("RestartSyncFromHeight(1): %v", err)
	}
	head1Root := bc.HeadStateRoot()
	// Delete block 4 (inside batch 2 when batchSize=2: batch1=[2,3], batch2=[4,5]).
	if err := rawdb.DeleteFrozenBlockRange(bc.db, blocks[4].Number(), blocks[4].Number()); err != nil {
		t.Fatalf("DeleteFrozenBlockRange(4): %v", err)
	}

	err := bc.replayStoredBlocksToHeight(5, 2, nil)
	if err == nil || !strings.Contains(err.Error(), "preflight: block 4 not found") {
		t.Fatalf("replayStoredBlocksToHeight err = %v, want preflight missing block 4", err)
	}
	if got := bc.CurrentBlock().Number(); got != 1 {
		t.Fatalf("head after failed replay = %d, want 1 (batch 1 must not have committed)", got)
	}
	if got := bc.HeadStateRoot(); got != head1Root {
		t.Fatalf("root after failed replay changed: %x != %x", got, head1Root)
	}
}

type tailOnlyAncientReader struct {
	rawdb.NoopAncient
	tail uint64
}

func (r tailOnlyAncientReader) Tail() (uint64, error) { return r.tail, nil }

type staticCoveringAncientReader struct {
	rawdb.NoopAncient
	maxBlock uint64
}

func (r staticCoveringAncientReader) HasAncient(_ string, number uint64) (bool, error) {
	return number <= r.maxBlock, nil
}

func TestBlockChainLowestBlockNumFallsBackToAncientTail(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	// 1. Direct local tail with missing StageChainBlockExpiry (crash window).
	bc := &BlockChain{
		db:      db,
		chaindb: rawdb.NewChainDB(db, rawdb.NewFallbackAncientReader(tailOnlyAncientReader{tail: 128}, rawdb.NoopAncient{})),
	}
	if got := bc.LowestBlockNum(); got != 128 {
		t.Fatalf("LowestBlockNum with missing stage = %d, want 128", got)
	}
	// 2. Stage lagging behind ancient tail takes max(stage, ancient.Tail()).
	if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageChainBlockExpiry, 64, tcommon.Hash{64}); err != nil {
		t.Fatalf("write stage: %v", err)
	}
	if got := bc.LowestBlockNum(); got != 128 {
		t.Fatalf("LowestBlockNum with stale stage 64 = %d, want 128", got)
	}
	// 3. Stage ahead of ancient tail takes max(stage, ancient.Tail()).
	if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageChainBlockExpiry, 256, tcommon.Hash{255}); err != nil {
		t.Fatalf("write stage 256: %v", err)
	}
	if got := bc.LowestBlockNum(); got != 256 {
		t.Fatalf("LowestBlockNum with stage 256 = %d, want 256", got)
	}
	// 4. Cold fallback covering the local tail reports 0 from AncientTail().
	coldCovered := rawdb.NewChainDB(db, rawdb.NewFallbackAncientReader(tailOnlyAncientReader{tail: 128}, staticCoveringAncientReader{maxBlock: 127}))
	if tail, err := coldCovered.AncientTail(); err != nil || tail != 0 {
		t.Fatalf("cold-covered AncientTail() = %d err=%v, want 0/nil", tail, err)
	}
}
