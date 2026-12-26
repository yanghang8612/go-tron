package core

import (
	"context"
	"crypto/ecdsa"
	"encoding/binary"
	"errors"
	"strings"
	"sync"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/domains"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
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
	// No psd-BLOCK proof exists at <= 2, so LATEST_PBFT_BLOCK_NUM must be deleted
	// (-1) rather than fabricating PBFT finality at unconfirmed height 2.
	if got := rawdb.ReadLatestPbftBlockNum(diskdb); got != -1 {
		t.Fatalf("future latest PBFT survived rewind without psd-BLOCK proof: %d, want -1", got)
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
func (s *stubRewindAncientWriter) Sync() error           { return nil }
func (s *stubRewindAncientWriter) V2Coverage() uint64    { return s.v2Coverage }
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

// TestRewindResetsProposalAndVersionPassCaches verifies CHAIN-01:
// both incremental unwind and reset+replay on a warmed BlockChain where a
// proposal was processed and a fork version passed above the unwind target must
// reset proposalCache and versionPassCache so re-syncing produces the exact
// same proposal state, dynamic properties, fork decisions, and MuHash root as
// a fresh BlockChain.
func TestRewindResetsProposalAndVersionPassCaches(t *testing.T) {
	witness := testInsertAddr(1)
	const (
		baseTS        = int64(1_600_000_000_000) // after HardForkTime for Version 38
		maintInterval = int64(9_000)             // maintenance at baseTS+9000 (block 3) and baseTS+18000 (block 6)
	)

	makeGenesis := func() *params.Genesis {
		return &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: baseTS,
			Accounts: []params.GenesisAccount{
				{Address: witness, Balance: 100_000_000},
			},
			Witnesses: []params.GenesisWitness{
				{Address: witness, VoteCount: 1000, URL: "http://w"},
			},
			DynamicProperties: map[string]int64{
				"maintenance_time_interval": maintInterval,
				"next_maintenance_time":     baseTS + maintInterval,
				"proposal_expire_time":      1,
			},
		}
	}

	// Build a deterministic chain:
	// - Block 1 (ts=3000): advances next_maintenance_time (block #1 rule)
	// - Block 2 (ts=6000): normal block (unwind target!)
	// - Block 3 (ts=9000): ProposalCreateContract + ProposalApproveContract (proposal #1 sets energy_fee=500), version=38 (triggers fork version 38 pass)
	// - Block 4 (ts=12000, version=38): normal block
	// - Block 5 (ts=15000, version=38): normal block
	// - Block 6 (ts=18000, version=38): maintenance boundary -> processes proposal #1 (energy_fee=500) and activates fork version 38!
	makeProposalCreateTx := func(ts int64, energyFee int64) *types.Transaction {
		pc := &contractpb.ProposalCreateContract{
			OwnerAddress: witness.Bytes(),
			Parameters:   map[int64]int64{11: energyFee}, // param 11 = ENERGY_FEE
		}
		param, err := anypb.New(pc)
		if err != nil {
			t.Fatal(err)
		}
		return types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  ts,
				Expiration: ts + 60_000,
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_ProposalCreateContract,
					Parameter: param,
				}},
			},
		})
	}
	makeProposalApproveTx := func(ts int64, id int64) *types.Transaction {
		pa := &contractpb.ProposalApproveContract{
			OwnerAddress:  witness.Bytes(),
			ProposalId:    id,
			IsAddApproval: true,
		}
		param, err := anypb.New(pa)
		if err != nil {
			t.Fatal(err)
		}
		return types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  ts,
				Expiration: ts + 60_000,
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_ProposalApproveContract,
					Parameter: param,
				}},
			},
		})
	}
	makeBlk := func(parent *types.Block, num uint64, ts int64, ver int32, txs ...*types.Transaction) *types.Block {
		pbTxs := make([]*corepb.Transaction, len(txs))
		for i, tx := range txs {
			pbTxs[i] = tx.Proto()
		}
		return types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         int64(num),
					Timestamp:      ts,
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: witness.Bytes(),
					Version:        ver,
				},
			},
			Transactions: pbTxs,
		})
	}

	buildChain := func(t *testing.T, historyEnabled bool) (*BlockChain, *params.Genesis, []*types.Block) {
		t.Helper()
		diskdb := ethrawdb.NewMemoryDatabase()
		gen := makeGenesis()
		cfg := *params.MainnetChainConfig
		cfg.HistoryEnabled = historyEnabled
		gen.Config = &cfg
		if _, _, err := SetupGenesisBlock(diskdb, gen); err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}
		bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), gen.Config)
		if err != nil {
			t.Fatalf("NewBlockChain: %v", err)
		}
		blocks := make([]*types.Block, 7)
		blocks[0] = bc.CurrentBlock()
		blocks[1] = makeBlk(blocks[0], 1, baseTS+3_000, 27)
		blocks[2] = makeBlk(blocks[1], 2, baseTS+6_000, 27)
		blocks[3] = makeBlk(blocks[2], 3, baseTS+9_000, 38, makeProposalCreateTx(baseTS+9_000, 500), makeProposalApproveTx(baseTS+9_001, 1))
		blocks[4] = makeBlk(blocks[3], 4, baseTS+12_000, 38)
		blocks[5] = makeBlk(blocks[4], 5, baseTS+15_000, 38)
		blocks[6] = makeBlk(blocks[5], 6, baseTS+18_000, 38)
		for i := 1; i <= 6; i++ {
			if err := bc.InsertBlock(blocks[i]); err != nil {
				t.Fatalf("InsertBlock %d: %v", i, err)
			}
		}
		bc.WaitForFlushSettled()
		return bc, gen, blocks
	}

	// Alternate branch from block 2 where proposal #1 sets energy_fee=777 and version stays 27 (version 38 NOT passed).
	buildAltTail := func(b2 *types.Block) []*types.Block {
		b3 := makeBlk(b2, 3, baseTS+9_000, 27, makeProposalCreateTx(baseTS+9_000, 777), makeProposalApproveTx(baseTS+9_001, 1))
		b4 := makeBlk(b3, 4, baseTS+12_000, 27)
		b5 := makeBlk(b4, 5, baseTS+15_000, 27)
		b6 := makeBlk(b5, 6, baseTS+18_000, 27)
		return []*types.Block{b3, b4, b5, b6}
	}

	for _, mode := range []struct {
		name           string
		historyEnabled bool
	}{
		{"incremental_unwind", true},
		{"reset_replay", false},
	} {
		t.Run(mode.name, func(t *testing.T) {
			bc, gen, blocks := buildChain(t, mode.historyEnabled)
			defer bc.Close()

			// Sanity: caches are warmed above height 2!
			st6, err := bc.openState(bc.HeadStateRoot())
			if err != nil {
				t.Fatal(err)
			}
			dp6 := state.LoadDynamicProperties(bc.BufferedDB(), st6)
			if got := dp6.EnergyFee(); got != 500 {
				t.Fatalf("pre-rewind energy_fee = %d, want 500 (proposal #1 processed)", got)
			}
			// Explicitly warm versionPassCache with version 38 at height 6.
			if !bc.versionPassCache.Pass(st6, 38, blocks[6].Timestamp(), maintInterval, false) {
				t.Fatal("expected Version38 passed at height 6")
			}

			// Rewind warmed BlockChain to height 2.
			if err := bc.RestartSyncFromHeightWithOptions(2, gen, nil, nil, RestartSyncOptions{
				RequireIncremental: mode.historyEnabled,
			}); err != nil {
				t.Fatalf("RestartSyncFromHeightWithOptions(2, requireIncremental=%v): %v", mode.historyEnabled, err)
			}

			// Immediately verify cached fork pass and proposal cache were cleared!
			st2, err := bc.openState(bc.HeadStateRoot())
			if err != nil {
				t.Fatal(err)
			}
			if bc.versionPassCache.Pass(st2, 38, blocks[2].Timestamp(), maintInterval, false) {
				t.Fatal("stale versionPassCache reported Version38 passed after rewind to height 2")
			}

			// Sync alternate branch from height 2 -> 6 on the rewound warmed BlockChain.
			altTail := buildAltTail(blocks[2])
			for _, b := range altTail {
				if err := bc.InsertBlock(b); err != nil {
					t.Fatalf("InsertBlock alt %d: %v", b.Number(), err)
				}
			}
			bc.WaitForFlushSettled()

			// Fresh reference BlockChain synced directly to blocks[1..2] + altTail.
			refDB := ethrawdb.NewMemoryDatabase()
			if _, _, err := SetupGenesisBlock(refDB, gen); err != nil {
				t.Fatal(err)
			}
			refBC, err := NewBlockChain(refDB, state.NewDatabase(refDB), gen.Config)
			if err != nil {
				t.Fatal(err)
			}
			defer refBC.Close()
			for _, b := range append([]*types.Block{blocks[1], blocks[2]}, altTail...) {
				if err := refBC.InsertBlock(b); err != nil {
					t.Fatalf("ref InsertBlock %d: %v", b.Number(), err)
				}
			}
			refBC.WaitForFlushSettled()

			gotState, err := bc.openState(bc.HeadStateRoot())
			if err != nil {
				t.Fatal(err)
			}
			refState, err := refBC.openState(refBC.HeadStateRoot())
			if err != nil {
				t.Fatal(err)
			}
			gotDP := state.LoadDynamicProperties(bc.BufferedDB(), gotState)
			refDP := state.LoadDynamicProperties(refBC.BufferedDB(), refState)
			if gotDP.EnergyFee() != 777 || refDP.EnergyFee() != 777 {
				t.Fatalf("post-alt energy_fee: got=%d ref=%d, want 777 (proposal #1 must re-execute)", gotDP.EnergyFee(), refDP.EnergyFee())
			}
			if bc.versionPassCache.Pass(gotState, 38, altTail[len(altTail)-1].Timestamp(), maintInterval, false) {
				t.Fatal("rewound chain falsely reports Version38 passed on v27 alt branch")
			}
			if bc.HeadStateRoot() != refBC.HeadStateRoot() {
				t.Fatalf("MuHash/state root diverged after %s: got %x want %x", mode.name, bc.HeadStateRoot(), refBC.HeadStateRoot())
			}
		})
	}
}

// TestIncrementalUnwindDeletesOrphanMetadataAndGetBlockByHashChecksHash verifies CHAIN-03:
// 1. incrementalUnwindTo removes bh-, bnh-, atrace-, and hsc- for unwound orphan blocks.
// 2. BlockChain.GetBlockByHash verifies block.Hash() == hash and returns nil on mismatch.
func TestIncrementalUnwindDeletesOrphanMetadataAndGetBlockByHashChecksHash(t *testing.T) {
	diskdb, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatalf("open hot pebble: %v", err)
	}
	defer diskdb.Close()
	stageDB, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatalf("open stage pebble: %v", err)
	}
	defer stageDB.Close()
	witness := testInsertAddr(1)
	owner := testInsertAddr(2)
	receiver := testInsertAddr(3)
	cfg := *params.MainnetChainConfig
	cfg.HistoryEnabled = true
	cfg.BalanceTraceEnabled = true
	genesis := &params.Genesis{
		Config:    &cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: witness, Balance: 10_000_000},
			{Address: owner, Balance: 100_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witness, VoteCount: 1000, URL: "http://w"},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time":              1<<62 - 1,
			"allow_creation_of_contracts":        1,
			"allow_tvm_constantinople":           1,
			"allow_tvm_solidity059":              1,
			"allow_tvm_cancun":                   0,
			"allow_tvm_selfdestruct_restriction": 0, // pre-TIP-6780 SELFDESTRUCT deletes account
			"energy_fee":                         100,
			"total_energy_current_limit":         90_000_000_000,
			"total_energy_limit":                 90_000_000_000,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(ethrawdb.NewDatabase(diskdb)), genesis.Config)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()

	// Attach a history staging manager so hsc- completion markers are written and cleaned.
	stageMgr, err := rawdb.NewHistoryStagingManager(diskdb, stageDB, rawdb.HistoryStagingIdentity{
		Version:     rawdb.HistoryStagingFormatVersion,
		GenesisHash: bc.genesisBlock.Hash(),
		NetworkID:   1,
		SourceID:    [32]byte{1},
		TargetID:    [32]byte{2},
	})
	if err != nil {
		t.Fatalf("NewHistoryStagingManager: %v", err)
	}
	if err := stageMgr.Initialize(context.Background()); err != nil {
		t.Fatalf("stageMgr.Initialize: %v", err)
	}
	if err := bc.SetHistoryStagingManager(stageMgr); err != nil {
		t.Fatalf("SetHistoryStagingManager: %v", err)
	}
	epoch, err := stageMgr.CurrentEpoch()
	if err != nil {
		t.Fatalf("CurrentEpoch: %v", err)
	}

	makeTransfer := func(amount, ts int64) *types.Transaction {
		tc := &contractpb.TransferContract{
			OwnerAddress: owner.Bytes(),
			ToAddress:    receiver.Bytes(),
			Amount:       amount,
		}
		param, _ := anypb.New(tc)
		return types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  ts,
				Expiration: ts + 60_000,
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: param,
				}},
			},
		})
	}

	// Deploy a zero-balance contract in block 1 whose runtime bytecode executes
	// PUSH20 <owner[1:21]> SELFDESTRUCT. Triggering it in block 2 deletes the
	// zero-balance contract: statedb.DeleteAccount records an atrace- row for
	// contractAddr with ZERO non-zero operation in BlockBalanceTrace!
	runtimeCode := make([]byte, 0, 22)
	runtimeCode = append(runtimeCode, 0x73) // PUSH20
	runtimeCode = append(runtimeCode, owner[1:]...)
	runtimeCode = append(runtimeCode, 0xff) // SELFDESTRUCT
	initCode := append([]byte{0x60, 0x16, 0x80, 0x60, 0x0b, 0x60, 0x00, 0x39, 0x60, 0x00, 0xf3}, runtimeCode...)
	createParam, err := anypb.New(&contractpb.CreateSmartContract{
		OwnerAddress: owner.Bytes(),
		NewContract: &contractpb.SmartContract{
			OriginAddress:              owner.Bytes(),
			Bytecode:                   initCode,
			ConsumeUserResourcePercent: 100,
			OriginEnergyLimit:          10_000_000,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	createTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp:  3_000,
			Expiration: 63_000,
			FeeLimit:   100_000_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_CreateSmartContract,
				Parameter: createParam,
			}},
		},
		Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
	})
	createHash := createTx.Hash()
	addrHash := tcommon.Keccak256(append(append([]byte(nil), createHash[:]...), owner[:]...))
	var contractAddr tcommon.Address
	contractAddr[0] = owner[0]
	copy(contractAddr[1:], addrHash[12:])

	triggerParam, err := anypb.New(&contractpb.TriggerSmartContract{
		OwnerAddress:    owner.Bytes(),
		ContractAddress: contractAddr.Bytes(),
	})
	if err != nil {
		t.Fatal(err)
	}
	selfDestructTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp:  6_000,
			Expiration: 66_000,
			FeeLimit:   100_000_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TriggerSmartContract,
				Parameter: triggerParam,
			}},
		},
		Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
	})

	b0 := bc.CurrentBlock()
	b1 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      3_000,
				ParentHash:     b0.Hash().Bytes(),
				WitnessAddress: witness.Bytes(),
			},
		},
		Transactions: []*corepb.Transaction{makeTransfer(1_000, 3_000).Proto(), createTx.Proto()},
	})
	b2Orphan := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         2,
				Timestamp:      6_000,
				ParentHash:     b1.Hash().Bytes(),
				WitnessAddress: witness.Bytes(),
			},
		},
		Transactions: []*corepb.Transaction{makeTransfer(2_000, 6_000).Proto(), selfDestructTx.Proto()},
	})
	if err := bc.InsertBlock(b1); err != nil {
		t.Fatal(err)
	}
	if err := bc.InsertBlock(b2Orphan); err != nil {
		t.Fatal(err)
	}
	bc.WaitForFlushSettled()

	// Ensure orphan metadata families exist before unwind, INCLUDING the
	// zero-balance touched-without-operation contractAddr atrace- row!
	bnhKey2 := binary.BigEndian.AppendUint64([]byte("bnh-"), 2)
	if rawdb.ReadBlockNumber(bc.chaindb, b2Orphan.Hash()) == nil {
		t.Fatal("precondition: bh- missing for b2Orphan")
	}
	if ok, err := bc.db.Has(bnhKey2); err != nil || !ok {
		t.Fatalf("precondition: bnh- missing for block 2: ok=%v err=%v", ok, err)
	}
	if _, ok := rawdb.ReadAccountTrace(bc.db, owner.Bytes(), 2); !ok {
		t.Fatal("precondition: atrace- missing for owner at block 2")
	}
	// Precondition: zero-balance self-destruct wrote an atrace- row at block 2
	// for contractAddr (marshaled as 0-byte proto3 AccountTrace{Balance:0},
	// visible via ReadAccountTraceAtOrBefore and IterateAccountTraceRows) while
	// BlockBalanceTrace contains NO operation referencing contractAddr!
	if atBlock, bal, ok, err := rawdb.ReadAccountTraceAtOrBefore(bc.db, contractAddr.Bytes(), 2); err != nil || !ok || atBlock != 2 || bal != 0 {
		t.Fatalf("precondition: zero-balance self-destruct atrace- missing for contractAddr at block 2: atBlock=%d bal=%d ok=%v err=%v",
			atBlock, bal, ok, err)
	}
	// Confirm contractAddr has NO operation in BlockBalanceTrace (so operation-only
	// owner harvesting would miss it!).
	if btrace, ok, err := rawdb.ReadBlockBalanceTraceStrict(bc.db, 2); err != nil || !ok {
		t.Fatalf("precondition: ReadBlockBalanceTraceStrict(2) ok=%v err=%v", ok, err)
	} else {
		for _, txTrace := range btrace.GetTransactionBalanceTrace() {
			for _, op := range txTrace.GetOperation() {
				if string(op.GetAddress()) == string(contractAddr.Bytes()) {
					t.Fatalf("precondition violated: zero-balance contractAddr unexpectedly appeared in BlockBalanceTrace operation %+v", op)
				}
			}
		}
	}
	if _, ok, err := rawdb.ReadHistoryStagingBlockComplete(bc.db, epoch, 2); err != nil || !ok {
		t.Fatalf("precondition: hsc- missing for block 2: ok=%v err=%v", ok, err)
	}

	// Incremental unwind to block 1 (RequireIncremental proves incrementalUnwindTo ran).
	if err := bc.RestartSyncFromHeightWithOptions(1, genesis, nil, nil, RestartSyncOptions{RequireIncremental: true}); err != nil {
		t.Fatalf("RestartSyncFromHeightWithOptions(1): %v", err)
	}

	// Assert ALL four orphan metadata families were cleaned, INCLUDING the
	// zero-balance touched-without-operation contractAddr atrace- row!
	if got := rawdb.ReadBlockNumber(bc.chaindb, b2Orphan.Hash()); got != nil {
		t.Fatalf("leaked bh- for unwound orphan: got num=%d", *got)
	}
	if ok, err := bc.db.Has(bnhKey2); err != nil || ok {
		t.Fatalf("leaked bnh- for unwound block 2: ok=%v err=%v", ok, err)
	}
	if bal, ok := rawdb.ReadAccountTrace(bc.db, owner.Bytes(), 2); ok {
		t.Fatalf("leaked atrace- for owner at unwound block 2: balance=%d", bal)
	}
	if atBlock, bal, ok, err := rawdb.ReadAccountTraceAtOrBefore(bc.db, contractAddr.Bytes(), 2); err != nil {
		t.Fatalf("ReadAccountTraceAtOrBefore after unwind: %v", err)
	} else if ok && atBlock == 2 {
		t.Fatalf("leaked zero-balance atrace- for touched-without-operation contractAddr at unwound block 2: balance=%d", bal)
	}
	var remainingAt2 int
	if err := rawdb.IterateAccountTraceRows(bc.db, 2, 2, func(_ []byte, _ int64, _ int64) (bool, error) {
		remainingAt2++
		return true, nil
	}); err != nil {
		t.Fatalf("IterateAccountTraceRows(2,2): %v", err)
	}
	if remainingAt2 != 0 {
		t.Fatalf("leaked %d atrace- rows at unwound block 2", remainingAt2)
	}
	if _, ok, err := rawdb.ReadHistoryStagingBlockComplete(bc.db, epoch, 2); err != nil || ok {
		t.Fatalf("leaked hsc- for unwound block 2: ok=%v err=%v", ok, err)
	}

	// Sync an alternate block at height 2 that does NOT touch contractAddr, and
	// verify neither GetBlockByHash nor ReadAccountTraceAtOrBefore leaks orphan state.
	b2Alt := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         2,
				Timestamp:      9_000,
				ParentHash:     b1.Hash().Bytes(),
				WitnessAddress: witness.Bytes(),
			},
		},
		Transactions: []*corepb.Transaction{makeTransfer(5_000, 9_000).Proto()},
	})
	if b2Alt.Hash() == b2Orphan.Hash() {
		t.Fatal("alt block hash collided with orphan")
	}
	if err := bc.InsertBlock(b2Alt); err != nil {
		t.Fatalf("InsertBlock b2Alt: %v", err)
	}
	if atBlock, _, ok, err := rawdb.ReadAccountTraceAtOrBefore(bc.db, contractAddr.Bytes(), 2); err != nil {
		t.Fatalf("ReadAccountTraceAtOrBefore(contractAddr, 2): %v", err)
	} else if ok && atBlock == 2 {
		t.Fatalf("ReadAccountTraceAtOrBefore(contractAddr, 2) leaked unwound orphan trace at block 2")
	}
	if got := bc.GetBlockByHash(b2Orphan.Hash()); got != nil {
		t.Fatalf("GetBlockByHash(oldOrphanHash) returned %x, want nil", got.Hash())
	}
	if got := bc.GetBlockByHash(b2Alt.Hash()); got == nil || got.Hash() != b2Alt.Hash() {
		t.Fatalf("GetBlockByHash(b2Alt) = %v, want b2Alt", got)
	}

	// Simulate a stale bh- mapping pointing orphanHash -> height 2 (now holding b2Alt):
	// BlockChain.GetBlockByHash MUST still verify block.Hash() == hash and return nil!
	rawdb.WriteBlockNumber(bc.db, b2Orphan.Hash(), 2)
	if got := bc.GetBlockByHash(b2Orphan.Hash()); got != nil {
		t.Fatalf("GetBlockByHash returned replacement block %x for stale bh- pointing to height 2", got.Hash())
	}
}

// TestZeroBalanceSelfDestructAccountTraceCleanupAcrossShutdownAndLiveFork verifies CHAIN-03
// across the remaining orphan-cleanup paths in core/blockchain.go:
//  1. Solidified-only shutdown / recovery (cleanupOrphanedMetadataAboveHead)
//  2. Live fork replacement (deleteOrphanedBlockMetadataWithExcess) with
//     HistoryEnabled=false and BalanceTraceEnabled=true.
func TestZeroBalanceSelfDestructAccountTraceCleanupAcrossShutdownAndLiveFork(t *testing.T) {
	makeZeroBalanceSelfDestructPair := func(t *testing.T, owner tcommon.Address, key *ecdsa.PrivateKey, refCreate, refTrigger *types.Block, createTS, triggerTS int64) (*types.Transaction, *types.Transaction, tcommon.Address) {
		t.Helper()
		runtimeCode := make([]byte, 0, 22)
		runtimeCode = append(runtimeCode, 0x73) // PUSH20
		runtimeCode = append(runtimeCode, owner[1:]...)
		runtimeCode = append(runtimeCode, 0xff) // SELFDESTRUCT
		initCode := append([]byte{0x60, 0x16, 0x80, 0x60, 0x0b, 0x60, 0x00, 0x39, 0x60, 0x00, 0xf3}, runtimeCode...)
		createParam, err := anypb.New(&contractpb.CreateSmartContract{
			OwnerAddress: owner.Bytes(),
			NewContract: &contractpb.SmartContract{
				OriginAddress:              owner.Bytes(),
				Bytecode:                   initCode,
				ConsumeUserResourcePercent: 100,
				OriginEnergyLimit:          10_000_000,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		createRaw := &corepb.TransactionRaw{
			Timestamp:  createTS,
			Expiration: createTS + 60_000,
			FeeLimit:   100_000_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_CreateSmartContract,
				Parameter: createParam,
			}},
		}
		if refCreate != nil {
			n := refCreate.Number()
			h := refCreate.Hash()
			createRaw.RefBlockBytes = []byte{byte(n >> 8), byte(n)}
			createRaw.RefBlockHash = h[8:16]
		}
		createTx := types.NewTransactionFromPB(&corepb.Transaction{
			RawData: createRaw,
			Ret:     []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
		})
		if key != nil {
			sig, err := crypto.Sign(createTx.Hash().Bytes(), key)
			if err != nil {
				t.Fatal(err)
			}
			createTx.Proto().Signature = [][]byte{sig}
		}
		cHash := createTx.Hash()
		addrHash := tcommon.Keccak256(append(append([]byte(nil), cHash[:]...), owner[:]...))
		var contractAddr tcommon.Address
		contractAddr[0] = owner[0]
		copy(contractAddr[1:], addrHash[12:])

		triggerParam, err := anypb.New(&contractpb.TriggerSmartContract{
			OwnerAddress:    owner.Bytes(),
			ContractAddress: contractAddr.Bytes(),
		})
		if err != nil {
			t.Fatal(err)
		}
		triggerRaw := &corepb.TransactionRaw{
			Timestamp:  triggerTS,
			Expiration: triggerTS + 60_000,
			FeeLimit:   100_000_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TriggerSmartContract,
				Parameter: triggerParam,
			}},
		}
		if refTrigger != nil {
			n := refTrigger.Number()
			h := refTrigger.Hash()
			triggerRaw.RefBlockBytes = []byte{byte(n >> 8), byte(n)}
			triggerRaw.RefBlockHash = h[8:16]
		}
		triggerTx := types.NewTransactionFromPB(&corepb.Transaction{
			RawData: triggerRaw,
			Ret:     []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
		})
		if key != nil {
			sig, err := crypto.Sign(triggerTx.Hash().Bytes(), key)
			if err != nil {
				t.Fatal(err)
			}
			triggerTx.Proto().Signature = [][]byte{sig}
		}
		return createTx, triggerTx, contractAddr
	}

	assertNoOpInBlockBalanceTrace := func(t *testing.T, db ethdb.KeyValueReader, height int64, contractAddr tcommon.Address) {
		t.Helper()
		btrace, ok, err := rawdb.ReadBlockBalanceTraceStrict(db, height)
		if err != nil || !ok {
			t.Fatalf("precondition: ReadBlockBalanceTraceStrict(%d) ok=%v err=%v", height, ok, err)
		}
		for _, txTrace := range btrace.GetTransactionBalanceTrace() {
			for _, op := range txTrace.GetOperation() {
				if string(op.GetAddress()) == string(contractAddr.Bytes()) {
					t.Fatalf("precondition violated: zero-balance contractAddr unexpectedly appeared in BlockBalanceTrace op at block %d", height)
				}
			}
		}
	}

	t.Run("solidified_only_shutdown_cleans_zero_balance_atrace", func(t *testing.T) {
		keys := make([]*ecdsa.PrivateKey, 3)
		addrs := make([]tcommon.Address, 3)
		witnesses := make([]params.GenesisWitness, 3)
		accounts := make([]params.GenesisAccount, 3)
		for i := 0; i < 3; i++ {
			k, err := crypto.GenerateKey()
			if err != nil {
				t.Fatal(err)
			}
			keys[i] = k
			addrs[i] = crypto.PubkeyToAddress(&k.PublicKey)
			witnesses[i] = params.GenesisWitness{Address: addrs[i], VoteCount: int64(100 - i), URL: "http://sr"}
			accounts[i] = params.GenesisAccount{Address: addrs[i], Balance: 1_000_000_000}
		}
		cfg := *params.MainnetChainConfig
		cfg.HistoryEnabled = false
		cfg.BalanceTraceEnabled = true
		genesis := &params.Genesis{
			Config:    &cfg,
			Timestamp: 0,
			Accounts:  accounts,
			Witnesses: witnesses,
			DynamicProperties: map[string]int64{
				"maintenance_time_interval":          21_600_000,
				"next_maintenance_time":              21_600_000,
				"allow_creation_of_contracts":        1,
				"allow_tvm_constantinople":           1,
				"allow_tvm_solidity059":              1,
				"allow_tvm_cancun":                   0,
				"allow_tvm_selfdestruct_restriction": 0,
				"energy_fee":                         100,
				"total_energy_current_limit":         90_000_000_000,
				"total_energy_limit":                 90_000_000_000,
			},
		}
		diskdb := ethrawdb.NewMemoryDatabase()
		if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
			t.Fatal(err)
		}
		bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), &cfg)
		if err != nil {
			t.Fatal(err)
		}
		engine := dpos.New(bc)
		bc.SetEngine(engine)
		pool := txpool.New()
		keyByAddr := map[tcommon.Address]*ecdsa.PrivateKey{
			addrs[0]: keys[0], addrs[1]: keys[1], addrs[2]: keys[2],
		}

		var (
			contractAddr tcommon.Address
			triggerTx    *types.Transaction
			block1       *types.Block
		)
		// Block 1: deploy zero-balance self-destruct contract (will be solidified before block 6).
		createTx, _, cAddr := makeZeroBalanceSelfDestructPair(t, addrs[0], keys[0], bc.CurrentBlock(), nil, 3_000, 18_000)
		contractAddr = cAddr
		if err := pool.Add(createTx); err != nil {
			t.Fatal(err)
		}

		for i := 1; i <= 6; i++ {
			ts := int64(i) * int64(params.BlockProducedInterval)
			if i == 6 {
				// Block 6 (unsolidified above solid cutoff): self-destruct zero-balance contract!
				_, triggerTx, _ = makeZeroBalanceSelfDestructPair(t, addrs[0], keys[0], block1, bc.CurrentBlock(), 3_000, ts)
				// Overwrite triggerTx contract address to match the contract deployed in block 1.
				tParam, _ := anypb.New(&contractpb.TriggerSmartContract{
					OwnerAddress:    addrs[0].Bytes(),
					ContractAddress: contractAddr.Bytes(),
				})
				head := bc.CurrentBlock()
				hNum := head.Number()
				hHash := head.Hash()
				triggerTx = types.NewTransactionFromPB(&corepb.Transaction{
					RawData: &corepb.TransactionRaw{
						RefBlockBytes: []byte{byte(hNum >> 8), byte(hNum)},
						RefBlockHash:  hHash[8:16],
						Timestamp:     ts,
						Expiration:    ts + 60_000,
						FeeLimit:      100_000_000,
						Contract: []*corepb.Transaction_Contract{{
							Type:      corepb.Transaction_Contract_TriggerSmartContract,
							Parameter: tParam,
						}},
					},
				})
				sig, err := crypto.Sign(triggerTx.Hash().Bytes(), keys[0])
				if err != nil {
					t.Fatal(err)
				}
				triggerTx.Proto().Signature = [][]byte{sig}
				if err := pool.Add(triggerTx); err != nil {
					t.Fatal(err)
				}
			}
			head := bc.CurrentBlock()
			slot := dpos.SlotForTime(ts, head.Timestamp(), 0, false, 2)
			w, err := engine.GetScheduledWitness(slot)
			if err != nil {
				t.Fatalf("slot %d: %v", i, err)
			}
			res, err := BuildBlock(bc, pool, w, ts)
			if err != nil {
				t.Fatalf("build %d: %v", i, err)
			}
			if i == 1 || i == 6 {
				if len(res.Block.Transactions()) != 1 {
					t.Fatalf("block %d tx count = %d, want 1", i, len(res.Block.Transactions()))
				}
			}
			if err := SignBlock(res.Block, keyByAddr[w]); err != nil {
				t.Fatal(err)
			}
			if err := bc.InsertBlock(res.Block); err != nil {
				t.Fatalf("insert %d: %v", i, err)
			}
			pool.OnBlock(res.Block)
			if i == 1 {
				block1 = res.Block
			}
		}
		bc.WaitForFlushSettled()

		solid := uint64(bc.cachedDynProps().LatestSolidifiedBlockNum())
		if solid >= 6 {
			t.Fatalf("precondition failed: solid=%d must be < 6", solid)
		}
		if atBlock, bal, ok, err := rawdb.ReadAccountTraceAtOrBefore(diskdb, contractAddr.Bytes(), 6); err != nil || !ok || atBlock != 6 || bal != 0 {
			t.Fatalf("precondition: zero-balance atrace- missing at block 6: atBlock=%d bal=%d ok=%v err=%v", atBlock, bal, ok, err)
		}
		assertNoOpInBlockBalanceTrace(t, diskdb, 6, contractAddr)

		// Solidified-only graceful close runs cleanupOrphanedMetadataAboveHead(cut).
		bc.SetFlushSolidifiedOnClose(true)
		if err := bc.Close(); err != nil {
			t.Fatalf("solidified-only Close: %v", err)
		}

		// Verify zero-balance atrace- at unsolidified block 6 was deleted!
		if atBlock, bal, ok, err := rawdb.ReadAccountTraceAtOrBefore(diskdb, contractAddr.Bytes(), 6); err != nil {
			t.Fatalf("ReadAccountTraceAtOrBefore after close: %v", err)
		} else if ok && atBlock > int64(solid) {
			t.Fatalf("solidified-only Close leaked orphan zero-balance atrace- at block %d (solid=%d, bal=%d)", atBlock, solid, bal)
		}
		var leftover int
		if err := rawdb.IterateAccountTraceRows(diskdb, int64(solid+1), 6, func(_ []byte, _ int64, _ int64) (bool, error) {
			leftover++
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if leftover != 0 {
			t.Fatalf("solidified-only Close left %d orphan atrace- rows above solid %d", leftover, solid)
		}

		// Reopen and verify startup recovery + empty replacement blocks do not resurrect block 6 trace.
		bc2, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), &cfg)
		if err != nil {
			t.Fatalf("reopen after solidified-only Close: %v", err)
		}
		defer bc2.Close()
		if atBlock, _, ok, err := rawdb.ReadAccountTraceAtOrBefore(diskdb, contractAddr.Bytes(), 6); err != nil {
			t.Fatal(err)
		} else if ok && atBlock == 6 {
			t.Fatal("ReadAccountTraceAtOrBefore resurrected orphan block 6 trace after reopen")
		}
	})

	t.Run("live_fork_replacement_without_history_cleans_zero_balance_atrace", func(t *testing.T) {
		// Use a 3-witness DPoS fixture so block 2 stays unfinalized (durableHead <= 1 == LCA)
		// and switchFork cleans block 2 strictly via deleteOrphanedBlockMetadataWithExcess
		// rather than falling back to ResetMutableStateKeepingRestoreMarker.
		keys := make([]*ecdsa.PrivateKey, 3)
		addrs := make([]tcommon.Address, 3)
		witnesses := make([]params.GenesisWitness, 3)
		accounts := make([]params.GenesisAccount, 3)
		keyByAddr := make(map[tcommon.Address]*ecdsa.PrivateKey, 3)
		for i := 0; i < 3; i++ {
			k, err := crypto.GenerateKey()
			if err != nil {
				t.Fatal(err)
			}
			keys[i] = k
			addrs[i] = crypto.PubkeyToAddress(&k.PublicKey)
			keyByAddr[addrs[i]] = k
			witnesses[i] = params.GenesisWitness{Address: addrs[i], VoteCount: int64(100 - i), URL: "http://w"}
			accounts[i] = params.GenesisAccount{Address: addrs[i], Balance: 1_000_000_000}
		}

		cfg := *params.MainnetChainConfig
		cfg.HistoryEnabled = false
		cfg.BalanceTraceEnabled = true
		genesis := &params.Genesis{
			Config:    &cfg,
			Timestamp: 0,
			Accounts:  accounts,
			Witnesses: witnesses,
			DynamicProperties: map[string]int64{
				"maintenance_time_interval":          21_600_000,
				"next_maintenance_time":              21_600_000,
				"allow_creation_of_contracts":        1,
				"allow_tvm_constantinople":           1,
				"allow_tvm_solidity059":              1,
				"allow_tvm_cancun":                   0,
				"allow_tvm_selfdestruct_restriction": 0,
				"energy_fee":                         100,
				"total_energy_current_limit":         90_000_000_000,
				"total_energy_limit":                 90_000_000_000,
			},
		}
		diskdb := ethrawdb.NewMemoryDatabase()
		if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
			t.Fatal(err)
		}
		bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), &cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer bc.Close()
		engine := dpos.New(bc)
		bc.SetEngine(engine)
		pool := txpool.New()

		// Block 1 (ts=3000): deploy zero-balance SELFDESTRUCT contract.
		createTx, _, contractAddr := makeZeroBalanceSelfDestructPair(t, addrs[0], keys[0], bc.CurrentBlock(), nil, 3_000, 6_000)
		if err := pool.Add(createTx); err != nil {
			t.Fatal(err)
		}
		slot1 := dpos.SlotForTime(3_000, bc.CurrentBlock().Timestamp(), 0, false, 2)
		w1, err := engine.GetScheduledWitness(slot1)
		if err != nil {
			t.Fatal(err)
		}
		res1, err := BuildBlock(bc, pool, w1, 3_000)
		if err != nil {
			t.Fatalf("build b1: %v", err)
		}
		if len(res1.Block.Transactions()) != 1 {
			t.Fatalf("b1 tx count = %d, want 1", len(res1.Block.Transactions()))
		}
		if err := SignBlock(res1.Block, keyByAddr[w1]); err != nil {
			t.Fatal(err)
		}
		if err := bc.InsertBlock(res1.Block); err != nil {
			t.Fatalf("InsertBlock b1: %v", err)
		}
		pool.OnBlock(res1.Block)
		b1 := res1.Block

		// Persist an unrelated canonical atrace- sentinel at block 1. Block 1's
		// transactions never write sentinelAddr, so if switchFork fell back to
		// ResetMutableStateKeepingRestoreMarker + replay it would wipe this row.
		sentinelAddr := testInsertAddr(99)
		if err := rawdb.WriteAccountTrace(diskdb, sentinelAddr.Bytes(), 1, 777); err != nil {
			t.Fatal(err)
		}

		// Block 2 (old branch, ts=6000): trigger zero-balance SELFDESTRUCT on contractAddr.
		tParam, err := anypb.New(&contractpb.TriggerSmartContract{
			OwnerAddress:    addrs[0].Bytes(),
			ContractAddress: contractAddr.Bytes(),
		})
		if err != nil {
			t.Fatal(err)
		}
		b1Num := b1.Number()
		b1Hash := b1.Hash()
		triggerTx := types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				RefBlockBytes: []byte{byte(b1Num >> 8), byte(b1Num)},
				RefBlockHash:  b1Hash[8:16],
				Timestamp:     6_000,
				Expiration:    66_000,
				FeeLimit:      100_000_000,
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TriggerSmartContract,
					Parameter: tParam,
				}},
			},
		})
		sig, err := crypto.Sign(triggerTx.Hash().Bytes(), keys[0])
		if err != nil {
			t.Fatal(err)
		}
		triggerTx.Proto().Signature = [][]byte{sig}
		if err := pool.Add(triggerTx); err != nil {
			t.Fatal(err)
		}
		slot2 := dpos.SlotForTime(6_000, b1.Timestamp(), 0, false, 2)
		w2, err := engine.GetScheduledWitness(slot2)
		if err != nil {
			t.Fatal(err)
		}
		res2, err := BuildBlock(bc, pool, w2, 6_000)
		if err != nil {
			t.Fatalf("build b2Old: %v", err)
		}
		if len(res2.Block.Transactions()) != 1 {
			t.Fatalf("b2Old tx count = %d, want 1", len(res2.Block.Transactions()))
		}
		if err := SignBlock(res2.Block, keyByAddr[w2]); err != nil {
			t.Fatal(err)
		}
		if err := bc.InsertBlock(res2.Block); err != nil {
			t.Fatalf("InsertBlock b2Old: %v", err)
		}
		pool.OnBlock(res2.Block)
		bc.WaitForFlushSettled()

		// Precondition: block 2 MUST remain unfinalized (durableHead <= 1 == LCA)
		// so switchFork cannot wipe atrace- via full mutable-state reset.
		if solid := uint64(bc.cachedDynProps().LatestSolidifiedBlockNum()); solid > 1 {
			t.Fatalf("precondition violated: solid=%d > 1 (block 2 solidified prematurely)", solid)
		}
		if commitHead, ok, err := rawdb.ReadStateCommitmentHead(diskdb); err != nil {
			t.Fatalf("ReadStateCommitmentHead: %v", err)
		} else if ok && commitHead.BlockNum > 1 {
			t.Fatalf("precondition violated: durableHead=%d > 1 (LCA); switchFork would do full reset", commitHead.BlockNum)
		}
		if atBlock, bal, ok, err := rawdb.ReadAccountTraceAtOrBefore(diskdb, contractAddr.Bytes(), 2); err != nil || !ok || atBlock != 2 || bal != 0 {
			t.Fatalf("precondition: zero-balance atrace- missing at block 2: atBlock=%d bal=%d ok=%v err=%v", atBlock, bal, ok, err)
		}
		assertNoOpInBlockBalanceTrace(t, diskdb, 2, contractAddr)

		// Competing signed longer fork (b2Fork -> b3Fork) branching at LCA=b1 triggers live switchFork.
		buildForkEmptyBlock := func(num int64, parent *types.Block, ts int64) *types.Block {
			t.Helper()
			slot := dpos.SlotForTime(ts, parent.Timestamp(), 0, false, 2)
			w := dpos.GetScheduledWitness(slot, parent.Timestamp(), 0, bc.ActiveWitnesses(), false, 2)
			blk := types.NewBlockFromPB(&corepb.Block{
				BlockHeader: &corepb.BlockHeader{
					RawData: &corepb.BlockHeaderRaw{
						Number:         num,
						Timestamp:      ts,
						ParentHash:     parent.Hash().Bytes(),
						WitnessAddress: w.Bytes(),
						TxTrieRoot:     make([]byte, tcommon.HashLength),
						Version:        params.BlockVersion,
					},
				},
			})
			if err := SignBlock(blk, keyByAddr[w]); err != nil {
				t.Fatalf("SignBlock #%d: %v", num, err)
			}
			return blk
		}
		b2Fork := buildForkEmptyBlock(2, b1, 9_000)
		b3Fork := buildForkEmptyBlock(3, b2Fork, 12_000)
		if err := bc.InsertBlock(b2Fork); err != nil {
			t.Fatalf("InsertBlock b2Fork: %v", err)
		}
		if err := bc.InsertBlock(b3Fork); err != nil {
			t.Fatalf("InsertBlock b3Fork (switchFork): %v", err)
		}
		if bc.CurrentBlock().Hash() != b3Fork.Hash() {
			t.Fatalf("switchFork did not adopt b3Fork: head=%x want=%x", bc.CurrentBlock().Hash(), b3Fork.Hash())
		}

		// Verify live fork replacement deleted the orphan zero-balance atrace- row at block 2
		// while preserving the unrelated canonical block-1 atrace- sentinel!
		if atBlock, bal, ok, err := rawdb.ReadAccountTraceAtOrBefore(diskdb, contractAddr.Bytes(), 3); err != nil {
			t.Fatalf("ReadAccountTraceAtOrBefore after switchFork: %v", err)
		} else if ok && atBlock == 2 {
			t.Fatalf("live switchFork (HistoryEnabled=false) leaked orphan zero-balance atrace- at block 2 (bal=%d)", bal)
		}
		var remaining int
		if err := rawdb.IterateAccountTraceRows(diskdb, 2, 2, func(ownerBytes []byte, _ int64, _ int64) (bool, error) {
			if string(ownerBytes) == string(contractAddr.Bytes()) {
				remaining++
			}
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if remaining != 0 {
			t.Fatalf("live switchFork leaked %d orphan atrace- rows for contractAddr at block 2", remaining)
		}
		if atBlock, bal, ok, err := rawdb.ReadAccountTraceAtOrBefore(diskdb, sentinelAddr.Bytes(), 1); err != nil || !ok || atBlock != 1 || bal != 777 {
			t.Fatalf("canonical block-1 atrace- sentinel lost during live switchFork (unexpected full reset): atBlock=%d bal=%d ok=%v err=%v", atBlock, bal, ok, err)
		}
	})

	t.Run("startup_recovery_cleans_orphan_atrace_without_tib", func(t *testing.T) {
		witness := testInsertAddr(10)
		cfg := *params.MainnetChainConfig
		cfg.HistoryEnabled = false
		cfg.BalanceTraceEnabled = true
		genesis := &params.Genesis{
			Config:    &cfg,
			Timestamp: 0,
			Accounts:  []params.GenesisAccount{{Address: witness, Balance: 10_000_000}},
			Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 1000, URL: "http://w"}},
			DynamicProperties: map[string]int64{
				"next_maintenance_time": 1<<62 - 1,
			},
		}
		diskdb := ethrawdb.NewMemoryDatabase()
		if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
			t.Fatal(err)
		}
		bc1, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), &cfg)
		if err != nil {
			t.Fatal(err)
		}
		b0 := bc1.CurrentBlock()
		b1 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         1,
					Timestamp:      3_000,
					ParentHash:     b0.Hash().Bytes(),
					WitnessAddress: witness.Bytes(),
				},
			},
		})
		if err := bc1.InsertBlock(b1); err != nil {
			t.Fatalf("InsertBlock b1: %v", err)
		}
		if err := bc1.Close(); err != nil {
			t.Fatalf("bc1.Close: %v", err)
		}
		commitHead, ok, err := rawdb.ReadStateCommitmentHead(diskdb)
		if err != nil || !ok || commitHead.BlockNum != 1 {
			t.Fatalf("precondition durable head: ok=%v head=%+v err=%v", ok, commitHead, err)
		}

		// Persist a canonical atrace- sentinel at durable head block 1 AND an orphan
		// zero-balance atrace- row at block 2 with NO tib- row at block 2 (simulating
		// crash recovery when only atrace- remained above durable head).
		sentinelAddr := testInsertAddr(80)
		orphanAddr := testInsertAddr(81)
		if err := rawdb.WriteAccountTrace(diskdb, sentinelAddr.Bytes(), 1, 555); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteAccountTrace(diskdb, orphanAddr.Bytes(), 2, 0); err != nil {
			t.Fatal(err)
		}
		if tibs, err := rawdb.HotTransactionInfoBlockNumbersAbove(diskdb, 1); err != nil || len(tibs) != 0 {
			t.Fatalf("precondition: expected no tib- rows above block 1, got %v err=%v", tibs, err)
		}

		// Opening a fresh BlockChain MUST invoke cleanupOrphanedMetadataAboveHead(1)
		// and remove the orphan block-2 atrace- row while preserving block 1's sentinel.
		bc2, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), &cfg)
		if err != nil {
			t.Fatalf("NewBlockChain startup recovery: %v", err)
		}
		defer bc2.Close()

		if atBlock, bal, ok, err := rawdb.ReadAccountTraceAtOrBefore(diskdb, orphanAddr.Bytes(), 2); err != nil {
			t.Fatalf("ReadAccountTraceAtOrBefore orphan: %v", err)
		} else if ok {
			t.Fatalf("startup recovery leaked orphan zero-balance atrace- without tib- at block %d (bal=%d)", atBlock, bal)
		}
		var leftover int
		if err := rawdb.IterateAccountTraceRows(diskdb, 2, 10, func(_ []byte, _ int64, _ int64) (bool, error) {
			leftover++
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if leftover != 0 {
			t.Fatalf("startup recovery left %d orphan atrace- rows above durable head 1", leftover)
		}
		if atBlock, bal, ok, err := rawdb.ReadAccountTraceAtOrBefore(diskdb, sentinelAddr.Bytes(), 1); err != nil || !ok || atBlock != 1 || bal != 555 {
			t.Fatalf("startup recovery corrupted canonical block-1 atrace- sentinel: atBlock=%d bal=%d ok=%v err=%v", atBlock, bal, ok, err)
		}
	})
}

func TestPreflightRewindManifestRejectsHotPrunedStraddlingSegment(t *testing.T) {
	snapDir := t.TempDir()
	// Straddling cold StateDomainChange [txNum 10..50] + CallTraces [block 1..10]
	// where HotPruneBlockNum = 5 (txNum 25): rewinding to block 6 (txNum 30) would
	// retire the straddling StateDomainChange segment whose blocks 1..5 are ALREADY
	// hot-pruned, causing permanent history loss!
	manifest := statesnapshots.NewManifest(10, 50, []statesnapshots.SegmentRef{
		{
			Dataset:   statesnapshots.SegmentDatasetStateDomainChange,
			Kind:      statesnapshots.SegmentHistory,
			FromTxNum: 10,
			ToTxNum:   50,
			Size:      1,
			Checksum:  "sha256:" + strings.Repeat("a", 64),
			Path:      "history/state-domain-change-10-50.seg",
		},
		{
			Dataset:     statesnapshots.SegmentDatasetStateDomainChange,
			Kind:        statesnapshots.SegmentAccessor,
			SelfIndexed: true,
			FromTxNum:   10,
			ToTxNum:     50,
			Size:        1,
			Checksum:    "sha256:" + strings.Repeat("e", 64),
			Path:        "history/state-domain-change-10-50.kv",
		},
		{
			Dataset:   statesnapshots.SegmentDatasetCallTraces,
			Kind:      statesnapshots.SegmentCallTraceIndex,
			FromTxNum: 1,
			ToTxNum:   10,
			Size:      1,
			Checksum:  "sha256:" + strings.Repeat("b", 64),
			Path:      "v1-call-traces.000001-000010.cti",
		},
		{
			Dataset:    statesnapshots.SegmentDatasetCallTraces,
			Kind:       statesnapshots.SegmentCallTraceRouting,
			FromTxNum:  1,
			ToTxNum:    10,
			Size:       1,
			Checksum:   "sha256:" + strings.Repeat("c", 64),
			LookupRoot: "sha256:" + strings.Repeat("d", 64),
			Path:       "v1-call-traces-routing.000001-000010.ctr",
		},
	})
	manifest.Progress = &statesnapshots.Progress{
		HotPruneBlockNum: 5,
		HotPruneTxNum:    25,
	}
	if err := statesnapshots.PublishManifest(snapDir, manifest); err != nil {
		t.Fatal(err)
	}
	mgr, err := statesnapshots.OpenManager(snapDir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	defer mgr.Close()

	// 1) Target below HotPruneBlockNum (4 < 5) must fail closed.
	if err := mgr.PreflightRewindManifestWithTxNum(4, 0, 20, true); err == nil || !strings.Contains(err.Error(), "hot-pruned") {
		t.Fatalf("PreflightRewindManifestWithTxNum(4) err = %v, want hot-pruned watermark rejection", err)
	}
	// 2) Target at block 6 (txNum 30) straddling compacted segment [10..50] with HotPruneTxNum=25 must fail closed!
	if err := mgr.PreflightRewindManifestWithTxNum(6, 0, 30, true); err == nil || !strings.Contains(err.Error(), "spans hot-pruned history") {
		t.Fatalf("PreflightRewindManifestWithTxNum(6,30) err = %v, want straddling hot-pruned segment rejection", err)
	}

	// 3) Once HotPruneBlockNum/HotPruneTxNum == 0 (all hot history still retained),
	// preflight succeeds and RewindManifestAbove retires straddling segments
	// idempotently across simulated crash/retry!
	manifest.Progress.HotPruneBlockNum = 0
	manifest.Progress.HotPruneTxNum = 0
	if err := statesnapshots.PublishManifest(snapDir, manifest); err != nil {
		t.Fatal(err)
	}
	mgr2, err := statesnapshots.OpenManager(snapDir)
	if err != nil {
		t.Fatalf("OpenManager(unpruned): %v", err)
	}
	defer mgr2.Close()
	if err := mgr2.PreflightRewindManifestWithTxNum(6, 0, 30, true); err != nil {
		t.Fatalf("PreflightRewindManifestWithTxNum unpruned err: %v", err)
	}
	if err := mgr2.RewindManifestAbove(6, 30, true); err != nil {
		t.Fatalf("first RewindManifestAbove err: %v", err)
	}
	after, err := statesnapshots.LoadProductionManifest(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(after.Segments) != 0 || len(after.Retired) != 4 {
		t.Fatalf("after RewindManifestAbove: active=%d retired=%d, want 0 active and 4 retired", len(after.Segments), len(after.Retired))
	}
	// Retry (crash recovery idempotency): retired list remains 4 without duplicates or error.
	if err := mgr2.RewindManifestAbove(6, 30, true); err != nil {
		t.Fatalf("idempotent RewindManifestAbove err: %v", err)
	}
	afterRetry, err := statesnapshots.LoadProductionManifest(snapDir)
	if err != nil || len(afterRetry.Retired) != 4 {
		t.Fatalf("after idempotent retry: retired=%d err=%v, want 4", len(afterRetry.Retired), err)
	}
}

func TestPermUpdatedOwnersRejectsStaleValidatedTxAcrossPruneToPool(t *testing.T) {
	owner := testInsertAddr(0x55)
	bc := &BlockChain{}
	tx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{Timestamp: 1234},
	})
	// Step 1: Transaction finishes ValidateTransaction before block N applies.
	tx.SetValidatedPermToken(bc.permUpdatedOwners.CurrentToken())
	if bc.HasPermissionUpdatedOwnerForTx(owner, tx) {
		t.Fatal("freshly stamped tx must not appear invalidated before permission update")
	}

	// Step 2: Block N applies an AccountPermissionUpdateContract for owner, and
	// Producer immediately runs PruneToPool against a pool that does NOT yet hold tx!
	updAny, err := anypb.New(&contractpb.AccountPermissionUpdateContract{
		OwnerAddress: owner.Bytes(),
	})
	if err != nil {
		t.Fatal(err)
	}
	updBlk := types.NewBlockFromPB(&corepb.Block{
		Transactions: []*corepb.Transaction{{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_AccountPermissionUpdateContract,
					Parameter: updAny,
				}},
			},
		}},
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 10},
		},
	})
	bc.permUpdatedOwners.RecordBlock(10, updBlk.Transactions())
	bc.permUpdatedOwners.PruneToPool(nil)

	// Step 3: TxPool admission / BlockBuilder recheck MUST detect that owner's
	// permissions changed after tx was validated even after PruneToPool emptied active!
	if !bc.HasPermissionUpdatedOwnerForTx(owner, tx) {
		t.Fatal("expected stale pre-validated tx to be invalidated across PruneToPool")
	}
}

func TestConcurrentSwitchForkAndOffLockHeadReaders(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	w1Key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	w2Key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	w1 := crypto.PubkeyToAddress(&w1Key.PublicKey)
	w2 := crypto.PubkeyToAddress(&w2Key.PublicKey)
	keyByAddr := map[tcommon.Address]*ecdsa.PrivateKey{w1: w1Key, w2: w2Key}
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: w1, Balance: 100_000_000},
			{Address: w2, Balance: 100_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: w1, VoteCount: 1000, URL: "w1"},
			{Address: w2, VoteCount: 1000, URL: "w2"},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time": 1<<62 - 1,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	bc.SetEngine(dpos.New(bc))

	signBlk := func(parent *types.Block, num int64, ts int64) *types.Block {
		slot := dpos.SlotForTime(ts, parent.Timestamp(), 0, false, 2)
		w := dpos.GetScheduledWitness(slot, parent.Timestamp(), 0, bc.ActiveWitnesses(), false, 2)
		b := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         num,
					Timestamp:      ts,
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: w.Bytes(),
					TxTrieRoot:     make([]byte, tcommon.HashLength),
					Version:        params.BlockVersion,
				},
			},
		})
		if err := SignBlock(b, keyByAddr[w]); err != nil {
			t.Fatal(err)
		}
		return b
	}

	g := bc.CurrentBlock()
	a1 := signBlk(g, 1, 3000)
	if err := bc.InsertBlock(a1); err != nil {
		t.Fatalf("InsertBlock(a1): %v", err)
	}
	b1 := signBlk(g, 1, 6000)
	b2 := signBlk(b1, 2, 9000)
	probeAdv := signBlk(b2, 3, 12000)

	stopReaders := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				if _, ok := bc.WitnessPermissionAddress(w1); !ok {
					errCh <- errors.New("WitnessPermissionAddress(w1) failed during concurrent switchFork")
					return
				}
				if err := bc.VerifyAdvBlockSignature(probeAdv); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}

	if err := bc.InsertBlock(b1); err != nil {
		close(stopReaders)
		wg.Wait()
		t.Fatalf("InsertBlock(b1): %v", err)
	}
	if err := bc.InsertBlock(b2); err != nil {
		close(stopReaders)
		wg.Wait()
		t.Fatalf("InsertBlock(b2 switchFork): %v", err)
	}
	close(stopReaders)
	wg.Wait()
	select {
	case rErr := <-errCh:
		t.Fatalf("concurrent off-lock head reader failed during switchFork: %v", rErr)
	default:
	}
}
