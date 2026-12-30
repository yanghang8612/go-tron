package core

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/crypto/pq"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestBuildBlock_EmptyPool(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)

	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: testProcessorAddr(1), Balance: 10_000_000},
		},
	}
	SetupGenesisBlock(diskdb, genesis)
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}

	pool := txpool.New()
	witnessAddr := testProcessorAddr(0xFF)

	result, err := BuildBlock(bc, pool, witnessAddr, 3000)
	if err != nil {
		t.Fatal(err)
	}
	block := result.Block

	if block.Number() != 1 {
		t.Fatalf("block number: want 1, got %d", block.Number())
	}
	if block.Timestamp() != 3000 {
		t.Fatalf("timestamp: want 3000, got %d", block.Timestamp())
	}
	if block.WitnessAddress() != witnessAddr {
		t.Fatalf("witness: want %x, got %x", witnessAddr, block.WitnessAddress())
	}
	if block.AccountStateRoot() != (tcommon.Hash{}) {
		t.Fatalf("accountStateRoot should be empty before allow_account_state_root, got %x", block.AccountStateRoot())
	}
	if len(block.Transactions()) != 0 {
		t.Fatalf("expected 0 transactions, got %d", len(block.Transactions()))
	}
	if got := block.Proto().BlockHeader.RawData.TxTrieRoot; len(got) != tcommon.HashLength || tcommon.BytesToHash(got) != (tcommon.Hash{}) {
		t.Fatalf("empty block txTrieRoot: got %x, want 32 zero bytes", got)
	}
	if err := block.ValidateTransactionMerkleRoot(); err != nil {
		t.Fatalf("builder emitted invalid transaction merkle root: %v", err)
	}
	if got := block.Version(); got != params.BlockVersion {
		t.Fatalf("block version: want %d, got %d", params.BlockVersion, got)
	}
}

func TestBuildBlock_UsesChainConfiguredVersion(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	cfg := *params.MainnetChainConfig
	cfg.BlockVersion = 37
	genesis := &params.Genesis{Config: &cfg, Accounts: []params.GenesisAccount{{Address: testProcessorAddr(1), Balance: 1}}}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, sdb, &cfg)
	if err != nil {
		t.Fatal(err)
	}
	result, err := BuildBlock(bc, txpool.New(), testProcessorAddr(0xff), 3000)
	if err != nil {
		t.Fatal(err)
	}
	if got := result.Block.Version(); got != 37 {
		t.Fatalf("block version: got %d, want chain-configured 37", got)
	}
}

func TestBuildBlock_AccountStateRootEnabledEmptyPool(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)

	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: testProcessorAddr(1), Balance: 10_000_000},
		},
		DynamicProperties: map[string]int64{
			"allow_account_state_root": 1,
		},
	}
	SetupGenesisBlock(diskdb, genesis)
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}

	result, err := BuildBlock(bc, txpool.New(), testProcessorAddr(0xFF), 3000)
	if err != nil {
		t.Fatal(err)
	}
	want := tcommon.Hash(ethtypes.EmptyRootHash)
	if got := result.Block.AccountStateRoot(); got != want {
		t.Fatalf("accountStateRoot: got %x, want empty trie root %x", got, want)
	}
}

func TestBuildThenInsert_JavaAccountStateRootIsSeparateFromInternalRoot(t *testing.T) {
	bc, witnessAddr, transfer := newLatestModeAccountRootChain(t)

	pool := txpool.New()
	if err := pool.Add(transfer); err != nil {
		t.Fatalf("pool.Add: %v", err)
	}

	result, err := BuildBlock(bc, pool, witnessAddr, 3000)
	if err != nil {
		t.Fatalf("BuildBlock: %v", err)
	}
	block := result.Block
	javaRoot := block.AccountStateRoot()
	if javaRoot == (tcommon.Hash{}) {
		t.Fatal("built block should carry java accountStateRoot")
	}
	if javaRoot == tcommon.Hash(ethtypes.EmptyRootHash) {
		t.Fatalf("transfer block accountStateRoot stayed at empty trie root: %x", javaRoot)
	}

	if err := bc.InsertBlock(block); err != nil {
		t.Fatalf("InsertBlock: %v", err)
	}

	internalRoot := rawdb.ReadBlockStateRoot(bc.chaindb, block.Hash())
	if internalRoot == (tcommon.Hash{}) {
		t.Fatal("internal block state root was not persisted")
	}
	if got := bc.HeadStateRoot(); got != internalRoot {
		t.Fatalf("head state root = %x, persisted internal root = %x", got, internalRoot)
	}
	commitmentRoot, ok, err := rawdb.ReadLatestDomainCommitmentRoot(bc.buffer)
	if err != nil || !ok {
		t.Fatalf("latest commitment root missing: ok=%v err=%v", ok, err)
	}
	if commitmentRoot != internalRoot {
		t.Fatalf("commitment root = %x, internal root = %x", commitmentRoot, internalRoot)
	}
	if internalRoot == javaRoot {
		t.Fatalf("internal CommitmentDomain root unexpectedly equals java accountStateRoot %x", javaRoot)
	}
	if got := bc.CurrentBlock().AccountStateRoot(); got != javaRoot {
		t.Fatalf("stored block accountStateRoot = %x, built java root = %x", got, javaRoot)
	}
}

func TestInsertBlock_RejectsMismatchedJavaAccountStateRoot(t *testing.T) {
	bc, witnessAddr, transfer := newLatestModeAccountRootChain(t)

	pool := txpool.New()
	if err := pool.Add(transfer); err != nil {
		t.Fatalf("pool.Add: %v", err)
	}
	result, err := BuildBlock(bc, pool, witnessAddr, 3000)
	if err != nil {
		t.Fatalf("BuildBlock: %v", err)
	}
	block := result.Block
	badRoot := block.AccountStateRoot()
	if badRoot == (tcommon.Hash{}) {
		t.Fatal("built block should carry java accountStateRoot")
	}
	badRoot[0] ^= 0xff
	block.SetAccountStateRoot(badRoot)
	block.ResetHash()

	err = bc.InsertBlock(block)
	if err == nil {
		t.Fatal("InsertBlock succeeded with mismatched accountStateRoot")
	}
	if !strings.Contains(err.Error(), "state root mismatch") {
		t.Fatalf("InsertBlock error = %v, want state root mismatch", err)
	}
	if got := bc.CurrentBlock().Number(); got != 0 {
		t.Fatalf("current block after failed insert = %d, want genesis", got)
	}
	if root := rawdb.ReadBlockStateRoot(bc.chaindb, block.Hash()); root != (tcommon.Hash{}) {
		t.Fatalf("failed block persisted internal root %x", root)
	}
}

func TestInsertBlock_RejectsExplicitZeroAndNon32ByteJavaAccountStateRoot(t *testing.T) {
	// Regression for CC-02: Java AccountStateCallBack skips validation only when
	// account_state_root.isEmpty() (len == 0). Explicit 32 zero bytes or 33-byte
	// 0x00||validRoot must fail consensus validation.
	t.Run("explicit_32_zero_bytes", func(t *testing.T) {
		bc, witnessAddr, transfer := newLatestModeAccountRootChain(t)
		pool := txpool.New()
		if err := pool.Add(transfer); err != nil {
			t.Fatalf("pool.Add: %v", err)
		}
		result, err := BuildBlock(bc, pool, witnessAddr, 3000)
		if err != nil {
			t.Fatalf("BuildBlock: %v", err)
		}
		block := result.Block
		block.Proto().BlockHeader.RawData.AccountStateRoot = make([]byte, 32)
		block.ResetHash()
		if err := bc.InsertBlock(block); err == nil || !strings.Contains(err.Error(), "state root mismatch") {
			t.Fatalf("InsertBlock(32 zero bytes) = %v, want state root mismatch", err)
		}
	})

	t.Run("oversized_33_byte_prefixed_valid_root", func(t *testing.T) {
		bc, witnessAddr, transfer := newLatestModeAccountRootChain(t)
		pool := txpool.New()
		if err := pool.Add(transfer); err != nil {
			t.Fatalf("pool.Add: %v", err)
		}
		result, err := BuildBlock(bc, pool, witnessAddr, 3000)
		if err != nil {
			t.Fatalf("BuildBlock: %v", err)
		}
		block := result.Block
		validRoot := block.AccountStateRoot()
		block.Proto().BlockHeader.RawData.AccountStateRoot = append([]byte{0x00}, validRoot.Bytes()...)
		block.ResetHash()
		if err := bc.InsertBlock(block); err == nil || !strings.Contains(err.Error(), "state root length mismatch") {
			t.Fatalf("InsertBlock(33-byte root) = %v, want state root length mismatch", err)
		}
	})
}

func TestInsertBlock_IgnoresHeaderAccountStateRootBeforeProposal25(t *testing.T) {
	bc, witnessAddr, transfer := newLatestModeAccountRootChainWithProposal25(t, false)

	pool := txpool.New()
	if err := pool.Add(transfer); err != nil {
		t.Fatalf("pool.Add: %v", err)
	}
	result, err := BuildBlock(bc, pool, witnessAddr, 3000)
	if err != nil {
		t.Fatalf("BuildBlock: %v", err)
	}
	block := result.Block
	if root := block.AccountStateRoot(); root != (tcommon.Hash{}) {
		t.Fatalf("builder emitted accountStateRoot before proposal #25: %x", root)
	}

	// Mainnet block 8,222,293 contains this isolated root even though proposal
	// parameter #25 was never activated. java-tron ignores it while the dynamic
	// property is disabled, so importing the block must not validate the field.
	historicalRoot := tcommon.HexToHash("a57c51100c8d55b4a5e760260b344adfe7c93a76efccf12283ad8067177e7387")
	block.SetAccountStateRoot(historicalRoot)
	block.ResetHash()

	if err := bc.InsertBlock(block); err != nil {
		t.Fatalf("InsertBlock rejected pre-proposal accountStateRoot: %v", err)
	}
	if got := bc.CurrentBlock().AccountStateRoot(); got != historicalRoot {
		t.Fatalf("stored header accountStateRoot = %x, want %x", got, historicalRoot)
	}
}

func newLatestModeAccountRootChain(t *testing.T) (*BlockChain, tcommon.Address, *types.Transaction) {
	return newLatestModeAccountRootChainWithProposal25(t, true)
}

func newLatestModeAccountRootChainWithProposal25(t *testing.T, enabled bool) (*BlockChain, tcommon.Address, *types.Transaction) {
	t.Helper()

	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	cfg := *params.MainnetChainConfig

	key, sender := keyAndAddr(t)
	witnessAddr := testProcessorAddr(0xFF)
	allowAccountStateRoot := int64(0)
	if enabled {
		allowAccountStateRoot = 1
	}
	genesis := &params.Genesis{
		Config:    &cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: sender, Balance: 100_000_000},
			{Address: witnessAddr, Balance: 1_000_000},
		},
		DynamicProperties: map[string]int64{
			"allow_account_state_root": allowAccountStateRoot,
			"next_maintenance_time":    1<<62 - 1,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, sdb, &cfg)
	if err != nil {
		t.Fatal(err)
	}
	return bc, witnessAddr, buildTransferTx(t, sender, testProcessorAddr(2), 1_000_000, 0, key)
}

func TestBuildBlock_WithTransactions(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)

	key, sender := keyAndAddr(t)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: sender, Balance: 100_000_000},
		},
	}
	SetupGenesisBlock(diskdb, genesis)
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}

	pool := txpool.New()
	tx := buildTransferTx(t, sender, testProcessorAddr(2), 1_000_000, 0, key)
	pool.Add(tx)

	witnessAddr := testProcessorAddr(0xFF)
	result, err := BuildBlock(bc, pool, witnessAddr, 3000)
	if err != nil {
		t.Fatal(err)
	}

	if len(result.Block.Transactions()) != 1 {
		t.Fatalf("expected 1 transaction, got %d", len(result.Block.Transactions()))
	}
}

func TestBuildBlock_IgnoresPendingTransactionRet(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)

	key, owner := keyAndAddr(t)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: owner, Balance: 100_000_000},
		},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts": 1,
		},
	}
	SetupGenesisBlock(diskdb, genesis)
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}

	csc := &contractpb.CreateSmartContract{
		OwnerAddress: owner.Bytes(),
		NewContract: &contractpb.SmartContract{
			OriginAddress: owner.Bytes(),
			Name:          "RetProbe",
			Bytecode:      []byte{0x60, 0x00, 0x60, 0x00, 0xf3},
		},
	}
	param, err := anypb.New(csc)
	if err != nil {
		t.Fatalf("anypb.New: %v", err)
	}
	tx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Expiration: 60_000,
			FeeLimit:   10_000_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_CreateSmartContract,
				Parameter: param,
			}},
		},
	})

	tx = signTestTx(t, tx, key)
	pool := txpool.New()
	if err := pool.Add(tx); err != nil {
		t.Fatalf("pool.Add: %v", err)
	}
	pool.Get(tx.Hash()).Proto().Ret = []*corepb.Transaction_Result{{
		ContractRet: corepb.Transaction_Result_OUT_OF_TIME,
	}}

	result, err := BuildBlock(bc, pool, testProcessorAddr(0xFF), 3000)
	if err != nil {
		t.Fatal(err)
	}
	txs := result.Block.Transactions()
	if len(txs) != 1 {
		t.Fatalf("expected 1 transaction, got %d", len(txs))
	}
	ret := txs[0].Proto().GetRet()
	if len(ret) != 1 {
		t.Fatalf("ret count: got %d, want 1", len(ret))
	}
	if got := ret[0].GetContractRet(); got != corepb.Transaction_Result_SUCCESS {
		t.Fatalf("contractRet: got %s, want SUCCESS", got)
	}
	if got := txs[0].Proto().GetRet()[0].GetRet(); got != corepb.Transaction_Result_SUCESS {
		t.Fatalf("ret code: got %s, want SUCESS", got)
	}
}

func TestBuildBlock_FinalizesSelfDestructBetweenTransactions(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)

	key, owner := keyAndAddr(t)
	contractAddr := testProcessorAddr(0x80)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: owner, Balance: 100_000_000},
		},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts":        1,
			"allow_tvm_selfdestruct_restriction": 0,
		},
	}
	_, genesisHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		t.Fatal(err)
	}

	root := rawdb.ReadGenesisStateRoot(diskdb)
	statedb, err := state.New(root, sdb)
	if err != nil {
		t.Fatalf("open genesis state: %v", err)
	}
	statedb.CreateAccount(contractAddr, corepb.AccountType_Contract)
	statedb.SetContract(contractAddr, &contractpb.SmartContract{
		OriginAddress:   owner.Bytes(),
		ContractAddress: contractAddr.Bytes(),
		Name:            "SelfDestruct",
	})
	code := append([]byte{0x73}, owner.Bytes()[1:]...)
	code = append(code, 0xff)
	statedb.SetCode(contractAddr, code)
	newRoot, err := commitGenesisFixture(t, diskdb, statedb)
	if err != nil {
		t.Fatalf("commit seeded contract: %v", err)
	}
	seeded, err := state.New(newRoot, sdb)
	if err != nil {
		t.Fatalf("open seeded state: %v", err)
	}
	if got := seeded.GetCode(contractAddr); len(got) == 0 {
		t.Fatal("seeded code missing from state")
	}
	if got := rawdb.ReadCode(diskdb, contractAddr); len(got) != 0 {
		t.Fatalf("seeded code wrote legacy flat mirror: %x", got)
	}
	rawdb.WriteGenesisStateRoot(diskdb, newRoot)
	rawdb.WriteBlockStateRoot(diskdb, genesisHash, newRoot)

	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}

	trigger := func(ts int64) *types.Transaction {
		param, err := anypb.New(&contractpb.TriggerSmartContract{OwnerAddress: owner.Bytes(), ContractAddress: contractAddr.Bytes()})
		if err != nil {
			t.Fatal(err)
		}
		return signTestTx(t, types.NewTransactionFromPB(&corepb.Transaction{RawData: &corepb.TransactionRaw{
			Timestamp: ts, Expiration: 60_000, FeeLimit: 10_000_000,
			Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TriggerSmartContract, Parameter: param}},
		}}), key)
	}
	tx1, tx2 := trigger(1), trigger(2)

	pool := txpool.New()
	if err := pool.Add(tx1); err != nil {
		t.Fatalf("pool.Add tx1: %v", err)
	}
	if err := pool.Add(tx2); err != nil {
		t.Fatalf("pool.Add tx2: %v", err)
	}

	result, err := BuildBlock(bc, pool, testProcessorAddr(0xFF), 3000)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(result.Block.Transactions()); got != 1 {
		t.Fatalf("included txs: got %d, want 1", got)
	}
	if got := len(result.FailedTxIDs); got != 1 {
		t.Fatalf("failed txs: got %d, want 1", got)
	}
}

func TestBuildBlock_SkipsFailingTx(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)

	key, sender := keyAndAddr(t)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: sender, Balance: 100_000_000},
		},
	}
	SetupGenesisBlock(diskdb, genesis)
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}

	pool := txpool.New()
	tx1 := buildTransferTx(t, sender, testProcessorAddr(2), 1_000_000, 0, key)
	pool.Add(tx1)
	tx2 := buildTransferTx(t, sender, testProcessorAddr(4), 1_000_000_000, 0, key) // insufficient funds
	pool.Add(tx2)

	witnessAddr := testProcessorAddr(0xFF)
	result, err := BuildBlock(bc, pool, witnessAddr, 3000)
	if err != nil {
		t.Fatal(err)
	}

	if len(result.Block.Transactions()) != 1 {
		t.Fatalf("expected 1 transaction (skipped failing), got %d", len(result.Block.Transactions()))
	}
	if len(result.FailedTxIDs) != 1 {
		t.Fatalf("expected 1 failed tx, got %d", len(result.FailedTxIDs))
	}
}

// TestBuildThenInsert_NoDuplicateReward is the regression test for the
// producer-side double-write of payBlockReward / applyRewardMaintenance.
//
// Before the fix, BuildBlock wrote cycleReward to bc.db directly; then
// InsertBlock → applyBlock → ProcessBlock read that value from the buffer
// (which falls through to disk) and added the reward again, doubling
// cycleReward[N][witness] and witness allowance on every locally-produced block.
//
// With change_delegation=1 and the default 20% brokerage, a single block
// reward of 32_000_000 SUN should produce:
//
//	witness allowance: int64(0.20 × 32_000_000) = 6_400_000 SUN
//	cycle reward:      32_000_000 − 6_400_000 = 25_600_000 SUN
//
// Double-write would give 51_200_000 cycle reward and 12_800_000 allowance.
func TestBuildThenInsert_NoDuplicateReward(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)

	witnessAddr := testProcessorAddr(0x10)
	const brokerage = 20 // 20% default

	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		// Witness must appear in Accounts so statedb.AddAllowance finds the object.
		Accounts: []params.GenesisAccount{
			{Address: witnessAddr, Balance: 1_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witnessAddr, VoteCount: 1000, URL: "http://sr1"},
		},
		DynamicProperties: map[string]int64{
			"change_delegation":     1,
			"next_maintenance_time": 9_000_000_000, // far in future; no maintenance
		},
	}
	_, genesisHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		t.Fatal(err)
	}

	// Pre-seed cycle brokerage for cycle 0 so payBlockReward sees the correct
	// rate (mirrors what applyRewardMaintenance writes at maintenance boundary).
	dp0 := loadGenesisDP(t, diskdb)
	curCycle := dp0.CurrentCycleNumber()
	genesisState, err := state.New(rawdb.ReadGenesisStateRoot(diskdb), sdb)
	if err != nil {
		t.Fatalf("open genesis state: %v", err)
	}
	if err := genesisState.WriteCycleBrokerage(curCycle, witnessAddr.Bytes(), brokerage); err != nil {
		t.Fatalf("seed cycle brokerage: %v", err)
	}
	newGenesisRoot, err := commitGenesisFixture(t, diskdb, genesisState)
	if err != nil {
		t.Fatalf("commit cycle brokerage seed: %v", err)
	}
	rawdb.WriteGenesisStateRoot(diskdb, newGenesisRoot)
	rawdb.WriteBlockStateRoot(diskdb, genesisHash, newGenesisRoot)

	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	headRootBeforeBuild := bc.HeadStateRoot()

	pool := txpool.New()
	result, err := BuildBlock(bc, pool, witnessAddr, 3000)
	if err != nil {
		t.Fatalf("BuildBlock: %v", err)
	}
	block := result.Block
	if got := bc.CurrentBlock().Number(); got != 0 {
		t.Fatalf("BuildBlock advanced current block to %d, want genesis", got)
	}
	if got := bc.HeadStateRoot(); got != headRootBeforeBuild {
		t.Fatalf("BuildBlock changed head state root to %x, want %x", got, headRootBeforeBuild)
	}
	preInsertState, err := bc.openState(bc.HeadStateRoot())
	if err != nil {
		t.Fatalf("open pre-insert state: %v", err)
	}
	if got := preInsertState.GetAllowance(witnessAddr); got != 0 {
		t.Fatalf("BuildBlock persisted witness allowance before InsertBlock: got %d, want 0", got)
	}
	if got := preInsertState.ReadCycleReward(curCycle, witnessAddr.Bytes()); got != 0 {
		t.Fatalf("BuildBlock persisted cycleReward before InsertBlock: got %d, want 0", got)
	}
	if pending, ok := bc.cycleRewards.PendingCycleReward(curCycle, witnessAddr); ok || pending != 0 {
		t.Fatalf("BuildBlock wrote pending cycleReward before InsertBlock: got ok=%v amount=%d, want absent", ok, pending)
	}
	if _, rewards, ok, err := rawdb.ReadCycleRewardPending(bc.BufferedDB()); err != nil || ok {
		t.Fatalf("BuildBlock wrote cycleReward pending row before InsertBlock: ok=%v rewards=%v err=%v", ok, rewards, err)
	}

	if err := bc.InsertBlock(block); err != nil {
		t.Fatalf("InsertBlock: %v", err)
	}
	// The flush from applyBlock runs asynchronously; wait before reading
	// disk-side counters (cycleReward) below.
	bc.WaitForFlushSettled()

	// Compute expected values accounting for both payBlockReward and
	// payStandbyWitness. With 1 witness holding all 1000 votes:
	//   payBlockReward(32M): voter gets 32M×0.8=25.6M, witness allowance +6.4M
	//   payStandbyWitness(16M): that witness gets 16M; voter gets 16M×0.8=12.8M,
	//                           witness allowance +3.2M
	// Total: cycleReward = 38.4M, allowance = 9.6M.
	// Under the old double-write: cycleReward = 76.8M, allowance = 19.2M.
	dp := loadDPAtRoot(t, diskdb, bc.StateDB(), bc.HeadStateRoot())
	payPerBlock := dp.WitnessPayPerBlock()   // 32_000_000
	standbyPay := dp.Witness127PayPerBlock() // 16_000_000 (single witness gets all)
	brokerageRate := float64(brokerage) / 100.0
	wantAllowance := int64(brokerageRate*float64(payPerBlock)) +
		int64(brokerageRate*float64(standbyPay)) // 6_400_000 + 3_200_000 = 9_600_000
	// voter portion: (1-brokerage%) of (payPerBlock + standbyPay)
	wantCycleReward := (payPerBlock - int64(brokerageRate*float64(payPerBlock))) +
		(standbyPay - int64(brokerageRate*float64(standbyPay))) // 25_600_000 + 12_800_000 = 38_400_000

	// Read allowance from post-apply state.
	headRoot := bc.HeadStateRoot()
	postState, err := bc.openState(headRoot)
	if err != nil {
		t.Fatalf("open post state: %v", err)
	}
	gotAllowance := postState.GetAllowance(witnessAddr)
	if gotAllowance != wantAllowance {
		t.Errorf("witness allowance: got %d, want %d (double-write would give %d)",
			gotAllowance, wantAllowance, wantAllowance*2)
	}

	// Read cycle reward from rooted state plus the non-rooted current-cycle
	// pending accumulator. Non-maintenance blocks no longer root this hot key.
	gotCycleReward := postState.ReadCycleReward(curCycle, witnessAddr.Bytes())
	if pending, ok := bc.cycleRewards.PendingCycleReward(curCycle, witnessAddr); ok {
		gotCycleReward += pending
	}
	if gotCycleReward != wantCycleReward {
		t.Errorf("cycleReward[%d][witness]: got %d, want %d (double-write would give %d)",
			curCycle, gotCycleReward, wantCycleReward, wantCycleReward*2)
	}
}

func TestSignBlock(t *testing.T) {
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    1,
				Timestamp: 3000,
			},
		},
	})

	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}

	err = SignBlock(block, key)
	if err != nil {
		t.Fatal(err)
	}

	sig := block.WitnessSignature()
	if len(sig) != 65 {
		t.Fatalf("signature length: want 65, got %d", len(sig))
	}
}

// TestBuildBlock_MaintenanceBoundaryParity verifies CHAIN-14:
// omitting throwaway rewards/maintenance/FlushRooted/Commit inside buildBlockLocked
// produces byte-identical serialized block headers (Number, ParentHash,
// Timestamp, WitnessAddress, Version, TxTrieRoot, AccountStateRoot) and
// canonical post-InsertBlock state + MuHash3072 commitment at a maintenance
// boundary compared against an independent reference chain with DPoS enabled.
func TestBuildBlock_MaintenanceBoundaryParity(t *testing.T) {
	witnessKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	witnessAddr := crypto.PubkeyToAddress(&witnessKey.PublicKey)
	senderKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	sender := crypto.PubkeyToAddress(&senderKey.PublicKey)
	receiver := testProcessorAddr(3)
	const maintInterval = int64(6_000)

	makeGenesis := func() *params.Genesis {
		return &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Accounts: []params.GenesisAccount{
				{Address: witnessAddr, Balance: 100_000_000},
				{Address: sender, Balance: 100_000_000},
			},
			Witnesses: []params.GenesisWitness{
				{Address: witnessAddr, VoteCount: 1000, URL: "http://w"},
			},
			DynamicProperties: map[string]int64{
				"maintenance_time_interval": maintInterval,
				"next_maintenance_time":     maintInterval,
				"change_delegation":         1,
				"allow_account_state_root":  1,
			},
		}
	}

	// Primary chain using BuildBlock + real DPoS consensus engine (enforces TxTrieRoot & signatures).
	diskdb := ethrawdb.NewMemoryDatabase()
	genesis := makeGenesis()
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), genesis.Config)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	bc.SetEngine(dpos.New(bc))

	pool := txpool.New()
	res1, err := BuildBlock(bc, pool, witnessAddr, 3_000)
	if err != nil {
		t.Fatalf("BuildBlock 1: %v", err)
	}
	if err := SignBlock(res1.Block, witnessKey); err != nil {
		t.Fatalf("SignBlock 1: %v", err)
	}
	if err := bc.InsertBlock(res1.Block); err != nil {
		t.Fatalf("InsertBlock 1: %v", err)
	}

	tc := &contractpb.TransferContract{
		OwnerAddress: sender.Bytes(),
		ToAddress:    receiver.Bytes(),
		Amount:       10_000,
	}
	param, _ := anypb.New(tc)
	ref1Num := res1.Block.Number()
	ref1Hash := res1.Block.Hash()
	tx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			RefBlockBytes: []byte{byte(ref1Num >> 8), byte(ref1Num)},
			RefBlockHash:  ref1Hash[8:16],
			Timestamp:     6_000,
			Expiration:    66_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: param,
			}},
		},
	})
	txSig, err := crypto.Sign(tx.Hash().Bytes(), senderKey)
	if err != nil {
		t.Fatal(err)
	}
	tx.Proto().Signature = [][]byte{txSig}
	if err := pool.Add(tx); err != nil {
		t.Fatal(err)
	}

	// Independent reference chain built without BuildBlock for block 2:
	// insert identical block 1, then construct block 2 header fields independently
	// (TransactionMerkleRoot + ProcessBlockWithJavaAccountStateRoot) and insert.
	refDB := ethrawdb.NewMemoryDatabase()
	refGenesis := makeGenesis()
	if _, _, err := SetupGenesisBlock(refDB, refGenesis); err != nil {
		t.Fatal(err)
	}
	refBC, err := NewBlockChain(refDB, state.NewDatabase(refDB), refGenesis.Config)
	if err != nil {
		t.Fatal(err)
	}
	defer refBC.Close()
	refBC.SetEngine(dpos.New(refBC))
	if err := refBC.InsertBlock(res1.Block); err != nil {
		t.Fatalf("ref InsertBlock 1: %v", err)
	}

	// Build block 2 on primary chain at maintenance boundary (ts == 6000).
	rootBefore := bc.HeadStateRoot()
	res2, err := BuildBlock(bc, pool, witnessAddr, 6_000)
	if err != nil {
		t.Fatalf("BuildBlock 2 (maintenance boundary): %v", err)
	}
	if bc.HeadStateRoot() != rootBefore {
		t.Fatal("BuildBlock mutated canonical HeadStateRoot")
	}
	if err := SignBlock(res2.Block, witnessKey); err != nil {
		t.Fatalf("SignBlock 2: %v", err)
	}

	// Independently compute expected block 2 TxTrieRoot and Java AccountStateRoot
	// by executing the block transactions on a fresh copy of refBC's block-1 state.
	if len(res2.Block.Proto().Transactions) != 1 {
		t.Fatalf("built maintenance block tx count = %d, want 1", len(res2.Block.Proto().Transactions))
	}
	refParent := refBC.CurrentBlock()
	refTxProto := proto.Clone(res2.Block.Proto().Transactions[0]).(*corepb.Transaction)
	expectedTxTrieRoot, err := types.TransactionMerkleRoot([]*corepb.Transaction{refTxProto})
	if err != nil {
		t.Fatalf("TransactionMerkleRoot: %v", err)
	}
	refPreState, err := refBC.openState(refBC.HeadStateRoot())
	if err != nil {
		t.Fatal(err)
	}
	refPreDP := state.LoadDynamicProperties(refBC.BufferedDB(), refPreState)
	probeBlk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         2,
				ParentHash:     refParent.Hash().Bytes(),
				Timestamp:      6_000,
				WitnessAddress: witnessAddr.Bytes(),
				Version:        params.BlockVersion,
				TxTrieRoot:     expectedTxTrieRoot.Bytes(),
			},
		},
		Transactions: []*corepb.Transaction{refTxProto},
	})
	refBC.buffer.BeginBlock(tcommon.Hash{9}, 99)
	_, expectedAcctRoot, err := ProcessBlockWithJavaAccountStateRoot(
		refPreState, refPreDP, probeBlk, refBC.buffer,
		refBC.ActiveWitnesses(), refBC.genesisBlock.Timestamp(), false, refParent.AccountStateRoot(),
	)
	refBC.buffer.DiscardActive()
	if err != nil {
		t.Fatalf("independent ProcessBlockWithJavaAccountStateRoot: %v", err)
	}
	expectedHeaderRaw := &corepb.BlockHeaderRaw{
		Number:           2,
		ParentHash:       refParent.Hash().Bytes(),
		Timestamp:        6_000,
		WitnessAddress:   witnessAddr.Bytes(),
		Version:          params.BlockVersion,
		TxTrieRoot:       expectedTxTrieRoot.Bytes(),
		AccountStateRoot: expectedAcctRoot.Bytes(),
	}
	gotHeaderRaw := res2.Block.Proto().BlockHeader.RawData
	if !proto.Equal(gotHeaderRaw, expectedHeaderRaw) {
		t.Fatalf("built maintenance BlockHeader.RawData mismatch:\ngot:  %+v\nwant: %+v", gotHeaderRaw, expectedHeaderRaw)
	}
	gotHeaderBytes, err := (proto.MarshalOptions{Deterministic: true}).Marshal(gotHeaderRaw)
	if err != nil {
		t.Fatal(err)
	}
	wantHeaderBytes, err := (proto.MarshalOptions{Deterministic: true}).Marshal(expectedHeaderRaw)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotHeaderBytes, wantHeaderBytes) {
		t.Fatalf("serialized maintenance BlockHeader.RawData bytes differ: got=%x want=%x", gotHeaderBytes, wantHeaderBytes)
	}

	// Sign and insert independent reference block 2 into refBC, and insert built block 2 into bc.
	refBlock2 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: expectedHeaderRaw},
		Transactions: []*corepb.Transaction{refTxProto},
	})
	if err := SignBlock(refBlock2, witnessKey); err != nil {
		t.Fatalf("SignBlock ref 2: %v", err)
	}
	if err := bc.InsertBlock(res2.Block); err != nil {
		t.Fatalf("InsertBlock 2 (maintenance boundary): %v", err)
	}
	if err := refBC.InsertBlock(refBlock2); err != nil {
		t.Fatalf("ref InsertBlock 2 (maintenance boundary): %v", err)
	}
	bc.WaitForFlushSettled()
	refBC.WaitForFlushSettled()

	if bc.CurrentBlock().Hash() != refBC.CurrentBlock().Hash() {
		t.Fatalf("canonical block hash mismatch: got=%x want=%x", bc.CurrentBlock().Hash(), refBC.CurrentBlock().Hash())
	}
	if bc.HeadStateRoot() != refBC.HeadStateRoot() {
		t.Fatalf("post-InsertBlock MuHash/HeadStateRoot mismatch: got=%x want=%x", bc.HeadStateRoot(), refBC.HeadStateRoot())
	}
	if got, want := bc.DynProps().NextMaintenanceTime(), refBC.DynProps().NextMaintenanceTime(); got <= 6_000 || got != want {
		t.Fatalf("NextMaintenanceTime mismatch: got=%d want=%d (> 6000)", got, want)
	}
	gotSt, err := bc.openState(bc.HeadStateRoot())
	if err != nil {
		t.Fatal(err)
	}
	refSt, err := refBC.openState(refBC.HeadStateRoot())
	if err != nil {
		t.Fatal(err)
	}
	for _, addr := range []tcommon.Address{witnessAddr, sender, receiver} {
		if got, want := gotSt.GetBalance(addr), refSt.GetBalance(addr); got != want {
			t.Fatalf("post-InsertBlock balance(%x) = %d, want %d", addr, got, want)
		}
	}
}

func BenchmarkBuildBlock_NormalAndMaintenance(b *testing.B) {
	run := func(b *testing.B, ts int64) {
		witnessAddr := testProcessorAddr(1)
		diskdb := ethrawdb.NewMemoryDatabase()
		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Accounts:  []params.GenesisAccount{{Address: witnessAddr, Balance: 100_000_000}},
			Witnesses: []params.GenesisWitness{{Address: witnessAddr, VoteCount: 1000, URL: "http://w"}},
			DynamicProperties: map[string]int64{
				"maintenance_time_interval": 6_000,
				"next_maintenance_time":     6_000,
				"change_delegation":         1,
			},
		}
		if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
			b.Fatal(err)
		}
		bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), genesis.Config)
		if err != nil {
			b.Fatal(err)
		}
		defer bc.Close()
		pool := txpool.New()
		b1, err := BuildBlock(bc, pool, witnessAddr, 3_000)
		if err != nil {
			b.Fatal(err)
		}
		if err := bc.InsertBlock(b1.Block); err != nil {
			b.Fatal(err)
		}
		bc.WaitForFlushSettled()

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := BuildBlock(bc, pool, witnessAddr, ts); err != nil {
				b.Fatal(err)
			}
		}
	}
	b.Run("Normal", func(b *testing.B) { run(b, 5_000) })
	b.Run("MaintenanceBoundary", func(b *testing.B) { run(b, 6_000) })
}

func newPackingChain(t *testing.T, sender tcommon.Address, props map[string]int64) *BlockChain {
	t.Helper()
	db := ethrawdb.NewMemoryDatabase()
	g := &params.Genesis{Config: params.MainnetChainConfig, Accounts: []params.GenesisAccount{{Address: sender, Balance: 100_000_000_000}}, DynamicProperties: props}
	if _, _, err := SetupGenesisBlock(db, g); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(db, state.NewDatabase(db), g.Config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bc.Close() })
	return bc
}

func TestBuildBlockPermissionOrderingAndSigner(t *testing.T) {
	key, sender := keyAndAddr(t)
	_, next := keyAndAddr(t)
	bc := newPackingChain(t, sender, map[string]int64{"allow_multi_sign": 1})
	pool := txpool.New()
	first := buildTransferTx(t, sender, next, 1000, 0, key)
	rotate := signedPermissionRotation(t, sender, next, key, nil, nil)
	after := buildTransferTx(t, sender, next, 2000, 0, key)
	for _, tx := range []*types.Transaction{first, rotate, after} {
		if err := pool.Add(tx); err != nil {
			t.Fatal(err)
		}
	}
	res, err := BuildBlock(bc, pool, testCoreAddr(8), 3000)
	if err != nil {
		t.Fatal(err)
	}
	txs := res.Block.Transactions()
	if len(txs) != 2 || txs[0].Hash() != first.Hash() || txs[1].Hash() != rotate.Hash() || len(res.FailedTxIDs) != 0 {
		t.Fatalf("expected prior normal and rotation, later tx deferred: packed %d failed %v", len(txs), res.FailedTxIDs)
	}
	legacy := newPackingChain(t, sender, nil)
	if _, err := BuildBlockWithOptions(legacy, txpool.New(), sender, 3000, BuildBlockOptions{SignerAddr: next}); err == nil {
		t.Fatal("delegation accepted before multi-sign")
	}
}

func TestProduceBlockEvictsInvalidBeforeSigning(t *testing.T) {
	key, sender := keyAndAddr(t)
	other, to := keyAndAddr(t)
	bc := newPackingChain(t, sender, nil)
	pool := txpool.New()
	valid := buildTransferTx(t, sender, to, 123, 0, key)
	invalid := buildTransferTx(t, sender, to, 124, 0, other)
	unsigned := buildTransferTx(t, sender, to, 125, 0)
	for _, tx := range []*types.Transaction{valid, invalid, unsigned} {
		if err := pool.Add(tx); err != nil {
			t.Fatal(err)
		}
	}
	stop := errors.New("signer unavailable")
	_, err := bc.ProduceBlock(pool, testCoreAddr(8), 3000, BuildBlockOptions{}, func(b *types.Block) error {
		if len(b.Transactions()) != 1 || b.Transactions()[0].Hash() != valid.Hash() || pool.Get(invalid.Hash()) != nil || pool.Get(unsigned.Hash()) != nil {
			t.Fatal("invalid transactions survived until signing")
		}
		return stop
	})
	if !errors.Is(err, stop) || pool.Get(valid.Hash()) == nil || bc.CurrentBlock().Number() != 0 {
		t.Fatalf("valid transaction lost on signing failure: %v", err)
	}
}

func TestBuildBlockStrictTaposFailureRetainsPending(t *testing.T) {
	key, sender := keyAndAddr(t)
	db := &taposFaultStore{KeyValueStore: rawdb.NewMemoryDatabase(), key: rawdb.TaposRefStorageKey(42)}
	g := &params.Genesis{Config: params.MainnetChainConfig, Accounts: []params.GenesisAccount{{Address: sender, Balance: 100_000_000}}}
	if _, _, err := SetupGenesisBlock(db, g); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), g.Config)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	bc.SetEngine(dpos.New(bc))
	pool := txpool.New()
	hash := tcommon.Hash{8: 9}
	tx := buildTransferTxWithRef(t, sender, testCoreAddr(2), 123, 0, []byte{0, 42}, hash[8:16], key)
	if err := pool.Add(tx); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteTaposRef(db, 42, hash); err != nil {
		t.Fatal(err)
	}
	db.fault = errors.New("TAPOS disk fault")
	res, err := bc.ProduceBlock(pool, testCoreAddr(8), 3000, BuildBlockOptions{}, func(*types.Block) error { t.Fatal("signed after read failure"); return nil })
	if !errors.Is(err, db.fault) || res != nil || pool.Get(tx.Hash()) == nil {
		t.Fatalf("failed lookup: result %v err %v", res, err)
	}
}

func TestBuildBlockInBlockSizeRules(t *testing.T) {
	key, sender := keyAndAddr(t)
	for _, enabled := range []int64{0, 1} {
		bc := newPackingChain(t, sender, map[string]int64{"max_create_account_tx_size": 1, "consensus_logic_optimization": enabled})
		pool := txpool.New()
		small := buildTransferTx(t, sender, testCoreAddr(2), 10, 0, key)
		large := buildTransferTx(t, sender, testCoreAddr(3), 20, 0, key)
		padTxDataToLargestValidSize(t, large)
		large.ResetCaches()
		large = signTestTx(t, large, key)
		if !errors.Is(ValidateTxCommon(large, 0), ErrTransactionTooLarge) {
			t.Fatal("expected pending size check")
		}
		for _, tx := range []*types.Transaction{small, large} {
			if err := pool.Add(tx); err != nil {
				t.Fatal(err)
			}
		}
		res, err := BuildBlock(bc, pool, testCoreAddr(8), 3000)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Block.Transactions()) != 2-2*int(enabled) || len(res.FailedTxIDs) != 2*int(enabled) {
			t.Fatalf("optimization %d: packed %d failed %v", enabled, len(res.Block.Transactions()), res.FailedTxIDs)
		}
	}
}

func TestBuildBlockPQReservationAndSigning(t *testing.T) {
	for _, scheme := range []corepb.PQScheme{corepb.PQScheme_FN_DSA_512, corepb.PQScheme_ML_DSA_44} {
		header := &corepb.BlockHeader{}
		reserveWitnessSignature(header, scheme)
		maxSize, _ := pq.AuthSigWireSizeUpperBound(scheme)
		if got := proto.Size(header); got != maxSize || len(header.WitnessSignature) != 0 {
			t.Fatalf("scheme %s reserved %d want %d", scheme, got, maxSize)
		}
	}
	pub, _, addr := mlDsaSigner(t, nil)
	bc := newPackingChain(t, addr, map[string]int64{"allow_ml_dsa_44": 1})
	res, err := BuildBlockWithOptions(bc, txpool.New(), addr, 3000, BuildBlockOptions{SignerAddr: addr, PQScheme: corepb.PQScheme_ML_DSA_44})
	if err != nil {
		t.Fatal(err)
	}
	signer := PQSigner{Scheme: corepb.PQScheme_ML_DSA_44, PublicKey: pub, Sign: func(digest []byte) ([]byte, error) {
		_, sig, _ := mlDsaSigner(t, digest)
		return sig, nil
	}}
	if err := SignBlockWithPQ(res.Block, signer); err != nil {
		t.Fatal(err)
	}
	if err := dpos.VerifyBlockSignatureOnNetwork(res.Block, addr, true, bc.DynProps()); err != nil {
		t.Fatal(err)
	}
	signer.Sign = func([]byte) ([]byte, error) { return []byte{1}, nil }
	if err := SignBlockWithPQ(res.Block, signer); err == nil {
		t.Fatal("invalid callback signature accepted")
	}
	if err := dpos.VerifyBlockSignatureOnNetwork(res.Block, addr, true, bc.DynProps()); err != nil {
		t.Fatal("failed callback mutated signed block")
	}
}

type failingPackingIndex struct{ err error }

func (idx failingPackingIndex) BlockNumberByHash(tcommon.Hash) (uint64, bool, error) {
	return 0, false, nil
}
func (idx failingPackingIndex) TransactionBlockNumberByHash(tcommon.Hash) (uint64, bool, error) {
	return 0, false, idx.err
}
func (idx failingPackingIndex) TransactionBlockNumberByHashSince(tcommon.Hash, uint64) (uint64, bool, error) {
	return 0, false, idx.err
}

func TestBuildBlockDuplicateReadFailure(t *testing.T) {
	key, sender := keyAndAddr(t)
	bc := newPackingChain(t, sender, nil)
	pool := txpool.New()
	tx := buildTransferTx(t, sender, testCoreAddr(2), 100, 0, key)
	if err := pool.Add(tx); err != nil {
		t.Fatal(err)
	}
	want := errors.New("unavailable transaction index")
	bc.chaindb.SetChainIndexReader(failingPackingIndex{want})
	bc.recentTxBloom.ResetAfter(0)
	res, err := BuildBlock(bc, pool, testCoreAddr(8), 3000)
	if !errors.Is(err, want) || res != nil || pool.Get(tx.Hash()) == nil {
		t.Fatalf("duplicate lookup: result %v, err %v", res, err)
	}
}

func TestBuildBlockEmptyPoolRejectsCorruptProperties(t *testing.T) {
	bc := newPackingChain(t, testCoreAddr(1), nil)
	s, err := state.New(rawdb.ReadGenesisStateRoot(bc.db), bc.stateDB)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SystemKVPut(kvdomains.SystemDynamicProperty, []byte("allow_multi_sign"), []byte{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := commitGenesisFixture(t, bc.db, s); err != nil {
		t.Fatal(err)
	}
	if res, err := BuildBlock(bc, txpool.New(), testCoreAddr(8), 3000); res != nil || err == nil || !strings.Contains(err.Error(), "allow_multi_sign") {
		t.Fatalf("corrupt properties: %v, %v", res, err)
	}
}

func TestBuildBlockRevalidatesDisabledPQScheme(t *testing.T) {
	pub, _, owner := mlDsaSigner(t, nil)
	tx := buildTransferTx(t, owner, testCoreAddr(2), 100, 0)
	_, sig, _ := mlDsaSigner(t, tx.Hash().Bytes())
	tx.Proto().PqAuthSig = []*corepb.PQAuthSig{{Scheme: corepb.PQScheme_ML_DSA_44, PublicKey: pub, Signature: sig}}
	pool := txpool.New()
	if err := pool.Add(tx); err != nil {
		t.Fatal(err)
	}
	// The same pending object (including its signature cache) must be
	// authorized under the properties of the new parent every time.
	for _, enabled := range []int64{1, 0} {
		bc := newPackingChain(t, owner, map[string]int64{"allow_ml_dsa_44": enabled})
		res, err := BuildBlock(bc, pool, testCoreAddr(8), 3000)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Block.Transactions()) != int(enabled) || len(res.FailedTxIDs) != 1-int(enabled) {
			t.Fatalf("allow_ml_dsa_44 %d: packed %d failed %v", enabled, len(res.Block.Transactions()), res.FailedTxIDs)
		}
		if enabled == 0 && res.FailedTxIDs[0] != tx.Hash() {
			t.Fatal("wrong failed transaction ID")
		}
	}
}
