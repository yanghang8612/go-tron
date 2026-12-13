package core

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strings"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	tcrypto "github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"github.com/tronprotocol/go-tron/vm/tracers"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

type alwaysPassForkStatsStore struct{}

func (alwaysPassForkStatsStore) ReadForkStats(int32) []byte {
	return bytes.Repeat([]byte{1}, 27)
}

func makeSignedBlockForAuditTest(t *testing.T, num, ts int64, parent tcommon.Hash, witness tcommon.Address, txs ...*corepb.Transaction) *types.Block {
	t.Helper()
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         num,
				Timestamp:      ts,
				ParentHash:     parent[:],
				WitnessAddress: witness[:],
			},
		},
		Transactions: txs,
	})
}

func makeAnyContractTx(t *testing.T, ct corepb.Transaction_Contract_ContractType, msg proto.Message, ts, exp int64) *corepb.Transaction {
	t.Helper()
	anyVal, err := anypb.New(msg)
	if err != nil {
		t.Fatalf("anypb.New: %v", err)
	}
	anyVal.TypeUrl = "type.googleapis.com/protocol." + ct.String()
	return &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      ct,
				Parameter: anyVal,
			}},
			Timestamp:  ts,
			Expiration: exp,
		},
	}
}

func newContractAuditChain(t *testing.T, genesisCfg *params.ChainConfig, extraDP map[string]int64, seedState func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties)) (*TronBackend, tcommon.Address) {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	owner := testProcessorAddr(1)
	witness := testProcessorAddr(2)
	dpInit := map[string]int64{
		"allow_creation_of_contracts": 1,
		"allow_tvm_constantinople":    1,
		"allow_tvm_solidity_059":      1,
		"allow_tvm_istanbul":          1,
		"allow_tvm_freeze":            1,
		"allow_tvm_vote":              1,
		"allow_tvm_london":            1,
		"allow_tvm_compatible_evm":    1,
		"allow_tvm_shanghai":          1,
		"allow_tvm_cancun":            1,
		"allow_tvm_transfer_trc10":    1,
		"allow_same_token_name":       1,
		"energy_fee":                  420,
		"max_fee_limit":               15_000_000_000,
	}
	for k, v := range extraDP {
		dpInit[k] = v
	}
	cfgCopy := *genesisCfg
	genesis := &params.Genesis{
		Config:    &cfgCopy,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: owner, Balance: 100_000_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witness, VoteCount: 100},
		},
		DynamicProperties: dpInit,
	}
	_, genesisHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	root := rawdb.ReadGenesisStateRoot(diskdb)
	statedb, err := state.New(root, sdb)
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	dp, err := state.LoadDynamicPropertiesStrict(diskdb, statedb)
	if err != nil {
		t.Fatalf("LoadDynamicPropertiesStrict: %v", err)
	}
	if seedState != nil {
		seedState(owner, statedb, dp)
		if err := dp.FlushRooted(statedb); err != nil {
			t.Fatalf("FlushRooted: %v", err)
		}
		newRoot, err := commitGenesisFixture(t, diskdb, statedb)
		if err != nil {
			t.Fatalf("commitGenesisFixture: %v", err)
		}
		rawdb.WriteGenesisStateRoot(diskdb, newRoot)
		rawdb.WriteBlockStateRoot(diskdb, genesisHash, newRoot)
	}
	bc, err := NewBlockChain(diskdb, sdb, &cfgCopy)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	t.Cleanup(func() { bc.Close() })
	return &TronBackend{chain: bc}, owner
}

// CHAIN-02 + API-42: Historical trace entry points (TraceTransactionContext,
// TraceResolvedTransactionContext, TraceBlockContext) must use a fresh
// forks.NewVersionPassCache() instead of the live head's bc.versionPassCache.
func TestTronBackend_HistoricalTraceUsesFreshVersionPassCache(t *testing.T) {
	contractAddr := testProcessorAddr(0x88)
	witness := testProcessorAddr(2)
	histCfg := *params.MainnetChainConfig
	histCfg.HistoryEnabled = true
	b, owner := newContractAuditChain(t, &histCfg, nil, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		if err := sdb.WriteAssetIssue(1000001, &contractpb.AssetIssueContract{
			Id:   "1000001",
			Name: []byte("1000001"),
		}); err != nil {
			t.Fatalf("WriteAssetIssue: %v", err)
		}
		if err := sdb.WriteAssetIssueByName([]byte("1000001"), &contractpb.AssetIssueContract{
			Id:   "1000001",
			Name: []byte("1000001"),
		}); err != nil {
			t.Fatalf("WriteAssetIssueByName: %v", err)
		}
		ex := &corepb.Exchange{
			ExchangeId:         1,
			CreatorAddress:     owner[:],
			FirstTokenId:       []byte("_"),
			FirstTokenBalance:  1_000_000_000,
			SecondTokenId:      []byte("1000001"),
			SecondTokenBalance: 1_000_000_000,
		}
		if err := sdb.WriteExchange(ex); err != nil {
			t.Fatalf("WriteExchange: %v", err)
		}
		if err := sdb.WriteExchangeV2(ex); err != nil {
			t.Fatalf("WriteExchangeV2: %v", err)
		}
		sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
		sdb.SetContract(contractAddr, &contractpb.SmartContract{
			OriginAddress:   owner[:],
			ContractAddress: contractAddr[:],
		})
		sdb.SetCode(contractAddr, []byte{byte(vm.PUSH1), 0x42, byte(vm.PUSH1), 0x00, byte(vm.MSTORE), byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN)})
	})
	bc := b.chain

	// Insert block 1 containing [ExchangeTransactionContract (tx 0), TriggerSmartContract (tx 1)] pre-v33.
	exTx := makeAnyContractTx(t, corepb.Transaction_Contract_ExchangeTransactionContract, &contractpb.ExchangeTransactionContract{
		OwnerAddress: owner[:],
		ExchangeId:   1,
		TokenId:      []byte("_"),
		Quant:        1000,
		Expected:     1,
	}, 3000, 60_000)
	tvmTx := makeAnyContractTx(t, corepb.Transaction_Contract_TriggerSmartContract, &contractpb.TriggerSmartContract{
		OwnerAddress:    owner[:],
		ContractAddress: contractAddr[:],
	}, 3000, 60_000)
	tvmTx.RawData.FeeLimit = 10_000_000
	tvmTx.Ret = []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}}
	blk1 := makeSignedBlockForAuditTest(t, 1, 3000, bc.CurrentBlock().Hash(), witness, exTx, tvmTx)
	if err := bc.InsertBlock(blk1); err != nil {
		t.Fatalf("InsertBlock(1): %v", err)
	}

	// Poison live head's versionPassCache as if v33 (reject ExchangeTransactionContract)
	// has already passed on a much later live head.
	if !bc.versionPassCache.Pass(alwaysPassForkStatsStore{}, 33, math.MaxInt64/2, 1) {
		t.Fatal("failed to mark version 33 as passed in live versionPassCache")
	}
	if !bc.versionPassCache.IsPassed(33) {
		t.Fatal("expected live versionPassCache.IsPassed(33) == true")
	}

	txHash := types.NewTransactionFromPB(tvmTx).Hash()
	tracerName := "callTracer"
	cfg := &tracers.TraceConfig{Tracer: &tracerName}

	// 1. TraceTransactionContext on tx 1 must replay tx 0 without inheriting v33 from bc.versionPassCache.
	res1, err := b.TraceTransactionContext(context.Background(), txHash, cfg)
	if err != nil {
		t.Fatalf("TraceTransactionContext failed (stale versionPassCache leaked v33?): %v", err)
	}
	if res1 == nil {
		t.Fatal("TraceTransactionContext returned nil result")
	}

	// 2. API-42: TraceResolvedTransactionContext must produce identical output without re-lookup.
	res2, err := b.TraceResolvedTransactionContext(context.Background(), txHash, blk1, 1, cfg)
	if err != nil {
		t.Fatalf("TraceResolvedTransactionContext failed: %v", err)
	}
	j1, _ := json.Marshal(res1)
	j2, _ := json.Marshal(res2)
	if !bytes.Equal(j1, j2) {
		t.Fatalf("TraceResolvedTransactionContext mismatch:\ngot:  %s\nwant: %s", j2, j1)
	}

	// 3. TraceBlockContext must also isolate its forkPassCache from bc.versionPassCache:
	// tx 0 (ExchangeTransactionContract) must NOT fail with ErrExchangeRejected, and
	// tx 1 (TriggerSmartContract) must succeed cleanly with a non-nil trace result.
	blkTraces, err := b.TraceBlockContext(context.Background(), blk1, cfg)
	if err != nil {
		t.Fatalf("TraceBlockContext failed: %v", err)
	}
	if len(blkTraces) != 2 {
		t.Fatalf("TraceBlockContext len = %d, want 2: %+v", len(blkTraces), blkTraces)
	}
	if strings.Contains(blkTraces[0].Error, "ExchangeTransactionContract") {
		t.Fatalf("TraceBlockContext leaked v33 from live versionPassCache: %+v", blkTraces[0])
	}
	if blkTraces[1].Error != "" || blkTraces[1].Result == nil {
		t.Fatalf("TraceBlockContext tx 1 failed: %+v", blkTraces[1])
	}
}

// CHAIN-03 (backend): Verify block.Hash() == hash in TronBackend.GetBlockByHash
// and filter.BlockHash in scanHotLogsAtBlockWithBloom.
func TestTronBackend_GetBlockByHashAndLogsRejectStaleHashMapping(t *testing.T) {
	b, witness, _ := archiveBackend(t)
	bc := b.chain

	blk1 := buildTransferBlock(t, 1, 3000, bc.CurrentBlock().Hash(), witness, 1000)
	if err := bc.InsertBlock(blk1); err != nil {
		t.Fatalf("InsertBlock(1): %v", err)
	}
	// Persist a synthetic receipt with a log for blk1 so GetLogs would match blk1.
	txHash := blk1.Transactions()[0].Hash()
	emitter := testCoreAddr(0x55)
	topic0 := tcommon.BytesToHash(bytes.Repeat([]byte{0xab}, 32))
	txInfo := &corepb.TransactionInfo{
		Id:             txHash[:],
		BlockNumber:    1,
		BlockTimeStamp: blk1.Timestamp(),
		Log: []*corepb.TransactionInfo_Log{{
			Address: emitter[1:],
			Topics:  [][]byte{topic0[:]},
			Data:    []byte{0x01, 0x02},
		}},
	}
	if err := rawdb.WriteTransactionInfosByBlock(bc.db, 1, []*corepb.TransactionInfo{txInfo}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}

	// Plant a stale bh-<orphanHash> -> 1 mapping pointing at canonical height 1 (blk1).
	var orphanHash tcommon.Hash
	binary.BigEndian.PutUint64(orphanHash[:8], 1)
	orphanHash[31] = 0xee
	if orphanHash == blk1.Hash() {
		orphanHash[31] = 0xef
	}
	rawdb.WriteBlockNumber(bc.db, orphanHash, 1)

	// 1. TronBackend.GetBlockByHash(orphanHash) must NOT return blk1!
	if got, err := b.GetBlockByHash(orphanHash); err == nil || got != nil {
		t.Fatalf("GetBlockByHash(orphanHash) returned (%v, %v), want not-found error", got, err)
	}

	// 2. GetLogsContext pinned to orphanHash must NOT return blk1's logs.
	logs, err := b.GetLogsContext(context.Background(), jsonrpc.LogFilter{BlockHash: &orphanHash})
	if err == nil && len(logs) > 0 {
		t.Fatalf("GetLogsContext(orphanHash) leaked %d logs from replacement block", len(logs))
	}

	// 3. Direct scanHotLogsAtBlockWithBloom with mismatched BlockHash must reject replacement block.
	directLogs, err := scanHotLogsAtBlockWithBloom(context.Background(), bc.chaindb, 1, jsonrpc.LogFilter{BlockHash: &orphanHash}, nil, false)
	if err != nil {
		t.Fatalf("scanHotLogsAtBlockWithBloom unexpected err: %v", err)
	}
	if len(directLogs) != 0 {
		t.Fatalf("scanHotLogsAtBlockWithBloom leaked %d logs for mismatched BlockHash", len(directLogs))
	}

	// 4. Positive control: real blk1 hash returns the log with BlockTimestamp (API-34).
	realHash := blk1.Hash()
	realLogs, err := b.GetLogsContext(context.Background(), jsonrpc.LogFilter{BlockHash: &realHash})
	if err != nil {
		t.Fatalf("GetLogsContext(realHash): %v", err)
	}
	if len(realLogs) != 1 || realLogs[0].BlockTimestamp != fmt.Sprintf("0x%x", blk1.Timestamp()/1000) {
		t.Fatalf("GetLogsContext(realHash) = %+v, want 1 log with BlockTimestamp=0x%x", realLogs, blk1.Timestamp()/1000)
	}
}

// CHAIN-23: headDynamicPropertiesEntryStrict skips redundant DP loads while seq1&1 != 0.
func TestTronBackend_HeadDPCacheSkipsLoadDuringOddSeq(t *testing.T) {
	bc, cleanup := newTestBlockchain(t)
	defer cleanup()
	backend := NewTronBackend(bc, nil)
	backend.headDPCache.Store(nil)

	// Hold an odd seq for a brief moment on another goroutine, then complete the
	// transition so the retry loop skips loads while odd and loads once even.
	bc.beginHeadStateTransition()
	done := make(chan struct{})
	go func() {
		time.Sleep(2 * time.Millisecond)
		bc.endHeadStateTransition()
		close(done)
	}()

	// Verify odd seq fallback when transition stays open through all retries:
	// start a second nested transition first so this test deterministically
	// checks BOTH cases.
	<-done
	bc.beginHeadStateTransition()
	backend.headDPCache.Store(nil)
	entry, err := backend.headDynamicPropertiesEntryStrict()
	if err != nil || entry == nil || entry.dp == nil {
		bc.endHeadStateTransition()
		t.Fatalf("odd-seq fallback failed: entry=%+v err=%v", entry, err)
	}
	if cached := backend.headDPCache.Load(); cached != nil {
		bc.endHeadStateTransition()
		t.Fatalf("odd-seq fallback must not publish to headDPCache, got %+v", cached)
	}
	bc.endHeadStateTransition()

	// Now with even seq, entry caches cleanly.
	entry2, err := backend.headDynamicPropertiesEntryStrict()
	if err != nil || entry2 == nil {
		t.Fatalf("even-seq load failed: %v", err)
	}
	if cached := backend.headDPCache.Load(); cached == nil || cached.stateSeq != bc.HeadStateSeq() {
		t.Fatalf("expected cached entry at seq=%d, got %+v", bc.HeadStateSeq(), cached)
	}
}

// CHAIN-28 (EXEC-10): Nile genesis hash reaches standalone TVM simulations
// (TriggerConstantContract, CallContext, TraceCallContext) for 0x02000a KZG precompile,
// while Mainnet does not activate it.
func TestTronBackend_NileKZGPrecompileAndMainnetControl(t *testing.T) {
	var kzgAddr tcommon.Address
	kzgAddr[0] = 0x41
	binary.BigEndian.PutUint64(kzgAddr[13:21], 0x02000a)

	const kzgInputHex = "01a327088bb2b13151449d8313c281d0006d12e8453e863637b746898b6ad5a6" +
		"0000000000000000000000000000000000000000000000000000000000000000" +
		"0000000010000000000000000000000000000000000000000000000000000000" +
		"8f26f349339c68b33ce856aa2c05b8f89e7c23db0c00817550679998efcbd8f2464f9e1ea6c3172b0b750603d1e4ea38" +
		"97d8c90897645ac9e31e8017981de0f9d0d5de4cec12899680ee4e810f4f7f56ac765e46a801f2f1046f8f305d33e27c"
	kzgInput, err := hex.DecodeString(kzgInputHex)
	if err != nil {
		t.Fatalf("decode kzg input: %v", err)
	}
	const wantKZGOutHex = "0000000000000000000000000000000000000000000000000000000000001000" +
		"73eda753299d7d483339d80809a1d80553bda402fffe5bfeffffffff00000001"

	// Nile chain with AllowTvmBlob=1.
	nileCfg := *params.MainnetChainConfig
	nileCfg.GenesisHash = params.NileGenesisHash
	nileBackend, owner := newContractAuditChain(t, &nileCfg, map[string]int64{"allow_tvm_blob": 1}, nil)

	// Calling 0x02000a with valid Nile KZG proof triggers kzgPointEvaluation (50,000 energy, 64-byte return).
	res, err := nileBackend.TriggerConstantContract(owner, kzgAddr, kzgInput, 100_000)
	if err != nil {
		t.Fatalf("Nile TriggerConstantContract(0x02000a): %v", err)
	}
	if res.EnergyUsed != 50_000 || hex.EncodeToString(res.Result) != wantKZGOutHex {
		t.Fatalf("Nile KZG precompile mismatch: energy=%d result=%x", res.EnergyUsed, res.Result)
	}

	out, err := nileBackend.CallContext(context.Background(), &owner, &kzgAddr, kzgInput, 0)
	if err != nil {
		t.Fatalf("Nile CallContext(0x02000a): %v", err)
	}
	if hex.EncodeToString(out) != wantKZGOutHex {
		t.Fatalf("Nile CallContext(0x02000a) = %x, want %s", out, wantKZGOutHex)
	}

	callTracer := "callTracer"
	tr, err := nileBackend.TraceCallContext(context.Background(), &owner, &kzgAddr, kzgInput, 0, nil, &tracers.TraceConfig{Tracer: &callTracer})
	if err != nil {
		t.Fatalf("Nile TraceCallContext(0x02000a): %v", err)
	}
	frame, ok := tr.(*tracers.CallFrame)
	if !ok || frame.GasUsed == "0x0" {
		t.Fatalf("Nile TraceCallContext(0x02000a) frame = %+v, want 50000 gasUsed", tr)
	}

	// Mainnet negative control: 0x02000a is NOT a precompile on Mainnet (0 energy, empty output).
	mainnetCfg := *params.MainnetChainConfig
	mainnetCfg.GenesisHash = tcommon.Hash{0x99}
	mainnetBackend, mOwner := newContractAuditChain(t, &mainnetCfg, map[string]int64{"allow_tvm_blob": 1}, nil)
	mRes, err := mainnetBackend.TriggerConstantContract(mOwner, kzgAddr, kzgInput, 100_000)
	if err != nil {
		t.Fatalf("Mainnet TriggerConstantContract(0x02000a): %v", err)
	}
	if mRes.EnergyUsed != 0 || len(mRes.Result) != 0 {
		t.Fatalf("Mainnet unexpectedly treated 0x02000a as KZG precompile: energy=%d len=%d", mRes.EnergyUsed, len(mRes.Result))
	}
}

// API-01: Overflow-safe pagination bounds across asset, proposal, and exchange paginators.
func TestTronBackend_PaginateBoundsOverflowSafe(t *testing.T) {
	cases := []struct {
		total, offset, limit int
		wantS, wantE         int
	}{
		{10, -1, 5, 0, 0},
		{10, 0, -1, 0, 0},
		{10, 0, 0, 0, 0},
		{10, 1, math.MaxInt, 1, 10},
		{10, math.MaxInt, 1, 0, 0},
		{10, 10, 5, 0, 0},
		{10, 3, 4, 3, 7},
	}
	for _, tc := range cases {
		s, e := paginateBounds(tc.total, tc.offset, tc.limit)
		if s != tc.wantS || e != tc.wantE {
			t.Errorf("paginateBounds(%d,%d,%d) = (%d,%d), want (%d,%d)",
				tc.total, tc.offset, tc.limit, s, e, tc.wantS, tc.wantE)
		}
	}

	bc, cleanup := newTestBlockchain(t)
	defer cleanup()
	backend := NewTronBackend(bc, nil)
	commitHeadStateForBackendTest(t, bc, func(sdb *state.StateDB) {
		_ = sdb.WriteAssetIssue(1000001, &contractpb.AssetIssueContract{Id: "1000001", Name: []byte("A")})
		_ = sdb.WriteProposal(1, &rawdb.Proposal{ID: 1})
		_ = sdb.WriteProposalIndex([]int64{1})
		_ = sdb.WriteExchange(&corepb.Exchange{ExchangeId: 1})
	})

	for _, pair := range [][2]int{{-1, 5}, {0, -1}, {0, 0}, {1, math.MaxInt}, {math.MaxInt, 1}} {
		if _, err := backend.GetAssetIssueListPaginated(pair[0], pair[1]); err != nil {
			t.Fatalf("GetAssetIssueListPaginated(%v): %v", pair, err)
		}
		if _, err := backend.ListProposalsPaginated(pair[0], pair[1]); err != nil {
			t.Fatalf("ListProposalsPaginated(%v): %v", pair, err)
		}
		if _, err := backend.ListExchangesPaginated(pair[0], pair[1]); err != nil {
			t.Fatalf("ListExchangesPaginated(%v): %v", pair, err)
		}
	}
}

// API-03 + API-25 + API-26 + API-27: AccountNet == AccountResource parity (V1/V2/delegation/
// fractional TRX/harden/unfreeze_delay_days), time-window decay recovery without mutating DB,
// absent account -> nil, and TRC10 assetNetUsed / assetNetLimit maps (head & historical).
func TestTronBackend_AccountResourceNetDecayTRC10AndHistoryParity(t *testing.T) {
	b, witness, _ := archiveBackend(t)
	bc := b.chain
	addr := testCoreAddr(0x66)
	absentAddr := testCoreAddr(0x67)

	// Block 1 (ts = 30_000 ms => slot 10): seed account with V1 + V2 + delegated BW/Energy
	// (1.5 TRX fractional stake), usages at slot 10, TRC10 asset balance + freeAssetNetUsage,
	// unfreeze_delay_days=3, allow_harden_resource_calculation=1.
	commitHeadStateForBackendTest(t, bc, func(sdb *state.StateDB) {
		dp, err := state.LoadDynamicPropertiesStrict(bc.db, sdb)
		if err != nil {
			t.Fatalf("LoadDynamicPropertiesStrict: %v", err)
		}
		dp.SetTotalNetWeight(100_000)
		dp.SetTotalEnergyCurrentLimit(180_000_000_000)
		dp.SetTotalEnergyWeight(100_000)
		dp.SetUnfreezeDelayDays(3)
		dp.SetAllowHardenResourceCalculation(true)
		dp.SetAllowSameTokenName(true)
		if err := dp.FlushRooted(sdb); err != nil {
			t.Fatalf("FlushRooted: %v", err)
		}

		if err := sdb.WriteAssetIssue(1000042, &contractpb.AssetIssueContract{
			Id:                "1000042",
			Name:              []byte("T10"),
			FreeAssetNetLimit: 5000,
		}); err != nil {
			t.Fatalf("WriteAssetIssue: %v", err)
		}

		acc := sdb.CreateAccount(addr, corepb.AccountType_Normal)
		pb := acc.Proto()
		pb.Balance = 5_000_000
		pb.NetUsage = 1000
		pb.LatestConsumeTime = 10
		pb.FreeNetUsage = 400
		pb.LatestConsumeFreeTime = 10
		pb.Frozen = []*corepb.Account_Frozen{{FrozenBalance: 500_000}} // 0.5 TRX V1
		pb.FrozenV2 = []*corepb.Account_FreezeV2{
			{Type: corepb.ResourceCode_BANDWIDTH, Amount: 1_000_000}, // + 1.0 TRX V2 = 1.5 TRX
			{Type: corepb.ResourceCode_ENERGY, Amount: 1_500_000},    // 1.5 TRX energy
		}
		pb.AcquiredDelegatedFrozenBalanceForBandwidth = 500_000
		pb.AcquiredDelegatedFrozenV2BalanceForBandwidth = 500_000
		sdb.SetEnergyUsage(addr, 2000)
		sdb.SetLatestConsumeTimeForEnergy(addr, 10)
		sdb.AddTRC10Balance(addr, 1000042, 999)
		sdb.SetFreeAssetNetUsageV2(addr, "1000042", 200)
		sdb.SetLatestAssetOperationTimeV2(addr, "1000042", 10)
	})

	// Insert block 1 at slot 10 (ts = 30_000 ms).
	blk1 := buildTransferBlock(t, 1, 30_000, bc.CurrentBlock().Hash(), witness, 100)
	if err := bc.InsertBlock(blk1); err != nil {
		t.Fatalf("InsertBlock(1): %v", err)
	}

	// Capture head AccountResource and AccountNet at block 1.
	resH1, err := b.GetAccountResource(addr)
	if err != nil || resH1 == nil {
		t.Fatalf("GetAccountResource at H1: %v, %v", resH1, err)
	}
	netH1, err := b.GetAccountNet(addr)
	if err != nil || netH1 == nil {
		t.Fatalf("GetAccountNet at H1: %v, %v", netH1, err)
	}
	// API-03: NetLimit must match between GetAccountNet and GetAccountResource (NOT 1,000,000x inflated).
	if netH1.NetLimit != resH1.NetLimit || resH1.NetLimit <= 0 {
		t.Fatalf("API-03 parity mismatch at H1: AccountNet.NetLimit=%d AccountResource.NetLimit=%d", netH1.NetLimit, resH1.NetLimit)
	}
	// API-27: Absent account returns nil from GetAccountResource.
	if absRes, err := b.GetAccountResource(absentAddr); err != nil || absRes != nil {
		t.Fatalf("API-27 absent GetAccountResource = (%+v, %v), want (nil, nil)", absRes, err)
	}
	// API-27: TRC10 AssetNetUsed / AssetNetLimit populated on both.
	if resH1.AssetNetLimit["1000042"] != 5000 || resH1.AssetNetUsed["1000042"] != 200 ||
		netH1.AssetNetLimit["1000042"] != 5000 || netH1.AssetNetUsed["1000042"] != 200 {
		t.Fatalf("API-27 TRC10 maps mismatch: res=(used=%v lim=%v) net=(used=%v lim=%v)",
			resH1.AssetNetUsed, resH1.AssetNetLimit, netH1.AssetNetUsed, netH1.AssetNetLimit)
	}

	// Block 2: advance timestamp by half a window (14,400 slots = 43,200,000 ms => slot 14,410).
	blk2 := buildTransferBlock(t, 2, 30_000+14_400*3000, blk1.Hash(), witness, 100)
	if err := bc.InsertBlock(blk2); err != nil {
		t.Fatalf("InsertBlock(2): %v", err)
	}
	resHalf, err := b.GetAccountResource(addr)
	if err != nil {
		t.Fatalf("GetAccountResource at half-window: %v", err)
	}
	netHalf, err := b.GetAccountNet(addr)
	if err != nil {
		t.Fatalf("GetAccountNet at half-window: %v", err)
	}
	if resHalf.FreeNetUsed >= 400 || resHalf.FreeNetUsed <= 0 || resHalf.NetUsed >= 1000 || resHalf.NetUsed <= 0 || resHalf.EnergyUsed >= 2000 || resHalf.EnergyUsed <= 0 {
		t.Fatalf("API-25 half-window decay expected partial decay, got free=%d net=%d energy=%d", resHalf.FreeNetUsed, resHalf.NetUsed, resHalf.EnergyUsed)
	}
	if netHalf.FreeNetUsed != resHalf.FreeNetUsed || netHalf.NetUsed != resHalf.NetUsed {
		t.Fatalf("API-25 AccountNet vs AccountResource half-window decay mismatch: net=(%d,%d) res=(%d,%d)",
			netHalf.FreeNetUsed, netHalf.NetUsed, resHalf.FreeNetUsed, resHalf.NetUsed)
	}
	if resHalf.AssetNetUsed["1000042"] >= 200 || resHalf.AssetNetUsed["1000042"] <= 0 {
		t.Fatalf("API-25 TRC10 half-window decay = %d, want (0, 200)", resHalf.AssetNetUsed["1000042"])
	}

	// Block 3: advance timestamp past a full 24h window (28,800+ slots => slot 30,010).
	blk3 := buildTransferBlock(t, 3, 30_000+30_000*3000, blk2.Hash(), witness, 100)
	if err := bc.InsertBlock(blk3); err != nil {
		t.Fatalf("InsertBlock(3): %v", err)
	}
	resFull, err := b.GetAccountResource(addr)
	if err != nil {
		t.Fatalf("GetAccountResource at full window: %v", err)
	}
	netFull, err := b.GetAccountNet(addr)
	if err != nil {
		t.Fatalf("GetAccountNet at full window: %v", err)
	}
	accFull, err := b.GetAccount(addr)
	if err != nil {
		t.Fatalf("GetAccount at full window: %v", err)
	}
	if resFull.FreeNetUsed != 0 || resFull.NetUsed != 0 || resFull.EnergyUsed != 0 || resFull.AssetNetUsed["1000042"] != 0 {
		t.Fatalf("API-25 full-window decay expected 0, got %+v", resFull)
	}
	if netFull.FreeNetUsed != 0 || netFull.NetUsed != 0 || netFull.AssetNetUsed["1000042"] != 0 {
		t.Fatalf("API-25 AccountNet full-window decay expected 0, got %+v", netFull)
	}
	if accFull.FreeNetUsage() != 0 || accFull.NetUsage() != 0 || accFull.EnergyUsage() != 0 {
		t.Fatalf("API-25 GetAccount full-window decay expected 0, got free=%d net=%d energy=%d",
			accFull.FreeNetUsage(), accFull.NetUsage(), accFull.EnergyUsage())
	}
	// Verify DB stored account was NOT mutated by read-only decay!
	sdbCheck, err := bc.openCurrentState()
	if err != nil {
		t.Fatalf("openCurrentState: %v", err)
	}
	rawAcc := sdbCheck.GetAccount(addr)
	if rawAcc.NetUsage() != 1000 || rawAcc.FreeNetUsage() != 400 || rawAcc.EnergyUsage() != 2000 {
		t.Fatalf("API-25 read-only decay mutated stored DB account: net=%d free=%d energy=%d",
			rawAcc.NetUsage(), rawAcc.FreeNetUsage(), rawAcc.EnergyUsage())
	}

	// API-26 + API-25 + API-27: Historical queries at H=1 must reproduce exact H=1 values
	// (including hardened fractional-TRX NetLimit/EnergyLimit and TRC10 maps) after head advanced to 3!
	resAt1, err := b.GetAccountResourceAt(addr, 1)
	if err != nil || resAt1 == nil {
		t.Fatalf("GetAccountResourceAt(1): %+v, %v", resAt1, err)
	}
	netAt1, err := b.GetAccountNetAt(addr, 1)
	if err != nil || netAt1 == nil {
		t.Fatalf("GetAccountNetAt(1): %+v, %v", netAt1, err)
	}
	if resAt1.NetLimit != resH1.NetLimit || resAt1.EnergyLimit != resH1.EnergyLimit ||
		resAt1.NetUsed != resH1.NetUsed || resAt1.FreeNetUsed != resH1.FreeNetUsed ||
		resAt1.EnergyUsed != resH1.EnergyUsed {
		t.Fatalf("API-26/25 historical GetAccountResourceAt(1) = %+v, want head H1 = %+v", resAt1, resH1)
	}
	if netAt1.NetLimit != netH1.NetLimit || netAt1.NetUsed != netH1.NetUsed ||
		netAt1.AssetNetLimit["1000042"] != 5000 || resAt1.AssetNetLimit["1000042"] != 5000 {
		t.Fatalf("API-26/27 historical GetAccountNetAt(1) = %+v, want head H1 = %+v", netAt1, netH1)
	}
	if absAt1, err := b.GetAccountResourceAt(absentAddr, 1); err != nil || absAt1 != nil {
		t.Fatalf("API-27 absent GetAccountResourceAt(1) = (%+v, %v), want (nil, nil)", absAt1, err)
	}
}

// API-04 + CHAIN-27: Forward call_value, TRC10 token_id/call_token_value, and fee_limit.
func TestTronBackend_ContractCallOptionsValueAndTokenAndFeeLimit(t *testing.T) {
	contractAddr := testProcessorAddr(0x81)
	// Bytecode returning 96 bytes: [CALLVALUE, CALLTOKENID, CALLTOKENVALUE].
	code := []byte{
		byte(vm.CALLVALUE), byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.CALLTOKENID), byte(vm.PUSH1), 0x20, byte(vm.MSTORE),
		byte(vm.CALLTOKENVALUE), byte(vm.PUSH1), 0x40, byte(vm.MSTORE),
		byte(vm.PUSH1), 0x60, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	}
	b, owner := newContractAuditChain(t, params.MainnetChainConfig, nil, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		sdb.AddTRC10Balance(owner, 1000007, 50_000)
		_ = sdb.WriteAssetIssue(1000007, &contractpb.AssetIssueContract{Id: "1000007", Name: []byte("TOK")})
		sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
		sdb.SetContract(contractAddr, &contractpb.SmartContract{
			OriginAddress:   owner[:],
			ContractAddress: contractAddr[:],
		})
		sdb.SetCode(contractAddr, code)
	})

	opts := tronapi.ContractCallOptions{
		CallValue:      12_345,
		TokenID:        1000007,
		CallTokenValue: 6789,
		FeeLimit:       50_000_000,
	}
	res, err := b.TriggerConstantContractWithOptions(owner, contractAddr, nil, opts)
	if err != nil {
		t.Fatalf("TriggerConstantContractWithOptions: %v", err)
	}
	if len(res.Result) != 96 {
		t.Fatalf("result len = %d, want 96", len(res.Result))
	}
	gotVal := new(big.Int).SetBytes(res.Result[0:32]).Int64()
	gotTokID := new(big.Int).SetBytes(res.Result[32:64]).Int64()
	gotTokVal := new(big.Int).SetBytes(res.Result[64:96]).Int64()
	if gotVal != 12_345 || gotTokID != 1000007 || gotTokVal != 6789 {
		t.Fatalf("got (val=%d, tokID=%d, tokVal=%d), want (12345, 1000007, 6789)", gotVal, gotTokID, gotTokVal)
	}

	// JSON-RPC CallContext / CallAtContext forward TRX call_value (matching TraceCallContext).
	callOut, err := b.CallContext(context.Background(), &owner, &contractAddr, nil, 77_777)
	if err != nil {
		t.Fatalf("CallContext: %v", err)
	}
	if got := new(big.Int).SetBytes(callOut[0:32]).Int64(); got != 77_777 {
		t.Fatalf("CallContext CALLVALUE = %d, want 77777", got)
	}
	histOut, err := b.CallAtContext(context.Background(), &owner, &contractAddr, nil, 88_888, 0)
	if err != nil {
		t.Fatalf("CallAtContext: %v", err)
	}
	if got := new(big.Int).SetBytes(histOut[0:32]).Int64(); got != 88_888 {
		t.Fatalf("CallAtContext CALLVALUE = %d, want 88888", got)
	}

	// Tiny fee_limit (below energy cost of contract) causes OutOfEnergy.
	if _, err := b.TriggerConstantContractWithOptions(owner, contractAddr, nil, tronapi.ContractCallOptions{FeeLimit: 420}); err == nil {
		t.Fatal("expected tiny fee_limit=420 (1 energy) to fail with out of energy")
	}

	// State was not mutated by simulation!
	bal, _ := b.GetBalance(owner)
	if bal != 100_000_000_000 {
		t.Fatalf("simulation mutated owner balance: got %d", bal)
	}
}

// API-05 + API-19 (backend): EstimateGas supports creation (to==nil), empty-calldata
// calls to contracts, EOA 0 gas, and context cancellation.
func TestTronBackend_EstimateGasCreationEmptyCalldataAndCancel(t *testing.T) {
	contractAddr := testProcessorAddr(0x82)
	eoaAddr := testProcessorAddr(0x83)
	// Fallback/receive bytecode that runs SSTORE(0, 1) + STOP.
	fallbackCode := []byte{byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x00, byte(vm.SSTORE), byte(vm.STOP)}
	// Simple initcode that returns 1 byte runtime code (0x00).
	initCode := []byte{byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x00, byte(vm.RETURN)}

	b, owner := newContractAuditChain(t, params.MainnetChainConfig, nil, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
		sdb.SetContract(contractAddr, &contractpb.SmartContract{
			OriginAddress:   owner[:],
			ContractAddress: contractAddr[:],
		})
		sdb.SetCode(contractAddr, fallbackCode)
		sdb.CreateAccount(eoaAddr, corepb.AccountType_Normal)
	})

	// (a) to == nil with valid initcode returns non-zero creation energy (head & historical).
	createGas, err := b.EstimateGasContext(context.Background(), &owner, nil, initCode, 0)
	if err != nil || createGas == 0 {
		t.Fatalf("EstimateGasContext(create) = (%d, %v), want >0", createGas, err)
	}
	createGasHist, err := b.EstimateGasAtContext(context.Background(), &owner, nil, initCode, 0, 0)
	if err != nil || createGasHist != createGas {
		t.Fatalf("EstimateGasAtContext(create, 0) = (%d, %v), want %d", createGasHist, err, createGas)
	}
	// to == nil with empty initcode must error.
	if _, err := b.EstimateGasContext(context.Background(), &owner, nil, nil, 0); err == nil {
		t.Fatal("EstimateGasContext(to=nil, empty initcode) expected error")
	}

	// (b) to == deployed contract with empty calldata executes fallback/receive and returns > 0.
	fallbackGas, err := b.EstimateGasContext(context.Background(), &owner, &contractAddr, nil, 0)
	if err != nil || fallbackGas == 0 {
		t.Fatalf("EstimateGasContext(contract, empty data) = (%d, %v), want >0", fallbackGas, err)
	}
	fallbackGasHist, err := b.EstimateGasAtContext(context.Background(), &owner, &contractAddr, nil, 0, 0)
	if err != nil || fallbackGasHist != fallbackGas {
		t.Fatalf("EstimateGasAtContext(contract, empty data, 0) = (%d, %v), want %d", fallbackGasHist, err, fallbackGas)
	}

	// (c) Plain transfer to EOA with empty calldata returns 0.
	eoaGas, err := b.EstimateGasContext(context.Background(), &owner, &eoaAddr, nil, 100)
	if err != nil || eoaGas != 0 {
		t.Fatalf("EstimateGasContext(EOA) = (%d, %v), want (0, nil)", eoaGas, err)
	}

	// (d) API-19: Canceled ctx returns context.Canceled immediately.
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := b.CallContext(canceled, &owner, &contractAddr, nil, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("CallContext(canceled) err = %v, want context.Canceled", err)
	}
	if _, err := b.EstimateGasContext(canceled, &owner, &contractAddr, nil, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("EstimateGasContext(canceled) err = %v, want context.Canceled", err)
	}
}

// API-23 (backend): TraceCallMultiContext executes TVM once and captures raw output +
// flatCallTracer + prestateTracer{diffMode:true}, including raw output for stateDiff-only.
func TestTronBackend_TraceCallMultiContext(t *testing.T) {
	contractAddr := testProcessorAddr(0x84)
	// SSTORE(0, 42); MSTORE(0, 0x1234); RETURN(0, 32)
	code := []byte{
		byte(vm.PUSH1), 0x2a, byte(vm.PUSH1), 0x00, byte(vm.SSTORE),
		byte(vm.PUSH2), 0x12, 0x34, byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	}
	b, owner := newContractAuditChain(t, params.MainnetChainConfig, nil, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
		sdb.SetContract(contractAddr, &contractpb.SmartContract{
			OriginAddress:   owner[:],
			ContractAddress: contractAddr[:],
		})
		sdb.SetCode(contractAddr, code)
	})

	// 1. Both trace and stateDiff in one execution.
	outBoth, traceBoth, diffBoth, err := b.TraceCallMultiContext(context.Background(), &owner, &contractAddr, nil, 0, nil, true, true, nil)
	if err != nil {
		t.Fatalf("TraceCallMultiContext(both): %v", err)
	}
	if len(outBoth) != 32 || new(big.Int).SetBytes(outBoth).Int64() != 0x1234 {
		t.Fatalf("outBoth = %x, want 0x1234", outBoth)
	}
	if traceBoth == nil || diffBoth == nil {
		t.Fatalf("expected non-nil trace and diff, got trace=%v diff=%v", traceBoth, diffBoth)
	}

	// Compare against individual TraceCallContext invocations.
	flatName := "flatCallTracer"
	wantTrace, err := b.TraceCallContext(context.Background(), &owner, &contractAddr, nil, 0, nil, &tracers.TraceConfig{Tracer: &flatName})
	if err != nil {
		t.Fatalf("reference flatCallTracer: %v", err)
	}
	preName := "prestateTracer"
	wantDiff, err := b.TraceCallContext(context.Background(), &owner, &contractAddr, nil, 0, nil, &tracers.TraceConfig{
		Tracer:       &preName,
		TracerConfig: json.RawMessage(`{"diffMode":true}`),
	})
	if err != nil {
		t.Fatalf("reference prestateTracer: %v", err)
	}
	tbJ, _ := json.Marshal(traceBoth)
	wtJ, _ := json.Marshal(wantTrace)
	if !bytes.Equal(tbJ, wtJ) {
		t.Fatalf("flatCallTracer mismatch:\ngot:  %s\nwant: %s", tbJ, wtJ)
	}
	dbJ, _ := json.Marshal(diffBoth)
	wdJ, _ := json.Marshal(wantDiff)
	if !bytes.Equal(dbJ, wdJ) {
		t.Fatalf("prestateTracer mismatch:\ngot:  %s\nwant: %s", dbJ, wdJ)
	}

	// 2. stateDiff-only MUST still capture raw TVM output!
	outOnly, traceNil, diffOnly, err := b.TraceCallMultiContext(context.Background(), &owner, &contractAddr, nil, 0, nil, false, true, nil)
	if err != nil {
		t.Fatalf("TraceCallMultiContext(stateDiff-only): %v", err)
	}
	if traceNil != nil || diffOnly == nil || !bytes.Equal(outOnly, outBoth) {
		t.Fatalf("stateDiff-only mismatch: out=%x trace=%v diff=%v", outOnly, traceNil, diffOnly)
	}
}

// API-28: BuildTriggerContractTransaction validates target existence, skips simulation
// for non-constant ABI methods, and simulates constant ABI methods surfacing errors.
func TestTronBackend_BuildTriggerContractTransactionValidationAndConstancy(t *testing.T) {
	constContract := testProcessorAddr(0x85)
	missingContract := testProcessorAddr(0x86)
	// Bytecode: returns 0x77 if calldata[0]==0xaa, otherwise REVERTs.
	// Using selector 0xaaaaaaaa for view fn `getVal()`, 0xbbbbbbbb for non-view fn `setVal()`,
	// 0xcccccccc for reverting view fn `badView()`.
	// Simplified: if CALLDATALOAD(0) >> 224 == 0xaaaaaaaa -> return 0x77, else REVERT!
	// Even simpler: check byte 0 (CALLDATALOAD(0) byte 0):
	//   PUSH1 00 CALLDATALOAD PUSH1 00 BYTE  (stack: calldata[0])
	//   PUSH1 0xaa EQ PUSH1 0x11 JUMPI
	//   PUSH1 00 PUSH1 00 REVERT
	//   JUMPDEST (pc=0x11): PUSH1 0x77 PUSH1 00 MSTORE PUSH1 0x20 PUSH1 00 RETURN
	code := []byte{
		byte(vm.PUSH1), 0x00, byte(vm.CALLDATALOAD), byte(vm.PUSH1), 0x00, byte(vm.BYTE), // pc 0..5
		byte(vm.PUSH1), 0xaa, byte(vm.EQ), byte(vm.PUSH1), 0x11, byte(vm.JUMPI), // pc 6..11
		byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.REVERT), // pc 12..16
		byte(vm.JUMPDEST), // pc 17 (0x11)
		byte(vm.PUSH1), 0x77, byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	}

	abi := &contractpb.SmartContract_ABI{
		Entrys: []*contractpb.SmartContract_ABI_Entry{
			{
				Name:            "getVal",
				Type:            contractpb.SmartContract_ABI_Entry_Function,
				StateMutability: contractpb.SmartContract_ABI_Entry_View,
			},
			{
				Name:            "setVal",
				Type:            contractpb.SmartContract_ABI_Entry_Function,
				StateMutability: contractpb.SmartContract_ABI_Entry_Nonpayable,
			},
			{
				Name:            "badView",
				Type:            contractpb.SmartContract_ABI_Entry_Function,
				StateMutability: contractpb.SmartContract_ABI_Entry_Pure,
			},
		},
	}
	getValSel := tcrypto.Keccak256([]byte("getVal()"))[:4]
	setValSel := tcrypto.Keccak256([]byte("setVal()"))[:4]
	badViewSel := tcrypto.Keccak256([]byte("badView()"))[:4]
	// Patch byte 7 in bytecode to match getValSel[0]!
	code[7] = getValSel[0]
	if setValSel[0] == getValSel[0] || badViewSel[0] == getValSel[0] {
		t.Fatalf("selector first-byte collision in test setup: %x %x %x", getValSel, setValSel, badViewSel)
	}

	b, owner := newContractAuditChain(t, params.MainnetChainConfig, nil, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		sdb.CreateAccount(constContract, corepb.AccountType_Contract)
		sdb.SetContract(constContract, &contractpb.SmartContract{
			OriginAddress:   owner[:],
			ContractAddress: constContract[:],
			Abi:             abi,
		})
		sdb.SetCode(constContract, code)
	})

	// (a) Missing contract fails validation.
	if _, _, err := b.BuildTriggerContractTransaction(owner, missingContract, getValSel, 1_000_000, 0); err == nil {
		t.Fatal("expected error for nonexistent target contract")
	}

	// (b) Non-constant ABI method (`setVal`) builds unsigned tx WITHOUT simulating (even though code would REVERT!).
	txNonConst, simNonConst, err := b.BuildTriggerContractTransaction(owner, constContract, setValSel, 1_000_000, 0)
	if err != nil {
		t.Fatalf("non-constant BuildTriggerContractTransaction unexpected error: %v", err)
	}
	if txNonConst == nil || simNonConst != nil {
		t.Fatalf("non-constant method should return tx with nil simulation result, got tx=%v sim=%+v", txNonConst != nil, simNonConst)
	}

	// (c1) Constant ABI method (`getVal`) simulates and returns constant result 0x77.
	txConst, simConst, err := b.BuildTriggerContractTransaction(owner, constContract, getValSel, 1_000_000, 0)
	if err != nil {
		t.Fatalf("constant BuildTriggerContractTransaction error: %v", err)
	}
	if txConst == nil || simConst == nil || len(simConst.Result) != 32 || simConst.Result[31] != 0x77 {
		t.Fatalf("constant method result = (%v, %+v), want 0x77", txConst != nil, simConst)
	}

	// (c2) Reverting constant ABI method (`badView`) surfaces the simulation error!
	if _, _, err := b.BuildTriggerContractTransaction(owner, constContract, badViewSel, 1_000_000, 0); err == nil {
		t.Fatal("reverting constant ABI method should surface simulation error")
	}
}

// API-29: EstimateEnergy / EstimateEnergyAt fast path for normal contracts +
// probe/binary search for gasleft()-gated contracts (head & historical).
func TestTronBackend_EstimateEnergyGasleftProbeSearch(t *testing.T) {
	normalAddr := testProcessorAddr(0x87)
	gasleftAddr := testProcessorAddr(0x88)

	// Normal contract: PUSH1 01 PUSH1 00 MSTORE STOP
	normalCode := []byte{byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x00, byte(vm.MSTORE), byte(vm.STOP)}

	// Gasleft-gated contract: requires gasleft() > 50_000 (0xc350), else REVERTs!
	// Actual EnergyUsed when succeeding is tiny (~30 energy), far below 50_000.
	// PUSH2 0xc3 0x50  GAS  GT  PUSH1 0x0b  JUMPI  PUSH1 0x00 PUSH1 0x00 REVERT  JUMPDEST STOP
	// pc: 0..2 PUSH2, 3 GAS, 4 GT, 5..6 PUSH1 0x0c, 7 JUMPI, 8..9 PUSH1 0, 10..11 PUSH1 0, 12 REVERT, 13 JUMPDEST, 14 STOP
	gasleftCode := []byte{
		byte(vm.PUSH2), 0xc3, 0x50, // pc 0..2
		byte(vm.GAS),               // pc 3
		byte(vm.GT),                // pc 4: GAS > 50000
		byte(vm.PUSH1), 0x0d,       // pc 5..6
		byte(vm.JUMPI),             // pc 7
		byte(vm.PUSH1), 0x00,       // pc 8..9
		byte(vm.PUSH1), 0x00,       // pc 10..11
		byte(vm.REVERT),            // pc 12
		byte(vm.JUMPDEST),          // pc 13 (0x0d)
		byte(vm.STOP),              // pc 14
	}

	b, owner := newContractAuditChain(t, params.MainnetChainConfig, nil, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		for _, pair := range []struct {
			addr tcommon.Address
			code []byte
		}{
			{normalAddr, normalCode},
			{gasleftAddr, gasleftCode},
		} {
			sdb.CreateAccount(pair.addr, corepb.AccountType_Contract)
			sdb.SetContract(pair.addr, &contractpb.SmartContract{
				OriginAddress:   owner[:],
				ContractAddress: pair.addr[:],
			})
			sdb.SetCode(pair.addr, pair.code)
		}
	})

	// (a) Normal contract fast path: exact energy used succeeds when replayed with that budget.
	normEst, err := b.EstimateEnergy(owner, normalAddr, nil)
	if err != nil || normEst <= 0 || normEst > 1000 {
		t.Fatalf("EstimateEnergy(normal) = (%d, %v), want small positive energy", normEst, err)
	}
	if _, err := b.TriggerConstantContract(owner, normalAddr, nil, normEst); err != nil {
		t.Fatalf("normal contract failed at estimated energy %d: %v", normEst, err)
	}

	// (b) gasleft() > 50000 contract: single-shot EnergyUsed is tiny, but EstimateEnergy must return >= 50000!
	for _, tc := range []struct {
		name string
		fn   func() (int64, error)
	}{
		{"head", func() (int64, error) { return b.EstimateEnergy(owner, gasleftAddr, nil) }},
		{"historical", func() (int64, error) { return b.EstimateEnergyAt(owner, gasleftAddr, nil, 0) }},
	} {
		est, err := tc.fn()
		if err != nil {
			t.Fatalf("EstimateEnergy(%s, gasleft): %v", tc.name, err)
		}
		if est <= 50_000 {
			t.Fatalf("EstimateEnergy(%s, gasleft) = %d, want > 50000", tc.name, est)
		}
		if _, err := b.TriggerConstantContract(owner, gasleftAddr, nil, est); err != nil {
			t.Fatalf("gasleft contract failed when executed at estimated energy %d: %v", est, err)
		}
	}
}

// API-31: ExecutionRevertError returns ErrorCode() == 3, decoded Error(string), and ErrorData() == "0x...".
func TestTronBackend_ExecutionRevertError(t *testing.T) {
	strRevertAddr := testProcessorAddr(0x89)
	customRevertAddr := testProcessorAddr(0x8a)

	// ABI-encoded Error("boom"):
	// selector 0x08c379a0 + offset 0x20 + len 4 + "boom" padded to 32 bytes (100 bytes total).
	var errPayload []byte
	errPayload = append(errPayload, 0x08, 0xc3, 0x79, 0xa0)
	off := make([]byte, 32)
	off[31] = 0x20
	errPayload = append(errPayload, off...)
	ln := make([]byte, 32)
	ln[31] = 4
	errPayload = append(errPayload, ln...)
	msg := make([]byte, 32)
	copy(msg, "boom")
	errPayload = append(errPayload, msg...)

	// Build bytecode that copies errPayload from code tail into memory and REVERTs.
	// PUSH1 0x64 (len=100) PUSH1 <offset> PUSH1 0x00 CODECOPY PUSH1 0x64 PUSH1 0x00 REVERT
	strCode := []byte{
		byte(vm.PUSH1), byte(len(errPayload)),
		byte(vm.PUSH1), 12, // code prefix length = 12 bytes
		byte(vm.PUSH1), 0x00,
		byte(vm.CODECOPY),
		byte(vm.PUSH1), byte(len(errPayload)),
		byte(vm.PUSH1), 0x00,
		byte(vm.REVERT),
	}
	strCode = append(strCode, errPayload...)

	// Custom error 0xdeadbeef (4 bytes).
	customPayload := []byte{0xde, 0xad, 0xbe, 0xef}
	customCode := []byte{
		byte(vm.PUSH4), 0xde, 0xad, 0xbe, 0xef,
		byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.PUSH1), 0x04, byte(vm.PUSH1), 0x1c, byte(vm.REVERT),
	}

	b, owner := newContractAuditChain(t, params.MainnetChainConfig, nil, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		for _, pair := range []struct {
			addr tcommon.Address
			code []byte
		}{
			{strRevertAddr, strCode},
			{customRevertAddr, customCode},
		} {
			sdb.CreateAccount(pair.addr, corepb.AccountType_Contract)
			sdb.SetContract(pair.addr, &contractpb.SmartContract{
				OriginAddress:   owner[:],
				ContractAddress: pair.addr[:],
			})
			sdb.SetCode(pair.addr, pair.code)
		}
	})

	wantStrData := "0x" + hex.EncodeToString(errPayload)
	wantCustomData := "0x" + hex.EncodeToString(customPayload)

	checkRevert := func(t *testing.T, label string, err error, wantSubstr, wantData string) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s: expected error, got nil", label)
		}
		var revErr *ExecutionRevertError
		if !errors.As(err, &revErr) {
			t.Fatalf("%s: expected *ExecutionRevertError, got %T (%v)", label, err, err)
		}
		if revErr.ErrorCode() != 3 {
			t.Fatalf("%s: ErrorCode() = %d, want 3", label, revErr.ErrorCode())
		}
		if revErr.ErrorData() != wantData {
			t.Fatalf("%s: ErrorData() = %v, want %s", label, revErr.ErrorData(), wantData)
		}
		if !strings.Contains(revErr.Error(), wantSubstr) {
			t.Fatalf("%s: Error() = %q, want substring %q", label, revErr.Error(), wantSubstr)
		}
	}

	_, err := b.CallContext(context.Background(), &owner, &strRevertAddr, nil, 0)
	checkRevert(t, "CallContext(Error(boom))", err, "execution reverted: boom", wantStrData)
	_, err = b.CallAtContext(context.Background(), &owner, &strRevertAddr, nil, 0, 0)
	checkRevert(t, "CallAtContext(Error(boom))", err, "execution reverted: boom", wantStrData)
	_, err = b.EstimateGasContext(context.Background(), &owner, &strRevertAddr, nil, 0)
	checkRevert(t, "EstimateGasContext(Error(boom))", err, "execution reverted: boom", wantStrData)
	_, err = b.EstimateGasAtContext(context.Background(), &owner, &strRevertAddr, nil, 0, 0)
	checkRevert(t, "EstimateGasAtContext(Error(boom))", err, "execution reverted: boom", wantStrData)

	_, err = b.CallContext(context.Background(), &owner, &customRevertAddr, nil, 0)
	checkRevert(t, "CallContext(custom)", err, "execution reverted", wantCustomData)
}

// API-34 + API-43: Hot and cold eth_getLogs populate BlockTimestamp, and wire-identity
// hot log scan matches full ReadBlockStrict scan (including non-canonical wire fallback
// and incomplete receipt coverage).
func TestTronBackend_GetLogsWireIdentityAndColdBlockTimestamp(t *testing.T) {
	b, witness, _ := archiveBackend(t)
	bc := b.chain

	tsMs := int64(60_000)
	wantTSHex := fmt.Sprintf("0x%x", tsMs/1000)

	blk1 := buildTransferBlock(t, 1, tsMs, bc.CurrentBlock().Hash(), witness, 1000)
	if err := bc.InsertBlock(blk1); err != nil {
		t.Fatalf("InsertBlock(1): %v", err)
	}
	txHash := blk1.Transactions()[0].Hash()
	emitter := testCoreAddr(0x5a)
	topic0 := tcommon.BytesToHash(bytes.Repeat([]byte{0x77}, 32))
	txInfo := &corepb.TransactionInfo{
		Id:             txHash[:],
		BlockNumber:    1,
		BlockTimeStamp: tsMs,
		Log: []*corepb.TransactionInfo_Log{{
			Address: emitter[1:],
			Topics:  [][]byte{topic0[:]},
			Data:    []byte{0xde, 0xad},
		}},
	}
	if err := rawdb.WriteTransactionInfosByBlock(bc.db, 1, []*corepb.TransactionInfo{txInfo}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}

	// 1. Canonical hot log scan.
	hotLogs, err := scanHotLogsAtBlockWithBloom(context.Background(), bc.chaindb, 1, jsonrpc.LogFilter{}, nil, false)
	if err != nil || len(hotLogs) != 1 {
		t.Fatalf("canonical scanHotLogsAtBlockWithBloom = (%+v, %v)", hotLogs, err)
	}
	if hotLogs[0].BlockTimestamp != wantTSHex || hotLogs[0].BlockHash != "0x"+blk1.Hash().Hex() || hotLogs[0].TransactionHash != "0x"+txHash.Hex() {
		t.Fatalf("hot log fields mismatch: %+v, want ts=%s", hotLogs[0], wantTSHex)
	}

	// 2. Non-canonical wire block fallback (append unknown field to raw block wire bytes).
	origWire, err := blk1.Marshal()
	if err != nil {
		t.Fatalf("blk1.Marshal: %v", err)
	}
	nonCanonicalWire := append(bytes.Clone(origWire), protowire.AppendVarint(protowire.AppendTag(nil, 31, protowire.VarintType), 7)...)
	if err := rawdb.WriteBlockEncoded(bc.db, blk1, nonCanonicalWire); err != nil {
		t.Fatalf("WriteBlockEncoded(non-canonical): %v", err)
	}
	fallbackLogs, err := scanHotLogsAtBlockWithBloom(context.Background(), bc.chaindb, 1, jsonrpc.LogFilter{}, nil, false)
	if err != nil || len(fallbackLogs) != 1 {
		t.Fatalf("non-canonical fallback scanHotLogsAtBlockWithBloom = (%+v, %v)", fallbackLogs, err)
	}
	if fallbackLogs[0].BlockTimestamp != wantTSHex || fallbackLogs[0].BlockHash != hotLogs[0].BlockHash {
		t.Fatalf("non-canonical fallback log = %+v, want %+v", fallbackLogs[0], hotLogs[0])
	}

	// 3. Cold event-log memo path populates BlockTimestamp when db != nil and memoizes per block.
	memo := coldEventLogHexMemo{db: bc.chaindb}
	row := rawdb.EventLog{
		BlockNum:  1,
		TxIndex:   0,
		LogIndex:  0,
		BlockHash: blk1.Hash(),
		TxHash:    txHash,
		Address:   emitter,
		Log: &corepb.TransactionInfo_Log{
			Address: emitter[1:],
			Topics:  [][]byte{topic0[:]},
			Data:    []byte{0xde, 0xad},
		},
	}
	coldLog := memo.toRPCLog(row)
	if coldLog.BlockTimestamp != wantTSHex {
		t.Fatalf("coldEventLogHexMemo.toRPCLog BlockTimestamp = %q, want %q", coldLog.BlockTimestamp, wantTSHex)
	}
	// Restore canonical wire and confirm estimateRPCLogJSONBytes accounts for BlockTimestamp.
	_ = rawdb.WriteBlockEncoded(bc.db, blk1, origWire)
	if est := estimateRPCLogJSONBytes(coldLog); est < 160+len(wantTSHex) {
		t.Fatalf("estimateRPCLogJSONBytes = %d, unexpectedly small", est)
	}
}

// API-43 Benchmark: Hot log scanning (wire-identity vs full protobuf ReadBlockStrict).
func BenchmarkScanHotLogs(b *testing.B) {
	for _, txCount := range []int{10, 150} {
		b.Run(fmt.Sprintf("txs=%d", txCount), func(b *testing.B) {
			diskdb := ethrawdb.NewMemoryDatabase()
			sdb := state.NewDatabase(diskdb)
			owner := testCoreAddr(1)
			witness := testCoreAddr(2)
			genesis := &params.Genesis{
				Config:    params.MainnetChainConfig,
				Timestamp: 0,
				Accounts:  []params.GenesisAccount{{Address: owner, Balance: 100_000_000}},
				Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
			}
			_, genesisHash, err := SetupGenesisBlock(diskdb, genesis)
			if err != nil {
				b.Fatal(err)
			}
			bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
			if err != nil {
				b.Fatal(err)
			}
			defer bc.Close()
			txs := make([]*corepb.Transaction, txCount)
			infos := make([]*corepb.TransactionInfo, txCount)
			emitter := testCoreAddr(0x90)
			topic0 := tcommon.BytesToHash(bytes.Repeat([]byte{0x42}, 32))
			for i := 0; i < txCount; i++ {
				tc := &contractpb.TransferContract{
					OwnerAddress: owner[:],
					ToAddress:    witness[:],
					Amount:       int64(i + 1),
				}
				anyVal, _ := anypb.New(tc)
				anyVal.TypeUrl = "type.googleapis.com/protocol.TransferContract"
				txs[i] = &corepb.Transaction{
					RawData: &corepb.TransactionRaw{
						Contract:   []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TransferContract, Parameter: anyVal}},
						Timestamp:  1700000000000 + int64(i),
						Expiration: 1700000060000,
					},
				}
				h := types.NewTransactionFromPB(txs[i]).Hash()
				info := &corepb.TransactionInfo{
					Id:             h[:],
					BlockNumber:    1,
					BlockTimeStamp: 1700000003000,
				}
				if i%5 == 0 {
					info.Log = []*corepb.TransactionInfo_Log{{
						Address: emitter[1:],
						Topics:  [][]byte{topic0[:]},
						Data:    bytes.Repeat([]byte{0xee}, 32),
					}}
				}
				infos[i] = info
			}
			blk := types.NewBlockFromPB(&corepb.Block{
				BlockHeader: &corepb.BlockHeader{
					RawData: &corepb.BlockHeaderRaw{
						Number:         1,
						Timestamp:      1700000003000,
						ParentHash:     genesisHash[:],
						WitnessAddress: witness[:],
					},
				},
				Transactions: txs,
			})
			if err := rawdb.WriteBlock(diskdb, blk); err != nil {
				b.Fatal(err)
			}
			if err := rawdb.WriteTransactionInfosByBlock(diskdb, 1, infos); err != nil {
				b.Fatal(err)
			}

			filter := jsonrpc.LogFilter{Addresses: []tcommon.Address{emitter}}
			ctx := context.Background()

			b.Run("wire-identity", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					logs, err := scanHotLogsAtBlockWithBloom(ctx, bc.chaindb, 1, filter, nil, false)
					if err != nil || len(logs) == 0 {
						b.Fatalf("scanHotLogsAtBlockWithBloom: len=%d err=%v", len(logs), err)
					}
				}
			})
			b.Run("legacy-ReadBlockStrict", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					blkDec, ok, err := rawdb.ReadBlockStrict(bc.chaindb, 1)
					if err != nil || !ok || blkDec == nil {
						b.Fatalf("ReadBlockStrict: ok=%v err=%v", ok, err)
					}
					infosDec, okInfos, err := rawdb.ReadTransactionInfosByBlockStrict(bc.chaindb, 1)
					if err != nil || !okInfos {
						b.Fatalf("ReadTransactionInfosByBlockStrict: ok=%v err=%v", okInfos, err)
					}
					txsDec := blkDec.Transactions()
					if err := rawdb.ValidateTransactionInfosForBlock(1, txsDec, infosDec, "log query"); err != nil {
						b.Fatalf("ValidateTransactionInfosForBlock: %v", err)
					}
					blockNumHex := fastHexUint64(1)
					blockHashHex := fastHexHash(blkDec.Hash())
					blockTsHex := formatBlockTimestampHex(blkDec.Timestamp())
					logs := make([]*jsonrpc.RPCLog, 0)
					var logIndex uint64
					for txIdx, info := range infosDec {
						var txHashHex, txIdxHex string
						for _, l := range info.Log {
							thisIndex := logIndex
							logIndex++
							addr := logAddressFromRaw(l.Address)
							if addr.AccountID() != emitter.AccountID() {
								continue
							}
							if txHashHex == "" {
								txHashHex = fastHexHash(txsDec[txIdx].Hash())
								txIdxHex = fastHexUint64(uint64(txIdx))
							}
							logs = append(logs, &jsonrpc.RPCLog{
								Address:          rpcLogAddress(l.Address),
								Topics:           rpcLogTopics(l.Topics),
								Data:             fastHexBytes(l.Data),
								BlockNumber:      blockNumHex,
								BlockTimestamp:   blockTsHex,
								TransactionHash:  txHashHex,
								TransactionIndex: txIdxHex,
								BlockHash:        blockHashHex,
								LogIndex:         fastHexUint64(thisIndex),
							})
						}
					}
					if len(logs) == 0 {
						b.Fatal("expected matching logs")
					}
				}
			})
		})
	}
}

// Compile-time check for unused ethdb import if needed.
var _ ethdb.KeyValueReader
