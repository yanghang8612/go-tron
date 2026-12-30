package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/rlp"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	tcrypto "github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/internal/grpcapi"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	"github.com/tronprotocol/go-tron/params"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"github.com/tronprotocol/go-tron/vm/tracers"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

type auditInterceptKV struct {
	ethdb.Database
	mu            sync.Mutex
	onGet         func(key []byte, family rawdb.PhysicalKeyFamily) error
	onGetValue    func(key []byte, family rawdb.PhysicalKeyFamily) ([]byte, bool, error)
	onNewIterator func(prefix []byte, family rawdb.PhysicalKeyFamily) error
	counts        [rawdb.PhysicalKeyFamilyCount]atomic.Int64
}

type auditErrIterator struct{ err error }

func (e *auditErrIterator) Next() bool    { return false }
func (e *auditErrIterator) Error() error  { return e.err }
func (e *auditErrIterator) Key() []byte   { return nil }
func (e *auditErrIterator) Value() []byte { return nil }
func (e *auditErrIterator) Release()      {}

func (k *auditInterceptKV) NewIterator(prefix []byte, start []byte) ethdb.Iterator {
	fam := rawdb.ClassifyPhysicalKeyString(string(prefix))
	k.mu.Lock()
	hook := k.onNewIterator
	k.mu.Unlock()
	if hook != nil {
		if err := hook(prefix, fam); err != nil {
			return &auditErrIterator{err: err}
		}
	}
	return k.Database.NewIterator(prefix, start)
}

func (k *auditInterceptKV) Get(key []byte) ([]byte, error) {
	fam := rawdb.ClassifyPhysicalKeyString(string(key))
	if fam < rawdb.PhysicalKeyFamilyCount {
		k.counts[fam].Add(1)
	}
	k.mu.Lock()
	hook := k.onGet
	valHook := k.onGetValue
	k.mu.Unlock()
	if hook != nil {
		if err := hook(key, fam); err != nil {
			return nil, err
		}
	}
	if valHook != nil {
		if val, handled, err := valHook(key, fam); handled {
			return val, err
		}
	}
	return k.Database.Get(key)
}

func (k *auditInterceptKV) resetCounts() {
	for i := range k.counts {
		k.counts[i].Store(0)
	}
}

func (k *auditInterceptKV) count(fam rawdb.PhysicalKeyFamily) int64 {
	return k.counts[fam].Load()
}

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
	// Insert block 2 containing [TransferContract (tx 0), ExchangeTransactionContract (tx 1)] pre-v33
	// BEFORE poisoning live versionPassCache so live insertion succeeds and we can force the AsOf jump on blk2!
	blk2Transfer := makeAnyContractTx(t, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
		OwnerAddress: owner[:],
		ToAddress:    witness[:],
		Amount:       100,
	}, 6000, 60_000)
	blk2Ex := makeAnyContractTx(t, corepb.Transaction_Contract_ExchangeTransactionContract, &contractpb.ExchangeTransactionContract{
		OwnerAddress: owner[:],
		ExchangeId:   1,
		TokenId:      []byte("_"),
		Quant:        1000,
		Expected:     1,
	}, 6000, 60_000)
	blk2 := makeSignedBlockForAuditTest(t, 2, 6000, blk1.Hash(), witness, blk2Transfer, blk2Ex)
	if err := bc.InsertBlock(blk2); err != nil {
		t.Fatalf("InsertBlock(2): %v", err)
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

	// 1a. Exercise AsOf-TxNum jump path through TraceTransactionContext on blk2 tx 1
	// (ExchangeTransactionContract preceded by TransferContract) with live head v33 poisoned.
	// With a fresh forkPassCache, tryTraceTransactionAsOfTxNum executes blk2 tx 1 cleanly,
	// matches canonical receipt, and increments traceTxAsOfJumpHitsCounter (no fallback).
	blk2ExHash := types.NewTransactionFromPB(blk2Ex).Hash()
	hitsBefore := traceTxAsOfJumpHitsCounter.Snapshot().Count()
	fallbacksBefore := traceTxAsOfJumpFallbacksCounter.Snapshot().Count()
	asOfRes, err := b.TraceTransactionContext(context.Background(), blk2ExHash, &tracers.TraceConfig{})
	if err != nil || asOfRes == nil {
		t.Fatalf("AsOf-TxNum TraceTransactionContext failed (leaked v33 from live versionPassCache?): res=%v err=%v", asOfRes, err)
	}
	if gotHits := traceTxAsOfJumpHitsCounter.Snapshot().Count(); gotHits != hitsBefore+1 {
		t.Fatalf("AsOf-TxNum jump hits = %d, want %d (fallbacks before=%d after=%d)",
			gotHits, hitsBefore+1, fallbacksBefore, traceTxAsOfJumpFallbacksCounter.Snapshot().Count())
	}
	if gotFallbacks := traceTxAsOfJumpFallbacksCounter.Snapshot().Count(); gotFallbacks != fallbacksBefore {
		t.Fatalf("AsOf-TxNum unexpectedly fell back: fallbacks=%d, want %d", gotFallbacks, fallbacksBefore)
	}

	// 1b. Force prefix replay path explicitly: delete blk1 canonical txinfos so
	// tryTraceTransactionAsOfTxNum cannot jump, forcing TraceTransactionContext on blk1 tx 1
	// to replay tx 0 (ExchangeTransactionContract) without inheriting poisoned v33!
	if err := rawdb.DeleteTransactionInfosByBlock(bc.db, 1); err != nil {
		t.Fatalf("delete blk1 txinfos to force prefix replay: %v", err)
	}
	hitsBeforePrefix := traceTxAsOfJumpHitsCounter.Snapshot().Count()
	// TraceTransactionContext on blk1 tx 1 now MUST take prefix replay and succeed without v33 leak.
	res1, err := b.TraceTransactionContext(context.Background(), txHash, cfg)
	if err != nil {
		t.Fatalf("TraceTransactionContext prefix replay failed (stale versionPassCache leaked v33?): %v", err)
	}
	if res1 == nil {
		t.Fatal("TraceTransactionContext returned nil result")
	}
	if gotHits := traceTxAsOfJumpHitsCounter.Snapshot().Count(); gotHits != hitsBeforePrefix {
		t.Fatalf("prefix replay unexpectedly hit AsOf jump: hits=%d want=%d", gotHits, hitsBeforePrefix)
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

	// 5. Mid-read canonical replacement between rawBlock read and TransactionInfos read:
	// Block A and Block B share the EXACT same ordered tx hash, but have different block hashes,
	// timestamps, and logs. The scan must NEVER leak B's logs under A's hash/timestamp or pollute bloom!
	mem := ethrawdb.NewMemoryDatabase()
	intercept := &auditInterceptKV{Database: mem}
	cdb := rawdb.NewChainDB(intercept, nil)

	sharedTx := makeAnyContractTx(t, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
		OwnerAddress: witness[:],
		ToAddress:    emitter[:],
		Amount:       100,
	}, 3000, 60_000)
	sharedTxHash := types.NewTransactionFromPB(sharedTx).Hash()
	blkA := makeSignedBlockForAuditTest(t, 1, 3000, tcommon.Hash{0x01}, witness, sharedTx)
	blkB := makeSignedBlockForAuditTest(t, 1, 6000, tcommon.Hash{0x02}, witness, sharedTx)
	hashA := blkA.Hash()
	hashB := blkB.Hash()
	if hashA == hashB {
		t.Fatal("blkA and blkB unexpectedly have same hash")
	}
	infoA := &corepb.TransactionInfo{
		Id:             sharedTxHash[:],
		BlockNumber:    1,
		BlockTimeStamp: blkA.Timestamp(),
		Log: []*corepb.TransactionInfo_Log{{
			Address: emitter[1:],
			Topics:  [][]byte{topic0[:]},
			Data:    []byte{0xaa},
		}},
	}
	infoB := &corepb.TransactionInfo{
		Id:             sharedTxHash[:],
		BlockNumber:    1,
		BlockTimeStamp: blkB.Timestamp(),
		Log: []*corepb.TransactionInfo_Log{{
			Address: emitter[1:],
			Topics:  [][]byte{topic0[:]},
			Data:    []byte{0xbb},
		}},
	}
	seedBlock := func(blk *types.Block, info *corepb.TransactionInfo) {
		if err := rawdb.WriteBlock(mem, blk); err != nil {
			t.Fatalf("WriteBlock: %v", err)
		}
		if err := rawdb.WriteTransactionInfosByBlock(mem, blk.Number(), []*corepb.TransactionInfo{info}); err != nil {
			t.Fatalf("WriteTransactionInfosByBlock: %v", err)
		}
	}

	// (5a) Hash-pinned query for hashA: swap A->B right before reading infos.
	seedBlock(blkA, infoA)
	swapped := false
	intercept.onGet = func(_ []byte, fam rawdb.PhysicalKeyFamily) error {
		if fam == rawdb.PhysicalKeyFamilyTransactionHistory && !swapped {
			swapped = true
			seedBlock(blkB, infoB)
		}
		return nil
	}
	var bloom recentLogBloomCache
	pinnedLogs, err := scanHotLogsAtBlockWithBloom(context.Background(), cdb, 1, jsonrpc.LogFilter{BlockHash: &hashA}, &bloom, false)
	if err != nil {
		t.Fatalf("mid-read swap hash-pinned err = %v", err)
	}
	if len(pinnedLogs) != 0 {
		t.Fatalf("mid-read swap leaked %d logs from block B under hash A: %+v", len(pinnedLogs), pinnedLogs)
	}
	if bloom.hasBlock(1) {
		t.Fatal("mid-read swap polluted recentLogBloom with inconsistent block A/B pair")
	}

	// (5b) Range query (BlockHash == nil): swap A->B right before reading infos -> retries and returns consistent block B!
	seedBlock(blkA, infoA)
	swapped = false
	var bloomRange recentLogBloomCache
	rangeLogs, err := scanHotLogsAtBlockWithBloom(context.Background(), cdb, 1, jsonrpc.LogFilter{}, &bloomRange, false)
	if err != nil {
		t.Fatalf("mid-read swap range query err = %v", err)
	}
	if len(rangeLogs) != 1 || rangeLogs[0].BlockHash != "0x"+hashB.Hex() ||
		rangeLogs[0].BlockTimestamp != "0x6" || rangeLogs[0].Data != "0xbb" {
		t.Fatalf("mid-read swap range query = %+v, want consistent block B log (hash=%s ts=0x6 data=0xbb)", rangeLogs, hashB.Hex())
	}
	if !bloomRange.hasBlock(1) {
		t.Fatal("consistent retry should populate recentLogBloom for block B")
	}

	// (5c) Solidified block ignores odd headSeq (never retries or fails on live head mutation).
	seedBlock(blkA, infoA)
	intercept.onGet = nil
	var oddSeq atomic.Uint64
	oddSeq.Store(7) // odd = live head transition in progress
	solidLogs, err := scanHotLogsAtBlockWithBloomSeq(context.Background(), cdb, 1, jsonrpc.LogFilter{BlockHash: &hashA}, nil, true, oddSeq.Load)
	if err != nil || len(solidLogs) != 1 || solidLogs[0].Data != "0xaa" {
		t.Fatalf("solidified scan with odd headSeq = (%+v, %v), want 1 block-A log", solidLogs, err)
	}

	// (5d) Unsolidified hash-pinned block A with persistent odd headSeq while A remains canonical
	// MUST return a transient-inconsistency error (NEVER silently return nil, nil!).
	if gotLogs, err := scanHotLogsAtBlockWithBloomSeq(context.Background(), cdb, 1, jsonrpc.LogFilter{BlockHash: &hashA}, nil, false, oddSeq.Load); err == nil || len(gotLogs) != 0 {
		t.Fatalf("unsolidified pinned scan with persistent odd headSeq = (%+v, %v), want error", gotLogs, err)
	}

	// (5e) Same-timestamp A -> B2 canonical replacement with headSeq bump:
	// blkB2 has the EXACT SAME timestamp (3000) and same sharedTx as blkA, differing only in
	// parent hash and log payload! Pinned A returns empty (0, nil); range retries and returns B2.
	blkB2 := makeSignedBlockForAuditTest(t, 1, 3000, tcommon.Hash{0x03}, witness, sharedTx)
	hashB2 := blkB2.Hash()
	infoB2 := &corepb.TransactionInfo{
		Id:             sharedTxHash[:],
		BlockNumber:    1,
		BlockTimeStamp: blkB2.Timestamp(),
		Log: []*corepb.TransactionInfo_Log{{
			Address: emitter[1:],
			Topics:  [][]byte{topic0[:]},
			Data:    []byte{0xcc},
		}},
	}
	var curSeq atomic.Uint64
	curSeq.Store(2)
	seedBlock(blkA, infoA)
	swapped = false
	intercept.onGet = func(_ []byte, fam rawdb.PhysicalKeyFamily) error {
		if fam == rawdb.PhysicalKeyFamilyTransactionHistory && !swapped {
			swapped = true
			curSeq.Store(3) // enter transition
			seedBlock(blkB2, infoB2)
			curSeq.Store(4) // publish B2
		}
		return nil
	}
	pinnedSameTS, err := scanHotLogsAtBlockWithBloomSeq(context.Background(), cdb, 1, jsonrpc.LogFilter{BlockHash: &hashA}, nil, false, curSeq.Load)
	if err != nil || len(pinnedSameTS) != 0 {
		t.Fatalf("same-timestamp swap pinned A = (%+v, %v), want (empty, nil)", pinnedSameTS, err)
	}
	curSeq.Store(2)
	seedBlock(blkA, infoA)
	swapped = false
	rangeSameTS, err := scanHotLogsAtBlockWithBloomSeq(context.Background(), cdb, 1, jsonrpc.LogFilter{}, nil, false, curSeq.Load)
	if err != nil || len(rangeSameTS) != 1 || rangeSameTS[0].BlockHash != "0x"+hashB2.Hex() || rangeSameTS[0].Data != "0xcc" {
		t.Fatalf("same-timestamp swap range = (%+v, %v), want consistent block B2 (0xcc)", rangeSameTS, err)
	}

	// (5f) Differing-tx-set A -> C replacement causing ValidateTransactionInfosForHashes mismatch:
	// range retries and returns consistent block C; pinned A returns empty (0, nil).
	otherTx := makeAnyContractTx(t, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
		OwnerAddress: witness[:],
		ToAddress:    emitter[:],
		Amount:       999,
	}, 3000, 60_000)
	otherTxHash := types.NewTransactionFromPB(otherTx).Hash()
	blkC := makeSignedBlockForAuditTest(t, 1, 3000, tcommon.Hash{0x04}, witness, otherTx)
	hashC := blkC.Hash()
	infoC := &corepb.TransactionInfo{
		Id:             otherTxHash[:],
		BlockNumber:    1,
		BlockTimeStamp: blkC.Timestamp(),
		Log: []*corepb.TransactionInfo_Log{{
			Address: emitter[1:],
			Topics:  [][]byte{topic0[:]},
			Data:    []byte{0xdd},
		}},
	}
	curSeq.Store(2)
	seedBlock(blkA, infoA)
	swapped = false
	intercept.onGet = func(_ []byte, fam rawdb.PhysicalKeyFamily) error {
		if fam == rawdb.PhysicalKeyFamilyTransactionHistory && !swapped {
			swapped = true
			curSeq.Store(3)
			seedBlock(blkC, infoC)
			curSeq.Store(4)
		}
		return nil
	}
	rangeDiffTx, err := scanHotLogsAtBlockWithBloomSeq(context.Background(), cdb, 1, jsonrpc.LogFilter{}, nil, false, curSeq.Load)
	if err != nil || len(rangeDiffTx) != 1 || rangeDiffTx[0].BlockHash != "0x"+hashC.Hex() || rangeDiffTx[0].Data != "0xdd" {
		t.Fatalf("differing-tx swap range = (%+v, %v), want consistent block C (0xdd)", rangeDiffTx, err)
	}
	curSeq.Store(2)
	seedBlock(blkA, infoA)
	swapped = false
	pinnedDiffTx, err := scanHotLogsAtBlockWithBloomSeq(context.Background(), cdb, 1, jsonrpc.LogFilter{BlockHash: &hashA}, nil, false, curSeq.Load)
	if err != nil || len(pinnedDiffTx) != 0 {
		t.Fatalf("differing-tx swap pinned A = (%+v, %v), want (empty, nil)", pinnedDiffTx, err)
	}

	// (5g) P2-R3-02: Hash-pinned scan on a stable non-genesis non-empty block MUST surface
	// missing or incomplete transaction-info coverage as an error (NEVER silently return nil, nil),
	// while genuinely empty non-genesis blocks and genesis still return (nil, nil).
	intercept.onGet = nil
	curSeq.Store(2)
	seedBlock(blkA, infoA)
	rawdb.DeleteTransactionInfosByBlock(mem, 1)
	if _, err := scanHotLogsAtBlockWithBloomSeq(context.Background(), cdb, 1, jsonrpc.LogFilter{BlockHash: &hashA}, nil, false, curSeq.Load); !errors.Is(err, rawdb.ErrIncompleteTransactionInfoCoverage) {
		t.Fatalf("pinned stable non-empty block with missing txinfos err = %v, want ErrIncompleteTransactionInfoCoverage", err)
	}
	// Incomplete receipt list (0 infos for 1 tx) on stable block 1 must also return error.
	if err := rawdb.WriteTransactionInfosByBlock(mem, 1, []*corepb.TransactionInfo{}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock empty: %v", err)
	}
	if _, err := scanHotLogsAtBlockWithBloomSeq(context.Background(), cdb, 1, jsonrpc.LogFilter{BlockHash: &hashA}, nil, false, curSeq.Load); !errors.Is(err, rawdb.ErrIncompleteTransactionInfoCoverage) {
		t.Fatalf("pinned stable non-empty block with incomplete txinfos err = %v, want ErrIncompleteTransactionInfoCoverage", err)
	}
	// Genuinely empty non-genesis block (0 txs, no txinfos) returns (nil, nil).
	blkEmpty := makeSignedBlockForAuditTest(t, 2, 6000, hashA, witness)
	hashEmpty := blkEmpty.Hash()
	if err := rawdb.WriteBlock(mem, blkEmpty); err != nil {
		t.Fatalf("WriteBlock(empty): %v", err)
	}
	if gotEmpty, err := scanHotLogsAtBlockWithBloomSeq(context.Background(), cdb, 2, jsonrpc.LogFilter{BlockHash: &hashEmpty}, nil, false, curSeq.Load); err != nil || len(gotEmpty) != 0 {
		t.Fatalf("pinned empty non-genesis block = (%+v, %v), want (nil, nil)", gotEmpty, err)
	}
	// Genesis block (num == 0, no txinfos) returns (nil, nil).
	blkGen := makeSignedBlockForAuditTest(t, 0, 0, tcommon.Hash{}, witness)
	hashGen := blkGen.Hash()
	if err := rawdb.WriteBlock(mem, blkGen); err != nil {
		t.Fatalf("WriteBlock(genesis): %v", err)
	}
	if gotGen, err := scanHotLogsAtBlockWithBloomSeq(context.Background(), cdb, 0, jsonrpc.LogFilter{BlockHash: &hashGen}, nil, false, curSeq.Load); err != nil || len(gotGen) != 0 {
		t.Fatalf("pinned genesis block = (%+v, %v), want (nil, nil)", gotGen, err)
	}
}

// CHAIN-23: headDynamicPropertiesEntryStrict skips redundant DP loads while seq1&1 != 0.
func TestTronBackend_HeadDPCacheSkipsLoadDuringOddSeq(t *testing.T) {
	mem := ethrawdb.NewMemoryDatabase()
	counted := &auditInterceptKV{Database: mem}
	sdb := state.NewDatabase(counted)
	owner := testCoreAddr(1)
	witness := testCoreAddr(2)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts:  []params.GenesisAccount{{Address: owner, Balance: 100_000_000}},
		Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
	}
	if _, _, err := SetupGenesisBlock(counted, genesis); err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	bc, err := NewBlockChain(counted, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer bc.Close()
	backend := NewTronBackend(bc, nil)

	// Measure baseline KV reads for a single dynamic-properties load.
	root, err := backend.headStateRootStrict()
	if err != nil {
		t.Fatalf("headStateRootStrict: %v", err)
	}
	counted.resetCounts()
	if _, err := backend.dynamicPropertiesAtRootStrict(root); err != nil {
		t.Fatalf("baseline dynamicPropertiesAtRootStrict: %v", err)
	}
	baselineKVReads := counted.count(rawdb.PhysicalKeyFamilyKVLatest)
	if baselineKVReads == 0 {
		t.Fatal("expected nonzero KVLatest reads for baseline DP load")
	}

	// Hold seq odd across all retries: previously headDynamicPropertiesEntryStrict loaded
	// DP on every retry (4x baselineKVReads); with the fix it skips odd retries and performs
	// only 1 fallback DP load on the final attempt, without publishing to headDPCache.
	bc.beginHeadStateTransition()
	backend.headDPCache.Store(nil)
	counted.resetCounts()
	entry, err := backend.headDynamicPropertiesEntryStrict()
	oddKVReads := counted.count(rawdb.PhysicalKeyFamilyKVLatest)
	bc.endHeadStateTransition()
	if err != nil || entry == nil || entry.dp == nil {
		t.Fatalf("odd-seq fallback failed: entry=%+v err=%v", entry, err)
	}
	if oddKVReads != baselineKVReads {
		t.Fatalf("odd-seq performed %d KVLatest reads (baseline single load = %d); want exact single fallback load", oddKVReads, baselineKVReads)
	}
	if cached := backend.headDPCache.Load(); cached != nil {
		t.Fatalf("odd-seq fallback must not publish to headDPCache, got %+v", cached)
	}

	// Even seq populates cache in 1 load, and subsequent call performs 0 KVLatest reads.
	counted.resetCounts()
	entry2, err := backend.headDynamicPropertiesEntryStrict()
	if err != nil || entry2 == nil {
		t.Fatalf("even-seq load failed: %v", err)
	}
	if cached := backend.headDPCache.Load(); cached == nil || cached.stateSeq != bc.HeadStateSeq() {
		t.Fatalf("expected cached entry at seq=%d, got %+v", bc.HeadStateSeq(), cached)
	}
	counted.resetCounts()
	if _, err := backend.headDynamicPropertiesEntryStrict(); err != nil {
		t.Fatalf("cached even-seq hit failed: %v", err)
	}
	if hitReads := counted.count(rawdb.PhysicalKeyFamilyKVLatest); hitReads != 0 {
		t.Fatalf("cached hit performed %d KVLatest reads, want 0", hitReads)
	}
}

// CHAIN-28 (EXEC-10) + P2-R3-08:
//   - Direct Wallet calls to bare precompile addresses (0x02 SHA-256 and 0x02000a KZG)
//     MUST be rejected with Java's "Smart contract is not exist." (Wallet.java:3327-3331).
//   - Nile genesis hash reaches standalone TVM simulations (TriggerConstantContract,
//     CallContext, TraceCallContext) when invoked via a wrapper contract STATICCALL(0x02000a)
//     under allow_tvm_blob=1, while allow_tvm_blob=0 and Mainnet return empty output.
func TestTronBackend_NileKZGPrecompileAndMainnetControl(t *testing.T) {
	var kzgAddr tcommon.Address
	kzgAddr[0] = 0x41
	binary.BigEndian.PutUint64(kzgAddr[13:21], 0x02000a)

	var sha256Addr tcommon.Address
	sha256Addr[0] = 0x41
	sha256Addr[20] = 0x02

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

	// Wrapper contract: STATICCALL(0x02000a, calldata) and RETURN exact returndata bytes!
	wrapperAddr := testProcessorAddr(0x8e)
	wrapperCode := []byte{
		byte(vm.CALLDATASIZE), byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.CALLDATACOPY),
		byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.CALLDATASIZE), byte(vm.PUSH1), 0x00,
		byte(vm.PUSH3), 0x02, 0x00, 0x0a, byte(vm.GAS), byte(vm.STATICCALL), byte(vm.POP),
		byte(vm.RETURNDATASIZE), byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.RETURNDATACOPY),
		byte(vm.RETURNDATASIZE), byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	}
	seedWrapper := func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		sdb.CreateAccount(wrapperAddr, corepb.AccountType_Contract)
		sdb.SetContract(wrapperAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: wrapperAddr[:]})
		sdb.SetCode(wrapperAddr, wrapperCode)
	}

	// Nile chain with AllowTvmBlob=1.
	nileCfg := *params.MainnetChainConfig
	nileCfg.GenesisHash = params.NileGenesisHash
	nileBackend, owner := newContractAuditChain(t, &nileCfg, map[string]int64{"allow_tvm_blob": 1}, seedWrapper)
	// First KZG call in a process lazily initializes the BLS12-381 trusted setup (~1.7s, ~12s under -race in pure Go).
	nileBackend.constantCallTimeout = 30 * time.Second

	// P2-R3-08: Direct calls to bare precompiles (0x02000a AND 0x02 SHA-256) MUST fail with
	// Java's "Smart contract is not exist." when no SmartContract metadata exists.
	for _, preAddr := range []tcommon.Address{kzgAddr, sha256Addr} {
		if _, err := nileBackend.TriggerConstantContract(owner, preAddr, kzgInput, 100_000); err == nil || !strings.Contains(err.Error(), "Smart contract is not exist") {
			t.Fatalf("Nile direct TriggerConstantContract(%x) err = %v, want 'Smart contract is not exist.'", preAddr, err)
		}
		if _, err := nileBackend.CallContext(context.Background(), &owner, &preAddr, kzgInput, 0); err == nil || !strings.Contains(err.Error(), "Smart contract is not exist") {
			t.Fatalf("Nile direct CallContext(%x) err = %v, want 'Smart contract is not exist.'", preAddr, err)
		}
		if _, err := nileBackend.EstimateEnergy(owner, preAddr, kzgInput); err == nil || !strings.Contains(err.Error(), "Smart contract is not exist") {
			t.Fatalf("Nile direct EstimateEnergy(%x) err = %v, want 'Smart contract is not exist.'", preAddr, err)
		}
	}

	// Calling wrapper -> STATICCALL(0x02000a) on Nile with allow_tvm_blob=1 executes kzgPointEvaluation
	// (50,000 energy inner call, exact 64-byte return) across TriggerConstantContract, CallContext, and TraceCallContext.
	res, err := nileBackend.TriggerConstantContract(owner, wrapperAddr, kzgInput, 200_000)
	if err != nil {
		t.Fatalf("Nile wrapper TriggerConstantContract(0x02000a): %v", err)
	}
	if res.EnergyUsed <= 50_000 || hex.EncodeToString(res.Result) != wantKZGOutHex {
		t.Fatalf("Nile wrapper KZG mismatch: energy=%d result=%x, want >50000 & %s", res.EnergyUsed, res.Result, wantKZGOutHex)
	}

	out, err := nileBackend.CallContext(context.Background(), &owner, &wrapperAddr, kzgInput, 0)
	if err != nil {
		t.Fatalf("Nile wrapper CallContext(0x02000a): %v", err)
	}
	if hex.EncodeToString(out) != wantKZGOutHex {
		t.Fatalf("Nile wrapper CallContext(0x02000a) = %x, want %s", out, wantKZGOutHex)
	}

	callTracer := "callTracer"
	tr, err := nileBackend.TraceCallContext(context.Background(), &owner, &wrapperAddr, kzgInput, 0, nil, &tracers.TraceConfig{Tracer: &callTracer})
	if err != nil {
		t.Fatalf("Nile wrapper TraceCallContext(0x02000a): %v", err)
	}
	frame, ok := tr.(*tracers.CallFrame)
	if !ok || frame.Output != "0x"+wantKZGOutHex || len(frame.Calls) != 1 ||
		frame.Calls[0].GasUsed != "0xc350" || frame.Calls[0].Output != "0x"+wantKZGOutHex {
		t.Fatalf("Nile wrapper TraceCallContext(0x02000a) frame = %+v, want outer+inner output=0x%s & inner gasUsed=0xc350", tr, wantKZGOutHex)
	}

	// Nile negative control with allow_tvm_blob=0: 0x02000a is NOT active yet -> empty returndata.
	nilePreBlobBackend, nbOwner := newContractAuditChain(t, &nileCfg, map[string]int64{"allow_tvm_blob": 0}, seedWrapper)
	if _, err := nilePreBlobBackend.TriggerConstantContract(nbOwner, kzgAddr, kzgInput, 100_000); err == nil || !strings.Contains(err.Error(), "Smart contract is not exist") {
		t.Fatalf("Nile allow_tvm_blob=0 direct TriggerConstantContract(0x02000a) err = %v, want 'Smart contract is not exist.'", err)
	}
	nbWrapRes, err := nilePreBlobBackend.TriggerConstantContract(nbOwner, wrapperAddr, kzgInput, 200_000)
	if err != nil || len(nbWrapRes.Result) != 0 {
		t.Fatalf("Nile allow_tvm_blob=0 wrapper STATICCALL(0x02000a) = (%x, %v), want empty output", nbWrapRes.Result, err)
	}

	// Mainnet negative control: 0x02000a is NOT an active precompile on Mainnet even with allow_tvm_blob=1.
	mainnetCfg := *params.MainnetChainConfig
	mainnetCfg.GenesisHash = tcommon.Hash{0x99}
	mainnetBackend, mOwner := newContractAuditChain(t, &mainnetCfg, map[string]int64{"allow_tvm_blob": 1}, seedWrapper)
	for _, preAddr := range []tcommon.Address{kzgAddr, sha256Addr} {
		if _, err := mainnetBackend.TriggerConstantContract(mOwner, preAddr, kzgInput, 100_000); err == nil || !strings.Contains(err.Error(), "Smart contract is not exist") {
			t.Fatalf("Mainnet direct TriggerConstantContract(%x) err = %v, want 'Smart contract is not exist.'", preAddr, err)
		}
	}
	mWrapRes, err := mainnetBackend.TriggerConstantContract(mOwner, wrapperAddr, kzgInput, 200_000)
	if err != nil || len(mWrapRes.Result) != 0 {
		t.Fatalf("Mainnet wrapper STATICCALL(0x02000a) = (%x, %v), want empty output", mWrapRes.Result, err)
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
		dp.SetAllowCancelAllUnfreezeV2(true)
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
		if err := sdb.WriteAssetIssue(1000043, &contractpb.AssetIssueContract{
			Id:                "1000043",
			Name:              []byte("T10B"),
			FreeAssetNetLimit: 3000,
		}); err != nil {
			t.Fatalf("WriteAssetIssue(1000043): %v", err)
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
		sdb.AddTRC10Balance(addr, 1000043, 500) // balance-only asset (no prior FreeAssetNetUsageV2 entry)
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
	// API-25: Window metadata (NetWindowSize/Optimized, EnergyWindowSize/Optimized) and
	// balance-derived TRC10 asset usage keys are updated on the recovered clone without mutating DB.
	wantV2Window := int64(params.WindowSizeSlots) * params.WindowSizePrecision
	if !accFull.NetWindowOptimized() || accFull.RawNetWindowSize() != wantV2Window ||
		!accFull.EnergyWindowOptimized() || accFull.RawEnergyWindowSize() != wantV2Window {
		t.Fatalf("API-25 window metadata not updated: net=(%d,%v) energy=(%d,%v), want (%d,true)",
			accFull.RawNetWindowSize(), accFull.NetWindowOptimized(),
			accFull.RawEnergyWindowSize(), accFull.EnergyWindowOptimized(), wantV2Window)
	}
	if _, hasBalAssetKey := accFull.Proto().GetFreeAssetNetUsageV2()["1000043"]; !hasBalAssetKey {
		t.Fatalf("API-25 balance-derived asset key 1000043 missing in GetAccount FreeAssetNetUsageV2: %+v", accFull.Proto().GetFreeAssetNetUsageV2())
	}
	// Verify DB stored account was NOT mutated by read-only decay!
	sdbCheck, err := bc.openCurrentState()
	if err != nil {
		t.Fatalf("openCurrentState: %v", err)
	}
	rawAcc := sdbCheck.GetAccount(addr)
	if rawAcc.NetUsage() != 1000 || rawAcc.FreeNetUsage() != 400 || rawAcc.EnergyUsage() != 2000 || rawAcc.NetWindowOptimized() {
		t.Fatalf("API-25 read-only decay mutated stored DB account: net=%d free=%d energy=%d opt=%v",
			rawAcc.NetUsage(), rawAcc.FreeNetUsage(), rawAcc.EnergyUsage(), rawAcc.NetWindowOptimized())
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

// API-04 + CHAIN-27: Forward call_value, TRC10 token_id/call_token_value, and fee_limit
// across head AND historical blocks after canonical head advances with mutated state.
func TestTronBackend_ContractCallOptionsValueAndTokenAndFeeLimit(t *testing.T) {
	contractAddr := testProcessorAddr(0x81)
	witness := testProcessorAddr(2)
	// Bytecode:
	// - If calldata len == 1 && calldata[0] == 1: SSTORE(0, CALLVALUE); STOP
	// - Else: returns 128 bytes: [CALLVALUE, CALLTOKENID, CALLTOKENVALUE, SLOAD(0)].
	code := []byte{
		byte(vm.CALLDATASIZE), byte(vm.PUSH1), 0x01, byte(vm.EQ), byte(vm.PUSH1), 0x20, byte(vm.JUMPI), // pc 0..6
		byte(vm.CALLVALUE), byte(vm.PUSH1), 0x00, byte(vm.MSTORE), // pc 7..10
		byte(vm.CALLTOKENID), byte(vm.PUSH1), 0x20, byte(vm.MSTORE), // pc 11..14
		byte(vm.CALLTOKENVALUE), byte(vm.PUSH1), 0x40, byte(vm.MSTORE), // pc 15..18
		byte(vm.PUSH1), 0x00, byte(vm.SLOAD), byte(vm.PUSH1), 0x60, byte(vm.MSTORE), // pc 19..24
		byte(vm.PUSH1), 0x80, byte(vm.PUSH1), 0x00, byte(vm.RETURN), // pc 25..29
		byte(vm.STOP), byte(vm.STOP), // pc 30..31 padding
		byte(vm.JUMPDEST), // pc 32 (0x20)
		byte(vm.CALLVALUE), byte(vm.PUSH1), 0x00, byte(vm.SSTORE),
		byte(vm.STOP),
	}
	histCfg := *params.MainnetChainConfig
	histCfg.HistoryEnabled = true
	b, owner := newContractAuditChain(t, &histCfg, nil, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		sdb.AddTRC10Balance(owner, 1000007, 50_000)
		_ = sdb.WriteAssetIssue(1000007, &contractpb.AssetIssueContract{Id: "1000007", Name: []byte("TOK")})
		sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
		sdb.SetContract(contractAddr, &contractpb.SmartContract{
			OriginAddress:   owner[:],
			ContractAddress: contractAddr[:],
		})
		sdb.SetCode(contractAddr, code)
	})
	bc := b.chain

	// Block 1 writes storage[0] = 111 via TriggerSmartContract with CallValue = 111.
	tx1 := makeAnyContractTx(t, corepb.Transaction_Contract_TriggerSmartContract, &contractpb.TriggerSmartContract{
		OwnerAddress:    owner[:],
		ContractAddress: contractAddr[:],
		Data:            []byte{0x01},
		CallValue:       111,
	}, 3000, 60_000)
	tx1.RawData.FeeLimit = 10_000_000
	tx1.Ret = []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}}
	blk1 := makeSignedBlockForAuditTest(t, 1, 3000, bc.CurrentBlock().Hash(), witness, tx1)
	if err := bc.InsertBlock(blk1); err != nil {
		t.Fatalf("InsertBlock(1): %v", err)
	}
	// Block 2 mutates storage[0] = 222 so canonical head (block 2) diverges from block 1!
	tx2 := makeAnyContractTx(t, corepb.Transaction_Contract_TriggerSmartContract, &contractpb.TriggerSmartContract{
		OwnerAddress:    owner[:],
		ContractAddress: contractAddr[:],
		Data:            []byte{0x01},
		CallValue:       222,
	}, 6000, 60_000)
	tx2.RawData.FeeLimit = 10_000_000
	tx2.Ret = []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}}
	blk2 := makeSignedBlockForAuditTest(t, 2, 6000, blk1.Hash(), witness, tx2)
	if err := bc.InsertBlock(blk2); err != nil {
		t.Fatalf("InsertBlock(2): %v", err)
	}
	balBeforeSim, err := b.GetBalance(owner)
	if err != nil {
		t.Fatalf("GetBalance before simulation: %v", err)
	}

	opts := tronapi.ContractCallOptions{
		CallValue:      12_345,
		TokenID:        1000007,
		CallTokenValue: 6789,
		FeeLimit:       50_000_000,
		PermissionID:   3,
	}
	res, err := b.TriggerConstantContractWithOptions(owner, contractAddr, nil, opts)
	if err != nil {
		t.Fatalf("TriggerConstantContractWithOptions: %v", err)
	}
	if len(res.Result) != 128 {
		t.Fatalf("result len = %d, want 128", len(res.Result))
	}
	gotVal := new(big.Int).SetBytes(res.Result[0:32]).Int64()
	gotTokID := new(big.Int).SetBytes(res.Result[32:64]).Int64()
	gotTokVal := new(big.Int).SetBytes(res.Result[64:96]).Int64()
	gotSlot := new(big.Int).SetBytes(res.Result[96:128]).Int64()
	if gotVal != 12_345 || gotTokID != 1000007 || gotTokVal != 6789 || gotSlot != 222 {
		t.Fatalf("head got (val=%d, tokID=%d, tokVal=%d, slot=%d), want (12345, 1000007, 6789, 222)", gotVal, gotTokID, gotTokVal, gotSlot)
	}
	// Simulated transaction must carry full RefBlockBytes/RefBlockHash/Expiration/PermissionId/Ret
	// with ContractRet == DEFAULT on success (matching Java Wallet.callConstantContract).
	if res.Transaction == nil || len(res.Transaction.GetRawData().GetRefBlockBytes()) != 2 ||
		len(res.Transaction.GetRawData().GetRefBlockHash()) != 8 || res.Transaction.GetRawData().GetExpiration() <= 0 ||
		len(res.Transaction.GetRet()) != 1 || res.Transaction.GetRet()[0].GetRet() != corepb.Transaction_Result_SUCESS ||
		res.Transaction.GetRet()[0].GetContractRet() != corepb.Transaction_Result_DEFAULT ||
		res.Transaction.GetRawData().GetContract()[0].GetPermissionId() != 3 {
		t.Fatalf("TriggerConstantContract simulated tx incomplete: %+v", res.Transaction)
	}

	// Head CallContext sees block 2 state (222) + forwarded call_value 77777.
	callOut, err := b.CallContext(context.Background(), &owner, &contractAddr, nil, 77_777)
	if err != nil {
		t.Fatalf("CallContext: %v", err)
	}
	if gotV, gotS := new(big.Int).SetBytes(callOut[0:32]).Int64(), new(big.Int).SetBytes(callOut[96:128]).Int64(); gotV != 77_777 || gotS != 222 {
		t.Fatalf("CallContext got (val=%d, slot=%d), want (77777, 222)", gotV, gotS)
	}
	// Historical CallAtContext & EstimateGasAtContext at block 1 (after head advanced to 2!)
	// must see block 1's state (111) + forwarded call_value 88888!
	histOut, err := b.CallAtContext(context.Background(), &owner, &contractAddr, nil, 88_888, 1)
	if err != nil {
		t.Fatalf("CallAtContext(1): %v", err)
	}
	if gotV, gotS := new(big.Int).SetBytes(histOut[0:32]).Int64(), new(big.Int).SetBytes(histOut[96:128]).Int64(); gotV != 88_888 || gotS != 111 {
		t.Fatalf("CallAtContext(1) got (val=%d, slot=%d), want (88888, 111)", gotV, gotS)
	}
	histGas, err := b.EstimateGasAtContext(context.Background(), &owner, &contractAddr, nil, 88_888, 1)
	if err != nil || histGas == 0 {
		t.Fatalf("EstimateGasAtContext(1) = (%d, %v), want >0", histGas, err)
	}

	// Tiny fee_limit (below energy cost of contract) causes OutOfEnergy.
	if _, err := b.TriggerConstantContractWithOptions(owner, contractAddr, nil, tronapi.ContractCallOptions{FeeLimit: 420}); err == nil {
		t.Fatal("expected tiny fee_limit=420 (1 energy) to fail with out of energy")
	}

	// Nonexistent non-zero contract (low-suffix, TRON zero 0x41..00, and arbitrary 21-byte)
	// must return Java ContractValidateException message ("Smart contract is not exist.").
	for _, missingAddr := range []tcommon.Address{
		testProcessorAddr(0xfe),
		{0x41},
		{0x41, 0xaa, 0xbb, 0xcc, 0xdd},
	} {
		if _, err := b.TriggerConstantContractWithOptions(owner, missingAddr, nil, tronapi.ContractCallOptions{}); err == nil || !strings.Contains(err.Error(), "Smart contract is not exist") {
			t.Fatalf("nonexistent contract %x err = %v, want 'Smart contract is not exist.'", missingAddr, err)
		}
	}

	// State was not mutated by simulation!
	balAfter, err := b.GetBalance(owner)
	if err != nil {
		t.Fatalf("GetBalance after simulation: %v", err)
	}
	if balAfter != balBeforeSim {
		t.Fatalf("simulation unexpectedly changed owner balance: got %d, want exact %d", balAfter, balBeforeSim)
	}
}

// API-05 + API-19 (backend): EstimateGas supports creation (to==nil), empty-calldata
// calls to contracts, EOA 0 gas, and context cancellation.
func TestTronBackend_EstimateGasCreationEmptyCalldataAndCancel(t *testing.T) {
	contractAddr := testProcessorAddr(0x82)
	eoaAddr := testProcessorAddr(0x83)
	loopAddr := testProcessorAddr(0x84)
	// Fallback/receive bytecode that runs SSTORE(0, 1) + STOP.
	fallbackCode := []byte{byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x00, byte(vm.SSTORE), byte(vm.STOP)}
	// Slow loop that outlasts a 20ms ctx deadline without exhausting the 30M energy budget.
	loopCode := []byte{
		byte(vm.JUMPDEST),
		byte(vm.PUSH2), 0x04, 0x00, byte(vm.PUSH1), 0x00, byte(vm.SHA3), byte(vm.POP),
		byte(vm.PUSH1), 0x00, byte(vm.JUMP),
	}
	// Simple initcode that returns 1 byte runtime code (0x00).
	initCode := []byte{byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x00, byte(vm.RETURN)}

	b, owner := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
		"create_new_account_fee_in_system_contract": 1_000_000,
	}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
		sdb.SetContract(contractAddr, &contractpb.SmartContract{
			OriginAddress:   owner[:],
			ContractAddress: contractAddr[:],
		})
		sdb.SetCode(contractAddr, fallbackCode)
		sdb.CreateAccount(loopAddr, corepb.AccountType_Contract)
		sdb.SetContract(loopAddr, &contractpb.SmartContract{
			OriginAddress:   owner[:],
			ContractAddress: loopAddr[:],
		})
		sdb.SetCode(loopAddr, loopCode)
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

	// (c) Plain transfer to EOA returns 0 ONLY when value > 0 (even with non-empty calldata),
	// AND validates Java TransferContract rules (value <= 0 rejected per CallArguments.java:104-113
	// -> TransferActuator.java:121-125, self-transfer, insufficient balance, missing owner,
	// new-account creation fee).
	eoaGas, err := b.EstimateGasContext(context.Background(), &owner, &eoaAddr, nil, 100)
	if err != nil || eoaGas != 0 {
		t.Fatalf("EstimateGasContext(EOA) = (%d, %v), want (0, nil)", eoaGas, err)
	}
	eoaWithDataGas, err := b.EstimateGasContext(context.Background(), &owner, &eoaAddr, []byte{0xde, 0xad, 0xbe, 0xef}, 100)
	if err != nil || eoaWithDataGas != 0 {
		t.Fatalf("EstimateGasContext(EOA, data!=nil, value>0) = (%d, %v), want (0, nil)", eoaWithDataGas, err)
	}
	// P1-R3-03: Zero-value EOA transfer MUST reject on both head and historical paths!
	if _, err := b.EstimateGasContext(context.Background(), &owner, &eoaAddr, nil, 0); err == nil || !strings.Contains(err.Error(), "Amount must be greater than 0") {
		t.Fatalf("EstimateGasContext(EOA, value==0) err = %v, want 'Amount must be greater than 0.'", err)
	}
	if _, err := b.EstimateGasAtContext(context.Background(), &owner, &eoaAddr, nil, 0, 0); err == nil || !strings.Contains(err.Error(), "Amount must be greater than 0") {
		t.Fatalf("EstimateGasAtContext(EOA, value==0) err = %v, want 'Amount must be greater than 0.'", err)
	}
	if _, err := b.EstimateGasContext(context.Background(), &owner, &eoaAddr, []byte{0xde, 0xad, 0xbe, 0xef}, 0); err == nil {
		t.Fatal("EstimateGasContext(EOA, data!=nil, value==0) expected contract validation error")
	}
	if _, err := b.EstimateGasContext(context.Background(), &owner, &owner, nil, 100); err == nil {
		t.Fatal("EstimateGasContext(self-transfer) expected error")
	}
	if _, err := b.EstimateGasContext(context.Background(), &owner, &owner, nil, 0); err == nil {
		t.Fatal("EstimateGasContext(self-transfer, value==0) expected error")
	}
	if _, err := b.EstimateGasAtContext(context.Background(), &owner, &owner, nil, 100, 0); err == nil {
		t.Fatal("EstimateGasAtContext(self-transfer) expected error")
	}
	if _, err := b.EstimateGasContext(context.Background(), &owner, &eoaAddr, nil, 200_000_000_000); err == nil {
		t.Fatal("EstimateGasContext(insufficient balance) expected error")
	}
	if _, err := b.EstimateGasAtContext(context.Background(), &owner, &eoaAddr, nil, 200_000_000_000, 0); err == nil {
		t.Fatal("EstimateGasAtContext(insufficient balance) expected error")
	}
	missingOwner := testProcessorAddr(0xf1)
	if _, err := b.EstimateGasContext(context.Background(), &missingOwner, &eoaAddr, nil, 100); err == nil {
		t.Fatal("EstimateGasContext(missing sender) expected error")
	}
	if _, err := b.EstimateGasContext(context.Background(), &missingOwner, &eoaAddr, nil, 0); err == nil {
		t.Fatal("EstimateGasContext(missing sender, value==0) expected error")
	}
	uncreatedTo := testProcessorAddr(0xf2)
	if _, err := b.EstimateGasContext(context.Background(), &owner, &uncreatedTo, nil, 100_000_000_000); err == nil {
		t.Fatal("EstimateGasContext(exact balance without new-account fee) expected error")
	}
	if _, err := b.EstimateGasAtContext(context.Background(), &owner, &uncreatedTo, nil, 100_000_000_000, 0); err == nil {
		t.Fatal("EstimateGasAtContext(exact balance without new-account fee) expected error")
	}

	// (d) API-19: Canceled ctx returns context.Canceled immediately, and an active
	// ctx deadline aborts TVM mid-execution before constantCallTimeout expires.
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := b.CallContext(canceled, &owner, &contractAddr, nil, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("CallContext(canceled) err = %v, want context.Canceled", err)
	}
	if _, err := b.EstimateGasContext(canceled, &owner, &contractAddr, nil, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("EstimateGasContext(canceled) err = %v, want context.Canceled", err)
	}
	b.constantCallTimeout = 5 * time.Second
	timeoutCtx, timeoutCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer timeoutCancel()
	start := time.Now()
	_, timeoutErr := b.CallContext(timeoutCtx, &owner, &loopAddr, nil, 0)
	elapsed := time.Since(start)
	if !errors.Is(timeoutErr, context.DeadlineExceeded) {
		t.Fatalf("CallContext(mid-execution deadline) err = %v, want context.DeadlineExceeded", timeoutErr)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("CallContext(20ms deadline) took %v, did not abort mid-execution", elapsed)
	}
	estTimeoutCtx, estTimeoutCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer estTimeoutCancel()
	estStart := time.Now()
	_, estTimeoutErr := b.EstimateGasContext(estTimeoutCtx, &owner, &loopAddr, nil, 0)
	if !errors.Is(estTimeoutErr, context.DeadlineExceeded) {
		t.Fatalf("EstimateGasContext(mid-execution deadline) err = %v, want context.DeadlineExceeded", estTimeoutErr)
	}
	if time.Since(estStart) > 2*time.Second {
		t.Fatalf("EstimateGasContext(20ms deadline) took %v, did not abort mid-execution", time.Since(estStart))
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
	b, owner := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
		"create_new_account_fee_in_system_contract": 1_000_000,
	}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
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

	inlineOnlyContract := testProcessorAddr(0x8d)
	corruptABIContract := testProcessorAddr(0x8f)
	b, owner := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
		"create_new_account_fee_in_system_contract": 1_000_000,
	}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		// Dedicated AbiStore contract (matches java-tron AbiStore / Wallet.java:3165-3171).
		sdb.CreateAccount(constContract, corepb.AccountType_Contract)
		sdb.SetContract(constContract, &contractpb.SmartContract{
			OriginAddress:   owner[:],
			ContractAddress: constContract[:],
		})
		if err := sdb.WriteContractABI(constContract, abi); err != nil {
			t.Fatalf("WriteContractABI: %v", err)
		}
		sdb.SetCode(constContract, code)

		// Inline-ABI-only contract (no dedicated AbiStore entry): Java treats absent AbiStore as empty ABI (non-constant).
		sdb.CreateAccount(inlineOnlyContract, corepb.AccountType_Contract)
		sdb.SetContract(inlineOnlyContract, &contractpb.SmartContract{
			OriginAddress:   owner[:],
			ContractAddress: inlineOnlyContract[:],
			Abi:             abi,
		})
		sdb.SetCode(inlineOnlyContract, code)

		// Corrupt dedicated AbiStore row: must fail closed with ABI decode error.
		sdb.CreateAccount(corruptABIContract, corepb.AccountType_Contract)
		sdb.SetContract(corruptABIContract, &contractpb.SmartContract{
			OriginAddress:   owner[:],
			ContractAddress: corruptABIContract[:],
		})
		if err := sdb.SetAccountKV(corruptABIContract, kvdomains.ContractABI, []byte("abi"), []byte{0xff, 0xff, 0xff}); err != nil {
			t.Fatalf("SetAccountKV corrupt abi: %v", err)
		}
		sdb.SetCode(corruptABIContract, code)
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

	// (d) Inline-ABI-only contract (absent from dedicated AbiStore) is treated as non-constant
	// (no simulation even for `badView` which would REVERT!).
	txInline, simInline, err := b.BuildTriggerContractTransaction(owner, inlineOnlyContract, badViewSel, 1_000_000, 0)
	if err != nil || txInline == nil || simInline != nil {
		t.Fatalf("inline-only ABI BuildTriggerContractTransaction = (%v, %+v, %v), want (tx, nil, nil)", txInline != nil, simInline, err)
	}

	// (e) Corrupt dedicated AbiStore row fails closed with ABI decode error.
	if _, _, err := b.BuildTriggerContractTransaction(owner, corruptABIContract, getValSel, 1_000_000, 0); err == nil || !strings.Contains(err.Error(), "abi") {
		t.Fatalf("corrupt dedicated ABI row err = %v, want abi decode error", err)
	}
}

// API-29: Exact java-tron Wallet.estimateEnergy SUN fee-limit search (2x probe + 1 TRX
// precision binary search + final retry), dp.MaxFeeLimit ceiling, fatal probe error
// propagation, and deployment estimation.
func TestTronBackend_EstimateEnergyGasleftProbeSearch(t *testing.T) {
	exact100Addr := testProcessorAddr(0x87)
	gasleftAddr := testProcessorAddr(0x88)

	// Exact 100-energy contract: 20x (PUSH1 0x01 [3] + POP [2]) + STOP [0] = 100 energy.
	// Java differential oracle (energyFee=420, maxFeeLimit=15e9):
	//   low = 420 * 100 = 42_000 SUN
	//   twoTimes = 84_000 SUN (< maxFeeLimit) -> succeeds -> high = 84_000
	//   high - low = 42_000 <= 1_000_000 -> loop skipped -> retry(84_000) -> ceil(84_000/420) = 200!
	exact100Code := make([]byte, 0, 61)
	for i := 0; i < 20; i++ {
		exact100Code = append(exact100Code, byte(vm.PUSH1), 0x01, byte(vm.POP))
	}
	exact100Code = append(exact100Code, byte(vm.STOP))

	// Gasleft-gated contract: requires gasleft() > 50_000 (0xc350), else REVERTs!
	gasleftCode := []byte{
		byte(vm.PUSH2), 0xc3, 0x50, // pc 0..2
		byte(vm.GAS),         // pc 3
		byte(vm.GT),          // pc 4: GAS > 50000
		byte(vm.PUSH1), 0x0d, // pc 5..6
		byte(vm.JUMPI),       // pc 7
		byte(vm.PUSH1), 0x00, // pc 8..9
		byte(vm.PUSH1), 0x00, // pc 10..11
		byte(vm.REVERT),   // pc 12
		byte(vm.JUMPDEST), // pc 13 (0x0d)
		byte(vm.STOP),     // pc 14
	}

	b, owner := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
		"energy_fee":    420,
		"max_fee_limit": 15_000_000_000,
	}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		for _, pair := range []struct {
			addr tcommon.Address
			code []byte
		}{
			{exact100Addr, exact100Code},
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

	// (a) Exact Java differential check: EnergyUsed=100, energyFee=420 -> EstimateEnergy MUST return 200 (NOT 100!).
	firstRes, err := b.TriggerConstantContract(owner, exact100Addr, nil, 1_000_000)
	if err != nil {
		t.Fatalf("TriggerConstantContract(exact100): %v", err)
	}
	if firstRes.EnergyUsed != 100 {
		t.Fatalf("exact100 contract EnergyUsed = %d, want 100", firstRes.EnergyUsed)
	}
	exactEst, err := b.EstimateEnergy(owner, exact100Addr, nil)
	if err != nil {
		t.Fatalf("EstimateEnergy(exact100): %v", err)
	}
	if exactEst != 200 {
		t.Fatalf("EstimateEnergy(exact100, fee=420) = %d, want exact Java result 200", exactEst)
	}

	// (b) gasleft() > 50000 contract: binary search in SUN converges within 1 TRX (2381 energy) above threshold.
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
		if est <= 50_000 || est > 50_000+2500 {
			t.Fatalf("EstimateEnergy(%s, gasleft) = %d, want in (50000, 52500] (1-TRX SUN precision)", tc.name, est)
		}
		if _, err := b.TriggerConstantContract(owner, gasleftAddr, nil, est); err != nil {
			t.Fatalf("gasleft contract failed when executed at estimated energy %d: %v", est, err)
		}
	}

	// (c) Deployment estimation (zero contractAddr + initcode) works identically to Java Wallet.java:3310.
	initCode := []byte{byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x00, byte(vm.RETURN)}
	deployEst, err := b.EstimateEnergyWithOptions(owner, tcommon.Address{}, initCode, tronapi.ContractCallOptions{})
	if err != nil || deployEst <= 0 {
		t.Fatalf("EstimateEnergyWithOptions(deploy) = (%d, %v), want >0", deployEst, err)
	}

	// (d) Dynamic-property MaxFeeLimit ceiling is strictly enforced (never raised to 30M floor).
	cappedB, cappedOwner := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
		"energy_fee":    420,
		"max_fee_limit": 420 * 50, // 50 energy max ceiling (< 100 energy needed!)
	}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		sdb.CreateAccount(exact100Addr, corepb.AccountType_Contract)
		sdb.SetContract(exact100Addr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: exact100Addr[:]})
		sdb.SetCode(exact100Addr, exact100Code)
	})
	if _, err := cappedB.EstimateEnergy(cappedOwner, exact100Addr, nil); !errors.Is(err, vm.ErrOutOfEnergy) {
		t.Fatalf("capped MaxFeeLimit EstimateEnergy err = %v, want vm.ErrOutOfEnergy", err)
	}

	// (e) Fatal non-TVM probe error (DB read failure on probe #2) MUST propagate immediately,
	// never being swallowed as insufficient energy!
	mem := ethrawdb.NewMemoryDatabase()
	intercept := &auditInterceptKV{Database: mem}
	sdb := state.NewDatabase(intercept)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts:  []params.GenesisAccount{{Address: owner, Balance: 100_000_000_000}},
		Witnesses: []params.GenesisWitness{{Address: testProcessorAddr(2), VoteCount: 100}},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts": 1,
			"energy_fee":                  420,
			"max_fee_limit":               15_000_000_000,
		},
	}
	_, gHash, err := SetupGenesisBlock(intercept, genesis)
	if err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	gRoot := rawdb.ReadGenesisStateRoot(intercept)
	st, err := state.New(gRoot, sdb)
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	// Prepend SLOAD(0); POP to gasleftCode so every probe performs an exact
	// ContractStorage DB read from its fresh baseState.Copy(); inject a fatal
	// DB I/O error strictly on Probe 2 (read #2) after Probe 1 succeeds!
	faultGasleftCode := append([]byte{byte(vm.PUSH1), 0x00, byte(vm.SLOAD), byte(vm.POP)}, gasleftCode...)
	// Adjust JUMPI target offset (gasleftCode[6] == 0x0d) by +4 bytes for the prepended SLOAD(0); POP.
	faultGasleftCode[4+6] += 4
	st.CreateAccount(gasleftAddr, corepb.AccountType_Contract)
	st.SetContract(gasleftAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: gasleftAddr[:]})
	st.SetCode(gasleftAddr, faultGasleftCode)
	st.SetState(gasleftAddr, tcommon.Hash{}, tcommon.BytesToHash([]byte{0x01}))
	newRoot, err := commitGenesisFixture(t, intercept, st)
	if err != nil {
		t.Fatalf("commitGenesisFixture: %v", err)
	}
	rawdb.WriteGenesisStateRoot(intercept, newRoot)
	rawdb.WriteBlockStateRoot(intercept, gHash, newRoot)
	bcFault, err := NewBlockChain(intercept, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer bcFault.Close()
	faultBackend := NewTronBackend(bcFault, nil)

	sentinelDBErr := errors.New("injected probe state DB I/O failure")
	var storageReads atomic.Int64
	intercept.onGet = func(key []byte, fam rawdb.PhysicalKeyFamily) error {
		if fam == rawdb.PhysicalKeyFamilyKVLatest {
			addr, _, dom, _, ok := rawdb.DecodeStateKVLatestKey(key)
			if ok && addr == gasleftAddr && dom == kvdomains.ContractStorage {
				// Probe 1 succeeds (read #1); fail strictly on Probe 2 (read #2)!
				if storageReads.Add(1) == 2 {
					return sentinelDBErr
				}
			}
		}
		return nil
	}
	_, probeErr := faultBackend.EstimateEnergy(owner, gasleftAddr, nil)
	if !errors.Is(probeErr, sentinelDBErr) {
		t.Fatalf("fatal probe DB error swallowed or altered: got %v, want %v (storageReads=%d)", probeErr, sentinelDBErr, storageReads.Load())
	}
	if storageReads.Load() != 2 {
		t.Fatalf("expected immediate abort on Probe 2 storage error, got %d reads", storageReads.Load())
	}
}

// API-31: ExecutionRevertError returns ErrorCode() == 3, Java message "REVERT opcode executed",
// ErrorData() == "0x..." (including "0x" for empty REVERT), and omits data on non-REVERT empty errors.
func TestTronBackend_ExecutionRevertError(t *testing.T) {
	strRevertAddr := testProcessorAddr(0x89)
	customRevertAddr := testProcessorAddr(0x8a)
	emptyRevertAddr := testProcessorAddr(0x8b)
	invalidOpAddr := testProcessorAddr(0x8c)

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

	strCode := []byte{
		byte(vm.PUSH1), byte(len(errPayload)),
		byte(vm.PUSH1), 12,
		byte(vm.PUSH1), 0x00,
		byte(vm.CODECOPY),
		byte(vm.PUSH1), byte(len(errPayload)),
		byte(vm.PUSH1), 0x00,
		byte(vm.REVERT),
	}
	strCode = append(strCode, errPayload...)

	customPayload := []byte{0xde, 0xad, 0xbe, 0xef}
	customCode := []byte{
		byte(vm.PUSH4), 0xde, 0xad, 0xbe, 0xef,
		byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.PUSH1), 0x04, byte(vm.PUSH1), 0x1c, byte(vm.REVERT),
	}
	emptyRevertCode := []byte{byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.REVERT)}
	invalidOpCode := []byte{0xfe}

	b, owner := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
		"create_new_account_fee_in_system_contract": 1_000_000,
	}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		for _, pair := range []struct {
			addr tcommon.Address
			code []byte
		}{
			{strRevertAddr, strCode},
			{customRevertAddr, customCode},
			{emptyRevertAddr, emptyRevertCode},
			{invalidOpAddr, invalidOpCode},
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

	checkRevert := func(t *testing.T, label string, err error, wantExactMsg, wantData string) {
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
			t.Fatalf("%s: ErrorData() = %#v, want %q", label, revErr.ErrorData(), wantData)
		}
		if revErr.Error() != wantExactMsg {
			t.Fatalf("%s: Error() = %q, want %q", label, revErr.Error(), wantExactMsg)
		}
	}

	_, err := b.CallContext(context.Background(), &owner, &strRevertAddr, nil, 0)
	checkRevert(t, "CallContext(Error(boom))", err, "REVERT opcode executed: boom", wantStrData)
	_, err = b.CallAtContext(context.Background(), &owner, &strRevertAddr, nil, 0, 0)
	checkRevert(t, "CallAtContext(Error(boom))", err, "REVERT opcode executed: boom", wantStrData)
	_, err = b.EstimateGasContext(context.Background(), &owner, &strRevertAddr, nil, 0)
	checkRevert(t, "EstimateGasContext(Error(boom))", err, "REVERT opcode executed: boom", wantStrData)
	_, err = b.EstimateGasAtContext(context.Background(), &owner, &strRevertAddr, nil, 0, 0)
	checkRevert(t, "EstimateGasAtContext(Error(boom))", err, "REVERT opcode executed: boom", wantStrData)

	_, err = b.CallContext(context.Background(), &owner, &customRevertAddr, nil, 0)
	checkRevert(t, "CallContext(custom)", err, "REVERT opcode executed", wantCustomData)

	// Empty REVERT MUST emit ErrorData() == "0x" (never nil!), matching java-tron ByteArray.toJsonHex(new byte[0]).
	_, err = b.CallContext(context.Background(), &owner, &emptyRevertAddr, nil, 0)
	checkRevert(t, "CallContext(empty REVERT)", err, "REVERT opcode executed", "0x")
	_, err = b.EstimateGasContext(context.Background(), &owner, &emptyRevertAddr, nil, 0)
	checkRevert(t, "EstimateGasContext(empty REVERT)", err, "REVERT opcode executed", "0x")

	// Non-REVERT VM error with no return data must NOT emit code 3 or non-nil data.
	_, err = b.CallContext(context.Background(), &owner, &invalidOpAddr, nil, 0)
	if err == nil {
		t.Fatal("CallContext(INVALID) expected error")
	}
	var revErr *ExecutionRevertError
	if errors.As(err, &revErr) {
		t.Fatalf("CallContext(INVALID) unexpectedly wrapped in ExecutionRevertError: %+v", revErr)
	}
}

// API-34 + API-43: Hot and cold eth_getLogs populate BlockTimestamp end-to-end, wire-identity
// hot log scan matches full ReadBlockStrict scan, and cold timestamp resolution fails closed on
// missing, corrupt, mismatched, or canceled reads.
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
	_ = rawdb.WriteBlockEncoded(bc.db, blk1, origWire)

	// 3. End-to-end cold-history GetLogsContext through cold event-log reader populates BlockTimestamp.
	emitter20 := emitter[1:]
	coldRow := rawdb.EventLog{
		BlockNum:  1,
		TxIndex:   0,
		LogIndex:  0,
		BlockHash: blk1.Hash(),
		TxHash:    txHash,
		Address:   tcommon.BytesToAddress(emitter20),
		Log: &corepb.TransactionInfo_Log{
			Address: emitter20,
			Topics:  [][]byte{topic0[:]},
			Data:    []byte{0xde, 0xad},
		},
	}
	bc.ChainDB().SetEventLogReader(fakeColdEventLogReader{
		covered: true,
		rows:    []rawdb.EventLog{coldRow},
	})
	from, to := uint64(1), uint64(1)
	coldLogs, err := b.GetLogsContext(context.Background(), jsonrpc.LogFilter{
		FromBlock: &from,
		ToBlock:   &to,
		Addresses: []tcommon.Address{emitter},
	})
	if err != nil || len(coldLogs) != 1 {
		t.Fatalf("end-to-end cold GetLogsContext = (%+v, %v), want 1 log", coldLogs, err)
	}
	if coldLogs[0].BlockTimestamp != wantTSHex {
		t.Fatalf("end-to-end cold GetLogsContext BlockTimestamp = %q, want %q", coldLogs[0].BlockTimestamp, wantTSHex)
	}
	if est := estimateRPCLogJSONBytes(coldLogs[0]); est < 160+len(wantTSHex) {
		t.Fatalf("estimateRPCLogJSONBytes = %d, unexpectedly small", est)
	}

	// 4. Cold timestamp failure paths MUST propagate errors (never silently emit "").
	// (4a) Canceled context.
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	memoCancel := coldEventLogHexMemo{db: bc.chaindb}
	if _, err := memoCancel.toRPCLogContext(canceled, coldRow); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled cold timestamp err = %v, want context.Canceled", err)
	}
	// (4b) Block hash mismatch between event row and stored block header.
	wrongHashRow := coldRow
	wrongHashRow.BlockHash = tcommon.Hash{0x99}
	memoHash := coldEventLogHexMemo{db: bc.chaindb}
	if _, err := memoHash.toRPCLogContext(context.Background(), wrongHashRow); err == nil || !strings.Contains(err.Error(), "hash mismatch") {
		t.Fatalf("mismatched hash cold timestamp err = %v, want hash mismatch", err)
	}
	// (4c) Missing cold block header.
	missingRow := coldRow
	missingRow.BlockNum = 999
	memoMissing := coldEventLogHexMemo{db: bc.chaindb}
	if _, err := memoMissing.toRPCLogContext(context.Background(), missingRow); err == nil || !strings.Contains(err.Error(), "block not found") {
		t.Fatalf("missing block cold timestamp err = %v, want block not found", err)
	}
	// (4d) Corrupt raw block bytes in DB (using rawdb.WriteBlockEncoded, no raw prefix literal).
	corruptMem := ethrawdb.NewMemoryDatabase()
	if err := rawdb.WriteBlockEncoded(corruptMem, blk1, []byte{0xff, 0xff, 0xff}); err != nil {
		t.Fatalf("WriteBlockEncoded corrupt: %v", err)
	}
	memoCorrupt := coldEventLogHexMemo{db: rawdb.NewChainDB(corruptMem, nil)}
	if _, err := memoCorrupt.toRPCLogContext(context.Background(), coldRow); err == nil {
		t.Fatal("corrupt block raw bytes expected decode error, got nil")
	}
	// (4e) All-zero row.BlockHash MUST fail closed (never bypass header-hash check).
	zeroHashRow := coldRow
	zeroHashRow.BlockHash = tcommon.Hash{}
	memoZeroHash := coldEventLogHexMemo{db: bc.chaindb}
	if _, err := memoZeroHash.toRPCLogContext(context.Background(), zeroHashRow); err == nil || !strings.Contains(err.Error(), "missing block hash") {
		t.Fatalf("all-zero cold BlockHash err = %v, want missing block hash error", err)
	}
	// (4f) Warm-memo cached timestamp MUST still observe canceled ctx!
	memoWarm := coldEventLogHexMemo{db: bc.chaindb}
	if _, err := memoWarm.toRPCLogContext(context.Background(), coldRow); err != nil {
		t.Fatalf("warm memo seed row: %v", err)
	}
	if _, err := memoWarm.toRPCLogContext(canceled, coldRow); !errors.Is(err, context.Canceled) {
		t.Fatalf("warm memo canceled ctx err = %v, want context.Canceled", err)
	}
}

// API-42: TraceResolvedTransactionContext skips duplicate tx-index lookup and containing-block
// body decode compared to TraceTransactionContext.
func TestTronBackend_TraceResolvedTransactionAvoidsDuplicateLookup(t *testing.T) {
	mem := ethrawdb.NewMemoryDatabase()
	counted := &auditInterceptKV{Database: mem}
	sdb := state.NewDatabase(counted)
	owner := testProcessorAddr(1)
	witness := testProcessorAddr(2)
	contractAddr := testProcessorAddr(0x91)
	code := []byte{byte(vm.PUSH1), 0x42, byte(vm.PUSH1), 0x00, byte(vm.MSTORE), byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN)}

	histCfg := *params.MainnetChainConfig
	histCfg.HistoryEnabled = true
	genesis := &params.Genesis{
		Config:    &histCfg,
		Timestamp: 0,
		Accounts:  []params.GenesisAccount{{Address: owner, Balance: 100_000_000_000}},
		Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts": 1,
			"energy_fee":                  420,
			"max_fee_limit":               15_000_000_000,
		},
	}
	_, gHash, err := SetupGenesisBlock(counted, genesis)
	if err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	gRoot := rawdb.ReadGenesisStateRoot(counted)
	st, err := state.New(gRoot, sdb)
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	st.CreateAccount(contractAddr, corepb.AccountType_Contract)
	st.SetContract(contractAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: contractAddr[:]})
	st.SetCode(contractAddr, code)
	newRoot, err := commitGenesisFixture(t, counted, st)
	if err != nil {
		t.Fatalf("commitGenesisFixture: %v", err)
	}
	rawdb.WriteGenesisStateRoot(counted, newRoot)
	rawdb.WriteBlockStateRoot(counted, gHash, newRoot)
	bc, err := NewBlockChain(counted, sdb, &histCfg)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer bc.Close()
	b := NewTronBackend(bc, nil)

	tvmTx := makeAnyContractTx(t, corepb.Transaction_Contract_TriggerSmartContract, &contractpb.TriggerSmartContract{
		OwnerAddress:    owner[:],
		ContractAddress: contractAddr[:],
	}, 3000, 60_000)
	tvmTx.RawData.FeeLimit = 10_000_000
	tvmTx.Ret = []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}}
	// Include 50 transactions in blk1 (TVM tx at index 0 + 49 transfers) so full block-body
	// protobuf decoding produces a clear, measurable allocation/read gap vs TraceResolvedTransactionContext.
	txs := make([]*corepb.Transaction, 50)
	txs[0] = tvmTx
	for i := 1; i < len(txs); i++ {
		txs[i] = makeAnyContractTx(t, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
			OwnerAddress: owner[:],
			ToAddress:    witness[:],
			Amount:       int64(i),
		}, 3000+int64(i), 60_000)
	}
	blk1 := makeSignedBlockForAuditTest(t, 1, 3000, bc.CurrentBlock().Hash(), witness, txs...)
	if err := bc.InsertBlock(blk1); err != nil {
		t.Fatalf("InsertBlock(1): %v", err)
	}
	txHash := types.NewTransactionFromPB(tvmTx).Hash()
	tracerName := "callTracer"
	cfg := &tracers.TraceConfig{Tracer: &tracerName}

	// Warm caches (e.g. solidified header cache) before measuring both paths fairly.
	if _, err := b.TraceTransactionContext(context.Background(), txHash, cfg); err != nil {
		t.Fatalf("warm TraceTransactionContext: %v", err)
	}

	counted.resetCounts()
	resUnres, err := b.TraceTransactionContext(context.Background(), txHash, cfg)
	if err != nil {
		t.Fatalf("TraceTransactionContext: %v", err)
	}
	unresTxIdxReads := counted.count(rawdb.PhysicalKeyFamilyTransactionIndex)
	unresBlockReads := counted.count(rawdb.PhysicalKeyFamilyBlockBody)

	counted.resetCounts()
	resResolved, err := b.TraceResolvedTransactionContext(context.Background(), txHash, blk1, 0, cfg)
	if err != nil {
		t.Fatalf("TraceResolvedTransactionContext: %v", err)
	}
	resolvedTxIdxReads := counted.count(rawdb.PhysicalKeyFamilyTransactionIndex)
	resolvedBlockReads := counted.count(rawdb.PhysicalKeyFamilyBlockBody)

	if unresTxIdxReads == 0 || resolvedTxIdxReads != 0 {
		t.Fatalf("tx-index reads: TraceTransaction=%d TraceResolved=%d, want (>0, 0)", unresTxIdxReads, resolvedTxIdxReads)
	}
	if resolvedBlockReads >= unresBlockReads {
		t.Fatalf("block-body reads: TraceResolved=%d not fewer than TraceTransaction=%d", resolvedBlockReads, unresBlockReads)
	}
	// Verify skipped 50-tx protobuf block-body decode saves substantial allocations.
	unresAllocs := testing.AllocsPerRun(5, func() {
		if _, err := b.TraceTransactionContext(context.Background(), txHash, cfg); err != nil {
			t.Fatalf("TraceTransactionContext alloc check: %v", err)
		}
	})
	resolvedAllocs := testing.AllocsPerRun(5, func() {
		if _, err := b.TraceResolvedTransactionContext(context.Background(), txHash, blk1, 0, cfg); err != nil {
			t.Fatalf("TraceResolvedTransactionContext alloc check: %v", err)
		}
	})
	if resolvedAllocs >= unresAllocs {
		t.Fatalf("allocs/run: TraceResolved=%.1f not lower than TraceTransaction=%.1f (50-tx body decode not skipped?)", resolvedAllocs, unresAllocs)
	}
	j1, _ := json.Marshal(resUnres)
	j2, _ := json.Marshal(resResolved)
	if !bytes.Equal(j1, j2) {
		t.Fatalf("trace output mismatch:\nunres:    %s\nresolved: %s", j1, j2)
	}
}

// P1-02 + P1-R3-01 + P2-02: headBlockAndStateRootStrict fails closed during persistent odd
// HeadStateSeq, Pebble MVCC openPinnedHeadSession pins a consistent block-1 snapshot (both
// state AND block/DP recovery view) while block 2 advances concurrently without blocking on
// chainmu, and GetAccount / GetAccountById / GetAccountAt(head) / GetAccountByIdAt(head)
// propagate injected DB errors instead of returning "account not found".
func TestTronBackend_Round3HeadConsistencyAndPinnedSnapshots(t *testing.T) {
	// 1. Real Pebble MVCC concurrent head advancement test (P1-R3-01).
	pb, witness, recipient := newPebbleArchiveBackend(t)
	pbc := pb.chain
	accountID := []byte("alice-r4-id")

	// Block 1 (ts = 3000): create recipient via transfer (balance = 1000) and set AccountId
	// (consuming real FreeNetUsage > 0 at slot 1).
	transferTx1 := makeAnyContractTx(t, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
		OwnerAddress: witness[:],
		ToAddress:    recipient[:],
		Amount:       1000,
	}, 3000, 60_000)
	setIDTx1 := makeAnyContractTx(t, corepb.Transaction_Contract_SetAccountIdContract, &contractpb.SetAccountIdContract{
		OwnerAddress: recipient[:],
		AccountId:    accountID,
	}, 3000, 60_000)
	blk1 := makeSignedBlockForAuditTest(t, 1, 3000, pbc.CurrentBlock().Hash(), witness, transferTx1, setIDTx1)
	if err := pbc.InsertBlock(blk1); err != nil {
		t.Fatalf("pebble InsertBlock(1): %v", err)
	}

	// Persistent odd HeadStateSeq must fail closed rather than returning a torn head/root pair.
	pbc.beginHeadStateTransition()
	blkOdd, rootOdd, errOdd := pb.headBlockAndStateRootStrict()
	pbc.endHeadStateTransition()
	if errOdd == nil || blkOdd != nil || rootOdd != (tcommon.Hash{}) {
		t.Fatalf("headBlockAndStateRootStrict during persistent odd seq = (%v, %x, %v), want error", blkOdd != nil, rootOdd, errOdd)
	}

	// Open a pinned head session at block 1. On Pebble MVCC this MUST NOT hold chainmu, so
	// inserting block 2 while s1 stays open completes without blocking and s1 remains pinned
	// to block 1's state + block 1's timestamp/DP!
	s1, err := pb.openPinnedHeadSession(context.Background())
	if err != nil {
		t.Fatalf("openPinnedHeadSession at block 1: %v", err)
	}
	defer s1.Close()
	if s1.headBlock == nil || s1.headBlock.Number() != 1 || s1.headRoot == (tcommon.Hash{}) || s1.kv == nil || s1.reader != nil {
		t.Fatalf("unexpected Pebble pinned head session: block=%v root=%x kv=%v reader=%v", s1.headBlock, s1.headRoot, s1.kv != nil, s1.reader != nil)
	}

	// Advance canonical head past a full 24h recovery window (block 2 empty block to advance
	// block timestamp, then block 3 transferring +2000 TRX to recipient) while s1 is STILL OPEN!
	ts2 := int64(3000 + 30_000*3000)
	blk2 := makeSignedBlockForAuditTest(t, 2, ts2, blk1.Hash(), witness)
	if err := pbc.InsertBlock(blk2); err != nil {
		t.Fatalf("pebble InsertBlock(2) while s1 pinned: %v", err)
	}
	ts3 := ts2 + 3000
	transferTx3 := makeAnyContractTx(t, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
		OwnerAddress: witness[:],
		ToAddress:    recipient[:],
		Amount:       2000,
	}, ts3, ts3+60_000)
	blk3 := makeSignedBlockForAuditTest(t, 3, ts3, blk2.Hash(), witness, transferTx3)
	if err := pbc.InsertBlock(blk3); err != nil {
		t.Fatalf("pebble InsertBlock(3) while s1 pinned: %v", err)
	}
	if cur := pbc.CurrentBlock().Number(); cur != 3 {
		t.Fatalf("head = %d, want 3 after concurrent InsertBlock", cur)
	}

	// Reading through s1 (still open!) MUST see block 1's consistent balance (1000) AND
	// block 1's non-decayed FreeNetUsage (> 0) — NEVER mixing block 3's state or DP!
	accAtS1, err := pb.getAccountInHeadSession(recipient, s1, "pinned head test")
	if err != nil || accAtS1 == nil {
		t.Fatalf("getAccountInHeadSession(s1): (%v, %v)", accAtS1, err)
	}
	if accAtS1.Balance() != 1000 || accAtS1.FreeNetUsage() <= 0 {
		t.Fatalf("pinned s1 account = (bal=%d, freeNet=%d), want (1000, >0) from block 1", accAtS1.Balance(), accAtS1.FreeNetUsage())
	}

	// Meanwhile live head calls (GetAccount, GetAccountById, GetAccountAt(3), GetAccountByIdAt(3))
	// MUST observe block 3's balance (3000) AND full-window decayed FreeNetUsage (0).
	accHead, err := pb.GetAccount(recipient)
	if err != nil || accHead == nil || accHead.Balance() != 3000 || accHead.FreeNetUsage() != 0 {
		t.Fatalf("live GetAccount at head=3 = (%+v, %v), want bal=3000 freeNet=0", accHead, err)
	}
	accByIDHead, err := pb.GetAccountById(accountID)
	if err != nil || accByIDHead == nil || accByIDHead.Balance() != 3000 || accByIDHead.FreeNetUsage() != 0 {
		t.Fatalf("live GetAccountById at head=3 = (%+v, %v), want bal=3000 freeNet=0", accByIDHead, err)
	}
	accAt3, err := pb.GetAccountAt(recipient, 3)
	if err != nil || accAt3 == nil || accAt3.Balance() != 3000 || accAt3.FreeNetUsage() != 0 {
		t.Fatalf("GetAccountAt(head=3) = (%+v, %v), want bal=3000 freeNet=0", accAt3, err)
	}
	accByIDAt3, err := pb.GetAccountByIdAt(accountID, 3)
	if err != nil || accByIDAt3 == nil || accByIDAt3.Balance() != 3000 || accByIDAt3.FreeNetUsage() != 0 {
		t.Fatalf("GetAccountByIdAt(head=3) = (%+v, %v), want bal=3000 freeNet=0", accByIDAt3, err)
	}

	// 1b. P1-R4-01: Stage uncommitted in-flight block 4 DP mutations into blockbuffer while
	// canonical head remains at block 3 (even HeadStateSeq). On a headDPCache miss, BOTH
	// pinned head sessions AND standalone head DP refreshes MUST ignore in-flight block 4
	// and MUST NOT poison headDPCache with block 4's uncommitted value!
	committedDP, err := pb.headDynamicPropertiesStrict()
	if err != nil {
		t.Fatalf("committed headDynamicPropertiesStrict: %v", err)
	}
	wantCommittedMaxFee := committedDP.MaxFeeLimit()
	const inflightPoisonMaxFee = int64(99_999_999_999)
	if wantCommittedMaxFee == inflightPoisonMaxFee {
		t.Fatalf("unexpected collision with inflightPoisonMaxFee")
	}
	pbc.buffer.BeginBlock(tcommon.Hash{0xaa}, 4)
	defer pbc.buffer.DiscardActive()
	var poisonVal [8]byte
	binary.BigEndian.PutUint64(poisonVal[:], uint64(inflightPoisonMaxFee))
	if err := rawdb.WriteStateKVLatest(pbc.buffer, tcommon.SystemAccountAddress, 0, kvdomains.SystemDynamicProperty, []byte("max_fee_limit"), poisonVal[:]); err != nil {
		t.Fatalf("stage inflight max_fee_limit: %v", err)
	}
	// Sanity check: live unpinned pbc.buffer DOES expose the uncommitted in-flight write!
	if rawBuf, ok, err := rawdb.ReadStateKVLatest(pbc.buffer, tcommon.SystemAccountAddress, 0, kvdomains.SystemDynamicProperty, []byte("max_fee_limit")); err != nil || !ok || int64(binary.BigEndian.Uint64(rawBuf)) != inflightPoisonMaxFee {
		t.Fatalf("sanity check: unpinned buffer max_fee_limit = (%x, %v, %v), want %d", rawBuf, ok, err, inflightPoisonMaxFee)
	}
	// Force headDPCache miss while block 4 is in-flight.
	pb.headDPCache.Store(nil)
	sInflight, err := pb.openPinnedHeadSession(context.Background())
	if err != nil {
		t.Fatalf("openPinnedHeadSession during inflight N+1: %v", err)
	}
	stInflight, err := pb.openStateInSession(sInflight.headRoot, sInflight)
	if err != nil {
		sInflight.Close()
		t.Fatalf("openStateInSession during inflight N+1: %v", err)
	}
	dpInSession, err := pb.loadHeadDynamicPropertiesInSession(stInflight, sInflight)
	sInflight.Close()
	if err != nil {
		t.Fatalf("loadHeadDynamicPropertiesInSession during inflight N+1: %v", err)
	}
	if dpInSession.MaxFeeLimit() != wantCommittedMaxFee {
		t.Fatalf("P1-R4-01 pinned session leaked in-flight max_fee_limit=%d, want committed %d", dpInSession.MaxFeeLimit(), wantCommittedMaxFee)
	}
	// Standalone head refresh on cache miss must also read committed head 3 and never poison headDPCache!
	pb.headDPCache.Store(nil)
	dpStandalone, err := pb.headDynamicPropertiesStrict()
	if err != nil {
		t.Fatalf("headDynamicPropertiesStrict during inflight N+1: %v", err)
	}
	if dpStandalone.MaxFeeLimit() != wantCommittedMaxFee {
		t.Fatalf("P1-R4-01 standalone head DP leaked in-flight max_fee_limit=%d, want committed %d", dpStandalone.MaxFeeLimit(), wantCommittedMaxFee)
	}
	if cached := pb.headDPCache.Load(); cached != nil && cached.dp.MaxFeeLimit() != wantCommittedMaxFee {
		t.Fatalf("P1-R4-01 headDPCache poisoned with in-flight max_fee_limit=%d, want %d", cached.dp.MaxFeeLimit(), wantCommittedMaxFee)
	}
	if _, err := pb.GetAccountResource(recipient); err != nil {
		t.Fatalf("GetAccountResource during inflight N+1: %v", err)
	}
	if _, err := pb.GetAccountNet(recipient); err != nil {
		t.Fatalf("GetAccountNet during inflight N+1: %v", err)
	}
	if _, err := pb.GetBrokerageInfo(witness); err != nil {
		t.Fatalf("GetBrokerageInfo during inflight N+1: %v", err)
	}

	// 2. P1-R3-01 + P2-R4-01: Injected DB read errors on head account lookups AND
	// system-account-only DP hydration MUST propagate (never return nil, nil or silent default DPs).
	mem := ethrawdb.NewMemoryDatabase()
	intercept := &auditInterceptKV{Database: mem}
	sdb := state.NewDatabase(intercept)
	owner := testProcessorAddr(1)
	wAddr := testProcessorAddr(2)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts:  []params.GenesisAccount{{Address: owner, Balance: 100_000_000}},
		Witnesses: []params.GenesisWitness{{Address: wAddr, VoteCount: 100}},
	}
	_, gHash, err := SetupGenesisBlock(intercept, genesis)
	if err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	gRoot := rawdb.ReadGenesisStateRoot(intercept)
	st, err := state.New(gRoot, sdb)
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	st.SetAccountId(owner, string(accountID))
	if err := st.WriteAccountIdIndex(accountID, owner); err != nil {
		t.Fatalf("WriteAccountIdIndex: %v", err)
	}
	newRoot, err := commitGenesisFixture(t, intercept, st)
	if err != nil {
		t.Fatalf("commitGenesisFixture: %v", err)
	}
	rawdb.WriteGenesisStateRoot(intercept, newRoot)
	rawdb.WriteBlockStateRoot(intercept, gHash, newRoot)
	bcErr, err := NewBlockChain(intercept, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer bcErr.Close()
	errBackend := NewTronBackend(bcErr, nil)

	sentinelErr := errors.New("injected head account DB error")
	intercept.onGet = func(_ []byte, fam rawdb.PhysicalKeyFamily) error {
		if fam == rawdb.PhysicalKeyFamilyAccountLatest {
			return sentinelErr
		}
		return nil
	}
	if _, err := errBackend.GetAccount(owner); !errors.Is(err, sentinelErr) {
		t.Fatalf("GetAccount DB error = %v, want %v", err, sentinelErr)
	}
	if _, err := errBackend.GetAccountById(accountID); !errors.Is(err, sentinelErr) {
		t.Fatalf("GetAccountById DB error = %v, want %v", err, sentinelErr)
	}
	if _, err := errBackend.GetAccountAt(owner, 0); !errors.Is(err, sentinelErr) {
		t.Fatalf("GetAccountAt(head) DB error = %v, want %v", err, sentinelErr)
	}
	if _, err := errBackend.GetAccountByIdAt(accountID, 0); !errors.Is(err, sentinelErr) {
		t.Fatalf("GetAccountByIdAt(head) DB error = %v, want %v", err, sentinelErr)
	}

	// 2b. P2-R4-01: System-account-only AccountLatest hydration failure MUST fail closed across
	// DP loaders and head readers (never silently fabricate default DynamicProperties!).
	sysErr := errors.New("injected system-account hydration error")
	sysAcctID := tcommon.SystemAccountAddress.AccountID()
	intercept.onGet = func(key []byte, fam rawdb.PhysicalKeyFamily) error {
		if fam == rawdb.PhysicalKeyFamilyAccountLatest {
			if acctID, ok := rawdb.ParseStateAccountLatestKey(key); ok && acctID == sysAcctID {
				return sysErr
			}
		}
		return nil
	}
	errBackend.headDPCache.Store(nil)
	if _, err := errBackend.headDynamicPropertiesStrict(); !errors.Is(err, sysErr) {
		t.Fatalf("headDynamicPropertiesStrict system-account err = %v, want %v", err, sysErr)
	}
	if _, err := errBackend.GetChainParameters(); !errors.Is(err, sysErr) {
		t.Fatalf("GetChainParameters system-account err = %v, want %v", err, sysErr)
	}
	if _, err := errBackend.GetAccount(owner); !errors.Is(err, sysErr) {
		t.Fatalf("GetAccount system-account DP err = %v, want %v", err, sysErr)
	}
	if _, err := errBackend.GetAccountResource(owner); !errors.Is(err, sysErr) {
		t.Fatalf("GetAccountResource system-account DP err = %v, want %v", err, sysErr)
	}
	if _, err := errBackend.GetAccountNet(owner); !errors.Is(err, sysErr) {
		t.Fatalf("GetAccountNet system-account DP err = %v, want %v", err, sysErr)
	}
	if _, err := errBackend.GetBrokerageInfo(wAddr); !errors.Is(err, sysErr) {
		t.Fatalf("GetBrokerageInfo system-account DP err = %v, want %v", err, sysErr)
	}
	intercept.onGet = nil
}

// P1-04 + P1-R3-04 + P2-03 + P2-06 + P2-R3-03 + P2-R3-07:
//   - Deployment simulation derives per-owner contract address from Keccak256(txHash||owner)[12:]
//     (verified independently without calling the production address helper).
//   - BuildTriggerContractTransactionWithOptionsContext reuses ONE capsule for simulation and return,
//     applying PermissionID AFTER simulation (verified via CREATE child address derived from RootTxID!).
//   - Omitted fee_limit exposes Java's 100M constant energy default; fee_limit > max_fee_limit rejects
//     including when max_fee_limit == 0!
//   - Constant-call REVERT retains outer + succeeded child/grandchild logs while dropping reverted and
//     exceptional (INVALID 0xfe) child logs, preserves logs + CPU deadline when GTRON_TVM_TRACE is set,
//     propagates replay DB errors, and skips replay on CallContext/CallAtContext.
func TestTronBackend_Round3DeployAddressEnergyCapsAndRevertLogs(t *testing.T) {
	owner2 := testProcessorAddr(0x09)
	gasContract := testProcessorAddr(0x95)
	outerRevertAddr := testProcessorAddr(0x96)
	childRevertAddr := testProcessorAddr(0x97)
	childNestedOKAddr := testProcessorAddr(0x98)
	childExceptAddr := testProcessorAddr(0x9e)
	grandchildOKAddr := testProcessorAddr(0x9f)
	grandchildRevertAddr := testProcessorAddr(0xa0)
	createChildAddr := testProcessorAddr(0xa1)
	loopAddr := testProcessorAddr(0xa2)

	// GAS; PUSH1 0; MSTORE; PUSH1 32; PUSH1 0; RETURN
	gasCode := []byte{
		byte(vm.GAS), byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	}
	// Child 1: LOG1(topic=0xbb), REVERT(0, 0)
	childRevertCode := []byte{
		byte(vm.PUSH1), 0xbb, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.LOG1),
		byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.REVERT),
	}
	// Child 2: LOG1(topic=0xdd), INVALID (0xfe exceptional failure — must drop 0xdd!)
	childExceptCode := []byte{
		byte(vm.PUSH1), 0xdd, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.LOG1),
		0xfe,
	}
	// Grandchild OK: LOG1(topic=0xee), STOP
	grandchildOKCode := []byte{
		byte(vm.PUSH1), 0xee, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.LOG1),
		byte(vm.STOP),
	}
	// Grandchild Revert: LOG1(topic=0xff), REVERT(0, 0)
	grandchildRevertCode := []byte{
		byte(vm.PUSH1), 0xff, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.LOG1),
		byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.REVERT),
	}
	// Child 3 (nested OK): LOG1(0xcc), CALL(grandchildRevert), CALL(grandchildOK), STOP
	appendCall := func(dst []byte, target tcommon.Address) []byte {
		dst = append(dst,
			byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00,
			byte(vm.PUSH20),
		)
		dst = append(dst, target[1:]...)
		return append(dst, byte(vm.PUSH2), 0x75, 0x30, byte(vm.CALL), byte(vm.POP)) // 30,000 energy
	}
	childNestedOKCode := []byte{
		byte(vm.PUSH1), 0xcc, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.LOG1),
	}
	childNestedOKCode = appendCall(childNestedOKCode, grandchildRevertAddr)
	childNestedOKCode = appendCall(childNestedOKCode, grandchildOKAddr)
	childNestedOKCode = append(childNestedOKCode, byte(vm.STOP))

	// Outer: LOG1(0xaa), CALL(childRevert), CALL(childExcept), CALL(childNestedOK), REVERT(0, 4)
	outerRevertCode := []byte{
		byte(vm.PUSH1), 0xaa, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.LOG1),
	}
	outerRevertCode = appendCall(outerRevertCode, childRevertAddr)
	outerRevertCode = appendCall(outerRevertCode, childExceptAddr)
	outerRevertCode = appendCall(outerRevertCode, childNestedOKAddr)
	outerRevertCode = append(outerRevertCode, byte(vm.PUSH1), 0x04, byte(vm.PUSH1), 0x00, byte(vm.REVERT))

	// CREATE child contract returning its created 20-byte address (derived from evm.RootTxID || nonce=1).
	// Initcode = 0x60016000f3 (PUSH1 1; PUSH1 0; RETURN) at mem[27..32].
	createChildCode := []byte{
		byte(vm.PUSH5), 0x60, 0x01, 0x60, 0x00, 0xf3,
		byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.PUSH1), 0x05, byte(vm.PUSH1), 0x1b, byte(vm.PUSH1), 0x00, byte(vm.CREATE),
		byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	}
	// Slow loop for GTRON_TVM_TRACE deadline-preservation check.
	loopCode := []byte{
		byte(vm.JUMPDEST),
		byte(vm.PUSH2), 0x04, 0x00, byte(vm.PUSH1), 0x00, byte(vm.SHA3), byte(vm.POP),
		byte(vm.PUSH1), 0x00, byte(vm.JUMP),
	}

	b, owner1 := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
		"energy_fee":    420,
		"max_fee_limit": 15_000_000_000, // 15e9 / 420 == 35_714_285 (< Java's 100_000_000 default!)
	}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		sdb.CreateAccount(owner2, corepb.AccountType_Normal)
		sdb.AddBalance(owner2, 100_000_000_000)
		for _, pair := range []struct {
			addr tcommon.Address
			code []byte
			abi  *contractpb.SmartContract_ABI
		}{
			{gasContract, gasCode, nil},
			{childRevertAddr, childRevertCode, nil},
			{childExceptAddr, childExceptCode, nil},
			{grandchildOKAddr, grandchildOKCode, nil},
			{grandchildRevertAddr, grandchildRevertCode, nil},
			{childNestedOKAddr, childNestedOKCode, nil},
			{outerRevertAddr, outerRevertCode, nil},
			{loopAddr, loopCode, nil},
			{createChildAddr, createChildCode, &contractpb.SmartContract_ABI{
				Entrys: []*contractpb.SmartContract_ABI_Entry{{
					Name:            "createChild",
					Type:            contractpb.SmartContract_ABI_Entry_Function,
					Constant:        true,
					StateMutability: contractpb.SmartContract_ABI_Entry_View,
				}},
			}},
		} {
			sdb.CreateAccount(pair.addr, corepb.AccountType_Contract)
			sdb.SetContract(pair.addr, &contractpb.SmartContract{
				OriginAddress:   owner[:],
				ContractAddress: pair.addr[:],
			})
			if pair.abi != nil {
				if err := sdb.WriteContractABI(pair.addr, pair.abi); err != nil {
					t.Fatalf("WriteContractABI(%x): %v", pair.addr, err)
				}
			}
			sdb.SetCode(pair.addr, pair.code)
		}
	})

	// 1. P1-04 (independent Keccak256 formula): Deployment simulation ADDRESS matches
	// Keccak256(txHash || owner)[12:] and differs across distinct owners.
	independentDeployAddr := func(txHash tcommon.Hash, owner tcommon.Address) []byte {
		buf := make([]byte, 0, len(txHash)+len(owner))
		buf = append(buf, txHash[:]...)
		buf = append(buf, owner[:]...)
		return tcrypto.Keccak256(buf)[12:]
	}
	addrInitCode := []byte{
		byte(vm.ADDRESS), byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	}
	dep1, err := b.TriggerConstantContractWithOptions(owner1, tcommon.Address{}, addrInitCode, tronapi.ContractCallOptions{})
	if err != nil || len(dep1.Result) != 32 || dep1.Transaction == nil {
		t.Fatalf("deploy sim owner1 = (%+v, %v)", dep1, err)
	}
	dep2, err := b.TriggerConstantContractWithOptions(owner2, tcommon.Address{}, addrInitCode, tronapi.ContractCallOptions{})
	if err != nil || len(dep2.Result) != 32 || dep2.Transaction == nil {
		t.Fatalf("deploy sim owner2 = (%+v, %v)", dep2, err)
	}
	gotAddr1 := dep1.Result[12:32]
	gotAddr2 := dep2.Result[12:32]
	wantAddr1 := independentDeployAddr(types.NewTransactionFromPB(dep1.Transaction).Hash(), owner1)
	wantAddr2 := independentDeployAddr(types.NewTransactionFromPB(dep2.Transaction).Hash(), owner2)
	if !bytes.Equal(gotAddr1, wantAddr1) || !bytes.Equal(gotAddr2, wantAddr2) {
		t.Fatalf("deploy ADDRESS mismatch: got1=%x want1=%x, got2=%x want2=%x", gotAddr1, wantAddr1, gotAddr2, wantAddr2)
	}
	if bytes.Equal(gotAddr1, gotAddr2) || bytes.Equal(gotAddr1, make([]byte, 20)) {
		t.Fatalf("deploy addresses must be non-zero and distinct per owner: addr1=%x addr2=%x", gotAddr1, gotAddr2)
	}

	// 1b. P1-R3-04: BuildTriggerContractTransactionWithOptionsContext with constant ABI method
	// and PermissionID=2 shares ONE capsule and applies PermissionID AFTER simulation!
	selector := tcrypto.Keccak256([]byte("createChild()"))[:4]
	builtTx, builtRes, err := b.BuildTriggerContractTransactionWithOptionsContext(
		context.Background(), owner1, createChildAddr, selector, 50_000_000,
		tronapi.ContractCallOptions{PermissionID: 2},
	)
	if err != nil || builtTx == nil || builtRes == nil || len(builtRes.Result) != 32 {
		t.Fatalf("BuildTriggerContractTransactionWithOptionsContext(PermissionID=2) = (%v, %+v, %v)", builtTx, builtRes, err)
	}
	if builtTx.GetRawData().GetContract()[0].GetPermissionId() != 2 {
		t.Fatalf("returned tx PermissionId = %d, want 2", builtTx.GetRawData().GetContract()[0].GetPermissionId())
	}
	txNoPerm := proto.Clone(builtTx).(*corepb.Transaction)
	txNoPerm.RawData.Contract[0].PermissionId = 0
	hashWithPerm := types.NewTransactionFromPB(builtTx).Hash()
	hashWithoutPerm := types.NewTransactionFromPB(txNoPerm).Hash()
	if hashWithPerm == hashWithoutPerm {
		t.Fatal("expected PermissionId=2 to alter transaction hash")
	}
	var nonce0 [8]byte
	wantChildFromPrePerm := tcrypto.Keccak256(append(append([]byte(nil), hashWithoutPerm[:]...), nonce0[:]...))[12:]
	if !bytes.Equal(builtRes.Result[12:32], wantChildFromPrePerm) {
		t.Fatalf("CREATE child addr = %x, want %x derived from single-capsule pre-PermissionID tx hash %x",
			builtRes.Result[12:32], wantChildFromPrePerm, hashWithoutPerm)
	}

	// 2. P2-03 + P2-R3-07: Omitted fee_limit exposes ~100,000,000 energy (NOT 35,714,285);
	// explicit fee_limit caps execution; explicit fee_limit > max_fee_limit rejects,
	// INCLUDING when max_fee_limit is configured to 0!
	resOmitted, err := b.TriggerConstantContractWithOptions(owner1, gasContract, nil, tronapi.ContractCallOptions{})
	if err != nil || len(resOmitted.Result) != 32 {
		t.Fatalf("omitted fee_limit GAS call = (%+v, %v)", resOmitted, err)
	}
	gotGasOmitted := new(big.Int).SetBytes(resOmitted.Result).Int64()
	if gotGasOmitted < 99_999_000 || gotGasOmitted > maxConstantCallEnergyLimit {
		t.Fatalf("omitted fee_limit GAS = %d, want near Java default 100,000,000 (not 35,714,285)", gotGasOmitted)
	}
	resExplicit, err := b.TriggerConstantContractWithOptions(owner1, gasContract, nil, tronapi.ContractCallOptions{FeeLimit: 420 * 1_000_000})
	if err != nil || len(resExplicit.Result) != 32 {
		t.Fatalf("explicit fee_limit GAS call = (%+v, %v)", resExplicit, err)
	}
	gotGasExplicit := new(big.Int).SetBytes(resExplicit.Result).Int64()
	if gotGasExplicit < 999_000 || gotGasExplicit > 1_000_000 {
		t.Fatalf("explicit fee_limit GAS = %d, want in [999000, 1000000]", gotGasExplicit)
	}
	if _, err := b.TriggerConstantContractWithOptions(owner1, gasContract, nil, tronapi.ContractCallOptions{FeeLimit: 15_000_000_001}); err == nil {
		t.Fatal("explicit fee_limit > dp.MaxFeeLimit() must be rejected")
	}

	// P2-R3-07 + P2-R4-05: Configured max_fee_limit == 0 MUST reject explicit FeeLimit=1,
	// while omitted FeeLimit=0 probes with the constant-call budget (Java VMActuator.java:102-104,
	// 129-134 positive-fee rule) and converges cleanly to 0 energy!
	zeroCapBackend, zOwner := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
		"energy_fee":    420,
		"max_fee_limit": 0,
	}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		sdb.CreateAccount(gasContract, corepb.AccountType_Contract)
		sdb.SetContract(gasContract, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: gasContract[:]})
		sdb.SetCode(gasContract, gasCode)
	})
	if _, err := zeroCapBackend.TriggerConstantContractWithOptions(zOwner, gasContract, nil, tronapi.ContractCallOptions{FeeLimit: 1}); err == nil || err.Error() != "feeLimit must be >= 0 and <= 0" {
		t.Fatalf("max_fee_limit=0 TriggerConstantContract(FeeLimit=1) err = %v, want 'feeLimit must be >= 0 and <= 0'", err)
	}
	if _, err := zeroCapBackend.EstimateEnergyWithOptions(zOwner, gasContract, nil, tronapi.ContractCallOptions{FeeLimit: 1}); err == nil || err.Error() != "feeLimit must be >= 0 and <= 0" {
		t.Fatalf("max_fee_limit=0 EstimateEnergy(FeeLimit=1) err = %v, want 'feeLimit must be >= 0 and <= 0'", err)
	}
	if estZero, err := zeroCapBackend.EstimateEnergyWithOptions(zOwner, gasContract, nil, tronapi.ContractCallOptions{}); err != nil || estZero != 0 {
		t.Fatalf("max_fee_limit=0 EstimateEnergy(FeeLimit=0) = (%d, %v), want (0, nil) per Java positive-fee rule", estZero, err)
	}

	// 3. P2-06 + P2-R3-03 + P2-R4-06: Reverting constant call with deep nesting + exceptional (INVALID 0xfe) child:
	// - retains ONLY outer (0xaa), succeeded child (0xcc), and succeeded grandchild (0xee) logs,
	// - AND marks InternalTransaction.Rejected accurately per Java VMActuator.java:231-237:
	//   [0]=childRevert(true), [1]=childExcept(true), [2]=childNestedOK(false),
	//   [3]=grandchildRevert(true), [4]=grandchildOK(false)!
	assertRevertLogsAndITX := func(label string, res *tronapi.TriggerResult, err error) {
		t.Helper()
		if !errors.Is(err, vm.ErrExecutionReverted) || res == nil || !res.Reverted {
			t.Fatalf("%s = (%+v, %v), want vm.ErrExecutionReverted", label, res, err)
		}
		if len(res.Logs) != 3 {
			t.Fatalf("%s retained %d logs (%+v), want 3 ([0xaa, 0xcc, 0xee])", label, len(res.Logs), res.Logs)
		}
		wantTopics := []byte{0xaa, 0xcc, 0xee}
		for i, wantB := range wantTopics {
			if len(res.Logs[i].GetTopics()) != 1 || res.Logs[i].GetTopics()[0][31] != wantB {
				t.Fatalf("%s log[%d] topic = %x, want 0x..%02x", label, i, res.Logs[i].GetTopics(), wantB)
			}
		}
		wantRejected := []bool{true, true, false, true, false}
		if len(res.InternalTransactions) != len(wantRejected) {
			t.Fatalf("%s internal tx count = %d, want %d (%+v)", label, len(res.InternalTransactions), len(wantRejected), res.InternalTransactions)
		}
		for i, wantRej := range wantRejected {
			if got := res.InternalTransactions[i].GetRejected(); got != wantRej {
				t.Fatalf("%s internalTx[%d].Rejected = %v, want %v (to=%x)", label, i, got, wantRej, res.InternalTransactions[i].GetTransferToAddress())
			}
		}
	}
	revRes, revErr := b.TriggerConstantContractWithOptions(owner1, outerRevertAddr, nil, tronapi.ContractCallOptions{})
	assertRevertLogsAndITX("default REVERT replay", revRes, revErr)

	// 3b. P2-R3-03 + P2-R4-06: GTRON_TVM_TRACE enabled MUST STILL retain exact REVERT logs,
	// accurate InternalTransaction.Rejected flags, AND enforce CPU deadline!
	tracePath := filepath.Join(t.TempDir(), "tvm-trace.log")
	t.Setenv("GTRON_TVM_TRACE", tracePath)
	tracedRevRes, tracedRevErr := b.TriggerConstantContractWithOptions(owner1, outerRevertAddr, nil, tronapi.ContractCallOptions{})
	assertRevertLogsAndITX("GTRON_TVM_TRACE inline fanout", tracedRevRes, tracedRevErr)
	b.constantCallTimeout = 20 * time.Millisecond
	if _, loopErr := b.TriggerConstantContractWithOptions(owner1, loopAddr, nil, tronapi.ContractCallOptions{}); !errors.Is(loopErr, vm.ErrAlreadyTimeOut) {
		t.Fatalf("GTRON_TVM_TRACE loop err = %v, want vm.ErrAlreadyTimeOut (deadline must not be cleared!)", loopErr)
	}
	b.constantCallTimeout = 0
	t.Setenv("GTRON_TVM_TRACE", "")

	// 3b-ii. P2-R4-06: Zero-log reverting outer call with a succeeded child MUST STILL replay to
	// preserve Rejected=false on the succeeded child's InternalTransaction!
	noLogStopAddr := testProcessorAddr(0xa4)
	noLogOuterAddr := testProcessorAddr(0xa5)
	noLogOuterCode := appendCall(nil, noLogStopAddr)
	noLogOuterCode = append(noLogOuterCode, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.REVERT))
	bNoLog, nlOwner := newContractAuditChain(t, params.MainnetChainConfig, nil, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		for _, pair := range []struct {
			addr tcommon.Address
			code []byte
		}{
			{noLogStopAddr, []byte{byte(vm.STOP)}},
			{noLogOuterAddr, noLogOuterCode},
		} {
			sdb.CreateAccount(pair.addr, corepb.AccountType_Contract)
			sdb.SetContract(pair.addr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: pair.addr[:]})
			sdb.SetCode(pair.addr, pair.code)
		}
	})
	nlRes, nlErr := bNoLog.TriggerConstantContractWithOptions(nlOwner, noLogOuterAddr, nil, tronapi.ContractCallOptions{})
	if !errors.Is(nlErr, vm.ErrExecutionReverted) || nlRes == nil || len(nlRes.Logs) != 0 ||
		len(nlRes.InternalTransactions) != 1 || nlRes.InternalTransactions[0].GetRejected() {
		t.Fatalf("zero-log REVERT with succeeded child = (%+v, %v), want 1 internalTx with Rejected=false", nlRes, nlErr)
	}

	// 3c. P2-R3-03: CallContext does NOT replay on REVERT (single execution), while
	// TriggerConstantContract replays and propagates injected DB errors during replay!
	sloadRevertAddr := testProcessorAddr(0xa3)
	// SLOAD(0); POP; LOG1(0xaa); REVERT(0, 0)
	sloadRevertCode := []byte{
		byte(vm.PUSH1), 0x00, byte(vm.SLOAD), byte(vm.POP),
		byte(vm.PUSH1), 0xaa, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.LOG1),
		byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.REVERT),
	}
	mem := ethrawdb.NewMemoryDatabase()
	intercept := &auditInterceptKV{Database: mem}
	sdb := state.NewDatabase(intercept)
	witness := testProcessorAddr(2)
	gen := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts:  []params.GenesisAccount{{Address: owner1, Balance: 100_000_000_000}},
		Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts": 1,
			"energy_fee":                  420,
			"max_fee_limit":               15_000_000_000,
		},
	}
	_, gHash, err := SetupGenesisBlock(intercept, gen)
	if err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	gRoot := rawdb.ReadGenesisStateRoot(intercept)
	st, err := state.New(gRoot, sdb)
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	st.CreateAccount(sloadRevertAddr, corepb.AccountType_Contract)
	st.SetContract(sloadRevertAddr, &contractpb.SmartContract{OriginAddress: owner1[:], ContractAddress: sloadRevertAddr[:]})
	st.SetCode(sloadRevertAddr, sloadRevertCode)
	st.SetState(sloadRevertAddr, tcommon.Hash{}, tcommon.BytesToHash([]byte{0x77}))
	newRoot, err := commitGenesisFixture(t, intercept, st)
	if err != nil {
		t.Fatalf("commitGenesisFixture: %v", err)
	}
	rawdb.WriteGenesisStateRoot(intercept, newRoot)
	rawdb.WriteBlockStateRoot(intercept, gHash, newRoot)
	bcRep, err := NewBlockChain(intercept, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer bcRep.Close()
	repBackend := NewTronBackend(bcRep, nil)

	isSlot0 := func(key []byte, fam rawdb.PhysicalKeyFamily) bool {
		if fam != rawdb.PhysicalKeyFamilyKVLatest {
			return false
		}
		addr, _, dom, _, ok := rawdb.DecodeStateKVLatestKey(key)
		return ok && addr == sloadRevertAddr && dom == kvdomains.ContractStorage
	}
	var slot0Reads atomic.Int64
	intercept.onGet = func(key []byte, fam rawdb.PhysicalKeyFamily) error {
		if isSlot0(key, fam) {
			slot0Reads.Add(1)
		}
		return nil
	}
	if _, err := repBackend.CallContext(context.Background(), &owner1, &sloadRevertAddr, nil, 0); err == nil {
		t.Fatal("CallContext on reverting contract expected error")
	}
	if got := slot0Reads.Load(); got != 1 {
		t.Fatalf("CallContext on reverting contract performed %d slot-0 reads, want 1 (must not replay for logs)", got)
	}
	slot0Reads.Store(0)
	if _, err := repBackend.CallAtContext(context.Background(), &owner1, &sloadRevertAddr, nil, 0, 0); err == nil {
		t.Fatal("CallAtContext on reverting contract expected error")
	}
	if got := slot0Reads.Load(); got != 1 {
		t.Fatalf("CallAtContext on reverting contract performed %d slot-0 reads, want 1 (must not replay for logs)", got)
	}

	// TriggerConstantContract performs 2 reads (primary + replay), and failing on read #2 propagates error!
	replayErr := errors.New("injected replay DB failure")
	slot0Reads.Store(0)
	intercept.onGet = func(key []byte, fam rawdb.PhysicalKeyFamily) error {
		if isSlot0(key, fam) && slot0Reads.Add(1) == 2 {
			return replayErr
		}
		return nil
	}
	if _, err := repBackend.TriggerConstantContractWithOptions(owner1, sloadRevertAddr, nil, tronapi.ContractCallOptions{}); !errors.Is(err, replayErr) {
		t.Fatalf("REVERT replay DB failure err = %v, want %v (must not silently swallow replay errors)", err, replayErr)
	}
}

// P1-03 + P2-04: Historical EstimateEnergyAt fails closed on corrupt max_fee_limit,
// attaches historical lazy DP loader across every probe's dp.Copy() (getChainParameter(3)),
// runs STOP (used==0) cleanly through final retry, and retries transient vm.ErrAlreadyTimeOut
// up to estimateEnergyMaxRetry while terminating immediately on expired ctx deadline.
func TestTronBackend_Round3EstimateEnergyHistoricalLazyDPAndTimeoutRetries(t *testing.T) {
	// Subtest 1 (P1-03 Counterexample A): corrupt 7-byte historical max_fee_limit fails closed.
	t.Run("historical_corrupt_max_fee_limit_fails_closed", func(t *testing.T) {
		stopAddr := testProcessorAddr(0x99)
		witness := testProcessorAddr(2)
		histCfg := *params.MainnetChainConfig
		histCfg.HistoryEnabled = true
		b, owner := newContractAuditChain(t, &histCfg, nil, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
			sdb.CreateAccount(stopAddr, corepb.AccountType_Contract)
			sdb.SetContract(stopAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: stopAddr[:]})
			sdb.SetCode(stopAddr, []byte{byte(vm.STOP)})
		})
		// Keep the committed head valid. Model a block-1 repair by recording
		// the corrupt seven-byte preimage only in the historical changeset.
		blk1 := makeSignedBlockForAuditTest(t, 1, 3000, b.chain.CurrentBlock().Hash(), witness)
		if err := b.chain.InsertBlock(blk1); err != nil {
			t.Fatalf("InsertBlock(1): %v", err)
		}
		tr, ok, err := rawdb.ReadStateTxRange(b.chain.buffer, 1)
		if err != nil || !ok {
			t.Fatalf("block 1 tx range: %v %v", ok, err)
		}
		gen, _, err := rawdb.ReadStateKVGeneration(b.chain.buffer, tcommon.SystemAccountAddress)
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateDomainChange(b.chain.db, &rawdb.StateDomainChange{
			BlockNum: 1, BlockHash: blk1.Hash(), TxNum: tr.BeginTxNum, Seq: 100000,
			FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: tcommon.SystemAccountAddress, Generation: gen,
			Domain: kvdomains.SystemDynamicProperty, Key: []byte("max_fee_limit"),
			PrevExists: true, Prev: []byte{1, 2, 3, 4, 5, 6, 7},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := b.EstimateEnergyAt(owner, stopAddr, nil, 0); err == nil || !strings.Contains(err.Error(), "max_fee_limit") {
			t.Fatalf("EstimateEnergyAt(0) with corrupt 7-byte historical max_fee_limit err = %v, want corrupt max_fee_limit error", err)
		}
	})

	// Subtest 2 (P1-03 Counterexample B): probe 2+ historical lazy DP load via getChainParameter(3).
	t.Run("historical_probe_lazy_dp_loader_getChainParameter", func(t *testing.T) {
		const histEnergyLimit = int64(77_777_777_777)
		const headEnergyLimit = int64(99_999_999_999)
		probeContract := testProcessorAddr(0x9a)
		witness := testProcessorAddr(2)

		// Bytecode:
		// If GAS > 10_000_000 (Probe 1 at max_fee_limit ~35.7M energy): jump straight to STOP
		//   (so Probe 1 NEVER populates total_energy_current_limit on dp!).
		// Else (Probe 2 + binary-search probes with GAS <= 10_000_000):
		//   call getChainParameter(3) (0x0100000b) and verify output == histEnergyLimit (77_777_777_777),
		//   else REVERT!
		var limitBytes [8]byte
		binary.BigEndian.PutUint64(limitBytes[:], uint64(histEnergyLimit))
		code := []byte{
			byte(vm.PUSH4), 0x00, 0x98, 0x96, 0x80, // 10_000_000
			byte(vm.GAS),
			byte(vm.GT),
			byte(vm.PUSH1), 0x00, // placeholder for stopDest at index 8
			byte(vm.JUMPI),
			// Probe 2+ branch: call 0x0100000b(3)
			byte(vm.PUSH1), 0x03, byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
			byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00,
			byte(vm.PUSH4), 0x01, 0x00, 0x00, 0x0b, byte(vm.GAS), byte(vm.STATICCALL), byte(vm.POP),
			byte(vm.PUSH1), 0x20, byte(vm.MLOAD),
			byte(vm.PUSH8),
		}
		code = append(code, limitBytes[:]...)
		eqJumpIdx := len(code) + 2
		code = append(code,
			byte(vm.EQ),
			byte(vm.PUSH1), 0x00, // placeholder for stopDest at eqJumpIdx
			byte(vm.JUMPI),
			byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.REVERT),
		)
		stopDest := byte(len(code))
		code = append(code, byte(vm.JUMPDEST), byte(vm.STOP))
		code[8] = stopDest
		code[eqJumpIdx] = stopDest

		histCfg := *params.MainnetChainConfig
		histCfg.HistoryEnabled = true
		b, owner := newContractAuditChain(t, &histCfg, map[string]int64{
			"unfreeze_delay_days":        14, // activates cfg.StakingV2 (0x0100000b)
			"total_energy_current_limit": histEnergyLimit,
			"energy_fee":                 420,
			"max_fee_limit":              15_000_000_000,
			"maintenance_time_interval":  6000,
			"next_maintenance_time":      6000,
		}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
			sdb.CreateAccount(probeContract, corepb.AccountType_Contract)
			sdb.SetContract(probeContract, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: probeContract[:]})
			sdb.SetCode(probeContract, code)
			// Pending Proposal #1 approved by sole active witness executes at Block 2 maintenance (ts=6000),
			// mutating total_energy_current_limit on head (block 2) while block 1 retains histEnergyLimit!
			_ = sdb.WriteProposal(1, &rawdb.Proposal{
				ID:             1,
				Proposer:       witness,
				Parameters:     map[int64]int64{19: headEnergyLimit},
				ExpirationTime: 6000,
				CreateTime:     0,
				Approvals:      []tcommon.Address{witness},
				State:          rawdb.ProposalStatePending,
			})
			_ = sdb.WriteProposalIndex([]int64{1})
		})
		bc := b.chain
		blk1 := makeSignedBlockForAuditTest(t, 1, 3000, bc.CurrentBlock().Hash(), witness)
		if err := bc.InsertBlock(blk1); err != nil {
			t.Fatalf("InsertBlock(1): %v", err)
		}
		blk2 := makeSignedBlockForAuditTest(t, 2, 6000, blk1.Hash(), witness)
		if err := bc.InsertBlock(blk2); err != nil {
			t.Fatalf("InsertBlock(2): %v", err)
		}
		// Sanity check: head (block 2) MUST have headEnergyLimit so reading head would fail!
		headDP, err := b.headDynamicPropertiesStrict()
		if err != nil || headDP.TotalEnergyCurrentLimit() != headEnergyLimit {
			t.Fatalf("head TotalEnergyCurrentLimit = %d (err=%v), want %d after maintenance", headDP.TotalEnergyCurrentLimit(), err, headEnergyLimit)
		}

		est, err := b.EstimateEnergyAt(owner, probeContract, nil, 1)
		if err != nil {
			t.Fatalf("EstimateEnergyAt(1) failed (historical lazy DP loader missing on probe 2+?): %v", err)
		}
		// Without historical lazy DP loader, probe 2+ would REVERT for all GAS <= 10M, pushing est > 10M!
		if est <= 0 || est > 10_000 {
			t.Fatalf("EstimateEnergyAt(1) = %d, want in (0, 10000] (got wrong historical total_energy_current_limit?)", est)
		}
	})

	// Subtest 3 (P2-04): STOP (used==0) + transient vm.ErrAlreadyTimeOut retry vs expired ctx deadline.
	t.Run("stop_zero_and_transient_timeout_retries", func(t *testing.T) {
		stopAddr := testProcessorAddr(0x9b)
		sloadAddr := testProcessorAddr(0x9c)
		// SLOAD(0); POP; STOP
		sloadCode := []byte{byte(vm.PUSH1), 0x00, byte(vm.SLOAD), byte(vm.POP), byte(vm.STOP)}

		mem := ethrawdb.NewMemoryDatabase()
		intercept := &auditInterceptKV{Database: mem}
		sdb := state.NewDatabase(intercept)
		owner := testProcessorAddr(1)
		witness := testProcessorAddr(2)
		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Accounts:  []params.GenesisAccount{{Address: owner, Balance: 100_000_000_000}},
			Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
			DynamicProperties: map[string]int64{
				"allow_creation_of_contracts": 1,
				"energy_fee":                  420,
				"max_fee_limit":               15_000_000_000,
			},
		}
		_, gHash, err := SetupGenesisBlock(intercept, genesis)
		if err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}
		gRoot := rawdb.ReadGenesisStateRoot(intercept)
		st, err := state.New(gRoot, sdb)
		if err != nil {
			t.Fatalf("state.New: %v", err)
		}
		for _, pair := range []struct {
			addr tcommon.Address
			code []byte
		}{
			{stopAddr, []byte{byte(vm.STOP)}},
			{sloadAddr, sloadCode},
		} {
			st.CreateAccount(pair.addr, corepb.AccountType_Contract)
			st.SetContract(pair.addr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: pair.addr[:]})
			st.SetCode(pair.addr, pair.code)
		}
		st.SetState(sloadAddr, tcommon.Hash{}, tcommon.BytesToHash([]byte{0x01}))
		newRoot, err := commitGenesisFixture(t, intercept, st)
		if err != nil {
			t.Fatalf("commitGenesisFixture: %v", err)
		}
		rawdb.WriteGenesisStateRoot(intercept, newRoot)
		rawdb.WriteBlockStateRoot(intercept, gHash, newRoot)
		bc, err := NewBlockChain(intercept, sdb, params.MainnetChainConfig)
		if err != nil {
			t.Fatalf("NewBlockChain: %v", err)
		}
		defer bc.Close()
		b := NewTronBackend(bc, nil)

		// (a) STOP contract (used == 0) runs full Java probe sequence (initial + 2x=0 + final retry = 3 probes,
		// NOT a 1-probe early-return shortcut) and returns (0, nil).
		// Warm head DP cache, then count per-probe PassVersionFromStore SystemFork reads.
		if _, err := b.TriggerConstantContract(owner, stopAddr, nil, 1000); err != nil {
			t.Fatalf("warm TriggerConstantContract(STOP): %v", err)
		}
		isForkVersionRead := func(key []byte, fam rawdb.PhysicalKeyFamily) bool {
			if fam != rawdb.PhysicalKeyFamilyKVLatest {
				return false
			}
			_, _, dom, _, ok := rawdb.DecodeStateKVLatestKey(key)
			return ok && dom == kvdomains.SystemForkVote
		}
		var singleForkReads atomic.Int64
		intercept.onGet = func(key []byte, fam rawdb.PhysicalKeyFamily) error {
			if isForkVersionRead(key, fam) {
				singleForkReads.Add(1)
			}
			return nil
		}
		if _, err := b.TriggerConstantContract(owner, stopAddr, nil, 1000); err != nil {
			t.Fatalf("single TriggerConstantContract(STOP): %v", err)
		}
		var estForkReads atomic.Int64
		intercept.onGet = func(key []byte, fam rawdb.PhysicalKeyFamily) error {
			if isForkVersionRead(key, fam) {
				estForkReads.Add(1)
			}
			return nil
		}
		if estStop, err := b.EstimateEnergy(owner, stopAddr, nil); err != nil || estStop != 0 {
			t.Fatalf("EstimateEnergy(STOP) = (%d, %v), want (0, nil)", estStop, err)
		}
		if singleForkReads.Load() == 0 || estForkReads.Load() != 3*singleForkReads.Load() {
			t.Fatalf("EstimateEnergy(STOP) fork reads = %d, want 3x single-call reads (%d) proving Probe1+2x+FinalRetry",
				estForkReads.Load(), 3*singleForkReads.Load())
		}

		// Narrow exact ContractStorage domain matcher for sloadAddr (excludes ContractMetadata/ContractABI!).
		isSloadStorageKey := func(key []byte, fam rawdb.PhysicalKeyFamily) bool {
			if fam != rawdb.PhysicalKeyFamilyKVLatest {
				return false
			}
			addr, _, dom, _, ok := rawdb.DecodeStateKVLatestKey(key)
			return ok && addr == sloadAddr && dom == kvdomains.ContractStorage
		}

		// (b) Single transient TVM timeout on probe 1's SLOAD MUST trigger exactly 1 extra retry
		// probe beyond the normal zero-delay baseline read count (and still converge to the exact estimate)!
		b.constantCallTimeout = 15 * time.Millisecond
		var baselineReads atomic.Int64
		intercept.onGet = func(key []byte, fam rawdb.PhysicalKeyFamily) error {
			if isSloadStorageKey(key, fam) {
				baselineReads.Add(1)
			}
			return nil
		}
		estBaseline, err := b.EstimateEnergy(owner, sloadAddr, nil)
		if err != nil || estBaseline <= 0 || baselineReads.Load() == 0 {
			t.Fatalf("baseline EstimateEnergy = (%d, %v, reads=%d), want >0", estBaseline, err, baselineReads.Load())
		}
		var sloadReads atomic.Int64
		intercept.onGet = func(key []byte, fam rawdb.PhysicalKeyFamily) error {
			if isSloadStorageKey(key, fam) {
				if sloadReads.Add(1) == 1 {
					time.Sleep(35 * time.Millisecond) // trigger vm.ErrAlreadyTimeOut on attempt 1 only
				}
			}
			return nil
		}
		estRecovered, err := b.EstimateEnergy(owner, sloadAddr, nil)
		if err != nil || estRecovered != estBaseline {
			t.Fatalf("single transient timeout EstimateEnergy = (%d, %v), want (%d, nil)", estRecovered, err, estBaseline)
		}
		if got, want := sloadReads.Load(), baselineReads.Load()+1; got != want {
			t.Fatalf("transient timeout retry storage reads = %d, want exact baseline+1 (%d)", got, want)
		}

		// (c) Persistent timeouts exhaust estimateEnergyMaxRetry (3 retries = 4 total attempts).
		var exhaustReads atomic.Int64
		intercept.onGet = func(key []byte, fam rawdb.PhysicalKeyFamily) error {
			if isSloadStorageKey(key, fam) {
				exhaustReads.Add(1)
				time.Sleep(35 * time.Millisecond)
			}
			return nil
		}
		if _, err := b.EstimateEnergy(owner, sloadAddr, nil); !errors.Is(err, vm.ErrAlreadyTimeOut) {
			t.Fatalf("exhausted timeout EstimateEnergy err = %v, want vm.ErrAlreadyTimeOut", err)
		}
		if got := exhaustReads.Load(); got != estimateEnergyMaxRetry+1 {
			t.Fatalf("exhausted retries read count = %d, want %d (1 initial + %d retries)", got, estimateEnergyMaxRetry+1, estimateEnergyMaxRetry)
		}

		// (d) Expired caller ctx.Deadline() MUST NOT retry — terminates immediately after 1 attempt!
		var dlReads atomic.Int64
		intercept.onGet = func(key []byte, fam rawdb.PhysicalKeyFamily) error {
			if isSloadStorageKey(key, fam) {
				dlReads.Add(1)
				time.Sleep(35 * time.Millisecond)
			}
			return nil
		}
		dlCtx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
		defer cancel()
		_, dlErr := b.EstimateEnergyWithOptionsContext(dlCtx, owner, sloadAddr, nil, tronapi.ContractCallOptions{})
		if !errors.Is(dlErr, context.DeadlineExceeded) {
			t.Fatalf("expired ctx deadline EstimateEnergy err = %v, want context.DeadlineExceeded", dlErr)
		}
		if got := dlReads.Load(); got != 1 {
			t.Fatalf("expired ctx deadline unexpectedly retried: reads=%d, want 1", got)
		}
	})
}

// P1-06 + P2-02: Historical EstimateGasAtContext enforces historical create_new_account_fee,
// and injected state DB read errors propagate through EstimateGasContext & TraceCallContext.
func TestTronBackend_Round3HistoricalEOACreateFeeAndStateErrors(t *testing.T) {
	// 1. Historical create_new_account_fee_in_system_contract enforcement after head changes it to 0.
	witness := testProcessorAddr(2)
	uncreatedTo := testProcessorAddr(0xf3)
	histCfg := *params.MainnetChainConfig
	histCfg.HistoryEnabled = true
	b, owner := newContractAuditChain(t, &histCfg, map[string]int64{
		"create_new_account_fee_in_system_contract": 1_000_000,
		"maintenance_time_interval":                 6000,
		"next_maintenance_time":                     6000,
	}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		// Pending Proposal #1 lowers create_new_account_fee_in_system_contract (param 7) to 0
		// at Block 2 maintenance (ts=6000), while Block 1 retains historical fee 1_000_000.
		_ = sdb.WriteProposal(1, &rawdb.Proposal{
			ID:             1,
			Proposer:       witness,
			Parameters:     map[int64]int64{7: 0},
			ExpirationTime: 6000,
			CreateTime:     0,
			Approvals:      []tcommon.Address{witness},
			State:          rawdb.ProposalStatePending,
		})
		_ = sdb.WriteProposalIndex([]int64{1})
	})
	bc := b.chain
	blk1 := makeSignedBlockForAuditTest(t, 1, 3000, bc.CurrentBlock().Hash(), witness)
	if err := bc.InsertBlock(blk1); err != nil {
		t.Fatalf("InsertBlock(1): %v", err)
	}
	blk2 := makeSignedBlockForAuditTest(t, 2, 6000, blk1.Hash(), witness)
	if err := bc.InsertBlock(blk2); err != nil {
		t.Fatalf("InsertBlock(2): %v", err)
	}
	// At head (block 2, fee == 0), transferring exact balance succeeds; at block 1 (fee == 1_000_000),
	// exact balance MUST reject with insufficient balance while fee-adjusted (balance - 1_000_000) succeeds!
	if gasHead, err := b.EstimateGasContext(context.Background(), &owner, &uncreatedTo, nil, 100_000_000_000); err != nil || gasHead != 0 {
		t.Fatalf("head EstimateGasContext(fee=0) = (%d, %v), want (0, nil)", gasHead, err)
	}
	if _, err := b.EstimateGasAtContext(context.Background(), &owner, &uncreatedTo, nil, 100_000_000_000, 1); err == nil || !strings.Contains(err.Error(), "balance is not sufficient") {
		t.Fatalf("historical EstimateGasAtContext(block 1, fee=1_000_000) err = %v, want 'balance is not sufficient'", err)
	}
	if gasHistOK, err := b.EstimateGasAtContext(context.Background(), &owner, &uncreatedTo, nil, 100_000_000_000-1_000_000, 1); err != nil || gasHistOK != 0 {
		t.Fatalf("historical EstimateGasAtContext(block 1, fee-adjusted) = (%d, %v), want (0, nil)", gasHistOK, err)
	}
	// P1-R3-03 genuinely historical (blockNum == 1 < head == 2): zero-value EOA estimate MUST reject!
	if _, err := b.EstimateGasAtContext(context.Background(), &owner, &uncreatedTo, nil, 0, 1); err == nil || !strings.Contains(err.Error(), "Amount must be greater than 0") {
		t.Fatalf("genuinely historical EstimateGasAtContext(block 1 < head 2, value=0) err = %v, want 'Amount must be greater than 0.'", err)
	}

	// 2. Injected DB read errors propagate in EstimateGasContext and TraceCallContext (never silently succeed).
	sloadAddr := testProcessorAddr(0x9d)
	sloadCode := []byte{byte(vm.PUSH1), 0x00, byte(vm.SLOAD), byte(vm.PUSH1), 0x00, byte(vm.MSTORE), byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN)}
	mem := ethrawdb.NewMemoryDatabase()
	intercept := &auditInterceptKV{Database: mem}
	sdb := state.NewDatabase(intercept)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts:  []params.GenesisAccount{{Address: owner, Balance: 100_000_000_000}},
		Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts": 1,
			"energy_fee":                  420,
			"max_fee_limit":               15_000_000_000,
		},
	}
	_, gHash, err := SetupGenesisBlock(intercept, genesis)
	if err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	gRoot := rawdb.ReadGenesisStateRoot(intercept)
	st, err := state.New(gRoot, sdb)
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	st.CreateAccount(sloadAddr, corepb.AccountType_Contract)
	st.SetContract(sloadAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: sloadAddr[:]})
	st.SetCode(sloadAddr, sloadCode)
	st.SetState(sloadAddr, tcommon.Hash{}, tcommon.BytesToHash([]byte{0x42}))
	newRoot, err := commitGenesisFixture(t, intercept, st)
	if err != nil {
		t.Fatalf("commitGenesisFixture: %v", err)
	}
	rawdb.WriteGenesisStateRoot(intercept, newRoot)
	rawdb.WriteBlockStateRoot(intercept, gHash, newRoot)
	bcErr, err := NewBlockChain(intercept, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer bcErr.Close()
	errBackend := NewTronBackend(bcErr, nil)

	sentinelErr := errors.New("injected state DB read error")
	// (2a) Account read failure during EstimateGasContext propagates error (never returns 0, nil).
	intercept.onGet = func(_ []byte, fam rawdb.PhysicalKeyFamily) error {
		if fam == rawdb.PhysicalKeyFamilyAccountLatest {
			return sentinelErr
		}
		return nil
	}
	if _, err := errBackend.EstimateGasContext(context.Background(), &owner, &sloadAddr, nil, 0); !errors.Is(err, sentinelErr) {
		t.Fatalf("EstimateGasContext account DB error = %v, want %v", err, sentinelErr)
	}

	// (2b) Exact ContractStorage read failure during TraceCallContext propagates sticky statedb.Error()
	// (excludes ContractMetadata/ContractABI so metadata loading succeeds and SLOAD triggers the error!).
	intercept.onGet = func(key []byte, fam rawdb.PhysicalKeyFamily) error {
		if fam == rawdb.PhysicalKeyFamilyKVLatest {
			addr, _, dom, _, ok := rawdb.DecodeStateKVLatestKey(key)
			if ok && addr == sloadAddr && dom == kvdomains.ContractStorage {
				return sentinelErr
			}
		}
		return nil
	}
	callTracer := "callTracer"
	if _, err := errBackend.TraceCallContext(context.Background(), &owner, &sloadAddr, nil, 0, nil, &tracers.TraceConfig{Tracer: &callTracer}); !errors.Is(err, sentinelErr) {
		t.Fatalf("TraceCallContext storage DB error = %v, want %v", err, sentinelErr)
	}

	// (2c) P2-R3-01: Injected durable bytecode read failure (PhysicalKeyFamilyStateCode) with valid
	// contract metadata MUST propagate across GetCode, GetContractInfo, TriggerConstantContract,
	// EstimateEnergy, and EstimateGasContext (NEVER silently return empty output or 0 gas!).
	// Open a fresh state.Database so in-memory codeCache is completely cold!
	intercept.onGet = nil
	sdbCold := state.NewDatabase(intercept)
	bcCold, err := NewBlockChain(intercept, sdbCold, params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("NewBlockChain(cold codeCache): %v", err)
	}
	defer bcCold.Close()
	coldErrBackend := NewTronBackend(bcCold, nil)
	intercept.onGet = func(_ []byte, fam rawdb.PhysicalKeyFamily) error {
		if fam == rawdb.PhysicalKeyFamilyStateCode {
			return sentinelErr
		}
		return nil
	}
	if _, err := coldErrBackend.GetCode(sloadAddr); !errors.Is(err, sentinelErr) {
		t.Fatalf("GetCode bytecode DB error = %v, want %v", err, sentinelErr)
	}
	if _, err := coldErrBackend.GetContractInfo(sloadAddr); !errors.Is(err, sentinelErr) {
		t.Fatalf("GetContractInfo bytecode DB error = %v, want %v", err, sentinelErr)
	}
	if _, err := coldErrBackend.TriggerConstantContract(owner, sloadAddr, nil, 100_000); !errors.Is(err, sentinelErr) {
		t.Fatalf("TriggerConstantContract bytecode DB error = %v, want %v", err, sentinelErr)
	}
	if _, err := coldErrBackend.EstimateEnergy(owner, sloadAddr, nil); !errors.Is(err, sentinelErr) {
		t.Fatalf("EstimateEnergy bytecode DB error = %v, want %v", err, sentinelErr)
	}
	if _, err := coldErrBackend.EstimateGasContext(context.Background(), &owner, &sloadAddr, nil, 0); !errors.Is(err, sentinelErr) {
		t.Fatalf("EstimateGasContext bytecode DB error = %v, want %v", err, sentinelErr)
	}
	if _, err := coldErrBackend.EstimateGasAtContext(context.Background(), &owner, &sloadAddr, nil, 0, 0); !errors.Is(err, sentinelErr) {
		t.Fatalf("EstimateGasAtContext bytecode DB error = %v, want %v", err, sentinelErr)
	}
	intercept.onGet = nil

	// (2d) P2-R4-02: Missing runtime bytecode row on disk while contract account still carries
	// a non-empty codeHash (GetCodeReadOnlyStrict returns (nil, expectedCodeHash, nil)) MUST
	// fail closed across GetCode, GetContractInfo, TriggerConstantContract, EstimateEnergy,
	// EstimateGasContext, and EstimateGasAtContext (NEVER silently return empty output or 0 gas!).
	sloadCodeHash := tcommon.BytesToHash(tcrypto.Keccak256(sloadCode))
	if err := rawdb.DeleteStateCode(mem, sloadCodeHash); err != nil {
		t.Fatalf("DeleteStateCode: %v", err)
	}
	sdbMissing := state.NewDatabase(intercept)
	bcMissing, err := NewBlockChain(intercept, sdbMissing, params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("NewBlockChain(missing code row): %v", err)
	}
	defer bcMissing.Close()
	missingBackend := NewTronBackend(bcMissing, nil)
	for _, tc := range []struct {
		name string
		fn   func() error
	}{
		{"GetCode", func() error { _, err := missingBackend.GetCode(sloadAddr); return err }},
		{"GetContractInfo", func() error { _, err := missingBackend.GetContractInfo(sloadAddr); return err }},
		{"TriggerConstantContract", func() error {
			_, err := missingBackend.TriggerConstantContract(owner, sloadAddr, nil, 100_000)
			return err
		}},
		{"EstimateEnergy", func() error { _, err := missingBackend.EstimateEnergy(owner, sloadAddr, nil); return err }},
		{"EstimateGasContext", func() error {
			_, err := missingBackend.EstimateGasContext(context.Background(), &owner, &sloadAddr, nil, 0)
			return err
		}},
		{"EstimateGasAtContext", func() error {
			_, err := missingBackend.EstimateGasAtContext(context.Background(), &owner, &sloadAddr, nil, 0, 0)
			return err
		}},
	} {
		if err := tc.fn(); err == nil || !strings.Contains(err.Error(), "runtime code unavailable") {
			t.Fatalf("P2-R4-02 missing runtime code row %s err = %v, want 'runtime code unavailable'", tc.name, err)
		}
	}

	// (2e) P2-R4-02: Contract metadata with genuinely empty runtime code (codeHash == emptyCodeHash)
	// MUST fail closed on executable contract calls (VMActuator.java:526-574), while GetCode returns (nil, nil).
	emptyCodeAddr := testProcessorAddr(0x9e)
	bEmptyCode, ecOwner := newContractAuditChain(t, params.MainnetChainConfig, nil, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		sdb.CreateAccount(emptyCodeAddr, corepb.AccountType_Contract)
		sdb.SetContract(emptyCodeAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: emptyCodeAddr[:]})
		sdb.SetCode(emptyCodeAddr, nil)
	})
	if gotCode, err := bEmptyCode.GetCode(emptyCodeAddr); err != nil || len(gotCode) != 0 {
		t.Fatalf("GetCode(emptyCodeAddr) = (%x, %v), want (nil, nil)", gotCode, err)
	}
	if _, err := bEmptyCode.TriggerConstantContract(ecOwner, emptyCodeAddr, nil, 100_000); !errors.Is(err, tronapi.ErrEmptyContractRuntime) {
		t.Fatalf("TriggerConstantContract(empty runtime code) err = %v, want ErrEmptyContractRuntime", err)
	}
	if _, err := bEmptyCode.EstimateEnergy(ecOwner, emptyCodeAddr, nil); !errors.Is(err, tronapi.ErrEmptyContractRuntime) {
		t.Fatalf("EstimateEnergy(empty runtime code) err = %v, want ErrEmptyContractRuntime", err)
	}
	if _, err := bEmptyCode.EstimateGasContext(context.Background(), &ecOwner, &emptyCodeAddr, nil, 0); !errors.Is(err, tronapi.ErrEmptyContractRuntime) {
		t.Fatalf("EstimateGasContext(empty runtime code) err = %v, want ErrEmptyContractRuntime", err)
	}
}

// P2-09 + P2-10: TRC10 public free-asset-net usage decays on read without mutating DB,
// legacy FreeAssetNetUsage ignores keys absent from pb.Asset, asset pagination sorts by UTF-8 name,
// and pagination caps limit at Java's 1000 maximum.
func TestTronBackend_Round3TRC10PublicNetRecoveryLegacyKeysAndJavaPagination(t *testing.T) {
	b, witness, _ := archiveBackend(t)
	bc := b.chain
	issuer := testCoreAddr(0x71)
	legacyUser := testCoreAddr(0x72)

	commitHeadStateForBackendTest(t, bc, func(sdb *state.StateDB) {
		dp, err := state.LoadDynamicPropertiesStrict(bc.db, sdb)
		if err != nil {
			t.Fatalf("LoadDynamicPropertiesStrict: %v", err)
		}
		dp.SetAllowSameTokenName(false) // exercise legacy FreeAssetNetUsage recovery path
		dp.SetAllowHardenResourceCalculation(true)
		dp.SetTokenIdNum(1000053)
		if err := dp.FlushRooted(sdb); err != nil {
			t.Fatalf("FlushRooted: %v", err)
		}

		// Issue ZETA (ID 1000050) BEFORE ALPHA (ID 1000051) so ID order != Java UTF-8 name order!
		// Also issue two equal-name "DUP" assets with reversed Order (20 then 10) for P2-R3-10!
		zeta := &contractpb.AssetIssueContract{
			Id:                      "1000050",
			OwnerAddress:            issuer[:],
			Name:                    []byte("ZETA"),
			TotalSupply:             1_000_000,
			FreeAssetNetLimit:       5000,
			PublicFreeAssetNetLimit: 2000,
			PublicFreeAssetNetUsage: 500,
			PublicLatestFreeNetTime: 10,
		}
		alpha := &contractpb.AssetIssueContract{
			Id:                      "1000051",
			OwnerAddress:            issuer[:],
			Name:                    []byte("ALPHA"),
			TotalSupply:             1_000_000,
			FreeAssetNetLimit:       5000,
			PublicFreeAssetNetLimit: 2000,
			PublicFreeAssetNetUsage: 250,
			PublicLatestFreeNetTime: 10,
		}
		dupFirst := &contractpb.AssetIssueContract{
			Id:           "1000052",
			OwnerAddress: issuer[:],
			Name:         []byte("DUP"),
			Order:        20,
			TotalSupply:  1_000_000,
		}
		dupSecond := &contractpb.AssetIssueContract{
			Id:           "1000053",
			OwnerAddress: issuer[:],
			Name:         []byte("DUP"),
			Order:        10,
			TotalSupply:  1_000_000,
		}
		_ = sdb.WriteAssetIssue(1000050, zeta)
		_ = sdb.WriteAssetIssueByName([]byte("ZETA"), zeta)
		_ = sdb.WriteAssetIssue(1000051, alpha)
		_ = sdb.WriteAssetIssueByName([]byte("ALPHA"), alpha)
		_ = sdb.WriteAssetIssue(1000052, dupFirst)
		_ = sdb.WriteAssetIssue(1000053, dupSecond)
		_ = sdb.WriteAssetOwnerIndex(issuer[:], 1000050)

		// Legacy user with pb.Asset containing ONLY "ZETA", while FreeAssetNetUsage ALSO has
		// an orphan key "ORPHAN_USAGE" absent from pb.Asset (BandwidthProcessor.java:57-64 skips it).
		sdb.CreateAccount(legacyUser, corepb.AccountType_Normal)
		sdb.SetTRC10BalanceByName(legacyUser, []byte("ZETA"), 100)
		sdb.SetFreeAssetNetUsage(legacyUser, "ZETA", 300)
		sdb.SetFreeAssetNetUsage(legacyUser, "ORPHAN_USAGE", 777)
		sdb.SetLatestAssetOperationTime(legacyUser, "ZETA", 10)
		sdb.SetLatestAssetOperationTime(legacyUser, "ORPHAN_USAGE", 10)

		// Seed 1005 proposals to verify maxJavaPaginationLimit (1000).
		ids := make([]int64, 1005)
		for i := range ids {
			id := int64(i + 1)
			ids[i] = id
			_ = sdb.WriteProposal(id, &rawdb.Proposal{ID: id})
		}
		_ = sdb.WriteProposalIndex(ids)
	})

	// Block 1 at slot 10 (ts = 30_000 ms).
	blk1 := buildTransferBlock(t, 1, 30_000, bc.CurrentBlock().Hash(), witness, 100)
	if err := bc.InsertBlock(blk1); err != nil {
		t.Fatalf("InsertBlock(1): %v", err)
	}
	// Block 2 past full 24h window (slot 30_010) using empty signed block (no tx expiration constraint).
	blk2 := makeSignedBlockForAuditTest(t, 2, 30_000+30_000*3000, blk1.Hash(), witness)
	if err := bc.InsertBlock(blk2); err != nil {
		t.Fatalf("InsertBlock(2): %v", err)
	}

	// 1. Head asset queries decay PublicFreeAssetNetUsage to 0, while historical At(1) returns 500.
	byIDHead, err := b.GetAssetIssueByID(1000050)
	if err != nil || byIDHead == nil || byIDHead.PublicFreeAssetNetUsage != 0 {
		t.Fatalf("head GetAssetIssueByID(1000050) = (%+v, %v), want PublicFreeAssetNetUsage=0", byIDHead, err)
	}
	byIDAt1, err := b.GetAssetIssueByIDAt(1000050, 1)
	if err != nil || byIDAt1 == nil || byIDAt1.PublicFreeAssetNetUsage != 500 {
		t.Fatalf("historical GetAssetIssueByIDAt(1000050, 1) = (%+v, %v), want PublicFreeAssetNetUsage=500", byIDAt1, err)
	}
	byNameHead, err := b.GetAssetIssueByName([]byte("ZETA"))
	if err != nil || byNameHead == nil || byNameHead.PublicFreeAssetNetUsage != 0 {
		t.Fatalf("head GetAssetIssueByName(ZETA) = (%+v, %v), want PublicFreeAssetNetUsage=0", byNameHead, err)
	}
	byAcctHead, err := b.GetAssetIssueByAccount(issuer)
	if err != nil || byAcctHead == nil || byAcctHead.PublicFreeAssetNetUsage != 0 {
		t.Fatalf("head GetAssetIssueByAccount = (%+v, %v), want decayed usage == 0", byAcctHead, err)
	}
	byAcctAt1, err := b.GetAssetIssueByAccountAt(issuer, 1)
	if err != nil || byAcctAt1 == nil || byAcctAt1.PublicFreeAssetNetUsage != 500 {
		t.Fatalf("historical GetAssetIssueByAccountAt(1) = (%+v, %v), want usage == 500", byAcctAt1, err)
	}
	// Verify DB stored asset was NOT mutated!
	sdbCheck, err := bc.openCurrentState()
	if err != nil {
		t.Fatalf("openCurrentState: %v", err)
	}
	if rawAsset := sdbCheck.ReadAssetIssue(1000050); rawAsset == nil || rawAsset.PublicFreeAssetNetUsage != 500 {
		t.Fatalf("read-only asset decay mutated DB: got %+v", rawAsset)
	}

	// 2. Java AssetIssueStore UTF-8 name ordering: ALPHA before ZETA despite higher ID!
	page1, err := b.GetAssetIssueListPaginated(0, 1)
	if err != nil || len(page1) != 1 || string(page1[0].GetName()) != "ALPHA" || page1[0].PublicFreeAssetNetUsage != 0 {
		t.Fatalf("GetAssetIssueListPaginated(0, 1) = (%+v, %v), want [ALPHA (decayed=0)]", page1, err)
	}
	page1At1, err := b.GetAssetIssueListPaginatedAt(0, 1, 1)
	if err != nil || len(page1At1) != 1 || string(page1At1[0].GetName()) != "ALPHA" || page1At1[0].PublicFreeAssetNetUsage != 250 {
		t.Fatalf("GetAssetIssueListPaginatedAt(0, 1, 1) = (%+v, %v), want [ALPHA (usage=250)]", page1At1, err)
	}

	// 2b. P2-R3-10: Equal-name assets ("DUP") under allow_same_token_name=true (V2 store) keep
	// stable original order (Order=20 before Order=10; NO secondary Order tie-breaker, matching
	// Java AssetIssueStore.java:49-54).
	bV2, witnessV2, _ := archiveBackend(t)
	commitHeadStateForBackendTest(t, bV2.chain, func(sdb *state.StateDB) {
		dpV2, err := state.LoadDynamicPropertiesStrict(bV2.chain.db, sdb)
		if err != nil {
			t.Fatalf("LoadDynamicPropertiesStrict(v2): %v", err)
		}
		dpV2.SetAllowSameTokenName(true)
		dpV2.SetTokenIdNum(1000053)
		if err := dpV2.FlushRooted(sdb); err != nil {
			t.Fatalf("FlushRooted(v2): %v", err)
		}
		_ = sdb.WriteAssetIssue(1000050, &contractpb.AssetIssueContract{Id: "1000050", OwnerAddress: issuer[:], Name: []byte("ZETA"), TotalSupply: 100})
		_ = sdb.WriteAssetIssue(1000051, &contractpb.AssetIssueContract{Id: "1000051", OwnerAddress: issuer[:], Name: []byte("ALPHA"), TotalSupply: 100})
		_ = sdb.WriteAssetIssue(1000052, &contractpb.AssetIssueContract{Id: "1000052", OwnerAddress: issuer[:], Name: []byte("DUP"), Order: 20, TotalSupply: 100})
		_ = sdb.WriteAssetIssue(1000053, &contractpb.AssetIssueContract{Id: "1000053", OwnerAddress: issuer[:], Name: []byte("DUP"), Order: 10, TotalSupply: 100})
	})
	_ = witnessV2
	allPage, err := bV2.GetAssetIssueListPaginated(0, 10)
	if err != nil || len(allPage) != 4 {
		t.Fatalf("GetAssetIssueListPaginated(0, 10) = (%+v, %v), want 4 assets", allPage, err)
	}
	if string(allPage[0].GetName()) != "ALPHA" ||
		allPage[1].GetId() != "1000052" || allPage[1].GetOrder() != 20 ||
		allPage[2].GetId() != "1000053" || allPage[2].GetOrder() != 10 ||
		string(allPage[3].GetName()) != "ZETA" {
		t.Fatalf("P2-R3-10 asset page order = [(%s,%s,ord=%d),(%s,%s,ord=%d),(%s,%s,ord=%d),(%s,%s,ord=%d)], want ALPHA, DUP#1000052(ord=20), DUP#1000053(ord=10), ZETA",
			allPage[0].GetName(), allPage[0].GetId(), allPage[0].GetOrder(),
			allPage[1].GetName(), allPage[1].GetId(), allPage[1].GetOrder(),
			allPage[2].GetName(), allPage[2].GetId(), allPage[2].GetOrder(),
			allPage[3].GetName(), allPage[3].GetId(), allPage[3].GetOrder())
	}

	// 3. P2-R3-09: Legacy FreeAssetNetUsage recovery decays ONLY keys present in pb.Asset ("ZETA"),
	// leaving "ORPHAN_USAGE" == 777 untouched across ALL THREE endpoints: GetAccount, GetAccountNet,
	// AND GetAccountResource!
	recAcc, err := b.GetAccount(legacyUser)
	if err != nil || recAcc == nil {
		t.Fatalf("GetAccount(legacyUser): %v, %v", recAcc, err)
	}
	if gotZeta := recAcc.Proto().GetFreeAssetNetUsage()["ZETA"]; gotZeta != 0 {
		t.Fatalf("GetAccount legacy ZETA usage = %d, want 0 (decayed)", gotZeta)
	}
	if gotOrphan := recAcc.Proto().GetFreeAssetNetUsage()["ORPHAN_USAGE"]; gotOrphan != 777 {
		t.Fatalf("GetAccount legacy ORPHAN_USAGE = %d, want untouched 777", gotOrphan)
	}
	recNet, err := b.GetAccountNet(legacyUser)
	if err != nil || recNet == nil {
		t.Fatalf("GetAccountNet(legacyUser): %v, %v", recNet, err)
	}
	if gotZeta := recNet.GetAssetNetUsed()["ZETA"]; gotZeta != 0 {
		t.Fatalf("GetAccountNet legacy ZETA usage = %d, want 0", gotZeta)
	}
	if gotOrphan := recNet.GetAssetNetUsed()["ORPHAN_USAGE"]; gotOrphan != 777 {
		t.Fatalf("GetAccountNet legacy ORPHAN_USAGE = %d, want untouched 777", gotOrphan)
	}
	recRes, err := b.GetAccountResource(legacyUser)
	if err != nil || recRes == nil {
		t.Fatalf("GetAccountResource(legacyUser): %v, %v", recRes, err)
	}
	if gotZeta := recRes.AssetNetUsed["ZETA"]; gotZeta != 0 {
		t.Fatalf("GetAccountResource legacy ZETA usage = %d, want 0", gotZeta)
	}
	if gotOrphan := recRes.AssetNetUsed["ORPHAN_USAGE"]; gotOrphan != 777 {
		t.Fatalf("GetAccountResource legacy ORPHAN_USAGE = %d, want untouched 777", gotOrphan)
	}

	// 4. Java 1000 pagination limit cap enforced across ListProposalsPaginated (1005 seeded -> max 1000 returned).
	props, err := b.ListProposalsPaginated(0, 2000)
	if err != nil || len(props) != maxJavaPaginationLimit {
		t.Fatalf("ListProposalsPaginated(0, 2000) len = %d (err=%v), want cap %d", len(props), err, maxJavaPaginationLimit)
	}
}

// P2-R3-04 + P2-R3-05 + P2-R3-06 + P2-R4-03 + P2-R4-04: End-to-end real TVM -> TronBackend ->
// gRPC & HTTP parity exercising REAL unexported VM detailed error types (invalidOpCodeError,
// invalidJumpError, stackUnderflowError, outOfEnergyError), HTTP /wallet/estimateenergy
// CONTRACT_EXE_ERROR vs timeout OTHER_ERROR, top-level self-transfer CONTRACT_VALIDATE_ERROR
// vs internal CALL self-transfer CONTRACT_EXE_ERROR, and real deployment wire output.
func TestTronBackend_Round4EndToEndGRPCAndHTTPParity(t *testing.T) {
	invalidOpAddr := testProcessorAddr(0xb1)
	badJumpAddr := testProcessorAddr(0xb2)
	underflowAddr := testProcessorAddr(0xb3)
	sstoreAddr := testProcessorAddr(0xb4)
	revertAddr := testProcessorAddr(0xb5)
	loopAddr := testProcessorAddr(0xb6)
	internalSelfAddr := testProcessorAddr(0xb7)

	// Internal CALL transferring 1 SUN to ADDRESS (self): triggers vm.ErrTransferFailed inside TVM!
	// If CALL returns 0 (failed), REVERT? No — wait: CALL returns 0 on TransferException in Constantinople;
	// on pre-Constantinople or direct internal transfer failure we check top-level vs nested directly.
	// Better: call internalSelfAddr with allow_tvm_transfer_trc10=1 and top-level self-transfer as owner==sstoreAddr!
	loopCode := []byte{
		byte(vm.JUMPDEST),
		byte(vm.PUSH2), 0x04, 0x00, byte(vm.PUSH1), 0x00, byte(vm.SHA3), byte(vm.POP),
		byte(vm.PUSH1), 0x00, byte(vm.JUMP),
	}
	// Internal CALL to self with value=1 SUN (pre-Constantinople throws TransferFailed/ValidateForSmartContract;
	// in Constantinople we can verify SELFDESTRUCT/CALL or directly test internalSelfAddr under pre-Constantinople).
	internalSelfCode := []byte{
		byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00,
		byte(vm.PUSH1), 0x01, byte(vm.ADDRESS), byte(vm.GAS), byte(vm.CALL),
		byte(vm.PUSH1), 0x00, byte(vm.MSTORE), byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	}

	b, owner := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
		"energy_fee":    420,
		"max_fee_limit": 15_000_000_000,
	}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		for _, pair := range []struct {
			addr tcommon.Address
			code []byte
		}{
			{invalidOpAddr, []byte{0xfe}},
			{badJumpAddr, []byte{byte(vm.PUSH1), 0x7f, byte(vm.JUMP)}},
			{underflowAddr, []byte{byte(vm.POP)}},
			{sstoreAddr, []byte{byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x00, byte(vm.SSTORE), byte(vm.STOP)}},
			{revertAddr, []byte{byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.REVERT)}},
			{loopAddr, loopCode},
			{internalSelfAddr, internalSelfCode},
		} {
			sdb.CreateAccount(pair.addr, corepb.AccountType_Contract)
			sdb.SetContract(pair.addr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: pair.addr[:]})
			sdb.SetCode(pair.addr, pair.code)
		}
		// Give sstoreAddr TRX + TRC10 so top-level self-transfer (owner == sstoreAddr) tests
		// self-transfer validation specifically (NOT insufficient balance!).
		sdb.AddBalance(sstoreAddr, 100_000_000)
		sdb.AddTRC10Balance(sstoreAddr, 1000007, 50_000)
		_ = sdb.WriteAssetIssue(1000007, &contractpb.AssetIssueContract{Id: "1000007", Name: []byte("TOK")})
	})

	grpcSrv := grpcapi.NewServer(b, "")
	httpAPI := tronapi.NewAPI(b)
	mux := http.NewServeMux()
	httpAPI.RegisterRoutes(mux)
	httpSrv := httptest.NewServer(mux)
	defer httpSrv.Close()

	// 1. Real VM detailed execution errors:
	// - gRPC TriggerConstantContract & EstimateEnergy -> CONTRACT_EXE_ERROR (empty non-REVERT envelope)
	// - HTTP /wallet/triggerconstantcontract -> OTHER_ERROR (empty non-REVERT envelope)
	// - HTTP /wallet/estimateenergy -> CONTRACT_EXE_ERROR (P2-R4-03!)
	// - REVERT on BOTH gRPC & HTTP EstimateEnergy returns exact "REVERT opcode executed" (P2-R5-05!)
	for _, tc := range []struct {
		name           string
		contract       tcommon.Address
		skipTrigHT     bool
		wantTrigPrefix string
		wantEstMsg     string
	}{
		{"invalidOpCodeError", invalidOpAddr, false, "class org.tron.core.vm.program.Program$IllegalOperationException : Invalid operation code: opCode[fe];", "Invalid operation code: opCode[fe];"},
		{"invalidJumpError", badJumpAddr, false, "class org.tron.core.vm.program.Program$BadJumpDestinationException : Operation with pc isn't 'JUMPDEST': PC[127];", "Operation with pc isn't 'JUMPDEST': PC[127];"},
		{"stackUnderflowError", underflowAddr, false, "class org.tron.core.vm.program.Program$StackTooSmallException : Expected stack size 1 but actual 0;", "Expected stack size 1 but actual 0;"},
		{"revertError", revertAddr, true, "", "REVERT opcode executed"},
	} {
		if !tc.skipTrigHT {
			gExt, err := grpcSrv.TriggerConstantContract(context.Background(), &contractpb.TriggerSmartContract{
				OwnerAddress:    owner[:],
				ContractAddress: tc.contract[:],
			})
			if err != nil {
				t.Fatalf("%s gRPC TriggerConstantContract transport err: %v", tc.name, err)
			}
			if gExt.GetResult().GetResult() || gExt.GetResult().GetCode() != apipb.Return_CONTRACT_EXE_ERROR ||
				gExt.GetTransaction() != nil || len(gExt.GetTxid()) != 0 || len(gExt.GetConstantResult()) != 0 || gExt.GetEnergyUsed() != 0 || gExt.GetEnergyPenalty() != 0 {
				t.Fatalf("%s gRPC TriggerConstantContract = %+v, want CONTRACT_EXE_ERROR with empty non-REVERT envelope", tc.name, gExt)
			}
			if tc.wantTrigPrefix != "" && string(gExt.GetResult().GetMessage()) != tc.wantTrigPrefix {
				t.Fatalf("%s gRPC TriggerConstantContract msg = %q, want %q", tc.name, string(gExt.GetResult().GetMessage()), tc.wantTrigPrefix)
			}
		}
		gEst, err := grpcSrv.EstimateEnergy(context.Background(), &contractpb.TriggerSmartContract{
			OwnerAddress:    owner[:],
			ContractAddress: tc.contract[:],
		})
		if err != nil {
			t.Fatalf("%s gRPC EstimateEnergy transport err: %v", tc.name, err)
		}
		if gEst.GetResult().GetResult() || gEst.GetResult().GetCode() != apipb.Return_CONTRACT_EXE_ERROR || gEst.GetEnergyRequired() != 0 {
			t.Fatalf("%s gRPC EstimateEnergy = %+v, want CONTRACT_EXE_ERROR", tc.name, gEst)
		}
		if tc.wantEstMsg != "" && string(gEst.GetResult().GetMessage()) != tc.wantEstMsg {
			t.Fatalf("%s gRPC EstimateEnergy message = %q, want %q", tc.name, string(gEst.GetResult().GetMessage()), tc.wantEstMsg)
		}

		payload := fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","visible":true}`,
			tcrypto.AddressToBase58(owner), tcrypto.AddressToBase58(tc.contract))
		if !tc.skipTrigHT {
			resp, err := http.Post(httpSrv.URL+"/wallet/triggerconstantcontract", "application/json", strings.NewReader(payload))
			if err != nil {
				t.Fatalf("%s HTTP triggerconstantcontract: %v", tc.name, err)
			}
			var hBody map[string]any
			_ = json.NewDecoder(resp.Body).Decode(&hBody)
			resp.Body.Close()
			resObj, _ := hBody["result"].(map[string]any)
			if resObj["code"] != "OTHER_ERROR" {
				t.Fatalf("%s HTTP triggerconstantcontract result = %+v, want code=OTHER_ERROR", tc.name, hBody)
			}
			if tc.wantTrigPrefix != "" && resObj["message"] != tc.wantTrigPrefix {
				t.Fatalf("%s HTTP triggerconstantcontract msg = %v, want %q", tc.name, resObj["message"], tc.wantTrigPrefix)
			}
			for _, forbidden := range []string{"transaction", "constant_result", "energy_used", "logs"} {
				if _, exists := hBody[forbidden]; exists {
					t.Fatalf("%s HTTP non-REVERT failure must omit %q, got %+v", tc.name, forbidden, hBody)
				}
			}
		}

		// P2-R4-03 + P2-R5-05: HTTP /wallet/estimateenergy MUST return CONTRACT_EXE_ERROR
		// (and exact "REVERT opcode executed" on REVERT) for non-timeout VM failures!
		estResp, err := http.Post(httpSrv.URL+"/wallet/estimateenergy", "application/json", strings.NewReader(payload))
		if err != nil {
			t.Fatalf("%s HTTP estimateenergy: %v", tc.name, err)
		}
		var estBody map[string]any
		_ = json.NewDecoder(estResp.Body).Decode(&estBody)
		estResp.Body.Close()
		estResObj, _ := estBody["result"].(map[string]any)
		if _, hasRes := estResObj["result"]; hasRes || estResObj["code"] != "CONTRACT_EXE_ERROR" {
			t.Fatalf("%s HTTP estimateenergy result = %+v, want omitted result + code=CONTRACT_EXE_ERROR", tc.name, estBody)
		}
		if tc.wantEstMsg != "" && estResObj["message"] != tc.wantEstMsg {
			t.Fatalf("%s HTTP estimateenergy message = %v, want %q", tc.name, estResObj["message"], tc.wantEstMsg)
		}
	}

	// 1a. P2-R5-04: HTTP /wallet/triggerconstantcontract & /wallet/estimateenergy MUST ignore JSON fee_limit
	// (succeeding via chain max_fee_limit / 100M budget), while a low chain max_fee_limit=420 produces OOE
	// CONTRACT_EXE_ERROR on HTTP & gRPC EstimateEnergy!
	lowFeeJSON := fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","fee_limit":420}`,
		hex.EncodeToString(owner[:]), hex.EncodeToString(sstoreAddr[:]))
	if resp, err := http.Post(httpSrv.URL+"/wallet/triggerconstantcontract", "application/json", strings.NewReader(lowFeeJSON)); err != nil {
		t.Fatalf("HTTP triggerconstantcontract low fee_limit: %v", err)
	} else {
		var body map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		if ro, _ := body["result"].(map[string]any); ro["result"] != true {
			t.Fatalf("HTTP triggerconstantcontract must ignore JSON fee_limit=420, got %+v", body)
		}
	}
	if resp, err := http.Post(httpSrv.URL+"/wallet/estimateenergy", "application/json", strings.NewReader(lowFeeJSON)); err != nil {
		t.Fatalf("HTTP estimateenergy low fee_limit: %v", err)
	} else {
		var body map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		if ro, _ := body["result"].(map[string]any); ro["result"] != true {
			t.Fatalf("HTTP estimateenergy must ignore JSON fee_limit=420, got %+v", body)
		}
	}
	sstoreCode := []byte{byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x00, byte(vm.SSTORE), byte(vm.STOP)}
	bLowCap, lowCapOwner := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
		"energy_fee":    420,
		"max_fee_limit": 420, // 1 energy < SSTORE cost
	}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		sdb.CreateAccount(sstoreAddr, corepb.AccountType_Contract)
		sdb.SetContract(sstoreAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: sstoreAddr[:]})
		sdb.SetCode(sstoreAddr, sstoreCode)
	})
	lowCapMux := http.NewServeMux()
	tronapi.NewAPI(bLowCap).RegisterRoutes(lowCapMux)
	lowCapHTTPSrv := httptest.NewServer(lowCapMux)
	defer lowCapHTTPSrv.Close()
	lowCapPayload := fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s"}`,
		hex.EncodeToString(lowCapOwner[:]), hex.EncodeToString(sstoreAddr[:]))
	if resp, err := http.Post(lowCapHTTPSrv.URL+"/wallet/estimateenergy", "application/json", strings.NewReader(lowCapPayload)); err != nil {
		t.Fatalf("low max_fee_limit HTTP estimateenergy: %v", err)
	} else {
		var body map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		if ro, _ := body["result"].(map[string]any); ro["result"] != nil || ro["code"] != "CONTRACT_EXE_ERROR" {
			t.Fatalf("low max_fee_limit HTTP estimateenergy = %+v, want omitted result + CONTRACT_EXE_ERROR", body)
		}
	}
	if gEst, err := grpcapi.NewServer(bLowCap, "").EstimateEnergy(context.Background(), &contractpb.TriggerSmartContract{
		OwnerAddress:    lowCapOwner[:],
		ContractAddress: sstoreAddr[:],
	}); err != nil || gEst.GetResult().GetCode() != apipb.Return_CONTRACT_EXE_ERROR {
		t.Fatalf("low max_fee_limit gRPC EstimateEnergy = (%+v, %v), want CONTRACT_EXE_ERROR", gEst, err)
	}

	// 1b. P2-R4-03: Escaping CPU timeout on HTTP /wallet/estimateenergy MUST map to OTHER_ERROR!
	b.constantCallTimeout = 15 * time.Millisecond
	timeoutPayload := fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s"}`,
		hex.EncodeToString(owner[:]), hex.EncodeToString(loopAddr[:]))
	tResp, err := http.Post(httpSrv.URL+"/wallet/estimateenergy", "application/json", strings.NewReader(timeoutPayload))
	b.constantCallTimeout = 0
	if err != nil {
		t.Fatalf("timeout HTTP estimateenergy: %v", err)
	}
	var tBody map[string]any
	_ = json.NewDecoder(tResp.Body).Decode(&tBody)
	tResp.Body.Close()
	tResObj, _ := tBody["result"].(map[string]any)
	if _, hasRes := tResObj["result"]; hasRes || tResObj["code"] != "OTHER_ERROR" {
		t.Fatalf("timeout HTTP estimateenergy result = %+v, want omitted result + code=OTHER_ERROR", tBody)
	}

	// 1c. P2-R4-04: Top-level self-transfer (TRX AND TRC10) maps to CONTRACT_VALIDATE_ERROR across
	// BOTH gRPC and HTTP (matching Java VMActuator.java:573-579 -> MUtil.transfer/transferToken)!
	for _, stc := range []struct {
		name     string
		req      *contractpb.TriggerSmartContract
		httpBody string
		wantMsg  string
	}{
		{
			name: "top-level-trx-self-transfer",
			req: &contractpb.TriggerSmartContract{
				OwnerAddress:    sstoreAddr[:],
				ContractAddress: sstoreAddr[:],
				CallValue:       100,
			},
			httpBody: fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","call_value":100,"visible":false}`,
				hex.EncodeToString(sstoreAddr[:]), hex.EncodeToString(sstoreAddr[:])),
			wantMsg: "Cannot transfer TRX to yourself.",
		},
		{
			name: "top-level-trc10-self-transfer",
			req: &contractpb.TriggerSmartContract{
				OwnerAddress:    sstoreAddr[:],
				ContractAddress: sstoreAddr[:],
				TokenId:         1000007,
				CallTokenValue:  50,
			},
			httpBody: fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","token_id":1000007,"call_token_value":50,"visible":false}`,
				hex.EncodeToString(sstoreAddr[:]), hex.EncodeToString(sstoreAddr[:])),
			wantMsg: "Cannot transfer asset to yourself.",
		},
	} {
		wantGRPCMsg := "Contract validate error : " + stc.wantMsg
		gExt, err := grpcSrv.TriggerConstantContract(context.Background(), stc.req)
		if err != nil || gExt.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR || string(gExt.GetResult().GetMessage()) != wantGRPCMsg {
			t.Fatalf("%s gRPC TriggerConstantContract = (%+v, %v), want CONTRACT_VALIDATE_ERROR %q", stc.name, gExt, err, wantGRPCMsg)
		}
		gEst, err := grpcSrv.EstimateEnergy(context.Background(), stc.req)
		if err != nil || gEst.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR || string(gEst.GetResult().GetMessage()) != wantGRPCMsg {
			t.Fatalf("%s gRPC EstimateEnergy = (%+v, %v), want CONTRACT_VALIDATE_ERROR %q", stc.name, gEst, err, wantGRPCMsg)
		}
		for _, ep := range []string{"/wallet/triggerconstantcontract", "/wallet/estimateenergy"} {
			hResp, err := http.Post(httpSrv.URL+ep, "application/json", strings.NewReader(stc.httpBody))
			if err != nil {
				t.Fatalf("%s HTTP %s: %v", stc.name, ep, err)
			}
			var hb map[string]any
			_ = json.NewDecoder(hResp.Body).Decode(&hb)
			hResp.Body.Close()
			ro, _ := hb["result"].(map[string]any)
			wantHexMsg := hex.EncodeToString([]byte(stc.wantMsg))
			if _, hasRes := ro["result"]; hasRes || ro["code"] != "CONTRACT_VALIDATE_ERROR" || ro["message"] != wantHexMsg {
				t.Fatalf("%s HTTP %s = %+v, want omitted result + CONTRACT_VALIDATE_ERROR msg=%s", stc.name, ep, hb, wantHexMsg)
			}
		}
	}
	// Verify internal CALL self-transfer (pre-Constantinople vm.ErrTransferFailed) is STILL
	// classified as CONTRACT_EXE_ERROR on gRPC (not globally reclassified to CONTRACT_VALIDATE_ERROR)!
	bPreConst, pcOwner := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
		"allow_tvm_constantinople": 0,
	}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		sdb.CreateAccount(internalSelfAddr, corepb.AccountType_Contract)
		sdb.AddBalance(internalSelfAddr, 100_000)
		sdb.SetContract(internalSelfAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: internalSelfAddr[:]})
		sdb.SetCode(internalSelfAddr, internalSelfCode)
	})
	pcGRPC := grpcapi.NewServer(bPreConst, "")
	pcExt, err := pcGRPC.TriggerConstantContract(context.Background(), &contractpb.TriggerSmartContract{
		OwnerAddress:    pcOwner[:],
		ContractAddress: internalSelfAddr[:],
	})
	if err != nil || pcExt.GetResult().GetCode() != apipb.Return_CONTRACT_EXE_ERROR {
		t.Fatalf("internal CALL self-transfer gRPC = (%+v, %v), want CONTRACT_EXE_ERROR (not CONTRACT_VALIDATE_ERROR)", pcExt, err)
	}

	// 2. Real deployment TriggerConstantContract through BOTH gRPC and HTTP:
	// Constructor returns its own 20-byte ADDRESS.
	addrInitCode := []byte{
		byte(vm.ADDRESS), byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	}
	gDep, err := grpcSrv.TriggerConstantContract(context.Background(), &contractpb.TriggerSmartContract{
		OwnerAddress: owner[:],
		Data:         addrInitCode,
	})
	if err != nil || !gDep.GetResult().GetResult() || gDep.GetTransaction() == nil {
		t.Fatalf("real gRPC deploy TriggerConstantContract = (%+v, %v)", gDep, err)
	}
	if gDep.GetTransaction().GetRet()[0].GetContractRet() != corepb.Transaction_Result_DEFAULT {
		t.Fatalf("real gRPC deploy ContractRet = %v, want DEFAULT", gDep.GetTransaction().GetRet()[0].GetContractRet())
	}
	createHash := types.NewTransactionFromPB(gDep.GetTransaction()).Hash()
	if len(gDep.GetTxid()) != 32 || bytes.Equal(gDep.GetTxid(), createHash[:]) {
		t.Fatalf("real gRPC deploy Txid = %x must be pre-conversion Trigger hash (not Create hash %x)", gDep.GetTxid(), createHash)
	}

	// HTTP /wallet/triggerconstantcontract deploy returns transaction.contract_address == 41 + constructor ADDRESS!
	httpDepPayload := fmt.Sprintf(`{"owner_address":"%s","data":"%s"}`,
		hex.EncodeToString(owner[:]), hex.EncodeToString(addrInitCode))
	hDepResp, err := http.Post(httpSrv.URL+"/wallet/triggerconstantcontract", "application/json", strings.NewReader(httpDepPayload))
	if err != nil {
		t.Fatalf("HTTP deploy triggerconstantcontract: %v", err)
	}
	var hDepBody map[string]any
	_ = json.NewDecoder(hDepResp.Body).Decode(&hDepBody)
	hDepResp.Body.Close()
	constRes, _ := hDepBody["constant_result"].([]any)
	txObj, _ := hDepBody["transaction"].(map[string]any)
	if len(constRes) != 1 || txObj == nil {
		t.Fatalf("HTTP deploy response incomplete: %+v", hDepBody)
	}
	addrWordHex, _ := constRes[0].(string)
	wantContractAddr := "41" + addrWordHex[24:]
	if gotContractAddr, _ := txObj["contract_address"].(string); gotContractAddr != wantContractAddr {
		t.Fatalf("HTTP deploy transaction.contract_address = %q, want %q matching constructor ADDRESS", gotContractAddr, wantContractAddr)
	}
}

// P1-R5-01: Non-MVCC async-commit head isolation for loadCommittedHeadDynamicPropertiesStrict
// and openPinnedHeadSession. Verifies both successful promotion and failed promotion:
//   - While block 1 is staged in-flight at commitTailTestHook("promotion") (head is still block 0),
//     headDynamicPropertiesStrict() and GetAccount / GetAccountById / GetAccountResource / GetAccountNet
//     with a cold headDPCache settle against the async commit instead of reading uncommitted block-1
//     DPs under block-0's hash.
//   - On promotion failure (commitErr != nil), all readers fail closed and headDPCache stays unpoisoned.
func TestTronBackend_Round6NonMVCCAsyncCommitHeadIsolation(t *testing.T) {
	setupChain := func(t *testing.T) (*BlockChain, *TronBackend, tcommon.Address, []byte, *types.Block) {
		t.Helper()
		diskdb := ethrawdb.NewMemoryDatabase()
		sdb := state.NewDatabase(diskdb)
		owner := testProcessorAddr(1)
		witness := testProcessorAddr(2)
		acctID := []byte("async-iso-user")
		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Accounts:  []params.GenesisAccount{{Address: owner, Balance: 100_000_000_000}},
			Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
			DynamicProperties: map[string]int64{
				"maintenance_time_interval": 3000,
				"next_maintenance_time":     6000,
				"allow_same_token_name":     0,
				"max_fee_limit":             1_000_000_000,
				"total_net_limit":           43_200_000_000,
				"total_net_weight":          1000,
				"free_net_limit":            1500,
			},
		}
		_, gHash, err := SetupGenesisBlock(diskdb, genesis)
		if err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}
		gRoot := rawdb.ReadGenesisStateRoot(diskdb)
		st, err := state.New(gRoot, sdb)
		if err != nil {
			t.Fatalf("state.New: %v", err)
		}
		st.SetNetUsage(owner, 60_000)
		st.SetFreeNetUsage(owner, 40_000)
		st.SetTRC10BalanceByName(owner, []byte("TOK"), 1000)
		st.SetTRC10Balance(owner, 1000001, 1000)
		st.SetFreeAssetNetUsage(owner, "TOK", 20_000)
		st.SetFreeAssetNetUsageV2(owner, "1000001", 20_000)
		st.SetLatestAssetOperationTime(owner, "TOK", 0)
		st.SetLatestAssetOperationTimeV2(owner, "1000001", 0)
		asset := &contractpb.AssetIssueContract{
			Id:                      "1000001",
			Name:                    []byte("TOK"),
			FreeAssetNetLimit:       50_000,
			PublicFreeAssetNetLimit: 50_000,
		}
		if err := st.WriteAssetIssue(1000001, asset); err != nil {
			t.Fatalf("WriteAssetIssue: %v", err)
		}
		if err := st.WriteAssetIssueByName([]byte("TOK"), asset); err != nil {
			t.Fatalf("WriteAssetIssueByName: %v", err)
		}
		st.SetAccountId(owner, string(acctID))
		if err := st.WriteAccountIdIndex(acctID, owner); err != nil {
			t.Fatalf("WriteAccountIdIndex: %v", err)
		}
		// Seed a pending approved governance proposal that activates at maintenance (block 2, ts=6000;
		// block 1 skips maintenance per java-tron Manager.processBlock) flipping allow_same_token_name=1
		// (param #15) and max_fee_limit=5_000_000_000 (param #47).
		if err := st.WriteProposal(1, &rawdb.Proposal{
			ID:       1,
			Proposer: witness,
			Parameters: map[int64]int64{
				15: 1,             // ALLOW_SAME_TOKEN_NAME -> 1
				47: 5_000_000_000, // MAX_FEE_LIMIT -> 5_000_000_000
			},
			ExpirationTime: 6000,
			CreateTime:     0,
			Approvals:      []tcommon.Address{witness},
			State:          int32(corepb.Proposal_PENDING),
		}); err != nil {
			t.Fatalf("WriteProposal: %v", err)
		}
		if err := st.WriteProposalIndex([]int64{1}); err != nil {
			t.Fatalf("WriteProposalIndex: %v", err)
		}
		dp := state.LoadDynamicProperties(diskdb, st)
		dp.SetLatestProposalNum(1)
		dp.FlushRooted(st)
		dp.Flush(diskdb)
		newRoot, err := commitGenesisFixture(t, diskdb, st)
		if err != nil {
			t.Fatalf("commitGenesisFixture: %v", err)
		}
		rawdb.WriteGenesisStateRoot(diskdb, newRoot)
		rawdb.WriteBlockStateRoot(diskdb, gHash, newRoot)

		bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
		if err != nil {
			t.Fatalf("NewBlockChain: %v", err)
		}
		t.Cleanup(func() { bc.Close() })

		// Commit block 1 synchronously so block 2 is the maintenance/proposal-activation block.
		blk1 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         1,
					Timestamp:      3000,
					ParentHash:     bc.CurrentBlock().Hash().Bytes(),
					WitnessAddress: witness[:],
				},
			},
		})
		if err := bc.InsertBlock(blk1); err != nil {
			t.Fatalf("InsertBlock(1): %v", err)
		}
		bc.SetAsyncCommit(true)

		blk2 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         2,
					Timestamp:      6000,
					ParentHash:     blk1.Hash().Bytes(),
					WitnessAddress: witness[:],
				},
			},
		})
		return bc, NewTronBackend(bc, nil), owner, acctID, blk2
	}

	t.Run("promotion-succeeds", func(t *testing.T) {
		bc, backend, owner, acctID, blk2 := setupChain(t)
		entered := make(chan struct{})
		release := make(chan error, 1)
		bc.commitTailTestHook = func(stage string, job *commitJob) error {
			if stage == "promotion" && job.block.Number() == 2 {
				close(entered)
				return <-release
			}
			return nil
		}
		defer func() { bc.commitTailTestHook = nil }()

		sess := bc.BeginInsertSession()
		if err := sess.Insert([]*types.Block{blk2}); err != nil {
			release <- nil
			_ = sess.Finish()
			t.Fatalf("InsertSession.Insert: %v", err)
		}
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			release <- nil
			_ = sess.Finish()
			t.Fatal("async commit worker did not reach promotion hook")
		}

		// Clear headDPCache while chainmu is free, block 2 is staged in-flight, and head is still block 1.
		backend.headDPCache.Store(nil)
		if got := bc.CurrentBlock().Number(); got != 1 {
			release <- nil
			_ = sess.Finish()
			t.Fatalf("expected head=1 while paused at promotion, got %d", got)
		}

		type dpResult struct {
			dp  *state.DynamicProperties
			err error
		}
		dpCh := make(chan dpResult, 1)
		dpStarted := make(chan struct{})
		acctStarted := make(chan struct{})
		acctIDStarted := make(chan struct{})
		resStarted := make(chan struct{})
		netStarted := make(chan struct{})
		go func() {
			close(dpStarted)
			dp, err := backend.headDynamicPropertiesStrict()
			dpCh <- dpResult{dp, err}
		}()
		type acctRes struct {
			acc *types.Account
			err error
		}
		type resRes struct {
			res *tronapi.AccountResource
			err error
		}
		type netRes struct {
			net *apipb.AccountNetMessage
			err error
		}
		getAcctCh := make(chan acctRes, 1)
		getAcctIDCh := make(chan acctRes, 1)
		getResCh := make(chan resRes, 1)
		getNetCh := make(chan netRes, 1)
		go func() {
			close(acctStarted)
			acc, err := backend.GetAccount(owner)
			getAcctCh <- acctRes{acc, err}
		}()
		go func() {
			close(acctIDStarted)
			acc, err := backend.GetAccountById(acctID)
			getAcctIDCh <- acctRes{acc, err}
		}()
		go func() {
			close(resStarted)
			r, err := backend.GetAccountResource(owner)
			getResCh <- resRes{r, err}
		}()
		go func() {
			close(netStarted)
			n, err := backend.GetAccountNet(owner)
			getNetCh <- netRes{n, err}
		}()

		<-dpStarted
		<-acctStarted
		<-acctIDStarted
		<-resStarted
		<-netStarted
		// All 5 readers must block waiting for async settlement rather than returning uncommitted block-2 state under block 1.
		select {
		case res := <-dpCh:
			release <- nil
			_ = sess.Finish()
			t.Fatalf("headDynamicPropertiesStrict returned prematurely before promotion: dp=%v err=%v", res.dp, res.err)
		case res := <-getAcctCh:
			release <- nil
			_ = sess.Finish()
			t.Fatalf("GetAccount returned prematurely before promotion: acc=%v err=%v", res.acc, res.err)
		case res := <-getAcctIDCh:
			release <- nil
			_ = sess.Finish()
			t.Fatalf("GetAccountById returned prematurely before promotion: acc=%v err=%v", res.acc, res.err)
		case res := <-getResCh:
			release <- nil
			_ = sess.Finish()
			t.Fatalf("GetAccountResource returned prematurely before promotion: res=%v err=%v", res.res, res.err)
		case res := <-getNetCh:
			release <- nil
			_ = sess.Finish()
			t.Fatalf("GetAccountNet returned prematurely before promotion: net=%v err=%v", res.net, res.err)
		case <-time.After(30 * time.Millisecond):
		}

		// Allow block 2 promotion to succeed.
		release <- nil
		if err := sess.Finish(); err != nil {
			t.Fatalf("InsertSession.Finish: %v", err)
		}

		dpRes := <-dpCh
		if dpRes.err != nil {
			t.Fatalf("headDynamicPropertiesStrict after promotion: %v", dpRes.err)
		}
		if dpRes.dp.LatestBlockHeaderNumber() != 2 || !dpRes.dp.AllowSameTokenName() || dpRes.dp.MaxFeeLimit() != 5_000_000_000 {
			t.Fatalf("committed block-2 DP mismatch: num=%d allowSame=%v maxFee=%d",
				dpRes.dp.LatestBlockHeaderNumber(), dpRes.dp.AllowSameTokenName(), dpRes.dp.MaxFeeLimit())
		}
		// Compute exact expected block-2 (slot 2) recovered usages vs slot 1 so wrong recovery
		// timestamps (slot 1 vs slot 2) can NEVER pass!
		wantNetSlot2 := recoverUsageWithHarden(60_000, 0, 2, false)
		wantFreeNetSlot2 := recoverUsageWithHarden(40_000, 0, 2, false)
		wantAssetSlot2 := recoverUsageWithHarden(20_000, 0, 2, false)
		wantAssetSlot1 := recoverUsageWithHarden(20_000, 0, 1, false)
		if wantAssetSlot2 == wantAssetSlot1 || wantAssetSlot2 >= 20_000 {
			t.Fatalf("fixture sanity: slot2=%d slot1=%d must differ and be < 20000", wantAssetSlot2, wantAssetSlot1)
		}
		// Verify all 4 account readers returned exact block-2 recovered usage under AllowSameTokenName=true
		// (where V2 asset key "1000001" is recovered/selected instead of legacy V1 "TOK"!).
		gotAcc := <-getAcctCh
		if gotAcc.err != nil || gotAcc.acc == nil {
			t.Fatalf("GetAccount after promotion = (%v, %v)", gotAcc.acc, gotAcc.err)
		}
		gotAccID := <-getAcctIDCh
		if gotAccID.err != nil || gotAccID.acc == nil {
			t.Fatalf("GetAccountById after promotion = (%v, %v)", gotAccID.acc, gotAccID.err)
		}
		for name, acc := range map[string]*types.Account{"GetAccount": gotAcc.acc, "GetAccountById": gotAccID.acc} {
			if acc.Proto().GetNetUsage() != wantNetSlot2 || acc.Proto().GetFreeNetUsage() != wantFreeNetSlot2 {
				t.Fatalf("%s expected exact slot-2 NetUsage=%d FreeNetUsage=%d, got (%d, %d)",
					name, wantNetSlot2, wantFreeNetSlot2, acc.Proto().GetNetUsage(), acc.Proto().GetFreeNetUsage())
			}
			if gotV2 := acc.Proto().GetFreeAssetNetUsageV2()["1000001"]; gotV2 != wantAssetSlot2 {
				t.Fatalf("%s expected exact slot-2 FreeAssetNetUsageV2[1000001]=%d (slot1=%d), got %d", name, wantAssetSlot2, wantAssetSlot1, gotV2)
			}
			if gotV1 := acc.Proto().GetFreeAssetNetUsage()["TOK"]; gotV1 != 20_000 {
				t.Fatalf("%s expected untouched legacy FreeAssetNetUsage[TOK]==20000 under AllowSameTokenName=true, got %d", name, gotV1)
			}
		}
		gotRes := <-getResCh
		if gotRes.err != nil || gotRes.res == nil {
			t.Fatalf("GetAccountResource after promotion = (%+v, %v)", gotRes.res, gotRes.err)
		}
		if gotRes.res.FreeNetUsed != wantFreeNetSlot2 || gotRes.res.NetUsed != wantNetSlot2 {
			t.Fatalf("GetAccountResource expected exact slot-2 FreeNetUsed=%d NetUsed=%d, got (%d, %d)",
				wantFreeNetSlot2, wantNetSlot2, gotRes.res.FreeNetUsed, gotRes.res.NetUsed)
		}
		if gotV2, hasV2 := gotRes.res.AssetNetUsed["1000001"]; !hasV2 || gotV2 != wantAssetSlot2 {
			t.Fatalf("GetAccountResource expected exact slot-2 AssetNetUsed[1000001]=%d, got %+v", wantAssetSlot2, gotRes.res.AssetNetUsed)
		}
		if _, hasV1 := gotRes.res.AssetNetUsed["TOK"]; hasV1 {
			t.Fatalf("GetAccountResource must not emit legacy V1 TOK under AllowSameTokenName=true, got %+v", gotRes.res.AssetNetUsed)
		}
		gotNet := <-getNetCh
		if gotNet.err != nil || gotNet.net == nil {
			t.Fatalf("GetAccountNet after promotion = (%+v, %v)", gotNet.net, gotNet.err)
		}
		if gotNet.net.GetFreeNetUsed() != wantFreeNetSlot2 || gotNet.net.GetNetUsed() != wantNetSlot2 {
			t.Fatalf("GetAccountNet expected exact slot-2 FreeNetUsed=%d NetUsed=%d, got (%d, %d)",
				wantFreeNetSlot2, wantNetSlot2, gotNet.net.GetFreeNetUsed(), gotNet.net.GetNetUsed())
		}
		if gotV2, hasV2 := gotNet.net.GetAssetNetUsed()["1000001"]; !hasV2 || gotV2 != wantAssetSlot2 {
			t.Fatalf("GetAccountNet expected exact slot-2 AssetNetUsed[1000001]=%d, got %+v", wantAssetSlot2, gotNet.net.GetAssetNetUsed())
		}
		if _, hasV1 := gotNet.net.GetAssetNetUsed()["TOK"]; hasV1 {
			t.Fatalf("GetAccountNet must not emit legacy V1 TOK under AllowSameTokenName=true, got %+v", gotNet.net.GetAssetNetUsed())
		}
		// Cache must NEVER hold block 1's hash with block 2's DPs.
		if cached := backend.headDPCache.Load(); cached != nil && cached.headNum == 1 {
			t.Fatalf("headDPCache was poisoned with block-1 entry %+v", cached)
		}
	})

	t.Run("promotion-fails-closes-readers", func(t *testing.T) {
		bc, backend, owner, acctID, blk2 := setupChain(t)
		entered := make(chan struct{})
		release := make(chan error, 1)
		bc.commitTailTestHook = func(stage string, job *commitJob) error {
			if stage == "promotion" && job.block.Number() == 2 {
				close(entered)
				return <-release
			}
			return nil
		}
		defer func() { bc.commitTailTestHook = nil }()

		sess := bc.BeginInsertSession()
		if err := sess.Insert([]*types.Block{blk2}); err != nil {
			release <- nil
			_ = sess.Finish()
			t.Fatalf("InsertSession.Insert: %v", err)
		}
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			release <- nil
			_ = sess.Finish()
			t.Fatal("async commit worker did not reach promotion hook")
		}

		backend.headDPCache.Store(nil)
		dpErrCh := make(chan error, 1)
		dpFailStarted := make(chan struct{})
		go func() {
			close(dpFailStarted)
			_, err := backend.headDynamicPropertiesStrict()
			dpErrCh <- err
		}()
		<-dpFailStarted
		select {
		case err := <-dpErrCh:
			release <- nil
			_ = sess.Finish()
			t.Fatalf("headDynamicPropertiesStrict returned prematurely before promotion failure: %v", err)
		case <-time.After(30 * time.Millisecond):
		}

		// Fail block-1 promotion: commitErr must propagate fail-closed to in-flight and subsequent readers.
		release <- errors.New("injected promotion failure")
		bc.WaitForCommitSettled()
		defer func() { _ = sess.Finish() }()

		if err := <-dpErrCh; err == nil || !strings.Contains(err.Error(), "injected promotion failure") {
			t.Fatalf("in-flight headDynamicPropertiesStrict err = %v, want injected promotion failure", err)
		}
		if backend.headDPCache.Load() != nil {
			t.Fatalf("headDPCache must stay empty after failed promotion, got %+v", backend.headDPCache.Load())
		}
		// Subsequent calls with commitPending idle (pending == 0) must STILL observe commitErr fail-closed!
		if _, err := backend.headDynamicPropertiesStrict(); err == nil || !strings.Contains(err.Error(), "injected promotion failure") {
			t.Fatalf("post-failure headDynamicPropertiesStrict err = %v, want injected promotion failure", err)
		}
		if _, err := backend.GetAccount(owner); err == nil || !strings.Contains(err.Error(), "injected promotion failure") {
			t.Fatalf("post-failure GetAccount err = %v, want injected promotion failure", err)
		}
		if _, err := backend.GetAccountById(acctID); err == nil || !strings.Contains(err.Error(), "injected promotion failure") {
			t.Fatalf("post-failure GetAccountById err = %v, want injected promotion failure", err)
		}
		if _, err := backend.GetAccountResource(owner); err == nil || !strings.Contains(err.Error(), "injected promotion failure") {
			t.Fatalf("post-failure GetAccountResource err = %v, want injected promotion failure", err)
		}
		if _, err := backend.GetAccountNet(owner); err == nil || !strings.Contains(err.Error(), "injected promotion failure") {
			t.Fatalf("post-failure GetAccountNet err = %v, want injected promotion failure", err)
		}
	})

	// P2-R6-01 + P2-R7-01: Warm headDPCache AND separate head DP/system readers
	// (GetChainParameters, ListExchanges, GetExchangeByID, SolidifiedBlockNumStrict,
	// gRPC DatabaseServer.GetDynamicProperties, headSystemStateStrict) MUST ALL fail
	// closed when async commit promotion fails even while the warm block-1 cache survives!
	t.Run("warm-cache-promotion-fails-closes-GetChainParameters", func(t *testing.T) {
		bc, backend, owner, _, blk2 := setupChain(t)
		// Warm headDPCache at block 1 before starting the failing block-2 async commit.
		if params, err := backend.GetChainParameters(); err != nil || len(params) == 0 {
			t.Fatalf("warm GetChainParameters at block 1 = (%d, %v)", len(params), err)
		}
		cachedBefore := backend.headDPCache.Load()
		if cachedBefore == nil || cachedBefore.headNum != 1 {
			t.Fatalf("expected warm headDPCache at block 1, got %+v", cachedBefore)
		}

		entered := make(chan struct{})
		release := make(chan error, 1)
		bc.commitTailTestHook = func(stage string, job *commitJob) error {
			if stage == "promotion" && job.block.Number() == 2 {
				close(entered)
				return <-release
			}
			return nil
		}
		defer func() { bc.commitTailTestHook = nil }()

		sess := bc.BeginInsertSession()
		if err := sess.Insert([]*types.Block{blk2}); err != nil {
			release <- nil
			_ = sess.Finish()
			t.Fatalf("InsertSession.Insert: %v", err)
		}
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			release <- nil
			_ = sess.Finish()
			t.Fatal("async commit worker did not reach promotion hook")
		}
		release <- errors.New("injected warm promotion failure")
		bc.WaitForCommitSettled()
		defer func() { _ = sess.Finish() }()

		// Confirm the exact warm block-1 cache entry & matching stateSeq survived failed promotion.
		cachedAfter := backend.headDPCache.Load()
		if cachedAfter != cachedBefore || cachedAfter.stateSeq != bc.HeadStateSeq() {
			t.Fatalf("expected warm headDPCache entry to survive failed promotion: before=%+v after=%+v seq=%d",
				cachedBefore, cachedAfter, bc.HeadStateSeq())
		}
		if _, err := backend.GetChainParameters(); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("warm GetChainParameters after failed promotion err = %v, want injected warm promotion failure", err)
		}
		if _, err := backend.headDynamicPropertiesStrict(); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("warm headDynamicPropertiesStrict after failed promotion err = %v, want injected warm promotion failure", err)
		}
		if _, err := backend.GetAccount(owner); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("GetAccount after failed promotion err = %v, want injected warm promotion failure", err)
		}
		if _, err := backend.ListExchanges(); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("ListExchanges after failed promotion err = %v, want injected warm promotion failure", err)
		}
		if _, err := backend.GetExchangeByID(1); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("GetExchangeByID after failed promotion err = %v, want injected warm promotion failure", err)
		}
		if _, err := backend.SolidifiedBlockNumStrict(); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("SolidifiedBlockNumStrict after failed promotion err = %v, want injected warm promotion failure", err)
		}
		if _, err := backend.LatestPbftBlockNum(); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("LatestPbftBlockNum after failed promotion err = %v, want injected warm promotion failure", err)
		}
		if sess2, _, err := backend.openPinnedHeadState(); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			if sess2 != nil {
				sess2.Close()
			}
			t.Fatalf("openPinnedHeadState after failed promotion err = %v, want injected warm promotion failure", err)
		}
		// P2-R8-02 & P2-R8-03: Every remaining head reader, ValidateTransaction, and Solidity/PBFT endpoint MUST fail closed.
		destAddr := testProcessorAddr(0x55)
		if _, err := backend.ListWitnesses(); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("ListWitnesses after failed promotion err = %v", err)
		}
		if _, err := backend.ListProposals(); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("ListProposals after failed promotion err = %v", err)
		}
		if _, err := backend.GetDelegatedResource(owner, destAddr); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("GetDelegatedResource after failed promotion err = %v", err)
		}
		if _, err := backend.GetDelegatedResourceV2(owner, destAddr); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("GetDelegatedResourceV2 after failed promotion err = %v", err)
		}
		if _, err := backend.GetDelegatedResourceAccountIndex(owner); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("GetDelegatedResourceAccountIndex after failed promotion err = %v", err)
		}
		if _, err := backend.GetDelegatedResourceAccountIndexV2(owner); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("GetDelegatedResourceAccountIndexV2 after failed promotion err = %v", err)
		}
		if _, err := backend.CanDelegateResource(owner, 0, corepb.ResourceCode_BANDWIDTH); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("CanDelegateResource after failed promotion err = %v", err)
		}
		if _, err := backend.GetCanWithdrawUnfreezeAmount(owner, 6000); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("GetCanWithdrawUnfreezeAmount after failed promotion err = %v", err)
		}
		if _, err := backend.GetAvailableUnfreezeCount(owner); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("GetAvailableUnfreezeCount after failed promotion err = %v", err)
		}
		if _, err := backend.GetReward(owner); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("GetReward after failed promotion err = %v", err)
		}
		if _, err := backend.GetBalance(owner); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("GetBalance after failed promotion err = %v", err)
		}
		if _, err := backend.GetStorageAt(owner, tcommon.Hash{}); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("GetStorageAt after failed promotion err = %v", err)
		}
		if _, err := backend.GasPriceAt(6000); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("GasPriceAt after failed promotion err = %v", err)
		}
		txPB, err := tronapi.BuildTransaction(1, bc.CurrentBlock().Hash().Bytes(), 3000, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
			OwnerAddress: owner[:],
			ToAddress:    destAddr[:],
			Amount:       100,
		}, 0)
		if err != nil {
			t.Fatalf("BuildTransaction: %v", err)
		}
		if err := backend.ValidateTransaction(types.NewTransactionFromPB(txPB)); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("ValidateTransaction after failed promotion err = %v, want injected warm promotion failure", err)
		}
		dbSrv := grpcapi.NewDatabaseServer(backend)
		if _, err := dbSrv.GetDynamicProperties(context.Background(), &apipb.EmptyMessage{}); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("gRPC Database.GetDynamicProperties after failed promotion err = %v, want injected warm promotion failure", err)
		}
		solidSrv := grpcapi.NewSolidityServer(backend)
		if _, err := solidSrv.GetNowBlock(context.Background(), &apipb.EmptyMessage{}); err == nil || !strings.Contains(err.Error(), "injected warm promotion failure") {
			t.Fatalf("gRPC Solidity.GetNowBlock after failed promotion err = %v, want injected warm promotion failure", err)
		}
		mux := http.NewServeMux()
		tronapi.NewAPI(backend).RegisterRoutes(mux)
		for _, ep := range []string{"/walletsolidity/getnowblock", "/walletpbft/getnowblock"} {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, ep, strings.NewReader(`{}`)))
			if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "injected warm promotion failure") {
				t.Fatalf("HTTP %s after failed promotion = (%d, %q), want 500 with injected warm promotion failure", ep, rec.Code, rec.Body.String())
			}
		}
	})
}

// P2-R5-01: Failed native TRON feature opcodes (FREEZEBALANCEV2) inside both a succeeded child
// frame AND the outer frame before outer REVERT must keep Rejected==true while the succeeded
// child CALL internal transaction stays Rejected==false — on BOTH untraced REVERT replay and
// GTRON_TVM_TRACE fanout. Also verifies fail-closed rejection when REVERT replay diverges.
func TestTronBackend_Round6RevertFailedNativeOpcodeAndReplayDivergence(t *testing.T) {
	childAddr := testProcessorAddr(0xc1)
	outerAddr := testProcessorAddr(0xc2)

	// Child executes a failing FREEZEBALANCEV2 (amount=0 < 1 TRX -> pushes 0 and marks internalTx Rejected=true)
	// then returns cleanly via STOP (so child CALL succeeds!).
	// Stack for FREEZEBALANCEV2 (0xDA): pops resourceType (top), then amount.
	childCode := []byte{
		byte(vm.PUSH1), 0x00, // amount = 0 (< 1 TRX -> rejected)
		byte(vm.PUSH1), 0x00, // resourceType = BANDWIDTH (0)
		byte(vm.FREEZEBALANCEV2),
		byte(vm.POP),
		byte(vm.STOP),
	}

	// Outer:
	//   1. CALL childAddr (succeeds -> itx[0] "call" Rejected=false; child's itx[1] "freezeBalanceV2ForBANDWIDTH" Rejected=true)
	//   2. Failing FREEZEBALANCEV2 in outer frame (itx[2] "freezeBalanceV2ForBANDWIDTH" Rejected=true)
	//   3. LOG0 (emits 1 outer log that must be preserved on REVERT)
	//   4. REVERT (outer frame reverts)
	var outerCode []byte
	outerCode = append(outerCode,
		byte(vm.PUSH1), 0x00, // retSize
		byte(vm.PUSH1), 0x00, // retOffset
		byte(vm.PUSH1), 0x00, // argsSize
		byte(vm.PUSH1), 0x00, // argsOffset
		byte(vm.PUSH1), 0x00, // value
		byte(vm.PUSH20),
	)
	outerCode = append(outerCode, childAddr[1:]...)
	outerCode = append(outerCode,
		byte(vm.PUSH3), 0x05, 0x00, 0x00, // gas
		byte(vm.CALL),
		byte(vm.POP),
		// Outer failing FREEZEBALANCEV2:
		byte(vm.PUSH1), 0x00, // amount = 0 (< 1 TRX -> rejected)
		byte(vm.PUSH1), 0x00, // resourceType = BANDWIDTH (0)
		byte(vm.FREEZEBALANCEV2),
		byte(vm.POP),
		// Emit outer LOG0:
		byte(vm.PUSH1), 0x00,
		byte(vm.PUSH1), 0x00,
		byte(vm.LOG0),
		// Outer REVERT:
		byte(vm.PUSH1), 0x00,
		byte(vm.PUSH1), 0x00,
		byte(vm.REVERT),
	)

	b, owner := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
		"unfreeze_delay_days": 14, // enables StakingV2 (FREEZEBALANCEV2)
	}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		for _, pair := range []struct {
			addr tcommon.Address
			code []byte
		}{
			{childAddr, childCode},
			{outerAddr, outerCode},
		} {
			sdb.CreateAccount(pair.addr, corepb.AccountType_Contract)
			sdb.SetContract(pair.addr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: pair.addr[:]})
			sdb.SetCode(pair.addr, pair.code)
		}
	})

	verifyResult := func(t *testing.T, mode string) {
		t.Helper()
		res, err := b.TriggerConstantContractWithOptionsContext(context.Background(), owner, outerAddr, nil, tronapi.ContractCallOptions{})
		if !errors.Is(err, vm.ErrExecutionReverted) || res == nil || !res.Reverted {
			t.Fatalf("%s: expected REVERT, got res=%+v err=%v", mode, res, err)
		}
		if len(res.Logs) != 1 {
			t.Fatalf("%s: logs count = %d, want 1", mode, len(res.Logs))
		}
		if len(res.InternalTransactions) != 3 {
			t.Fatalf("%s: internal transactions count = %d, want 3: %+v", mode, len(res.InternalTransactions), res.InternalTransactions)
		}
		// itx[0]: succeeded child CALL -> Rejected=false
		// itx[1]: failed FREEZEBALANCEV2 inside succeeded child -> Rejected=true
		// itx[2]: failed FREEZEBALANCEV2 in outer frame before REVERT -> Rejected=true
		wantRejected := []bool{false, true, true}
		for i, want := range wantRejected {
			it := res.InternalTransactions[i]
			if it.GetRejected() != want {
				t.Fatalf("%s: itx[%d] (note=%q) Rejected=%v, want %v (all=%+v)",
					mode, i, string(it.GetNote()), it.GetRejected(), want, res.InternalTransactions)
			}
		}
	}

	t.Run("untraced-revert-replay", func(t *testing.T) {
		t.Setenv("GTRON_TVM_TRACE", "")
		verifyResult(t, "untraced")
	})
	t.Run("traced-fanout", func(t *testing.T) {
		t.Setenv("GTRON_TVM_TRACE", filepath.Join(t.TempDir(), "tvm-trace.log"))
		verifyResult(t, "traced")
	})

	// Fail-closed replay divergence checks:
	// Use BLOCKHASH(0) on a 1-block chain backed by auditInterceptKV so primary reads real
	// non-zero genesis hash while REVERT replay reads a zero hash!
	t.Run("replay-divergence-fails-closed", func(t *testing.T) {
		t.Setenv("GTRON_TVM_TRACE", "")
		memDB := ethrawdb.NewMemoryDatabase()
		intercept := &auditInterceptKV{Database: memDB}
		sdb := state.NewDatabase(intercept)
		divOwner := testProcessorAddr(1)
		witness := testProcessorAddr(2)
		divErrAddr := testProcessorAddr(0xc5)
		divCntAddr := testProcessorAddr(0xc6)
		divIDAddr := testProcessorAddr(0xc8)
		noopAddr := testProcessorAddr(0xc7)
		altNoopAddr := testProcessorAddr(0xc9)

		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Accounts:  []params.GenesisAccount{{Address: divOwner, Balance: 100_000_000_000}},
			Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
			DynamicProperties: map[string]int64{
				"allow_creation_of_contracts": 1,
				"energy_fee":                  420,
				"max_fee_limit":               15_000_000_000,
			},
		}
		_, gHash, err := SetupGenesisBlock(intercept, genesis)
		if err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}

		// Contract A (replayErr == nil divergence):
		//   if BLOCKHASH(0) != gHash -> STOP (succeeds on replay!)
		//   else -> LOG0 + REVERT (reverts on primary!)
		// Offsets:
		//   0: PUSH1 0x00 (2)
		//   2: BLOCKHASH (1)
		//   3: PUSH32 <gHash> (33) -> pc 36
		//  36: EQ (1)
		//  37: ISZERO (1)
		//  38: PUSH1 51 (2)
		//  40: JUMPI (1) -> pc 41
		//  41: PUSH1 0, PUSH1 0, LOG0 (5) -> pc 46
		//  46: PUSH1 0, PUSH1 0, REVERT (5) -> pc 51
		//  51: JUMPDEST (1), STOP (1)
		var divErrCode []byte
		divErrCode = append(divErrCode, byte(vm.PUSH1), 0x00, byte(vm.BLOCKHASH), byte(vm.PUSH32))
		divErrCode = append(divErrCode, gHash[:]...)
		divErrCode = append(divErrCode,
			byte(vm.EQ), byte(vm.ISZERO), byte(vm.PUSH1), 51, byte(vm.JUMPI),
			byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.LOG0),
			byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.REVERT),
			byte(vm.JUMPDEST), byte(vm.STOP),
		)

		// Contract B (replayITXCount divergence):
		//   if BLOCKHASH(0) != gHash -> skip CALL, then REVERT (0 itxs on replay!)
		//   else -> CALL noopAddr (1 itx on primary!), then REVERT!
		var callSeq []byte
		callSeq = append(callSeq,
			byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00,
			byte(vm.PUSH20),
		)
		callSeq = append(callSeq, noopAddr[1:]...)
		callSeq = append(callSeq, byte(vm.PUSH2), 0x20, 0x00, byte(vm.CALL), byte(vm.POP))
		jumpDest := byte(41 + len(callSeq))
		var divCntCode []byte
		divCntCode = append(divCntCode, byte(vm.PUSH1), 0x00, byte(vm.BLOCKHASH), byte(vm.PUSH32))
		divCntCode = append(divCntCode, gHash[:]...)
		divCntCode = append(divCntCode, byte(vm.EQ), byte(vm.ISZERO), byte(vm.PUSH1), jumpDest, byte(vm.JUMPI))
		divCntCode = append(divCntCode, callSeq...)
		divCntCode = append(divCntCode,
			byte(vm.JUMPDEST),
			byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.REVERT),
		)

		// Contract C (equal-length replay identity divergence — P2-R6-03):
		//   if BLOCKHASH(0) == gHash -> CALL noopAddr (1 itx, hash A), then REVERT
		//   else -> CALL altNoopAddr (1 itx, hash B — SAME length 1, DIFFERENT hash!), then REVERT!
		buildCall := func(target tcommon.Address) []byte {
			var seq []byte
			seq = append(seq,
				byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00,
				byte(vm.PUSH20),
			)
			seq = append(seq, target[1:]...)
			seq = append(seq, byte(vm.PUSH2), 0x20, 0x00, byte(vm.CALL), byte(vm.POP))
			return seq
		}
		callPrimary := buildCall(noopAddr)
		callReplay := buildCall(altNoopAddr)
		// Layout:
		//   0..40:  PUSH1 0, BLOCKHASH, PUSH32 <gHash>, EQ, ISZERO, PUSH1 <altDest>, JUMPI (41 bytes)
		//   41..:   callPrimary + PUSH1 0, PUSH1 0, REVERT (len(callPrimary) + 5)
		//   altDest: JUMPDEST + callReplay + PUSH1 0, PUSH1 0, REVERT
		altDest := byte(41 + len(callPrimary) + 5)
		var divIDCode []byte
		divIDCode = append(divIDCode, byte(vm.PUSH1), 0x00, byte(vm.BLOCKHASH), byte(vm.PUSH32))
		divIDCode = append(divIDCode, gHash[:]...)
		divIDCode = append(divIDCode, byte(vm.EQ), byte(vm.ISZERO), byte(vm.PUSH1), altDest, byte(vm.JUMPI))
		divIDCode = append(divIDCode, callPrimary...)
		divIDCode = append(divIDCode, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.REVERT))
		divIDCode = append(divIDCode, byte(vm.JUMPDEST))
		divIDCode = append(divIDCode, callReplay...)
		divIDCode = append(divIDCode, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.REVERT))

		gRoot := rawdb.ReadGenesisStateRoot(intercept)
		st, err := state.New(gRoot, sdb)
		if err != nil {
			t.Fatalf("state.New: %v", err)
		}
		for _, pair := range []struct {
			addr tcommon.Address
			code []byte
		}{
			{noopAddr, []byte{byte(vm.STOP)}},
			{altNoopAddr, []byte{byte(vm.STOP)}},
			{divErrAddr, divErrCode},
			{divCntAddr, divCntCode},
			{divIDAddr, divIDCode},
		} {
			st.CreateAccount(pair.addr, corepb.AccountType_Contract)
			st.SetContract(pair.addr, &contractpb.SmartContract{OriginAddress: divOwner[:], ContractAddress: pair.addr[:]})
			st.SetCode(pair.addr, pair.code)
		}
		newRoot, err := commitGenesisFixture(t, intercept, st)
		if err != nil {
			t.Fatalf("commitGenesisFixture: %v", err)
		}
		rawdb.WriteGenesisStateRoot(intercept, newRoot)
		rawdb.WriteBlockStateRoot(intercept, gHash, newRoot)

		bc, err := NewBlockChain(intercept, sdb, params.MainnetChainConfig)
		if err != nil {
			t.Fatalf("NewBlockChain: %v", err)
		}
		defer bc.Close()
		blk1 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         1,
					Timestamp:      3000,
					ParentHash:     bc.CurrentBlock().Hash().Bytes(),
					WitnessAddress: witness[:],
				},
			},
		})
		if err := bc.InsertBlock(blk1); err != nil {
			t.Fatalf("InsertBlock: %v", err)
		}
		divBackend := NewTronBackend(bc, nil)

		// Derive exact block-0 body & number-hash physical keys directly from rawdb.WriteBlock
		// (never hand-rolling rawdb key prefixes outside core/rawdb/schema.go).
		altBlk0 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{Number: 0, Timestamp: 999},
			},
		})
		altBlk0Bytes, _ := proto.Marshal(altBlk0.Proto())
		altBlk0Hash := altBlk0.Hash()
		probeDB := ethrawdb.NewMemoryDatabase()
		if err := rawdb.WriteBlock(probeDB, altBlk0); err != nil {
			t.Fatalf("probe rawdb.WriteBlock: %v", err)
		}
		var block0Key, bnh0Key []byte
		probeIt := probeDB.NewIterator(nil, nil)
		for probeIt.Next() {
			k := append([]byte(nil), probeIt.Key()...)
			v := probeIt.Value()
			if rawdb.ClassifyPhysicalKeyString(string(k)) == rawdb.PhysicalKeyFamilyBlockBody {
				block0Key = k
			} else if bytes.Equal(v, altBlk0Hash[:]) {
				bnh0Key = k
			}
		}
		probeIt.Release()
		if len(block0Key) == 0 {
			t.Fatal("failed to derive block-0 rawdb body key")
		}
		var hashReads atomic.Int64
		intercept.mu.Lock()
		intercept.onGetValue = func(key []byte, fam rawdb.PhysicalKeyFamily) ([]byte, bool, error) {
			if bytes.Equal(key, block0Key) {
				if hashReads.Add(1) >= 2 {
					return altBlk0Bytes, true, nil
				}
			}
			if len(bnh0Key) > 0 && bytes.Equal(key, bnh0Key) {
				if hashReads.Add(1) >= 2 {
					return altBlk0Hash[:], true, nil
				}
			}
			return nil, false, nil
		}
		intercept.mu.Unlock()

		// Case 1: primary reverts, replay succeeds -> must fail closed!
		hashReads.Store(0)
		_, err = divBackend.TriggerConstantContractWithOptionsContext(context.Background(), divOwner, divErrAddr, nil, tronapi.ContractCallOptions{})
		if err == nil || !strings.Contains(err.Error(), "revert replay diverged") {
			t.Fatalf("divergent replay (primary revert / replay succeed) err = %v, want revert replay diverged", err)
		}

		// Case 2: primary emits 1 itx + reverts, replay emits 0 itxs + reverts -> must fail closed!
		hashReads.Store(0)
		_, err = divBackend.TriggerConstantContractWithOptionsContext(context.Background(), divOwner, divCntAddr, nil, tronapi.ContractCallOptions{})
		if err == nil || !strings.Contains(err.Error(), "revert replay diverged: internal transaction count") {
			t.Fatalf("divergent replay (itx count mismatch) err = %v, want internal transaction count divergence", err)
		}

		// Case 3 (P2-R6-03): primary & replay both emit 1 itx + revert, but call DIFFERENT targets
		// (equal length, different internal tx identity hash) -> must fail closed!
		hashReads.Store(0)
		_, err = divBackend.TriggerConstantContractWithOptionsContext(context.Background(), divOwner, divIDAddr, nil, tronapi.ContractCallOptions{})
		if err == nil || !strings.Contains(err.Error(), "revert replay diverged: internal transaction identity mismatch") {
			t.Fatalf("divergent replay (equal-length identity mismatch) err = %v, want internal transaction identity mismatch", err)
		}
	})
}

// P2-R6-03: Verify constantRevertLogTracer.CaptureState is O(1) amortized (zero per-opcode
// rescan over prior internal transactions) and scales cleanly to large N.
func TestConstantRevertLogTracer_LinearScaling(t *testing.T) {
	evm := &vm.TVM{}
	tracer := &constantRevertLogTracer{evm: evm}
	tracer.CaptureStart(tcommon.Address{}, tcommon.Address{}, false, nil, 1_000_000, 0)
	const n = 2000
	evm.InternalTransactions = make([]*corepb.InternalTransaction, 0, n)
	for i := 0; i < n; i++ {
		evm.InternalTransactions = append(evm.InternalTransactions, &corepb.InternalTransaction{
			Rejected: i%3 == 0,
		})
		tracer.CaptureState(uint64(i), vm.STOP, 1000, 1, nil, nil, 1, nil)
		// Extra no-op opcodes without new internal transactions must remain O(1) with 0 allocs.
		tracer.CaptureState(uint64(i), vm.PUSH1, 1000, 3, nil, nil, 1, nil)
	}
	flags := tracer.rejectedFlags(n)
	if len(flags) != n {
		t.Fatalf("rejectedFlags len = %d, want %d", len(flags), n)
	}
	for i := 0; i < n; i++ {
		if want := i%3 == 0; flags[i] != want {
			t.Fatalf("flags[%d] = %v, want %v", i, flags[i], want)
		}
	}
	// Verify unchanged-count steady-state CaptureState performs 0 heap allocations.
	allocs := testing.AllocsPerRun(100, func() {
		tracer.CaptureState(9999, vm.PUSH1, 1000, 3, nil, nil, 1, nil)
	})
	if allocs != 0 {
		t.Fatalf("unchanged-count CaptureState allocs/op = %v, want 0", allocs)
	}
}

func BenchmarkConstantRevertLogTracerCaptureState(b *testing.B) {
	for _, n := range []int{0, 1, 500, 2000} {
		b.Run(fmt.Sprintf("SteadyState_N=%d", n), func(b *testing.B) {
			evm := &vm.TVM{}
			evm.InternalTransactions = make([]*corepb.InternalTransaction, n)
			for i := range evm.InternalTransactions {
				evm.InternalTransactions[i] = &corepb.InternalTransaction{Rejected: i%2 == 0}
			}
			tracer := &constantRevertLogTracer{evm: evm}
			tracer.CaptureStart(tcommon.Address{}, tcommon.Address{}, false, nil, 1_000_000, 0)
			tracer.CaptureState(0, vm.STOP, 1000, 1, nil, nil, 1, nil)

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				tracer.CaptureState(1, vm.PUSH1, 1000, 3, nil, nil, 1, nil)
			}
		})
	}
	b.Run("AppendIncremental_N=500", func(b *testing.B) {
		const n = 500
		preBuilt := make([]*corepb.InternalTransaction, n)
		for i := range preBuilt {
			preBuilt[i] = &corepb.InternalTransaction{Rejected: i%3 == 0}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			evm := &vm.TVM{InternalTransactions: make([]*corepb.InternalTransaction, 0, n)}
			tracer := &constantRevertLogTracer{evm: evm}
			tracer.CaptureStart(tcommon.Address{}, tcommon.Address{}, false, nil, 1_000_000, 0)
			for i := 0; i < n; i++ {
				evm.InternalTransactions = append(evm.InternalTransactions, preBuilt[i])
				tracer.CaptureState(uint64(i), vm.STOP, 1000, 1, nil, nil, 1, nil)
			}
		}
	})
}

// P2-R5-02 + P2-R5-05: End-to-end real TronBackend -> HTTP & gRPC classification for:
//  1. Corrupt 7-byte "max_fee_limit" dynamic property -> OTHER_ERROR across ALL HTTP & gRPC endpoints
//     (never misclassified as CONTRACT_VALIDATE_ERROR despite "max_fee_limit" containing "fee_limit").
//  2. Unexported VM error (errSelfDestructMissingTokenBeneficiary -> "Unknown Exception") ->
//     CONTRACT_EXE_ERROR on gRPC TriggerConstantContract, gRPC EstimateEnergy, and HTTP /wallet/estimateenergy,
//     and OTHER_ERROR on HTTP /wallet/triggerconstantcontract.
func TestTronBackend_Round6CorruptDPAndUnexportedVMErrorEndToEnd(t *testing.T) {
	t.Run("corrupt-max-fee-limit-dp-returns-OTHER_ERROR", func(t *testing.T) {
		targetAddr := testProcessorAddr(0xd1)
		b, owner := newContractAuditChain(t, params.MainnetChainConfig, nil, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
			sdb.CreateAccount(targetAddr, corepb.AccountType_Contract)
			sdb.SetContract(targetAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: targetAddr[:]})
			sdb.SetCode(targetAddr, []byte{byte(vm.STOP)})
		})
		// Corrupt rooted max_fee_limit to 7 bytes (invalid int64 length) post-startup
		// (CHAIN-09 rejects corrupt head DPs during NewBlockChain) and clear caches so
		// constant-call / estimate-energy loads the corrupt rooted DP directly.
		gen, _, err := rawdb.ReadStateKVGeneration(b.chain.buffer, tcommon.SystemAccountAddress)
		if err != nil {
			t.Fatalf("ReadStateKVGeneration: %v", err)
		}
		corruptBatch := newCacheInvalidatingBatch(b.chain.db.NewBatch(), b.chain.buffer)
		if err := rawdb.WriteStateKVLatest(corruptBatch, tcommon.SystemAccountAddress, gen, kvdomains.SystemDynamicProperty, []byte("max_fee_limit"), []byte{1, 2, 3, 4, 5, 6, 7}); err != nil {
			t.Fatalf("WriteStateKVLatest corrupt max_fee_limit: %v", err)
		}
		if err := corruptBatch.Write(); err != nil {
			t.Fatalf("corruptBatch.Write: %v", err)
		}
		b.headDPCache.Store(nil)
		var ie *tronapi.ContractInfraError
		if _, err := b.TriggerConstantContractWithOptions(owner, targetAddr, nil, tronapi.ContractCallOptions{}); !errors.As(err, &ie) {
			t.Fatalf("corrupt max_fee_limit direct TriggerConstantContract err = %v, want *tronapi.ContractInfraError", err)
		}
		if _, err := b.EstimateEnergyWithOptions(owner, targetAddr, nil, tronapi.ContractCallOptions{}); !errors.As(err, &ie) {
			t.Fatalf("corrupt max_fee_limit direct EstimateEnergy err = %v, want *tronapi.ContractInfraError", err)
		}

		grpcSrv := grpcapi.NewServer(b, "")
		mux := http.NewServeMux()
		tronapi.NewAPI(b).RegisterRoutes(mux)
		httpSrv := httptest.NewServer(mux)
		defer httpSrv.Close()

		reqPB := &contractpb.TriggerSmartContract{
			OwnerAddress:    owner[:],
			ContractAddress: targetAddr[:],
		}
		if gExt, err := grpcSrv.TriggerConstantContract(context.Background(), reqPB); err != nil || gExt.GetResult().GetResult() || gExt.GetResult().GetCode() != apipb.Return_OTHER_ERROR {
			t.Fatalf("corrupt max_fee_limit gRPC TriggerConstantContract = (%+v, %v), want OTHER_ERROR", gExt, err)
		}
		if gEst, err := grpcSrv.EstimateEnergy(context.Background(), reqPB); err != nil || gEst.GetResult().GetResult() || gEst.GetResult().GetCode() != apipb.Return_OTHER_ERROR {
			t.Fatalf("corrupt max_fee_limit gRPC EstimateEnergy = (%+v, %v), want OTHER_ERROR", gEst, err)
		}

		payload := fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","visible":true}`,
			tcrypto.AddressToBase58(owner), tcrypto.AddressToBase58(targetAddr))
		for _, ep := range []string{"/wallet/triggerconstantcontract", "/wallet/estimateenergy"} {
			resp, err := http.Post(httpSrv.URL+ep, "application/json", strings.NewReader(payload))
			if err != nil {
				t.Fatalf("corrupt max_fee_limit HTTP %s: %v", ep, err)
			}
			var body map[string]any
			_ = json.NewDecoder(resp.Body).Decode(&body)
			resp.Body.Close()
			if ro, _ := body["result"].(map[string]any); ro["result"] != nil || ro["code"] != "OTHER_ERROR" {
				t.Fatalf("corrupt max_fee_limit HTTP %s = %+v, want omitted result + OTHER_ERROR", ep, body)
			}
		}
	})

	t.Run("unexported-vm-error-Unknown-Exception", func(t *testing.T) {
		// Use addresses differing in byte 1 (not only byte 20) because pre-EnergyAdjustment
		// sameSelfDestructAddress compares bytes [0..19] matching legacy java-tron!
		sdAddr := tcommon.Address{0x41, 0xd2}
		missingBeneficiary := tcommon.Address{0x41, 0xd3}
		sdCode := append([]byte{byte(vm.PUSH20)}, missingBeneficiary[1:]...)
		sdCode = append(sdCode, byte(vm.SELFDESTRUCT))

		b, owner := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
			"allow_tvm_transfer_trc10": 1,
			"allow_tvm_constantinople": 0,
			"allow_tvm_solidity059":    0,
			"allow_tvm_istanbul":       0,
			"allow_tvm_freeze":         0,
			"allow_tvm_vote":           0,
			"allow_tvm_london":         0,
			"allow_tvm_compatible_evm": 0,
			"allow_tvm_shanghai":       0,
			"allow_tvm_cancun":         0,
		}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
			sdb.CreateAccount(sdAddr, corepb.AccountType_Contract)
			sdb.SetContract(sdAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: sdAddr[:]})
			sdb.SetCode(sdAddr, sdCode)
		})

		grpcSrv := grpcapi.NewServer(b, "")
		mux := http.NewServeMux()
		tronapi.NewAPI(b).RegisterRoutes(mux)
		httpSrv := httptest.NewServer(mux)
		defer httpSrv.Close()

		reqPB := &contractpb.TriggerSmartContract{
			OwnerAddress:    owner[:],
			ContractAddress: sdAddr[:],
		}
		if gExt, err := grpcSrv.TriggerConstantContract(context.Background(), reqPB); err != nil ||
			gExt.GetResult().GetCode() != apipb.Return_CONTRACT_EXE_ERROR ||
			string(gExt.GetResult().GetMessage()) != "class java.lang.RuntimeException : Unknown Exception" {
			t.Fatalf("unexported VM error gRPC TriggerConstantContract = (%+v, %v), want CONTRACT_EXE_ERROR 'class java.lang.RuntimeException : Unknown Exception'", gExt, err)
		}
		if gEst, err := grpcSrv.EstimateEnergy(context.Background(), reqPB); err != nil ||
			gEst.GetResult().GetCode() != apipb.Return_CONTRACT_EXE_ERROR ||
			string(gEst.GetResult().GetMessage()) != "Unknown Exception" {
			t.Fatalf("unexported VM error gRPC EstimateEnergy = (%+v, %v), want CONTRACT_EXE_ERROR bare 'Unknown Exception'", gEst, err)
		}

		payload := fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","visible":true}`,
			tcrypto.AddressToBase58(owner), tcrypto.AddressToBase58(sdAddr))
		if resp, err := http.Post(httpSrv.URL+"/wallet/triggerconstantcontract", "application/json", strings.NewReader(payload)); err != nil {
			t.Fatalf("unexported VM error HTTP triggerconstantcontract: %v", err)
		} else {
			var body map[string]any
			_ = json.NewDecoder(resp.Body).Decode(&body)
			resp.Body.Close()
			if ro, _ := body["result"].(map[string]any); ro["result"] != nil || ro["code"] != "OTHER_ERROR" || ro["message"] != "class java.lang.RuntimeException : Unknown Exception" {
				t.Fatalf("unexported VM error HTTP triggerconstantcontract = %+v, want omitted result + OTHER_ERROR 'class java.lang.RuntimeException : Unknown Exception'", body)
			}
		}
		if resp, err := http.Post(httpSrv.URL+"/wallet/estimateenergy", "application/json", strings.NewReader(payload)); err != nil {
			t.Fatalf("unexported VM error HTTP estimateenergy: %v", err)
		} else {
			var body map[string]any
			_ = json.NewDecoder(resp.Body).Decode(&body)
			resp.Body.Close()
			if ro, _ := body["result"].(map[string]any); ro["result"] != nil || ro["code"] != "CONTRACT_EXE_ERROR" || ro["message"] != "Unknown Exception" {
				t.Fatalf("unexported VM error HTTP estimateenergy = %+v, want omitted result + CONTRACT_EXE_ERROR bare 'Unknown Exception'", body)
			}
		}
	})

	// P2-R6-02: Corrupt rooted ContractMetadata (statecodec header 00 "GTSV" 01 + truncated uvarint 0x80)
	// produces "... invalid uvarint", yet MUST classify as OTHER_ERROR across ALL HTTP & gRPC endpoints!
	t.Run("corrupt-rooted-contract-metadata-returns-OTHER_ERROR", func(t *testing.T) {
		corruptAddr := testProcessorAddr(0xd4)
		b, owner := newContractAuditChain(t, params.MainnetChainConfig, nil, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
			sdb.CreateAccount(corruptAddr, corepb.AccountType_Contract)
			sdb.SetCode(corruptAddr, []byte{byte(vm.STOP)})
			// statecodec magic (0x00 "GTSV" 0x01) followed by truncated uvarint 0x80 ("invalid uvarint").
			if err := sdb.SetAccountKV(corruptAddr, kvdomains.ContractMetadata, []byte("meta"), []byte{0x00, 'G', 'T', 'S', 'V', 0x01, 0x80}); err != nil {
				t.Fatalf("SetAccountKV corrupt ContractMetadata: %v", err)
			}
		})

		var ie *tronapi.ContractInfraError
		if _, err := b.TriggerConstantContractWithOptions(owner, corruptAddr, nil, tronapi.ContractCallOptions{}); !errors.As(err, &ie) {
			t.Fatalf("corrupt ContractMetadata direct TriggerConstantContract err = %v, want *tronapi.ContractInfraError", err)
		}
		if _, err := b.EstimateEnergyWithOptions(owner, corruptAddr, nil, tronapi.ContractCallOptions{}); !errors.As(err, &ie) {
			t.Fatalf("corrupt ContractMetadata direct EstimateEnergy err = %v, want *tronapi.ContractInfraError", err)
		}
		if _, _, err := b.BuildTriggerContractTransactionWithOptionsContext(context.Background(), owner, corruptAddr, nil, 0, tronapi.ContractCallOptions{}); !errors.As(err, &ie) {
			t.Fatalf("corrupt ContractMetadata direct BuildTriggerContractTransaction err = %v, want *tronapi.ContractInfraError", err)
		}

		grpcSrv := grpcapi.NewServer(b, "")
		solidSrv := grpcapi.NewSolidityServer(b)
		mux := http.NewServeMux()
		tronapi.NewAPI(b).RegisterRoutes(mux)
		httpSrv := httptest.NewServer(mux)
		defer httpSrv.Close()

		reqPB := &contractpb.TriggerSmartContract{
			OwnerAddress:    owner[:],
			ContractAddress: corruptAddr[:],
		}
		if gExt, err := grpcSrv.TriggerConstantContract(context.Background(), reqPB); err != nil || gExt.GetResult().GetResult() || gExt.GetResult().GetCode() != apipb.Return_OTHER_ERROR {
			t.Fatalf("corrupt ContractMetadata gRPC TriggerConstantContract = (%+v, %v), want OTHER_ERROR", gExt, err)
		}
		if gTrig, err := grpcSrv.TriggerContract(context.Background(), reqPB); err != nil || gTrig.GetResult().GetResult() || gTrig.GetResult().GetCode() != apipb.Return_OTHER_ERROR {
			t.Fatalf("corrupt ContractMetadata gRPC TriggerContract = (%+v, %v), want OTHER_ERROR", gTrig, err)
		}
		if gEst, err := grpcSrv.EstimateEnergy(context.Background(), reqPB); err != nil || gEst.GetResult().GetResult() || gEst.GetResult().GetCode() != apipb.Return_OTHER_ERROR {
			t.Fatalf("corrupt ContractMetadata gRPC EstimateEnergy = (%+v, %v), want OTHER_ERROR", gEst, err)
		}
		if sExt, err := solidSrv.TriggerConstantContract(context.Background(), reqPB); err != nil || sExt.GetResult().GetResult() || sExt.GetResult().GetCode() != apipb.Return_OTHER_ERROR {
			t.Fatalf("corrupt ContractMetadata gRPC Solidity.TriggerConstantContract = (%+v, %v), want OTHER_ERROR", sExt, err)
		}
		if sEst, err := solidSrv.EstimateEnergy(context.Background(), reqPB); err != nil || sEst.GetResult().GetResult() || sEst.GetResult().GetCode() != apipb.Return_OTHER_ERROR {
			t.Fatalf("corrupt ContractMetadata gRPC Solidity.EstimateEnergy = (%+v, %v), want OTHER_ERROR", sEst, err)
		}

		payload := fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","visible":true}`,
			tcrypto.AddressToBase58(owner), tcrypto.AddressToBase58(corruptAddr))
		for _, ep := range []string{
			"/wallet/triggerconstantcontract",
			"/wallet/triggersmartcontract",
			"/wallet/estimateenergy",
			"/walletsolidity/triggerconstantcontract",
			"/walletpbft/triggerconstantcontract",
			"/walletsolidity/estimateenergy",
			"/walletpbft/estimateenergy",
		} {
			resp, err := http.Post(httpSrv.URL+ep, "application/json", strings.NewReader(payload))
			if err != nil {
				t.Fatalf("corrupt ContractMetadata HTTP %s: %v", ep, err)
			}
			var body map[string]any
			_ = json.NewDecoder(resp.Body).Decode(&body)
			resp.Body.Close()
			if ro, _ := body["result"].(map[string]any); ro["result"] != nil || ro["code"] != "OTHER_ERROR" {
				t.Fatalf("corrupt ContractMetadata HTTP %s = %+v, want omitted result + OTHER_ERROR", ep, body)
			}
		}
	})

	// P2-R6-05: Top-level vm.ErrInsufficientBalance translates to Java VMUtils.java:124-125 message
	// ("Validate InternalTransfer error, balance is not sufficient.") while preserving errors.Is(..., vm.ErrInsufficientBalance).
	t.Run("top-level-insufficient-balance-java-message", func(t *testing.T) {
		targetAddr := testProcessorAddr(0xd5)
		b, owner := newContractAuditChain(t, params.MainnetChainConfig, nil, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
			sdb.CreateAccount(targetAddr, corepb.AccountType_Contract)
			sdb.SetContract(targetAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: targetAddr[:]})
			sdb.SetCode(targetAddr, []byte{byte(vm.STOP)})
		})

		excessValue := int64(200_000_000_000) // > owner's 100B SUN genesis balance
		_, directErr := b.TriggerConstantContractWithOptions(owner, targetAddr, nil, tronapi.ContractCallOptions{CallValue: excessValue})
		if !errors.Is(directErr, vm.ErrInsufficientBalance) || directErr.Error() != "Validate InternalTransfer error, balance is not sufficient." {
			t.Fatalf("direct insufficient balance err = (%v, is=%v), want Java VMUtils message & errors.Is(ErrInsufficientBalance)",
				directErr, errors.Is(directErr, vm.ErrInsufficientBalance))
		}

		grpcSrv := grpcapi.NewServer(b, "")
		mux := http.NewServeMux()
		tronapi.NewAPI(b).RegisterRoutes(mux)
		httpSrv := httptest.NewServer(mux)
		defer httpSrv.Close()

		wantHTTPMsg := "Validate InternalTransfer error, balance is not sufficient."
		wantGRPCMsg := "Contract validate error : " + wantHTTPMsg
		reqPB := &contractpb.TriggerSmartContract{
			OwnerAddress:    owner[:],
			ContractAddress: targetAddr[:],
			CallValue:       excessValue,
		}
		if gExt, err := grpcSrv.TriggerConstantContract(context.Background(), reqPB); err != nil ||
			gExt.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR ||
			string(gExt.GetResult().GetMessage()) != wantGRPCMsg {
			t.Fatalf("insufficient balance gRPC TriggerConstantContract = (%+v, %v), want %q", gExt, err, wantGRPCMsg)
		}
		if gEst, err := grpcSrv.EstimateEnergy(context.Background(), reqPB); err != nil ||
			gEst.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR ||
			string(gEst.GetResult().GetMessage()) != wantGRPCMsg {
			t.Fatalf("insufficient balance gRPC EstimateEnergy = (%+v, %v), want %q", gEst, err, wantGRPCMsg)
		}
		payload := fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","call_value":%d,"visible":true}`,
			tcrypto.AddressToBase58(owner), tcrypto.AddressToBase58(targetAddr), excessValue)
		for _, ep := range []string{"/wallet/triggerconstantcontract", "/wallet/estimateenergy"} {
			resp, err := http.Post(httpSrv.URL+ep, "application/json", strings.NewReader(payload))
			if err != nil {
				t.Fatalf("insufficient balance HTTP %s: %v", ep, err)
			}
			var body map[string]any
			_ = json.NewDecoder(resp.Body).Decode(&body)
			resp.Body.Close()
			if ro, _ := body["result"].(map[string]any); ro["result"] != nil || ro["code"] != "CONTRACT_VALIDATE_ERROR" || ro["message"] != wantHTTPMsg {
				t.Fatalf("insufficient balance HTTP %s = %+v, want omitted result + CONTRACT_VALIDATE_ERROR %q", ep, body, wantHTTPMsg)
			}
		}
	})
}

// P2-R6-06: Protocol-gated TRC10 token_id / call_token_value validation matching java-tron
// VMActuator.java:506-524 and checkTokenValueAndId (682-696) on both head and historical calls.
func TestTronBackend_Round7ProtocolGatedTRC10Validation(t *testing.T) {
	contractAddr := testProcessorAddr(0xd9)
	witness := testProcessorAddr(2)
	// Return 64 bytes: [CALLTOKENID, CALLTOKENVALUE] when TRC10 active, or STOP cleanly.
	noopCode := []byte{byte(vm.STOP)}

	// 1. allow_tvm_transfer_trc10 == 0 (even with allow_multi_sign == 1):
	// token_id=1 and call_token_value=50 (or negative) MUST be ignored completely (both trigger & estimate succeed!).
	bNoTRC10, owner1 := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
		"allow_tvm_transfer_trc10": 0,
		"allow_multi_sign":         1,
	}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
		sdb.SetContract(contractAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: contractAddr[:]})
		sdb.SetCode(contractAddr, noopCode)
	})
	for _, opts := range []tronapi.ContractCallOptions{
		{TokenID: 1, CallTokenValue: 50},
		{TokenID: 1, CallTokenValue: -5},
		{TokenID: -10, CallTokenValue: 50},
	} {
		if _, err := bNoTRC10.TriggerConstantContractWithOptions(owner1, contractAddr, nil, opts); err != nil {
			t.Fatalf("allow_tvm_transfer_trc10=0 TriggerConstantContract(%+v) failed: %v", opts, err)
		}
		if _, err := bNoTRC10.EstimateEnergyWithOptions(owner1, contractAddr, nil, opts); err != nil {
			t.Fatalf("allow_tvm_transfer_trc10=0 EstimateEnergy(%+v) failed: %v", opts, err)
		}
	}

	// 2. allow_tvm_transfer_trc10 == 1, allow_multi_sign == 0:
	// - checkTokenValueAndId is gated on allowMultiSign, so token_id=1 (with token_value=0) succeeds.
	// - Pre-energy-limit-fork (Mainnet genesis block 0 < 4727890): negative callValue/tokenValue are NOT rejected!
	// - P2-R7-06: Positive token transfers (tokenId=0, tokenValue=10 OR tokenId=-5, tokenValue=10) MUST STILL
	//   run VMUtils.validateForSmartContract and fail with "No asset !" (never silently succeed!).
	bNoMulti, owner2 := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
		"allow_tvm_transfer_trc10": 1,
		"allow_multi_sign":         0,
	}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
		sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
		sdb.SetContract(contractAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: contractAddr[:]})
		sdb.SetCode(contractAddr, noopCode)
	})
	if _, err := bNoMulti.TriggerConstantContractWithOptions(owner2, contractAddr, nil, tronapi.ContractCallOptions{TokenID: 1, CallTokenValue: 0}); err != nil {
		t.Fatalf("allow_multi_sign=0 token_id=1 token_value=0 failed: %v", err)
	}
	if _, err := bNoMulti.TriggerConstantContractWithOptions(owner2, contractAddr, nil, tronapi.ContractCallOptions{TokenID: 1000007, CallTokenValue: -1}); err != nil {
		t.Fatalf("pre-energy-fork allow_multi_sign=0 negative tokenValue failed: %v, want nil (pre-fork skips negative check)", err)
	}
	var veNoAsset *tronapi.ContractValidateError
	for _, badToken := range []tronapi.ContractCallOptions{
		{TokenID: 0, CallTokenValue: 10},
		{TokenID: -5, CallTokenValue: 10},
	} {
		if _, err := bNoMulti.TriggerConstantContractWithOptions(owner2, contractAddr, nil, badToken); !errors.As(err, &veNoAsset) || err.Error() != "No asset !" {
			t.Fatalf("allow_multi_sign=0 positive token transfer %+v TriggerConstantContract err = %v, want ContractValidateError 'No asset !'", badToken, err)
		}
		if _, err := bNoMulti.EstimateEnergyWithOptions(owner2, contractAddr, nil, badToken); !errors.As(err, &veNoAsset) || err.Error() != "No asset !" {
			t.Fatalf("allow_multi_sign=0 positive token transfer %+v EstimateEnergy err = %v, want ContractValidateError 'No asset !'", badToken, err)
		}
	}

	// 3. Historical vs Head transition (HistoryEnabled):
	// Block 0/1: allow_tvm_transfer_trc10=0, allow_multi_sign=0.
	// Block 2 (maintenance proposal activation): allow_tvm_transfer_trc10=1, allow_multi_sign=1.
	// Head (block 2) rejects token_id=1 ("tokenId must be > 1000000") and (tokenValue=10, tokenId=0),
	// while historical block 1 STILL ignores token_id=1 and succeeds!
	histCfg := *params.MainnetChainConfig
	histCfg.HistoryEnabled = true
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	owner3 := testProcessorAddr(1)
	genesis := &params.Genesis{
		Config:    &histCfg,
		Timestamp: 0,
		Accounts:  []params.GenesisAccount{{Address: owner3, Balance: 100_000_000_000}},
		Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts": 1,
			"allow_tvm_transfer_trc10":    0,
			"allow_multi_sign":            0,
			"maintenance_time_interval":   3000,
			"next_maintenance_time":       6000,
			"energy_fee":                  420,
			"max_fee_limit":               15_000_000_000,
		},
	}
	_, gHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	gRoot := rawdb.ReadGenesisStateRoot(diskdb)
	st, err := state.New(gRoot, sdb)
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	st.CreateAccount(contractAddr, corepb.AccountType_Contract)
	st.SetContract(contractAddr, &contractpb.SmartContract{OriginAddress: owner3[:], ContractAddress: contractAddr[:]})
	st.SetCode(contractAddr, noopCode)
	// Proposal #1 activates at block 2 (ts=6000): param #18 = allow_tvm_transfer_trc10(1), param #20 = allow_multi_sign(1).
	if err := st.WriteProposal(1, &rawdb.Proposal{
		ID:             1,
		Proposer:       witness,
		Parameters:     map[int64]int64{18: 1, 20: 1},
		ExpirationTime: 6000,
		CreateTime:     0,
		Approvals:      []tcommon.Address{witness},
		State:          int32(corepb.Proposal_PENDING),
	}); err != nil {
		t.Fatalf("WriteProposal: %v", err)
	}
	if err := st.WriteProposalIndex([]int64{1}); err != nil {
		t.Fatalf("WriteProposalIndex: %v", err)
	}
	dp := state.LoadDynamicProperties(diskdb, st)
	dp.SetLatestProposalNum(1)
	dp.FlushRooted(st)
	dp.Flush(diskdb)
	newRoot, err := commitGenesisFixture(t, diskdb, st)
	if err != nil {
		t.Fatalf("commitGenesisFixture: %v", err)
	}
	rawdb.WriteGenesisStateRoot(diskdb, newRoot)
	rawdb.WriteBlockStateRoot(diskdb, gHash, newRoot)

	bc, err := NewBlockChain(diskdb, sdb, &histCfg)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer bc.Close()
	blk1 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: 3000, ParentHash: bc.CurrentBlock().Hash().Bytes(), WitnessAddress: witness[:]},
		},
	})
	if err := bc.InsertBlock(blk1); err != nil {
		t.Fatalf("InsertBlock(1): %v", err)
	}
	blk2 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 2, Timestamp: 6000, ParentHash: blk1.Hash().Bytes(), WitnessAddress: witness[:]},
		},
	})
	if err := bc.InsertBlock(blk2); err != nil {
		t.Fatalf("InsertBlock(2): %v", err)
	}
	bHist := NewTronBackend(bc, nil)

	// Head (block 2, both flags active): token_id=1 and (tokenValue=10, tokenId=0) rejected with Java messages!
	var ve *tronapi.ContractValidateError
	if _, err := bHist.TriggerConstantContractWithOptions(owner3, contractAddr, nil, tronapi.ContractCallOptions{TokenID: 1}); !errors.As(err, &ve) || err.Error() != "tokenId must be > 1000000" {
		t.Fatalf("head token_id=1 TriggerConstantContract err = %v, want ContractValidateError 'tokenId must be > 1000000'", err)
	}
	if _, err := bHist.EstimateEnergyWithOptions(owner3, contractAddr, nil, tronapi.ContractCallOptions{TokenID: 0, CallTokenValue: 10}); !errors.As(err, &ve) || err.Error() != "invalid arguments with tokenValue = 10, tokenId = 0" {
		t.Fatalf("head tokenValue=10 tokenId=0 EstimateEnergy err = %v, want ContractValidateError 'invalid arguments with tokenValue = 10, tokenId = 0'", err)
	}

	// Historical block 1 (before allow_tvm_transfer_trc10 activated): token_id=1 & call_token_value=50 SUCCEED!
	if _, err := bHist.TriggerConstantContractWithOptionsAtContext(context.Background(), owner3, contractAddr, nil, tronapi.ContractCallOptions{TokenID: 1, CallTokenValue: 50}, 1); err != nil {
		t.Fatalf("historical block 1 TriggerConstantContract(token_id=1) err = %v, want nil", err)
	}
	if _, err := bHist.EstimateEnergyWithOptionsAtContext(context.Background(), owner3, contractAddr, nil, tronapi.ContractCallOptions{TokenID: 1, CallTokenValue: 50}, 1); err != nil {
		t.Fatalf("historical block 1 EstimateEnergy(token_id=1) err = %v, want nil", err)
	}
}

// API-42 Comparative Benchmark: TraceTransactionContext (lookup + full block decode) vs
// TraceResolvedTransactionContext (pre-resolved block + txIndex).
func BenchmarkTraceTransactionVsResolved(b *testing.B) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	owner := testProcessorAddr(1)
	witness := testProcessorAddr(2)
	contractAddr := testProcessorAddr(0x92)
	code := []byte{byte(vm.PUSH1), 0x42, byte(vm.PUSH1), 0x00, byte(vm.MSTORE), byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN)}

	histCfg := *params.MainnetChainConfig
	histCfg.HistoryEnabled = true
	genesis := &params.Genesis{
		Config:    &histCfg,
		Timestamp: 0,
		Accounts:  []params.GenesisAccount{{Address: owner, Balance: 100_000_000_000}},
		Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts": 1,
			"energy_fee":                  420,
			"max_fee_limit":               15_000_000_000,
		},
	}
	_, gHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		b.Fatal(err)
	}
	gRoot := rawdb.ReadGenesisStateRoot(diskdb)
	st, err := state.New(gRoot, sdb)
	if err != nil {
		b.Fatal(err)
	}
	st.CreateAccount(contractAddr, corepb.AccountType_Contract)
	st.SetContract(contractAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: contractAddr[:]})
	st.SetCode(contractAddr, code)
	newRoot, err := commitGenesisFixture(b, diskdb, st)
	if err != nil {
		b.Fatal(err)
	}
	rawdb.WriteGenesisStateRoot(diskdb, newRoot)
	rawdb.WriteBlockStateRoot(diskdb, gHash, newRoot)
	bc, err := NewBlockChain(diskdb, sdb, &histCfg)
	if err != nil {
		b.Fatal(err)
	}
	defer bc.Close()
	backend := NewTronBackend(bc, nil)

	// Build a 100-tx block with our TVM call at index 0 so decoding the whole block body is realistic.
	txs := make([]*corepb.Transaction, 100)
	anyTVM, _ := anypb.New(&contractpb.TriggerSmartContract{
		OwnerAddress:    owner[:],
		ContractAddress: contractAddr[:],
	})
	anyTVM.TypeUrl = "type.googleapis.com/protocol.TriggerSmartContract"
	txs[0] = &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract:   []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TriggerSmartContract, Parameter: anyTVM}},
			Timestamp:  3000,
			Expiration: 60_000,
			FeeLimit:   10_000_000,
		},
		Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
	}
	for i := 1; i < len(txs); i++ {
		anyTr, _ := anypb.New(&contractpb.TransferContract{
			OwnerAddress: owner[:],
			ToAddress:    witness[:],
			Amount:       int64(i),
		})
		anyTr.TypeUrl = "type.googleapis.com/protocol.TransferContract"
		txs[i] = &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Contract:   []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TransferContract, Parameter: anyTr}},
				Timestamp:  3000 + int64(i),
				Expiration: 60_000,
			},
		}
	}
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      3000,
				ParentHash:     bc.CurrentBlock().Hash().Bytes(),
				WitnessAddress: witness[:],
			},
		},
		Transactions: txs,
	})
	if err := bc.InsertBlock(blk); err != nil {
		b.Fatal(err)
	}
	txHash := types.NewTransactionFromPB(txs[0]).Hash()
	tracerName := "callTracer"
	cfg := &tracers.TraceConfig{Tracer: &tracerName}
	ctx := context.Background()

	b.Run("TraceTransactionContext", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := backend.TraceTransactionContext(ctx, txHash, cfg); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("TraceResolvedTransactionContext", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := backend.TraceResolvedTransactionContext(ctx, txHash, blk, 0, cfg); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// API-43 Benchmark: Hot log scanning (wire-identity vs full protobuf ReadBlockStrict)
// across sparse (1 log / 150 txs), dense (30 logs / 150 txs), and small (10 txs) blocks.
func BenchmarkScanHotLogs(b *testing.B) {
	cases := []struct {
		name     string
		txCount  int
		logEvery int // emit 1 log on tx i when i%logEvery == 0 (or single tx 0 if <= 0)
	}{
		{name: "txs=10_dense", txCount: 10, logEvery: 5},
		{name: "txs=150_sparse_1log", txCount: 150, logEvery: 0},
		{name: "txs=150_dense_30logs", txCount: 150, logEvery: 5},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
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
			txs := make([]*corepb.Transaction, tc.txCount)
			infos := make([]*corepb.TransactionInfo, tc.txCount)
			emitter := testCoreAddr(0x90)
			topic0 := tcommon.BytesToHash(bytes.Repeat([]byte{0x42}, 32))
			for i := 0; i < tc.txCount; i++ {
				tcMsg := &contractpb.TransferContract{
					OwnerAddress: owner[:],
					ToAddress:    witness[:],
					Amount:       int64(i + 1),
				}
				anyVal, _ := anypb.New(tcMsg)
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
				emitLog := (tc.logEvery <= 0 && i == 0) || (tc.logEvery > 0 && i%tc.logEvery == 0)
				if emitLog {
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

// TestTronBackend_Round8AuditFixes covers all Round-7->Round-8 Dual Re-Review items:
//   - P2-R7-02: VM-facing DB failures (BLOCKHASH) fail closed as *tronapi.ContractInfraError
//     (OTHER_ERROR on HTTP/gRPC) on trigger, initial EstimateEnergy probe, AND intermediate
//     binary-search probes (never advancing low=mid into a fake-success estimate).
//   - P2-R7-03: Missing child-contract bytecode fails closed as *tronapi.ContractInfraError
//     while calls to EOA / empty accounts succeed cleanly.
//   - P2-R7-04: Non-REVERT replay divergence (primary REVERT, replay INVALID 0xfe) preserves
//     *tronapi.ContractInfraError provenance -> OTHER_ERROR on HTTP & gRPC (not CONTRACT_EXE_ERROR).
//   - P2-R7-07: Pre- vs post-EnergyLimitForkBlockNum gating for negative callValue/tokenValue,
//     exact Java executed-call validation order, constant creation skipping non-constant negative
//     checks, and non-constant BuildTriggerContractTransactionWithOptionsContext skipping
//     execution-time feeLimit/callValue rejections before ABI selection.
//   - P2-R7-08: Distinct top-level TRX vs TRC10 transfer validation messages per VMUtils.java:101-202,
//     preserving errors.Is(err, vm.ErrInsufficientBalance) on balance shortfalls.
func TestTronBackend_Round8AuditFixes(t *testing.T) {
	t.Run("P2-R7-02-and-04-BLOCKHASH-DB-error-intermediate-probe-and-non-revert-replay-divergence", func(t *testing.T) {
		baseDB := ethrawdb.NewMemoryDatabase()
		intercept := &auditInterceptKV{Database: baseDB}
		sdb := state.NewDatabase(intercept)
		owner := testProcessorAddr(1)
		witness := testProcessorAddr(2)
		bhAddr := testProcessorAddr(0xe1)
		midProbeAddr := testProcessorAddr(0xe2)
		divInvalidAddr := testProcessorAddr(0xe3)
		binSearchProbeAddr := testProcessorAddr(0xf1)

		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Accounts:  []params.GenesisAccount{{Address: owner, Balance: 100_000_000_000}},
			Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
			DynamicProperties: map[string]int64{
				"allow_creation_of_contracts": 1,
				"allow_tvm_constantinople":    1,
				"allow_tvm_solidity059":       1,
				"allow_tvm_istanbul":          1,
				"allow_tvm_compatible_evm":    1,
				"allow_tvm_shanghai":          1,
				"energy_fee":                  420,
				"max_fee_limit":               15_000_000_000,
			},
		}
		_, gHash, err := SetupGenesisBlock(intercept, genesis)
		if err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}

		// Contract 1: unconditionally calls BLOCKHASH(0); POP; STOP.
		bhCode := []byte{byte(vm.PUSH1), 0x00, byte(vm.BLOCKHASH), byte(vm.POP), byte(vm.STOP)}

		// Contract 2: if GAS > 1_000_000 (initial high probe) -> skip BLOCKHASH and burn ~52 gas so
		// twoTimes gives ~104 gas (> 44 gas needed to reach BLOCKHASH); when GAS <= 1_000_000
		// (intermediate probe), execute BLOCKHASH(0) so an injected DB error hits mid-search!
		midProbeCode := []byte{
			byte(vm.PUSH3), 0x0f, 0x42, 0x40, // pc 0..3: 1_000_000
			byte(vm.GAS),       // pc 4
			byte(vm.GT),        // pc 5: GAS > 1_000_000
			byte(vm.PUSH1), 13, // pc 6..7
			byte(vm.JUMPI),       // pc 8
			byte(vm.PUSH1), 0x00, // pc 9..10
			byte(vm.BLOCKHASH), // pc 11
			byte(vm.POP),       // pc 12
			byte(vm.JUMPDEST),  // pc 13
			byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
			byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x20, byte(vm.MSTORE),
			byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x40, byte(vm.MSTORE),
			byte(vm.STOP),
		}

		// Contract 2b (binary-search mid probe, distinct from twoTimes doubling probe):
		//   - High probe (GAS > 20_000_000): jumps to pc 28 (burns ~80 gas via MSTORE -> low ~ 33_600, twoTimes ~ 67_200 -> ~160 gas)
		//   - Doubling probe (GAS <= 1_000): jumps to pc 18 -> REVERT (non-fatal, advances low = twoTimes and enters binary search!)
		//   - Binary-search mid probe (1_000 < GAS <= 20_000_000, ~17.8M gas): jumps to pc 23 -> BLOCKHASH(0) hitting dbReadErr!
		binSearchProbeCode := []byte{
			byte(vm.PUSH4), 0x01, 0x31, 0x2d, 0x00, // pc 0..4: 20_000_000
			byte(vm.GAS),       // pc 5
			byte(vm.GT),        // pc 6: GAS > 20_000_000
			byte(vm.PUSH1), 28, // pc 7..8
			byte(vm.JUMPI),             // pc 9
			byte(vm.PUSH2), 0x03, 0xe8, // pc 10..12: 1_000
			byte(vm.GAS),       // pc 13
			byte(vm.GT),        // pc 14: GAS > 1_000
			byte(vm.PUSH1), 23, // pc 15..16
			byte(vm.JUMPI),       // pc 17
			byte(vm.PUSH1), 0x00, // pc 18..19
			byte(vm.PUSH1), 0x00, // pc 20..21
			byte(vm.REVERT),      // pc 22 (twoTimes probe)
			byte(vm.JUMPDEST),    // pc 23 (binary-search mid probe)
			byte(vm.PUSH1), 0x00, // pc 24..25
			byte(vm.BLOCKHASH), // pc 26
			byte(vm.POP),       // pc 27
			byte(vm.JUMPDEST),  // pc 28 (high probe)
			byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
			byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x20, byte(vm.MSTORE),
			byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x40, byte(vm.MSTORE),
			byte(vm.STOP),
		}

		// Contract 3 (P2-R7-04): primary (BLOCKHASH(0) == gHash) emits LOG0 + REVERT;
		// replay (alternate BLOCKHASH(0) != gHash) hits INVALID (0xfe -> vm.ErrInvalidOpCode).
		var divInvalidCode []byte
		divInvalidCode = append(divInvalidCode, byte(vm.PUSH1), 0x00, byte(vm.BLOCKHASH), byte(vm.PUSH32))
		divInvalidCode = append(divInvalidCode, gHash[:]...)
		divInvalidCode = append(divInvalidCode,
			byte(vm.EQ), byte(vm.ISZERO), byte(vm.PUSH1), 51, byte(vm.JUMPI),
			byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.LOG0),
			byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.REVERT),
			byte(vm.JUMPDEST), 0xfe,
		)

		gRoot := rawdb.ReadGenesisStateRoot(intercept)
		st, err := state.New(gRoot, sdb)
		if err != nil {
			t.Fatalf("state.New: %v", err)
		}
		for _, pair := range []struct {
			addr tcommon.Address
			code []byte
		}{
			{bhAddr, bhCode},
			{midProbeAddr, midProbeCode},
			{binSearchProbeAddr, binSearchProbeCode},
			{divInvalidAddr, divInvalidCode},
		} {
			st.CreateAccount(pair.addr, corepb.AccountType_Contract)
			st.SetContract(pair.addr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: pair.addr[:]})
			st.SetCode(pair.addr, pair.code)
		}
		newRoot, err := commitGenesisFixture(t, intercept, st)
		if err != nil {
			t.Fatalf("commitGenesisFixture: %v", err)
		}
		rawdb.WriteGenesisStateRoot(intercept, newRoot)
		rawdb.WriteBlockStateRoot(intercept, gHash, newRoot)

		bc, err := NewBlockChain(intercept, sdb, params.MainnetChainConfig)
		if err != nil {
			t.Fatalf("NewBlockChain: %v", err)
		}
		defer bc.Close()
		blk1 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         1,
					Timestamp:      3000,
					ParentHash:     bc.CurrentBlock().Hash().Bytes(),
					WitnessAddress: witness[:],
				},
			},
		})
		if err := bc.InsertBlock(blk1); err != nil {
			t.Fatalf("InsertBlock: %v", err)
		}
		b := NewTronBackend(bc, nil)

		// Derive block-0 rawdb keys cleanly via rawdb.WriteBlock.
		altBlk0 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 0, Timestamp: 999}},
		})
		altBlk0Bytes, _ := proto.Marshal(altBlk0.Proto())
		altBlk0Hash := altBlk0.Hash()
		probeDB := ethrawdb.NewMemoryDatabase()
		if err := rawdb.WriteBlock(probeDB, altBlk0); err != nil {
			t.Fatalf("probe rawdb.WriteBlock: %v", err)
		}
		var block0Key, bnh0Key []byte
		it := probeDB.NewIterator(nil, nil)
		for it.Next() {
			k := append([]byte(nil), it.Key()...)
			v := it.Value()
			if rawdb.ClassifyPhysicalKeyString(string(k)) == rawdb.PhysicalKeyFamilyBlockBody {
				block0Key = k
			} else if bytes.Equal(v, altBlk0Hash[:]) {
				bnh0Key = k
			}
		}
		it.Release()
		if len(block0Key) == 0 {
			t.Fatal("failed to derive block-0 body key")
		}

		grpcSrv := grpcapi.NewServer(b, "")
		mux := http.NewServeMux()
		tronapi.NewAPI(b).RegisterRoutes(mux)
		httpSrv := httptest.NewServer(mux)
		defer httpSrv.Close()

		// Sub-case A (P2-R7-02): Inject DB read error on block-0 lookup.
		dbReadErr := errors.New("injected blockhash disk io failure")
		intercept.mu.Lock()
		intercept.onGetValue = func(key []byte, fam rawdb.PhysicalKeyFamily) ([]byte, bool, error) {
			if bytes.Equal(key, block0Key) || (len(bnh0Key) > 0 && bytes.Equal(key, bnh0Key)) {
				return nil, true, dbReadErr
			}
			return nil, false, nil
		}
		intercept.mu.Unlock()

		var ie *tronapi.ContractInfraError
		if _, err := b.TriggerConstantContractWithOptions(owner, bhAddr, nil, tronapi.ContractCallOptions{}); !errors.As(err, &ie) || !errors.Is(err, dbReadErr) {
			t.Fatalf("BLOCKHASH DB error TriggerConstantContract err = %v, want *tronapi.ContractInfraError wrapping dbReadErr", err)
		}
		if _, err := b.EstimateEnergyWithOptions(owner, bhAddr, nil, tronapi.ContractCallOptions{}); !errors.As(err, &ie) || !errors.Is(err, dbReadErr) {
			t.Fatalf("BLOCKHASH DB error EstimateEnergy err = %v, want *tronapi.ContractInfraError wrapping dbReadErr", err)
		}
		// Doubling (twoTimes) AND binary-search (mid) intermediate probe DB errors MUST fail closed wrapping dbReadErr!
		if est, err := b.EstimateEnergyWithOptions(owner, midProbeAddr, nil, tronapi.ContractCallOptions{}); !errors.As(err, &ie) || !errors.Is(err, dbReadErr) {
			t.Fatalf("doubling-probe BLOCKHASH DB error EstimateEnergy = (%d, %v), want *tronapi.ContractInfraError wrapping dbReadErr", est, err)
		}
		if est, err := b.EstimateEnergyWithOptions(owner, binSearchProbeAddr, nil, tronapi.ContractCallOptions{}); !errors.As(err, &ie) || !errors.Is(err, dbReadErr) {
			t.Fatalf("binary-search mid-probe BLOCKHASH DB error EstimateEnergy = (%d, %v), want *tronapi.ContractInfraError wrapping dbReadErr", est, err)
		}
		// Verify gRPC & HTTP BOTH classify as OTHER_ERROR (not CONTRACT_EXE_ERROR).
		for _, target := range []tcommon.Address{bhAddr, midProbeAddr, binSearchProbeAddr} {
			reqPB := &contractpb.TriggerSmartContract{OwnerAddress: owner[:], ContractAddress: target[:]}
			if gEst, err := grpcSrv.EstimateEnergy(context.Background(), reqPB); err != nil || gEst.GetResult().GetResult() || gEst.GetResult().GetCode() != apipb.Return_OTHER_ERROR {
				t.Fatalf("BLOCKHASH DB error gRPC EstimateEnergy(%s) = (%+v, %v), want OTHER_ERROR", target.Hex(), gEst, err)
			}
			payload := fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","visible":true}`,
				tcrypto.AddressToBase58(owner), tcrypto.AddressToBase58(target))
			resp, err := http.Post(httpSrv.URL+"/wallet/estimateenergy", "application/json", strings.NewReader(payload))
			if err != nil {
				t.Fatalf("BLOCKHASH DB error HTTP estimateenergy: %v", err)
			}
			var body map[string]any
			_ = json.NewDecoder(resp.Body).Decode(&body)
			resp.Body.Close()
			if ro, _ := body["result"].(map[string]any); ro["result"] != nil || ro["code"] != "OTHER_ERROR" {
				t.Fatalf("BLOCKHASH DB error HTTP estimateenergy(%s) = %+v, want omitted result + OTHER_ERROR", target.Hex(), body)
			}
		}
		if gExt, err := grpcSrv.TriggerConstantContract(context.Background(), &contractpb.TriggerSmartContract{OwnerAddress: owner[:], ContractAddress: bhAddr[:]}); err != nil || gExt.GetResult().GetResult() || gExt.GetResult().GetCode() != apipb.Return_OTHER_ERROR {
			t.Fatalf("BLOCKHASH DB error gRPC TriggerConstantContract = (%+v, %v), want OTHER_ERROR", gExt, err)
		}

		// Sub-case B (P2-R7-04): Non-REVERT replay divergence (primary REVERT, replay INVALID 0xfe).
		var hashReads atomic.Int64
		intercept.mu.Lock()
		intercept.onGetValue = func(key []byte, fam rawdb.PhysicalKeyFamily) ([]byte, bool, error) {
			if bytes.Equal(key, block0Key) && hashReads.Add(1) >= 2 {
				return altBlk0Bytes, true, nil
			}
			if len(bnh0Key) > 0 && bytes.Equal(key, bnh0Key) && hashReads.Add(1) >= 2 {
				return altBlk0Hash[:], true, nil
			}
			return nil, false, nil
		}
		intercept.mu.Unlock()

		hashReads.Store(0)
		_, divErr := b.TriggerConstantContractWithOptions(owner, divInvalidAddr, nil, tronapi.ContractCallOptions{})
		if !errors.As(divErr, &ie) || !errors.Is(divErr, vm.ErrInvalidOpCode) || !strings.Contains(divErr.Error(), "revert replay diverged") {
			t.Fatalf("non-REVERT replay divergence err = %v, want *tronapi.ContractInfraError wrapping vm.ErrInvalidOpCode", divErr)
		}
		hashReads.Store(0)
		if gExt, err := grpcSrv.TriggerConstantContract(context.Background(), &contractpb.TriggerSmartContract{OwnerAddress: owner[:], ContractAddress: divInvalidAddr[:]}); err != nil || gExt.GetResult().GetResult() || gExt.GetResult().GetCode() != apipb.Return_OTHER_ERROR {
			t.Fatalf("non-REVERT replay divergence gRPC TriggerConstantContract = (%+v, %v), want OTHER_ERROR (not CONTRACT_EXE_ERROR)", gExt, err)
		}
		hashReads.Store(0)
		payloadDiv := fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","visible":true}`,
			tcrypto.AddressToBase58(owner), tcrypto.AddressToBase58(divInvalidAddr))
		respDiv, err := http.Post(httpSrv.URL+"/wallet/triggerconstantcontract", "application/json", strings.NewReader(payloadDiv))
		if err != nil {
			t.Fatalf("non-REVERT replay divergence HTTP: %v", err)
		}
		var bodyDiv map[string]any
		_ = json.NewDecoder(respDiv.Body).Decode(&bodyDiv)
		respDiv.Body.Close()
		if ro, _ := bodyDiv["result"].(map[string]any); ro["result"] != nil || ro["code"] != "OTHER_ERROR" {
			t.Fatalf("non-REVERT replay divergence HTTP = %+v, want omitted result + OTHER_ERROR", bodyDiv)
		}
	})

	t.Run("P2-R7-03-missing-child-contract-bytecode-fails-closed-vs-EOA-succeeds", func(t *testing.T) {
		diskdb := ethrawdb.NewMemoryDatabase()
		sdb := state.NewDatabase(diskdb)
		owner := testProcessorAddr(1)
		witness := testProcessorAddr(2)
		outerMissingAddr := testProcessorAddr(0xe4)
		childMissingAddr := testProcessorAddr(0xe5)
		outerEOAAddr := testProcessorAddr(0xe6)
		eoaAddr := testProcessorAddr(0xe7)

		// Assert inner CALL returns 1 (ISZERO -> REVERT) and forward 32-byte return data so both
		// EOA controls and cold-only child executions are genuinely verified!
		buildCaller := func(target tcommon.Address) []byte {
			var code []byte
			code = append(code,
				byte(vm.PUSH1), 0x20, // outSize = 32 (pc 0..1)
				byte(vm.PUSH1), 0x00, // outOffset = 0 (pc 2..3)
				byte(vm.PUSH1), 0x00, // inSize = 0 (pc 4..5)
				byte(vm.PUSH1), 0x00, // inOffset = 0 (pc 6..7)
				byte(vm.PUSH1), 0x00, // value = 0 (pc 8..9)
				byte(vm.PUSH20), // pc 10..30
			)
			code = append(code, target[1:]...)
			code = append(code,
				byte(vm.PUSH2), 0x40, 0x00, // gas (pc 31..33)
				byte(vm.CALL),      // pc 34
				byte(vm.ISZERO),    // pc 35: 1 if CALL failed
				byte(vm.PUSH1), 44, // pc 36..37: jump to REVERT JUMPDEST at pc 44
				byte(vm.JUMPI),       // pc 38
				byte(vm.PUSH1), 0x20, // pc 39..40
				byte(vm.PUSH1), 0x00, // pc 41..42
				byte(vm.RETURN),      // pc 43
				byte(vm.JUMPDEST),    // pc 44
				byte(vm.PUSH1), 0x00, // pc 45..46
				byte(vm.PUSH1), 0x00, // pc 47..48
				byte(vm.REVERT), // pc 49
			)
			return code
		}
		// Child returns 32-byte word 0x42.
		childCode := []byte{
			byte(vm.PUSH1), 0x42, byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
			byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
		}
		childCodeHash := tcommon.Keccak256(childCode)

		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Accounts: []params.GenesisAccount{
				{Address: owner, Balance: 100_000_000_000},
				{Address: eoaAddr, Balance: 1_000_000},
			},
			Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
			DynamicProperties: map[string]int64{
				"allow_creation_of_contracts": 1,
				"allow_tvm_constantinople":    1,
				"allow_tvm_solidity059":       1,
				"allow_tvm_compatible_evm":    1,
				"energy_fee":                  420,
				"max_fee_limit":               15_000_000_000,
			},
		}
		_, gHash, err := SetupGenesisBlock(diskdb, genesis)
		if err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}
		gRoot := rawdb.ReadGenesisStateRoot(diskdb)
		st, err := state.New(gRoot, sdb)
		if err != nil {
			t.Fatalf("state.New: %v", err)
		}
		for _, pair := range []struct {
			addr tcommon.Address
			code []byte
		}{
			{outerMissingAddr, buildCaller(childMissingAddr)},
			{childMissingAddr, childCode},
			{outerEOAAddr, buildCaller(eoaAddr)},
		} {
			st.CreateAccount(pair.addr, corepb.AccountType_Contract)
			st.SetContract(pair.addr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: pair.addr[:]})
			st.SetCode(pair.addr, pair.code)
		}
		newRoot, err := commitGenesisFixture(t, diskdb, st)
		if err != nil {
			t.Fatalf("commitGenesisFixture: %v", err)
		}
		rawdb.WriteGenesisStateRoot(diskdb, newRoot)
		rawdb.WriteBlockStateRoot(diskdb, gHash, newRoot)

		// Delete ONLY the child contract's state-code row and open a fresh state.Database so codeCache is cold.
		if err := diskdb.Delete(rawdb.StateCodeKey(childCodeHash)); err != nil {
			t.Fatalf("delete child state code: %v", err)
		}
		freshSDB := state.NewDatabase(diskdb)
		bc, err := NewBlockChain(diskdb, freshSDB, params.MainnetChainConfig)
		if err != nil {
			t.Fatalf("NewBlockChain: %v", err)
		}
		defer bc.Close()
		b := NewTronBackend(bc, nil)

		var ie *tronapi.ContractInfraError
		if _, err := b.TriggerConstantContractWithOptions(owner, outerMissingAddr, nil, tronapi.ContractCallOptions{}); !errors.As(err, &ie) {
			t.Fatalf("missing child bytecode TriggerConstantContract err = %v, want *tronapi.ContractInfraError", err)
		}
		if _, err := b.EstimateEnergyWithOptions(owner, outerMissingAddr, nil, tronapi.ContractCallOptions{}); !errors.As(err, &ie) {
			t.Fatalf("missing child bytecode EstimateEnergy err = %v, want *tronapi.ContractInfraError", err)
		}
		grpcSrv := grpcapi.NewServer(b, "")
		if gExt, err := grpcSrv.TriggerConstantContract(context.Background(), &contractpb.TriggerSmartContract{OwnerAddress: owner[:], ContractAddress: outerMissingAddr[:]}); err != nil || gExt.GetResult().GetResult() || gExt.GetResult().GetCode() != apipb.Return_OTHER_ERROR {
			t.Fatalf("missing child bytecode gRPC TriggerConstantContract = (%+v, %v), want OTHER_ERROR", gExt, err)
		}
		if gEst, err := grpcSrv.EstimateEnergy(context.Background(), &contractpb.TriggerSmartContract{OwnerAddress: owner[:], ContractAddress: outerMissingAddr[:]}); err != nil || gEst.GetResult().GetResult() || gEst.GetResult().GetCode() != apipb.Return_OTHER_ERROR {
			t.Fatalf("missing child bytecode gRPC EstimateEnergy = (%+v, %v), want OTHER_ERROR", gEst, err)
		}

		// Control: outer calling an EOA (legitimately empty codeHash) MUST succeed with inner CALL == 1!
		if _, err := b.TriggerConstantContractWithOptions(owner, outerEOAAddr, nil, tronapi.ContractCallOptions{}); err != nil {
			t.Fatalf("EOA child call TriggerConstantContract failed: %v", err)
		}
		if _, err := b.EstimateEnergyWithOptions(owner, outerEOAAddr, nil, tronapi.ContractCallOptions{}); err != nil {
			t.Fatalf("EOA child call EstimateEnergy failed: %v", err)
		}

		// P2-R8-01A: Cold-only child contract on HEAD (bc.stateCodeColdHistory serving valid code)
		// MUST succeed on BOTH TriggerConstantContract AND EstimateEnergy with child return value 0x42!
		coldOnly := &mockColdCodeHistory{
			fn: func(hash tcommon.Hash, cutoff uint64) ([]byte, bool, error) {
				if hash == childCodeHash && cutoff == math.MaxUint64 {
					return append([]byte(nil), childCode...), true, nil
				}
				return nil, false, nil
			},
		}
		bcColdHead, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), params.MainnetChainConfig)
		if err != nil {
			t.Fatalf("NewBlockChain cold head: %v", err)
		}
		defer bcColdHead.Close()
		bcColdHead.stateCodeColdHistory = coldOnly
		bColdHead := NewTronBackend(bcColdHead, nil)
		coldRes, err := bColdHead.TriggerConstantContractWithOptions(owner, outerMissingAddr, nil, tronapi.ContractCallOptions{})
		if err != nil || len(coldRes.Result) != 32 || coldRes.Result[31] != 0x42 {
			t.Fatalf("cold-only head child TriggerConstantContract = (%+v, %v), want trailing 0x42", coldRes, err)
		}
		if est, err := bColdHead.EstimateEnergyWithOptions(owner, outerMissingAddr, nil, tronapi.ContractCallOptions{}); err != nil || est <= 0 {
			t.Fatalf("cold-only head child EstimateEnergy = (%d, %v), want positive energy", est, err)
		}

		// P2-R8-01B: Transient cold-read failure (call #1 returns error, call #2 would return valid code)
		// MUST fail closed on BOTH TriggerConstantContract AND EstimateEnergy with NO independent 2nd cold read!
		transientColdErr := errors.New("injected transient cold code io failure")
		for _, op := range []string{"trigger", "estimate"} {
			var coldCalls atomic.Int64
			flakyCold := &mockColdCodeHistory{
				fn: func(hash tcommon.Hash, cutoff uint64) ([]byte, bool, error) {
					if hash == childCodeHash {
						if coldCalls.Add(1) == 1 {
							return nil, false, transientColdErr
						}
						return append([]byte(nil), childCode...), true, nil
					}
					return nil, false, nil
				},
			}
			bcFlaky, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("NewBlockChain flaky (%s): %v", op, err)
			}
			bcFlaky.stateCodeColdHistory = flakyCold
			bFlaky := NewTronBackend(bcFlaky, nil)
			var gotErr error
			if op == "trigger" {
				_, gotErr = bFlaky.TriggerConstantContractWithOptions(owner, outerMissingAddr, nil, tronapi.ContractCallOptions{})
			} else {
				_, gotErr = bFlaky.EstimateEnergyWithOptions(owner, outerMissingAddr, nil, tronapi.ContractCallOptions{})
			}
			bcFlaky.Close()
			if !errors.As(gotErr, &ie) || !errors.Is(gotErr, transientColdErr) {
				t.Fatalf("transient cold failure (%s) err = %v, want *tronapi.ContractInfraError wrapping transientColdErr", op, gotErr)
			}
			if got := coldCalls.Load(); got != 1 {
				t.Fatalf("transient cold failure (%s) made %d cold lookups, want 1 (no independent 2nd cold lookup)", op, got)
			}
		}
	})

	t.Run("P2-R7-07-energy-fork-gating-validation-order-and-nonconstant-tx-build", func(t *testing.T) {
		contractAddr := testProcessorAddr(0xe8)
		missingAddr := testProcessorAddr(0xe9)
		noopCode := []byte{byte(vm.STOP)}
		constABI := &contractpb.SmartContract_ABI{
			Entrys: []*contractpb.SmartContract_ABI_Entry{
				{
					Name:            "readVal",
					Type:            contractpb.SmartContract_ABI_Entry_Function,
					StateMutability: contractpb.SmartContract_ABI_Entry_View,
					Constant:        true,
				},
				{
					Name:            "writeVal",
					Type:            contractpb.SmartContract_ABI_Entry_Function,
					StateMutability: contractpb.SmartContract_ABI_Entry_Nonpayable,
				},
			},
		}
		constSel := tcrypto.Keccak256([]byte("readVal()"))[:4]
		nonConstSel := tcrypto.Keccak256([]byte("writeVal()"))[:4]

		// 1. Pre-energy-limit-fork (Mainnet genesis block 0 < 4727890): negative CallValue & CallTokenValue are NOT rejected!
		bPre, ownerPre := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
			"allow_tvm_transfer_trc10": 1,
			"allow_multi_sign":         1,
			"max_fee_limit":            1000,
		}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
			sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
			sdb.SetContract(contractAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: contractAddr[:]})
			sdb.SetCode(contractAddr, noopCode)
		})
		if _, err := bPre.TriggerConstantContractWithOptions(ownerPre, contractAddr, nil, tronapi.ContractCallOptions{CallValue: -5, CallTokenValue: -3}); err != nil {
			t.Fatalf("pre-energy-fork negative CallValue/CallTokenValue failed: %v, want nil", err)
		}

		// 2. Post-energy-limit-fork (BlockNumForEnergyLimit = 0):
		postForkCfg := *params.MainnetChainConfig
		zeroFork := int64(0)
		postForkCfg.BlockNumForEnergyLimit = &zeroFork
		bPost, ownerPost := newContractAuditChain(t, &postForkCfg, map[string]int64{
			"allow_tvm_transfer_trc10": 1,
			"allow_multi_sign":         1,
			"max_fee_limit":            1000,
		}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
			sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
			sdb.SetContract(contractAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: contractAddr[:]})
			_ = sdb.WriteContractABI(contractAddr, constABI)
			sdb.SetCode(contractAddr, noopCode)
			sdb.AddBalance(contractAddr, 10_000)
		})

		var ve *tronapi.ContractValidateError
		// Post-fork negative values rejected with Java messages:
		if _, err := bPost.TriggerConstantContractWithOptions(ownerPost, contractAddr, nil, tronapi.ContractCallOptions{CallValue: -1}); !errors.As(err, &ve) || err.Error() != "callValue must be >= 0" {
			t.Fatalf("post-fork negative CallValue err = %v, want 'callValue must be >= 0'", err)
		}
		if _, err := bPost.TriggerConstantContractWithOptions(ownerPost, contractAddr, nil, tronapi.ContractCallOptions{CallTokenValue: -1}); !errors.As(err, &ve) || err.Error() != "tokenValue must be >= 0" {
			t.Fatalf("post-fork negative CallTokenValue err = %v, want 'tokenValue must be >= 0'", err)
		}

		// Exact Java validation ordering:
		// (a) Missing contract beats negative CallValue and negative FeeLimit!
		if _, err := bPost.TriggerConstantContractWithOptions(ownerPost, missingAddr, nil, tronapi.ContractCallOptions{CallValue: -1, FeeLimit: -1}); !errors.As(err, &ve) || err.Error() != "Smart contract is not exist." {
			t.Fatalf("missing contract + negative CallValue err = %v, want 'Smart contract is not exist.'", err)
		}
		// (b) Invalid tokenId=1 beats negative FeeLimit=-1!
		if _, err := bPost.TriggerConstantContractWithOptions(ownerPost, contractAddr, nil, tronapi.ContractCallOptions{TokenID: 1, FeeLimit: -1}); !errors.As(err, &ve) || err.Error() != "tokenId must be > 1000000" {
			t.Fatalf("invalid tokenId + negative FeeLimit err = %v, want 'tokenId must be > 1000000'", err)
		}
		// (c) Excessive FeeLimit beats self-transfer!
		if _, err := bPost.TriggerConstantContractWithOptions(contractAddr, contractAddr, nil, tronapi.ContractCallOptions{FeeLimit: 1001, CallValue: 1}); !errors.As(err, &ve) || err.Error() != "feeLimit must be >= 0 and <= 1000" {
			t.Fatalf("excessive FeeLimit + self-transfer err = %v, want 'feeLimit must be >= 0 and <= 1000'", err)
		}
		// (d) Constant creation (contractAddr == zero) skips non-constant negative CallValue/CallTokenValue checks (VMActuator.java:390-407)!
		if _, err := bPost.TriggerConstantContractWithOptions(ownerPost, tcommon.Address{}, noopCode, tronapi.ContractCallOptions{CallValue: -5, CallTokenValue: -3}); err != nil {
			t.Fatalf("constant creation with negative CallValue/CallTokenValue failed: %v, want nil per VMActuator.java:390-407", err)
		}
		// (e) Non-constant BuildTriggerContractTransactionWithOptionsContext skips execution-time feeLimit/callValue rejections before ABI selection!
		txNonConst, simNonConst, err := bPost.BuildTriggerContractTransactionWithOptionsContext(
			context.Background(), ownerPost, contractAddr, nonConstSel, -1, tronapi.ContractCallOptions{CallValue: -5, PermissionID: 2})
		if err != nil || txNonConst == nil || simNonConst != nil {
			t.Fatalf("non-constant BuildTriggerContractTransaction(feeLimit=-1, CallValue=-5) = (%v, %v, %v), want unsigned tx without execution validation", txNonConst, simNonConst, err)
		}
		if txNonConst.GetRawData().GetFeeLimit() != -1 || txNonConst.GetRawData().GetContract()[0].GetPermissionId() != 2 {
			t.Fatalf("non-constant built tx feeLimit=%d perm=%d, want (-1, 2)", txNonConst.GetRawData().GetFeeLimit(), txNonConst.GetRawData().GetContract()[0].GetPermissionId())
		}
		var decodedNonConst contractpb.TriggerSmartContract
		if err := anypb.UnmarshalTo(txNonConst.GetRawData().GetContract()[0].GetParameter(), &decodedNonConst, proto.UnmarshalOptions{}); err != nil {
			t.Fatalf("unmarshal non-constant TriggerSmartContract: %v", err)
		}
		if decodedNonConst.GetCallValue() != -5 {
			t.Fatalf("non-constant built tx CallValue = %d, want -5", decodedNonConst.GetCallValue())
		}
		// Constant method on the same contract DOES execute and reject negative feeLimit with exact Java message!
		if _, _, err := bPost.BuildTriggerContractTransactionWithOptionsContext(
			context.Background(), ownerPost, contractAddr, constSel, -1, tronapi.ContractCallOptions{}); !errors.As(err, &ve) || err.Error() != "feeLimit must be >= 0 and <= 1000" {
			t.Fatalf("constant BuildTriggerContractTransaction(feeLimit=-1) err = %v, want 'feeLimit must be >= 0 and <= 1000'", err)
		}
	})

	t.Run("P2-R7-08-distinct-TRX-vs-TRC10-transfer-validation-messages", func(t *testing.T) {
		contractAddr := testProcessorAddr(0xea)
		missingOwner := testProcessorAddr(0xeb)
		zeroTokenOwner := testProcessorAddr(0xec)
		smallTokenOwner := testProcessorAddr(0xed)

		b, owner := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
			"allow_tvm_transfer_trc10": 1,
			"allow_multi_sign":         1,
			"allow_same_token_name":    1,
		}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
			sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
			sdb.SetContract(contractAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: contractAddr[:]})
			sdb.SetCode(contractAddr, []byte{byte(vm.STOP)})
			sdb.CreateAccount(zeroTokenOwner, corepb.AccountType_Normal)
			sdb.AddBalance(zeroTokenOwner, 10_000_000)
			sdb.CreateAccount(smallTokenOwner, corepb.AccountType_Normal)
			sdb.AddBalance(smallTokenOwner, 10_000_000)
			sdb.SetTRC10Balance(smallTokenOwner, 1000007, 1)
			_ = sdb.WriteAssetIssue(1000007, &contractpb.AssetIssueContract{Id: "1000007", Name: []byte("TOK")})
		})

		grpcSrv := grpcapi.NewServer(b, "")
		mux := http.NewServeMux()
		tronapi.NewAPI(b).RegisterRoutes(mux)
		httpSrv := httptest.NewServer(mux)
		defer httpSrv.Close()

		for _, tc := range []struct {
			name         string
			caller       tcommon.Address
			opts         tronapi.ContractCallOptions
			wantMsg      string
			wantIsInsuff bool
		}{
			{"missing_trx_owner", missingOwner, tronapi.ContractCallOptions{CallValue: 10}, "Validate InternalTransfer error, no OwnerAccount.", false},
			{"insufficient_trx", zeroTokenOwner, tronapi.ContractCallOptions{CallValue: 20_000_000}, "Validate InternalTransfer error, balance is not sufficient.", true},
			{"missing_trc10_owner", missingOwner, tronapi.ContractCallOptions{TokenID: 1000007, CallTokenValue: 1}, "No owner account!", false},
			{"missing_trc10_asset", owner, tronapi.ContractCallOptions{TokenID: 1000999, CallTokenValue: 1}, "No asset !", false},
			{"zero_trc10_balance", zeroTokenOwner, tronapi.ContractCallOptions{TokenID: 1000007, CallTokenValue: 1}, "assetBalance must greater than 0.", true},
			{"insufficient_positive_trc10_balance", smallTokenOwner, tronapi.ContractCallOptions{TokenID: 1000007, CallTokenValue: 2}, "assetBalance is not sufficient.", true},
		} {
			var ve *tronapi.ContractValidateError
			_, err := b.TriggerConstantContractWithOptions(tc.caller, contractAddr, nil, tc.opts)
			if !errors.As(err, &ve) || err.Error() != tc.wantMsg || errors.Is(err, vm.ErrInsufficientBalance) != tc.wantIsInsuff {
				t.Fatalf("%s TriggerConstantContract err = (%v, isInsuff=%v), want (%q, isInsuff=%v)",
					tc.name, err, errors.Is(err, vm.ErrInsufficientBalance), tc.wantMsg, tc.wantIsInsuff)
			}
			_, estErr := b.EstimateEnergyWithOptions(tc.caller, contractAddr, nil, tc.opts)
			if !errors.As(estErr, &ve) || estErr.Error() != tc.wantMsg || errors.Is(estErr, vm.ErrInsufficientBalance) != tc.wantIsInsuff {
				t.Fatalf("%s EstimateEnergy err = (%v, isInsuff=%v), want (%q, isInsuff=%v)",
					tc.name, estErr, errors.Is(estErr, vm.ErrInsufficientBalance), tc.wantMsg, tc.wantIsInsuff)
			}
			reqPB := &contractpb.TriggerSmartContract{
				OwnerAddress:    tc.caller[:],
				ContractAddress: contractAddr[:],
				CallValue:       tc.opts.CallValue,
				TokenId:         tc.opts.TokenID,
				CallTokenValue:  tc.opts.CallTokenValue,
			}
			wantGRPCMsg := "Contract validate error : " + tc.wantMsg
			if gExt, err := grpcSrv.TriggerConstantContract(context.Background(), reqPB); err != nil ||
				gExt.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR || string(gExt.GetResult().GetMessage()) != wantGRPCMsg {
				t.Fatalf("%s gRPC TriggerConstantContract = (%+v, %v), want %q", tc.name, gExt, err, wantGRPCMsg)
			}
			payload := fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","call_value":%d,"token_id":%d,"call_token_value":%d,"visible":true}`,
				tcrypto.AddressToBase58(tc.caller), tcrypto.AddressToBase58(contractAddr), tc.opts.CallValue, tc.opts.TokenID, tc.opts.CallTokenValue)
			resp, err := http.Post(httpSrv.URL+"/wallet/triggerconstantcontract", "application/json", strings.NewReader(payload))
			if err != nil {
				t.Fatalf("%s HTTP triggerconstantcontract: %v", tc.name, err)
			}
			var body map[string]any
			_ = json.NewDecoder(resp.Body).Decode(&body)
			resp.Body.Close()
			if ro, _ := body["result"].(map[string]any); ro["result"] != nil || ro["code"] != "CONTRACT_VALIDATE_ERROR" || ro["message"] != tc.wantMsg {
				t.Fatalf("%s HTTP triggerconstantcontract = %+v, want omitted result + CONTRACT_VALIDATE_ERROR %q", tc.name, body, tc.wantMsg)
			}
		}
	})
}

// Compile-time check for unused ethdb import if needed.
var _ ethdb.KeyValueReader

type mockColdCodeHistory struct {
	fn func(codeHash tcommon.Hash, cutoff uint64) ([]byte, bool, error)
}

func (m *mockColdCodeHistory) GetCodeAtOrBefore(codeHash tcommon.Hash, cutoff uint64) ([]byte, bool, error) {
	return m.fn(codeHash, cutoff)
}

type mockVMKVStore struct {
	ethdb.Database
	getFn func(key []byte) ([]byte, error)
	hasFn func(key []byte) (bool, error)
}

func (m *mockVMKVStore) Has(key []byte) (bool, error) {
	if m.hasFn != nil {
		return m.hasFn(key)
	}
	return false, nil
}
func (m *mockVMKVStore) Get(key []byte) ([]byte, error) { return m.getFn(key) }

// TestTronBackend_Round9AuditFixes covers Round-8->Round-9 Dual Re-Review items:
//   - P2-R8-04: Corrupt witness capsule fails closed in BOTH ValidateTransaction AND ListWitnesses.
//   - P2-R8-05: Fork-vote (SystemForkVote) read failure fails closed as *tronapi.ContractInfraError;
//     stickyErrVMKV.Get latches non-not-found I/O errors even when Has returns (false, nil),
//     and strictly rejects malformed GenesisWitnesses bytes.
//   - P2-R8-06: allow_creation_of_contracts == 0 rejects constant creation ("vm work is off...")
//     and constant call ("VM work is off..."); creation-address collision with an existing
//     ordinary (non-contract) account fails closed on BOTH TriggerConstantContract AND
//     EstimateEnergy (using the high-probe FeeLimit-derived deploy address, before transfer checks).
//   - P2-R8-07: Non-empty all-zero ContractAddress on gRPC returns "Smart contract is not exist."
//     (never creation); invalid-prefix OwnerAddress with positive TRX/TRC10 value returns
//     "Invalid ownerAddress!" / "Invalid ownerAddress" on both backend and gRPC.
func TestTronBackend_Round9AuditFixes(t *testing.T) {
	t.Run("P2-R8-04-corrupt-witness-capsule-fails-closed-in-ValidateTransaction-and-ListWitnesses", func(t *testing.T) {
		diskdb := ethrawdb.NewMemoryDatabase()
		sdb := state.NewDatabase(diskdb)
		owner := testProcessorAddr(1)
		dest := testProcessorAddr(3)
		witness := testProcessorAddr(2)

		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Accounts:  []params.GenesisAccount{{Address: owner, Balance: 100_000_000}},
			Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
		}
		_, gHash, err := SetupGenesisBlock(diskdb, genesis)
		if err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}
		gRoot := rawdb.ReadGenesisStateRoot(diskdb)
		st, err := state.New(gRoot, sdb)
		if err != nil {
			t.Fatalf("state.New: %v", err)
		}
		var wKey [rawdb.WitnessCapsuleStateKeyLength]byte
		rawdb.WitnessCapsuleStateKeyInto(&wKey, witness)
		if err := st.SetAccountKV(witness, kvdomains.WitnessCapsule, wKey[:], []byte{0xff, 0xff, 0xff}); err != nil {
			t.Fatalf("corrupt witness capsule: %v", err)
		}
		newRoot, err := commitGenesisFixture(t, diskdb, st)
		if err != nil {
			t.Fatalf("commitGenesisFixture: %v", err)
		}
		rawdb.WriteGenesisStateRoot(diskdb, newRoot)
		rawdb.WriteBlockStateRoot(diskdb, gHash, newRoot)

		bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), params.MainnetChainConfig)
		if err != nil {
			t.Fatalf("NewBlockChain: %v", err)
		}
		defer bc.Close()
		b := NewTronBackend(bc, nil)

		if _, err := b.ListWitnesses(); err == nil || !strings.Contains(err.Error(), "read witness") {
			t.Fatalf("ListWitnesses with corrupt witness capsule err = %v, want read witness decode error", err)
		}
		txPB, err := tronapi.BuildTransaction(0, gHash.Bytes(), 0, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
			OwnerAddress: owner[:],
			ToAddress:    dest[:],
			Amount:       100,
		}, 0)
		if err != nil {
			t.Fatalf("BuildTransaction: %v", err)
		}
		var ie *tronapi.ContractInfraError
		if err := b.ValidateTransaction(types.NewTransactionFromPB(txPB)); !errors.As(err, &ie) || !strings.Contains(err.Error(), "read witness") || !strings.Contains(err.Error(), "statecodec") {
			t.Fatalf("ValidateTransaction with corrupt witness capsule err = %v, want *tronapi.ContractInfraError with witness statecodec cause", err)
		}
	})

	t.Run("P2-R8-05-fork-vote-error-generic-Get-error-and-malformed-genesis-witnesses", func(t *testing.T) {
		// 1. Direct stickyErrVMKV.Get tests: non-not-found error latched even if Has==(false,nil),
		//    and malformed GenesisWitnesses payload fails closed.
		ioErr := errors.New("disk read EIO")
		sticky := newStickyErrVMKV(vmKVStore{BufferedKVStore: &mockVMKVStore{
			Database: ethrawdb.NewMemoryDatabase(),
			getFn:    func(key []byte) ([]byte, error) { return nil, ioErr },
			hasFn:    func(key []byte) (bool, error) { return false, nil },
		}})
		if _, err := sticky.Get([]byte("some-key")); !errors.Is(err, ioErr) || !errors.Is(sticky.Err(), ioErr) {
			t.Fatalf("stickyErrVMKV.Get non-not-found err=(%v, latched=%v), want ioErr", err, sticky.Err())
		}
		gwKey := genesisWitnessesPhysicalKey()
		if len(gwKey) == 0 {
			t.Fatal("genesisWitnessesPhysicalKey returned empty key")
		}
		stickyGW := newStickyErrVMKV(vmKVStore{BufferedKVStore: &mockVMKVStore{
			Database: ethrawdb.NewMemoryDatabase(),
			getFn: func(key []byte) ([]byte, error) {
				if bytes.Equal(key, gwKey) {
					return []byte{0xff, 0xff, 0xff}, nil // truncated/invalid genesis witness list
				}
				return nil, errors.New("not found")
			},
		}})
		if _, err := stickyGW.Get(gwKey); err == nil || stickyGW.Err() == nil {
			t.Fatalf("stickyErrVMKV.Get(malformed genesis witnesses) = (%v, latched=%v), want decode error", err, stickyGW.Err())
		}

		// 2. End-to-end SystemForkVote (version 35) DB read error fails closed on TriggerConstantContract & EstimateEnergy!
		baseDB := ethrawdb.NewMemoryDatabase()
		intercept := &auditInterceptKV{Database: baseDB}
		sdb := state.NewDatabase(intercept)
		owner := testProcessorAddr(1)
		witness := testProcessorAddr(2)
		contractAddr := testProcessorAddr(0xf2)
		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Accounts:  []params.GenesisAccount{{Address: owner, Balance: 100_000_000}},
			Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
			DynamicProperties: map[string]int64{
				"allow_creation_of_contracts": 1,
				"energy_fee":                  420,
				"max_fee_limit":               15_000_000_000,
			},
		}
		_, gHash, err := SetupGenesisBlock(intercept, genesis)
		if err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}
		gRoot := rawdb.ReadGenesisStateRoot(intercept)
		st, err := state.New(gRoot, sdb)
		if err != nil {
			t.Fatalf("state.New: %v", err)
		}
		st.CreateAccount(contractAddr, corepb.AccountType_Contract)
		st.SetContract(contractAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: contractAddr[:]})
		st.SetCode(contractAddr, []byte{byte(vm.STOP)})
		if err := st.SetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemForkVote, rawdb.ForkStatsStateKey(35), []byte{0x01}); err != nil {
			t.Fatalf("seed fork vote v35: %v", err)
		}
		newRoot, err := commitGenesisFixture(t, intercept, st)
		if err != nil {
			t.Fatalf("commitGenesisFixture: %v", err)
		}
		rawdb.WriteGenesisStateRoot(intercept, newRoot)
		rawdb.WriteBlockStateRoot(intercept, gHash, newRoot)

		bc, err := NewBlockChain(intercept, state.NewDatabase(intercept), params.MainnetChainConfig)
		if err != nil {
			t.Fatalf("NewBlockChain: %v", err)
		}
		defer bc.Close()
		b := NewTronBackend(bc, nil)

		forkVoteErr := errors.New("injected fork vote v35 disk error")
		v35Subkey := rawdb.ForkStatsStateKey(35)
		intercept.mu.Lock()
		intercept.onGet = func(key []byte, fam rawdb.PhysicalKeyFamily) error {
			if fam == rawdb.PhysicalKeyFamilyKVLatest && bytes.Contains(key, v35Subkey) {
				return forkVoteErr
			}
			return nil
		}
		intercept.mu.Unlock()

		var ie *tronapi.ContractInfraError
		if _, err := b.TriggerConstantContractWithOptions(owner, contractAddr, nil, tronapi.ContractCallOptions{}); !errors.As(err, &ie) || !errors.Is(err, forkVoteErr) {
			t.Fatalf("fork-vote v35 read error TriggerConstantContract = %v, want *tronapi.ContractInfraError wrapping forkVoteErr", err)
		}
		if _, err := b.EstimateEnergyWithOptions(owner, contractAddr, nil, tronapi.ContractCallOptions{}); !errors.As(err, &ie) || !errors.Is(err, forkVoteErr) {
			t.Fatalf("fork-vote v35 read error EstimateEnergy = %v, want *tronapi.ContractInfraError wrapping forkVoteErr", err)
		}
	})

	t.Run("P2-R8-06-VM-availability-gate-and-creation-address-collision-with-ordinary-account", func(t *testing.T) {
		contractAddr := testProcessorAddr(0xf3)
		noopCode := []byte{byte(vm.STOP)}

		// 1. allow_creation_of_contracts == 0 rejects creation ("vm work is off...") and call ("VM work is off...").
		bOff, ownerOff := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
			"allow_creation_of_contracts": 0,
		}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
			sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
			sdb.SetContract(contractAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: contractAddr[:]})
			sdb.SetCode(contractAddr, noopCode)
		})
		var ve *tronapi.ContractValidateError
		if _, err := bOff.TriggerConstantContractWithOptions(ownerOff, tcommon.Address{}, noopCode, tronapi.ContractCallOptions{}); !errors.As(err, &ve) || err.Error() != "vm work is off, need to be opened by the committee" {
			t.Fatalf("allow_creation_of_contracts=0 creation err = %v, want 'vm work is off, need to be opened by the committee'", err)
		}
		if _, err := bOff.TriggerConstantContractWithOptions(ownerOff, contractAddr, nil, tronapi.ContractCallOptions{}); !errors.As(err, &ve) || err.Error() != "VM work is off, need to be opened by the committee" {
			t.Fatalf("allow_creation_of_contracts=0 call err = %v, want 'VM work is off, need to be opened by the committee'", err)
		}
		if _, err := bOff.EstimateEnergyWithOptions(ownerOff, tcommon.Address{}, noopCode, tronapi.ContractCallOptions{}); !errors.As(err, &ve) || err.Error() != "vm work is off, need to be opened by the committee" {
			t.Fatalf("allow_creation_of_contracts=0 EstimateEnergy creation err = %v", err)
		}

		// 1b. Non-canonical allow_creation_of_contracts == 2 also fails per Java DynamicPropertiesStore.java:2058-2060 (== 1).
		bTwo, ownerTwo := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
			"allow_creation_of_contracts": 2,
		}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
			sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
			sdb.SetContract(contractAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: contractAddr[:]})
			sdb.SetCode(contractAddr, noopCode)
		})
		if _, err := bTwo.TriggerConstantContractWithOptions(ownerTwo, tcommon.Address{}, noopCode, tronapi.ContractCallOptions{}); !errors.As(err, &ve) || err.Error() != "vm work is off, need to be opened by the committee" {
			t.Fatalf("allow_creation_of_contracts=2 creation err = %v, want 'vm work is off...'", err)
		}
		if _, err := bTwo.TriggerConstantContractWithOptions(ownerTwo, contractAddr, nil, tronapi.ContractCallOptions{}); !errors.As(err, &ve) || err.Error() != "VM work is off, need to be opened by the committee" {
			t.Fatalf("allow_creation_of_contracts=2 call err = %v, want 'VM work is off...'", err)
		}

		// 2. P2-R9-06: Deterministic clock-hooked creation-address collisions with ordinary accounts
		//    using an INDEPENDENTLY derived contract address (no production helper reuse!), covering:
		//    (a) TriggerConstantContract (FeeLimit=0) before insufficient balance,
		//    (b) EstimateEnergy high probe (FeeLimit=maxFee) before insufficient balance,
		//    (c) EstimateEnergy later (twoTimes) probe with a FRESH per-probe timestamp!
		const maxFee = int64(15_000_000_000)
		bOn, ownerOn := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
			"allow_creation_of_contracts": 1,
			"energy_fee":                  420,
			"max_fee_limit":               maxFee,
		}, nil)
		head := bOn.CurrentBlock()
		// Independent oracle mirroring WalletUtil.generateContractAddress(trx) + BuildTransaction wire format.
		independentCreateDeployAddr := func(owner tcommon.Address, initCode []byte, callVal, feeLimit, tsMs int64) tcommon.Address {
			csc := &contractpb.CreateSmartContract{
				OwnerAddress: owner[:],
				NewContract: &contractpb.SmartContract{
					OriginAddress:              owner[:],
					Bytecode:                   initCode,
					CallValue:                  callVal,
					ConsumeUserResourcePercent: 100,
					OriginEnergyLimit:          1,
				},
			}
			paramAny, err := anypb.New(csc)
			if err != nil {
				t.Fatalf("anypb.New: %v", err)
			}
			var refBytes [2]byte
			binary.BigEndian.PutUint16(refBytes[:], uint16(head.Number()))
			headHash := head.Hash()
			raw := &corepb.TransactionRaw{
				RefBlockBytes: refBytes[:],
				RefBlockHash:  headHash[8:16],
				Expiration:    head.Timestamp() + 60_000,
				Timestamp:     tsMs,
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_CreateSmartContract,
					Parameter: paramAny,
				}},
			}
			if feeLimit != 0 {
				raw.FeeLimit = feeLimit
			}
			rawBytes, err := proto.Marshal(raw)
			if err != nil {
				t.Fatalf("proto.Marshal raw: %v", err)
			}
			txHash := tcommon.Sha256(rawBytes)
			buf := make([]byte, 0, len(txHash)+len(owner))
			buf = append(buf, txHash[:]...)
			buf = append(buf, owner[:]...)
			h := tcommon.Keccak256(buf)
			var out tcommon.Address
			out[0] = 0x41
			copy(out[1:], h[12:32])
			return out
		}

		poorOwnerTrig := testProcessorAddr(0xf5)
		poorOwnerEst := testProcessorAddr(0xf6)
		const tsTrig = int64(1_700_000_001_000)
		const tsEstHigh = int64(1_700_000_002_000)
		aTrig := independentCreateDeployAddr(poorOwnerTrig, noopCode, 10, 0, tsTrig)
		aEstHigh := independentCreateDeployAddr(poorOwnerEst, noopCode, 10, maxFee, tsEstHigh)

		// Compute the exact energy used by high-probe creation of a simple MSTORE+STOP initcode so
		// we can independently derive the twoTimes probe's address at fresh timestamp tsLater2!
		simpleInit := []byte{
			byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
			byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x20, byte(vm.MSTORE),
			byte(vm.STOP),
		}
		var fixedTS int64 = 1_700_000_000_000
		bOn.nowMillis = func() int64 { return fixedTS }
		probeHighRes, err := bOn.TriggerConstantContractWithOptions(ownerOn, tcommon.Address{}, simpleInit, tronapi.ContractCallOptions{FeeLimit: maxFee})
		if err != nil || probeHighRes.EnergyUsed <= 0 {
			t.Fatalf("measure simpleInit creation energy = (%+v, %v)", probeHighRes, err)
		}
		twoTimesFee := probeHighRes.EnergyUsed * 420 * 2
		const tsLater1 = int64(1_700_000_003_000)
		const tsLater2 = int64(1_700_000_003_001)
		aLaterProbe := independentCreateDeployAddr(ownerOn, simpleInit, 0, twoTimesFee, tsLater2)

		commitHeadStateForBackendTest(t, bOn.chain, func(sdb *state.StateDB) {
			sdb.CreateAccount(poorOwnerTrig, corepb.AccountType_Normal)
			sdb.CreateAccount(poorOwnerEst, corepb.AccountType_Normal)
			sdb.CreateAccount(aTrig, corepb.AccountType_Normal)
			sdb.CreateAccount(aEstHigh, corepb.AccountType_Normal)
			sdb.CreateAccount(aLaterProbe, corepb.AccountType_Normal)
		})

		// (a) TriggerConstantContract hits deterministic FeeLimit=0 collision BEFORE insufficient balance!
		fixedTS = tsTrig
		wantTrigMsg := "Trying to create a contract with existing contract address: " + tcrypto.AddressToBase58(aTrig)
		if _, err := bOn.TriggerConstantContractWithOptions(poorOwnerTrig, tcommon.Address{}, noopCode, tronapi.ContractCallOptions{CallValue: 10}); !errors.As(err, &ve) || err.Error() != wantTrigMsg {
			t.Fatalf("creation collision TriggerConstantContract err = %v, want %q", err, wantTrigMsg)
		}
		// (b) Control: TriggerConstantContract on poorOwnerEst (only FeeLimit=maxFee seeded) does NOT collide -> reaches insufficient balance;
		//     EstimateEnergy hits FeeLimit=maxFee high-probe collision BEFORE insufficient balance!
		fixedTS = tsEstHigh
		if _, err := bOn.TriggerConstantContractWithOptions(poorOwnerEst, tcommon.Address{}, noopCode, tronapi.ContractCallOptions{CallValue: 10}); !errors.As(err, &ve) || err.Error() != "Validate InternalTransfer error, balance is not sufficient." {
			t.Fatalf("control TriggerConstantContract on est-only collision owner err = %v, want insufficient balance", err)
		}
		wantEstHighMsg := "Trying to create a contract with existing contract address: " + tcrypto.AddressToBase58(aEstHigh)
		if _, err := bOn.EstimateEnergyWithOptions(poorOwnerEst, tcommon.Address{}, noopCode, tronapi.ContractCallOptions{CallValue: 10}); !errors.As(err, &ve) || err.Error() != wantEstHighMsg {
			t.Fatalf("creation collision EstimateEnergy(high probe) err = %v, want %q", err, wantEstHighMsg)
		}
		// (c) Later-probe (twoTimes) collision: clock ticks from tsLater1 (high probe) -> tsLater2 (twoTimes probe)!
		var clockCalls atomic.Int64
		bOn.nowMillis = func() int64 {
			if clockCalls.Add(1) == 1 {
				return tsLater1
			}
			return tsLater2
		}
		wantLaterMsg := "Trying to create a contract with existing contract address: " + tcrypto.AddressToBase58(aLaterProbe)
		if _, err := bOn.EstimateEnergyWithOptions(ownerOn, tcommon.Address{}, simpleInit, tronapi.ContractCallOptions{}); !errors.As(err, &ve) || err.Error() != wantLaterMsg {
			t.Fatalf("creation collision EstimateEnergy(twoTimes fresh-timestamp probe) err = %v, want %q (clockCalls=%d)", err, wantLaterMsg, clockCalls.Load())
		}
		if clockCalls.Load() < 2 {
			t.Fatalf("expected >= 2 clock samples for per-probe creation timestamps, got %d", clockCalls.Load())
		}
		bOn.nowMillis = nil
	})

	t.Run("P2-R8-07-end-to-end-gRPC-all-zero-contract-and-invalid-owner-prefix", func(t *testing.T) {
		contractAddr := testProcessorAddr(0xf4)
		b, owner := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
			"allow_creation_of_contracts": 1,
			"allow_tvm_transfer_trc10":    1,
			"allow_multi_sign":            1,
		}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
			sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
			sdb.SetContract(contractAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: contractAddr[:]})
			sdb.SetCode(contractAddr, []byte{byte(vm.STOP)})
			_ = sdb.WriteAssetIssue(1000007, &contractpb.AssetIssueContract{Id: "1000007", Name: []byte("TOK")})
		})
		grpcSrv := grpcapi.NewServer(b, "")

		// 1. Non-empty 21-zero-byte ContractAddress must NEVER become creation -> "Smart contract is not exist."
		zeroContractReq := &contractpb.TriggerSmartContract{
			OwnerAddress:    owner[:],
			ContractAddress: make([]byte, 21),
			Data:            []byte{byte(vm.STOP)},
		}
		if ext, err := grpcSrv.TriggerConstantContract(context.Background(), zeroContractReq); err != nil ||
			ext.GetResult().GetResult() || ext.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR ||
			string(ext.GetResult().GetMessage()) != "Contract validate error : Smart contract is not exist." {
			t.Fatalf("gRPC all-zero ContractAddress TriggerConstantContract = (%+v, %v)", ext, err)
		}
		if est, err := grpcSrv.EstimateEnergy(context.Background(), zeroContractReq); err != nil ||
			est.GetResult().GetResult() || est.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR ||
			string(est.GetResult().GetMessage()) != "Contract validate error : Smart contract is not exist." {
			t.Fatalf("gRPC all-zero ContractAddress EstimateEnergy = (%+v, %v)", est, err)
		}

		// 2. Invalid-prefix OwnerAddress (0x42...) with positive CallValue / CallTokenValue returns
		//    Java's "Invalid ownerAddress!" (TRX) and "Invalid ownerAddress" (TRC10) instead of missing-owner.
		badOwner := append([]byte{0x42}, bytes.Repeat([]byte{0x11}, 20)...)
		if ext, err := grpcSrv.TriggerConstantContract(context.Background(), &contractpb.TriggerSmartContract{
			OwnerAddress:    badOwner,
			ContractAddress: contractAddr[:],
			CallValue:       10,
		}); err != nil || ext.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR ||
			string(ext.GetResult().GetMessage()) != "Contract validate error : Invalid ownerAddress!" {
			t.Fatalf("gRPC invalid-prefix OwnerAddress TRX = (%+v, %v), want 'Contract validate error : Invalid ownerAddress!'", ext, err)
		}
		if ext, err := grpcSrv.TriggerConstantContract(context.Background(), &contractpb.TriggerSmartContract{
			OwnerAddress:    badOwner,
			ContractAddress: contractAddr[:],
			TokenId:         1000007,
			CallTokenValue:  1,
		}); err != nil || ext.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR ||
			string(ext.GetResult().GetMessage()) != "Contract validate error : Invalid ownerAddress" {
			t.Fatalf("gRPC invalid-prefix OwnerAddress TRC10 = (%+v, %v), want 'Contract validate error : Invalid ownerAddress'", ext, err)
		}
	})
}

// pebbleLikeInterceptKV extends auditInterceptKV with Pebble-style
// GetWithPresence + IsKeyNotFound classification so blockbuffer preserves
// non-not-found hot DB I/O errors even when Has()==false.
type pebbleLikeInterceptKV struct {
	*auditInterceptKV
}

func (k *pebbleLikeInterceptKV) IsKeyNotFound(err error) bool {
	return err != nil && err.Error() == "not found"
}

func (k *pebbleLikeInterceptKV) GetWithPresence(key []byte) ([]byte, bool, error) {
	val, err := k.Get(key)
	if err == nil {
		return val, true, nil
	}
	if k.IsKeyNotFound(err) {
		return nil, false, nil
	}
	return nil, false, err
}

type mockColdStateAndCodeHistory struct {
	codeFn func(codeHash tcommon.Hash, txNum uint64) ([]byte, bool, error)
}

func (m *mockColdStateAndCodeHistory) IterateStateDomainChanges(fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	return nil
}

func (m *mockColdStateAndCodeHistory) GetCode(codeHash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
	return m.GetCodeAtOrBefore(codeHash, txNum)
}

func (m *mockColdStateAndCodeHistory) GetCodeAtOrBefore(codeHash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
	if m.codeFn != nil {
		return m.codeFn(codeHash, txNum)
	}
	return nil, false, nil
}

// mockColdGetCodeOnlyHistory implements state.StateDomainChangeColdHistory and
// state.StateCodeColdHistory (GetCode) ONLY — intentionally omitting
// state.StateCodeColdHistoryAtOrBefore to verify P2-R14-02 fallback parity.
type mockColdGetCodeOnlyHistory struct {
	codeFn func(codeHash tcommon.Hash, txNum uint64) ([]byte, bool, error)
}

func (m *mockColdGetCodeOnlyHistory) IterateStateDomainChanges(fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	return nil
}

func (m *mockColdGetCodeOnlyHistory) GetCode(codeHash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
	if m.codeFn != nil {
		return m.codeFn(codeHash, txNum)
	}
	return nil, false, nil
}

// mockColdTxRangeContextHistory implements both non-contextual and contextual
// cold tx-range lookups so P2-R14-01 and P2-R14-03 tests can verify zero
// genesis scans and strict context propagation on cold range resolution.
type mockColdTxRangeContextHistory struct {
	plainFn func(blockNum uint64) (*rawdb.StateTxRange, bool, error)
	ctxFn   func(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error)
}

func (m *mockColdTxRangeContextHistory) IterateStateDomainChanges(fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	return nil
}

func (m *mockColdTxRangeContextHistory) StateTxRangeForBlock(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	if m.plainFn != nil {
		return m.plainFn(blockNum)
	}
	return nil, false, nil
}

func (m *mockColdTxRangeContextHistory) StateTxRangeForBlockContext(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	if m.ctxFn != nil {
		return m.ctxFn(ctx, blockNum)
	}
	return nil, false, nil
}

// mockColdTxRangeAndCodeHistory combines cold tx-range (plain + contextual)
// with cold bytecode lookup so genesis P2-R14-01 tests truly exercise
// resolveStrictStateCodeSources' cold-cutoff resolution.
type mockColdTxRangeAndCodeHistory struct {
	plainRangeFn func(blockNum uint64) (*rawdb.StateTxRange, bool, error)
	ctxRangeFn   func(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error)
	codeFn       func(codeHash tcommon.Hash, txNum uint64) ([]byte, bool, error)
}

func (m *mockColdTxRangeAndCodeHistory) IterateStateDomainChanges(fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	return nil
}

func (m *mockColdTxRangeAndCodeHistory) StateTxRangeForBlock(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	if m.plainRangeFn != nil {
		return m.plainRangeFn(blockNum)
	}
	return nil, false, nil
}

func (m *mockColdTxRangeAndCodeHistory) StateTxRangeForBlockContext(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	if m.ctxRangeFn != nil {
		return m.ctxRangeFn(ctx, blockNum)
	}
	return nil, false, nil
}

func (m *mockColdTxRangeAndCodeHistory) GetCodeAtOrBefore(codeHash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
	if m.codeFn != nil {
		return m.codeFn(codeHash, txNum)
	}
	return nil, false, nil
}

// mockColdContextualOnlyTxRangeHistory intentionally implements ONLY
// state.StateDomainChangeColdHistory and state.StateDomainChangeColdTxRangeContext
// (WITHOUT state.StateDomainChangeColdTxRange) to verify P2-R15-01 consistent rejection.
type mockColdContextualOnlyTxRangeHistory struct {
	iterFn func(fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error
	ctxFn  func(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error)
}

func (m *mockColdContextualOnlyTxRangeHistory) IterateStateDomainChanges(fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	if m.iterFn != nil {
		return m.iterFn(fromTxNum, toTxNum, fn)
	}
	return nil
}

func (m *mockColdContextualOnlyTxRangeHistory) StateTxRangeForBlockContext(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	if m.ctxFn != nil {
		return m.ctxFn(ctx, blockNum)
	}
	return nil, false, nil
}

// mockColdContextualOnlyTxRangeAndExactCodeHistory implements StateDomainChangeColdHistory,
// StateDomainChangeColdTxRangeContext, and StateCodeColdHistory (exact GetCode),
// intentionally omitting StateDomainChangeColdTxRange to test P2-R16-01 numeric-head fail-closed.
type mockColdContextualOnlyTxRangeAndExactCodeHistory struct {
	ctxFn  func(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error)
	codeFn func(codeHash tcommon.Hash, txNum uint64) ([]byte, bool, error)
}

func (m *mockColdContextualOnlyTxRangeAndExactCodeHistory) IterateStateDomainChanges(fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	return nil
}

func (m *mockColdContextualOnlyTxRangeAndExactCodeHistory) StateTxRangeForBlockContext(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	if m.ctxFn != nil {
		return m.ctxFn(ctx, blockNum)
	}
	return nil, false, nil
}

func (m *mockColdContextualOnlyTxRangeAndExactCodeHistory) GetCode(codeHash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
	if m.codeFn != nil {
		return m.codeFn(codeHash, txNum)
	}
	return nil, false, nil
}

// TestTronBackend_Round10AuditFixes covers Round-9->Round-11 Dual Re-Review items:
//   - P2-R9-01: 2-CALL cold clean-miss-then-hit & empty-bytes-then-hit fail closed;
//     hot DB error in strictStateCodeKVReader fails closed even with valid cold fallback;
//     historical archiveExecutionStateInSession clears inherited live cold provider.
//   - P2-R9-02 & P2-R9-04: Account-hydration failures on SystemAccountAddress / target account
//     fail closed across ALL 11 pinned head readers and ValidateTransaction.
//   - P2-R9-03(a): Mid-call async commitErr and corrupt committed DP force scalar
//     SolidifiedBlockNum() and GasPrice() to return 0 (never falling back to stale DynProps).
//   - P2-R9-05: 22-byte raw OwnerAddress preserved verbatim on gRPC nonconstant & zero-value
//     constant triggers; HTTP visible=false "contract_address":"00" + bytecode never deploys.
//   - P2-R9-14: TraceCallContext & TraceCallMultiContext fail closed on BLOCKHASH DB errors
//     and missing nested child bytecode while preserving ordinary VM faults in trace output.
func TestTronBackend_Round10AuditFixes(t *testing.T) {
	t.Run("P2-R9-01-two-call-cold-miss-then-hit-hot-err-and-historical-cold-isolation", func(t *testing.T) {
		baseDB := ethrawdb.NewMemoryDatabase()
		intercept := &auditInterceptKV{Database: baseDB}
		owner := testProcessorAddr(1)
		witness := testProcessorAddr(2)
		outerTwiceAddr := testProcessorAddr(0xd1)
		childAddr := testProcessorAddr(0xd2)

		// Parent executes CALL(child) TWICE and returns the 2nd call's 32-byte output.
		buildDoubleCaller := func(target tcommon.Address) []byte {
			var code []byte
			for i := 0; i < 2; i++ {
				code = append(code,
					byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00,
					byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00,
					byte(vm.PUSH1), 0x00, byte(vm.PUSH20),
				)
				code = append(code, target[1:]...)
				code = append(code, byte(vm.PUSH2), 0x40, 0x00, byte(vm.CALL), byte(vm.POP))
			}
			code = append(code, byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN))
			return code
		}
		childCode := []byte{
			byte(vm.PUSH1), 0x42, byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
			byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
		}
		childCodeHash := tcommon.Keccak256(childCode)

		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Accounts:  []params.GenesisAccount{{Address: owner, Balance: 100_000_000_000}},
			Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
			DynamicProperties: map[string]int64{
				"allow_creation_of_contracts": 1,
				"allow_tvm_constantinople":    1,
				"allow_tvm_solidity059":       1,
				"allow_tvm_compatible_evm":    1,
				"energy_fee":                  420,
				"max_fee_limit":               15_000_000_000,
			},
		}
		_, gHash, err := SetupGenesisBlock(intercept, genesis)
		if err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}
		gRoot := rawdb.ReadGenesisStateRoot(intercept)
		st, err := state.New(gRoot, state.NewDatabase(intercept))
		if err != nil {
			t.Fatalf("state.New: %v", err)
		}
		for _, pair := range []struct {
			addr tcommon.Address
			code []byte
		}{
			{outerTwiceAddr, buildDoubleCaller(childAddr)},
			{childAddr, childCode},
		} {
			st.CreateAccount(pair.addr, corepb.AccountType_Contract)
			st.SetContract(pair.addr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: pair.addr[:]})
			st.SetCode(pair.addr, pair.code)
		}
		newRoot, err := commitGenesisFixture(t, intercept, st)
		if err != nil {
			t.Fatalf("commitGenesisFixture: %v", err)
		}
		rawdb.WriteGenesisStateRoot(intercept, newRoot)
		rawdb.WriteBlockStateRoot(intercept, gHash, newRoot)
		if err := baseDB.Delete(rawdb.StateCodeKey(childCodeHash)); err != nil {
			t.Fatalf("delete hot child code: %v", err)
		}

		// The first missing or invalid child must stop execution. A later
		// successful cold read must never mask that failure.
		var ie *tronapi.ContractInfraError
		for _, mode := range []string{"clean_miss", "empty_bytes"} {
			for _, op := range []string{"trigger", "estimate"} {
				var calls atomic.Int64
				cold := &mockColdCodeHistory{
					fn: func(hash tcommon.Hash, cutoff uint64) ([]byte, bool, error) {
						if hash == childCodeHash {
							if calls.Add(1) == 1 {
								if mode == "empty_bytes" {
									return []byte{}, true, nil
								}
								return nil, false, nil
							}
							return append([]byte(nil), childCode...), true, nil
						}
						return nil, false, nil
					},
				}
				bc, err := NewBlockChain(intercept, state.NewDatabase(intercept), params.MainnetChainConfig)
				if err != nil {
					t.Fatalf("NewBlockChain (%s/%s): %v", mode, op, err)
				}
				bc.stateCodeColdHistory = cold
				b := NewTronBackend(bc, nil)
				var gotErr error
				if op == "trigger" {
					_, gotErr = b.TriggerConstantContractWithOptions(owner, outerTwiceAddr, nil, tronapi.ContractCallOptions{})
				} else {
					_, gotErr = b.EstimateEnergyWithOptions(owner, outerTwiceAddr, nil, tronapi.ContractCallOptions{})
				}
				bc.Close()
				if !errors.As(gotErr, &ie) || !strings.Contains(gotErr.Error(), childCodeHash.Hex()) {
					t.Fatalf("2-CALL %s/%s err = %v, want *tronapi.ContractInfraError mentioning %s", mode, op, gotErr, childCodeHash.Hex())
				}
				if gotCalls := calls.Load(); gotCalls != 1 {
					t.Fatalf("2-CALL %s/%s cold provider calls = %d, want fail-closed on the first read", mode, op, gotCalls)
				}
			}
		}

		// (b) Hot DB read error in strictStateCodeKVReader MUST fail closed wrapping hotErr
		//     even when Has==(false,nil) AND a cold fallback actually runs and serves valid code!
		hotCodeErr := errors.New("injected hot state-code disk io error")
		childCodeKey := rawdb.StateCodeKey(childCodeHash)
		directReader := newStrictStateCodeKVReader(&mockVMKVStore{
			Database: ethrawdb.NewMemoryDatabase(),
			getFn:    func(key []byte) ([]byte, error) { return nil, hotCodeErr },
			hasFn:    func(key []byte) (bool, error) { return false, nil },
		})
		if _, err := directReader.Get(childCodeKey); !errors.Is(err, hotCodeErr) {
			t.Fatalf("strictStateCodeKVReader.Get non-not-found err = %v, want hotCodeErr", err)
		}
		coldWrap := newStrictStateCodeColdHistory(&mockColdCodeHistory{
			fn: func(hash tcommon.Hash, cutoff uint64) ([]byte, bool, error) {
				return append([]byte(nil), childCode...), true, nil
			},
		})
		if gotCold, ok, cErr := coldWrap.GetCodeAtOrBefore(childCodeHash, math.MaxUint64); cErr != nil || !ok || !bytes.Equal(gotCold, childCode) || !coldWrap.WasServed(childCodeHash) {
			t.Fatalf("coldWrap.GetCodeAtOrBefore = (%x, %v, %v, served=%v), want valid cold serve", gotCold, ok, cErr, coldWrap.WasServed(childCodeHash))
		}
		if err := directReader.Check(coldWrap); !errors.Is(err, hotCodeErr) {
			t.Fatalf("strictStateCodeKVReader.Check masked hot error after real cold serve: %v, want hotCodeErr", err)
		}

		// (b2) P2-R10-01: Top-level contract validation MUST install strictStateCodeKVReader
		//      BEFORE readContractCodeChecked so an unclassified hot I/O error with Has()==false
		//      and valid cold code NEVER gets concealed by verifyStateReadMiss -> cold fallback!
		var topColdCalls atomic.Int64
		topValidCold := &mockColdCodeHistory{
			fn: func(hash tcommon.Hash, cutoff uint64) ([]byte, bool, error) {
				if hash == childCodeHash {
					topColdCalls.Add(1)
					return append([]byte(nil), childCode...), true, nil
				}
				return nil, false, nil
			},
		}
		// Direct StateDB with unclassified KV (Has()==false, Get()==hotCodeErr) + valid cold code:
		{
			directSt, stErr := state.New(newRoot, state.NewDatabase(baseDB))
			if stErr != nil {
				t.Fatalf("state.New direct top-level: %v", stErr)
			}
			unclassifiedHot := &mockVMKVStore{
				Database: baseDB,
				getFn: func(key []byte) ([]byte, error) {
					if bytes.Equal(key, childCodeKey) {
						return nil, hotCodeErr
					}
					return baseDB.Get(key)
				},
				hasFn: func(key []byte) (bool, error) {
					if bytes.Equal(key, childCodeKey) {
						return false, nil
					}
					return baseDB.Has(key)
				},
			}
			cr, cc := attachStrictStateCodeReaders(directSt, unclassifiedHot, topValidCold, math.MaxUint64)
			_, readErr := readContractCodeChecked(directSt, childAddr, true)
			checkErr := cr.Check(cc)
			if !errors.Is(readErr, hotCodeErr) || !errors.Is(checkErr, hotCodeErr) || topColdCalls.Load() != 0 {
				t.Fatalf("top-level direct unclassified hot err+Has==false: readErr=%v checkErr=%v coldCalls=%d, want hotCodeErr & 0 cold calls", readErr, checkErr, topColdCalls.Load())
			}
		}
		// End-to-end Pebble-like DB with hot child row DELETED (Has()==false), Get()==hotCodeErr, valid cold code:
		pebbleDB := &pebbleLikeInterceptKV{auditInterceptKV: intercept}
		bcTopHot, err := NewBlockChain(pebbleDB, state.NewDatabase(pebbleDB), params.MainnetChainConfig)
		if err != nil {
			t.Fatalf("NewBlockChain top-level hotErr: %v", err)
		}
		bcTopHot.stateCodeColdHistory = topValidCold
		bTopHot := NewTronBackend(bcTopHot, nil)
		intercept.mu.Lock()
		intercept.onGet = func(key []byte, fam rawdb.PhysicalKeyFamily) error {
			if bytes.Equal(key, childCodeKey) {
				return hotCodeErr
			}
			return nil
		}
		intercept.mu.Unlock()
		topColdCalls.Store(0)
		if _, err := bTopHot.TriggerConstantContractWithOptions(owner, childAddr, nil, tronapi.ContractCallOptions{}); !errors.As(err, &ie) || !errors.Is(err, hotCodeErr) {
			t.Fatalf("P2-R10-01 top-level TriggerConstantContract (Has==false+valid cold) err = %v, want *tronapi.ContractInfraError wrapping hotCodeErr", err)
		}
		if _, err := bTopHot.EstimateEnergyWithOptions(owner, childAddr, nil, tronapi.ContractCallOptions{}); !errors.As(err, &ie) || !errors.Is(err, hotCodeErr) {
			t.Fatalf("P2-R10-01 top-level EstimateEnergy (Has==false+valid cold) err = %v, want *tronapi.ContractInfraError wrapping hotCodeErr", err)
		}
		if _, err := bTopHot.GetCode(childAddr); !errors.As(err, &ie) || !errors.Is(err, hotCodeErr) {
			t.Fatalf("P2-R10-01 top-level GetCode (Has==false+valid cold) err = %v, want *tronapi.ContractInfraError wrapping hotCodeErr", err)
		}
		if _, err := bTopHot.GetContractInfo(childAddr); !errors.As(err, &ie) || !errors.Is(err, hotCodeErr) {
			t.Fatalf("P2-R10-01 top-level GetContractInfo (Has==false+valid cold) err = %v, want *tronapi.ContractInfraError wrapping hotCodeErr", err)
		}
		if gotCold := topColdCalls.Load(); gotCold != 0 {
			t.Fatalf("P2-R10-01 top-level hot I/O error fell through to cold provider %d times, want 0", gotCold)
		}
		intercept.mu.Lock()
		intercept.onGet = nil
		intercept.mu.Unlock()
		bcTopHot.Close()

		// (c) Historical archiveExecutionStateInSession clears inherited live cold provider when
		//     session.effectiveColdHistory(b) does NOT implement StateCodeColdHistoryAtOrBefore,
		//     AND isolates historical txNum cutoff when a session cold provider IS attached!
		var liveColdCalls atomic.Int64
		countedLiveCold := &mockColdCodeHistory{
			fn: func(hash tcommon.Hash, cutoff uint64) ([]byte, bool, error) {
				liveColdCalls.Add(1)
				if hash == childCodeHash {
					return append([]byte(nil), childCode...), true, nil
				}
				return nil, false, nil
			},
		}
		histCfg := *params.MainnetChainConfig
		histCfg.HistoryEnabled = true
		bcHist, err := NewBlockChain(intercept, state.NewDatabase(intercept), &histCfg)
		if err != nil {
			t.Fatalf("NewBlockChain hist: %v", err)
		}
		defer bcHist.Close()
		bcHist.stateCodeColdHistory = countedLiveCold // live head cold provider ONLY
		// Insert block 1 with a real TransferContract tx so block 0 (EndTxNum=0, owner=100_000_000_000)
		// and block 1 (EndTxNum>=1, owner=99_999_999_500) span an actual historical tx-number boundary!
		xferPB, err := tronapi.BuildTransaction(0, bcHist.CurrentBlock().Hash().Bytes(), 0, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
			OwnerAddress: owner[:],
			ToAddress:    witness[:],
			Amount:       500,
		}, 0)
		if err != nil {
			t.Fatalf("BuildTransaction transfer: %v", err)
		}
		blk1 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         1,
					Timestamp:      3000,
					ParentHash:     bcHist.CurrentBlock().Hash().Bytes(),
					WitnessAddress: witness[:],
				},
			},
			Transactions: []*corepb.Transaction{xferPB},
		})
		if err := bcHist.InsertBlock(blk1); err != nil {
			t.Fatalf("InsertBlock(1): %v", err)
		}
		bHist := NewTronBackend(bcHist, nil)
		txRange0, ok0, err := rawdb.ReadStateTxRange(bcHist.BufferedDB(), 0)
		if err != nil {
			t.Fatalf("ReadStateTxRange(0): %v", err)
		}
		wantBlock0Cutoff := uint64(0)
		if ok0 {
			wantBlock0Cutoff = txRange0.EndTxNum
		}
		txRange1, ok1, err := rawdb.ReadStateTxRange(bcHist.BufferedDB(), 1)
		if err != nil || !ok1 || txRange1.EndTxNum <= wantBlock0Cutoff {
			t.Fatalf("ReadStateTxRange(1) = (%+v, ok=%v, err=%v), want EndTxNum > block0(%d)", txRange1, ok1, err, wantBlock0Cutoff)
		}
		headOwnerBal, err := bHist.GetBalance(owner)
		if err != nil || headOwnerBal >= 100_000_000_000 {
			t.Fatalf("head owner balance after block-1 transfer = (%d, %v), want < 100_000_000_000", headOwnerBal, err)
		}
		// Historical call at block 0 with NO session cold provider must reach childCodeHash lookup,
		// fail closed, and make ZERO calls to live bcHist.stateCodeColdHistory!
		if _, err := bHist.TriggerConstantContractAt(owner, childAddr, nil, 0, 0); !errors.As(err, &ie) || !strings.Contains(err.Error(), childCodeHash.Hex()) {
			t.Fatalf("historical TriggerConstantContractAt err = %v, want *tronapi.ContractInfraError mentioning %s", err, childCodeHash.Hex())
		}
		if gotLive := liveColdCalls.Load(); gotLive != 0 {
			t.Fatalf("historical TriggerConstantContractAt leaked %d calls to live cold provider, want 0", gotLive)
		}
		// Directly exercise archiveExecutionStateAtTxNumInSession() at block-0's real tx-number boundary
		// BEFORE warming bcHist's shared code cache: verify no-cold isolation (0 live calls) AND
		// actual historical balance reconstruction across the real block-0 -> block-1 tx boundary!
		histSessNoCold, err := bHist.archiveStateAt(0)
		if err != nil {
			t.Fatalf("archiveStateAt(0) without session cold: %v", err)
		}
		txNumStateNoCold, err := bHist.archiveExecutionStateAtTxNumInSession(histSessNoCold.headRoot, 0, histSessNoCold.reader, 0, wantBlock0Cutoff, histSessNoCold)
		if err != nil {
			histSessNoCold.Close()
			t.Fatalf("archiveExecutionStateAtTxNumInSession(no cold): %v", err)
		}
		if gotPreXferBal := txNumStateNoCold.GetBalance(owner); gotPreXferBal != 100_000_000_000 {
			histSessNoCold.Close()
			t.Fatalf("archiveExecutionStateAtTxNumInSession(txNum=%d) owner balance = %d, want pre-transfer 100_000_000_000 (head=%d)",
				wantBlock0Cutoff, gotPreXferBal, headOwnerBal)
		}
		if _, err := readContractCodeChecked(txNumStateNoCold, childAddr, false); !errors.As(err, &ie) || !strings.Contains(err.Error(), childCodeHash.Hex()) {
			histSessNoCold.Close()
			t.Fatalf("archiveExecutionStateAtTxNumInSession(no cold) readContractCodeChecked err = %v, want *tronapi.ContractInfraError mentioning %s", err, childCodeHash.Hex())
		}
		histSessNoCold.Close()
		if liveColdCalls.Load() != 0 {
			t.Fatalf("archiveExecutionStateAtTxNumInSession leaked %d calls to live cold provider, want 0", liveColdCalls.Load())
		}

		// Attach a session cold provider and verify block-0 call uses block-0's exact
		// finite txNum cutoff (not MaxUint64) while liveColdCalls stays 0!
		var (
			histColdCalls  atomic.Int64
			histColdCutoff atomic.Uint64
		)
		histColdCutoff.Store(math.MaxUint64)
		bHist.SetStateColdHistory(&mockColdStateAndCodeHistory{
			codeFn: func(hash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
				if hash == childCodeHash {
					histColdCalls.Add(1)
					histColdCutoff.Store(txNum)
					return append([]byte(nil), childCode...), true, nil
				}
				return nil, false, nil
			},
		})
		resHist, err := bHist.TriggerConstantContractAt(owner, childAddr, nil, 0, 0)
		if err != nil || len(resHist.Result) != 32 || resHist.Result[31] != 0x42 {
			t.Fatalf("historical TriggerConstantContractAt with session cold = (%+v, %v), want 0x42", resHist, err)
		}
		if liveColdCalls.Load() != 0 || histColdCalls.Load() == 0 || histColdCutoff.Load() != wantBlock0Cutoff {
			t.Fatalf("historical txNum isolation: liveCalls=%d histCalls=%d cutoff=%d, want liveCalls=0 histCalls>0 cutoff=%d",
				liveColdCalls.Load(), histColdCalls.Load(), histColdCutoff.Load(), wantBlock0Cutoff)
		}

		// Reopen a fresh cold BlockChain to exercise archiveExecutionStateAtTxNumInSession()
		// across the real block-0 tx boundary (wantBlock0Cutoff < txRange1.EndTxNum) with a cold provider!
		bcHist2, err := NewBlockChain(intercept, state.NewDatabase(intercept), &histCfg)
		if err != nil {
			t.Fatalf("NewBlockChain hist2: %v", err)
		}
		defer bcHist2.Close()
		if err := bcHist2.InsertBlock(blk1); err != nil {
			t.Fatalf("bcHist2.InsertBlock(1): %v", err)
		}
		bcHist2.stateCodeColdHistory = countedLiveCold
		bHist2 := NewTronBackend(bcHist2, nil)
		if headBal2, err := bHist2.GetBalance(owner); err != nil || headBal2 >= 100_000_000_000 {
			t.Fatalf("bcHist2 head owner balance = (%d, %v), want < 100_000_000_000", headBal2, err)
		}
		histColdCalls.Store(0)
		histColdCutoff.Store(math.MaxUint64)
		bHist2.SetStateColdHistory(&mockColdStateAndCodeHistory{
			codeFn: func(hash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
				if hash == childCodeHash {
					histColdCalls.Add(1)
					histColdCutoff.Store(txNum)
					return append([]byte(nil), childCode...), true, nil
				}
				return nil, false, nil
			},
		})
		histSessWithCold, err := bHist2.archiveStateAt(0)
		if err != nil {
			t.Fatalf("archiveStateAt(0) with session cold: %v", err)
		}
		txNumStateWithCold, err := bHist2.archiveExecutionStateAtTxNumInSession(histSessWithCold.headRoot, 0, histSessWithCold.reader, 0, wantBlock0Cutoff, histSessWithCold)
		if err != nil {
			histSessWithCold.Close()
			t.Fatalf("archiveExecutionStateAtTxNumInSession(with cold): %v", err)
		}
		gotCode, err := txNumStateWithCold.GetCodeStrict(childAddr)
		gotBalAt0 := txNumStateWithCold.GetBalance(owner)
		histSessWithCold.Close()
		if err != nil || !bytes.Equal(gotCode, childCode) || gotBalAt0 != 100_000_000_000 {
			t.Fatalf("archiveExecutionStateAtTxNumInSession(with cold) = (code=%x, bal=%d, err=%v), want (%x, 100_000_000_000, nil)", gotCode, gotBalAt0, err, childCode)
		}
		if liveColdCalls.Load() != 0 || histColdCalls.Load() != 1 || histColdCutoff.Load() != wantBlock0Cutoff {
			t.Fatalf("archiveExecutionStateAtTxNumInSession isolation: liveCalls=%d histCalls=%d cutoff=%d, want 0/1/%d",
				liveColdCalls.Load(), histColdCalls.Load(), histColdCutoff.Load(), wantBlock0Cutoff)
		}

		// Nonzero distinct-coordinate boundary check (Codex §5.1):
		// Insert block 1 with 4 transfers (total 950 SUN -> EndTxNum = 5) and block 2 with 1 transfer
		// (200 SUN -> head balance = 100_000_000_000 - 1150), then call archiveExecutionStateAtTxNumInSession
		// with blockNum=2, cycleBlockNum=1, targetTxNum=txRange1.EndTxNum (and intra-block txNum=3) where ALL coordinates differ!
		bcHist3, err := NewBlockChain(intercept, state.NewDatabase(intercept), &histCfg)
		if err != nil {
			t.Fatalf("NewBlockChain hist3: %v", err)
		}
		defer bcHist3.Close()
		var blk1MultiTxs []*corepb.Transaction
		for _, amt := range []int64{500, 300, 100, 50} {
			txPB, err := tronapi.BuildTransaction(0, bcHist3.CurrentBlock().Hash().Bytes(), 0, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
				OwnerAddress: owner[:],
				ToAddress:    witness[:],
				Amount:       amt,
			}, 0)
			if err != nil {
				t.Fatalf("BuildTransaction blk1(%d): %v", amt, err)
			}
			blk1MultiTxs = append(blk1MultiTxs, txPB)
		}
		blk1Multi := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         1,
					Timestamp:      3000,
					ParentHash:     bcHist3.CurrentBlock().Hash().Bytes(),
					WitnessAddress: witness[:],
				},
			},
			Transactions: blk1MultiTxs,
		})
		if err := bcHist3.InsertBlock(blk1Multi); err != nil {
			t.Fatalf("bcHist3.InsertBlock(1): %v", err)
		}
		txBlk2, err := tronapi.BuildTransaction(1, bcHist3.CurrentBlock().Hash().Bytes(), 0, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
			OwnerAddress: owner[:],
			ToAddress:    witness[:],
			Amount:       200,
		}, 0)
		if err != nil {
			t.Fatalf("BuildTransaction blk2: %v", err)
		}
		blk2 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         2,
					Timestamp:      6000,
					ParentHash:     bcHist3.CurrentBlock().Hash().Bytes(),
					WitnessAddress: witness[:],
				},
			},
			Transactions: []*corepb.Transaction{txBlk2},
		})
		if err := bcHist3.InsertBlock(blk2); err != nil {
			t.Fatalf("bcHist3.InsertBlock(2): %v", err)
		}
		txRange1Multi, ok1m, err := rawdb.ReadStateTxRange(bcHist3.BufferedDB(), 1)
		if err != nil || !ok1m || txRange1Multi.EndTxNum <= 2 {
			t.Fatalf("bcHist3 ReadStateTxRange(1) = (%+v, ok=%v, err=%v), want EndTxNum > 2", txRange1Multi, ok1m, err)
		}
		wantNonZeroTargetTxNum := txRange1Multi.EndTxNum // strictly > 2, so blockNum(2), cycleBlockNum(1), targetTxNum(>=3) are all distinct & nonzero!
		bcHist3.stateCodeColdHistory = countedLiveCold
		bHist3 := NewTronBackend(bcHist3, nil)
		if headBal3, err := bHist3.GetBalance(owner); err != nil || headBal3 != 100_000_000_000-1150 {
			t.Fatalf("bcHist3 head owner balance = (%d, %v), want %d", headBal3, err, int64(100_000_000_000-1150))
		}
		histColdCalls.Store(0)
		histColdCutoff.Store(math.MaxUint64)
		bHist3.SetStateColdHistory(&mockColdStateAndCodeHistory{
			codeFn: func(hash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
				if hash == childCodeHash {
					histColdCalls.Add(1)
					histColdCutoff.Store(txNum)
					return append([]byte(nil), childCode...), true, nil
				}
				return nil, false, nil
			},
		})
		sess3, err := bHist3.archiveStateAt(1)
		if err != nil {
			t.Fatalf("bcHist3 archiveStateAt(1): %v", err)
		}
		txNumState3, err := bHist3.archiveExecutionStateAtTxNumInSession(sess3.headRoot, 2, sess3.reader, 1, wantNonZeroTargetTxNum, sess3)
		if err != nil {
			sess3.Close()
			t.Fatalf("bcHist3 archiveExecutionStateAtTxNumInSession(blockNum=2, cycle=1, txNum=%d): %v", wantNonZeroTargetTxNum, err)
		}
		gotCode3, err := txNumState3.GetCodeStrict(childAddr)
		gotBalAt1 := txNumState3.GetBalance(owner)
		sess3.Close()
		if err != nil || !bytes.Equal(gotCode3, childCode) || gotBalAt1 != 100_000_000_000-950 {
			t.Fatalf("nonzero distinct-coord archiveExecutionStateAtTxNumInSession = (code=%x, bal=%d, err=%v), want (%x, %d, nil)",
				gotCode3, gotBalAt1, err, childCode, int64(100_000_000_000-950))
		}
		if liveColdCalls.Load() != 0 || histColdCalls.Load() != 1 || histColdCutoff.Load() != wantNonZeroTargetTxNum {
			t.Fatalf("nonzero distinct-coord isolation: liveCalls=%d histCalls=%d cutoff=%d, want 0/1/%d (blockNum=2, cycle=1)",
				liveColdCalls.Load(), histColdCalls.Load(), histColdCutoff.Load(), wantNonZeroTargetTxNum)
		}
		// Intra-block targetTxNum discrimination (Codex §5.1): open session at parent block 0
		// (covering block 1's intra-block domain changes) and target txRange1Multi.BeginTxNum+2 (3),
		// strictly < EndTxNum (5) and distinct from blockNum (2) and cycleBlockNum (1):
		// right after block 1's first 3 transfers (500+300+100 = 900 SUN), before the 4th (50 SUN).
		// Recomputing block 1's EndTxNum would yield balance -950 SUN and cutoff=5 instead of -900 SUN and cutoff=3!
		intraTxNum := txRange1Multi.BeginTxNum + 2
		if intraTxNum >= txRange1Multi.EndTxNum || intraTxNum == 1 || intraTxNum == 2 {
			t.Fatalf("expected distinct intra-block txNum=%d < EndTxNum=%d", intraTxNum, txRange1Multi.EndTxNum)
		}
		histColdCalls.Store(0)
		histColdCutoff.Store(math.MaxUint64)
		// Reset bcHist3.stateDB code cache so intra-block GetCodeStrict genuinely queries cold history!
		bcHist3.stateDB = state.NewDatabase(intercept)
		sess3Intra, err := bHist3.archiveStateAt(0)
		if err != nil {
			t.Fatalf("bcHist3 archiveStateAt(0) intra: %v", err)
		}
		txNumStateIntra, err := bHist3.archiveExecutionStateAtTxNumInSession(sess3Intra.headRoot, 2, sess3Intra.reader, 1, intraTxNum, sess3Intra)
		if err != nil {
			sess3Intra.Close()
			t.Fatalf("bcHist3 archiveExecutionStateAtTxNumInSession(intra txNum=%d): %v", intraTxNum, err)
		}
		gotCodeIntra, err := txNumStateIntra.GetCodeStrict(childAddr)
		gotBalIntra := txNumStateIntra.GetBalance(owner)
		sess3Intra.Close()
		if err != nil || !bytes.Equal(gotCodeIntra, childCode) || gotBalIntra != 100_000_000_000-900 {
			t.Fatalf("intra-block targetTxNum(%d) = (code=%x, bal=%d, err=%v), want (%x, %d, nil)",
				intraTxNum, gotCodeIntra, gotBalIntra, err, childCode, int64(100_000_000_000-900))
		}
		if liveColdCalls.Load() != 0 || histColdCalls.Load() != 1 || histColdCutoff.Load() != intraTxNum {
			t.Fatalf("intra-block isolation: liveCalls=%d histCalls=%d cutoff=%d, want 0/1/%d (EndTxNum=%d)",
				liveColdCalls.Load(), histColdCalls.Load(), histColdCutoff.Load(), intraTxNum, txRange1Multi.EndTxNum)
		}
	})

	t.Run("P2-R9-02-04-and-P2-R10-05-06-hydration-missing-root-and-missing-witness-schedule", func(t *testing.T) {
		baseDB := ethrawdb.NewMemoryDatabase()
		intercept := &auditInterceptKV{Database: baseDB}
		pebbleDB := &pebbleLikeInterceptKV{auditInterceptKV: intercept}
		owner := testProcessorAddr(1)
		witness := testProcessorAddr(2)
		contractAddr := testProcessorAddr(0xd3)
		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Accounts:  []params.GenesisAccount{{Address: owner, Balance: 100_000_000}},
			Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
			DynamicProperties: map[string]int64{
				"energy_fee": 420,
			},
		}
		_, gHash, err := SetupGenesisBlock(pebbleDB, genesis)
		if err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}
		gRoot := rawdb.ReadGenesisStateRoot(pebbleDB)
		st, err := state.New(gRoot, state.NewDatabase(pebbleDB))
		if err != nil {
			t.Fatalf("state.New: %v", err)
		}
		slot1 := tcommon.BytesToHash([]byte{0x01})
		val1 := tcommon.BytesToHash([]byte{0xaa})
		slot2 := tcommon.BytesToHash([]byte{0x02})
		val2 := tcommon.BytesToHash([]byte{0xbb})
		st.CreateAccount(contractAddr, corepb.AccountType_Contract)
		st.SetState(contractAddr, slot1, val1)
		st.SetState(contractAddr, slot2, val2)
		if err := st.WriteDrAccountIndexDelegate(true, owner.Bytes(), witness.Bytes(), 1000); err != nil {
			t.Fatalf("WriteDrAccountIndexDelegate: %v", err)
		}
		newRoot, err := commitGenesisFixture(t, pebbleDB, st)
		if err != nil {
			t.Fatalf("commitGenesisFixture: %v", err)
		}
		rawdb.WriteGenesisStateRoot(pebbleDB, newRoot)
		rawdb.WriteBlockStateRoot(pebbleDB, gHash, newRoot)

		bc, err := NewBlockChain(pebbleDB, state.NewDatabase(pebbleDB), params.MainnetChainConfig)
		if err != nil {
			t.Fatalf("NewBlockChain: %v", err)
		}
		defer bc.Close()
		// Advance to non-zero head height 1 (solidified=1, energy_fee=420) so scalar assertions start non-zero!
		blk1 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         1,
					Timestamp:      3000,
					ParentHash:     bc.CurrentBlock().Hash().Bytes(),
					WitnessAddress: witness[:],
				},
			},
		})
		if err := bc.InsertBlock(blk1); err != nil {
			t.Fatalf("InsertBlock(1): %v", err)
		}
		b := NewTronBackend(bc, nil)
		// Sanity: healthy readers, storage read, and non-zero scalars succeed before fault injection.
		if gotSolid, gotGas := b.SolidifiedBlockNum(), b.GasPrice(); gotSolid != 1 || gotGas != 420 {
			t.Fatalf("healthy block-1 scalars = (solid=%d, gas=%d), want (1, 420)", gotSolid, gotGas)
		}
		if gotSlot, err := b.GetStorageAt(contractAddr, slot1); err != nil || gotSlot != val1 {
			t.Fatalf("healthy GetStorageAt(slot1) = (%s, %v), want %s", gotSlot.Hex(), err, val1.Hex())
		}
		if _, err := b.ListWitnesses(); err != nil {
			t.Fatalf("healthy ListWitnesses: %v", err)
		}
		if _, err := b.GasPriceAt(3000); err != nil {
			t.Fatalf("healthy GasPriceAt: %v", err)
		}

		// Target-specific fault: inject error ONLY on KVLatest (not AccountLatest) for GetStorageAt on uncached slot2!
		storageErr := errors.New("injected targeted storage kv io failure")
		intercept.resetCounts()
		intercept.mu.Lock()
		intercept.onGet = func(key []byte, fam rawdb.PhysicalKeyFamily) error {
			if fam == rawdb.PhysicalKeyFamilyKVLatest {
				return storageErr
			}
			return nil
		}
		intercept.onNewIterator = func(prefix []byte, fam rawdb.PhysicalKeyFamily) error {
			if fam == rawdb.PhysicalKeyFamilyKVLatest {
				return storageErr
			}
			return nil
		}
		intercept.mu.Unlock()
		if gotSlot, err := b.GetStorageAt(contractAddr, slot2); !errors.Is(err, storageErr) {
			t.Fatalf("GetStorageAt targeted KVLatest fault = (%s, %v), kvReads=%d, want storageErr", gotSlot.Hex(), err, intercept.count(rawdb.PhysicalKeyFamilyKVLatest))
		}
		if _, err := b.GetDelegatedResourceAccountIndexV2(owner); !errors.Is(err, storageErr) {
			t.Fatalf("GetDelegatedResourceAccountIndexV2 targeted KVLatest fault err = %v, want storageErr", err)
		}
		// Clear fault and verify slot2 + delegation index actually exist and decode cleanly!
		intercept.mu.Lock()
		intercept.onGet = nil
		intercept.onNewIterator = nil
		intercept.mu.Unlock()
		if gotSlot, err := b.GetStorageAt(contractAddr, slot2); err != nil || gotSlot != val2 {
			t.Fatalf("healthy GetStorageAt(slot2) after fault clear = (%s, %v), want %s", gotSlot.Hex(), err, val2.Hex())
		}
		if gotIdx, err := b.GetDelegatedResourceAccountIndexV2(owner); err != nil || len(gotIdx.ToAccounts) != 1 {
			t.Fatalf("healthy GetDelegatedResourceAccountIndexV2 = (%+v, %v), want 1 receiver", gotIdx, err)
		}
		// Target-specific fault: inject error ONLY on owner AccountLatest (not SystemAccountAddress)!
		probeAccDB := ethrawdb.NewMemoryDatabase()
		_ = rawdb.WriteStateAccountLatest(probeAccDB, owner, []byte{1})
		var ownerKey []byte
		if it := probeAccDB.NewIterator(nil, nil); it.Next() {
			ownerKey = append([]byte(nil), it.Key()...)
			it.Release()
		}
		ownerErr := errors.New("injected targeted owner hydration failure")
		intercept.mu.Lock()
		intercept.onGet = func(key []byte, fam rawdb.PhysicalKeyFamily) error {
			if len(ownerKey) > 0 && bytes.Equal(key, ownerKey) {
				return ownerErr
			}
			return nil
		}
		intercept.mu.Unlock()
		if _, err := b.CanDelegateResource(owner, 0, corepb.ResourceCode_BANDWIDTH); !errors.Is(err, ownerErr) {
			t.Fatalf("CanDelegateResource targeted owner fault err = %v, want ownerErr", err)
		}

		// Broad AccountLatest hydration failure sweep across all 13 pinned head readers + non-zero scalars.
		hydrateErr := errors.New("injected account hydration disk io failure")
		intercept.mu.Lock()
		intercept.onGet = func(key []byte, fam rawdb.PhysicalKeyFamily) error {
			if fam == rawdb.PhysicalKeyFamilyAccountLatest {
				return hydrateErr
			}
			return nil
		}
		intercept.mu.Unlock()

		checkErr := func(name string, err error) {
			t.Helper()
			if err == nil || !errors.Is(err, hydrateErr) {
				t.Fatalf("%s with AccountLatest hydration failure err = %v, want wrapping hydrateErr", name, err)
			}
		}
		_, err = b.ListWitnesses()
		checkErr("ListWitnesses", err)
		_, err = b.GetPaginatedNowWitnessList(0, 10)
		checkErr("GetPaginatedNowWitnessList", err)
		_, err = b.GetDelegatedResourceAccountIndexV2(owner)
		checkErr("GetDelegatedResourceAccountIndexV2", err)
		_, err = b.CanDelegateResource(owner, 0, corepb.ResourceCode_BANDWIDTH)
		checkErr("CanDelegateResource", err)
		_, err = b.GetMarketOrderByID([]byte{0x01})
		checkErr("GetMarketOrderByID", err)
		_, err = b.GetMarketOrdersByAccount(owner)
		checkErr("GetMarketOrdersByAccount", err)
		_, err = b.GetMarketPriceByPair([]byte("_"), []byte("1000001"))
		checkErr("GetMarketPriceByPair", err)
		_, err = b.GetMarketOrderListByPair([]byte("_"), []byte("1000001"))
		checkErr("GetMarketOrderListByPair", err)
		_, err = b.GetMarketPairList()
		checkErr("GetMarketPairList", err)
		_, err = b.GetProposalByID(1)
		checkErr("GetProposalByID", err)
		_, err = b.GasPriceAt(3000)
		checkErr("GasPriceAt", err)
		_, err = b.GetStorageAt(contractAddr, slot1)
		checkErr("GetStorageAt", err)
		txPB, _ := tronapi.BuildTransaction(1, blk1.Hash().Bytes(), 3000, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
			OwnerAddress: owner[:],
			ToAddress:    witness[:],
			Amount:       100,
		}, 0)
		err = b.ValidateTransaction(types.NewTransactionFromPB(txPB))
		checkErr("ValidateTransaction", err)

		// Non-zero scalars (solid=1, gas=420) MUST drop to (0, 0) on AccountLatest hydration error.
		b.headDPCache.Store(nil)
		if got := b.SolidifiedBlockNum(); got != 0 {
			t.Fatalf("SolidifiedBlockNum() with AccountLatest hydration error = %d, want 0 (was 1)", got)
		}
		if got := b.GasPrice(); got != 0 {
			t.Fatalf("GasPrice() with AccountLatest hydration error = %d, want 0 (was 420)", got)
		}
		intercept.mu.Lock()
		intercept.onGet = nil
		intercept.mu.Unlock()

		// P2-R10-05: Missing committed state-root row on an initialized chain at block 1 MUST fail
		// closed (returning 0, never falling back to cached DynProps), and nil-head uninitialized
		// chain MUST NOT panic in HeadStateRoot()!
		probeRootDB := ethrawdb.NewMemoryDatabase()
		rawdb.WriteBlockStateRoot(probeRootDB, blk1.Hash(), newRoot)
		var blk1RootKey []byte
		if it := probeRootDB.NewIterator(nil, nil); it.Next() {
			blk1RootKey = append([]byte(nil), it.Key()...)
			it.Release()
		}
		if len(blk1RootKey) == 0 {
			t.Fatal("failed to derive block-1 state root key")
		}
		if err := baseDB.Delete(blk1RootKey); err != nil {
			t.Fatalf("delete block-1 state root: %v", err)
		}
		b.headDPCache.Store(nil)
		if got := b.SolidifiedBlockNum(); got != 0 {
			t.Fatalf("P2-R10-05 SolidifiedBlockNum() with missing block-1 state root = %d, want 0", got)
		}
		if got := b.GasPrice(); got != 0 {
			t.Fatalf("P2-R10-05 GasPrice() with missing block-1 state root = %d, want 0", got)
		}
		minimalNilHead := &TronBackend{chain: &BlockChain{}}
		if gotS, gotG := minimalNilHead.SolidifiedBlockNum(), minimalNilHead.GasPrice(); gotS != 0 || gotG != 0 {
			t.Fatalf("P2-R10-05 uninitialized nil-head scalars = (%d, %d), want (0, 0)", gotS, gotG)
		}

		// P2-R10-06: Cleanly missing rooted active-witness schedule row (while witness index is populated)
		// MUST fail closed on ListWitnesses, GetPaginatedNowWitnessList, and ValidateTransaction,
		// whereas an explicitly written empty schedule row succeeds with IsJobs=false!
		missSchedDB := ethrawdb.NewMemoryDatabase()
		_, gHashMS, err := SetupGenesisBlock(missSchedDB, genesis)
		if err != nil {
			t.Fatalf("SetupGenesisBlock missSched: %v", err)
		}
		gRootMS := rawdb.ReadGenesisStateRoot(missSchedDB)
		// (i) Explicit empty schedule succeeds with IsJobs=false:
		stEmpty, err := state.New(gRootMS, state.NewDatabase(missSchedDB))
		if err != nil {
			t.Fatalf("state.New empty sched: %v", err)
		}
		if err := stEmpty.WriteActiveWitnesses(nil); err != nil {
			t.Fatalf("WriteActiveWitnesses(nil): %v", err)
		}
		emptySchedRoot, err := commitGenesisFixture(t, missSchedDB, stEmpty)
		if err != nil {
			t.Fatalf("commit empty sched: %v", err)
		}
		rawdb.WriteGenesisStateRoot(missSchedDB, emptySchedRoot)
		rawdb.WriteBlockStateRoot(missSchedDB, gHashMS, emptySchedRoot)
		bcEmpty, err := NewBlockChain(missSchedDB, state.NewDatabase(missSchedDB), params.MainnetChainConfig)
		if err != nil {
			t.Fatalf("NewBlockChain empty sched: %v", err)
		}
		bEmpty := NewTronBackend(bcEmpty, nil)
		wList, err := bEmpty.ListWitnesses()
		if err != nil || len(wList) != 1 || wList[0].IsJobs {
			bcEmpty.Close()
			t.Fatalf("explicit empty schedule ListWitnesses = (%+v, %v), want 1 witness with IsJobs=false", wList, err)
		}
		txMS, _ := tronapi.BuildTransaction(0, gHashMS.Bytes(), 0, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
			OwnerAddress: owner[:],
			ToAddress:    witness[:],
			Amount:       100,
		}, 0)
		if err := bEmpty.ValidateTransaction(types.NewTransactionFromPB(txMS)); err != nil {
			bcEmpty.Close()
			t.Fatalf("explicit empty schedule ValidateTransaction = %v, want nil", err)
		}
		bcEmpty.Close()

		// (ii) Cleanly deleted/absent schedule row with populated witness index MUST fail closed!
		stMissing, err := state.New(emptySchedRoot, state.NewDatabase(missSchedDB))
		if err != nil {
			t.Fatalf("state.New missing sched: %v", err)
		}
		if err := stMissing.SystemKVDelete(kvdomains.SystemWitnessSchedule, []byte("ActiveWitnesses")); err != nil {
			t.Fatalf("SystemKVDelete ActiveWitnesses: %v", err)
		}
		missingSchedRoot, err := commitGenesisFixture(t, missSchedDB, stMissing)
		if err != nil {
			t.Fatalf("commit missing sched: %v", err)
		}
		rawdb.WriteGenesisStateRoot(missSchedDB, missingSchedRoot)
		rawdb.WriteBlockStateRoot(missSchedDB, gHashMS, missingSchedRoot)
		bcMiss, err := NewBlockChain(missSchedDB, state.NewDatabase(missSchedDB), params.MainnetChainConfig)
		if err != nil {
			t.Fatalf("NewBlockChain missing sched: %v", err)
		}
		defer bcMiss.Close()
		bMiss := NewTronBackend(bcMiss, nil)
		if _, err := bMiss.ListWitnesses(); err == nil || !strings.Contains(err.Error(), "active witness schedule missing") {
			t.Fatalf("P2-R10-06 clean missing schedule ListWitnesses err = %v, want 'active witness schedule missing'", err)
		}
		if _, err := bMiss.GetPaginatedNowWitnessList(0, 10); err == nil || !strings.Contains(err.Error(), "active witness schedule missing") {
			t.Fatalf("P2-R10-06 clean missing schedule GetPaginatedNowWitnessList err = %v, want 'active witness schedule missing'", err)
		}
		var ieMS *tronapi.ContractInfraError
		if err := bMiss.ValidateTransaction(types.NewTransactionFromPB(txMS)); !errors.As(err, &ieMS) || !strings.Contains(err.Error(), "active witness schedule missing") {
			t.Fatalf("P2-R10-06 clean missing schedule ValidateTransaction err = %v, want *tronapi.ContractInfraError('active witness schedule missing')", err)
		}
	})

	t.Run("P2-R9-03a-scalar-commitErr-mid-call-interleaving-deterministic", func(t *testing.T) {
		for _, readerName := range []string{"SolidifiedBlockNum", "GasPrice"} {
			t.Run(readerName, func(t *testing.T) {
				baseDB := ethrawdb.NewMemoryDatabase()
				intercept := &auditInterceptKV{Database: baseDB}
				owner := testProcessorAddr(1)
				witness := testProcessorAddr(2)
				genesis := &params.Genesis{
					Config:    params.MainnetChainConfig,
					Timestamp: 0,
					Accounts:  []params.GenesisAccount{{Address: owner, Balance: 100_000_000}},
					Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
					DynamicProperties: map[string]int64{
						"energy_fee": 420,
					},
				}
				_, _, err := SetupGenesisBlock(intercept, genesis)
				if err != nil {
					t.Fatalf("SetupGenesisBlock: %v", err)
				}
				bc, err := NewBlockChain(intercept, state.NewDatabase(intercept), params.MainnetChainConfig)
				if err != nil {
					t.Fatalf("NewBlockChain: %v", err)
				}
				defer bc.Close()
				bc.SetAsyncCommit(true)
				blk1 := types.NewBlockFromPB(&corepb.Block{
					BlockHeader: &corepb.BlockHeader{
						RawData: &corepb.BlockHeaderRaw{
							Number:         1,
							Timestamp:      3000,
							ParentHash:     bc.CurrentBlock().Hash().Bytes(),
							WitnessAddress: witness[:],
						},
					},
				})
				if err := bc.InsertBlock(blk1); err != nil {
					t.Fatalf("InsertBlock(1): %v", err)
				}
				bc.WaitForCommitSettled()
				b := NewTronBackend(bc, nil)
				if b.SolidifiedBlockNum() != 1 || b.GasPrice() != 420 {
					t.Fatalf("healthy scalars = (solid=%d, gas=%d), want (1, 420)", b.SolidifiedBlockNum(), b.GasPrice())
				}

				blk2 := types.NewBlockFromPB(&corepb.Block{
					BlockHeader: &corepb.BlockHeader{
						RawData: &corepb.BlockHeaderRaw{
							Number:         2,
							Timestamp:      6000,
							ParentHash:     blk1.Hash().Bytes(),
							WitnessAddress: witness[:],
						},
					},
				})
				probeBlk1RootDB := ethrawdb.NewMemoryDatabase()
				rawdb.WriteBlockStateRoot(probeBlk1RootDB, blk1.Hash(), tcommon.Hash{1})
				var blk1RootKey []byte
				if it := probeBlk1RootDB.NewIterator(nil, nil); it.Next() {
					blk1RootKey = append([]byte(nil), it.Key()...)
					it.Release()
				}
				if len(blk1RootKey) == 0 {
					t.Fatal("failed to derive block-1 state root key")
				}
				promoEntered := make(chan struct{})
				promoRelease := make(chan error, 1)
				bc.commitTailTestHook = func(stage string, job *commitJob) error {
					if stage == "promotion" && job.block.Number() == 2 {
						close(promoEntered)
						return <-promoRelease
					}
					return nil
				}
				defer func() { bc.commitTailTestHook = nil }()

				sess := bc.BeginInsertSession()
				if err := sess.Insert([]*types.Block{blk2}); err != nil {
					promoRelease <- nil
					_ = sess.Finish()
					t.Fatalf("Insert(blk2): %v", err)
				}
				select {
				case <-promoEntered:
				case <-time.After(3 * time.Second):
					promoRelease <- nil
					_ = sess.Finish()
					t.Fatal("timed out waiting for block-2 promotion hook")
				}

				// Deterministic rendezvous: while blk2 promotion is parked, CurrentBlock() is still blk1.
				// Pause the scalar reader INSIDE headDynamicPropertiesEntryStrict (after passing its entry
				// commitErr.Load()==nil check, at its stateRootForKnownBlockStrict(blk1) read), then fail
				// blk2 promotion to publish commitErr while the reader is genuinely mid-call!
				readerInFlight := make(chan struct{})
				readerProceed := make(chan struct{})
				var once sync.Once
				intercept.mu.Lock()
				intercept.onGet = func(key []byte, fam rawdb.PhysicalKeyFamily) error {
					if bytes.Equal(key, blk1RootKey) {
						once.Do(func() {
							close(readerInFlight)
							<-readerProceed
						})
					}
					return nil
				}
				intercept.mu.Unlock()

				b.headDPCache.Store(nil)
				gotCh := make(chan int64, 1)
				go func() {
					if readerName == "SolidifiedBlockNum" {
						gotCh <- int64(b.SolidifiedBlockNum())
					} else {
						gotCh <- b.GasPrice()
					}
				}()
				select {
				case <-readerInFlight:
				case <-time.After(3 * time.Second):
					close(readerProceed)
					promoRelease <- nil
					_ = sess.Finish()
					t.Fatalf("%s did not reach stateRootForKnownBlockStrict(blk1) gate", readerName)
				}

				// Fail block-2 promotion while reader is genuinely paused mid-call.
				promoRelease <- errors.New("injected mid-call scalar promotion failure")
				bc.WaitForCommitSettled()
				defer func() { _ = sess.Finish() }()

				intercept.mu.Lock()
				intercept.onGet = nil
				intercept.mu.Unlock()
				close(readerProceed)

				if got := <-gotCh; got != 0 {
					t.Fatalf("%s after deterministic mid-call commitErr = %d, want 0", readerName, got)
				}
			})
		}
	})

	t.Run("P2-R9-05-and-P2-R10-02-03-raw-owner-deploy-derivation-dataword-limit-and-empty-owner", func(t *testing.T) {
		contractAddr := testProcessorAddr(0xd4)
		constABI := &contractpb.SmartContract_ABI{
			Entrys: []*contractpb.SmartContract_ABI_Entry{
				{Name: "readVal", Type: contractpb.SmartContract_ABI_Entry_Function, StateMutability: contractpb.SmartContract_ABI_Entry_View},
				{Name: "writeVal", Type: contractpb.SmartContract_ABI_Entry_Function, StateMutability: contractpb.SmartContract_ABI_Entry_Nonpayable},
			},
		}
		constSel := tcrypto.Keccak256([]byte("readVal()"))[:4]
		nonConstSel := tcrypto.Keccak256([]byte("writeVal()"))[:4]

		b, owner := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
			"allow_creation_of_contracts": 1,
		}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
			sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
			sdb.SetContract(contractAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: contractAddr[:]})
			_ = sdb.WriteContractABI(contractAddr, constABI)
			sdb.SetCode(contractAddr, []byte{byte(vm.STOP)})
		})

		// 1. gRPC nonconstant TriggerContract AND zero-value constant TriggerConstantContract
		//    preserve exact 22-byte OwnerAddress in returned unsigned transaction protobuf!
		raw22Owner := append([]byte{0x99}, owner[:]...)
		grpcSrv := grpcapi.NewServer(b, "")
		for _, tc := range []struct {
			name string
			call func() (*apipb.TransactionExtention, error)
		}{
			{"nonconstant_TriggerContract", func() (*apipb.TransactionExtention, error) {
				return grpcSrv.TriggerContract(context.Background(), &contractpb.TriggerSmartContract{
					OwnerAddress:    raw22Owner,
					ContractAddress: contractAddr[:],
					Data:            nonConstSel,
				})
			}},
			{"zero_value_TriggerConstantContract", func() (*apipb.TransactionExtention, error) {
				return grpcSrv.TriggerConstantContract(context.Background(), &contractpb.TriggerSmartContract{
					OwnerAddress:    raw22Owner,
					ContractAddress: contractAddr[:],
					Data:            constSel,
				})
			}},
		} {
			ext, err := tc.call()
			if err != nil || !ext.GetResult().GetResult() || ext.GetTransaction() == nil {
				t.Fatalf("%s = (%+v, %v), want success with tx", tc.name, ext, err)
			}
			var tsc contractpb.TriggerSmartContract
			if err := anypb.UnmarshalTo(ext.GetTransaction().GetRawData().GetContract()[0].GetParameter(), &tsc, proto.UnmarshalOptions{}); err != nil {
				t.Fatalf("%s unmarshal TriggerSmartContract: %v", tc.name, err)
			}
			if !bytes.Equal(tsc.GetOwnerAddress(), raw22Owner) {
				t.Fatalf("%s serialized OwnerAddress = %x (len %d), want exact %x (len 22)", tc.name, tsc.GetOwnerAddress(), len(tsc.GetOwnerAddress()), raw22Owner)
			}
		}

		// 2. P2-R10-02: Constant creation with 22-byte raw owner derives ADDRESS = sha3omit12(txHash || raw22Owner)
		//    matching HTTP contract_address & Java WalletUtil.generateContractAddress, and CALLER/ORIGIN = owner[1:]!
		mux := http.NewServeMux()
		tronapi.NewAPI(b).RegisterRoutes(mux)

		// Initcode: ADDRESS; PUSH1 0; MSTORE; PUSH1 32; PUSH1 0; RETURN (3060005260206000f3).
		addrReturnInitHex := "3060005260206000f3"
		addrReturnInit, _ := hex.DecodeString(addrReturnInitHex)
		b.nowMillis = func() int64 { return 1700000123456 }
		recDepHTTP := httptest.NewRecorder()
		mux.ServeHTTP(recDepHTTP, httptest.NewRequest(http.MethodPost, "/wallet/triggerconstantcontract", strings.NewReader(fmt.Sprintf(
			`{"owner_address":"%x","data":"%s","visible":false}`, raw22Owner, addrReturnInitHex,
		))))
		var depHTTP map[string]any
		if err := json.Unmarshal(recDepHTTP.Body.Bytes(), &depHTTP); err != nil {
			t.Fatalf("HTTP 22B-owner deploy invalid JSON: %v", err)
		}
		if ro, _ := depHTTP["result"].(map[string]any); recDepHTTP.Code != 200 || ro["result"] != true {
			t.Fatalf("HTTP 22B-owner deploy = (%d, %+v), want success", recDepHTTP.Code, depHTTP)
		}
		// Independent oracle for Java WalletUtil.generateContractAddress + Hash.sha3omit12
		// without calling production generateSimulatedContractAddress.
		independentDeployAddr := func(t *testing.T, rawDataHex string, wantOwner []byte, reportedTxID string) tcommon.Address {
			t.Helper()
			rawBytes, err := hex.DecodeString(rawDataHex)
			if err != nil || len(rawBytes) == 0 {
				t.Fatalf("decode raw_data_hex %q: err=%v len=%d", rawDataHex, err, len(rawBytes))
			}
			var rawPB corepb.TransactionRaw
			if err := proto.Unmarshal(rawBytes, &rawPB); err != nil {
				t.Fatalf("unmarshal TransactionRaw: %v", err)
			}
			if len(rawPB.GetContract()) != 1 || rawPB.GetContract()[0].GetType() != corepb.Transaction_Contract_CreateSmartContract {
				t.Fatalf("unexpected contract list in CreateSmartContract raw_data: %+v", rawPB.GetContract())
			}
			var csc contractpb.CreateSmartContract
			if err := anypb.UnmarshalTo(rawPB.GetContract()[0].GetParameter(), &csc, proto.UnmarshalOptions{}); err != nil {
				t.Fatalf("unmarshal CreateSmartContract from raw_data_hex: %v", err)
			}
			if !bytes.Equal(csc.GetOwnerAddress(), wantOwner) || !bytes.Equal(csc.GetNewContract().GetOriginAddress(), wantOwner) {
				t.Fatalf("raw_data_hex CreateSmartContract owner=%x origin=%x, want both %x",
					csc.GetOwnerAddress(), csc.GetNewContract().GetOriginAddress(), wantOwner)
			}
			sum := sha256.Sum256(rawBytes)
			if reportedTxID != hex.EncodeToString(sum[:]) {
				t.Fatalf("reported txID = %s, independent sha256(raw_data) = %x", reportedTxID, sum)
			}
			preimage := append(append([]byte(nil), sum[:]...), wantOwner...)
			h := tcrypto.Keccak256(preimage)
			var out tcommon.Address
			out[0] = tcommon.AddressPrefixMainnet
			copy(out[1:], h[12:])
			return out
		}

		depTxMap := depHTTP["transaction"].(map[string]any)
		depContractHex := depTxMap["contract_address"].(string)
		wantDeployAddr := independentDeployAddr(t, depTxMap["raw_data_hex"].(string), raw22Owner, depTxMap["txID"].(string))
		if depContractHex != wantDeployAddr.Hex() {
			t.Fatalf("HTTP 22B-owner contract_address = %s, want independent %s", depContractHex, wantDeployAddr.Hex())
		}
		constResHex := depHTTP["constant_result"].([]any)[0].(string)
		constResBytes, _ := hex.DecodeString(constResHex)
		if len(constResBytes) != 32 || !bytes.Equal(constResBytes[12:32], wantDeployAddr[1:21]) {
			t.Fatalf("HTTP 22B-owner initcode ADDRESS = %x, want low 20B %x (tx contract_address=%s)", constResBytes, wantDeployAddr[1:21], depContractHex)
		}
		// Empty-owner deployment via HTTP visible=false "owner_address":"0x" AND gRPC nil OwnerAddress:
		// must serialize empty OwnerAddress & OriginAddress and match independent sha3omit12(sha256(raw_data) || "").
		recEmptyDep := httptest.NewRecorder()
		mux.ServeHTTP(recEmptyDep, httptest.NewRequest(http.MethodPost, "/wallet/triggerconstantcontract", strings.NewReader(fmt.Sprintf(
			`{"owner_address":"0x","data":"%s","visible":false}`, addrReturnInitHex,
		))))
		var emptyDepHTTP map[string]any
		if err := json.Unmarshal(recEmptyDep.Body.Bytes(), &emptyDepHTTP); err != nil {
			t.Fatalf("HTTP empty-owner deploy invalid JSON: %v", err)
		}
		if ro, _ := emptyDepHTTP["result"].(map[string]any); recEmptyDep.Code != 200 || ro["result"] != true {
			t.Fatalf("HTTP empty-owner deploy = (%d, %+v), want success", recEmptyDep.Code, emptyDepHTTP)
		}
		emptyDepTxMap := emptyDepHTTP["transaction"].(map[string]any)
		wantEmptyDeployAddr := independentDeployAddr(t, emptyDepTxMap["raw_data_hex"].(string), nil, emptyDepTxMap["txID"].(string))
		if emptyDepTxMap["contract_address"] != wantEmptyDeployAddr.Hex() {
			t.Fatalf("HTTP empty-owner contract_address = %v, want independent %s", emptyDepTxMap["contract_address"], wantEmptyDeployAddr.Hex())
		}
		emptyConstRes, _ := hex.DecodeString(emptyDepHTTP["constant_result"].([]any)[0].(string))
		if len(emptyConstRes) != 32 || !bytes.Equal(emptyConstRes[12:32], wantEmptyDeployAddr[1:21]) {
			t.Fatalf("HTTP empty-owner initcode ADDRESS = %x, want low 20B %x", emptyConstRes, wantEmptyDeployAddr[1:21])
		}
		gEmptyDepReq := &contractpb.TriggerSmartContract{
			OwnerAddress: nil,
			Data:         addrReturnInit,
		}
		beforeEmptyDepMs := time.Now().UnixMilli()
		gEmptyDep, err := grpcSrv.TriggerConstantContract(context.Background(), gEmptyDepReq)
		afterEmptyDepMs := time.Now().UnixMilli()
		if err != nil || !gEmptyDep.GetResult().GetResult() || len(gEmptyDep.GetConstantResult()) != 1 {
			t.Fatalf("gRPC empty-owner deploy = (%+v, %v), want success", gEmptyDep, err)
		}
		gEmptyRawBytes, err := proto.Marshal(gEmptyDep.GetTransaction().GetRawData())
		if err != nil {
			t.Fatalf("marshal gRPC empty-owner raw_data: %v", err)
		}
		gEmptyCreateSum := sha256.Sum256(gEmptyRawBytes)
		// Independently verify ext.Txid equals the EXACT SHA-256 of the original TriggerSmartContract
		// capsule built against head within [beforeEmptyDepMs, afterEmptyDepMs] (RpcApiService.java:1525),
		// and distinct from the simulated CreateSmartContract tx hash!
		curHead := b.CurrentBlock()
		origParamAny, err := anypb.New(gEmptyDepReq)
		if err != nil {
			t.Fatalf("anypb.New(gEmptyDepReq): %v", err)
		}
		origRefNum := make([]byte, 8)
		binary.BigEndian.PutUint64(origRefNum, curHead.Number())
		origRefHash := curHead.Hash().Bytes()[8:16]
		matchedOrigTxID := false
		for ts := beforeEmptyDepMs; ts <= afterEmptyDepMs; ts++ {
			candRaw, mErr := proto.Marshal(&corepb.TransactionRaw{
				RefBlockBytes: origRefNum[6:8],
				RefBlockHash:  origRefHash,
				Expiration:    curHead.Timestamp() + 60*1000,
				Timestamp:     ts,
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TriggerSmartContract,
					Parameter: origParamAny,
				}},
			})
			if mErr != nil {
				t.Fatalf("marshal candidate TriggerSmartContract raw: %v", mErr)
			}
			candSum := sha256.Sum256(candRaw)
			if bytes.Equal(gEmptyDep.GetTxid(), candSum[:]) {
				matchedOrigTxID = true
				break
			}
		}
		if !matchedOrigTxID || bytes.Equal(gEmptyDep.GetTxid(), gEmptyCreateSum[:]) {
			t.Fatalf("gRPC empty-owner deploy ext.Txid = %x (createTx=%x), did not match exact independent TriggerSmartContract capsule hash in [%d,%d]",
				gEmptyDep.GetTxid(), gEmptyCreateSum, beforeEmptyDepMs, afterEmptyDepMs)
		}
		wantGEmptyDeployAddr := independentDeployAddr(t, hex.EncodeToString(gEmptyRawBytes), nil, hex.EncodeToString(gEmptyCreateSum[:]))
		if !bytes.Equal(gEmptyDep.GetConstantResult()[0][12:32], wantGEmptyDeployAddr[1:21]) {
			t.Fatalf("gRPC empty-owner initcode ADDRESS = %x, want low 20B %x", gEmptyDep.GetConstantResult()[0], wantGEmptyDeployAddr[1:21])
		}

		// P2-R12-09: Decoded empty initcode ("data":"0x" over HTTP; ContractAddress==nil, Data==nil over gRPC)
		// MUST succeed executing STOP on constant deployment and EstimateEnergy with exact empty output & 0 energy!
		rec0xConst := httptest.NewRecorder()
		mux.ServeHTTP(rec0xConst, httptest.NewRequest(http.MethodPost, "/wallet/triggerconstantcontract", strings.NewReader(fmt.Sprintf(
			`{"owner_address":"%s","data":"0x","visible":false}`, owner.Hex(),
		))))
		var out0xConst map[string]any
		if err := json.Unmarshal(rec0xConst.Body.Bytes(), &out0xConst); err != nil {
			t.Fatalf("P2-R12-09 HTTP /wallet/triggerconstantcontract data=0x invalid JSON: %v", err)
		}
		if ro, _ := out0xConst["result"].(map[string]any); rec0xConst.Code != 200 || ro["result"] != true {
			t.Fatalf("P2-R12-09 HTTP triggerconstantcontract data=0x = (%d, %+v), want success (STOP)", rec0xConst.Code, out0xConst)
		}
		if cr, ok := out0xConst["constant_result"].([]any); !ok || len(cr) != 1 || cr[0] != "" {
			t.Fatalf("P2-R12-09 HTTP triggerconstantcontract data=0x constant_result = %+v, want [\"\"] (empty STOP output)", out0xConst["constant_result"])
		}
		if _, hasEU := out0xConst["energy_used"]; hasEU {
			t.Fatalf("P2-R12-09 HTTP triggerconstantcontract data=0x energy_used = %v, want omitted (0 STOP energy)", out0xConst["energy_used"])
		}
		rec0xEst := httptest.NewRecorder()
		mux.ServeHTTP(rec0xEst, httptest.NewRequest(http.MethodPost, "/wallet/estimateenergy", strings.NewReader(fmt.Sprintf(
			`{"owner_address":"%s","data":"0x","visible":false}`, owner.Hex(),
		))))
		var out0xEst map[string]any
		if err := json.Unmarshal(rec0xEst.Body.Bytes(), &out0xEst); err != nil {
			t.Fatalf("P2-R12-09 HTTP /wallet/estimateenergy data=0x invalid JSON: %v", err)
		}
		if ro, _ := out0xEst["result"].(map[string]any); rec0xEst.Code != 200 || ro["result"] != true {
			t.Fatalf("P2-R12-09 HTTP estimateenergy data=0x = (%d, %+v), want success (STOP)", rec0xEst.Code, out0xEst)
		}
		if _, hasER := out0xEst["energy_required"]; hasER {
			t.Fatalf("P2-R12-09 HTTP estimateenergy data=0x energy_required = %v, want omitted (0 STOP energy)", out0xEst["energy_required"])
		}
		if gEmptyInitConst, err := grpcSrv.TriggerConstantContract(context.Background(), &contractpb.TriggerSmartContract{
			OwnerAddress: owner[:],
		}); err != nil || !gEmptyInitConst.GetResult().GetResult() ||
			len(gEmptyInitConst.GetConstantResult()) != 1 || len(gEmptyInitConst.GetConstantResult()[0]) != 0 ||
			gEmptyInitConst.GetEnergyUsed() != 0 {
			t.Fatalf("P2-R12-09 gRPC empty-initcode TriggerConstantContract = (%+v, %v), want success with empty STOP output & 0 energy", gEmptyInitConst, err)
		}
		if gEmptyInitEst, err := grpcSrv.EstimateEnergy(context.Background(), &contractpb.TriggerSmartContract{
			OwnerAddress: owner[:],
		}); err != nil || !gEmptyInitEst.GetResult().GetResult() || gEmptyInitEst.GetEnergyRequired() != 0 {
			t.Fatalf("P2-R12-09 gRPC empty-initcode EstimateEnergy = (%+v, %v), want success with 0 STOP energy", gEmptyInitEst, err)
		}
		// Verify gRPC creation with 22B owner also matches ADDRESS & NewContract.OriginAddress == raw22Owner!
		gDepExt, err := grpcSrv.TriggerConstantContract(context.Background(), &contractpb.TriggerSmartContract{
			OwnerAddress: raw22Owner,
			Data:         addrReturnInit,
		})
		if err != nil || !gDepExt.GetResult().GetResult() || len(gDepExt.GetConstantResult()) != 1 {
			t.Fatalf("gRPC 22B-owner deploy = (%+v, %v), want success", gDepExt, err)
		}
		var csc contractpb.CreateSmartContract
		if err := anypb.UnmarshalTo(gDepExt.GetTransaction().GetRawData().GetContract()[0].GetParameter(), &csc, proto.UnmarshalOptions{}); err != nil {
			t.Fatalf("unmarshal CreateSmartContract: %v", err)
		}
		if !bytes.Equal(csc.GetOwnerAddress(), raw22Owner) || !bytes.Equal(csc.GetNewContract().GetOriginAddress(), raw22Owner) {
			t.Fatalf("gRPC 22B-owner CreateSmartContract owner=%x origin=%x, want both %x", csc.GetOwnerAddress(), csc.GetNewContract().GetOriginAddress(), raw22Owner)
		}
		gDeployTxHash := types.NewTransactionFromPB(gDepExt.GetTransaction()).Hash()
		wantGDeployAddr := generateSimulatedContractAddress(gDeployTxHash, raw22Owner)
		if !bytes.Equal(gDepExt.GetConstantResult()[0][12:32], wantGDeployAddr[1:21]) {
			t.Fatalf("gRPC 22B-owner initcode ADDRESS = %x, want low 20B %x", gDepExt.GetConstantResult()[0], wantGDeployAddr[1:21])
		}
		// Verify CALLER (0x33) & ORIGIN (0x32) inside initcode return low 20 bytes of raw22Owner (owner[1:]).
		for _, opHex := range []string{"3360005260206000f3", "3260005260206000f3"} {
			opCode, _ := hex.DecodeString(opHex)
			extOp, err := grpcSrv.TriggerConstantContract(context.Background(), &contractpb.TriggerSmartContract{
				OwnerAddress: raw22Owner,
				Data:         opCode,
			})
			if err != nil || !extOp.GetResult().GetResult() || len(extOp.GetConstantResult()[0]) != 32 || !bytes.Equal(extOp.GetConstantResult()[0][12:32], owner[1:21]) {
				t.Fatalf("22B-owner initcode %s = (%+v, %v), want low 20B %x", opHex, extOp, err, owner[1:21])
			}
		}
		// Verify collision check on 22B-owner creation uses sha3omit12(txHash || raw22Owner) (NOT normalized 21B)!
		bCollide, ownerCollide := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
			"allow_creation_of_contracts": 1,
		}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
			sdb.CreateAccount(wantDeployAddr, corepb.AccountType_Normal)
			sdb.AddBalance(wantDeployAddr, 1)
		})
		bCollide.nowMillis = func() int64 { return 1700000123456 }
		// Reuse exact same genesis block & timestamp -> compute the colliding address for bCollide's genesis block:
		collideTx := bCollide.buildSimulatedConstantCallTransactionUnsigned(bCollide.CurrentBlock(), ownerCollide, nil, addrReturnInit, tronapi.ContractCallOptions{
			HasRawOwnerAddress:  true,
			RawOwnerAddress:     append([]byte{0x99}, ownerCollide[:]...),
			InvalidOwnerAddress: true,
		})
		collideAddr := generateSimulatedContractAddress(types.NewTransactionFromPB(collideTx).Hash(), append([]byte{0x99}, ownerCollide[:]...))
		// Seed collideAddr on a second chain sharing the exact same genesis block hash/timestamp:
		bCollide2, ownerCollide2 := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{
			"allow_creation_of_contracts": 1,
		}, func(owner tcommon.Address, sdb *state.StateDB, dp *state.DynamicProperties) {
			sdb.CreateAccount(collideAddr, corepb.AccountType_Normal)
			sdb.AddBalance(collideAddr, 1)
		})
		bCollide2.nowMillis = func() int64 { return 1700000123456 }
		var veCol *tronapi.ContractValidateError
		if _, colErr := bCollide2.TriggerConstantContractWithOptions(ownerCollide2, tcommon.Address{}, addrReturnInit, tronapi.ContractCallOptions{
			HasRawOwnerAddress:  true,
			RawOwnerAddress:     append([]byte{0x99}, ownerCollide2[:]...),
			InvalidOwnerAddress: true,
		}); !errors.As(colErr, &veCol) || !strings.Contains(colErr.Error(), "Trying to create a contract with existing contract address: "+tcrypto.AddressToBase58(collideAddr)) {
			t.Fatalf("22B-owner creation collision err = %v, want existing contract address %s", colErr, tcrypto.AddressToBase58(collideAddr))
		}

		// 3. P2-R10-02: Oversized >32-byte owner (33 bytes) rejected per DataWord.java:83-92 on creation,
		//    constant call, and EstimateEnergy, while nonconstant TriggerContract still succeeds!
		raw33Owner := append(bytes.Repeat([]byte{0xab}, 12), owner[:]...)
		wantDWMsg := fmt.Sprintf("Data word can't exceed 32 bytes: %x", raw33Owner)
		if gCreate33, err := grpcSrv.TriggerConstantContract(context.Background(), &contractpb.TriggerSmartContract{
			OwnerAddress: raw33Owner,
			Data:         addrReturnInit,
		}); err != nil || gCreate33.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR ||
			string(gCreate33.GetResult().GetMessage()) != "Contract validate error : "+wantDWMsg {
			t.Fatalf("33B-owner creation gRPC = (%+v, %v), want CONTRACT_VALIDATE_ERROR %q", gCreate33, err, wantDWMsg)
		}
		if gCall33, err := grpcSrv.TriggerConstantContract(context.Background(), &contractpb.TriggerSmartContract{
			OwnerAddress:    raw33Owner,
			ContractAddress: contractAddr[:],
			Data:            constSel,
		}); err != nil || gCall33.GetResult().GetCode() != apipb.Return_CONTRACT_EXE_ERROR ||
			string(gCall33.GetResult().GetMessage()) != "class java.lang.RuntimeException : "+wantDWMsg {
			t.Fatalf("33B-owner constant call gRPC = (%+v, %v), want CONTRACT_EXE_ERROR RuntimeException %q", gCall33, err, wantDWMsg)
		}
		if gEst33, err := grpcSrv.EstimateEnergy(context.Background(), &contractpb.TriggerSmartContract{
			OwnerAddress:    raw33Owner,
			ContractAddress: contractAddr[:],
			Data:            constSel,
		}); err != nil || gEst33.GetResult().GetCode() != apipb.Return_CONTRACT_EXE_ERROR ||
			string(gEst33.GetResult().GetMessage()) != "class java.lang.RuntimeException : "+wantDWMsg {
			t.Fatalf("33B-owner EstimateEnergy gRPC = (%+v, %v), want CONTRACT_EXE_ERROR RuntimeException %q", gEst33, err, wantDWMsg)
		}
		// raw33Owner with visible=false exercises EstimateEnergyServlet catch(Exception) -> OTHER_ERROR.
		recEst33HTTP := httptest.NewRecorder()
		mux.ServeHTTP(recEst33HTTP, httptest.NewRequest(http.MethodPost, "/wallet/estimateenergy", strings.NewReader(fmt.Sprintf(
			`{"owner_address":"%x","contract_address":"%s","data":"%x","visible":false}`, raw33Owner, contractAddr.Hex(), constSel,
		))))
		var est33HTTP map[string]any
		if err := json.Unmarshal(recEst33HTTP.Body.Bytes(), &est33HTTP); err != nil {
			t.Fatalf("HTTP 33B-owner estimateenergy JSON: %v", err)
		}
		est33Res, _ := est33HTTP["result"].(map[string]any)
		est33MsgBytes, _ := hex.DecodeString(fmt.Sprint(est33Res["message"]))
		if recEst33HTTP.Code != http.StatusOK || est33Res["code"] != "OTHER_ERROR" ||
			string(est33MsgBytes) != "class java.lang.RuntimeException : "+wantDWMsg {
			t.Fatalf("HTTP 33B-owner estimateenergy = status %d %+v (msg=%q), want OTHER_ERROR RuntimeException %q",
				recEst33HTTP.Code, est33HTTP, string(est33MsgBytes), wantDWMsg)
		}
		if gNonConst33, err := grpcSrv.TriggerContract(context.Background(), &contractpb.TriggerSmartContract{
			OwnerAddress:    raw33Owner,
			ContractAddress: contractAddr[:],
			Data:            nonConstSel,
		}); err != nil || !gNonConst33.GetResult().GetResult() {
			t.Fatalf("33B-owner nonconstant TriggerContract = (%+v, %v), want success", gNonConst33, err)
		}

		// 4. P2-R10-03: Empty owner on gRPC nonconstant TriggerContract AND HTTP visible=false "owner_address":"0x"
		//    preserves empty protobuf OwnerAddress (len==0, NEVER 21 zero bytes)!
		gEmptyNonConst, err := grpcSrv.TriggerContract(context.Background(), &contractpb.TriggerSmartContract{
			OwnerAddress:    nil,
			ContractAddress: contractAddr[:],
			Data:            nonConstSel,
		})
		if err != nil || !gEmptyNonConst.GetResult().GetResult() || gEmptyNonConst.GetTransaction() == nil {
			t.Fatalf("P2-R10-03 gRPC empty-owner nonconstant TriggerContract = (%+v, %v), want success", gEmptyNonConst, err)
		}
		var emptyTSC contractpb.TriggerSmartContract
		if err := anypb.UnmarshalTo(gEmptyNonConst.GetTransaction().GetRawData().GetContract()[0].GetParameter(), &emptyTSC, proto.UnmarshalOptions{}); err != nil {
			t.Fatalf("unmarshal empty-owner TriggerSmartContract: %v", err)
		}
		if len(emptyTSC.GetOwnerAddress()) != 0 {
			t.Fatalf("P2-R10-03 gRPC empty-owner serialized len = %d (%x), want 0 (never 21 zero bytes)", len(emptyTSC.GetOwnerAddress()), emptyTSC.GetOwnerAddress())
		}
		// HTTP visible=false "owner_address":"0x" on constant call AND nonconstant triggersmartcontract:
		for _, ep := range []struct {
			path string
			data string
		}{
			{"/wallet/triggerconstantcontract", hex.EncodeToString(constSel)},
			{"/wallet/triggersmartcontract", hex.EncodeToString(nonConstSel)},
		} {
			recEmptyHTTP := httptest.NewRecorder()
			mux.ServeHTTP(recEmptyHTTP, httptest.NewRequest(http.MethodPost, ep.path, strings.NewReader(fmt.Sprintf(
				`{"owner_address":"0x","contract_address":"%s","data":"%s","visible":false}`, contractAddr.Hex(), ep.data,
			))))
			var outE map[string]any
			if err := json.Unmarshal(recEmptyHTTP.Body.Bytes(), &outE); err != nil {
				t.Fatalf("HTTP %s owner_address=0x invalid JSON: %v", ep.path, err)
			}
			if ro, _ := outE["result"].(map[string]any); recEmptyHTTP.Code != 200 || ro["result"] != true {
				t.Fatalf("HTTP %s owner_address=0x = (%d, %+v), want success", ep.path, recEmptyHTTP.Code, outE)
			}
			txMapE := outE["transaction"].(map[string]any)
			rawBytesE, err := hex.DecodeString(txMapE["raw_data_hex"].(string))
			if err != nil {
				t.Fatalf("HTTP %s decode raw_data_hex: %v", ep.path, err)
			}
			var rawE corepb.TransactionRaw
			if err := proto.Unmarshal(rawBytesE, &rawE); err != nil {
				t.Fatalf("HTTP %s unmarshal TransactionRaw: %v", ep.path, err)
			}
			var tscE contractpb.TriggerSmartContract
			if err := anypb.UnmarshalTo(rawE.GetContract()[0].GetParameter(), &tscE, proto.UnmarshalOptions{}); err != nil {
				t.Fatalf("HTTP %s unmarshal TriggerSmartContract: %v", ep.path, err)
			}
			if len(tscE.GetOwnerAddress()) != 0 {
				t.Fatalf("P2-R10-03 HTTP %s owner_address=0x serialized len = %d (%x), want 0", ep.path, len(tscE.GetOwnerAddress()), tscE.GetOwnerAddress())
			}
		}

		// 5. HTTP visible=false with "contract_address":"00" + bytecode MUST fail contract lookup
		//    ("Smart contract is not exist.") instead of silently deploying (with omitted result:false)!
		for _, ep := range []string{"/wallet/triggerconstantcontract", "/wallet/estimateenergy"} {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, ep, strings.NewReader(fmt.Sprintf(
				`{"owner_address":"%s","contract_address":"00","data":"6000","visible":false}`, owner.Hex(),
			))))
			var out map[string]any
			_ = json.Unmarshal(rec.Body.Bytes(), &out)
			ro, _ := out["result"].(map[string]any)
			wantMsgHex := hex.EncodeToString([]byte("Smart contract is not exist."))
			if _, hasRes := ro["result"]; rec.Code != http.StatusOK || hasRes || ro["code"] != "CONTRACT_VALIDATE_ERROR" || ro["message"] != wantMsgHex {
				t.Fatalf("HTTP %s contract_address=00 = (%d, %+v), want omitted result + CONTRACT_VALIDATE_ERROR %q", ep, rec.Code, out, wantMsgHex)
			}
		}
	})

	t.Run("P2-R9-14-and-P2-R10-04-TraceCall-DB-missing-child-and-empty-runtime-prestate", func(t *testing.T) {
		baseDB := ethrawdb.NewMemoryDatabase()
		intercept := &auditInterceptKV{Database: baseDB}
		owner := testProcessorAddr(1)
		witness := testProcessorAddr(2)
		bhAddr := testProcessorAddr(0xd5)
		outerMissingAddr := testProcessorAddr(0xd6)
		childMissingAddr := testProcessorAddr(0xd7)
		invalidOpAddr := testProcessorAddr(0xd8)
		emptyRuntimeAddr := testProcessorAddr(0xd9)

		bhCode := []byte{byte(vm.PUSH1), 0x00, byte(vm.BLOCKHASH), byte(vm.POP), byte(vm.STOP)}
		childCode := []byte{byte(vm.PUSH1), 0x42, byte(vm.POP), byte(vm.STOP)}
		childCodeHash := tcommon.Keccak256(childCode)
		var outerCode []byte
		outerCode = append(outerCode,
			byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00,
			byte(vm.PUSH20),
		)
		outerCode = append(outerCode, childMissingAddr[1:]...)
		outerCode = append(outerCode, byte(vm.PUSH2), 0x40, 0x00, byte(vm.CALL), byte(vm.POP), byte(vm.STOP))
		invalidOpCode := []byte{0xfe}

		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Accounts:  []params.GenesisAccount{{Address: owner, Balance: 100_000_000_000}},
			Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
			DynamicProperties: map[string]int64{
				"allow_creation_of_contracts": 1,
				"allow_tvm_constantinople":    1,
				"allow_tvm_solidity059":       1,
				"allow_tvm_compatible_evm":    1,
				"energy_fee":                  420,
				"max_fee_limit":               15_000_000_000,
			},
		}
		_, gHash, err := SetupGenesisBlock(intercept, genesis)
		if err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}
		gRoot := rawdb.ReadGenesisStateRoot(intercept)
		st, err := state.New(gRoot, state.NewDatabase(intercept))
		if err != nil {
			t.Fatalf("state.New: %v", err)
		}
		for _, pair := range []struct {
			addr tcommon.Address
			code []byte
		}{
			{bhAddr, bhCode},
			{outerMissingAddr, outerCode},
			{childMissingAddr, childCode},
			{invalidOpAddr, invalidOpCode},
			// P2-R10-04: Legitimate created contract with empty runtime code stores
			// codeHash = Keccak256(nil) without writing a state-code DB row!
			{emptyRuntimeAddr, []byte{}},
		} {
			st.CreateAccount(pair.addr, corepb.AccountType_Contract)
			st.SetContract(pair.addr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: pair.addr[:]})
			st.SetCode(pair.addr, pair.code)
		}
		// Give emptyRuntimeAddr non-zero balance & account name so P2-R12-08 verifies
		// complete historical account materialization via GetAccountAt(emptyRuntimeAddr, 0).
		st.AddBalance(emptyRuntimeAddr, 123456)
		st.SetAccountName(emptyRuntimeAddr, "empty-rt")
		// Account with persisted Keccak256(nil) codeHash and no SmartContract metadata
		// exercises the EOA-classification path in historical EstimateGasAtContext.
		emptyNoMetaAddr := testProcessorAddr(0xda)
		st.CreateAccount(emptyNoMetaAddr, corepb.AccountType_Contract)
		st.SetCode(emptyNoMetaAddr, []byte{})
		newRoot, err := commitGenesisFixture(t, intercept, st)
		if err != nil {
			t.Fatalf("commitGenesisFixture: %v", err)
		}
		rawdb.WriteGenesisStateRoot(intercept, newRoot)
		rawdb.WriteBlockStateRoot(intercept, gHash, newRoot)
		if err := baseDB.Delete(rawdb.StateCodeKey(childCodeHash)); err != nil {
			t.Fatalf("delete hot child code: %v", err)
		}
		// Verify emptyRuntimeAddr has NO state-code row in DB (matching statedb.go:5208-5214).
		if hasEmptyRow, err := baseDB.Has(rawdb.StateCodeKey(backendEmptyCodeHash)); err != nil || hasEmptyRow {
			t.Fatalf("empty runtime code row should not exist in DB: has=%v err=%v", hasEmptyRow, err)
		}

		// Reopen fresh BlockChain + StateDB with HistoryEnabled=true so code caches are
		// completely cold AND historical heights strictly below head can be queried!
		histTraceCfg := *params.MainnetChainConfig
		histTraceCfg.HistoryEnabled = true
		bc, err := NewBlockChain(intercept, state.NewDatabase(intercept), &histTraceCfg)
		if err != nil {
			t.Fatalf("NewBlockChain: %v", err)
		}
		defer bc.Close()
		// Mutate emptyRuntimeAddr balance in block 1 (+777 SUN) so genesis balance (123456)
		// is strictly distinct from head balance (124233) for P2-R12-08 discrimination.
		emptyRtXfer, err := tronapi.BuildTransaction(0, bc.CurrentBlock().Hash().Bytes(), 0, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
			OwnerAddress: owner[:],
			ToAddress:    emptyRuntimeAddr[:],
			Amount:       777,
		}, 0)
		if err != nil {
			t.Fatalf("BuildTransaction emptyRuntimeAddr xfer: %v", err)
		}
		blk1 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         1,
					Timestamp:      3000,
					ParentHash:     bc.CurrentBlock().Hash().Bytes(),
					WitnessAddress: witness[:],
				},
			},
			Transactions: []*corepb.Transaction{emptyRtXfer},
		})
		if err := bc.InsertBlock(blk1); err != nil {
			t.Fatalf("InsertBlock(1): %v", err)
		}
		b := NewTronBackend(bc, nil)

		// 1. Missing child bytecode fails closed on TraceCallContext & TraceCallMultiContext
		//    naming the exact child codeHash and missing-code cause!
		var ie *tronapi.ContractInfraError
		if _, err := b.TraceCallContext(context.Background(), &owner, &outerMissingAddr, nil, 0, nil, nil); !errors.As(err, &ie) ||
			!strings.Contains(err.Error(), childCodeHash.Hex()) || !strings.Contains(err.Error(), "runtime code unavailable") {
			t.Fatalf("TraceCallContext(missing child code) err = %v, want *tronapi.ContractInfraError mentioning %s + runtime code unavailable", err, childCodeHash.Hex())
		}
		if _, _, _, err := b.TraceCallMultiContext(context.Background(), &owner, &outerMissingAddr, nil, 0, nil, true, true, nil); !errors.As(err, &ie) ||
			!strings.Contains(err.Error(), childCodeHash.Hex()) || !strings.Contains(err.Error(), "runtime code unavailable") {
			t.Fatalf("TraceCallMultiContext(missing child code) err = %v, want *tronapi.ContractInfraError mentioning %s + runtime code unavailable", err, childCodeHash.Hex())
		}

		// 1b. P2-R10-04 + P2-R11-04: Persisted-and-reopened empty-runtime contract MUST succeed on:
		//     - TraceCallContext(prestateTracer) and TraceCallMultiContext(wantStateDiff=true)
		//     - Historical GetCodeAtContext and EstimateGasAtContext at height 0 strictly below head (1)
		//     while genuinely missing non-empty code at height 0 still fails closed!
		prestateName := "prestateTracer"
		if preRes, err := b.TraceCallContext(context.Background(), &owner, &emptyRuntimeAddr, nil, 0, nil, &tracers.TraceConfig{
			Tracer: &prestateName,
		}); err != nil || preRes == nil {
			t.Fatalf("P2-R10-04 TraceCallContext(prestateTracer on empty-runtime contract) = (%+v, %v), want nil err", preRes, err)
		}
		if _, traceRes, stateDiff, err := b.TraceCallMultiContext(context.Background(), &owner, &emptyRuntimeAddr, nil, 0, nil, true, true, nil); err != nil || traceRes == nil || stateDiff == nil {
			t.Fatalf("P2-R10-04 TraceCallMultiContext(wantStateDiff=true on empty-runtime contract) = (%+v, %+v, %v), want nil err", traceRes, stateDiff, err)
		}
		histBlock0 := uint64(0)
		if gotHistCode, err := b.GetCodeAtContext(context.Background(), emptyRuntimeAddr, histBlock0); err != nil || len(gotHistCode) != 0 {
			t.Fatalf("P2-R11-04 historical GetCodeAtContext(emptyRuntimeAddr, 0) = (%x, %v), want (empty, nil)", gotHistCode, err)
		}
		if gotHistCode, err := b.GetCodeAtContext(context.Background(), emptyNoMetaAddr, histBlock0); err != nil || len(gotHistCode) != 0 {
			t.Fatalf("P2-R11-04 historical GetCodeAtContext(emptyNoMetaAddr, 0) = (%x, %v), want (empty, nil)", gotHistCode, err)
		}
		// Historical EstimateGasAtContext on empty-runtime contract (sc != nil) must NOT fail
		// with missing-code error; it must match head EstimateGasAtContext (Java 17 NPE).
		_, headEmptyEstErr := b.EstimateGasAtContext(context.Background(), &owner, &emptyRuntimeAddr, nil, 0, 1)
		_, histEmptyEstErr := b.EstimateGasAtContext(context.Background(), &owner, &emptyRuntimeAddr, nil, 0, histBlock0)
		if headEmptyEstErr == nil || histEmptyEstErr == nil ||
			histEmptyEstErr.Error() != headEmptyEstErr.Error() ||
			!errors.Is(histEmptyEstErr, tronapi.ErrEmptyContractRuntime) ||
			strings.Contains(histEmptyEstErr.Error(), "is missing") {
			t.Fatalf("P2-R11-04 historical EstimateGasAtContext(emptyRuntimeAddr, 0) err = %v (head=%v), want exact empty-runtime parity without missing-code error", histEmptyEstErr, headEmptyEstErr)
		}
		// Historical EstimateGasAtContext on empty-code account without SmartContract metadata succeeds (0 gas).
		if gotGas, err := b.EstimateGasAtContext(context.Background(), &owner, &emptyNoMetaAddr, nil, 100, histBlock0); err != nil || gotGas != 0 {
			t.Fatalf("P2-R11-04 historical EstimateGasAtContext(emptyNoMetaAddr, 0) = (%d, %v), want (0, nil)", gotGas, err)
		}
		// P2-R12-07 + P2-R13-01: Numeric-head GetCodeAtContext(childMissingAddr, 1) MUST fail closed
		// just like GetCode and historical GetCodeAtContext(..., 0), emptyRuntimeAddr returns (nil, nil),
		// and bhAddr MUST return an owned defensive copy isolated from shared code-cache mutation!
		if gotHeadEmpty, err := b.GetCodeAtContext(context.Background(), emptyRuntimeAddr, 1); err != nil || len(gotHeadEmpty) != 0 {
			t.Fatalf("P2-R12-07 numeric-head GetCodeAtContext(emptyRuntimeAddr, 1) = (%x, %v), want (empty, nil)", gotHeadEmpty, err)
		}
		if _, err := b.GetCodeAtContext(context.Background(), childMissingAddr, 1); err == nil || !strings.Contains(err.Error(), childCodeHash.Hex()) {
			t.Fatalf("P2-R12-07 numeric-head GetCodeAtContext(missing non-empty childMissingAddr, 1) err = %v, want missing-code err mentioning %s", err, childCodeHash.Hex())
		}
		bhCopyA, err := b.GetCodeAtContext(context.Background(), bhAddr, 1)
		if err != nil || !bytes.Equal(bhCopyA, bhCode) {
			t.Fatalf("P2-R13-01 GetCodeAtContext(bhAddr, 1) #1 = (%x, %v), want %x", bhCopyA, err, bhCode)
		}
		bhCopyB, err := b.GetCodeAtContext(context.Background(), bhAddr, 1)
		if err != nil || !bytes.Equal(bhCopyB, bhCode) {
			t.Fatalf("P2-R13-01 GetCodeAtContext(bhAddr, 1) #2 = (%x, %v), want %x", bhCopyB, err, bhCode)
		}
		if &bhCopyA[0] == &bhCopyB[0] {
			t.Fatalf("P2-R13-01 numeric-head GetCodeAtContext returned aliased backing storage from shared code cache")
		}
		bhCopyA[0] ^= 0xff
		bhCopyAfter, err := b.GetCodeAtContext(context.Background(), bhAddr, 1)
		if err != nil || !bytes.Equal(bhCopyAfter, bhCode) {
			t.Fatalf("P2-R13-01 mutating returned slice corrupted cache: got %x (err=%v), want %x", bhCopyAfter, err, bhCode)
		}
		// P2-R12-08 (Codex §5.1): Verify head balance (123456+777) differs from genesis (123456),
		// reconstruct complete historical account AND check same-session code-cache non-contamination!
		if headEmptyBal, err := b.GetBalance(emptyRuntimeAddr); err != nil || headEmptyBal != 123456+777 {
			t.Fatalf("P2-R12-08 head GetBalance(emptyRuntimeAddr) = (%d, %v), want %d", headEmptyBal, err, 123456+777)
		}
		gotHistEmptyAcc, err := b.GetAccountAt(emptyRuntimeAddr, histBlock0)
		if err != nil || gotHistEmptyAcc == nil || gotHistEmptyAcc.Address() != emptyRuntimeAddr ||
			gotHistEmptyAcc.Balance() != 123456 || gotHistEmptyAcc.Type() != corepb.AccountType_Contract ||
			string(gotHistEmptyAcc.Proto().GetAccountName()) != "empty-rt" {
			t.Fatalf("P2-R12-08 GetAccountAt(emptyRuntimeAddr, 0) = (%+v, %v), want genesis Contract account (bal=123456, name=empty-rt)", gotHistEmptyAcc, err)
		}
		sameSess, err := b.archiveStateAt(histBlock0)
		if err != nil {
			t.Fatalf("P2-R12-08 archiveStateAt(0): %v", err)
		}
		gotSameAcc, err := b.readHistoricalAccountAt(sameSess, emptyRuntimeAddr, histBlock0)
		if err != nil || gotSameAcc == nil || gotSameAcc.Balance() != 123456 ||
			gotSameAcc.Type() != corepb.AccountType_Contract || string(gotSameAcc.Proto().GetAccountName()) != "empty-rt" {
			sameSess.Close()
			t.Fatalf("P2-R12-08 same-session readHistoricalAccountAt = (%+v, %v), want genesis bal=123456", gotSameAcc, err)
		}
		// Empty runtime is a valid, zero-length result in the shared reader.
		if rawCodeSame, rawErrSame := sameSess.reader.CodeAt(emptyRuntimeAddr, histBlock0); rawErrSame != nil || len(rawCodeSame) != 0 {
			sameSess.Close()
			t.Fatalf("P2-R12-08 same-session reader.CodeAt = (%x, %v), want empty runtime", rawCodeSame, rawErrSame)
		}
		if verifiedCodeSame, verErrSame := b.readHistoricalCodeAt(sameSess, emptyRuntimeAddr, histBlock0); verErrSame != nil || len(verifiedCodeSame) != 0 {
			sameSess.Close()
			t.Fatalf("P2-R12-08 same-session readHistoricalCodeAt = (%x, %v), want (nil, nil)", verifiedCodeSame, verErrSame)
		}
		sameSess.Close()
		// P2-R12-10 + P2-R13-07: Calling legitimate empty-runtime contract returns CONTRACT_EXE_ERROR
		// with exact Java 17 VMActuator.java:570 NullPointerException on gRPC and OTHER_ERROR with
		// single-quoted Java 17 NullPointerException on HTTP, distinct from missing non-empty runtime -> OTHER_ERROR!
		grpcTraceSrv := grpcapi.NewServer(b, "")
		httpTraceMux := http.NewServeMux()
		tronapi.NewAPI(b).RegisterRoutes(httpTraceMux)
		const wantEmptyNPEGRPC = `class java.lang.NullPointerException : Cannot invoke "org.tron.core.vm.program.Program.getResult()" because "this.program" is null`
		const wantEmptyNPEHTTP = `class java.lang.NullPointerException : Cannot invoke 'org.tron.core.vm.program.Program.getResult()' because 'this.program' is null`
		if gEmptyConst, err := grpcTraceSrv.TriggerConstantContract(context.Background(), &contractpb.TriggerSmartContract{
			OwnerAddress:    owner[:],
			ContractAddress: emptyRuntimeAddr[:],
		}); err != nil || gEmptyConst.GetResult().GetCode() != apipb.Return_CONTRACT_EXE_ERROR ||
			string(gEmptyConst.GetResult().GetMessage()) != wantEmptyNPEGRPC {
			t.Fatalf("P2-R13-07 gRPC empty-runtime TriggerConstantContract = (%+v, %v), want CONTRACT_EXE_ERROR %q", gEmptyConst, err, wantEmptyNPEGRPC)
		}
		if gEmptyEst, err := grpcTraceSrv.EstimateEnergy(context.Background(), &contractpb.TriggerSmartContract{
			OwnerAddress:    owner[:],
			ContractAddress: emptyRuntimeAddr[:],
		}); err != nil || gEmptyEst.GetResult().GetCode() != apipb.Return_CONTRACT_EXE_ERROR ||
			string(gEmptyEst.GetResult().GetMessage()) != wantEmptyNPEGRPC {
			t.Fatalf("P2-R13-07 gRPC empty-runtime EstimateEnergy = (%+v, %v), want CONTRACT_EXE_ERROR %q", gEmptyEst, err, wantEmptyNPEGRPC)
		}
		for _, ep := range []string{"/wallet/triggerconstantcontract", "/wallet/estimateenergy"} {
			recH := httptest.NewRecorder()
			httpTraceMux.ServeHTTP(recH, httptest.NewRequest(http.MethodPost, ep, strings.NewReader(fmt.Sprintf(
				`{"owner_address":"%s","contract_address":"%s","visible":true}`, tcrypto.AddressToBase58(owner), tcrypto.AddressToBase58(emptyRuntimeAddr),
			))))
			var outH map[string]any
			if err := json.Unmarshal(recH.Body.Bytes(), &outH); err != nil {
				t.Fatalf("P2-R13-07 HTTP %s invalid JSON: %v", ep, err)
			}
			ro, _ := outH["result"].(map[string]any)
			if recH.Code != 200 || ro["code"] != "OTHER_ERROR" || ro["message"] != wantEmptyNPEHTTP {
				t.Fatalf("P2-R13-07 HTTP %s empty-runtime = (%d, %+v), want OTHER_ERROR %q", ep, recH.Code, outH, wantEmptyNPEHTTP)
			}
		}
		// Genuinely missing non-empty runtime MUST stay OTHER_ERROR on gRPC!
		if gMissingConst, err := grpcTraceSrv.TriggerConstantContract(context.Background(), &contractpb.TriggerSmartContract{
			OwnerAddress:    owner[:],
			ContractAddress: childMissingAddr[:],
		}); err != nil || gMissingConst.GetResult().GetCode() != apipb.Return_OTHER_ERROR {
			t.Fatalf("P2-R12-10 gRPC missing non-empty runtime = (%+v, %v), want OTHER_ERROR", gMissingConst, err)
		}
		// Negative control: genuinely missing non-empty runtime code at height 0 MUST still fail closed!
		if _, err := b.GetCodeAtContext(context.Background(), childMissingAddr, histBlock0); err == nil || !strings.Contains(err.Error(), childCodeHash.Hex()) {
			t.Fatalf("P2-R11-04 historical GetCodeAtContext(missing non-empty childMissingAddr, 0) err = %v, want missing-code err mentioning %s", err, childCodeHash.Hex())
		}
		if _, err := b.EstimateGasAtContext(context.Background(), &owner, &childMissingAddr, nil, 0, histBlock0); err == nil || !strings.Contains(err.Error(), childCodeHash.Hex()) {
			t.Fatalf("P2-R11-04 historical EstimateGasAtContext(missing non-empty childMissingAddr, 0) err = %v, want missing-code err mentioning %s", err, childCodeHash.Hex())
		}

		// 2. Ordinary VM fault (INVALID 0xfe) still returns err==nil with fault visible in trace result!
		faultTrace, err := b.TraceCallContext(context.Background(), &owner, &invalidOpAddr, nil, 0, nil, nil)
		if err != nil {
			t.Fatalf("TraceCallContext(normal INVALID 0xfe) err = %v, want nil (fault captured in trace result)", err)
		}
		traceJSON, _ := json.Marshal(faultTrace)
		if !strings.Contains(string(traceJSON), `"failed":true`) {
			t.Fatalf("TraceCallContext(normal INVALID 0xfe) result = %s, want failed:true", string(traceJSON))
		}

		// 3. BLOCKHASH DB read error fails closed on TraceCallContext & TraceCallMultiContext!
		probeDB := ethrawdb.NewMemoryDatabase()
		altBlk0 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 0, Timestamp: 999}},
		})
		if err := rawdb.WriteBlock(probeDB, altBlk0); err != nil {
			t.Fatalf("probe rawdb.WriteBlock: %v", err)
		}
		altBlk0Hash := altBlk0.Hash()
		var block0Key, bnh0Key []byte
		it := probeDB.NewIterator(nil, nil)
		for it.Next() {
			k := append([]byte(nil), it.Key()...)
			v := it.Value()
			if rawdb.ClassifyPhysicalKeyString(string(k)) == rawdb.PhysicalKeyFamilyBlockBody {
				block0Key = k
			} else if bytes.Equal(v, altBlk0Hash[:]) {
				bnh0Key = k
			}
		}
		it.Release()
		dbErr := errors.New("injected trace blockhash io failure")
		intercept.mu.Lock()
		intercept.onGet = func(key []byte, fam rawdb.PhysicalKeyFamily) error {
			if bytes.Equal(key, block0Key) || (len(bnh0Key) > 0 && bytes.Equal(key, bnh0Key)) {
				return dbErr
			}
			return nil
		}
		intercept.mu.Unlock()
		if _, err := b.TraceCallContext(context.Background(), &owner, &bhAddr, nil, 0, nil, nil); !errors.As(err, &ie) || !errors.Is(err, dbErr) {
			t.Fatalf("TraceCallContext(BLOCKHASH DB err) = %v, want *tronapi.ContractInfraError wrapping dbErr", err)
		}
		if _, _, _, err := b.TraceCallMultiContext(context.Background(), &owner, &bhAddr, nil, 0, nil, true, false, nil); !errors.As(err, &ie) || !errors.Is(err, dbErr) {
			t.Fatalf("TraceCallMultiContext(BLOCKHASH DB err) = %v, want *tronapi.ContractInfraError wrapping dbErr", err)
		}
	})

	t.Run("P2-R13-02-03-04-historical-code-hash-numeric-head-errors-and-batched-cancel", func(t *testing.T) {
		// 1. P2-R13-02 + P2-R13-03: Corrupted runtime row (hash mismatch) MUST fail closed on
		//    historical GetCodeAtContext(..., 0), numeric-head GetCodeAtContext(..., 1), GetCode,
		//    and historical EstimateGasAtContext(..., 0); malformed account envelope MUST fail
		//    on BOTH live GetBalance/GetStorageAt AND numeric-head GetBalanceAtContext/GetStorageAtBlockContext!
		baseDB := ethrawdb.NewMemoryDatabase()
		witness := testProcessorAddr(0x01)
		owner := testProcessorAddr(0x10)
		corruptCodeAddr := testProcessorAddr(0xdd)
		corruptAccAddr := testProcessorAddr(0xde)
		expectedCode := []byte{0x60, 0x42, 0x50, 0x00}
		expectedCodeHash := tcommon.Keccak256(expectedCode)
		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Accounts: []params.GenesisAccount{
				{Address: witness, Balance: 1_000_000_000},
				{Address: owner, Balance: 100_000_000_000},
				{Address: corruptAccAddr, Balance: 555_555},
			},
			Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
		}
		_, gHash, err := SetupGenesisBlock(baseDB, genesis)
		if err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}
		gRoot := rawdb.ReadGenesisStateRoot(baseDB)
		st, err := state.New(gRoot, state.NewDatabase(baseDB))
		if err != nil {
			t.Fatalf("state.New: %v", err)
		}
		st.CreateAccount(corruptCodeAddr, corepb.AccountType_Contract)
		st.SetContract(corruptCodeAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: corruptCodeAddr[:]})
		st.SetCode(corruptCodeAddr, expectedCode)
		newRoot, err := commitGenesisFixture(t, baseDB, st)
		if err != nil {
			t.Fatalf("commitGenesisFixture: %v", err)
		}
		rawdb.WriteGenesisStateRoot(baseDB, newRoot)
		rawdb.WriteBlockStateRoot(baseDB, gHash, newRoot)
		// Corrupt the runtime row with wrong bytes (0x00 instead of 60425000) & corrupt corruptAccAddr envelope.
		if err := baseDB.Put(rawdb.StateCodeKey(expectedCodeHash), []byte{0x00}); err != nil {
			t.Fatalf("corrupt StateCodeKey: %v", err)
		}
		if err := rawdb.WriteStateAccountLatest(baseDB, corruptAccAddr, []byte{0x01}); err != nil {
			t.Fatalf("corrupt StateAccountLatest: %v", err)
		}

		histCfg := *params.MainnetChainConfig
		histCfg.HistoryEnabled = true
		bc, err := NewBlockChain(baseDB, state.NewDatabase(baseDB), &histCfg)
		if err != nil {
			t.Fatalf("NewBlockChain: %v", err)
		}
		defer bc.Close()
		blk1 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         1,
					Timestamp:      3000,
					ParentHash:     bc.CurrentBlock().Hash().Bytes(),
					WitnessAddress: witness[:],
				},
			},
		})
		if err := bc.InsertBlock(blk1); err != nil {
			t.Fatalf("InsertBlock(1): %v", err)
		}
		b := NewTronBackend(bc, nil)

		// P2-R13-02 checks (Codex §5.1): historical (0), numeric-head (1), live GetCode, and
		// historical EstimateGasAtContext MUST all reject the corrupted hot bytecode hash mismatch
		// as *tronapi.ContractInfraError naming hot "state code hash mismatch" and expectedCodeHash!
		assertCodeHashMismatch := func(label string, err error) {
			t.Helper()
			var ie *tronapi.ContractInfraError
			if !errors.As(err, &ie) ||
				!strings.Contains(err.Error(), "state code hash mismatch") ||
				strings.Contains(err.Error(), "cold state code hash mismatch") ||
				!strings.Contains(err.Error(), expectedCodeHash.Hex()) {
				t.Fatalf("%s = %v, want *tronapi.ContractInfraError naming hot state code hash mismatch for %s", label, err, expectedCodeHash.Hex())
			}
		}
		if code0, err := b.GetCodeAtContext(context.Background(), corruptCodeAddr, 0); err == nil {
			t.Fatalf("P2-R13-02 historical GetCodeAtContext(corrupt, 0) = (%x, nil), want Keccak-256 hash mismatch error", code0)
		} else {
			assertCodeHashMismatch("P2-R13-02 historical GetCodeAtContext(corrupt, 0)", err)
		}
		if code1, err := b.GetCodeAtContext(context.Background(), corruptCodeAddr, 1); err == nil {
			t.Fatalf("P2-R13-02 numeric-head GetCodeAtContext(corrupt, 1) = (%x, nil), want Keccak-256 hash mismatch error", code1)
		} else {
			assertCodeHashMismatch("P2-R13-02 numeric-head GetCodeAtContext(corrupt, 1)", err)
		}
		if codeLive, err := b.GetCode(corruptCodeAddr); err == nil {
			t.Fatalf("P2-R13-02 live GetCode(corrupt) = (%x, nil), want Keccak-256 hash mismatch error", codeLive)
		} else {
			assertCodeHashMismatch("P2-R13-02 live GetCode(corrupt)", err)
		}
		if _, err := b.EstimateGasAtContext(context.Background(), &owner, &corruptCodeAddr, nil, 0, 0); err == nil {
			t.Fatalf("P2-R13-02 historical EstimateGasAtContext(corrupt, 0) = nil, want Keccak-256 hash mismatch error")
		} else {
			assertCodeHashMismatch("P2-R13-02 historical EstimateGasAtContext(corrupt, 0)", err)
		}

		// P2-R13-03 checks (Codex §5.1): live AND numeric-head (1) GetBalance / GetStorageAt
		// MUST propagate the specific rooted account-envelope RLP decoding error for corruptAccAddr!
		assertAccountEnvelopeDecodeErr := func(label string, err error) {
			t.Helper()
			if err == nil ||
				!errors.Is(err, rlp.ErrExpectedList) ||
				!strings.Contains(err.Error(), "decode rooted account envelope") ||
				!strings.Contains(err.Error(), "decode StateAccountV3") ||
				!strings.Contains(err.Error(), corruptAccAddr.Hex()) {
				t.Fatalf("%s = %v, want rooted account-envelope RLP decode error (rlp.ErrExpectedList) for %s", label, err, corruptAccAddr.Hex())
			}
		}
		slot0 := tcommon.Hash{0x01}
		if _, err := b.GetBalance(corruptAccAddr); err == nil {
			t.Fatalf("P2-R13-03 live GetBalance(corrupt) = nil, want envelope decoding error")
		} else {
			assertAccountEnvelopeDecodeErr("P2-R13-03 live GetBalance(corrupt)", err)
		}
		if bal1, err := b.GetBalanceAtContext(context.Background(), corruptAccAddr, 1); err == nil {
			t.Fatalf("P2-R13-03 numeric-head GetBalanceAtContext(corrupt, 1) = (%d, nil), want envelope decoding error", bal1)
		} else {
			assertAccountEnvelopeDecodeErr("P2-R13-03 numeric-head GetBalanceAtContext(corrupt, 1)", err)
		}
		if _, err := b.GetStorageAt(corruptAccAddr, slot0); err == nil {
			t.Fatalf("P2-R13-03 live GetStorageAt(corrupt) = nil, want envelope decoding error")
		} else {
			assertAccountEnvelopeDecodeErr("P2-R13-03 live GetStorageAt(corrupt)", err)
		}
		if val1, err := b.GetStorageAtBlockContext(context.Background(), corruptAccAddr, slot0, 1); err == nil {
			t.Fatalf("P2-R13-03 numeric-head GetStorageAtBlockContext(corrupt, 1) = (%x, nil), want envelope decoding error", val1)
		} else {
			assertAccountEnvelopeDecodeErr("P2-R13-03 numeric-head GetStorageAtBlockContext(corrupt, 1)", err)
		}

		// 2. P2-R13-04: Batched MVCC historical cold reads MUST preserve request ctx cancellation!
		kv, err := pebbledb.New(t.TempDir(), 16, 16, "", false, pebbledb.DefaultOptions())
		if err != nil {
			t.Fatalf("pebbledb.New: %v", err)
		}
		defer kv.Close()
		mvccCfg := *params.MainnetChainConfig
		mvccCfg.HistoryEnabled = true
		coldAddr := testProcessorAddr(0xdf)
		mvccGenesis := &params.Genesis{
			Config:    &mvccCfg,
			Timestamp: 0,
			Accounts: []params.GenesisAccount{
				{Address: witness, Balance: 1_000_000_000},
				{Address: owner, Balance: 100_000_000_000},
			},
			Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
		}
		_, mgHash, err := SetupGenesisBlock(kv, mvccGenesis)
		if err != nil {
			t.Fatalf("SetupGenesisBlock mvcc: %v", err)
		}
		mvccDB := rawdb.WrapKeyValueStore(kv)
		mgRoot := rawdb.ReadGenesisStateRoot(mvccDB)
		mst, err := state.New(mgRoot, state.NewDatabase(mvccDB))
		if err != nil {
			t.Fatalf("state.New mvcc: %v", err)
		}
		mst.CreateAccount(coldAddr, corepb.AccountType_Contract)
		coldCode := []byte{0x60, 0x01, 0x00}
		coldHash := tcommon.Keccak256(coldCode)
		mst.SetCode(coldAddr, coldCode)
		mNewRoot, err := commitGenesisFixture(t, mvccDB, mst)
		if err != nil {
			t.Fatalf("commitGenesisFixture mvcc: %v", err)
		}
		rawdb.WriteGenesisStateRoot(mvccDB, mNewRoot)
		rawdb.WriteBlockStateRoot(mvccDB, mgHash, mNewRoot)
		if err := mvccDB.Delete(rawdb.StateCodeKey(coldHash)); err != nil {
			t.Fatal(err)
		}
		mbc, err := NewBlockChain(mvccDB, state.NewDatabase(mvccDB), &mvccCfg)
		if err != nil {
			t.Fatalf("NewBlockChain mvcc: %v", err)
		}
		defer mbc.Close()
		mBlk1 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         1,
					Timestamp:      3000,
					ParentHash:     mbc.CurrentBlock().Hash().Bytes(),
					WitnessAddress: witness[:],
				},
			},
		})
		if err := mbc.InsertBlock(mBlk1); err != nil {
			t.Fatalf("mbc.InsertBlock(1): %v", err)
		}
		mb := NewTronBackend(mbc, nil)
		// (a) Direct batched-session readHistoricalAccountAt cold read cancellation:
		//     proves archiveStateAt populates session.ctx on handled batch sessions so the
		//     nonempty code read itself observes ctx.Err() == context.Canceled!
		reqCtx1, cancelReq1 := context.WithCancel(context.Background())
		defer cancelReq1()
		var directCanceled atomic.Bool
		mb.SetStateColdHistory(&mockColdStateAndCodeHistory{
			codeFn: func(hash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
				if hash == coldHash && directCanceled.CompareAndSwap(false, true) {
					cancelReq1()
				}
				return nil, false, nil
			},
		})
		batchCtx1, releaseBatch1 := mb.BeginBatchContext(reqCtx1)
		defer releaseBatch1()
		if bal, err := mb.GetBalanceAtContext(batchCtx1, owner, 1); err != nil || bal != 100_000_000_000 {
			t.Fatalf("P2-R13-04 prime batch1 GetBalanceAtContext(1) = (%d, %v), want 100_000_000_000", bal, err)
		}
		batchSess, err := mb.archiveStateAt(0, batchCtx1)
		if err != nil {
			t.Fatalf("P2-R13-04 archiveStateAt(0, batchCtx1): %v", err)
		}
		if batchSess.ctx != batchCtx1 {
			batchSess.Close()
			t.Fatalf("P2-R13-04 batched archiveStateSession.ctx = %v, want batchCtx1", batchSess.ctx)
		}
		_, retryErr := mb.readHistoricalAccountAt(batchSess, coldAddr, 0)
		batchSess.Close()
		if !directCanceled.Load() || !errors.Is(retryErr, context.Canceled) {
			t.Fatalf("P2-R13-04 batched readHistoricalAccountAt cold read = %v (canceled=%v), want context.Canceled", retryErr, directCanceled.Load())
		}
		// (b) End-to-end batched EstimateGasAtContext cancellation when cold code read triggers during AccountAt:
		reqCtx2, cancelReq2 := context.WithCancel(context.Background())
		defer cancelReq2()
		var estMisses atomic.Int64
		mb.SetStateColdHistory(&mockColdStateAndCodeHistory{
			codeFn: func(hash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
				if hash == coldHash {
					estMisses.Add(1)
					cancelReq2()
				}
				return nil, false, nil
			},
		})
		batchCtx2, releaseBatch2 := mb.BeginBatchContext(reqCtx2)
		defer releaseBatch2()
		if bal, err := mb.GetBalanceAtContext(batchCtx2, owner, 1); err != nil || bal != 100_000_000_000 {
			t.Fatalf("P2-R13-04 prime batch2 GetBalanceAtContext(1) = (%d, %v), want 100_000_000_000", bal, err)
		}
		if _, err := mb.EstimateGasAtContext(batchCtx2, &owner, &coldAddr, nil, 100, 0); !errors.Is(err, context.Canceled) {
			t.Fatalf("P2-R13-04 batched EstimateGasAtContext after cancel on cold code read = %v (misses=%d), want context.Canceled",
				err, estMisses.Load())
		}
		if estMisses.Load() == 0 {
			t.Fatalf("P2-R13-04 cold-history cancel hook never triggered on canonical cold code read")
		}

		// 3. P3-R14-01: After priming a batched MVCC snapshot at head 1 and canceling its parent
		//    request context, numeric-head GetBalanceAtContext, GetStorageAtBlockContext, and
		//    GetCodeAtContext MUST all fail promptly with context.Canceled (never serving cached head)!
		reqCtx3, cancelReq3 := context.WithCancel(context.Background())
		batchCtx3, releaseBatch3 := mb.BeginBatchContext(reqCtx3)
		defer releaseBatch3()
		if bal, err := mb.GetBalanceAtContext(batchCtx3, owner, 1); err != nil || bal != 100_000_000_000 {
			t.Fatalf("P3-R14-01 prime batch3 GetBalanceAtContext(1) = (%d, %v), want 100_000_000_000", bal, err)
		}
		cancelReq3()
		if bal, err := mb.GetBalanceAtContext(batchCtx3, owner, 1); !errors.Is(err, context.Canceled) {
			t.Fatalf("P3-R14-01 cancelled numeric-head GetBalanceAtContext(1) = (%d, %v), want context.Canceled", bal, err)
		}
		if val, err := mb.GetStorageAtBlockContext(batchCtx3, owner, slot0, 1); !errors.Is(err, context.Canceled) {
			t.Fatalf("P3-R14-01 cancelled numeric-head GetStorageAtBlockContext(1) = (%x, %v), want context.Canceled", val, err)
		}
		if code, err := mb.GetCodeAtContext(batchCtx3, owner, 1); !errors.Is(err, context.Canceled) {
			t.Fatalf("P3-R14-01 cancelled numeric-head GetCodeAtContext(1) = (%x, %v), want context.Canceled", code, err)
		}
	})

	t.Run("P2-R14-01-02-03-genesis-code-fallback-and-contextual-cold-txrange", func(t *testing.T) {
		baseDB := ethrawdb.NewMemoryDatabase()
		witness := testProcessorAddr(0x01)
		owner := testProcessorAddr(0x10)
		codeAddr := testProcessorAddr(0xe1)
		validCode := []byte{0x60, 0x2a, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3}
		validCodeHash := tcommon.Keccak256(validCode)
		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Accounts: []params.GenesisAccount{
				{Address: witness, Balance: 1_000_000_000},
				{Address: owner, Balance: 100_000_000_000},
			},
			Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
		}
		_, gHash, err := SetupGenesisBlock(baseDB, genesis)
		if err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}
		gRoot := rawdb.ReadGenesisStateRoot(baseDB)
		st, err := state.New(gRoot, state.NewDatabase(baseDB))
		if err != nil {
			t.Fatalf("state.New: %v", err)
		}
		st.CreateAccount(codeAddr, corepb.AccountType_Contract)
		st.SetContract(codeAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: codeAddr[:]})
		st.SetCode(codeAddr, validCode)
		newRoot, err := commitGenesisFixture(t, baseDB, st)
		if err != nil {
			t.Fatalf("commitGenesisFixture: %v", err)
		}
		rawdb.WriteGenesisStateRoot(baseDB, newRoot)
		rawdb.WriteBlockStateRoot(baseDB, gHash, newRoot)

		histCfg := *params.MainnetChainConfig
		histCfg.HistoryEnabled = true
		bc, err := NewBlockChain(baseDB, state.NewDatabase(baseDB), &histCfg)
		if err != nil {
			t.Fatalf("NewBlockChain: %v", err)
		}
		defer bc.Close()
		for n := uint64(1); n <= 2; n++ {
			txPB, err := tronapi.BuildTransaction(n-1, bc.CurrentBlock().Hash().Bytes(), 0, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
				OwnerAddress: owner[:],
				ToAddress:    witness[:],
				Amount:       100,
			}, 0)
			if err != nil {
				t.Fatalf("BuildTransaction(%d): %v", n, err)
			}
			blk := types.NewBlockFromPB(&corepb.Block{
				BlockHeader: &corepb.BlockHeader{
					RawData: &corepb.BlockHeaderRaw{
						Number:         int64(n),
						Timestamp:      int64(n * 3000),
						ParentHash:     bc.CurrentBlock().Hash().Bytes(),
						WitnessAddress: witness[:],
					},
				},
				Transactions: []*corepb.Transaction{txPB},
			})
			if err := bc.InsertBlock(blk); err != nil {
				t.Fatalf("InsertBlock(%d): %v", n, err)
			}
		}
		b := NewTronBackend(bc, nil)

		// 1. P2-R14-01 (Codex §5.1 tightened): Combined range+code cold provider with missing
		//    hot StateCodeKey MUST resolve genesis code through cold code lookup at cutoff 0
		//    WITHOUT invoking cold StateTxRangeForBlock / StateTxRangeForBlockContext for block 0,
		//    AND when an explicit nonzero hot genesis StateTxRange(0) exists (EndTxNum=7), its
		//    cutoff 7 MUST be honored (still with 0 cold genesis tx-range calls)!
		if err := baseDB.Delete(rawdb.StateCodeKey(validCodeHash)); err != nil {
			t.Fatalf("delete hot StateCodeKey for P2-R14-01: %v", err)
		}
		var genesisRangeCalls atomic.Int64
		var genesisCodeCalls atomic.Int64
		var genesisCodeCutoff atomic.Uint64
		genesisCodeCutoff.Store(math.MaxUint64)
		genesisRangeErr := errors.New("cold genesis range scan forbidden")
		b.SetStateColdHistory(&mockColdTxRangeAndCodeHistory{
			plainRangeFn: func(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
				if blockNum == 0 {
					genesisRangeCalls.Add(1)
					return nil, false, genesisRangeErr
				}
				return nil, false, nil
			},
			ctxRangeFn: func(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
				if blockNum == 0 {
					genesisRangeCalls.Add(1)
					return nil, false, genesisRangeErr
				}
				return nil, false, nil
			},
			codeFn: func(hash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
				if hash == validCodeHash {
					genesisCodeCalls.Add(1)
					genesisCodeCutoff.Store(txNum)
					return append([]byte(nil), validCode...), true, nil
				}
				return nil, false, nil
			},
		})
		// (a) No hot StateTxRange(0): cutoff=0, 1 cold code lookup, 0 cold genesis tx-range calls.
		bc.stateDB = state.NewDatabase(baseDB)
		if got0, err := b.GetCodeAtContext(context.Background(), codeAddr, 0); err != nil || !bytes.Equal(got0, validCode) {
			t.Fatalf("P2-R14-01(a) GetCodeAtContext(codeAddr, 0) = (%x, %v), want (%x, nil)", got0, err, validCode)
		}
		if genesisRangeCalls.Load() != 0 || genesisCodeCalls.Load() != 1 || genesisCodeCutoff.Load() != 0 {
			t.Fatalf("P2-R14-01(a) genesis calls/cutoff: rangeCalls=%d codeCalls=%d cutoff=%d, want 0/1/0",
				genesisRangeCalls.Load(), genesisCodeCalls.Load(), genesisCodeCutoff.Load())
		}
		// (b) Explicit nonzero hot genesis StateTxRange(0) with EndTxNum=7: cutoff=7 honored!
		if err := rawdb.WriteStateTxRange(baseDB, 0, gHash, 7, 7); err != nil {
			t.Fatalf("write explicit hot genesis StateTxRange(0): %v", err)
		}
		genesisCodeCalls.Store(0)
		genesisCodeCutoff.Store(math.MaxUint64)
		bc.stateDB = state.NewDatabase(baseDB)
		if got0Hot, err := b.GetCodeAtContext(context.Background(), codeAddr, 0); err != nil || !bytes.Equal(got0Hot, validCode) {
			t.Fatalf("P2-R14-01(b) explicit hot genesis GetCodeAtContext(codeAddr, 0) = (%x, %v), want (%x, nil)", got0Hot, err, validCode)
		}
		if genesisRangeCalls.Load() != 0 || genesisCodeCalls.Load() != 1 || genesisCodeCutoff.Load() != 7 {
			t.Fatalf("P2-R14-01(b) explicit hot genesis calls/cutoff: rangeCalls=%d codeCalls=%d cutoff=%d, want 0/1/7",
				genesisRangeCalls.Load(), genesisCodeCalls.Load(), genesisCodeCutoff.Load())
		}
		if err := rawdb.DeleteStateTxRange(baseDB, 0); err != nil {
			t.Fatalf("cleanup hot genesis StateTxRange(0): %v", err)
		}
		// Restore hot StateCodeKey for P2-R14-03 checks below.
		if err := baseDB.Put(rawdb.StateCodeKey(validCodeHash), validCode); err != nil {
			t.Fatalf("restore hot StateCodeKey: %v", err)
		}

		// 2. P2-R14-03: Target block 1 tx range absent from hot DB -> cold lookup MUST use
		//    StateTxRangeForBlockContext(ctx, 1) (NEVER non-contextual StateTxRangeForBlock)
		//    and abort promptly when ctx is canceled!
		txRange1, ok1, err := rawdb.ReadStateTxRange(bc.BufferedDB(), 1)
		if err != nil || !ok1 {
			t.Fatalf("ReadStateTxRange(1) = (%+v, %v, %v)", txRange1, ok1, err)
		}
		// Flush buffered blocks to baseDB, delete StateTxRange(1), and reopen so hot lookup misses!
		bc.Close()
		if err := rawdb.DeleteStateTxRange(baseDB, 1); err != nil {
			t.Fatalf("delete hot StateTxRange(1): %v", err)
		}
		bcReopen, err := NewBlockChain(baseDB, state.NewDatabase(baseDB), &histCfg)
		if err != nil {
			t.Fatalf("NewBlockChain reopen(P2-R14-03): %v", err)
		}
		defer bcReopen.Close()
		b = NewTronBackend(bcReopen, nil)
		var plainRangeCalls atomic.Int64
		enteredCtx := make(chan bool, 1)
		releaseUnbatched := make(chan struct{})
		b.SetStateColdHistory(&mockColdTxRangeContextHistory{
			plainFn: func(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
				plainRangeCalls.Add(1)
				return nil, false, errors.New("non-contextual StateTxRangeForBlock called unexpectedly")
			},
			ctxFn: func(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
				if blockNum == 1 {
					select {
					case enteredCtx <- (ctx != nil && ctx.Done() != nil):
					default:
					}
					select {
					case <-ctx.Done():
						return nil, false, ctx.Err()
					case <-releaseUnbatched:
						return nil, false, errors.New("released by test cleanup")
					}
				}
				return nil, false, nil
			},
		})
		cancelCtx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			_, callErr := b.GetCodeAtContext(cancelCtx, codeAddr, 1)
			errCh <- callErr
		}()
		unbatchedDone := false
		defer func() {
			cancel()
			close(releaseUnbatched)
			if !unbatchedDone {
				<-errCh
			}
		}()
		select {
		case hasDone := <-enteredCtx:
			if !hasDone {
				t.Fatal("P2-R14-03 contextual StateTxRangeForBlockContext received non-cancellable ctx")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("P2-R14-03 timed out waiting for contextual StateTxRangeForBlockContext(1)")
		}
		cancel()
		select {
		case gotErr := <-errCh:
			unbatchedDone = true
			if !errors.Is(gotErr, context.Canceled) {
				t.Fatalf("P2-R14-03 GetCodeAtContext after cancel = %v, want context.Canceled", gotErr)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("P2-R14-03 GetCodeAtContext hung after context cancel")
		}
		if plainRangeCalls.Load() != 0 {
			t.Fatalf("P2-R14-03 non-contextual StateTxRangeForBlock calls = %d, want 0", plainRangeCalls.Load())
		}
		// (b) When StateTxRangeForBlockContext(ctx, 1) succeeds with txRange1, GetCodeAtContext(ctx, codeAddr, 1)
		//     MUST complete end-to-end returning validCode using ONLY contextual cold range lookup (plainCalls == 0)!
		var okCtxRangeCalls atomic.Int64
		b.SetStateColdHistory(&mockColdTxRangeContextHistory{
			plainFn: func(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
				plainRangeCalls.Add(1)
				return nil, false, errors.New("non-contextual StateTxRangeForBlock called unexpectedly")
			},
			ctxFn: func(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
				if blockNum == 1 {
					okCtxRangeCalls.Add(1)
					copyRow := *txRange1
					return &copyRow, true, nil
				}
				return nil, false, nil
			},
		})
		bcReopen.stateDB = state.NewDatabase(baseDB)
		if got1, err := b.GetCodeAtContext(context.Background(), codeAddr, 1); err != nil || !bytes.Equal(got1, validCode) {
			t.Fatalf("P2-R14-03 contextual GetCodeAtContext(codeAddr, 1) = (%x, %v), want (%x, nil)", got1, err, validCode)
		}
		if plainRangeCalls.Load() != 0 || okCtxRangeCalls.Load() != 1 {
			t.Fatalf("P2-R14-03 contextual range calls: plain=%d ctx=%d, want 0/1", plainRangeCalls.Load(), okCtxRangeCalls.Load())
		}
		// Restore hot StateTxRange(1) for P2-R14-02 checks below.
		if err := rawdb.WriteStateTxRange(baseDB, txRange1.BlockNum, txRange1.BlockHash, txRange1.BeginTxNum, txRange1.EndTxNum); err != nil {
			t.Fatalf("restore StateTxRange(1): %v", err)
		}

		// 3. P2-R14-02 (Codex §5.1 tightened): Cold provider implementing ONLY
		//    state.StateCodeColdHistory (GetCode) and NOT state.StateCodeColdHistoryAtOrBefore
		//    MUST serve missing hot code at the EXACT expected txNum cutoffs (0 for genesis,
		//    stored block-2 EndTxNum for numeric head 2) AND fail closed on corrupted cold bytecode!
		txRange2, ok2, err := rawdb.ReadStateTxRange(bcReopen.BufferedDB(), 2)
		if err != nil || !ok2 || txRange2.EndTxNum == 0 {
			t.Fatalf("ReadStateTxRange(2) = (%+v, %v, %v), want nonzero EndTxNum", txRange2, ok2, err)
		}
		if err := baseDB.Delete(rawdb.StateCodeKey(validCodeHash)); err != nil {
			t.Fatalf("delete hot StateCodeKey: %v", err)
		}
		var getCodeCalls atomic.Int64
		var lastGetCodeTxNum atomic.Uint64
		var returnCorrupt atomic.Bool
		coldOnly := &mockColdGetCodeOnlyHistory{
			codeFn: func(hash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
				if hash == validCodeHash {
					getCodeCalls.Add(1)
					lastGetCodeTxNum.Store(txNum)
					if returnCorrupt.Load() {
						return []byte{0x00}, true, nil
					}
					return append([]byte(nil), validCode...), true, nil
				}
				return nil, false, nil
			},
		}
		if _, hasAtOrBefore := any(coldOnly).(state.StateCodeColdHistoryAtOrBefore); hasAtOrBefore {
			t.Fatal("P2-R14-02 test double must NOT implement StateCodeColdHistoryAtOrBefore")
		}
		b.SetStateColdHistory(coldOnly)
		lastGetCodeTxNum.Store(math.MaxUint64)
		bcReopen.stateDB = state.NewDatabase(baseDB)
		if got0, err := b.GetCodeAtContext(context.Background(), codeAddr, 0); err != nil || !bytes.Equal(got0, validCode) {
			t.Fatalf("P2-R14-02 historical GetCodeAtContext(GetCode-only, 0) = (%x, %v), want (%x, nil)", got0, err, validCode)
		}
		if lastGetCodeTxNum.Load() != 0 {
			t.Fatalf("P2-R14-02 genesis cutoff txNum = %d, want 0", lastGetCodeTxNum.Load())
		}
		lastGetCodeTxNum.Store(math.MaxUint64)
		bcReopen.stateDB = state.NewDatabase(baseDB)
		if got2, err := b.GetCodeAtContext(context.Background(), codeAddr, 2); err != nil || !bytes.Equal(got2, validCode) {
			t.Fatalf("P2-R14-02 numeric-head GetCodeAtContext(GetCode-only, 2) = (%x, %v), want (%x, nil)", got2, err, validCode)
		}
		if lastGetCodeTxNum.Load() != txRange2.EndTxNum {
			t.Fatalf("P2-R14-02 numeric-head cutoff txNum = %d, want block-2 EndTxNum=%d", lastGetCodeTxNum.Load(), txRange2.EndTxNum)
		}
		if getCodeCalls.Load() != 2 {
			t.Fatalf("P2-R14-02 GetCode-only provider calls = %d, want 2", getCodeCalls.Load())
		}
		returnCorrupt.Store(true)
		bcReopen.stateDB = state.NewDatabase(baseDB)
		var ie *tronapi.ContractInfraError
		if badCode, err := b.GetCodeAtContext(context.Background(), codeAddr, 0); !errors.As(err, &ie) || !strings.Contains(err.Error(), "cold state code hash mismatch") || !strings.Contains(err.Error(), validCodeHash.Hex()) {
			t.Fatalf("P2-R14-02 corrupt GetCode-only = (%x, %v), want *tronapi.ContractInfraError naming cold state code hash mismatch for %s", badCode, err, validCodeHash.Hex())
		}
		if getCodeCalls.Load() != 3 {
			t.Fatalf("P2-R14-02 GetCode-only provider calls after corrupt check = %d, want 3", getCodeCalls.Load())
		}

		// 4. P2-R15-01 & P2-R15-02:
		//    (a) Contextual-only cold tx-range provider (implementing StateDomainChangeColdTxRangeContext
		//        WITHOUT StateDomainChangeColdTxRange) MUST be rejected consistently across availability
		//        checks and GetBalanceAtContext/GetCodeAtContext (never returning wrong intra-block balance!).
		//    (b) On a real Pebble MVCC fixture with initial (unprimed) BeginBatchContext, a dual-interface
		//        cold tx-range provider MUST receive the request's cancellable ctx on the very first
		//        archiveStateFromBatch -> requireArchiveInSession lookup and abort promptly on cancel!
		pKV, err := pebbledb.New(t.TempDir(), 16, 16, "", false, pebbledb.DefaultOptions())
		if err != nil {
			t.Fatalf("P2-R15 pebbledb.New: %v", err)
		}
		defer pKV.Close()
		pCfg := *params.MainnetChainConfig
		pCfg.HistoryEnabled = true
		pGenesis := &params.Genesis{
			Config:    &pCfg,
			Timestamp: 0,
			Accounts: []params.GenesisAccount{
				{Address: witness, Balance: 1_000_000_000},
				{Address: owner, Balance: 100_000_000_000},
			},
			Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
		}
		_, pgHash, err := SetupGenesisBlock(pKV, pGenesis)
		if err != nil {
			t.Fatalf("P2-R15 SetupGenesisBlock: %v", err)
		}
		pDB := rawdb.WrapKeyValueStore(pKV)
		pgRoot := rawdb.ReadGenesisStateRoot(pDB)
		pst, err := state.New(pgRoot, state.NewDatabase(pDB))
		if err != nil {
			t.Fatalf("P2-R15 state.New: %v", err)
		}
		pst.CreateAccount(codeAddr, corepb.AccountType_Contract)
		pst.SetContract(codeAddr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: codeAddr[:]})
		pst.SetCode(codeAddr, validCode)
		pNewRoot, err := commitGenesisFixture(t, pDB, pst)
		if err != nil {
			t.Fatalf("P2-R15 commitGenesisFixture: %v", err)
		}
		rawdb.WriteGenesisStateRoot(pDB, pNewRoot)
		rawdb.WriteBlockStateRoot(pDB, pgHash, pNewRoot)
		pbc1, err := NewBlockChain(pDB, state.NewDatabase(pDB), &pCfg)
		if err != nil {
			t.Fatalf("P2-R15 NewBlockChain: %v", err)
		}
		var pBlk1Txs []*corepb.Transaction
		for _, amt := range []int64{500, 300, 100, 50} {
			txPB, err := tronapi.BuildTransaction(0, pbc1.CurrentBlock().Hash().Bytes(), 0, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
				OwnerAddress: owner[:],
				ToAddress:    witness[:],
				Amount:       amt,
			}, 0)
			if err != nil {
				pbc1.Close()
				t.Fatalf("P2-R15 BuildTransaction blk1(%d): %v", amt, err)
			}
			pBlk1Txs = append(pBlk1Txs, txPB)
		}
		pBlk1 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         1,
					Timestamp:      3000,
					ParentHash:     pbc1.CurrentBlock().Hash().Bytes(),
					WitnessAddress: witness[:],
				},
			},
			Transactions: pBlk1Txs,
		})
		if err := pbc1.InsertBlock(pBlk1); err != nil {
			pbc1.Close()
			t.Fatalf("P2-R15 InsertBlock(1): %v", err)
		}
		pTxBlk2, err := tronapi.BuildTransaction(1, pbc1.CurrentBlock().Hash().Bytes(), 0, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
			OwnerAddress: owner[:],
			ToAddress:    witness[:],
			Amount:       200,
		}, 0)
		if err != nil {
			pbc1.Close()
			t.Fatalf("P2-R15 BuildTransaction blk2: %v", err)
		}
		pBlk2 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         2,
					Timestamp:      6000,
					ParentHash:     pbc1.CurrentBlock().Hash().Bytes(),
					WitnessAddress: witness[:],
				},
			},
			Transactions: []*corepb.Transaction{pTxBlk2},
		})
		if err := pbc1.InsertBlock(pBlk2); err != nil {
			pbc1.Close()
			t.Fatalf("P2-R15 InsertBlock(2): %v", err)
		}
		pRange1, okPR1, err := rawdb.ReadStateTxRange(pbc1.BufferedDB(), 1)
		if err != nil || !okPR1 || pRange1.EndTxNum != 5 {
			pbc1.Close()
			t.Fatalf("P2-R15 ReadStateTxRange(1) = (%+v, %v, %v), want EndTxNum=5", pRange1, okPR1, err)
		}
		pRange2, okPR2, err := rawdb.ReadStateTxRange(pbc1.BufferedDB(), 2)
		if err != nil || !okPR2 || pRange2.EndTxNum != 7 {
			pbc1.Close()
			t.Fatalf("P2-R15 ReadStateTxRange(2) = (%+v, %v, %v), want EndTxNum=7", pRange2, okPR2, err)
		}
		pbc1.Close()
		// Remove hot StateTxRange(1) so block 1's tx range is absent from hot DB while head block 2 stays hot.
		if err := rawdb.DeleteStateTxRange(pDB, 1); err != nil {
			t.Fatalf("P2-R15 DeleteStateTxRange(1): %v", err)
		}
		pbc, err := NewBlockChain(pDB, state.NewDatabase(pDB), &pCfg)
		if err != nil {
			t.Fatalf("P2-R15 reopen NewBlockChain: %v", err)
		}
		defer pbc.Close()
		pb := NewTronBackend(pbc, nil)

		// (a) P2-R15-01: Contextual-only provider (without StateDomainChangeColdTxRange) MUST be
		//     rejected consistently (ArchiveHistoryPrunedError) both unbatched and INSIDE
		//     BeginBatchContext, NEVER returning wrong intra-block balance or invoking ctxFn!
		var ctxOnlyRangeCalls atomic.Int64
		ctxOnlyProvider := &mockColdContextualOnlyTxRangeHistory{
			ctxFn: func(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
				if blockNum == 1 {
					ctxOnlyRangeCalls.Add(1)
					copyRow := *pRange1
					return &copyRow, true, nil
				}
				return nil, false, nil
			},
		}
		if _, hasPlain := any(ctxOnlyProvider).(state.StateDomainChangeColdTxRange); hasPlain {
			t.Fatal("P2-R15-01 test double must NOT implement StateDomainChangeColdTxRange")
		}
		pb.SetStateColdHistory(ctxOnlyProvider)
		if avail, err := pb.archiveStateTxRangeAvailable(1); err != nil || avail {
			t.Fatalf("P2-R15-01 archiveStateTxRangeAvailable(1) = (%v, %v), want (false, nil)", avail, err)
		}
		var prunedErr *ArchiveHistoryPrunedError
		if bal1, err := pb.GetBalanceAtContext(context.Background(), owner, 1); !errors.As(err, &prunedErr) {
			t.Fatalf("P2-R15-01 contextual-only GetBalanceAtContext(1) = (%d, %v), want *ArchiveHistoryPrunedError (never wrong intra-block balance)", bal1, err)
		}
		if code1, err := pb.GetCodeAtContext(context.Background(), codeAddr, 1); !errors.As(err, &prunedErr) {
			t.Fatalf("P2-R15-01 contextual-only GetCodeAtContext(1) = (%x, %v), want *ArchiveHistoryPrunedError", code1, err)
		}
		// Exercise contextual-only rejection INSIDE BeginBatchContext as well (§5.1).
		ctxOnlyBatchCtx, releaseCtxOnlyBatch := pb.BeginBatchContext(context.Background())
		if bal1B, err := pb.GetBalanceAtContext(ctxOnlyBatchCtx, owner, 1); !errors.As(err, &prunedErr) {
			releaseCtxOnlyBatch()
			t.Fatalf("P2-R15-01 batched contextual-only GetBalanceAtContext(1) = (%d, %v), want *ArchiveHistoryPrunedError", bal1B, err)
		}
		if code1B, err := pb.GetCodeAtContext(ctxOnlyBatchCtx, codeAddr, 1); !errors.As(err, &prunedErr) {
			releaseCtxOnlyBatch()
			t.Fatalf("P2-R15-01 batched contextual-only GetCodeAtContext(1) = (%x, %v), want *ArchiveHistoryPrunedError", code1B, err)
		}
		ctxOnlyBatch := archiveBatchFromContext(ctxOnlyBatchCtx)
		if ctxOnlyBatch == nil {
			releaseCtxOnlyBatch()
			t.Fatal("P2-R15-01 batched contextual-only: archiveBatchFromContext returned nil")
		}
		ctxOnlyBatch.mu.Lock()
		ctxOnlyBatchCaptured := ctxOnlyBatch.base != nil && ctxOnlyBatch.base.headNum == 2 && ctxOnlyBatch.refs == 0
		ctxOnlyBatch.mu.Unlock()
		releaseCtxOnlyBatch()
		if !ctxOnlyBatchCaptured {
			t.Fatal("P2-R15-01 batched contextual-only: expected shared batch snapshot to be captured (head=2) and refs released to 0")
		}
		if ctxOnlyRangeCalls.Load() != 0 {
			t.Fatalf("P2-R15-01 contextual-only provider calls = %d, want 0", ctxOnlyRangeCalls.Load())
		}

		// (b) P2-R15-02 (§5.1 tightened): Initial (unprimed) batched request on real Pebble MVCC
		//     fixture with dual-interface cold tx-range provider MUST acquire the shared batch
		//     snapshot, propagate cancellable ctx into the very first archiveStateFromBatch ->
		//     requireArchiveInSession lookup, and release deterministically even on failure!
		var batchPlainCalls atomic.Int64
		batchEntered := make(chan bool, 1)
		releaseCallback := make(chan struct{})
		pb.SetStateColdHistory(&mockColdTxRangeContextHistory{
			plainFn: func(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
				batchPlainCalls.Add(1)
				return nil, false, errors.New("non-contextual StateTxRangeForBlock called on batched request")
			},
			ctxFn: func(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
				if blockNum == 1 {
					select {
					case batchEntered <- (ctx != nil && ctx.Done() != nil):
					default:
					}
					select {
					case <-ctx.Done():
						return nil, false, ctx.Err()
					case <-releaseCallback:
						return nil, false, errors.New("released by test cleanup")
					}
				}
				return nil, false, nil
			},
		})
		bReqCtx, bCancel := context.WithCancel(context.Background())
		batchCtx, releaseBatch := pb.BeginBatchContext(bReqCtx)
		defer releaseBatch()
		batchState := archiveBatchFromContext(batchCtx)
		if batchState == nil {
			t.Fatal("P2-R15-02 archiveBatchFromContext returned nil")
		}
		bErrCh := make(chan error, 1)
		go func() {
			_, callErr := pb.GetCodeAtContext(batchCtx, codeAddr, 1)
			bErrCh <- callErr
		}()
		workerDone := false
		defer func() {
			bCancel()
			close(releaseCallback)
			if !workerDone {
				<-bErrCh
			}
		}()
		select {
		case hasDone := <-batchEntered:
			// Prove the shared batch snapshot has ALREADY been acquired while blocked inside the callback!
			batchState.mu.Lock()
			hasSharedBase := batchState.base != nil && batchState.base.snapshot != nil && batchState.base.headNum == 2
			activeRefs := batchState.refs
			batchState.mu.Unlock()
			if !hasSharedBase || activeRefs < 1 {
				t.Fatalf("P2-R15-02 callback did not run under acquired shared batch snapshot: hasSharedBase=%v refs=%d", hasSharedBase, activeRefs)
			}
			if !hasDone {
				t.Fatal("P2-R15-02 initial batched StateTxRangeForBlockContext received non-cancellable ctx (ctx.Done() == nil)")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("P2-R15-02 timed out waiting for initial batched StateTxRangeForBlockContext(1)")
		}
		bCancel()
		select {
		case gotErr := <-bErrCh:
			workerDone = true
			if !errors.Is(gotErr, context.Canceled) {
				t.Fatalf("P2-R15-02 initial batched GetCodeAtContext after cancel = %v, want context.Canceled", gotErr)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("P2-R15-02 initial batched GetCodeAtContext hung after cancel")
		}
		batchState.mu.Lock()
		postCancelRefs := batchState.refs
		batchState.mu.Unlock()
		if postCancelRefs != 0 {
			t.Fatalf("P2-R15-02 shared batch refs after cancel = %d, want 0", postCancelRefs)
		}
		if batchPlainCalls.Load() != 0 {
			t.Fatalf("P2-R15-02 non-contextual StateTxRangeForBlock calls = %d, want 0", batchPlainCalls.Load())
		}

		// (c) P2-R16-01 & P2-R17-01: Numeric-head (block 2, EndTxNum=7) cold-code lookup when
		//     hot StateTxRange(2) is absent:
		//     - First (P2-R17-01): while hot code is RETAINED, live-head hot-code, EOA, absent-account,
		//       and ordinary EstimateGasAt reads MUST succeed with 0 cold calls!
		//     - Also verify live-head EOA + EstimateGasAt on a HistoryEnabled=false chain with
		//       mockColdGetCodeOnlyHistory succeeds with 0 cold calls!
		//     - Then (P2-R16-01): once hot code is also absent and cold provider implements
		//       StateDomainChangeColdTxRangeContext + StateCodeColdHistory WITHOUT
		//       StateDomainChangeColdTxRange, GetCodeAtContext(2) MUST fail closed with
		//       ContractInfraError ("state tx range unavailable") and 0 calls to GetCode!
		if err := rawdb.DeleteStateTxRange(pDB, 2); err != nil {
			t.Fatalf("P2-R16-01 DeleteStateTxRange(2): %v", err)
		}
		pbc.stateDB = state.NewDatabase(pDB)

		var mixedRangeCalls, mixedCodeCalls atomic.Int64
		mixedProvider := &mockColdContextualOnlyTxRangeAndExactCodeHistory{
			ctxFn: func(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
				if blockNum == 2 {
					mixedRangeCalls.Add(1)
					copyRow := *pRange2
					return &copyRow, true, nil
				}
				return nil, false, nil
			},
			codeFn: func(codeHash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
				mixedCodeCalls.Add(1)
				if codeHash == validCodeHash && txNum == 7 {
					return append([]byte(nil), validCode...), true, nil
				}
				return nil, false, nil
			},
		}
		if _, hasPlain := any(mixedProvider).(state.StateDomainChangeColdTxRange); hasPlain {
			t.Fatal("P2-R16-01 mixedProvider must NOT implement StateDomainChangeColdTxRange")
		}
		pb.SetStateColdHistory(mixedProvider)

		// P2-R17-01 hot-only + EOA + absent-account + EstimateGasAt controls (hot StateCodeKey still present!).
		hotCode, hotErr := pb.GetCodeAtContext(context.Background(), codeAddr, 2)
		if hotErr != nil || !bytes.Equal(hotCode, validCode) {
			t.Fatalf("P2-R17-01 live-head hot-code control GetCodeAtContext(2) = (%x, %v), want (%x, nil)", hotCode, hotErr, validCode)
		}
		eoaCode, eoaErr := pb.GetCodeAtContext(context.Background(), witness, 2)
		if eoaErr != nil || len(eoaCode) != 0 {
			t.Fatalf("P2-R17-01 live-head EOA control GetCodeAtContext(2) = (%x, %v), want (nil, nil)", eoaCode, eoaErr)
		}
		absentAddr := tcommon.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x77}, 20)...))
		absCode, absErr := pb.GetCodeAtContext(context.Background(), absentAddr, 2)
		if absErr != nil || len(absCode) != 0 {
			t.Fatalf("P2-R17-01 live-head absent-account GetCodeAtContext(2) = (%x, %v), want (nil, nil)", absCode, absErr)
		}
		eoaGas, eoaGasErr := pb.EstimateGasAt(&owner, &witness, nil, 1, 2)
		if eoaGasErr != nil || eoaGas != 0 {
			t.Fatalf("P2-R17-01 live-head EOA EstimateGasAt(2) = (%d, %v), want (0, nil)", eoaGas, eoaGasErr)
		}
		if mixedCodeCalls.Load() != 0 || mixedRangeCalls.Load() != 0 {
			t.Fatalf("P2-R17-01 hot-only/EOA controls invoked cold provider: codeCalls=%d rangeCalls=%d, want 0/0",
				mixedCodeCalls.Load(), mixedRangeCalls.Load())
		}

		// P2-R18-01 (§5.1): Install a genuinely eligible dual-interface provider whose
		// contextual range callback fails with errors.New("range offline"). With the hot
		// StateCodeKey intact, ALL hot-only live-head reads (EOA, hot contract, absent
		// account, EstimateGasAt) MUST succeed with ZERO range and ZERO code calls!
		var errDualPlainRangeCalls, errDualCtxRangeCalls, errDualCodeCalls atomic.Int64
		rangeOfflineErr := errors.New("range offline")
		failingRangeDualProvider := &mockColdTxRangeAndCodeHistory{
			plainRangeFn: func(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
				errDualPlainRangeCalls.Add(1)
				return nil, false, errors.New("plain range must not be called")
			},
			ctxRangeFn: func(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
				errDualCtxRangeCalls.Add(1)
				return nil, false, rangeOfflineErr
			},
			codeFn: func(codeHash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
				errDualCodeCalls.Add(1)
				return nil, false, errors.New("code must not be called when hot code present or range offline")
			},
		}
		pb.SetStateColdHistory(failingRangeDualProvider)
		if got, err := pb.GetCodeAtContext(context.Background(), witness, 2); err != nil || len(got) != 0 {
			t.Fatalf("P2-R18-01 dual failing-range EOA GetCodeAtContext(2) = (%x, %v), want (nil, nil)", got, err)
		}
		if got, err := pb.GetCodeAtContext(context.Background(), codeAddr, 2); err != nil || !bytes.Equal(got, validCode) {
			t.Fatalf("P2-R18-01 dual failing-range hot-code GetCodeAtContext(2) = (%x, %v), want (%x, nil)", got, err, validCode)
		}
		if got, err := pb.GetCodeAtContext(context.Background(), absentAddr, 2); err != nil || len(got) != 0 {
			t.Fatalf("P2-R18-01 dual failing-range absent GetCodeAtContext(2) = (%x, %v), want (nil, nil)", got, err)
		}
		if gas, err := pb.EstimateGasAt(&owner, &witness, nil, 1, 2); err != nil || gas != 0 {
			t.Fatalf("P2-R18-01 dual failing-range EOA EstimateGasAt(2) = (%d, %v), want (0, nil)", gas, err)
		}
		if errDualPlainRangeCalls.Load() != 0 || errDualCtxRangeCalls.Load() != 0 || errDualCodeCalls.Load() != 0 {
			t.Fatalf("P2-R18-01 hot-only reads invoked dual provider: plain=%d ctx=%d code=%d, want 0/0/0",
				errDualPlainRangeCalls.Load(), errDualCtxRangeCalls.Load(), errDualCodeCalls.Load())
		}
		// Restore mixedProvider for the HistoryEnabled=false and hot-miss tests below.
		pb.SetStateColdHistory(mixedProvider)

		// P2-R17-01 HistoryEnabled=false + mockColdGetCodeOnlyHistory live-head EOA & EstimateGasAt reproduction.
		noHistKV := rawdb.NewMemoryDatabase()
		noHistCfg := *params.MainnetChainConfig
		noHistCfg.HistoryEnabled = false
		recipient := tcommon.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x88}, 20)...))
		_, _, err = SetupGenesisBlock(noHistKV, &params.Genesis{
			Config:    &noHistCfg,
			Timestamp: 0,
			Accounts: []params.GenesisAccount{
				{Address: witness, Balance: 1_000_000_000},
				{Address: recipient, Balance: 500_000},
			},
			Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
		})
		if err != nil {
			t.Fatalf("P2-R17-01 SetupGenesisBlock(HistoryEnabled=false): %v", err)
		}
		noHistDB := rawdb.WrapKeyValueStore(noHistKV)
		noHistBC, err := NewBlockChain(noHistDB, state.NewDatabase(noHistDB), &noHistCfg)
		if err != nil {
			t.Fatalf("P2-R17-01 NewBlockChain(HistoryEnabled=false): %v", err)
		}
		for n := int64(1); n <= 3; n++ {
			blk := types.NewBlockFromPB(&corepb.Block{
				BlockHeader: &corepb.BlockHeader{
					RawData: &corepb.BlockHeaderRaw{
						Number:         n,
						Timestamp:      n * 3000,
						ParentHash:     noHistBC.CurrentBlock().Hash().Bytes(),
						WitnessAddress: witness[:],
					},
				},
			})
			if err := noHistBC.InsertBlock(blk); err != nil {
				noHistBC.Close()
				t.Fatalf("P2-R17-01 InsertBlock(%d): %v", n, err)
			}
		}
		noHistBackend := NewTronBackend(noHistBC, nil)
		var noHistColdCalls atomic.Int64
		noHistBackend.SetStateColdHistory(&mockColdGetCodeOnlyHistory{
			codeFn: func(codeHash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
				noHistColdCalls.Add(1)
				return nil, false, nil
			},
		})
		nhCode, nhCodeErr := noHistBackend.GetCodeAtContext(context.Background(), recipient, 3)
		if nhCodeErr != nil || len(nhCode) != 0 {
			noHistBC.Close()
			t.Fatalf("P2-R17-01 HistoryEnabled=false GetCodeAtContext(recipient, 3) = (%x, %v), want (nil, nil)", nhCode, nhCodeErr)
		}
		nhGas, nhGasErr := noHistBackend.EstimateGasAt(&witness, &recipient, nil, 1, 3)
		if nhGasErr != nil || nhGas != 0 {
			noHistBC.Close()
			t.Fatalf("P2-R17-01 HistoryEnabled=false EstimateGasAt(3) = (%d, %v), want (0, nil)", nhGas, nhGasErr)
		}
		if noHistColdCalls.Load() != 0 {
			noHistBC.Close()
			t.Fatalf("P2-R17-01 HistoryEnabled=false cold calls = %d, want 0", noHistColdCalls.Load())
		}
		noHistBC.Close()

		// Now remove hot StateCodeKey so cold lookup IS required -> MUST fail closed with 0 GetCode calls!
		if err := pDB.Delete(rawdb.StateCodeKey(validCodeHash)); err != nil {
			t.Fatalf("P2-R16-01 Delete StateCodeKey: %v", err)
		}
		pbc.stateDB = state.NewDatabase(pDB)
		gotMixedCode, mixedErr := pb.GetCodeAtContext(context.Background(), codeAddr, 2)
		var infraErr *tronapi.ContractInfraError
		if !errors.As(mixedErr, &infraErr) || !strings.Contains(mixedErr.Error(), "state tx range unavailable") {
			t.Fatalf("P2-R16-01 numeric-head mixed provider GetCodeAtContext(2) = (%x, %v), want *ContractInfraError with 'state tx range unavailable'", gotMixedCode, mixedErr)
		}
		if mixedCodeCalls.Load() != 0 {
			t.Fatalf("P2-R16-01 mixed provider GetCode calls = %d, want 0 (must never invoke cold code with substituted block number 2)", mixedCodeCalls.Load())
		}
		if mixedRangeCalls.Load() != 0 {
			t.Fatalf("P2-R16-01 contextual-only range calls = %d, want 0", mixedRangeCalls.Load())
		}

		// Control (§5.1 tightened): Dual-interface range provider MUST invoke StateTxRangeForBlockContext
		// (NEVER plain StateTxRangeForBlock, which explicitly fails and increments counter) and resolve cutoff 7.
		var dualPlainRangeCalls, dualCtxRangeCalls, dualCodeCalls atomic.Int64
		var dualCodeCutoff atomic.Uint64
		pb.SetStateColdHistory(&mockColdTxRangeAndCodeHistory{
			plainRangeFn: func(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
				dualPlainRangeCalls.Add(1)
				return nil, false, errors.New("plain StateTxRangeForBlock must not be called when contextual is implemented")
			},
			ctxRangeFn: func(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
				if blockNum == 2 {
					dualCtxRangeCalls.Add(1)
					copyRow := *pRange2
					return &copyRow, true, nil
				}
				return nil, false, nil
			},
			codeFn: func(codeHash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
				dualCodeCalls.Add(1)
				dualCodeCutoff.Store(txNum)
				if codeHash == validCodeHash && txNum == 7 {
					return append([]byte(nil), validCode...), true, nil
				}
				return nil, false, nil
			},
		})
		gotDualCode, dualErr := pb.GetCodeAtContext(context.Background(), codeAddr, 2)
		if dualErr != nil || !bytes.Equal(gotDualCode, validCode) {
			t.Fatalf("P2-R16-01 dual-interface control GetCodeAtContext(2) = (%x, %v), want (%x, nil)", gotDualCode, dualErr, validCode)
		}
		if dualPlainRangeCalls.Load() != 0 || dualCtxRangeCalls.Load() < 1 || dualCodeCalls.Load() != 1 || dualCodeCutoff.Load() != 7 {
			t.Fatalf("P2-R16-01 dual-interface control plainCalls=%d ctxCalls=%d codeCalls=%d cutoff=%d, want 0/>=1/1/7",
				dualPlainRangeCalls.Load(), dualCtxRangeCalls.Load(), dualCodeCalls.Load(), dualCodeCutoff.Load())
		}

		// P2-R18-01 cold-miss fail-closed controls (hot StateCodeKey is deleted; reset stateDB code cache from prior dual-interface control):
		// 1) Dual failing-range provider MUST fail closed with ContractInfraError wrapping rangeOfflineErr and 0 code calls.
		pbc.stateDB = state.NewDatabase(pDB)
		pb.SetStateColdHistory(failingRangeDualProvider)
		errDualPlainRangeCalls.Store(0)
		errDualCtxRangeCalls.Store(0)
		errDualCodeCalls.Store(0)
		if got, err := pb.GetCodeAtContext(context.Background(), codeAddr, 2); !errors.As(err, &infraErr) || !errors.Is(err, rangeOfflineErr) {
			t.Fatalf("P2-R18-01 cold-miss dual failing-range GetCodeAtContext(2) = (%x, %v), want *ContractInfraError wrapping range offline", got, err)
		}
		if errDualPlainRangeCalls.Load() != 0 || errDualCtxRangeCalls.Load() != 1 || errDualCodeCalls.Load() != 0 {
			t.Fatalf("P2-R18-01 cold-miss dual failing-range counts plain=%d ctx=%d code=%d, want 0/1/0",
				errDualPlainRangeCalls.Load(), errDualCtxRangeCalls.Load(), errDualCodeCalls.Load())
		}
		// 2) Cancelled context on cold-miss MUST preserve context.Canceled and invoke 0 code calls.
		cancelCtx, cancelFn := context.WithCancel(context.Background())
		cancelFn()
		if got, err := pb.GetCodeAtContext(cancelCtx, codeAddr, 2); !errors.Is(err, context.Canceled) {
			t.Fatalf("P2-R18-01 cold-miss cancelled ctx = (%x, %v), want context.Canceled", got, err)
		}
		if errDualCodeCalls.Load() != 0 {
			t.Fatalf("P2-R18-01 cold-miss cancelled ctx invoked cold code %d times, want 0", errDualCodeCalls.Load())
		}
		// 3) §7.1: Cancellation *inside* the contextual range callback MUST exercise lazyStateCodeColdHistory's
		// own cancellation checks, propagate context.Canceled (NOT wrap as infra error or call cold code).
		pbc.stateDB = state.NewDatabase(pDB)
		midCtx, midCancel := context.WithCancel(context.Background())
		var midRangeCalls, midCodeCalls atomic.Int64
		pb.SetStateColdHistory(&mockColdTxRangeAndCodeHistory{
			plainRangeFn: func(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
				return nil, false, errors.New("plain range must not be called")
			},
			ctxRangeFn: func(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
				midRangeCalls.Add(1)
				midCancel()
				// Even if the provider returns a valid range row after cancelling ctx,
				// lazyStateCodeColdHistory's post-once ctx.Err() check must stop before GetCode!
				copyRow := *pRange2
				return &copyRow, true, nil
			},
			codeFn: func(codeHash tcommon.Hash, txNum uint64) ([]byte, bool, error) {
				midCodeCalls.Add(1)
				return append([]byte(nil), validCode...), true, nil
			},
		})
		if got, err := pb.GetCodeAtContext(midCtx, codeAddr, 2); !errors.Is(err, context.Canceled) || errors.As(err, &infraErr) {
			t.Fatalf("R20 §7.1 mid-callback cancel GetCodeAtContext(2) = (%x, %v), want plain context.Canceled (not *ContractInfraError)", got, err)
		}
		if midRangeCalls.Load() != 1 || midCodeCalls.Load() != 0 {
			t.Fatalf("R20 §7.1 mid-callback cancel calls: range=%d code=%d, want 1/0", midRangeCalls.Load(), midCodeCalls.Load())
		}
	})
}

// P2-R21-02 + P2-R21-03 + P2-R21-06:
//   - Pending AND durable tx/info/receipt lookups resolve non-canonical unknown-field
//     transactions under their canonical Java hash, return normalized protobuf bytes,
//     and populate canonical info.Id (including GetTransactionInfoByBlockNum).
//   - balanceTraceBlock & blockBalanceIdentifier use CanonicalJavaBlockHash on
//     nonminimal/reordered BlockHeaders (GetBlockBalanceTrace + GetAccountBalance).
//   - GetLogsContext with Filter.BlockHash uses typed isNotFoundError (NOT string matching),
//     propagating untyped storage errors whose text happens to contain "block not found".
func TestTronBackend_Round22CanonicalTxHeaderAndGetLogsNotFound(t *testing.T) {
	const (
		ncTxHex          = "0a087002f80101f00102"
		wantNormTxRawHex = "7002f00102f80101"
		wantNCTxIDHex    = "957d1274e792606da4d0b4fae3cae18fadff6dc379e24532d9618c722d608103"
		ncHdrHex         = "0a093805f80101f0018200"
		wantCanonBlkID   = "0000000000000005767e6585c9f4bc432c5e33fcf4e454cb385bbc3dc4da25b3"
	)

	mem := ethrawdb.NewMemoryDatabase()
	intercept := &auditInterceptKV{Database: mem}
	sdb := state.NewDatabase(intercept)
	owner := testProcessorAddr(1)
	witness := testProcessorAddr(2)
	_, _, err := SetupGenesisBlock(intercept, &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts:  []params.GenesisAccount{{Address: owner, Balance: 50_000_000}},
		Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
	})
	if err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	bc, err := NewBlockChain(intercept, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer bc.Close()
	for n := int64(1); n <= 5; n++ {
		blk := makeSignedBlockForAuditTest(t, n, n*3000, bc.CurrentBlock().Hash(), witness)
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", n, err)
		}
	}

	// Replace block 5's stored body with a block carrying nonminimal/reordered BlockHeader
	// (0a093805f80101f0018200) AND non-canonical tx (0a087002f80101f00102) + compact TransactionInfo
	// (empty Id so canonical ID population is exercised!).
	ncHdrBytes, _ := hex.DecodeString(ncHdrHex)
	var ncHdr corepb.BlockHeader
	if err := proto.Unmarshal(ncHdrBytes, &ncHdr); err != nil {
		t.Fatalf("unmarshal ncHdr: %v", err)
	}
	ncTxBytes, _ := hex.DecodeString(ncTxHex)
	var ncTx corepb.Transaction
	if err := proto.Unmarshal(ncTxBytes, &ncTx); err != nil {
		t.Fatalf("unmarshal ncTx: %v", err)
	}
	ncBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &ncHdr,
		Transactions: []*corepb.Transaction{&ncTx},
	})
	canonBlkHash := tcommon.HexToHash(wantCanonBlkID)
	canonTxHash := tcommon.HexToHash(wantNCTxIDHex)
	if types.CanonicalJavaBlockHash(ncBlock) != canonBlkHash {
		t.Fatalf("CanonicalJavaBlockHash = %x, want %s", types.CanonicalJavaBlockHash(ncBlock), wantCanonBlkID)
	}
	if ncBlock.Hash() == canonBlkHash {
		t.Fatal("expected nonminimal BlockHeader to have distinct Go vs Java hash")
	}

	if err := rawdb.WriteBlock(mem, ncBlock); err != nil {
		t.Fatalf("WriteBlock(ncBlock): %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(mem, 5, []*corepb.TransactionInfo{{
		BlockNumber: 5,
		Fee:         42,
	}}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock(5): %v", err)
	}
	if err := rawdb.WriteBlockBalanceTrace(mem, 5, &contractpb.BlockBalanceTrace{
		BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{
			Number: 5,
			Hash:   canonBlkHash[:],
		},
	}); err != nil {
		t.Fatalf("WriteBlockBalanceTrace(5): %v", err)
	}

	backend := NewTronBackend(bc, nil)

	assertResolvedTx := func(label string) {
		t.Helper()
		gotTx, err := backend.GetTransactionByID(canonTxHash)
		if err != nil || gotTx == nil {
			t.Fatalf("P2-R21-02 %s GetTransactionByID = (%v, %v)", label, gotTx, err)
		}
		gotRaw, _ := proto.Marshal(gotTx.GetRawData())
		if hex.EncodeToString(gotRaw) != wantNormTxRawHex {
			t.Fatalf("P2-R21-02 %s GetTransactionByID raw = %x, want %s", label, gotRaw, wantNormTxRawHex)
		}
		gotInfo, err := backend.GetTransactionInfoByID(canonTxHash)
		if err != nil || gotInfo == nil || !bytes.Equal(gotInfo.GetId(), canonTxHash[:]) || gotInfo.GetFee() != 42 {
			t.Fatalf("P2-R21-02 %s GetTransactionInfoByID = (%+v, %v), want id=%s fee=42", label, gotInfo, err, wantNCTxIDHex)
		}
		rcptInfo, rcptTx, rcptBlk, rcptIdx, _, err := backend.GetTransactionReceiptData(canonTxHash)
		if err != nil || rcptInfo == nil || rcptTx == nil || rcptBlk == nil || rcptIdx != 0 || !bytes.Equal(rcptInfo.GetId(), canonTxHash[:]) {
			t.Fatalf("P2-R21-02 %s GetTransactionReceiptData = (%+v, %+v, idx=%d, err=%v)", label, rcptInfo, rcptTx, rcptIdx, err)
		}
		rcptRaw, _ := proto.Marshal(rcptTx.GetRawData())
		if hex.EncodeToString(rcptRaw) != wantNormTxRawHex {
			t.Fatalf("P2-R21-02 %s GetTransactionReceiptData tx raw = %x, want %s", label, rcptRaw, wantNormTxRawHex)
		}
	}

	// 1a. P2-R21-02 pending tx index path (no durable tx index yet).
	bc.pendingTxIndex.mu.Lock()
	if bc.pendingTxIndex.txBlock == nil {
		bc.pendingTxIndex.txBlock = make(map[tcommon.Hash]uint64)
	}
	bc.pendingTxIndex.txBlock[canonTxHash] = 5
	bc.pendingTxIndex.mu.Unlock()
	assertResolvedTx("pending")

	// 1b. P2-R21-02 durable hot tx index path (removed from pendingTxIndex).
	bc.pendingTxIndex.mu.Lock()
	delete(bc.pendingTxIndex.txBlock, canonTxHash)
	bc.pendingTxIndex.mu.Unlock()
	if err := rawdb.WriteTransactionIndex(mem, canonTxHash[:], 5); err != nil {
		t.Fatalf("WriteTransactionIndex: %v", err)
	}
	assertResolvedTx("durable")

	infosByBlk, err := backend.GetTransactionInfoByBlockNum(5)
	if err != nil || len(infosByBlk) != 1 || !bytes.Equal(infosByBlk[0].GetId(), canonTxHash[:]) {
		t.Fatalf("P2-R21-02 GetTransactionInfoByBlockNum(5) = (%+v, %v), want canonical id %s", infosByBlk, err, wantNCTxIDHex)
	}

	// 2. P2-R21-03: GetBlockBalanceTrace + blockBalanceIdentifier accept canonical Java BlockID
	// (whether stored trace carries canonical Java hash OR rawdb's Go block.Hash()), normalize
	// returned BlockIdentifier.Hash to canonical Java BlockID, and reject non-canonical Go input.
	traceResp, err := backend.GetBlockBalanceTrace(&contractpb.BlockBalanceTrace_BlockIdentifier{
		Number: 5,
		Hash:   canonBlkHash[:],
	})
	if err != nil || traceResp == nil || !bytes.Equal(traceResp.GetBlockIdentifier().GetHash(), canonBlkHash[:]) {
		t.Fatalf("P2-R21-03 GetBlockBalanceTrace(stored canon) = (%+v, %v), want hash %s", traceResp, err, wantCanonBlkID)
	}
	// Also test when rawdb stored Go's ncBlock.Hash() (as produced by BlockChain.InsertBlock):
	// GetBlockBalanceTrace MUST still return canonical Java BlockID in BlockIdentifier.Hash!
	if err := rawdb.WriteBlockBalanceTrace(mem, 5, &contractpb.BlockBalanceTrace{
		BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{
			Number: 5,
			Hash:   ncBlock.Hash().Bytes(),
		},
	}); err != nil {
		t.Fatalf("WriteBlockBalanceTrace(5, go hash): %v", err)
	}
	traceRespGoStored, err := backend.GetBlockBalanceTrace(&contractpb.BlockBalanceTrace_BlockIdentifier{
		Number: 5,
		Hash:   canonBlkHash[:],
	})
	if err != nil || traceRespGoStored == nil || !bytes.Equal(traceRespGoStored.GetBlockIdentifier().GetHash(), canonBlkHash[:]) {
		t.Fatalf("P2-R21-03 GetBlockBalanceTrace(stored go hash) = (%+v, %v), want canonical hash %s", traceRespGoStored, err, wantCanonBlkID)
	}
	if _, err := backend.GetBlockBalanceTrace(&contractpb.BlockBalanceTrace_BlockIdentifier{
		Number: 5,
		Hash:   ncBlock.Hash().Bytes(),
	}); err == nil || !strings.Contains(err.Error(), "number and hash do not match") {
		t.Fatalf("P2-R21-03 GetBlockBalanceTrace(non-canon Go hash) = %v, want mismatch error", err)
	}
	if gotID := blockBalanceIdentifier(ncBlock); gotID == nil || !bytes.Equal(gotID.GetHash(), canonBlkHash[:]) {
		t.Fatalf("P2-R21-03 blockBalanceIdentifier = %+v, want hash %s", gotID, wantCanonBlkID)
	}

	// 3. P2-R21-06: GetLogsContext with Filter.BlockHash returns empty logs ONLY on typed notFoundError,
	// and propagates untyped storage errors whose text happens to contain "block not found".
	missingHash := tcommon.HexToHash("0000000000000099aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if logs, err := backend.GetLogsContext(context.Background(), jsonrpc.LogFilter{BlockHash: &missingHash}); err != nil || len(logs) != 0 {
		t.Fatalf("P2-R21-06 GetLogsContext(missing hash) = (%+v, %v), want ([], nil)", logs, err)
	}
	blk4, err := backend.GetBlockByNumber(4)
	if err != nil || blk4 == nil {
		t.Fatalf("GetBlockByNumber(4): (%v, %v)", blk4, err)
	}
	blk4Hash := blk4.Hash()
	untypedStorageErr := errors.New("storage: block not found in corrupt segment")
	intercept.onGet = func(_ []byte, _ rawdb.PhysicalKeyFamily) error {
		return untypedStorageErr
	}
	defer func() { intercept.onGet = nil }()
	if logs, err := backend.GetLogsContext(context.Background(), jsonrpc.LogFilter{BlockHash: &blk4Hash}); !errors.Is(err, untypedStorageErr) {
		t.Fatalf("P2-R21-06 GetLogsContext(untyped 'block not found' storage err) = (%+v, %v), want %v", logs, err, untypedStorageErr)
	}
}

// P2-R22-02 + P2-R22-03 + P2-R22-04:
//   - Durable success paths verify canonical Java identity and reject ordinary-hash
//     aliases (81cf...) while preserving canonical lookups (957d...) and legacy receipt-only
//     records (no readable block body).
//   - Primary-read and fallback-read storage errors are never masked across durable tx,
//     info, and receipt lookups, and pendingTxIndex.PruneGeneration retries are preserved.
//   - Balance-trace canonicalization propagates canonical-block ReadBlockStrict storage
//     errors and rejects same-height reorg traces (both hashed and headerless) instead of
//     relabeling block B's trace with block A's identifier.
func TestTronBackend_Round23DurableIdentityErrorPropagationAndReorgTrace(t *testing.T) {
	const (
		ncTxHex          = "0a087002f80101f00102"
		wantNormTxRawHex = "7002f00102f80101"
		wantNCTxIDHex    = "957d1274e792606da4d0b4fae3cae18fadff6dc379e24532d9618c722d608103"
		ncHdrHex         = "0a093805f80101f0018200"
		wantCanonBlkID   = "0000000000000005767e6585c9f4bc432c5e33fcf4e454cb385bbc3dc4da25b3"
	)

	mem := ethrawdb.NewMemoryDatabase()
	intercept := &auditInterceptKV{Database: mem}
	sdb := state.NewDatabase(intercept)
	owner := testProcessorAddr(1)
	witness := testProcessorAddr(2)
	_, _, err := SetupGenesisBlock(intercept, &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts:  []params.GenesisAccount{{Address: owner, Balance: 50_000_000}},
		Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
	})
	if err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	bc, err := NewBlockChain(intercept, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer bc.Close()
	for n := int64(1); n <= 5; n++ {
		blk := makeSignedBlockForAuditTest(t, n, n*3000, bc.CurrentBlock().Hash(), witness)
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", n, err)
		}
	}

	// Normal tx in block 4 for transient primary-read error tests.
	normalTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{Timestamp: 4444},
	})
	normalHash := normalTx.Hash()
	blk4WithTx := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 4, Timestamp: 12000, WitnessAddress: witness[:]}},
		Transactions: []*corepb.Transaction{normalTx.Proto()},
	})
	if err := rawdb.WriteBlock(mem, blk4WithTx); err != nil {
		t.Fatalf("WriteBlock(4): %v", err)
	}
	if err := rawdb.WriteTransactionIndex(mem, normalHash[:], 4); err != nil {
		t.Fatalf("WriteTransactionIndex(4): %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(mem, 4, []*corepb.TransactionInfo{{BlockNumber: 4, Fee: 7}}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock(4): %v", err)
	}

	// Non-canonical tx + nonminimal header in block 5, indexed under BOTH ordinary Go hash (81cf...)
	// and canonical Java hash (957d...).
	ncHdrBytes, _ := hex.DecodeString(ncHdrHex)
	var ncHdr corepb.BlockHeader
	if err := proto.Unmarshal(ncHdrBytes, &ncHdr); err != nil {
		t.Fatalf("unmarshal ncHdr: %v", err)
	}
	ncTxBytes, _ := hex.DecodeString(ncTxHex)
	var ncTxPB corepb.Transaction
	if err := proto.Unmarshal(ncTxBytes, &ncTxPB); err != nil {
		t.Fatalf("unmarshal ncTx: %v", err)
	}
	ncTx := types.NewTransactionFromPB(&ncTxPB)
	ordinaryGoHash := ncTx.Hash()
	canonTxHash := tcommon.HexToHash(wantNCTxIDHex)
	if ordinaryGoHash == canonTxHash {
		t.Fatal("expected distinct ordinary Go vs canonical Java tx hashes")
	}
	blk5A := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &ncHdr,
		Transactions: []*corepb.Transaction{&ncTxPB},
	})
	canonBlk5AHash := tcommon.HexToHash(wantCanonBlkID)
	if err := rawdb.WriteBlock(mem, blk5A); err != nil {
		t.Fatalf("WriteBlock(5): %v", err)
	}
	if err := rawdb.WriteTransactionIndex(mem, ordinaryGoHash[:], 5); err != nil {
		t.Fatalf("WriteTransactionIndex(ordinaryGoHash): %v", err)
	}
	if err := rawdb.WriteTransactionIndex(mem, canonTxHash[:], 5); err != nil {
		t.Fatalf("WriteTransactionIndex(canonTxHash): %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(mem, 5, []*corepb.TransactionInfo{{BlockNumber: 5, Fee: 42}}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock(5): %v", err)
	}

	// Legacy receipt-only record (height 3 has no alias for legacyHash) to verify preservation.
	legacyHash := tcommon.HexToHash("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err := rawdb.WriteTransactionInfo(mem, legacyHash[:], &corepb.TransactionInfo{
		Id:          legacyHash[:],
		BlockNumber: 3, // <= head (5); block 3 has no alias for legacyHash
		Fee:         99,
	}); err != nil {
		t.Fatalf("WriteTransactionInfo(legacy): %v", err)
	}

	backend := NewTronBackend(bc, nil)

	// 1. P2-R22-02: Ordinary-hash alias (81cf...) MUST be rejected across tx, info, and receipt
	// lookups (both with compact empty info.Id AND explicit canonical info.Id), while canonical
	// hash (957d...) and legacy receipt-only records succeed.
	for _, infoMode := range []struct {
		name string
		id   []byte
	}{
		{"compact_empty_id", nil},
		{"explicit_canonical_id", canonTxHash[:]},
	} {
		if err := rawdb.WriteTransactionInfosByBlock(mem, 5, []*corepb.TransactionInfo{{
			Id:          infoMode.id,
			BlockNumber: 5,
			Fee:         42,
		}}); err != nil {
			t.Fatalf("WriteTransactionInfosByBlock(%s): %v", infoMode.name, err)
		}
		if got, err := backend.GetTransactionByID(ordinaryGoHash); err == nil || got != nil {
			t.Fatalf("P2-R22-02 [%s] GetTransactionByID(ordinary alias %x) = (%v, %v), want not found", infoMode.name, ordinaryGoHash, got, err)
		}
		if got, blk, _, err := backend.GetTransactionByHash(ordinaryGoHash); err != nil || got != nil || blk != nil {
			t.Fatalf("P2-R22-02 [%s] GetTransactionByHash(ordinary alias %x) = (%v, %v, %v), want (nil, nil, nil)", infoMode.name, ordinaryGoHash, got, blk, err)
		}
		if info, err := backend.GetTransactionInfoByID(ordinaryGoHash); err == nil || info != nil {
			t.Fatalf("P2-R22-02 [%s] GetTransactionInfoByID(ordinary alias %x) = (%+v, %v), want not found", infoMode.name, ordinaryGoHash, info, err)
		}
		if info, tx, blk, _, _, err := backend.GetTransactionReceiptData(ordinaryGoHash); err != nil || info != nil || tx != nil || blk != nil {
			t.Fatalf("P2-R22-02 [%s] GetTransactionReceiptData(ordinary alias %x) = (%+v, %v, %v, %v), want all nil", infoMode.name, ordinaryGoHash, info, tx, blk, err)
		}

		// Canonical Java hash 957d... still resolves with normalized tx + canonical info.Id!
		gotTx, err := backend.GetTransactionByID(canonTxHash)
		if err != nil || gotTx == nil {
			t.Fatalf("P2-R22-02 [%s] GetTransactionByID(canon) = (%v, %v)", infoMode.name, gotTx, err)
		}
		gotRaw, _ := proto.Marshal(gotTx.GetRawData())
		if hex.EncodeToString(gotRaw) != wantNormTxRawHex {
			t.Fatalf("P2-R22-02 [%s] GetTransactionByID(canon) raw = %x, want %s", infoMode.name, gotRaw, wantNormTxRawHex)
		}
		gotInfo, err := backend.GetTransactionInfoByID(canonTxHash)
		if err != nil || gotInfo == nil || !bytes.Equal(gotInfo.GetId(), canonTxHash[:]) {
			t.Fatalf("P2-R22-02 [%s] GetTransactionInfoByID(canon) = (%+v, %v)", infoMode.name, gotInfo, err)
		}
	}
	// Restore compact empty info.Id on block 5.
	if err := rawdb.WriteTransactionInfosByBlock(mem, 5, []*corepb.TransactionInfo{{BlockNumber: 5, Fee: 42}}); err != nil {
		t.Fatalf("restore TransactionInfos(5): %v", err)
	}
	// Legacy receipt-only lookup still succeeds.
	if legInfo, err := backend.GetTransactionInfoByID(legacyHash); err != nil || legInfo == nil || legInfo.GetFee() != 99 || !bytes.Equal(legInfo.GetId(), legacyHash[:]) {
		t.Fatalf("P2-R22-02 legacy receipt GetTransactionInfoByID = (%+v, %v), want fee=99 id=%x", legInfo, err, legacyHash)
	}
	if legInfo, _, _, _, _, err := backend.GetTransactionReceiptData(legacyHash); err != nil || legInfo == nil || legInfo.GetFee() != 99 {
		t.Fatalf("P2-R22-02 legacy receipt GetTransactionReceiptData = (%+v, %v), want fee=99", legInfo, err)
	}

	// 2a. P2-R22-03: Transient primary-read storage error on 1st tx-index read MUST propagate
	// across GetTransactionByID, GetTransactionInfoByID, and GetTransactionReceiptData (never masked).
	primaryErr := errors.New("injected transient primary tx-index read error")
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"GetTransactionByID", func() error { _, err := backend.GetTransactionByID(normalHash); return err }},
		{"GetTransactionInfoByID", func() error { _, err := backend.GetTransactionInfoByID(normalHash); return err }},
		{"GetTransactionReceiptData", func() error { _, _, _, _, _, err := backend.GetTransactionReceiptData(normalHash); return err }},
	} {
		var txIdxReads atomic.Int64
		intercept.onGet = func(_ []byte, fam rawdb.PhysicalKeyFamily) error {
			if fam == rawdb.PhysicalKeyFamilyTransactionIndex && txIdxReads.Add(1) == 1 {
				return primaryErr
			}
			return nil
		}
		if err := tc.call(); !errors.Is(err, primaryErr) {
			intercept.onGet = nil
			t.Fatalf("P2-R22-03 transient primary %s err = %v, want %v", tc.name, err, primaryErr)
		}
		intercept.onGet = nil
	}

	// 2b. P2-R22-03: Fallback-read storage errors (idxErr, blkErr, infoErr) on canonical recovery
	// MUST propagate instead of returning a clean miss or stale error.
	// Rawdb now understands both hashes on the first read. Point the
	// canonical ID at the wrong readable block to force identity recovery,
	// then fail each actual second read in turn.
	if err := rawdb.WriteTransactionIndex(mem, canonTxHash[:], 4); err != nil {
		t.Fatal(err)
	}
	fallbackIdxErr := errors.New("injected fallback tx-index error")
	fallbackBlkErr := errors.New("injected fallback block-body error")
	fallbackInfoErr := errors.New("injected fallback tx-info error")
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"GetTransactionByID", func() error { _, err := backend.GetTransactionByID(canonTxHash); return err }},
		{"GetTransactionInfoByID", func() error { _, err := backend.GetTransactionInfoByID(canonTxHash); return err }},
		{"GetTransactionReceiptData", func() error { _, _, _, _, _, err := backend.GetTransactionReceiptData(canonTxHash); return err }},
	} {
		var idxReads atomic.Int64
		intercept.onGet = func(_ []byte, fam rawdb.PhysicalKeyFamily) error {
			if fam == rawdb.PhysicalKeyFamilyTransactionIndex && idxReads.Add(1) == 2 {
				return fallbackIdxErr
			}
			return nil
		}
		if err := tc.call(); !errors.Is(err, fallbackIdxErr) {
			intercept.onGet = nil
			t.Fatalf("P2-R22-03 fallback idxErr %s = %v, want %v", tc.name, err, fallbackIdxErr)
		}
		intercept.onGet = nil

		var blkReads atomic.Int64
		intercept.onGet = func(_ []byte, fam rawdb.PhysicalKeyFamily) error {
			if fam == rawdb.PhysicalKeyFamilyBlockBody && blkReads.Add(1) == 2 {
				return fallbackBlkErr
			}
			return nil
		}
		if err := tc.call(); !errors.Is(err, fallbackBlkErr) {
			intercept.onGet = nil
			t.Fatalf("P2-R22-03 fallback blkErr %s = %v, want %v", tc.name, err, fallbackBlkErr)
		}
		intercept.onGet = nil
	}
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"GetTransactionInfoByID", func() error { _, err := backend.GetTransactionInfoByID(canonTxHash); return err }},
		{"GetTransactionReceiptData", func() error { _, _, _, _, _, err := backend.GetTransactionReceiptData(canonTxHash); return err }},
	} {
		var retReads atomic.Int64
		intercept.onGet = func(key []byte, _ rawdb.PhysicalKeyFamily) error {
			if bytes.HasPrefix(key, []byte("tib-")) && retReads.Add(1) == 2 {
				return fallbackInfoErr
			}
			return nil
		}
		if err := tc.call(); !errors.Is(err, fallbackInfoErr) {
			intercept.onGet = nil
			t.Fatalf("P2-R22-03 fallback infoErr %s = %v, want %v", tc.name, err, fallbackInfoErr)
		}
		intercept.onGet = nil
	}

	// 2c. P2-R22-03: PruneGeneration retry remains intact for canonical non-canonical txs!
	if err := mem.Delete(append([]byte("tx-"), canonTxHash[:]...)); err != nil {
		t.Fatalf("Delete tx-index(canon): %v", err)
	}
	var hookFired atomic.Int64
	backend.beforePendingTxLookupHook = func() {
		if hookFired.Add(1) == 1 {
			_ = rawdb.WriteTransactionIndex(mem, canonTxHash[:], 5)
			bc.pendingTxIndex.BumpPruneGeneration()
		}
	}
	if gotTx, err := backend.GetTransactionByID(canonTxHash); err != nil || gotTx == nil {
		t.Fatalf("P2-R22-03 PruneGeneration retry GetTransactionByID = (%v, %v)", gotTx, err)
	}
	if err := mem.Delete(append([]byte("tx-"), canonTxHash[:]...)); err != nil {
		t.Fatalf("Delete tx-index(canon) 2: %v", err)
	}
	hookFired.Store(0)
	if gotInfo, err := backend.GetTransactionInfoByID(canonTxHash); err != nil || gotInfo == nil || !bytes.Equal(gotInfo.GetId(), canonTxHash[:]) {
		t.Fatalf("P2-R22-03 PruneGeneration retry GetTransactionInfoByID = (%+v, %v)", gotInfo, err)
	}
	if err := mem.Delete(append([]byte("tx-"), canonTxHash[:]...)); err != nil {
		t.Fatalf("Delete tx-index(canon) 3: %v", err)
	}
	hookFired.Store(0)
	if gotInfo, gotTx, _, _, _, err := backend.GetTransactionReceiptData(canonTxHash); err != nil || gotInfo == nil || gotTx == nil || !bytes.Equal(gotInfo.GetId(), canonTxHash[:]) {
		t.Fatalf("P2-R22-03 PruneGeneration retry GetTransactionReceiptData = (%+v, %v, %v)", gotInfo, gotTx, err)
	}
	backend.beforePendingTxLookupHook = nil

	// 3a. P2-R22-04: Canonical-block ReadBlockStrict storage failure inside rawdb's
	// validateBlockBalanceTraceCanonicalHash MUST propagate (never swallowed even when
	// trace.BlockIdentifier matches block A's canonical Java ID!).
	if err := rawdb.WriteBlockBalanceTrace(mem, 5, &contractpb.BlockBalanceTrace{
		BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{
			Number: 5,
			Hash:   canonBlk5AHash[:],
		},
	}); err != nil {
		t.Fatalf("WriteBlockBalanceTrace(5A canon): %v", err)
	}
	traceBlkErr := errors.New("injected canonical-block read error during balance trace validation")
	var traceBlkReads atomic.Int64
	intercept.onGet = func(_ []byte, fam rawdb.PhysicalKeyFamily) error {
		if fam == rawdb.PhysicalKeyFamilyBlockBody && traceBlkReads.Add(1) == 2 {
			return traceBlkErr
		}
		return nil
	}
	if got, err := backend.GetBlockBalanceTrace(&contractpb.BlockBalanceTrace_BlockIdentifier{
		Number: 5,
		Hash:   canonBlk5AHash[:],
	}); !errors.Is(err, traceBlkErr) || got != nil {
		intercept.onGet = nil
		t.Fatalf("P2-R22-04 balance trace canonical-block read err = (%+v, %v), want %v", got, err, traceBlkErr)
	}
	intercept.onGet = nil

	// 3b. P2-R22-04: Same-height reorg from Block A -> Block B between balanceTraceBlock
	// and ReadBlockBalanceTraceStrict MUST reject Block B's trace (both with Block B's hash
	// AND with an empty headerless hash) instead of relabeling Block B's operations as Block A!
	blk5B := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         5,
				Timestamp:      99999,
				WitnessAddress: witness[:],
			},
		},
	})
	if blk5B.Hash() == blk5A.Hash() || blk5B.Hash() == canonBlk5AHash {
		t.Fatal("expected distinct block B hash at height 5")
	}
	for _, tc := range []struct {
		name      string
		traceHash []byte
	}{
		{"reorg_hashed_trace_B", blk5B.Hash().Bytes()},
		{"reorg_headerless_trace_B", nil},
	} {
		// Restore Block A before each reorg test.
		if err := rawdb.WriteBlock(mem, blk5A); err != nil {
			t.Fatalf("restore blk5A: %v", err)
		}
		if err := rawdb.WriteBlockBalanceTrace(mem, 5, &contractpb.BlockBalanceTrace{
			BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{
				Number: 5,
				Hash:   blk5A.Hash().Bytes(),
			},
		}); err != nil {
			t.Fatalf("restore trace 5A: %v", err)
		}
		var reorgDone atomic.Bool
		intercept.onGet = func(key []byte, _ rawdb.PhysicalKeyFamily) error {
			if bytes.HasPrefix(key, []byte("btrace-")) && reorgDone.CompareAndSwap(false, true) {
				// Simulate same-height reorg A -> B right before ReadBlockBalanceTraceStrict reads btrace-5!
				if err := rawdb.WriteBlock(mem, blk5B); err != nil {
					return err
				}
				if err := rawdb.WriteBlockBalanceTrace(mem, 5, &contractpb.BlockBalanceTrace{
					BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{
						Number: 5,
						Hash:   tc.traceHash,
					},
					TransactionBalanceTrace: []*contractpb.TransactionBalanceTrace{{
						TransactionIdentifier: bytes.Repeat([]byte{0xbb}, 32),
					}},
				}); err != nil {
					return err
				}
			}
			return nil
		}
		got, err := backend.GetBlockBalanceTrace(&contractpb.BlockBalanceTrace_BlockIdentifier{
			Number: 5,
			Hash:   canonBlk5AHash[:],
		})
		intercept.onGet = nil
		if err == nil || got != nil || !strings.Contains(err.Error(), "number and hash do not match") {
			t.Fatalf("P2-R22-04 [%s] GetBlockBalanceTrace across reorg = (%+v, %v), want mismatch rejection (never relabel B as A)", tc.name, got, err)
		}
	}
}

type round24ColdChainIndex struct {
	txs       map[tcommon.Hash]uint64
	positions map[tcommon.Hash]rawdb.ChainIndexTxLookup
}

func (f *round24ColdChainIndex) BlockNumberByHash(tcommon.Hash) (uint64, bool, error) {
	return 0, false, nil
}
func (f *round24ColdChainIndex) TransactionBlockNumberByHash(h tcommon.Hash) (uint64, bool, error) {
	n, ok := f.txs[h]
	return n, ok, nil
}
func (f *round24ColdChainIndex) TransactionIndexByHash(h tcommon.Hash) (rawdb.ChainIndexTxLookup, bool, error) {
	loc, ok := f.positions[h]
	return loc, ok, nil
}

// P2-R23-01 + P2-R23-02 + P2-R23-03:
//   - Receipt-only legacy hits consult strict tx-index first when BlockNumber == 0
//     (rejecting ordinary-hash alias 81cf... -> block 5, rejecting inconsistent nonzero
//     receipt heights, propagating idx/block errors, and preserving missing-block legacy
//     receipts).
//   - Corrupt explicit receipt IDs (0xee...) in tib-* MUST propagate on BOTH ordinary-alias
//     (81cf...) and canonical (957d...) queries instead of being masked as a clean miss.
//   - Cold transaction-position mismatches MUST propagate for ordinary txs at the wrong
//     slot (Block 7 [T1, T2], cold pos (7, 1) for T1) and for non-canonical txs at the wrong
//     slot, while recovering ONLY when the exact recorded cold slot holds the matching
//     non-canonical tx under its canonical Java hash.
func TestTronBackend_Round24ReceiptAliasCorruptIDAndColdPosition(t *testing.T) {
	const (
		ncTxHex          = "0a087002f80101f00102"
		wantNormTxRawHex = "7002f00102f80101"
		wantNCTxIDHex    = "957d1274e792606da4d0b4fae3cae18fadff6dc379e24532d9618c722d608103"
	)

	mem := ethrawdb.NewMemoryDatabase()
	intercept := &auditInterceptKV{Database: mem}
	sdb := state.NewDatabase(intercept)
	owner := testProcessorAddr(1)
	witness := testProcessorAddr(2)
	_, _, err := SetupGenesisBlock(intercept, &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts:  []params.GenesisAccount{{Address: owner, Balance: 50_000_000}},
		Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
	})
	if err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	bc, err := NewBlockChain(intercept, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer bc.Close()
	for n := int64(1); n <= 7; n++ {
		blk := makeSignedBlockForAuditTest(t, n, n*3000, bc.CurrentBlock().Hash(), witness)
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", n, err)
		}
	}

	ncTxBytes, _ := hex.DecodeString(ncTxHex)
	var ncTxPB corepb.Transaction
	if err := proto.Unmarshal(ncTxBytes, &ncTxPB); err != nil {
		t.Fatalf("unmarshal ncTx: %v", err)
	}
	ordinaryGoHash := types.NewTransactionFromPB(&ncTxPB).Hash()
	canonTxHash := tcommon.HexToHash(wantNCTxIDHex)

	blk5 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 5, Timestamp: 15000, WitnessAddress: witness[:]},
		},
		Transactions: []*corepb.Transaction{&ncTxPB},
	})
	if err := rawdb.WriteBlock(mem, blk5); err != nil {
		t.Fatalf("WriteBlock(5): %v", err)
	}
	if err := rawdb.WriteTransactionIndex(mem, ordinaryGoHash[:], 5); err != nil {
		t.Fatalf("WriteTransactionIndex(ordinaryGoHash): %v", err)
	}
	if err := rawdb.WriteTransactionIndex(mem, canonTxHash[:], 5); err != nil {
		t.Fatalf("WriteTransactionIndex(canonTxHash): %v", err)
	}

	backend := NewTronBackend(bc, nil)

	// 1. P2-R23-01: Legacy receipt-only ti-81cf with BlockNumber == 0 + hot tx-81cf -> 5 + absent tib-5
	// MUST inspect indexed block 5 (NOT genesis!) and reject ordinary alias 81cf...
	var tib5Key [len("tib-") + 8]byte
	copy(tib5Key[:], "tib-")
	binary.BigEndian.PutUint64(tib5Key[4:], 5)
	_ = mem.Delete(tib5Key[:])
	if err := rawdb.WriteTransactionInfo(mem, ordinaryGoHash[:], &corepb.TransactionInfo{
		Id:          ordinaryGoHash[:],
		BlockNumber: 0,
		Fee:         99,
	}); err != nil {
		t.Fatalf("WriteTransactionInfo(81cf, block=0): %v", err)
	}
	if got, err := backend.GetTransactionInfoByID(ordinaryGoHash); err == nil || got != nil {
		t.Fatalf("P2-R23-01 legacy ti-81cf (BlockNumber=0, indexed->5) GetTransactionInfoByID = (%+v, %v), want not found", got, err)
	}
	if got, tx, blk, _, _, err := backend.GetTransactionReceiptData(ordinaryGoHash); err != nil || got != nil || tx != nil || blk != nil {
		t.Fatalf("P2-R23-01 legacy ti-81cf (BlockNumber=0, indexed->5) GetTransactionReceiptData = (%+v, %v, %v, %v), want all nil", got, tx, blk, err)
	}

	// Inconsistent nonzero receipt height (legacy ti BlockNumber=4 vs tx-index -> 5) MUST surface error.
	if err := rawdb.WriteTransactionInfo(mem, canonTxHash[:], &corepb.TransactionInfo{
		Id:          canonTxHash[:],
		BlockNumber: 4,
		Fee:         77,
	}); err != nil {
		t.Fatalf("WriteTransactionInfo(957d, block=4): %v", err)
	}
	if got, err := backend.GetTransactionInfoByID(canonTxHash); err == nil || got != nil || !strings.Contains(err.Error(), "does not match indexed block 5") {
		t.Fatalf("P2-R23-01 inconsistent nonzero legacy height = (%+v, %v), want indexed-block mismatch error", got, err)
	}
	_ = mem.Delete(append([]byte("ti-"), ordinaryGoHash[:]...))
	_ = mem.Delete(append([]byte("ti-"), canonTxHash[:]...))

	// Genuinely missing-block legacy receipt (block 2 deleted from DB, no tx-index, BlockNumber=2 <= head)
	// MUST still be preserved!
	var blk2Key [len("b-") + 8]byte
	copy(blk2Key[:], "b-")
	binary.BigEndian.PutUint64(blk2Key[2:], 2)
	if err := mem.Delete(blk2Key[:]); err != nil {
		t.Fatalf("delete block 2 body: %v", err)
	}
	missingBlkLegacyHash := tcommon.HexToHash("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	if err := rawdb.WriteTransactionInfo(mem, missingBlkLegacyHash[:], &corepb.TransactionInfo{
		Id:          missingBlkLegacyHash[:],
		BlockNumber: 2,
		Fee:         123,
	}); err != nil {
		t.Fatalf("WriteTransactionInfo(missing-block legacy): %v", err)
	}
	if got, err := backend.GetTransactionInfoByID(missingBlkLegacyHash); err != nil || got == nil || got.GetFee() != 123 {
		t.Fatalf("P2-R23-01 missing-block legacy receipt GetTransactionInfoByID = (%+v, %v), want fee=123", got, err)
	}

	// 2. P2-R23-02: Corrupt explicit receipt ID (0xee...) in tib-5 MUST surface corruption error
	// on BOTH ordinary-hash query (81cf...) AND canonical-hash query (957d...), never clean miss!
	corruptID := bytes.Repeat([]byte{0xee}, 32)
	if err := rawdb.WriteTransactionInfosByBlock(mem, 5, []*corepb.TransactionInfo{{
		Id:          corruptID,
		BlockNumber: 5,
		Fee:         42,
	}}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock(5, corrupt 0xee): %v", err)
	}
	for _, tc := range []struct {
		name string
		hash tcommon.Hash
	}{
		{"ordinary_alias_81cf", ordinaryGoHash},
		{"canonical_957d", canonTxHash},
	} {
		if info, err := backend.GetTransactionInfoByID(tc.hash); err == nil || info != nil || !strings.Contains(err.Error(), "does not match canonical tx") {
			t.Fatalf("P2-R23-02 [%s] GetTransactionInfoByID(corrupt 0xee) = (%+v, %v), want canonical tx mismatch error", tc.name, info, err)
		}
		if info, _, _, _, _, err := backend.GetTransactionReceiptData(tc.hash); err == nil || info != nil || !strings.Contains(err.Error(), "does not match canonical tx") {
			t.Fatalf("P2-R23-02 [%s] GetTransactionReceiptData(corrupt 0xee) = (%+v, %v), want canonical tx mismatch error", tc.name, info, err)
		}
	}

	// 3. P2-R23-03: Cold transaction-position mismatches MUST fail closed when the exact recorded
	// cold slot does not match (both ordinary T1 at wrong slot 1 AND non-canonical 957d at wrong
	// slot 0), while succeeding ONLY when the exact recorded cold slot holds the matching
	// non-canonical tx under its canonical Java hash!
	tx1PB := &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 7101, Expiration: 8101, Data: []byte{0x11}}}
	tx2PB := &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 7102, Expiration: 8102, Data: []byte{0x12}}}
	tx1Hash := types.NewTransactionFromPB(tx1PB).Hash()
	blk7 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 7, Timestamp: 21000, WitnessAddress: witness[:]},
		},
		Transactions: []*corepb.Transaction{tx1PB, tx2PB, proto.Clone(&ncTxPB).(*corepb.Transaction)},
	})
	if err := rawdb.WriteBlock(mem, blk7); err != nil {
		t.Fatalf("WriteBlock(7): %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(mem, 7, []*corepb.TransactionInfo{
		{Fee: 100, BlockNumber: 7, BlockTimeStamp: 21000},
		{Fee: 200, BlockNumber: 7, BlockTimeStamp: 21000},
		{Fee: 300, BlockNumber: 7, BlockTimeStamp: 21000},
	}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock(7): %v", err)
	}
	// Remove hot tx-index for canonTxHash so cold chainIndex is consulted!
	_ = mem.Delete(append([]byte("tx-"), canonTxHash[:]...))

	coldIdx := &round24ColdChainIndex{
		txs: map[tcommon.Hash]uint64{
			tx1Hash:     7,
			canonTxHash: 7,
		},
		positions: map[tcommon.Hash]rawdb.ChainIndexTxLookup{
			tx1Hash:     {BlockNum: 7, TxIndex: 1}, // WRONG slot: T1 is at 0, slot 1 is T2!
			canonTxHash: {BlockNum: 7, TxIndex: 0}, // WRONG slot: ncTx is at 2, slot 0 is T1!
		},
	}
	bc.chaindb.SetChainIndexReader(coldIdx)
	defer bc.chaindb.SetChainIndexReader(nil)

	// (a) Ordinary T1 with mismatched cold position (7, 1) MUST fail (never scan block 7 and return fee 100)!
	if info, err := backend.GetTransactionInfoByID(tx1Hash); err == nil || info != nil || !strings.Contains(err.Error(), "cold transaction index position") {
		t.Fatalf("P2-R23-03 ordinary T1 wrong cold pos (7,1) GetTransactionInfoByID = (%+v, %v), want cold position error", info, err)
	}
	if info, _, _, _, _, err := backend.GetTransactionReceiptData(tx1Hash); err == nil || info != nil || !strings.Contains(err.Error(), "cold transaction index position") {
		t.Fatalf("P2-R23-03 ordinary T1 wrong cold pos (7,1) GetTransactionReceiptData = (%+v, %v), want cold position error", info, err)
	}

	// (b) Non-canonical 957d with mismatched cold position (7, 0) MUST ALSO fail!
	if info, err := backend.GetTransactionInfoByID(canonTxHash); err == nil || info != nil || !strings.Contains(err.Error(), "cold transaction index position") {
		t.Fatalf("P2-R23-03 non-canon 957d wrong cold pos (7,0) GetTransactionInfoByID = (%+v, %v), want cold position error", info, err)
	}

	// (c) Non-canonical 957d with EXACT matching cold position (7, 2) MUST succeed with fee 300,
	// normalized tx raw 7002f00102f80101, and canonical info.Id == 957d...!
	coldIdx.positions[canonTxHash] = rawdb.ChainIndexTxLookup{BlockNum: 7, TxIndex: 2}
	infoExact, err := backend.GetTransactionInfoByID(canonTxHash)
	if err != nil || infoExact == nil || infoExact.GetFee() != 300 || !bytes.Equal(infoExact.GetId(), canonTxHash[:]) {
		t.Fatalf("P2-R23-03 non-canon 957d exact cold pos (7,2) GetTransactionInfoByID = (%+v, %v), want fee=300 id=%s", infoExact, err, wantNCTxIDHex)
	}
	rcptInfo, rcptTx, _, rcptIdx, _, err := backend.GetTransactionReceiptData(canonTxHash)
	if err != nil || rcptInfo == nil || rcptTx == nil || rcptIdx != 2 || rcptInfo.GetFee() != 300 || !bytes.Equal(rcptInfo.GetId(), canonTxHash[:]) {
		t.Fatalf("P2-R23-03 non-canon 957d exact cold pos (7,2) GetTransactionReceiptData = (%+v, %v, idx=%d, err=%v)", rcptInfo, rcptTx, rcptIdx, err)
	}
	gotRaw, _ := proto.Marshal(rcptTx.GetRawData())
	if hex.EncodeToString(gotRaw) != wantNormTxRawHex {
		t.Fatalf("P2-R23-03 exact cold pos normalized tx raw = %x, want %s", gotRaw, wantNormTxRawHex)
	}
}

func TestTronBackend_MixedAlternateReceiptIDsConsistentAcrossReaders(t *testing.T) {
	const (
		ncTx0Hex = "0a087002f80101f00102"
		ncTx1Hex = "0a087003f80101f00102"
	)

	mem := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(mem)
	owner := testProcessorAddr(1)
	witness := testProcessorAddr(2)
	_, _, err := SetupGenesisBlock(mem, &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts:  []params.GenesisAccount{{Address: owner, Balance: 50_000_000}},
		Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
	})
	if err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	bc, err := NewBlockChain(mem, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer bc.Close()
	for n := int64(1); n <= 3; n++ {
		blk := makeSignedBlockForAuditTest(t, n, n*3000, bc.CurrentBlock().Hash(), witness)
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", n, err)
		}
	}

	b0, _ := hex.DecodeString(ncTx0Hex)
	b1, _ := hex.DecodeString(ncTx1Hex)
	var pb0, pb1 corepb.Transaction
	if err := proto.Unmarshal(b0, &pb0); err != nil {
		t.Fatal(err)
	}
	if err := proto.Unmarshal(b1, &pb1); err != nil {
		t.Fatal(err)
	}
	tx0 := types.NewTransactionFromPB(&pb0)
	tx1 := types.NewTransactionFromPB(&pb1)
	canon0 := types.CanonicalJavaTransactionHash(tx0)
	canon1 := types.CanonicalJavaTransactionHash(tx1)
	if tx0.Hash() == canon0 || tx1.Hash() == canon1 {
		t.Fatal("expected distinct ordinary and canonical tx hashes")
	}

	blk2 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         2,
				Timestamp:      6000,
				ParentHash:     bc.GetBlockByNumber(1).Hash().Bytes(),
				WitnessAddress: witness[:],
			},
		},
		Transactions: []*corepb.Transaction{&pb0, &pb1},
	})
	if err := rawdb.WriteBlock(mem, blk2); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteTransactionLocation(mem, canon0[:], 2, 0); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteTransactionLocation(mem, tx0.Hash().Bytes(), 2, 0); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteTransactionLocation(mem, canon1[:], 2, 1); err != nil {
		t.Fatal(err)
	}
	// Mixed explicit receipt IDs: T0 uses wire tx0.Hash(), T1 uses canonical canon1.
	logAddr := bytes.Repeat([]byte{0x41}, 21)
	if err := rawdb.WriteTransactionInfosByBlock(mem, 2, []*corepb.TransactionInfo{
		{
			Id:             tx0.Hash().Bytes(),
			BlockNumber:    2,
			BlockTimeStamp: 6000,
			Fee:            111,
			Log: []*corepb.TransactionInfo_Log{{
				Address: logAddr,
				Topics:  [][]byte{bytes.Repeat([]byte{0x55}, 32)},
				Data:    []byte{0x01, 0x02},
			}},
		},
		{
			Id:             canon1.Bytes(),
			BlockNumber:    2,
			BlockTimeStamp: 6000,
			Fee:            222,
		},
	}); err != nil {
		t.Fatal(err)
	}

	backend := NewTronBackend(bc, nil)

	// 1. Block receipt query accepts mixed IDs and normalizes both to canonical Java IDs.
	blockInfos, err := backend.GetTransactionInfoByBlockNum(2)
	if err != nil || len(blockInfos) != 2 {
		t.Fatalf("GetTransactionInfoByBlockNum(2) = (%+v, %v)", blockInfos, err)
	}
	if !bytes.Equal(blockInfos[0].GetId(), canon0[:]) || !bytes.Equal(blockInfos[1].GetId(), canon1[:]) {
		t.Fatalf("blockInfos IDs = (%x, %x), want (%x, %x)", blockInfos[0].GetId(), blockInfos[1].GetId(), canon0, canon1)
	}

	// 2. Canonical single-tx query returns normalized canonical info.Id, while ordinary wire-hash query misses cleanly.
	info0, err := backend.GetTransactionInfoByID(canon0)
	if err != nil || info0 == nil || !bytes.Equal(info0.GetId(), canon0[:]) || info0.GetFee() != 111 {
		t.Fatalf("GetTransactionInfoByID(canon0) = (%+v, %v), want fee=111 id=%x", info0, err, canon0)
	}
	if aliasInfo, aliasErr := backend.GetTransactionInfoByID(tx0.Hash()); aliasErr == nil || aliasInfo != nil || aliasErr.Error() != "transaction info not found" {
		t.Fatalf("GetTransactionInfoByID(ordinary Go hash) = (%+v, %v), want transaction info not found", aliasInfo, aliasErr)
	}

	// 3. Hot log query accepts mixed IDs and emits canonical TransactionHash.
	from, to := uint64(2), uint64(2)
	logs, err := backend.GetLogs(jsonrpc.LogFilter{FromBlock: &from, ToBlock: &to})
	if err != nil || len(logs) != 1 || !strings.EqualFold(logs[0].TransactionHash, "0x"+canon0.Hex()) {
		t.Fatalf("GetLogs(2..2) = (%+v, %v), want 1 log with TransactionHash=0x%s", logs, err, canon0.Hex())
	}
}
