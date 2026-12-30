package jsonrpc_test

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm/tracers"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func wantRPCError(t *testing.T, h http.Handler, method string, params []any, code int, message string) {
	t.Helper()
	resp := postParityRPC(t, h, method, params)
	e, ok := resp["error"].(map[string]any)
	if !ok || e["code"] != float64(code) || message != "" && e["message"] != message {
		t.Fatalf("%s %v: got %v, want %d %q", method, params, resp, code, message)
	}
}

func TestRequiredArgumentsAndSelectorErrors(t *testing.T) {
	s := jsonrpc.NewServer(&stubBackend{}, 0)
	defer s.Stop()
	h := s.Handler()
	hash := freezeBlockHashHex()
	for _, tc := range []struct {
		method string
		params []any
	}{
		{"eth_getBlockByNumber", []any{nil, false}}, {"eth_getBlockByNumber", []any{"", false}}, {"eth_getBlockByNumber", []any{"0x1", nil}}, {"eth_getBlockByHash", []any{hash, nil}},
		{"eth_getBlockReceipts", []any{nil}}, {"debug_traceBlockByNumber", []any{nil}}, {"trace_block", []any{nil}}, {"eth_getBalance", []any{freezeAccountHex, ""}},
		{"eth_getTransactionByBlockNumberAndIndex", []any{"latest", "1"}}, {"eth_getTransactionByBlockHashAndIndex", []any{hash, "1"}},
		{"eth_getBlockByHash", []any{"0x12", false}}, {"eth_getUncleByBlockHashAndIndex", []any{"0x12", "0x1"}},
		{"eth_getTransactionByBlockHashAndIndex", []any{"0x12", "0x1"}}, {"trace_replayTransaction", []any{"0x12", []string{"trace"}}},
	} {
		wantRPCError(t, h, tc.method, tc.params, -32602, "")
	}
	for _, method := range []string{"eth_getBlockTransactionCountByHash", "eth_getUncleCountByBlockHash", "eth_getTransactionByHash", "eth_getTransactionReceipt", "debug_traceTransaction", "debug_traceBlockByHash", "trace_transaction", "ots_getTransactionError", "ots_traceTransaction", "ots_getInternalOperations", "ots_getBlockDetailsByHash"} {
		wantRPCError(t, h, method, []any{strings.Repeat("z", 64)}, -32602, "")
	}
	for _, slot := range []string{"xyz", "0xzz", strings.Repeat("0", 65)} {
		wantRPCError(t, h, "eth_getStorageAt", []any{freezeAccountHex, slot}, -32602, "invalid storage key value")
	}
	wantRPCError(t, h, "web3_sha3", []any{"0xz"}, -32602, "invalid input value")
	for _, method := range []string{"eth_newFilter", "eth_getLogs"} {
		wantRPCError(t, h, method, []any{map[string]any{"blockHash": hash}}, -32602, "invalid blockHash")
		for _, tag := range []string{"pending", "safe"} {
			wantRPCError(t, h, method, []any{map[string]any{"fromBlock": tag}}, -32602, "TAG "+tag+" not supported")
		}
	}
	for _, tag := range []string{"pending", "safe"} {
		wantRPCError(t, h, "eth_getBlockByNumber", []any{tag, false}, -32602, "TAG "+tag+" not supported")
		wantRPCError(t, h, "eth_getBalance", []any{freezeAccountHex, tag}, -32602, "TAG "+tag+" not supported")
	}
	if got := postParityRPC(t, h, "eth_getTransactionCount", []any{freezeAccountHex, "latest"}); got["result"] != "0x0" {
		t.Fatal(got)
	}
}

type simulationBackend struct {
	*parityStubBackend
	calls         int
	owner, target common.Address
	opts          tronapi.ContractCallOptions
	height        uint64
	result        *tronapi.TriggerResult
	failure       error
}

func (b *simulationBackend) TriggerConstantContractWithOptionsContext(ctx context.Context, owner, target common.Address, data []byte, opts tronapi.ContractCallOptions) (*tronapi.TriggerResult, error) {
	b.calls++
	b.owner, b.target, b.opts = owner, target, opts
	return b.result, b.failure
}
func (b *simulationBackend) TriggerConstantContractWithOptionsAtContext(ctx context.Context, owner, target common.Address, data []byte, opts tronapi.ContractCallOptions, height uint64) (*tronapi.TriggerResult, error) {
	b.height = height
	return b.TriggerConstantContractWithOptionsContext(ctx, owner, target, data, opts)
}
func newSimulationBackend() *simulationBackend {
	sc := &contractpb.SmartContract{Abi: &contractpb.SmartContract_ABI{Entrys: []*contractpb.SmartContract_ABI_Entry{{
		Name: "balanceOf", Type: contractpb.SmartContract_ABI_Entry_Function, StateMutability: contractpb.SmartContract_ABI_Entry_View,
		Inputs: []*contractpb.SmartContract_ABI_Entry_Param{{Type: "address"}},
	}}}}
	addr := common.BytesToAddress(common.FromHex(freezeContractAddr21))
	return &simulationBackend{parityStubBackend: &parityStubBackend{stubBackend: *newFreezeBackend(), contracts: map[common.Address]*contractpb.SmartContract{addr: sc}}, result: &tronapi.TriggerResult{EnergyUsed: 17}}
}

func TestBuildTransactionConstantSimulationAndValidation(t *testing.T) {
	b := newSimulationBackend()
	s := jsonrpc.NewServer(b, 0)
	defer s.Stop()
	args := map[string]any{"from": freezeAccountHex, "to": freezeContractAddr20, "data": "0x70a08231", "gas": "0x10", "permissionId": 3, "visible": true}
	build := func() map[string]any {
		t.Helper()
		got := postParityRPC(t, s.Handler(), "buildTransaction", []any{args})
		if got["error"] != nil {
			t.Fatal(got)
		}
		return got["result"].(map[string]any)["transaction"].(map[string]any)
	}
	tx := build()
	if _, ok := tx["visible"]; ok || b.calls != 1 || b.opts.PermissionID != 0 || b.opts.FeeLimit != 16*420 || len(tx["ret"].([]any)) != 1 {
		t.Fatalf("simulation %+v, tx %v", b, tx)
	}
	if id := tx["raw_data"].(map[string]any)["contract"].([]any)[0].(map[string]any)["Permission_id"]; id != float64(3) {
		t.Fatal(id)
	}
	b.result = &tronapi.TriggerResult{Reverted: true, Result: []byte{1}}
	wantRPCError(t, s.Handler(), "buildTransaction", []any{args}, 3, "REVERT opcode executed")
	b.failure = &tronapi.ContractValidateError{Msg: "bad owner"}
	wantRPCError(t, s.Handler(), "buildTransaction", []any{args}, -32600, "bad owner")
	args["data"] = "0xdeadbeef"
	tx = build()
	if b.calls != 3 || tx["ret"] != nil {
		t.Fatal(tx, b.calls)
	}
	args = map[string]any{"from": freezeAccountHex, "to": "0x", "data": "0x60", "visible": true}
	if tx = build(); tx["visible"] != false {
		t.Fatal(tx)
	}
	for _, key := range []string{"type", "stateMutability"} {
		args["abi"] = []any{map[string]any{key: "bogus"}}
		wantRPCError(t, s.Handler(), "buildTransaction", []any{args}, -32602, "invalid abi")
	}
	delete(args, "abi")
	args["input"] = "0X60"
	wantRPCError(t, s.Handler(), "buildTransaction", []any{args}, -32602, "")
	args = map[string]any{"from": freezeAccountHex, "to": freezeOwnerAddr21, "tokenId": 1000001, "tokenValue": 5, "value": "0x0"}
	if tx = build(); tx["visible"] != false || tx["raw_data"].(map[string]any)["contract"].([]any)[0].(map[string]any)["type"] != "TransferAssetContract" {
		t.Fatal(tx)
	}
	for _, value := range []string{"0", "0x", "0X", "10", "0X10", "0x00"} {
		args["value"] = value
		code := -32602
		if value == "0x00" {
			code = -32600
		}
		wantRPCError(t, s.Handler(), "buildTransaction", []any{args}, code, "")
	}
}

func TestSimulationEnergySenderAndRevertBoundary(t *testing.T) {
	b := newSimulationBackend()
	b.traceResult = []tracers.FlatCallFrame{}
	s := jsonrpc.NewServer(b, 0)
	defer s.Stop()
	args := map[string]any{"to": freezeContractAddr20, "data": "0x70a08231", "value": "0x1"}
	zero := common.AccountID{}.Address(common.AddressPrefixMainnet)
	for _, tag := range []string{"latest", "0x8"} {
		got := postParityRPC(t, s.Handler(), "eth_estimateGas", []any{args, tag})
		if got["result"] != "0x11" || b.owner != zero || b.opts.CallValue != 1 {
			t.Fatal(got, b.owner, b.opts)
		}
	}
	if b.height != 8 || b.calls != 2 {
		t.Fatal(b.height, b.calls)
	}
	for _, method := range []string{"eth_call", "trace_call", "debug_traceCall"} {
		params := []any{args}
		if method == "trace_call" {
			params = append(params, []string{"trace"})
		}
		if got := postParityRPC(t, s.Handler(), method, params); got["error"] != nil {
			t.Fatal(got)
		}
		sender := b.gotTraceFrom
		if method == "eth_call" {
			sender = b.gotCallFrom
		}
		if sender == nil || *sender != zero {
			t.Fatalf("%s: sender %v", method, sender)
		}
	}
	for _, value := range []string{"10", "0X10", "0x"} {
		wantRPCError(t, s.Handler(), "eth_call", []any{map[string]any{"to": freezeContractAddr20, "value": value}}, -32602, "")
	}
	wantRPCError(t, s.Handler(), "eth_estimateGas", []any{map[string]any{"to": freezeOwnerAddr21}}, -32600, "invalid json request: invalid value")
	args["to"] = "0x"
	if got := postParityRPC(t, s.Handler(), "eth_estimateGas", []any{args}); got["result"] != "0x11" || b.target != (common.Address{}) {
		t.Fatal(got, b.target)
	}
	for _, size := range []int{4096, 4097} {
		payload := make([]byte, 4+size)
		copy(payload, []byte{8, 195, 121, 160})
		binary.BigEndian.PutUint64(payload[28:36], 32)
		binary.BigEndian.PutUint64(payload[60:68], 3)
		copy(payload[68:], "bad")
		b.result = &tronapi.TriggerResult{Reverted: true, Result: payload}
		msg := "REVERT opcode executed"
		if size == 4096 {
			msg += ": bad"
		}
		wantRPCError(t, s.Handler(), "eth_estimateGas", []any{args}, 3, msg)
	}
}

type indexedBackend struct {
	*stubBackend
	jsonrpc.CallTraceBackend
	hits    map[common.AccountID][]rawdb.CallTraceHit
	replays int
}

func (b *indexedBackend) CallTraceCoverage() (rawdb.CallTraceCoverage, error) {
	return rawdb.CallTraceCoverage{ToBlock: freezeBlockNumber}, nil
}
func (b *indexedBackend) IterateAddressCallTraces(ctx context.Context, addr common.AccountID, from, to uint64, role rawdb.CallTraceRole, desc bool, cursor uint64, use bool, fn func(rawdb.CallTraceHit) (bool, error)) error {
	hits := b.hits[addr]
	for i := range hits {
		idx := i
		if desc {
			idx = len(hits) - 1 - i
		}
		hit := hits[idx]
		if use && (desc && hit.TxNum >= cursor || !desc && hit.TxNum <= cursor) {
			continue
		}
		if more, err := fn(hit); err != nil || !more {
			return err
		}
	}
	return nil
}
func (b *indexedBackend) TraceResolvedTransactionContext(ctx context.Context, h common.Hash, block *types.Block, i int, cfg *tracers.TraceConfig) (any, error) {
	b.replays++
	if h != types.CanonicalJavaTransactionHash(block.Transactions()[i]) {
		return nil, errors.New("noncanonical transaction")
	}
	op := "CALL"
	if i >= 3 {
		op = "STATICCALL"
	}
	addr := common.PrecompileAccountID(6)
	return []tracers.FlatCallFrame{{Action: tracers.FlatCallAction{To: hex0x(addr[:]), CallType: op}}}, nil
}

func TestPrecompileCursorAndPostFilterPagination(t *testing.T) {
	b := &indexedBackend{stubBackend: newFreezeBackend(), hits: map[common.AccountID][]rawdb.CallTraceHit{}}
	pb := b.block.Proto()
	pb.Transactions = nil
	for i := range 6 {
		tx := buildFreezeBlock().Proto().Transactions[0]
		tx.RawData.Timestamp += int64(i)
		tx.RawData.ProtoReflect().SetUnknown([]byte{0xf8, 1, 1, 0xf0, 1, 0x82, 0})
		pb.Transactions = append(pb.Transactions, tx)
		for _, disc := range []uint64{6, 7} {
			id := common.PrecompileAccountID(disc)
			b.hits[id] = append(b.hits[id], rawdb.CallTraceHit{TxNum: uint64(i), TxIndex: uint32(i), BlockNum: freezeBlockNumber, Role: rawdb.CallTraceRolePrecompile})
		}
	}
	b.block = types.NewBlockFromPB(pb)
	api := jsonrpc.NewGtronAPI(b)
	for _, order := range []string{"asc", "desc"} {
		f := jsonrpc.PrecompileCallsFilter{Targets: []string{"7", "6"}, Limit: 1, Order: order}
		for i := range 12 {
			page, err := api.GetPrecompileCalls(t.Context(), f)
			if err != nil || len(page.Items) != 1 {
				t.Fatalf("page %d: %+v %v", i, page, err)
			}
			want := i / 2
			if order == "desc" {
				want = 5 - want
			}
			if page.Items[0].TxNum != uint64(want) || page.Items[0].Discriminant != fmt.Sprintf("0x%d", 6+i%2) || (page.NextCursor == "") != (i == 11) {
				t.Fatalf("page %d %s: %+v", i, order, page)
			}
			f.Cursor = page.NextCursor
		}
	}
	f := jsonrpc.PrecompileCallsFilter{Targets: []string{"6"}, Limit: 1, Order: "asc", Op: "staticcall", HydrateFrames: true}
	page, err := api.GetPrecompileCalls(t.Context(), f)
	if err != nil || len(page.Items) != 1 || page.Items[0].TxNum != 3 || len(page.Items[0].Frames) != 1 || page.NextCursor == "" || b.replays != 5 {
		t.Fatalf("post-filter page: %+v %v, replays=%d", page, err, b.replays)
	}
	f.Cursor = "0x3"
	page, err = api.GetPrecompileCalls(t.Context(), f)
	if err != nil || len(page.Items) != 1 || page.Items[0].TxNum != 4 {
		t.Fatal(page, err)
	}
}

func TestCanonicalBlockTransactionsReceiptsAndReplay(t *testing.T) {
	b := newFreezeBackend()
	pb := b.block.Proto()
	unknown := []byte{0xf8, 1, 1, 0xf0, 1, 0x82, 0}
	pb.BlockHeader.RawData.ProtoReflect().SetUnknown(unknown)
	pb.Transactions[0].RawData.ProtoReflect().SetUnknown(unknown)
	pb.Transactions = append(pb.Transactions, buildFreezeBlock().Proto().Transactions[0])
	block := types.NewBlockFromPB(pb)
	bh := types.CanonicalJavaBlockHash(block)
	th := types.CanonicalJavaTransactionHash(block.Transactions()[0])
	if bh == block.Hash() || th == block.Transactions()[0].Hash() {
		t.Fatal("test requires different wire and canonical hashes")
	}
	b.block, b.txBlock = block, block
	b.txInfos = append(b.txInfos, buildFreezeTxInfo())
	for i, tx := range block.Transactions() {
		id := types.CanonicalJavaTransactionHash(tx)
		b.txInfos[i].Id = id[:]
		b.txInfos[i].ContractResult = [][]byte{{0xab}}
		b.txInfos[i].Fee = 7
	}
	b.txInfo = b.txInfos[0]
	s := jsonrpc.NewServer(b, 0)
	defer s.Stop()
	call := func(method string, params ...any) any {
		t.Helper()
		got := postParityRPC(t, s.Handler(), method, params)
		if got["error"] != nil {
			t.Fatalf("%s: %v", method, got)
		}
		return got["result"]
	}
	txHash, blockHash := hex0x(th[:]), hex0x(bh[:])
	full := call("eth_getBlockByHash", blockHash, true).(map[string]any)
	if full["hash"] != blockHash || full["transactions"].([]any)[0].(map[string]any)["hash"] != txHash {
		t.Fatal(full)
	}
	if call("eth_getWork").([]any)[0] != blockHash {
		t.Fatal("wrong work hash")
	}
	if call("eth_getTransactionByBlockNumberAndIndex", "latest", "0x0").(map[string]any)["hash"] != txHash {
		t.Fatal("wrong indexed tx hash")
	}
	if call("eth_getBlockReceipts", blockHash[2:]).([]any)[0].(map[string]any)["transactionHash"] != txHash {
		t.Fatal("wrong receipt hash")
	}
	if call("ots_getBlockDetailsByHash", blockHash).(map[string]any)["totalFees"] != "0xe" {
		t.Fatal("expected raw SUN")
	}
	logs := jsonrpc.AppendFilterBlockLogs(nil, block, 0, b.txInfo, false)
	if logs[0].BlockHash != blockHash || logs[0].TransactionHash != txHash {
		t.Fatal(logs[0])
	}
	b.tx, b.txIndex, b.txInfo = pb.Transactions[1], 1, b.txInfos[1]
	if call("eth_getTransactionReceipt", hex0x(b.txInfo.Id)).(map[string]any)["cumulativeGasUsed"] != "0xf230" {
		t.Fatal("wrong receipt progress")
	}
	b.traceResult = tracers.PrestateDiffResult{}
	replay := call("trace_replayBlockTransactions", "latest", []string{"stateDiff"}).([]any)[0].(map[string]any)
	if replay["output"] != "0xab" || replay["transactionHash"] != txHash {
		t.Fatal(replay)
	}
	b.txInfoErr = errors.New("should not read receipt data")
	page, err := jsonrpc.NewOtsAPI(b).GetBlockTransactions(t.Context(), json.RawMessage("100"), math.MaxUint64, 100)
	if err != nil || len(page.Receipts) != 0 {
		t.Fatal(page, err)
	}
}

type assetBackend struct{ *stubBackend }

func (b *assetBackend) GetAssetIssueByAccount(owner common.Address) (*contractpb.AssetIssueContract, error) {
	return &contractpb.AssetIssueContract{FrozenSupply: []*contractpb.AssetIssueContract_FrozenSupply{{FrozenAmount: 5, FrozenDays: 1}, {FrozenAmount: 12, FrozenDays: 200}}}, nil
}
func TestUnfreezeAssetValue(t *testing.T) {
	b := &assetBackend{newFreezeBackend()}
	param, err := anypb.New(&contractpb.UnfreezeAssetContract{OwnerAddress: common.FromHex(freezeOwnerAddr21)})
	if err != nil {
		t.Fatal(err)
	}
	pb := proto.Clone(b.block.Proto()).(*corepb.Block)
	pb.Transactions[0].RawData.Contract[0] = &corepb.Transaction_Contract{Type: corepb.Transaction_Contract_UnfreezeAssetContract, Parameter: param}
	b.block = types.NewBlockFromPB(pb)
	s := jsonrpc.NewServer(b, 0)
	defer s.Stop()
	got := postParityRPC(t, s.Handler(), "eth_getBlockByNumber", []any{"latest", true})
	if got["error"] != nil || got["result"].(map[string]any)["transactions"].([]any)[0].(map[string]any)["value"] != "0x11" {
		t.Fatal(got)
	}
}
