package core

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/internal/grpcapi"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	"github.com/tronprotocol/go-tron/params"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type rpcTestEnvelope struct {
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func callJSONRPC(t *testing.T, handler http.Handler, method string, params []any) rpcTestEnvelope {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  method,
		"params":  params,
	})
	if err != nil {
		t.Fatalf("marshal rpc %s: %v", method, err)
	}
	req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("rpc %s HTTP status = %d, body=%s", method, rec.Code, rec.Body.String())
	}
	var env rpcTestEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("unmarshal rpc %s response %q: %v", method, rec.Body.String(), err)
	}
	return env
}

func TestRPCBlockExpiryContractsAcrossJSONRPCTronHTTPAndGRPC(t *testing.T) {
	_, bc, _, blocks := setupTestRewindChain(t, true, 6)
	defer bc.Close()

	// Expire blocks [1, 4): pin genesis #0 hot, delete hot rows [1, 3], write
	// StageChainBlockExpiry = 4 hash-bound to blocks[4].
	if err := rawdb.DeleteFrozenBlockRange(bc.db, 1, 3); err != nil {
		t.Fatalf("delete expired blocks [1,3]: %v", err)
	}
	for n := uint64(1); n <= 3; n++ {
		if err := rawdb.DeleteBlockNumber(bc.db, blocks[n].Hash()); err != nil {
			t.Fatalf("delete bh- %d: %v", n, err)
		}
	}
	if err := rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageChainBlockExpiry, 4, blocks[4].Hash()); err != nil {
		t.Fatalf("write StageChainBlockExpiry: %v", err)
	}
	if got := bc.LowestBlockNum(); got != 4 {
		t.Fatalf("LowestBlockNum() = %d, want 4", got)
	}

	backend := &TronBackend{chain: bc}
	addrHex := "0x" + hex.EncodeToString(testInsertAddr(2).Bytes()[1:])
	block2HashHex := blocks[2].Hash().Hex()

	// 1. JSON-RPC (EIP-4444 code 4444)
	rpcHandler := jsonrpc.NewServer(backend, 0).Handler()
	assertPruned4444 := func(name, method string, params []any) {
		t.Helper()
		env := callJSONRPC(t, rpcHandler, method, params)
		if env.Error == nil {
			t.Fatalf("%s (%s): expected EIP-4444 error, got result=%s", name, method, string(env.Result))
		}
		if env.Error.Code != ErrPrunedHistoryCode {
			t.Fatalf("%s (%s): error code = %d (%q), want %d", name, method, env.Error.Code, env.Error.Message, ErrPrunedHistoryCode)
		}
	}

	assertPruned4444("expired block by number", "eth_getBlockByNumber", []any{"0x2", false})
	assertPruned4444("expired block by hash", "eth_getBlockByHash", []any{block2HashHex, false})
	assertPruned4444("expired block receipts", "eth_getBlockReceipts", []any{"0x2"})
	assertPruned4444("expired block tx count", "eth_getBlockTransactionCountByNumber", []any{"0x2"})
	assertPruned4444("expired logs full range", "eth_getLogs", []any{map[string]any{"fromBlock": "0x1", "toBlock": "0x3"}})
	assertPruned4444("expired logs partial overlap", "eth_getLogs", []any{map[string]any{"fromBlock": "0x2", "toBlock": "0x5"}})
	assertPruned4444("expired logs spanning from genesis", "eth_getLogs", []any{map[string]any{"fromBlock": "0x0", "toBlock": "0x5"}})
	assertPruned4444("expired logs by blockHash", "eth_getLogs", []any{map[string]any{"blockHash": block2HashHex}})
	assertPruned4444("expired eth_call", "eth_call", []any{map[string]any{"to": addrHex, "data": "0x"}, "0x2"})
	assertPruned4444("expired eth_estimateGas empty data", "eth_estimateGas", []any{map[string]any{"to": addrHex}, "0x2"})
	assertPruned4444("expired eth_estimateGas with data", "eth_estimateGas", []any{map[string]any{"to": addrHex, "data": "0x12345678"}, "0x2"})
	assertPruned4444("expired eth_getBalance", "eth_getBalance", []any{addrHex, "0x2"})
	assertPruned4444("expired eth_getCode", "eth_getCode", []any{addrHex, "0x2"})
	assertPruned4444("expired eth_getStorageAt", "eth_getStorageAt", []any{addrHex, "0x0", "0x2"})
	assertPruned4444("expired debug_traceBlockByNumber", "debug_traceBlockByNumber", []any{"0x2"})
	assertPruned4444("expired debug_traceBlockByHash", "debug_traceBlockByHash", []any{block2HashHex})
	assertPruned4444("expired debug_traceCall", "debug_traceCall", []any{map[string]any{"to": addrHex, "data": "0x"}, "0x2"})

	// Genesis #0, retained #4, and future #99 retain standard Ethereum semantics.
	if env := callJSONRPC(t, rpcHandler, "eth_getBlockByNumber", []any{"0x0", false}); env.Error != nil || string(env.Result) == "null" {
		t.Fatalf("genesis #0 failed: err=%+v result=%s", env.Error, string(env.Result))
	}
	if env := callJSONRPC(t, rpcHandler, "eth_getBlockByNumber", []any{"0x4", false}); env.Error != nil || string(env.Result) == "null" {
		t.Fatalf("retained #4 failed: err=%+v result=%s", env.Error, string(env.Result))
	}
	if env := callJSONRPC(t, rpcHandler, "eth_getBlockByNumber", []any{"0x63", false}); env.Error != nil || string(env.Result) != "null" {
		t.Fatalf("future #99 = err:%+v result:%s, want null without error", env.Error, string(env.Result))
	}
	if env := callJSONRPC(t, rpcHandler, "eth_getLogs", []any{map[string]any{"fromBlock": "0x0", "toBlock": "0x0"}}); env.Error != nil || string(env.Result) != "[]" {
		t.Fatalf("genesis-only logs = err:%+v result:%s, want []", env.Error, string(env.Result))
	}
	if env := callJSONRPC(t, rpcHandler, "eth_getLogs", []any{map[string]any{"fromBlock": "0x4", "toBlock": "0x6"}}); env.Error != nil || string(env.Result) != "[]" {
		t.Fatalf("retained logs = err:%+v result:%s, want []", env.Error, string(env.Result))
	}

	// 2. TRON HTTP (410 Gone with JSON Error envelope for expired blocks/ranges)
	httpMux := http.NewServeMux()
	tronapi.NewAPI(backend).RegisterRoutes(httpMux)
	postTRON := func(path string, body any) *httptest.ResponseRecorder {
		raw, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(raw))
		rec := httptest.NewRecorder()
		httpMux.ServeHTTP(rec, req)
		return rec
	}

	for _, tc := range []struct {
		name string
		path string
		body any
	}{
		{"getblockbynum expired", "/wallet/getblockbynum", map[string]any{"num": 2}},
		{"getblockbyid expired", "/wallet/getblockbyid", map[string]any{"value": strings.TrimPrefix(block2HashHex, "0x")}},
		{"getblockbylimitnext partial overlap", "/wallet/getblockbylimitnext", map[string]any{"startNum": 2, "endNum": 6}},
		{"gettransactioninfobyblocknum expired", "/wallet/gettransactioninfobyblocknum", map[string]any{"num": 2}},
		{"gettransactioncountbyblocknum expired", "/wallet/gettransactioncountbyblocknum", map[string]any{"num": 2}},
		{"walletsolidity getblockbynum expired", "/walletsolidity/getblockbynum", map[string]any{"num": 2}},
		{"walletsolidity gettransactioninfobyblocknum expired", "/walletsolidity/gettransactioninfobyblocknum", map[string]any{"num": 2}},
		{"walletsolidity gettransactioncountbyblocknum expired", "/walletsolidity/gettransactioncountbyblocknum", map[string]any{"num": 2}},
	} {
		rec := postTRON(tc.path, tc.body)
		if rec.Code != http.StatusGone || !strings.Contains(rec.Body.String(), "pruned history unavailable") {
			t.Fatalf("TRON HTTP %s: status=%d body=%s, want 410 Gone with pruned history message", tc.name, rec.Code, rec.Body.String())
		}
	}
	if rec := postTRON("/wallet/getblockbynum", map[string]any{"num": 0}); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "blockID") {
		t.Fatalf("TRON HTTP genesis #0: status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := postTRON("/wallet/getblockbynum", map[string]any{"num": 99}); rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != "{}" {
		t.Fatalf("TRON HTTP future #99: status=%d body=%s, want 200 {}", rec.Code, rec.Body.String())
	}
	if rec := postTRON("/wallet/getblockbylimitnext", map[string]any{"startNum": 4, "endNum": 6}); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "blockID") {
		t.Fatalf("TRON HTTP retained range [4,6): status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 3. gRPC Wallet & WalletSolidity (codes.FailedPrecondition)
	ctx := context.Background()
	gs := grpcapi.NewServer(backend, "")
	ss := grpcapi.NewSolidityServer(backend)

	assertGRPCPruned := func(name string, err error) {
		t.Helper()
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("gRPC %s: code=%v err=%v, want FailedPrecondition", name, status.Code(err), err)
		}
	}
	_, err := gs.GetBlockByNum(ctx, &apipb.NumberMessage{Num: 2})
	assertGRPCPruned("GetBlockByNum(2)", err)
	_, err = gs.GetBlockByNum2(ctx, &apipb.NumberMessage{Num: 2})
	assertGRPCPruned("GetBlockByNum2(2)", err)
	_, err = gs.GetBlock(ctx, &apipb.BlockReq{IdOrNum: "2"})
	assertGRPCPruned("GetBlock(2)", err)
	_, err = gs.GetBlockById(ctx, &apipb.BytesMessage{Value: blocks[2].Hash().Bytes()})
	assertGRPCPruned("GetBlockById(2)", err)
	_, err = gs.GetBlockByLimitNext(ctx, &apipb.BlockLimit{StartNum: 2, EndNum: 6})
	assertGRPCPruned("GetBlockByLimitNext(2,6)", err)
	_, err = gs.GetBlockByLimitNext2(ctx, &apipb.BlockLimit{StartNum: 2, EndNum: 6})
	assertGRPCPruned("GetBlockByLimitNext2(2,6)", err)
	_, err = gs.GetTransactionInfoByBlockNum(ctx, &apipb.NumberMessage{Num: 2})
	assertGRPCPruned("GetTransactionInfoByBlockNum(2)", err)
	_, err = gs.GetTransactionCountByBlockNum(ctx, &apipb.NumberMessage{Num: 2})
	assertGRPCPruned("GetTransactionCountByBlockNum(2)", err)

	_, err = ss.GetBlockByNum(ctx, &apipb.NumberMessage{Num: 2})
	assertGRPCPruned("Solidity.GetBlockByNum(2)", err)
	_, err = ss.GetBlockByNum2(ctx, &apipb.NumberMessage{Num: 2})
	assertGRPCPruned("Solidity.GetBlockByNum2(2)", err)
	_, err = ss.GetTransactionInfoByBlockNum(ctx, &apipb.NumberMessage{Num: 2})
	assertGRPCPruned("Solidity.GetTransactionInfoByBlockNum(2)", err)
	_, err = ss.GetTransactionCountByBlockNum(ctx, &apipb.NumberMessage{Num: 2})
	assertGRPCPruned("Solidity.GetTransactionCountByBlockNum(2)", err)

	if blk, err := gs.GetBlockByNum(ctx, &apipb.NumberMessage{Num: 0}); err != nil || blk.GetBlockHeader().GetRawData().GetNumber() != 0 {
		t.Fatalf("gRPC genesis #0: blk=%v err=%v", blk, err)
	}
	if blk, err := gs.GetBlockByNum(ctx, &apipb.NumberMessage{Num: 99}); err != nil || blk == nil || proto.Size(blk) != 0 {
		t.Fatalf("gRPC future #99: block=%v err=%v, want an empty block and OK", blk, err)
	}
	if list, err := gs.GetBlockByLimitNext(ctx, &apipb.BlockLimit{StartNum: 4, EndNum: 6}); err != nil || len(list.GetBlock()) != 2 {
		t.Fatalf("gRPC retained range [4,6): len=%d err=%v, want 2/nil", len(list.GetBlock()), err)
	}
}

func TestGtronStorageAlertsJSONRPC(t *testing.T) {
	_, bc, _, blocks := setupTestRewindChain(t, true, 6)
	defer bc.Close()
	bc.Config().HistoryMode = params.HistoryModeMinimal
	if err := rawdb.WriteHistoryPruneMode(bc.db, params.HistoryModeMinimal); err != nil {
		t.Fatalf("WriteHistoryPruneMode: %v", err)
	}
	if err := rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageChainBlockExpiry, 4, blocks[4].Hash()); err != nil {
		t.Fatalf("write StageChainBlockExpiry: %v", err)
	}
	backend := &TronBackend{chain: bc}
	jrpcSrv := jsonrpc.NewServer(backend, 0)

	callAlerts := func() jsonrpc.StorageAlerts {
		t.Helper()
		reqBody := `{"jsonrpc":"2.0","id":1,"method":"gtron_storageAlerts","params":[]}`
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(reqBody))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		jrpcSrv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("gtron_storageAlerts HTTP %d: %s", rec.Code, rec.Body.String())
		}
		var envelope struct {
			Result jsonrpc.StorageAlerts `json:"result"`
			Error  *struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &envelope); err != nil {
			t.Fatalf("unmarshal gtron_storageAlerts: %v body=%s", err, rec.Body.String())
		}
		if envelope.Error != nil {
			t.Fatalf("gtron_storageAlerts RPC error: %+v", envelope.Error)
		}
		return envelope.Result
	}

	alerts := callAlerts()
	if alerts.HeadBlock != blocks[6].Number() || alerts.LowestBlock != 4 || alerts.PruneMode != params.HistoryModeMinimal || !alerts.PruneModePersisted {
		t.Fatalf("unexpected live storageAlerts metadata: %+v", alerts)
	}
	if alerts.MuHashStatus == "critical" {
		t.Fatalf("unexpected critical muhash status before corruption: %+v", alerts)
	}

	// Corrupt the latest domain commitment root so it mismatches MuHash HEAD;
	// live gtron_storageAlerts must immediately escalate to critical.
	if err := rawdb.WriteLatestDomainCommitmentRoot(bc.db, tcommon.Hash{0xde, 0xad}); err != nil {
		t.Fatalf("corrupt latest commitment root: %v", err)
	}
	corrupt := callAlerts()
	if corrupt.Status != "critical" || corrupt.MuHashStatus != "critical" {
		t.Fatalf("expected critical alert on MuHash root mismatch, got: %+v", corrupt)
	}
}
