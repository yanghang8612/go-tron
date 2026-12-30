package jsonrpc_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm/tracers"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// stubBackend is a test double implementing jsonrpc.Backend.
type stubBackend struct {
	solidifiedBlockNum uint64
	getBlockByNumber   func(uint64) (*types.Block, error)
	getLogs            func(jsonrpc.LogFilter) ([]*jsonrpc.RPCLog, error)
	chainID            int64
	blockNumber        uint64
	block              *types.Block
	blockErr           error
	balance            int64
	code               []byte
	storage            common.Hash
	tx                 *corepb.Transaction
	txErr              error
	txBlock            *types.Block
	txIndex            int
	txInfo             *corepb.TransactionInfo
	txInfos            []*corepb.TransactionInfo
	txInfoErr          error
	callResult         []byte
	gotCallFrom        *common.Address
	gotCallTo          *common.Address
	callAtResult       []byte
	callAtBlock        uint64
	callAtCalls        int
	liveCallCalls      int
	estimateGas        uint64
	estimateGasAt      uint64
	estimateAtBlock    uint64
	estimateAtCalls    int
	liveEstimateCalls  int
	logs               []*jsonrpc.RPCLog
	gasPrice           int64
	peerCount          int
	freezerStatus      *jsonrpc.FreezerStatus
	freezerErr         error
	stageStatus        *jsonrpc.StageStatus
	stageErr           error
	nodeInfo           *tronapi.NodeInfo

	// Archive-query stubs: when atErr is non-nil the *At methods return it
	// (used to exercise the history-disabled gate at the handler layer).
	// Otherwise they return the at* values, letting a test assert the
	// handler routed to the archive path rather than the live one.
	atErr             error
	balanceAt         int64
	balanceAtContext  func(context.Context, common.Address, uint64) (int64, error)
	estimateAtContext func(context.Context, *common.Address, *common.Address, []byte, int64, uint64) (uint64, error)
	traceTxContext    func(context.Context, common.Hash, *tracers.TraceConfig) (interface{}, error)
	traceBlockContext func(context.Context, *types.Block, *tracers.TraceConfig) ([]jsonrpc.BlockTraceResult, error)
	codeAt            []byte
	storageAt         common.Hash
	liveErr           error

	// Trace recording (debug namespace): the *At methods capture the parsed
	// arguments so tests can assert the DebugAPI routed/parsed correctly, and
	// return traceResult as the canned tracer output.
	traceResult      interface{}
	gotTraceFrom     *common.Address
	gotTraceTo       *common.Address
	gotTraceData     []byte
	gotTraceValue    int64
	gotTraceBlock    *uint64
	gotTraceCfg      *tracers.TraceConfig
	gotTraceHash     common.Hash
	gotTraceHashes   []common.Hash
	gotTraceBlockObj *types.Block
	traceErr         error
	traceBlockErr    error
	traceBlockResult []jsonrpc.BlockTraceResult
}

func (s *stubBackend) ChainID() int64             { return s.chainID }
func (s *stubBackend) SolidifiedBlockNum() uint64 { return s.solidifiedBlockNum }

func (s *stubBackend) BlockNumber() uint64 { return s.blockNumber }
func (s *stubBackend) SyncInfo() *tronapi.SyncInfo {
	if s.nodeInfo == nil {
		return nil
	}
	return s.nodeInfo.Sync
}
func (s *stubBackend) GetBalance(addr common.Address) (int64, error) {
	if s.liveErr != nil {
		return 0, s.liveErr
	}
	return s.balance, nil
}
func (s *stubBackend) GetCode(addr common.Address) ([]byte, error) {
	if s.liveErr != nil {
		return nil, s.liveErr
	}
	return s.code, nil
}
func (s *stubBackend) GetStorageAt(addr common.Address, slot common.Hash) (common.Hash, error) {
	if s.liveErr != nil {
		return common.Hash{}, s.liveErr
	}
	return s.storage, nil
}
func (s *stubBackend) GetBalanceAt(addr common.Address, blockNum uint64) (int64, error) {
	if s.atErr != nil {
		return 0, s.atErr
	}
	return s.balanceAt, nil
}

func (s *stubBackend) GetBalanceAtContext(ctx context.Context, addr common.Address, blockNum uint64) (int64, error) {
	if s.balanceAtContext != nil {
		return s.balanceAtContext(ctx, addr, blockNum)
	}
	return s.GetBalanceAt(addr, blockNum)
}
func (s *stubBackend) GetCodeAt(addr common.Address, blockNum uint64) ([]byte, error) {
	if s.atErr != nil {
		return nil, s.atErr
	}
	return s.codeAt, nil
}
func (s *stubBackend) GetCodeAtContext(_ context.Context, addr common.Address, blockNum uint64) ([]byte, error) {
	return s.GetCodeAt(addr, blockNum)
}
func (s *stubBackend) GetStorageAtBlock(addr common.Address, slot common.Hash, blockNum uint64) (common.Hash, error) {
	if s.atErr != nil {
		return common.Hash{}, s.atErr
	}
	return s.storageAt, nil
}
func (s *stubBackend) GetStorageAtBlockContext(_ context.Context, addr common.Address, slot common.Hash, blockNum uint64) (common.Hash, error) {
	return s.GetStorageAtBlock(addr, slot, blockNum)
}
func (s *stubBackend) GetBlockByNumber(num uint64) (*types.Block, error) {
	if s.getBlockByNumber != nil {
		return s.getBlockByNumber(num)
	}
	if s.blockErr != nil {
		return nil, s.blockErr
	}
	return s.block, nil
}
func (s *stubBackend) GetBlockByHash(hash common.Hash) (*types.Block, error) {
	if s.blockErr != nil {
		return nil, s.blockErr
	}
	return s.block, nil
}
func (s *stubBackend) GetTransactionByHash(hash common.Hash) (*corepb.Transaction, *types.Block, int, error) {
	if s.txErr != nil {
		return nil, nil, 0, s.txErr
	}
	return s.tx, s.txBlock, s.txIndex, nil
}
func (s *stubBackend) GetTransactionInfo(hash common.Hash) (*corepb.TransactionInfo, error) {
	if s.txInfoErr != nil {
		return nil, s.txInfoErr
	}
	return s.txInfo, nil
}
func (s *stubBackend) GetTransactionInfoByBlockNum(blockNum uint64) ([]*corepb.TransactionInfo, error) {
	if s.txInfoErr != nil {
		return nil, s.txInfoErr
	}
	return s.txInfos, nil
}
func (s *stubBackend) Call(from, to *common.Address, data []byte, value int64) ([]byte, error) {
	s.liveCallCalls++
	s.gotCallFrom = from
	s.gotCallTo = to
	return s.callResult, nil
}
func (s *stubBackend) CallAt(from, to *common.Address, data []byte, value int64, blockNum uint64) ([]byte, error) {
	s.callAtCalls++
	s.callAtBlock = blockNum
	if s.atErr != nil {
		return nil, s.atErr
	}
	return s.callAtResult, nil
}
func (s *stubBackend) CallAtContext(_ context.Context, from, to *common.Address, data []byte, value int64, blockNum uint64) ([]byte, error) {
	return s.CallAt(from, to, data, value, blockNum)
}
func (s *stubBackend) TraceCall(from, to *common.Address, data []byte, value int64, blockNumber *uint64, cfg *tracers.TraceConfig) (interface{}, error) {
	s.gotTraceFrom = from
	s.gotTraceTo = to
	s.gotTraceData = data
	s.gotTraceValue = value
	s.gotTraceBlock = blockNumber
	s.gotTraceCfg = cfg
	return s.traceResult, nil
}
func (s *stubBackend) TraceCallContext(_ context.Context, from, to *common.Address, data []byte, value int64, blockNumber *uint64, cfg *tracers.TraceConfig) (interface{}, error) {
	return s.TraceCall(from, to, data, value, blockNumber, cfg)
}
func (s *stubBackend) TraceTransaction(hash common.Hash, cfg *tracers.TraceConfig) (interface{}, error) {
	s.gotTraceHash = hash
	s.gotTraceHashes = append(s.gotTraceHashes, hash)
	s.gotTraceCfg = cfg
	if s.traceErr != nil {
		return nil, s.traceErr
	}
	return s.traceResult, nil
}
func (s *stubBackend) TraceTransactionContext(ctx context.Context, hash common.Hash, cfg *tracers.TraceConfig) (interface{}, error) {
	if s.traceTxContext != nil {
		return s.traceTxContext(ctx, hash, cfg)
	}
	return s.TraceTransaction(hash, cfg)
}
func (s *stubBackend) TraceBlock(block *types.Block, cfg *tracers.TraceConfig) ([]jsonrpc.BlockTraceResult, error) {
	s.gotTraceBlockObj = block
	s.gotTraceCfg = cfg
	if s.traceBlockErr != nil {
		return nil, s.traceBlockErr
	}
	if s.traceBlockResult != nil {
		return s.traceBlockResult, nil
	}
	if block == nil {
		return nil, nil
	}
	results := make([]jsonrpc.BlockTraceResult, 0, len(block.Transactions()))
	for _, tx := range block.Transactions() {
		hash := tx.Hash()
		s.gotTraceHashes = append(s.gotTraceHashes, hash)
		item := jsonrpc.BlockTraceResult{TxHash: "0x" + hash.Hex()}
		if s.traceErr != nil {
			item.Error = s.traceErr.Error()
		} else {
			item.Result = s.traceResult
		}
		results = append(results, item)
	}
	return results, nil
}
func (s *stubBackend) TraceBlockContext(ctx context.Context, block *types.Block, cfg *tracers.TraceConfig) ([]jsonrpc.BlockTraceResult, error) {
	if s.traceBlockContext != nil {
		return s.traceBlockContext(ctx, block, cfg)
	}
	return s.TraceBlock(block, cfg)
}
func (s *stubBackend) GetLogs(filter jsonrpc.LogFilter) ([]*jsonrpc.RPCLog, error) {
	if s.getLogs != nil {
		return s.getLogs(filter)
	}
	return s.logs, nil
}
func (s *stubBackend) GasPriceAt(timestamp int64) (int64, error) {
	if s.gasPrice != 0 {
		return s.gasPrice, nil
	}
	return 100, nil
}
func (s *stubBackend) GasPrice() int64 { return s.gasPrice }
func (s *stubBackend) PeerCount() int  { return s.peerCount }
func (s *stubBackend) FreezerStatus() (*jsonrpc.FreezerStatus, error) {
	if s.freezerErr != nil {
		return nil, s.freezerErr
	}
	if s.freezerStatus != nil {
		return s.freezerStatus, nil
	}
	return &jsonrpc.FreezerStatus{TableCounts: map[string]uint64{}}, nil
}
func (s *stubBackend) StageStatus() (*jsonrpc.StageStatus, error) {
	if s.stageErr != nil {
		return nil, s.stageErr
	}
	if s.stageStatus != nil {
		return s.stageStatus, nil
	}
	return &jsonrpc.StageStatus{Status: "ok", Complete: true, Pipeline: jsonrpc.StageStatusPipeline{Complete: true}}, nil
}
func (s *stubBackend) EstimateGas(from, to *common.Address, data []byte, value int64) (uint64, error) {
	s.liveEstimateCalls++
	return s.estimateGas, nil
}
func (s *stubBackend) EstimateGasAt(from, to *common.Address, data []byte, value int64, blockNum uint64) (uint64, error) {
	s.estimateAtCalls++
	s.estimateAtBlock = blockNum
	if s.atErr != nil {
		return 0, s.atErr
	}
	return s.estimateGasAt, nil
}
func (s *stubBackend) EstimateGasAtContext(ctx context.Context, from, to *common.Address, data []byte, value int64, blockNum uint64) (uint64, error) {
	if s.estimateAtContext != nil {
		return s.estimateAtContext(ctx, from, to, data, value, blockNum)
	}
	return s.EstimateGasAt(from, to, data, value, blockNum)
}
func (s *stubBackend) SubscribeBlocks(_ chan<- *types.Block)   {}
func (s *stubBackend) UnsubscribeBlocks(_ chan<- *types.Block) {}

// ── Test helpers ─────────────────────────────────────────────────────────────

func newTestServer(t *testing.T, backend jsonrpc.Backend) *httptest.Server {
	t.Helper()
	srv := jsonrpc.NewServer(backend, 0)
	t.Cleanup(func() { _ = srv.Stop() })
	return httptest.NewServer(srv.Handler())
}

func rpcCall(t *testing.T, srv *httptest.Server, method string, params interface{}) map[string]interface{} {
	t.Helper()
	body, _ := json.Marshal(map[string]interface{}{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
		"id":      1,
	})
	resp, err := http.Post(srv.URL, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST %s: %v", method, err)
	}
	defer resp.Body.Close()
	var result map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("decode response for %s: %v", method, err)
	}
	if errField, hasErr := result["error"]; hasErr {
		t.Fatalf("%s returned error: %v", method, errField)
	}
	return result
}

// ── Tests ─────────────────────────────────────────────────────────────────────

func TestNetVersion(t *testing.T) {
	srv := newTestServer(t, &stubBackend{chainID: 1})
	defer srv.Close()
	resp := rpcCall(t, srv, "net_version", []interface{}{})
	if _, ok := resp["result"].(string); !ok {
		t.Fatalf("net_version result should be a string, got %v", resp["result"])
	}
}

func TestWeb3ClientVersion(t *testing.T) {
	srv := newTestServer(t, &stubBackend{})
	defer srv.Close()
	resp := rpcCall(t, srv, "web3_clientVersion", []interface{}{})
	if _, ok := resp["result"].(string); !ok {
		t.Fatalf("web3_clientVersion result should be a string, got %v", resp["result"])
	}
}

func TestEthChainId(t *testing.T) {
	srv := newTestServer(t, &stubBackend{chainID: 728126428})
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_chainId", []interface{}{})
	if _, ok := resp["result"].(string); !ok {
		t.Fatalf("eth_chainId result should be a hex string, got %v", resp["result"])
	}
}

func TestEthBlockNumber(t *testing.T) {
	srv := newTestServer(t, &stubBackend{blockNumber: 100})
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_blockNumber", []interface{}{})
	if resp["result"] != "0x64" {
		t.Fatalf("eth_blockNumber: expected 0x64, got %v", resp["result"])
	}
}

func TestEthSyncing(t *testing.T) {
	srv := newTestServer(t, &stubBackend{})
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_syncing", []interface{}{})
	if resp["result"] != false {
		t.Fatalf("eth_syncing should return false, got %v", resp["result"])
	}
}

func TestEthSyncingReturnsLiveProgress(t *testing.T) {
	srv := newTestServer(t, &stubBackend{
		blockNumber: 100,
		nodeInfo: &tronapi.NodeInfo{Sync: &tronapi.SyncInfo{
			Active:        true,
			TargetHead:    200,
			AppliedTip:    110,
			SessionBlocks: 10,
			Remaining:     90,
		}},
	})
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_syncing", []interface{}{})
	result, ok := resp["result"].(map[string]interface{})
	if !ok {
		t.Fatalf("eth_syncing result = %#v, want progress object", resp["result"])
	}
	if result["startingBlock"] != "0x64" || result["currentBlock"] != "0x6e" || result["highestBlock"] != "0xc8" {
		t.Fatalf("eth_syncing progress = %#v", result)
	}
}

func TestEthGetBalance(t *testing.T) {
	// 1_000_000 SUN = "0xf4240"
	srv := newTestServer(t, &stubBackend{balance: 1_000_000})
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_getBalance", []interface{}{"0x4101020304050607080900010203040506070809", "latest"})
	if resp["result"] != "0xf4240" {
		t.Fatalf("eth_getBalance result = %v, want 0xf4240", resp["result"])
	}
}

func TestEthGetBalanceNegative(t *testing.T) {
	srv := newTestServer(t, &stubBackend{balance: -9222875799430268715})
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_getBalance", []interface{}{"0x4101020304050607080900010203040506070809", "latest"})
	if resp["result"] != "0x8001c353476978d5" {
		t.Fatalf("eth_getBalance negative result = %v, want 0x8001c353476978d5", resp["result"])
	}
}

func TestEthGetTransactionCount(t *testing.T) {
	srv := newTestServer(t, &stubBackend{})
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_getTransactionCount", []interface{}{"0x4101020304050607080900010203040506070809", "latest"})
	if resp["result"] != "0x0" {
		t.Fatalf("eth_getTransactionCount should always be 0x0, got %v", resp["result"])
	}
}

func TestEthGetCode(t *testing.T) {
	srv := newTestServer(t, &stubBackend{code: []byte{0x60, 0x80}})
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_getCode", []interface{}{"0x4101020304050607080900010203040506070809", "latest"})
	if resp["result"] != "0x6080" {
		t.Fatalf("eth_getCode: expected 0x6080, got %v", resp["result"])
	}
}

func TestEthGetStorageAt(t *testing.T) {
	t.Run("normal slot", func(t *testing.T) {
		slot := common.Hash{1}
		srv := newTestServer(t, &stubBackend{storage: slot})
		defer srv.Close()
		resp := rpcCall(t, srv, "eth_getStorageAt", []interface{}{
			"0x4101020304050607080900010203040506070809",
			"0x0",
			"latest",
		})
		if _, ok := resp["result"].(string); !ok {
			t.Fatalf("eth_getStorageAt result should be a hex string, got %v", resp["result"])
		}
	})

	t.Run("oversized slot (>32 bytes) is rejected", func(t *testing.T) {
		srv := newTestServer(t, &stubBackend{})
		defer srv.Close()
		// 66 hex chars after 0x = 33 decoded bytes — triggers the length guard
		resp := rpcCallRaw(t, srv, "eth_getStorageAt", []interface{}{
			"0x4101020304050607080900010203040506070809",
			"0x000000000000000000000000000000000000000000000000000000000000000001",
			"latest",
		})
		if e, ok := resp["error"].(map[string]any); !ok || e["code"] != float64(-32602) || e["message"] != "invalid storage key value" {
			t.Fatalf("oversized slot: %v", resp)
		}
	})
}

func TestEthLiveStateMethodsSurfaceBackendErrors(t *testing.T) {
	backendErr := errors.New("cold head state root corrupt")
	tests := []struct {
		name   string
		method string
		params []interface{}
	}{
		{
			name:   "balance",
			method: "eth_getBalance",
			params: []interface{}{"0x4101020304050607080900010203040506070809", "latest"},
		},
		{
			name:   "code",
			method: "eth_getCode",
			params: []interface{}{"0x4101020304050607080900010203040506070809", "latest"},
		},
		{
			name:   "storage",
			method: "eth_getStorageAt",
			params: []interface{}{"0x4101020304050607080900010203040506070809", "0x0", "latest"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := newTestServer(t, &stubBackend{liveErr: backendErr})
			defer srv.Close()
			resp := rpcCallRaw(t, srv, tt.method, tt.params)
			errObj, ok := resp["error"].(map[string]interface{})
			if !ok {
				t.Fatalf("%s error = %v, want JSON-RPC error", tt.method, resp["error"])
			}
			if errObj["message"] != backendErr.Error() {
				t.Fatalf("%s error message = %v, want %q", tt.method, errObj["message"], backendErr.Error())
			}
		})
	}
}

func TestEthCall(t *testing.T) {
	// stub returns 32-byte ABI-encoded uint256(1)
	ret := make([]byte, 32)
	ret[31] = 1
	backend := &stubBackend{callResult: ret}
	srv := newTestServer(t, backend)
	defer srv.Close()
	const toBody = "4101020304050607080900010203040506070809"
	resp := rpcCall(t, srv, "eth_call", []interface{}{
		map[string]interface{}{
			"to":   "0x" + toBody,
			"data": "0x70a08231000000000000000000000000000000000000000000000000000000000000000",
		},
		"latest",
	})
	if _, ok := resp["result"].(string); !ok {
		t.Fatalf("eth_call result should be a hex string, got %v", resp["result"])
	}
	if backend.gotCallTo == nil {
		t.Fatal("eth_call did not forward the to address")
	}
	wantTo := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, common.FromHex(toBody)...))
	if *backend.gotCallTo != wantTo {
		t.Fatalf("eth_call to = %x, want java-tron-compatible %x", *backend.gotCallTo, wantTo)
	}
}

func TestEthCallRejectsInvalidAddress(t *testing.T) {
	srv := newTestServer(t, &stubBackend{})
	defer srv.Close()
	body := bytes.NewBufferString(`{"jsonrpc":"2.0","method":"eth_call","params":[{"to":"0x420102030405060708090a0b0c0d0e0f1011121314"},"latest"],"id":1}`)
	httpResp, err := http.Post(srv.URL, "application/json", body)
	if err != nil {
		t.Fatalf("POST eth_call: %v", err)
	}
	defer httpResp.Body.Close()
	var resp map[string]interface{}
	if err := json.NewDecoder(httpResp.Body).Decode(&resp); err != nil {
		t.Fatalf("decode eth_call error: %v", err)
	}
	errObj, ok := resp["error"].(map[string]interface{})
	if !ok || errObj["code"] != float64(-32602) {
		t.Fatalf("invalid address error = %#v, want code -32602", resp["error"])
	}
}

func TestEthGetBlockByNumber_NotFound(t *testing.T) {
	srv := newTestServer(t, &stubBackend{block: nil})
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_getBlockByNumber", []interface{}{"0x9999999", false})
	if resp["result"] != nil {
		t.Fatalf("eth_getBlockByNumber not-found should return null, got %v", resp["result"])
	}
}

func TestEthGetBlockByNumber_NotFoundError(t *testing.T) {
	srv := newTestServer(t, &stubBackend{blockErr: errors.New("block 9 not found")})
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_getBlockByNumber", []interface{}{"0x9", false})
	if resp["result"] != nil {
		t.Fatalf("eth_getBlockByNumber not-found error should return null, got %v", resp["result"])
	}
}

func TestEthGetBlockByHash_NotFound(t *testing.T) {
	srv := newTestServer(t, &stubBackend{block: nil})
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_getBlockByHash", []interface{}{
		"0x0000000000000000000000000000000000000000000000000000000000000000",
		false,
	})
	if resp["result"] != nil {
		t.Fatalf("eth_getBlockByHash not-found should return null, got %v", resp["result"])
	}
}

func TestEthGetBlockLookups_PropagateBackendError(t *testing.T) {
	backendErr := errors.New("rawdb: block 1 decode: corrupt")
	tests := []struct {
		name   string
		method string
		params []interface{}
	}{
		{
			name:   "by number",
			method: "eth_getBlockByNumber",
			params: []interface{}{"0x1", false},
		},
		{
			name:   "by hash",
			method: "eth_getBlockByHash",
			params: []interface{}{
				"0x0000000000000000000000000000000000000000000000000000000000000000",
				false,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := newTestServer(t, &stubBackend{blockErr: backendErr})
			defer srv.Close()
			resp := rpcCallRaw(t, srv, tt.method, tt.params)
			errObj, ok := resp["error"].(map[string]interface{})
			if !ok {
				t.Fatalf("%s error = %v, want JSON-RPC error", tt.method, resp["error"])
			}
			if errObj["message"] != backendErr.Error() {
				t.Fatalf("%s error message = %v, want %q", tt.method, errObj["message"], backendErr.Error())
			}
		})
	}
}

func TestEthAPI_GetBlockLookups_PropagateBackendError(t *testing.T) {
	backendErr := errors.New("rawdb: block 1 decode: corrupt")
	api := jsonrpc.NewEthAPI(&stubBackend{blockErr: backendErr}, nil)

	if got, err := api.GetBlockByNumber("0x1", false); err == nil || got != nil || err.Error() != backendErr.Error() {
		t.Fatalf("EthAPI.GetBlockByNumber = %v/%v, want backend error", got, err)
	}
	if got, err := api.GetBlockByHash("0x0000000000000000000000000000000000000000000000000000000000000000", false); err == nil || got != nil || err.Error() != backendErr.Error() {
		t.Fatalf("EthAPI.GetBlockByHash = %v/%v, want backend error", got, err)
	}
}

func TestEthBlockTransactionCountAndIndexedTransactionLookups(t *testing.T) {
	block := buildFreezeBlock()
	blockHash := freezeBlockHashHex()
	txHash := freezeTxHashHex()
	txInfo := buildFreezeTxInfo()
	srv := newTestServer(t, &stubBackend{blockNumber: block.Number(), block: block, txInfos: []*corepb.TransactionInfo{txInfo}})
	defer srv.Close()

	for _, tt := range []struct {
		name   string
		method string
		params []interface{}
	}{
		{
			name:   "count by number",
			method: "eth_getBlockTransactionCountByNumber",
			params: []interface{}{"latest"},
		},
		{
			name:   "count by hash",
			method: "eth_getBlockTransactionCountByHash",
			params: []interface{}{blockHash},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp := rpcCall(t, srv, tt.method, tt.params)
			if resp["result"] != "0x1" {
				t.Fatalf("%s result = %v, want 0x1", tt.method, resp["result"])
			}
		})
	}

	for _, tt := range []struct {
		name   string
		method string
		params []interface{}
	}{
		{
			name:   "tx by number/index",
			method: "eth_getTransactionByBlockNumberAndIndex",
			params: []interface{}{"0x64", "0x0"},
		},
		{
			name:   "tx by hash/index",
			method: "eth_getTransactionByBlockHashAndIndex",
			params: []interface{}{blockHash, "0x0"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp := rpcCall(t, srv, tt.method, tt.params)
			tx, ok := resp["result"].(map[string]interface{})
			if !ok {
				t.Fatalf("%s result = %T %v, want transaction object", tt.method, resp["result"], resp["result"])
			}
			if tx["hash"] != txHash {
				t.Fatalf("%s hash = %v, want %s", tt.method, tx["hash"], txHash)
			}
			if tx["transactionIndex"] != "0x0" {
				t.Fatalf("%s transactionIndex = %v, want 0x0", tt.method, tx["transactionIndex"])
			}
		})
	}

	for _, tt := range []struct {
		name   string
		method string
		params []interface{}
	}{
		{
			name:   "tx by number/index out of range",
			method: "eth_getTransactionByBlockNumberAndIndex",
			params: []interface{}{"0x64", "0x1"},
		},
		{
			name:   "tx by hash/index out of range",
			method: "eth_getTransactionByBlockHashAndIndex",
			params: []interface{}{blockHash, "0x1"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp := rpcCall(t, srv, tt.method, tt.params)
			if resp["result"] != nil {
				t.Fatalf("%s out-of-range result = %v, want null", tt.method, resp["result"])
			}
		})
	}

	for _, tt := range []struct {
		name   string
		params []interface{}
	}{
		{name: "receipts by latest", params: []interface{}{"latest"}},
		{name: "receipts by number", params: []interface{}{"0x64"}},
		{name: "receipts by hash", params: []interface{}{blockHash}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp := rpcCall(t, srv, "eth_getBlockReceipts", tt.params)
			receipts, ok := resp["result"].([]interface{})
			if !ok || len(receipts) != 1 {
				t.Fatalf("eth_getBlockReceipts result = %T %v, want one receipt", resp["result"], resp["result"])
			}
			receipt, ok := receipts[0].(map[string]interface{})
			if !ok {
				t.Fatalf("eth_getBlockReceipts receipt = %T %v, want object", receipts[0], receipts[0])
			}
			if receipt["transactionHash"] != txHash {
				t.Fatalf("eth_getBlockReceipts transactionHash = %v, want %s", receipt["transactionHash"], txHash)
			}
			if receipt["blockNumber"] != "0x64" || receipt["transactionIndex"] != "0x0" || receipt["status"] != "0x1" {
				t.Fatalf("eth_getBlockReceipts receipt = %+v, want block/index/status pinned", receipt)
			}
		})
	}

	t.Run("receipts unknown block", func(t *testing.T) {
		unknown := newTestServer(t, &stubBackend{blockNumber: block.Number()})
		defer unknown.Close()
		resp := rpcCall(t, unknown, "eth_getBlockReceipts", []interface{}{"0x64"})
		if resp["result"] != nil {
			t.Fatalf("eth_getBlockReceipts unknown block = %v, want null", resp["result"])
		}
	})
}

func TestEthUncleLookupsReturnEmptyForTRONBlocks(t *testing.T) {
	block := buildFreezeBlock()
	blockHash := freezeBlockHashHex()
	srv := newTestServer(t, &stubBackend{blockNumber: block.Number(), block: block})
	defer srv.Close()

	for _, tt := range []struct {
		name   string
		method string
		params []interface{}
		want   interface{}
	}{
		{
			name:   "count by number",
			method: "eth_getUncleCountByBlockNumber",
			params: []interface{}{"latest"},
			want:   "0x0",
		},
		{
			name:   "count by hash",
			method: "eth_getUncleCountByBlockHash",
			params: []interface{}{blockHash},
			want:   "0x0",
		},
		{
			name:   "uncle by number/index",
			method: "eth_getUncleByBlockNumberAndIndex",
			params: []interface{}{"0x64", "0x0"},
		},
		{
			name:   "uncle by hash/index",
			method: "eth_getUncleByBlockHashAndIndex",
			params: []interface{}{blockHash, "0x0"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp := rpcCall(t, srv, tt.method, tt.params)
			if resp["result"] != tt.want {
				t.Fatalf("%s result = %v, want %v", tt.method, resp["result"], tt.want)
			}
		})
	}

	unknown := newTestServer(t, &stubBackend{blockNumber: block.Number()})
	defer unknown.Close()
	for _, tt := range []struct {
		name   string
		method string
		params []interface{}
	}{
		{
			name:   "unknown count by number",
			method: "eth_getUncleCountByBlockNumber",
			params: []interface{}{"0x64"},
		},
		{
			name:   "unknown count by hash",
			method: "eth_getUncleCountByBlockHash",
			params: []interface{}{blockHash},
		},
		{
			name:   "unknown uncle by number/index",
			method: "eth_getUncleByBlockNumberAndIndex",
			params: []interface{}{"0x64", "0x0"},
		},
		{
			name:   "unknown uncle by hash/index",
			method: "eth_getUncleByBlockHashAndIndex",
			params: []interface{}{blockHash, "0x0"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp := rpcCall(t, unknown, tt.method, tt.params)
			if resp["result"] != nil {
				t.Fatalf("%s unknown result = %v, want null", tt.method, resp["result"])
			}
		})
	}
}

func TestEthIndexedBlockLookups_PropagateBackendError(t *testing.T) {
	backendErr := errors.New("rawdb: block 1 decode: corrupt")
	tests := []struct {
		name   string
		method string
		params []interface{}
	}{
		{
			name:   "count by number",
			method: "eth_getBlockTransactionCountByNumber",
			params: []interface{}{"0x1"},
		},
		{
			name:   "count by hash",
			method: "eth_getBlockTransactionCountByHash",
			params: []interface{}{"0x0000000000000000000000000000000000000000000000000000000000000000"},
		},
		{
			name:   "uncle count by number",
			method: "eth_getUncleCountByBlockNumber",
			params: []interface{}{"0x1"},
		},
		{
			name:   "uncle count by hash",
			method: "eth_getUncleCountByBlockHash",
			params: []interface{}{"0x0000000000000000000000000000000000000000000000000000000000000000"},
		},
		{
			name:   "uncle by number/index",
			method: "eth_getUncleByBlockNumberAndIndex",
			params: []interface{}{"0x1", "0x0"},
		},
		{
			name:   "uncle by hash/index",
			method: "eth_getUncleByBlockHashAndIndex",
			params: []interface{}{"0x0000000000000000000000000000000000000000000000000000000000000000", "0x0"},
		},
		{
			name:   "tx by number/index",
			method: "eth_getTransactionByBlockNumberAndIndex",
			params: []interface{}{"0x1", "0x0"},
		},
		{
			name:   "tx by hash/index",
			method: "eth_getTransactionByBlockHashAndIndex",
			params: []interface{}{"0x0000000000000000000000000000000000000000000000000000000000000000", "0x0"},
		},
		{
			name:   "block receipts",
			method: "eth_getBlockReceipts",
			params: []interface{}{"0x1"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := newTestServer(t, &stubBackend{blockErr: backendErr})
			defer srv.Close()
			resp := rpcCallRaw(t, srv, tt.method, tt.params)
			errObj, ok := resp["error"].(map[string]interface{})
			if !ok {
				t.Fatalf("%s error = %v, want JSON-RPC error", tt.method, resp["error"])
			}
			if errObj["message"] != backendErr.Error() {
				t.Fatalf("%s error message = %v, want %q", tt.method, errObj["message"], backendErr.Error())
			}
		})
	}
}

func TestEthGetBlockReceipts_PropagatesTxInfoError(t *testing.T) {
	block := buildFreezeBlock()
	backendErr := errors.New("rawdb: transaction info block 100 decode: corrupt")
	srv := newTestServer(t, &stubBackend{blockNumber: block.Number(), block: block, txInfoErr: backendErr})
	defer srv.Close()

	resp := rpcCallRaw(t, srv, "eth_getBlockReceipts", []interface{}{"0x64"})
	errObj, ok := resp["error"].(map[string]interface{})
	if !ok {
		t.Fatalf("eth_getBlockReceipts error = %v, want JSON-RPC error", resp["error"])
	}
	if errObj["message"] != backendErr.Error() {
		t.Fatalf("eth_getBlockReceipts error message = %v, want %q", errObj["message"], backendErr.Error())
	}

	api := jsonrpc.NewEthAPI(&stubBackend{blockNumber: block.Number(), block: block, txInfoErr: backendErr}, nil)
	if got, err := api.GetBlockReceipts("0x64"); err == nil || got != nil || err.Error() != backendErr.Error() {
		t.Fatalf("EthAPI.GetBlockReceipts = %v/%v, want backend error", got, err)
	}
}

func TestEthGetBlockReceipts_RejectsIncompleteTxInfoCoverage(t *testing.T) {
	block := buildFreezeBlock()
	srv := newTestServer(t, &stubBackend{blockNumber: block.Number(), block: block})
	defer srv.Close()

	resp := rpcCallRaw(t, srv, "eth_getBlockReceipts", []interface{}{"0x64"})
	errObj, ok := resp["error"].(map[string]interface{})
	if !ok {
		t.Fatalf("eth_getBlockReceipts error = %v, want JSON-RPC error", resp["error"])
	}
	if msg, _ := errObj["message"].(string); !strings.Contains(msg, "transaction info count 0 does not match block transaction count 1") {
		t.Fatalf("eth_getBlockReceipts error message = %v, want incomplete coverage", errObj["message"])
	}
}

func TestEthGetBlockReceipts_RejectsMismatchedTxInfoID(t *testing.T) {
	block := buildFreezeBlock()
	mismatched := buildFreezeTxInfo()
	mismatched.Id = bytes.Repeat([]byte{0xee}, common.HashLength)
	srv := newTestServer(t, &stubBackend{blockNumber: block.Number(), block: block, txInfos: []*corepb.TransactionInfo{mismatched}})
	defer srv.Close()

	resp := rpcCallRaw(t, srv, "eth_getBlockReceipts", []interface{}{"0x64"})
	errObj, ok := resp["error"].(map[string]interface{})
	if !ok {
		t.Fatalf("eth_getBlockReceipts error = %v, want JSON-RPC error", resp["error"])
	}
	if msg, _ := errObj["message"].(string); !strings.Contains(msg, "block 100 transaction 0 transaction info id 0x") || !strings.Contains(msg, "does not match transaction hash") {
		t.Fatalf("eth_getBlockReceipts error message = %v, want txInfo/hash mismatch", errObj["message"])
	}

	api := jsonrpc.NewEthAPI(&stubBackend{blockNumber: block.Number(), block: block, txInfos: []*corepb.TransactionInfo{mismatched}}, nil)
	if got, err := api.GetBlockReceipts("0x64"); err == nil || got != nil || !strings.Contains(err.Error(), "does not match transaction hash") {
		t.Fatalf("EthAPI.GetBlockReceipts = %v/%v, want txInfo/hash mismatch", got, err)
	}
}

func TestEthGetBlockReceipts_RejectsMismatchedTxInfoBlockNumber(t *testing.T) {
	block := buildFreezeBlock()
	mismatched := buildFreezeTxInfo()
	mismatched.BlockNumber = int64(block.Number()) + 1
	srv := newTestServer(t, &stubBackend{blockNumber: block.Number(), block: block, txInfos: []*corepb.TransactionInfo{mismatched}})
	defer srv.Close()

	resp := rpcCallRaw(t, srv, "eth_getBlockReceipts", []interface{}{"0x64"})
	errObj, ok := resp["error"].(map[string]interface{})
	if !ok {
		t.Fatalf("eth_getBlockReceipts error = %v, want JSON-RPC error", resp["error"])
	}
	if msg, _ := errObj["message"].(string); !strings.Contains(msg, "block 100 transaction 0 transaction info block number 101 does not match block 100") {
		t.Fatalf("eth_getBlockReceipts error message = %v, want txInfo block-number mismatch", errObj["message"])
	}

	api := jsonrpc.NewEthAPI(&stubBackend{blockNumber: block.Number(), block: block, txInfos: []*corepb.TransactionInfo{mismatched}}, nil)
	if got, err := api.GetBlockReceipts("0x64"); err == nil || got != nil || !strings.Contains(err.Error(), "transaction info block number 101 does not match block 100") {
		t.Fatalf("EthAPI.GetBlockReceipts = %v/%v, want txInfo block-number mismatch", got, err)
	}
}

func TestEthGetBlockReceipts_UsesBlockGlobalLogIndexes(t *testing.T) {
	block, infos := buildReceiptLogIndexBlock()
	infos[0].Receipt = &corepb.ResourceReceipt{EnergyUsageTotal: 16}
	infos[1].Receipt = &corepb.ResourceReceipt{EnergyUsageTotal: 32}
	srv := newTestServer(t, &stubBackend{blockNumber: block.Number(), block: block, txInfos: infos})
	defer srv.Close()

	resp := rpcCall(t, srv, "eth_getBlockReceipts", []interface{}{"0x64"})
	receipts, ok := resp["result"].([]interface{})
	if !ok || len(receipts) != 2 {
		t.Fatalf("eth_getBlockReceipts result = %T %v, want two receipts", resp["result"], resp["result"])
	}
	if got := receiptLogIndexes(t, receipts[0]); !stringSlicesEqual(got, []string{"0x0"}) {
		t.Fatalf("first receipt log indexes = %v, want [0x0]", got)
	}
	if got := receiptLogIndexes(t, receipts[1]); !stringSlicesEqual(got, []string{"0x1", "0x2"}) {
		t.Fatalf("second receipt log indexes = %v, want [0x1 0x2]", got)
	}

	api := jsonrpc.NewEthAPI(&stubBackend{blockNumber: block.Number(), block: block, txInfos: infos}, nil)
	got, err := api.GetBlockReceipts("0x64")
	if err != nil {
		t.Fatalf("EthAPI.GetBlockReceipts: %v", err)
	}
	rawAPIReceipts, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal EthAPI.GetBlockReceipts: %v", err)
	}
	var apiReceipts []interface{}
	if err := json.Unmarshal(rawAPIReceipts, &apiReceipts); err != nil || len(apiReceipts) != 2 {
		t.Fatalf("EthAPI.GetBlockReceipts = %s (err=%v), want two receipts", rawAPIReceipts, err)
	}
	if got := receiptLogIndexes(t, apiReceipts[1]); !stringSlicesEqual(got, []string{"0x1", "0x2"}) {
		t.Fatalf("EthAPI second receipt log indexes = %v, want [0x1 0x2]", got)
	}

	second := apiReceipts[1].(map[string]interface{})
	if got := second["cumulativeGasUsed"]; got != "0x30" {
		t.Fatalf("second cumulative gas = %v, want 0x30", got)
	}
	if got := second["logs"].([]interface{})[0].(map[string]interface{})["blockTimestamp"]; got != "0x1e" {
		t.Fatalf("second log timestamp = %v, want 0x1e", got)
	}
}

func buildReceiptLogIndexBlock() (*types.Block, []*corepb.TransactionInfo) {
	tx1PB := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp:  10_001,
			Expiration: 20_001,
			Data:       []byte{0x01},
		},
	}
	tx2PB := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp:  10_002,
			Expiration: 20_002,
			Data:       []byte{0x02},
		},
	}
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    100,
				Timestamp: 30_000,
			},
		},
		Transactions: []*corepb.Transaction{tx1PB, tx2PB},
	})
	txs := block.Transactions()
	log := func(seed byte) *corepb.TransactionInfo_Log {
		return &corepb.TransactionInfo_Log{
			Address: bytes.Repeat([]byte{seed}, 20),
			Topics:  [][]byte{bytes.Repeat([]byte{seed + 1}, common.HashLength)},
			Data:    []byte{seed, seed + 2},
		}
	}
	return block, []*corepb.TransactionInfo{
		{
			Id:          append([]byte(nil), txs[0].Hash().Bytes()...),
			BlockNumber: int64(block.Number()),
			Log:         []*corepb.TransactionInfo_Log{log(0x10)},
		},
		{
			Id:          append([]byte(nil), txs[1].Hash().Bytes()...),
			BlockNumber: int64(block.Number()),
			Log:         []*corepb.TransactionInfo_Log{log(0x20), log(0x30)},
		},
	}
}

func receiptLogIndexes(t *testing.T, raw interface{}) []string {
	t.Helper()
	receipt, ok := raw.(map[string]interface{})
	if !ok {
		t.Fatalf("receipt = %T %v, want object", raw, raw)
	}
	switch logs := receipt["logs"].(type) {
	case []interface{}:
		out := make([]string, 0, len(logs))
		for _, item := range logs {
			logObj, ok := item.(map[string]interface{})
			if !ok {
				t.Fatalf("receipt log = %T %v, want object", item, item)
			}
			index, ok := logObj["logIndex"].(string)
			if !ok {
				t.Fatalf("receipt log index = %T %v, want string", logObj["logIndex"], logObj["logIndex"])
			}
			out = append(out, index)
		}
		return out
	case []map[string]interface{}:
		out := make([]string, 0, len(logs))
		for _, logObj := range logs {
			index, ok := logObj["logIndex"].(string)
			if !ok {
				t.Fatalf("receipt log index = %T %v, want string", logObj["logIndex"], logObj["logIndex"])
			}
			out = append(out, index)
		}
		return out
	default:
		t.Fatalf("receipt logs = %T %v, want array", receipt["logs"], receipt["logs"])
		return nil
	}
}

func stringSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestEthGetTransactionByHash_NotFound(t *testing.T) {
	srv := newTestServer(t, &stubBackend{tx: nil})
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_getTransactionByHash", []interface{}{
		"0x0000000000000000000000000000000000000000000000000000000000000000",
	})
	if resp["result"] != nil {
		t.Fatalf("eth_getTransactionByHash not-found should return null, got %v", resp["result"])
	}
}

func TestEthGetTransactionByHash_RejectsMissingLookupMetadata(t *testing.T) {
	block := buildFreezeBlock()
	tx := block.Transactions()[0]
	txHash := "0x" + tx.Hash().Hex()

	wrongHash := "0x" + strings.Repeat("aa", common.HashLength)
	otherTx := &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: tx.Proto().GetRawData().GetTimestamp() + 1}}
	tests := []struct {
		name    string
		hash    string
		backend *stubBackend
		want    string
	}{
		{
			name: "missing block",
			hash: txHash,
			backend: &stubBackend{
				tx:      tx.Proto(),
				txBlock: nil,
				txIndex: 0,
			},
			want: "transaction lookup for " + txHash + " is missing block metadata",
		},
		{
			name: "missing index",
			hash: txHash,
			backend: &stubBackend{
				tx:      tx.Proto(),
				txBlock: block,
				txIndex: -1,
			},
			want: "transaction lookup for " + txHash + " is missing index metadata",
		},
		{
			name: "index out of range",
			hash: txHash,
			backend: &stubBackend{
				tx:      tx.Proto(),
				txBlock: block,
				txIndex: 1,
			},
			want: "transaction lookup for " + txHash + " has index 1 outside block 100 transaction count 1",
		},
		{
			name: "block index hash mismatch",
			hash: wrongHash,
			backend: &stubBackend{
				tx:      tx.Proto(),
				txBlock: block,
				txIndex: 0,
			},
			want: "transaction lookup for " + wrongHash + " points to block 100 index 0 with hash " + txHash,
		},
		{
			name: "returned transaction hash mismatch",
			hash: txHash,
			backend: &stubBackend{
				tx:      otherTx,
				txBlock: block,
				txIndex: 0,
			},
			want: "transaction lookup for " + txHash + " returned transaction hash 0x" + types.NewTransactionFromPB(otherTx).Hash().Hex(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := newTestServer(t, tt.backend)
			defer srv.Close()
			resp := rpcCallRaw(t, srv, "eth_getTransactionByHash", []interface{}{tt.hash})
			errObj, ok := resp["error"].(map[string]interface{})
			if !ok {
				t.Fatalf("eth_getTransactionByHash error = %v, want JSON-RPC error", resp["error"])
			}
			if errObj["message"] != tt.want {
				t.Fatalf("eth_getTransactionByHash error message = %v, want %q", errObj["message"], tt.want)
			}
		})
	}
}

func TestEthGetTransactionReceipt_NotFound(t *testing.T) {
	srv := newTestServer(t, &stubBackend{txInfo: nil})
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_getTransactionReceipt", []interface{}{
		"0x0000000000000000000000000000000000000000000000000000000000000000",
	})
	if resp["result"] != nil {
		t.Fatalf("eth_getTransactionReceipt not-found should return null, got %v", resp["result"])
	}
}

func TestEthGetTransactionReceipt_PropagatesTxLookupError(t *testing.T) {
	backendErr := errors.New("rawdb: block 1 decode: corrupt")
	srv := newTestServer(t, &stubBackend{
		txInfo: &corepb.TransactionInfo{},
		txErr:  backendErr,
	})
	defer srv.Close()

	resp := rpcCallRaw(t, srv, "eth_getTransactionReceipt", []interface{}{
		"0x0000000000000000000000000000000000000000000000000000000000000000",
	})
	errObj, ok := resp["error"].(map[string]interface{})
	if !ok {
		t.Fatalf("eth_getTransactionReceipt error = %v, want JSON-RPC error", resp["error"])
	}
	if errObj["message"] != backendErr.Error() {
		t.Fatalf("eth_getTransactionReceipt error message = %v, want %q", errObj["message"], backendErr.Error())
	}
}

func TestEthGetTransactionReceipt_RejectsReceiptWithoutTransactionLookup(t *testing.T) {
	txHash := "0x00000000000000000000000000000000000000000000000000000000000000aa"
	srv := newTestServer(t, &stubBackend{
		txInfo: &corepb.TransactionInfo{},
	})
	defer srv.Close()

	resp := rpcCallRaw(t, srv, "eth_getTransactionReceipt", []interface{}{txHash})
	errObj, ok := resp["error"].(map[string]interface{})
	if !ok {
		t.Fatalf("eth_getTransactionReceipt error = %v, want JSON-RPC error", resp["error"])
	}
	if msg, _ := errObj["message"].(string); !strings.Contains(msg, "transaction receipt exists for "+txHash+" but transaction lookup is missing") {
		t.Fatalf("eth_getTransactionReceipt error message = %v, want receipt/tx lookup mismatch", errObj["message"])
	}
}

func TestEthGetTransactionReceipt_RejectsMismatchedTxInfoID(t *testing.T) {
	block := buildFreezeBlock()
	tx := block.Transactions()[0]
	txHash := "0x" + tx.Hash().Hex()
	mismatched := buildFreezeTxInfo()
	mismatched.Id = bytes.Repeat([]byte{0xdd}, common.HashLength)
	srv := newTestServer(t, &stubBackend{
		txInfo:  mismatched,
		tx:      tx.Proto(),
		txBlock: block,
		txIndex: 0,
	})
	defer srv.Close()

	resp := rpcCallRaw(t, srv, "eth_getTransactionReceipt", []interface{}{txHash})
	errObj, ok := resp["error"].(map[string]interface{})
	if !ok {
		t.Fatalf("eth_getTransactionReceipt error = %v, want JSON-RPC error", resp["error"])
	}
	if msg, _ := errObj["message"].(string); !strings.Contains(msg, "transaction receipt "+txHash+" transaction info id 0x") || !strings.Contains(msg, "does not match transaction hash") {
		t.Fatalf("eth_getTransactionReceipt error message = %v, want txInfo/hash mismatch", errObj["message"])
	}
}

func TestEthGetTransactionReceipt_RejectsMismatchedTxInfoBlockNumber(t *testing.T) {
	block := buildFreezeBlock()
	tx := block.Transactions()[0]
	txHash := "0x" + tx.Hash().Hex()
	mismatched := buildFreezeTxInfo()
	mismatched.BlockNumber = int64(block.Number()) + 1
	srv := newTestServer(t, &stubBackend{
		txInfo:  mismatched,
		tx:      tx.Proto(),
		txBlock: block,
		txIndex: 0,
	})
	defer srv.Close()

	resp := rpcCallRaw(t, srv, "eth_getTransactionReceipt", []interface{}{txHash})
	errObj, ok := resp["error"].(map[string]interface{})
	if !ok {
		t.Fatalf("eth_getTransactionReceipt error = %v, want JSON-RPC error", resp["error"])
	}
	if msg, _ := errObj["message"].(string); !strings.Contains(msg, "transaction receipt "+txHash+" transaction info block number 101 does not match block 100") {
		t.Fatalf("eth_getTransactionReceipt error message = %v, want txInfo block-number mismatch", errObj["message"])
	}
}

func TestEthGetTransactionReceipt_RejectsMismatchedLookupMetadata(t *testing.T) {
	block := buildFreezeBlock()
	tx := block.Transactions()[0]
	txHash := "0x" + tx.Hash().Hex()
	srv := newTestServer(t, &stubBackend{
		txInfo:  buildFreezeTxInfo(),
		tx:      tx.Proto(),
		txBlock: block,
		txIndex: 1,
	})
	defer srv.Close()

	resp := rpcCallRaw(t, srv, "eth_getTransactionReceipt", []interface{}{txHash})
	errObj, ok := resp["error"].(map[string]interface{})
	if !ok {
		t.Fatalf("eth_getTransactionReceipt error = %v, want JSON-RPC error", resp["error"])
	}
	if want := "transaction lookup for " + txHash + " has index 1 outside block 100 transaction count 1"; errObj["message"] != want {
		t.Fatalf("eth_getTransactionReceipt error message = %v, want %q", errObj["message"], want)
	}
}

func TestEthGetTransactionReceipt_CumulativeGasIncludesEarlierTransactions(t *testing.T) {
	block, infos := buildReceiptLogIndexBlock()
	infos[0].Receipt = &corepb.ResourceReceipt{EnergyUsageTotal: 16}
	infos[1].Receipt = &corepb.ResourceReceipt{EnergyUsageTotal: 32}
	infos[1].Log = nil
	tx := block.Transactions()[1]
	txHash := "0x" + tx.Hash().Hex()
	backend := &stubBackend{
		blockNumber: block.Number(),
		txInfo:      infos[1],
		tx:          tx.Proto(),
		txBlock:     block,
		txIndex:     1,
		txInfos:     infos,
	}
	srv := newTestServer(t, backend)
	defer srv.Close()

	resp := rpcCall(t, srv, "eth_getTransactionReceipt", []interface{}{txHash})
	receipt, ok := resp["result"].(map[string]interface{})
	if !ok {
		t.Fatalf("eth_getTransactionReceipt result = %T %v, want receipt", resp["result"], resp["result"])
	}
	if receipt["cumulativeGasUsed"] != "0x30" || receipt["effectiveGasPrice"] != "0x64" {
		t.Fatalf("receipt economic fields = %v; want total 0x30 and price 0x64", receipt)
	}

	api := jsonrpc.NewEthAPI(backend, nil)
	got, err := api.GetTransactionReceipt(txHash)
	if err != nil {
		t.Fatalf("EthAPI.GetTransactionReceipt: %v", err)
	}
	rawAPIReceipt, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal EthAPI.GetTransactionReceipt: %v", err)
	}
	var apiReceipt map[string]interface{}
	if err := json.Unmarshal(rawAPIReceipt, &apiReceipt); err != nil {
		t.Fatalf("EthAPI.GetTransactionReceipt = %s (err=%v), want receipt", rawAPIReceipt, err)
	}
	if apiReceipt["cumulativeGasUsed"] != "0x30" || apiReceipt["effectiveGasPrice"] != "0x64" {
		t.Fatalf("receipt economic fields = %v; want total 0x30 and price 0x64", apiReceipt)
	}
}

func TestEthAPI_GetTransactionByHash_RejectsMissingLookupMetadata(t *testing.T) {
	block := buildFreezeBlock()
	tx := block.Transactions()[0]
	txHash := "0x" + tx.Hash().Hex()

	tests := []struct {
		name    string
		backend *stubBackend
		want    string
	}{
		{
			name: "missing block",
			backend: &stubBackend{
				tx:      tx.Proto(),
				txBlock: nil,
				txIndex: 0,
			},
			want: "transaction lookup for " + txHash + " is missing block metadata",
		},
		{
			name: "missing index",
			backend: &stubBackend{
				tx:      tx.Proto(),
				txBlock: block,
				txIndex: -1,
			},
			want: "transaction lookup for " + txHash + " is missing index metadata",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			api := jsonrpc.NewEthAPI(tt.backend, nil)
			got, err := api.GetTransactionByHash(txHash)
			if err == nil || got != nil || err.Error() != tt.want {
				t.Fatalf("EthAPI.GetTransactionByHash = %v/%v, want %q", got, err, tt.want)
			}
		})
	}
}

func TestEthAPI_GetTransactionReceipt_PropagatesTxLookupError(t *testing.T) {
	backendErr := errors.New("rawdb: block 1 decode: corrupt")
	api := jsonrpc.NewEthAPI(&stubBackend{
		txInfo: &corepb.TransactionInfo{},
		txErr:  backendErr,
	}, nil)

	got, err := api.GetTransactionReceipt("0x0000000000000000000000000000000000000000000000000000000000000000")
	if err == nil || got != nil || err.Error() != backendErr.Error() {
		t.Fatalf("EthAPI.GetTransactionReceipt = %v/%v, want backend error", got, err)
	}
}

func TestEthAPI_GetTransactionReceipt_RejectsReceiptWithoutTransactionLookup(t *testing.T) {
	txHash := "0x00000000000000000000000000000000000000000000000000000000000000aa"
	api := jsonrpc.NewEthAPI(&stubBackend{
		txInfo: &corepb.TransactionInfo{},
	}, nil)

	got, err := api.GetTransactionReceipt(txHash)
	if err == nil || got != nil || !strings.Contains(err.Error(), "transaction receipt exists for "+txHash+" but transaction lookup is missing") {
		t.Fatalf("EthAPI.GetTransactionReceipt = %v/%v, want receipt/tx lookup mismatch", got, err)
	}
}

func TestEthAPI_GetTransactionReceipt_RejectsMismatchedTxInfoID(t *testing.T) {
	block := buildFreezeBlock()
	tx := block.Transactions()[0]
	txHash := "0x" + tx.Hash().Hex()
	mismatched := buildFreezeTxInfo()
	mismatched.Id = bytes.Repeat([]byte{0xdd}, common.HashLength)
	api := jsonrpc.NewEthAPI(&stubBackend{
		txInfo:  mismatched,
		tx:      tx.Proto(),
		txBlock: block,
		txIndex: 0,
	}, nil)

	got, err := api.GetTransactionReceipt(txHash)
	if err == nil || got != nil || !strings.Contains(err.Error(), "does not match transaction hash") {
		t.Fatalf("EthAPI.GetTransactionReceipt = %v/%v, want txInfo/hash mismatch", got, err)
	}
}

func TestEthAPI_GetTransactionReceipt_RejectsMismatchedTxInfoBlockNumber(t *testing.T) {
	block := buildFreezeBlock()
	tx := block.Transactions()[0]
	txHash := "0x" + tx.Hash().Hex()
	mismatched := buildFreezeTxInfo()
	mismatched.BlockNumber = int64(block.Number()) + 1
	api := jsonrpc.NewEthAPI(&stubBackend{
		txInfo:  mismatched,
		tx:      tx.Proto(),
		txBlock: block,
		txIndex: 0,
	}, nil)

	got, err := api.GetTransactionReceipt(txHash)
	if err == nil || got != nil || !strings.Contains(err.Error(), "transaction info block number 101 does not match block 100") {
		t.Fatalf("EthAPI.GetTransactionReceipt = %v/%v, want txInfo block-number mismatch", got, err)
	}
}

func TestEthAPI_GetTransactionReceipt_RejectsMismatchedLookupMetadata(t *testing.T) {
	block := buildFreezeBlock()
	tx := block.Transactions()[0]
	txHash := "0x" + tx.Hash().Hex()
	api := jsonrpc.NewEthAPI(&stubBackend{
		txInfo:  buildFreezeTxInfo(),
		tx:      tx.Proto(),
		txBlock: block,
		txIndex: 1,
	}, nil)

	got, err := api.GetTransactionReceipt(txHash)
	want := "transaction lookup for " + txHash + " has index 1 outside block 100 transaction count 1"
	if err == nil || got != nil || err.Error() != want {
		t.Fatalf("EthAPI.GetTransactionReceipt = %v/%v, want %q", got, err, want)
	}
}

func TestEthGetLogs_Empty(t *testing.T) {
	srv := newTestServer(t, &stubBackend{logs: nil})
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_getLogs", []interface{}{
		map[string]interface{}{"fromBlock": "0x0", "toBlock": "0x0"},
	})
	logs, ok := resp["result"].([]interface{})
	if !ok || len(logs) != 0 {
		t.Fatalf("eth_getLogs empty should return [], got %v", resp["result"])
	}
}

func TestFilterLifecycle(t *testing.T) {
	srv := newTestServer(t, &stubBackend{})
	defer srv.Close()

	// Create a log filter
	resp := rpcCall(t, srv, "eth_newFilter", []interface{}{
		map[string]interface{}{"fromBlock": "0x0", "toBlock": "latest"},
	})
	filterID, ok := resp["result"].(string)
	if !ok || len(filterID) == 0 {
		t.Fatalf("eth_newFilter: expected string ID, got %v", resp["result"])
	}

	// GetFilterChanges on empty filter should return empty list
	changesResp := rpcCall(t, srv, "eth_getFilterChanges", []interface{}{filterID})
	_, isSlice := changesResp["result"].([]interface{})
	if !isSlice {
		t.Fatalf("eth_getFilterChanges: expected slice, got %v", changesResp["result"])
	}

	// GetFilterLogs
	logsResp := rpcCall(t, srv, "eth_getFilterLogs", []interface{}{filterID})
	_, isSlice = logsResp["result"].([]interface{})
	if !isSlice {
		t.Fatalf("eth_getFilterLogs: expected slice, got %v", logsResp["result"])
	}

	// Uninstall filter
	uninstResp := rpcCall(t, srv, "eth_uninstallFilter", []interface{}{filterID})
	if uninstResp["result"] != true {
		t.Fatalf("eth_uninstallFilter: expected true, got %v", uninstResp["result"])
	}

	// Uninstall again should return false (filter gone)
	body, _ := json.Marshal(map[string]interface{}{
		"jsonrpc": "2.0", "method": "eth_uninstallFilter", "params": []interface{}{filterID}, "id": 1,
	})
	resp2, err := http.Post(srv.URL, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("eth_uninstallFilter post: %v", err)
	}
	defer resp2.Body.Close()
	var r2 map[string]interface{}
	json.NewDecoder(resp2.Body).Decode(&r2)
	if r2["result"] != false {
		t.Fatalf("eth_uninstallFilter on gone filter: expected false, got %v", r2["result"])
	}
}

func TestNewBlockFilter(t *testing.T) {
	srv := newTestServer(t, &stubBackend{})
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_newBlockFilter", []interface{}{})
	id, ok := resp["result"].(string)
	if !ok || len(id) == 0 {
		t.Fatalf("eth_newBlockFilter: expected string ID, got %v", resp["result"])
	}
	// GetFilterChanges on block filter returns empty array initially
	changesResp := rpcCall(t, srv, "eth_getFilterChanges", []interface{}{id})
	_, isSlice := changesResp["result"].([]interface{})
	if !isSlice {
		t.Fatalf("eth_getFilterChanges (block filter): expected slice, got %v", changesResp["result"])
	}
}

func TestEthEstimateGas(t *testing.T) {
	srv := newTestServer(t, &stubBackend{})
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_estimateGas", []interface{}{
		map[string]interface{}{
			"to":   "0x4101020304050607080900010203040506070809",
			"data": "0x",
		},
	})
	if _, ok := resp["result"].(string); !ok {
		t.Fatalf("eth_estimateGas: expected hex string, got %v", resp["result"])
	}
}

func TestEthGasPrice(t *testing.T) {
	srv := newTestServer(t, &stubBackend{gasPrice: 420})
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_gasPrice", []interface{}{})
	if resp["result"] != "0x1a4" {
		t.Fatalf("eth_gasPrice: expected 0x1a4, got %v", resp["result"])
	}
}

func TestWeb3Sha3(t *testing.T) {
	srv := newTestServer(t, &stubBackend{})
	defer srv.Close()
	// keccak256("") = 0xc5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470
	resp := rpcCall(t, srv, "web3_sha3", []interface{}{"0x"})
	got, ok := resp["result"].(string)
	if !ok || len(got) != 66 {
		t.Fatalf("web3_sha3: expected 66-char hex, got %v", resp["result"])
	}
}

func TestNetListening(t *testing.T) {
	t.Run("no peers", func(t *testing.T) {
		srv := newTestServer(t, &stubBackend{peerCount: 0})
		defer srv.Close()
		resp := rpcCall(t, srv, "net_listening", []interface{}{})
		if resp["result"] != false {
			t.Fatalf("net_listening with 0 peers: expected false, got %v", resp["result"])
		}
	})
	t.Run("has peers", func(t *testing.T) {
		srv := newTestServer(t, &stubBackend{peerCount: 3})
		defer srv.Close()
		resp := rpcCall(t, srv, "net_listening", []interface{}{})
		if resp["result"] != true {
			t.Fatalf("net_listening with 3 peers: expected true, got %v", resp["result"])
		}
	})
}

func TestNetPeerCount(t *testing.T) {
	srv := newTestServer(t, &stubBackend{peerCount: 7})
	defer srv.Close()
	resp := rpcCall(t, srv, "net_peerCount", []interface{}{})
	if resp["result"] != "0x7" {
		t.Fatalf("net_peerCount: expected 0x7, got %v", resp["result"])
	}
}

func TestEthAccounts(t *testing.T) {
	srv := newTestServer(t, &stubBackend{})
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_accounts", []interface{}{})
	accounts, ok := resp["result"].([]interface{})
	if !ok || len(accounts) != 0 {
		t.Fatalf("eth_accounts should return [], got %v", resp["result"])
	}
}

func TestGtronFreezerStatus(t *testing.T) {
	min, max := uint64(3), uint64(9)
	srv := newTestServer(t, &stubBackend{freezerStatus: &jsonrpc.FreezerStatus{
		Available:   true,
		HasFrozen:   true,
		FrozenMin:   &min,
		FrozenMax:   &max,
		TableCounts: map[string]uint64{"bodies": 10},
		Stage: &jsonrpc.FreezerStageStatus{
			BlockNum:  9,
			HashBound: true,
			BlockHash: "0x1234",
		},
	}})
	defer srv.Close()

	resp := rpcCall(t, srv, "gtron_freezerStatus", []interface{}{})
	result, ok := resp["result"].(map[string]interface{})
	if !ok {
		t.Fatalf("gtron_freezerStatus result = %T %v, want object", resp["result"], resp["result"])
	}
	if result["available"] != true || result["hasFrozen"] != true {
		t.Fatalf("gtron_freezerStatus flags = %+v, want available and frozen", result)
	}
	if result["frozenMin"] != float64(3) || result["frozenMax"] != float64(9) {
		t.Fatalf("gtron_freezerStatus bounds = %+v, want 3..9", result)
	}
	stage, ok := result["stage"].(map[string]interface{})
	if !ok || stage["blockNum"] != float64(9) || stage["blockHash"] != "0x1234" {
		t.Fatalf("gtron_freezerStatus stage = %+v, want block 9 hash 0x1234", result["stage"])
	}
}

func TestGtronStageStatus(t *testing.T) {
	srv := newTestServer(t, &stubBackend{stageStatus: &jsonrpc.StageStatus{
		Status:   "critical",
		Complete: false,
		Pending:  1,
		Pipeline: jsonrpc.StageStatusPipeline{
			Complete: false,
			Pending:  1,
			Tasks: []jsonrpc.StageStatusPipelineTask{{
				Stage:          "Bodies",
				Upstream:       "Headers",
				Status:         "behind",
				TargetValue:    9,
				CurrentValue:   8,
				CurrentPresent: true,
			}},
		},
		Stages: []jsonrpc.StageStatusRow{{
			Stage:     "Headers",
			Group:     "canonical",
			Present:   true,
			BlockNum:  9,
			HashBound: true,
			Verified:  "canonical",
		}},
		Issues: []string{"Bodies=8 ahead of Headers=9"},
	}})
	defer srv.Close()

	resp := rpcCall(t, srv, "gtron_stageStatus", []interface{}{})
	result, ok := resp["result"].(map[string]interface{})
	if !ok {
		t.Fatalf("gtron_stageStatus result = %T %v, want object", resp["result"], resp["result"])
	}
	if result["status"] != "critical" || result["pending"] != float64(1) {
		t.Fatalf("gtron_stageStatus summary = %+v, want critical pending=1", result)
	}
	pipeline, ok := result["pipeline"].(map[string]interface{})
	if !ok || pipeline["pending"] != float64(1) {
		t.Fatalf("gtron_stageStatus pipeline = %+v, want pending=1", result["pipeline"])
	}
}

func TestWriteMethodsNotAvailable(t *testing.T) {
	srv := newTestServer(t, &stubBackend{})
	defer srv.Close()
	for _, method := range []string{"eth_sendRawTransaction", "eth_sendTransaction", "eth_sign", "eth_signTransaction"} {
		body, _ := json.Marshal(map[string]interface{}{
			"jsonrpc": "2.0", "method": method, "params": []interface{}{}, "id": 1,
		})
		resp, err := http.Post(srv.URL, "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("%s: %v", method, err)
		}
		defer resp.Body.Close()
		var result map[string]interface{}
		json.NewDecoder(resp.Body).Decode(&result)
		errField, hasErr := result["error"].(map[string]interface{})
		if !hasErr {
			t.Fatalf("%s should return an error, got %v", method, result)
		}
		if errField["code"] != float64(-32601) {
			t.Fatalf("%s error code: expected -32601, got %v", method, errField["code"])
		}
	}
}

func TestBatchRequest(t *testing.T) {
	srv := newTestServer(t, &stubBackend{chainID: 1, blockNumber: 5})
	defer srv.Close()

	body, _ := json.Marshal([]map[string]interface{}{
		{"jsonrpc": "2.0", "method": "eth_chainId", "params": []interface{}{}, "id": 1},
		{"jsonrpc": "2.0", "method": "eth_blockNumber", "params": []interface{}{}, "id": 2},
	})
	resp, err := http.Post(srv.URL, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var results []map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&results); err != nil {
		t.Fatalf("decode batch: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("batch: expected 2 responses, got %d", len(results))
	}
	for _, r := range results {
		if _, hasErr := r["error"]; hasErr {
			t.Fatalf("batch item has error: %v", r["error"])
		}
	}
}

func TestFinalizedBlockSelectors(t *testing.T) {
	block, infos := buildReceiptLogIndexBlock()
	stub := &stubBackend{
		blockNumber:        101,
		solidifiedBlockNum: 100,
		txInfos:            infos,
		getBlockByNumber: func(number uint64) (*types.Block, error) {
			if number == 100 {
				return block, nil
			}
			return nil, nil
		},
		getLogs: func(filter jsonrpc.LogFilter) ([]*jsonrpc.RPCLog, error) {
			if filter.FromBlock != nil && *filter.FromBlock == 100 && filter.ToBlock != nil && *filter.ToBlock == 100 {
				return []*jsonrpc.RPCLog{{BlockNumber: "0x64"}}, nil
			}
			return nil, nil
		},
	}
	api := jsonrpc.NewEthAPI(stub, nil)
	got, err := api.GetBlockByNumber("FINALIZED", false)
	if err != nil || got == nil {
		t.Fatalf("finalized block = %v, %v", got, err)
	}
	rawFinalized, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal finalized block: %v", err)
	}
	var finalizedObj map[string]interface{}
	if err := json.Unmarshal(rawFinalized, &finalizedObj); err != nil || finalizedObj["number"] != "0x64" {
		t.Fatalf("finalized block = %s, %v", rawFinalized, err)
	}
	if count, err := api.GetBlockTransactionCountByNumber("finalized"); err != nil || count != "0x2" {
		t.Fatalf("finalized tx count = %v, %v", count, err)
	}
	srv := newTestServer(t, stub)
	defer srv.Close()
	resp := rpcCall(t, srv, "eth_getLogs", []interface{}{map[string]string{
		"fromBlock": "FINALIZED",
		"toBlock":   "finalized",
	}})
	if logs, ok := resp["result"].([]interface{}); !ok || len(logs) != 1 {
		t.Fatalf("finalized logs = %v; want one log", resp)
	}
}

func TestReceiptContractAddresses(t *testing.T) {
	const ownerHex = "0x0000000000000000000000000000000000000011"
	const targetHex = "0x0000000000000000000000000000000000000022"
	owner := common.FromHex("41" + ownerHex[2:])
	target := common.FromHex("41" + targetHex[2:])
	for _, tc := range []struct {
		kind         corepb.Transaction_Contract_ContractType
		message      proto.Message
		to, deployed any
	}{
		{corepb.Transaction_Contract_TriggerSmartContract, &contractpb.TriggerSmartContract{OwnerAddress: owner, ContractAddress: target}, targetHex, nil},
		{corepb.Transaction_Contract_CreateSmartContract, &contractpb.CreateSmartContract{OwnerAddress: owner}, nil, targetHex},
		{corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{OwnerAddress: owner, ToAddress: target}, targetHex, nil},
		{corepb.Transaction_Contract_ProposalCreateContract, &contractpb.ProposalCreateContract{OwnerAddress: owner}, nil, nil},
		{corepb.Transaction_Contract_ProposalApproveContract, &contractpb.ProposalApproveContract{OwnerAddress: owner}, nil, nil},
	} {
		t.Run(tc.kind.String(), func(t *testing.T) {
			parameter, err := anypb.New(tc.message)
			if err != nil {
				t.Fatal(err)
			}
			tx := &corepb.Transaction{RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{Type: tc.kind, Parameter: parameter}},
			}}
			block := types.NewBlockFromPB(&corepb.Block{
				BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: 3000}},
				Transactions: []*corepb.Transaction{tx},
			})
			hash := block.Transactions()[0].Hash()
			info := &corepb.TransactionInfo{Id: hash.Bytes(), BlockNumber: 1, ContractAddress: target}
			backend := &stubBackend{blockNumber: 1, block: block, txBlock: block, tx: tx, txInfo: info, txInfos: []*corepb.TransactionInfo{info}}
			server := newTestServer(t, backend)
			defer server.Close()
			single := rpcCall(t, server, "eth_getTransactionReceipt", []any{"0x" + hash.Hex()})
			batch := rpcCall(t, server, "eth_getBlockReceipts", []any{"0x1"})
			batchReceipts, ok := batch["result"].([]any)
			if !ok || len(batchReceipts) != 1 {
				t.Fatalf("batch receipt: %v", batch)
			}
			for _, item := range []any{single["result"], batchReceipts[0]} {
				receipt, ok := item.(map[string]any)
				if !ok || receipt["from"] != ownerHex || receipt["to"] != tc.to || receipt["contractAddress"] != tc.deployed {
					t.Fatalf("receipt addresses = %+v, want from %v to %v contract %v", item, ownerHex, tc.to, tc.deployed)
				}
			}
		})
	}
}

type fastReceiptStubBackend struct {
	*stubBackend
	fastInfo       *corepb.TransactionInfo
	fastTx         *corepb.Transaction
	fastBlock      *types.Block
	fastIndex      int
	fastBlockInfos []*corepb.TransactionInfo
	fastCalls      int
	infoCalls      int
	txCalls        int
	blockInfoCalls int
}

func (b *fastReceiptStubBackend) GetTransactionReceiptData(_ common.Hash) (*corepb.TransactionInfo, *corepb.Transaction, *types.Block, int, []*corepb.TransactionInfo, error) {
	b.fastCalls++
	return b.fastInfo, b.fastTx, b.fastBlock, b.fastIndex, b.fastBlockInfos, nil
}

func (b *fastReceiptStubBackend) GetTransactionInfo(hash common.Hash) (*corepb.TransactionInfo, error) {
	b.infoCalls++
	return b.stubBackend.GetTransactionInfo(hash)
}

func (b *fastReceiptStubBackend) GetTransactionByHash(hash common.Hash) (*corepb.Transaction, *types.Block, int, error) {
	b.txCalls++
	return b.stubBackend.GetTransactionByHash(hash)
}

func (b *fastReceiptStubBackend) GetTransactionInfoByBlockNum(blockNum uint64) ([]*corepb.TransactionInfo, error) {
	b.blockInfoCalls++
	return b.stubBackend.GetTransactionInfoByBlockNum(blockNum)
}

func TestGetTransactionReceiptFastPathParity(t *testing.T) {
	block, infos := buildReceiptLogIndexBlock()
	// Strip per-tx IDs on blockInfos to verify compact receipt cumulative progress skips redundant hashing.
	compactInfos := make([]*corepb.TransactionInfo, len(infos))
	for i, info := range infos {
		cloned := proto.Clone(info).(*corepb.TransactionInfo)
		cloned.Id = nil
		compactInfos[i] = cloned
	}
	targetIdx := 1
	targetTx := block.Transactions()[targetIdx].Proto()
	targetHash := block.Transactions()[targetIdx].Hash()
	targetInfo := proto.Clone(infos[targetIdx]).(*corepb.TransactionInfo)
	targetInfo.Id = targetHash.Bytes()

	base := &stubBackend{
		blockNumber: 100,
		block:       block,
		tx:          targetTx,
		txBlock:     block,
		txIndex:     targetIdx,
		txInfo:      targetInfo,
		txInfos:     compactInfos,
	}
	fast := &fastReceiptStubBackend{
		stubBackend:    base,
		fastInfo:       targetInfo,
		fastTx:         targetTx,
		fastBlock:      block,
		fastIndex:      targetIdx,
		fastBlockInfos: compactInfos,
	}

	stdSrv := newTestServer(t, base)
	defer stdSrv.Close()
	fastSrv := newTestServer(t, fast)
	defer fastSrv.Close()

	hashHex := "0x" + targetHash.Hex()
	wantResp := rpcCall(t, stdSrv, "eth_getTransactionReceipt", []any{hashHex})
	gotResp := rpcCall(t, fastSrv, "eth_getTransactionReceipt", []any{hashHex})

	wantJSON, _ := json.Marshal(wantResp["result"])
	gotJSON, _ := json.Marshal(gotResp["result"])
	if string(gotJSON) != string(wantJSON) {
		t.Fatalf("fast receipt mismatch:\ngot:  %s\nwant: %s", gotJSON, wantJSON)
	}
	if fast.fastCalls != 1 || fast.infoCalls != 0 || fast.txCalls != 0 || fast.blockInfoCalls != 0 {
		t.Fatalf("unexpected backend call counts: fast=%d info=%d tx=%d blockInfo=%d, want 1/0/0/0",
			fast.fastCalls, fast.infoCalls, fast.txCalls, fast.blockInfoCalls)
	}

	// Verify EthAPI reflection path also uses the fast path with identical output.
	ethAPI := jsonrpc.NewEthAPI(fast, nil)
	ethResult, err := ethAPI.GetTransactionReceipt(hashHex)
	if err != nil {
		t.Fatalf("EthAPI.GetTransactionReceipt: %v", err)
	}
	ethJSON, _ := json.Marshal(ethResult)
	if string(ethJSON) != string(wantJSON) {
		t.Fatalf("EthAPI fast receipt mismatch:\ngot:  %s\nwant: %s", ethJSON, wantJSON)
	}
	if fast.fastCalls != 2 || fast.infoCalls != 0 || fast.txCalls != 0 || fast.blockInfoCalls != 0 {
		t.Fatalf("unexpected EthAPI call counts: fast=%d info=%d tx=%d blockInfo=%d, want 2/0/0/0",
			fast.fastCalls, fast.infoCalls, fast.txCalls, fast.blockInfoCalls)
	}

	// Verify partial fast-path response (legacy/cold fallback with tx==nil) falls back cleanly.
	fallback := &fastReceiptStubBackend{
		stubBackend: base,
		fastInfo:    targetInfo,
	}
	fallbackSrv := newTestServer(t, fallback)
	defer fallbackSrv.Close()
	fbResp := rpcCall(t, fallbackSrv, "eth_getTransactionReceipt", []any{hashHex})
	fbJSON, _ := json.Marshal(fbResp["result"])
	if string(fbJSON) != string(wantJSON) {
		t.Fatalf("fallback receipt mismatch:\ngot:  %s\nwant: %s", fbJSON, wantJSON)
	}
	if fallback.fastCalls != 1 || fallback.txCalls != 1 || fallback.blockInfoCalls != 1 {
		t.Fatalf("unexpected fallback call counts: fast=%d tx=%d blockInfo=%d, want 1/1/1",
			fallback.fastCalls, fallback.txCalls, fallback.blockInfoCalls)
	}
}
