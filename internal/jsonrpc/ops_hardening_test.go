package jsonrpc_test

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"github.com/tronprotocol/go-tron/vm/tracers"
	"google.golang.org/protobuf/proto"
)

type timeoutObserveBackend struct {
	*stubBackend
	canceled chan error
}

func (b *timeoutObserveBackend) CallContext(ctx context.Context, from, to *common.Address, data []byte, value int64) ([]byte, error) {
	<-ctx.Done()
	select {
	case b.canceled <- ctx.Err():
	default:
	}
	return nil, ctx.Err()
}

func (b *timeoutObserveBackend) EstimateGasContext(_ context.Context, _, _ *common.Address, _ []byte, _ int64) (uint64, error) {
	return 21000, nil
}

func TestJSONRPC_ServerBindAddrAndWriteTimeoutCancelsSlowRequest(t *testing.T) {
	be := &timeoutObserveBackend{
		stubBackend: &stubBackend{blockNumber: 10},
		canceled:    make(chan error, 1),
	}
	srv := jsonrpc.NewServerWithOptions(be, 0, jsonrpc.ServerOptions{
		Addr:         "127.0.0.1",
		WriteTimeout: 250 * time.Millisecond,
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop() })

	addr := srv.ListenAddr()
	if !strings.HasPrefix(addr, "127.0.0.1:") {
		t.Fatalf("ListenAddr = %q, want 127.0.0.1:*", addr)
	}

	start := time.Now()
	body := `{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"0x1111111111111111111111111111111111111111","data":"0x"},"latest"]}`
	_, errObj := postRPC(t, "http://"+addr, body)
	elapsed := time.Since(start)
	if errObj == nil || !strings.Contains(strings.ToLower(errObj.Message), "timed out") {
		t.Fatalf("slow eth_call errObj = %+v, want request timed out", errObj)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("slow eth_call took %v, expected ~150ms (WriteTimeout=250ms)", elapsed)
	}
	select {
	case err := <-be.canceled:
		if err == nil {
			t.Fatal("expected non-nil context cancellation error")
		}
	case <-time.After(time.Second):
		t.Fatal("backend CallContext never observed context cancellation")
	}
}

func TestJSONRPC_CORSAllowDenyPreflightAndWebSocketOrigin(t *testing.T) {
	be := &stubBackend{blockNumber: 42}
	srv := jsonrpc.NewServerWithOptions(be, 0, jsonrpc.ServerOptions{
		CORSAllowedOrigins: []string{"https://app.example", "http://localhost:3000"},
	})
	defer srv.Stop()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Allowed OPTIONS preflight
	preReq, _ := http.NewRequest(http.MethodOptions, ts.URL, nil)
	preReq.Header.Set("Origin", "https://app.example")
	preReq.Header.Set("Access-Control-Request-Method", "POST")
	preReq.Header.Set("Access-Control-Request-Headers", "Content-Type")
	preResp, err := http.DefaultClient.Do(preReq)
	if err != nil {
		t.Fatal(err)
	}
	preResp.Body.Close()
	if preResp.StatusCode != http.StatusNoContent {
		t.Fatalf("allowed preflight status = %d, want 204", preResp.StatusCode)
	}
	if preResp.Header.Get("Access-Control-Allow-Origin") != "https://app.example" {
		t.Fatalf("allowed preflight ACAO = %q", preResp.Header.Get("Access-Control-Allow-Origin"))
	}
	if !strings.Contains(strings.Join(preResp.Header.Values("Vary"), ","), "Origin") {
		t.Fatalf("allowed preflight missing Vary: Origin")
	}

	// Disallowed OPTIONS preflight
	badPreReq, _ := http.NewRequest(http.MethodOptions, ts.URL, nil)
	badPreReq.Header.Set("Origin", "https://evil.example")
	badPreReq.Header.Set("Access-Control-Request-Method", "POST")
	badPreResp, err := http.DefaultClient.Do(badPreReq)
	if err != nil {
		t.Fatal(err)
	}
	badPreResp.Body.Close()
	if badPreResp.StatusCode != http.StatusForbidden {
		t.Fatalf("disallowed preflight status = %d, want 403", badPreResp.StatusCode)
	}
	if badPreResp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("disallowed preflight leaked ACAO = %q", badPreResp.Header.Get("Access-Control-Allow-Origin"))
	}

	// Allowed POST
	okPostReq, _ := http.NewRequest(http.MethodPost, ts.URL, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`))
	okPostReq.Header.Set("Content-Type", "application/json")
	okPostReq.Header.Set("Origin", "http://localhost:3000")
	okPostResp, err := http.DefaultClient.Do(okPostReq)
	if err != nil {
		t.Fatal(err)
	}
	okPostResp.Body.Close()
	if okPostResp.StatusCode != http.StatusOK || okPostResp.Header.Get("Access-Control-Allow-Origin") != "http://localhost:3000" {
		t.Fatalf("allowed POST status=%d ACAO=%q", okPostResp.StatusCode, okPostResp.Header.Get("Access-Control-Allow-Origin"))
	}

	// Disallowed POST must NOT reflect Origin
	denyPostReq, _ := http.NewRequest(http.MethodPost, ts.URL, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`))
	denyPostReq.Header.Set("Content-Type", "application/json")
	denyPostReq.Header.Set("Origin", "https://evil.example")
	denyPostResp, err := http.DefaultClient.Do(denyPostReq)
	if err != nil {
		t.Fatal(err)
	}
	denyPostResp.Body.Close()
	if denyPostResp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("disallowed POST leaked ACAO = %q", denyPostResp.Header.Get("Access-Control-Allow-Origin"))
	}

	// WebSocket Origin check matches configured CORS allowlist
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")
	// Disallowed WS Origin -> 403
	_, wsRespBad, wsErrBad := websocket.DefaultDialer.Dial(wsURL, http.Header{"Origin": []string{"https://evil.example"}})
	if wsErrBad == nil || wsRespBad == nil || wsRespBad.StatusCode != http.StatusForbidden {
		t.Fatalf("disallowed WS origin expected 403, err=%v resp=%v", wsErrBad, wsRespBad)
	}
	// Allowed WS Origin -> upgrades
	connOK, _, wsErrOK := websocket.DefaultDialer.Dial(wsURL, http.Header{"Origin": []string{"https://app.example"}})
	if wsErrOK != nil {
		t.Fatalf("allowed WS origin dial failed: %v", wsErrOK)
	}
	_ = connOK.Close()
}

func TestJSONRPC_ConfigurableMaxAddressesAndFilterLimits(t *testing.T) {
	be := &stubBackend{blockNumber: 50}
	srv := jsonrpc.NewServerWithOptions(be, 0, jsonrpc.ServerOptions{
		LogQueryLimits: jsonrpc.LogQueryLimits{
			MaxBlockRange: 5000,
			MaxSubTopics:  1000,
			MaxAddresses:  2,
		},
		MaxFilters:     2,
		MaxFilterItems: 2,
	})
	defer srv.Stop()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. eth_getLogs accepts 2 addresses, rejects 3 with -32602
	okLogs := `{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"0x1","toBlock":"0x2","address":["0x0000000000000000000000000000000000000001","0x0000000000000000000000000000000000000002"]}]}`
	if _, errObj := postRPC(t, ts.URL, okLogs); errObj != nil {
		t.Fatalf("2 addresses should pass with MaxAddresses=2: %+v", errObj)
	}
	badLogs := `{"jsonrpc":"2.0","id":2,"method":"eth_getLogs","params":[{"fromBlock":"0x1","toBlock":"0x2","address":["0x0000000000000000000000000000000000000001","0x0000000000000000000000000000000000000002","0x0000000000000000000000000000000000000003"]}]}`
	if _, errObj := postRPC(t, ts.URL, badLogs); errObj == nil || errObj.Code != -32602 || !strings.Contains(errObj.Message, "exceed max addresses: 2") {
		t.Fatalf("3 addresses error = %+v, want -32602 exceed max addresses: 2", errObj)
	}

	// 2. eth_newFilter also respects MaxAddresses=2
	badFilter := `{"jsonrpc":"2.0","id":3,"method":"eth_newFilter","params":[{"address":["0x0000000000000000000000000000000000000001","0x0000000000000000000000000000000000000002","0x0000000000000000000000000000000000000003"]}]}`
	if _, errObj := postRPC(t, ts.URL, badFilter); errObj == nil || errObj.Code != -32602 || !strings.Contains(errObj.Message, "exceed max addresses: 2") {
		t.Fatalf("eth_newFilter 3 addresses error = %+v, want -32602", errObj)
	}

	// 3. MaxFilters=2 caps concurrent eth_newBlockFilter creations
	if _, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":4,"method":"eth_newBlockFilter","params":[]}`); errObj != nil {
		t.Fatalf("1st block filter failed: %+v", errObj)
	}
	if _, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":5,"method":"eth_newBlockFilter","params":[]}`); errObj != nil {
		t.Fatalf("2nd block filter failed: %+v", errObj)
	}
	if _, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":6,"method":"eth_newBlockFilter","params":[]}`); errObj == nil || errObj.Code != -32005 {
		t.Fatalf("3rd block filter error = %+v, want -32005 filter limit reached", errObj)
	}
}

type blockFeedBackend struct {
	*stubBackend
	mu  sync.Mutex
	chs []chan<- *types.Block
}

func (b *blockFeedBackend) SubscribeBlocks(ch chan<- *types.Block) {
	b.mu.Lock()
	b.chs = append(b.chs, ch)
	b.mu.Unlock()
}

func (b *blockFeedBackend) UnsubscribeBlocks(ch chan<- *types.Block) {
	b.mu.Lock()
	for i, c := range b.chs {
		if c == ch {
			b.chs = append(b.chs[:i], b.chs[i+1:]...)
			break
		}
	}
	b.mu.Unlock()
}

func (b *blockFeedBackend) emit(blk *types.Block) {
	b.mu.Lock()
	chs := append([]chan<- *types.Block(nil), b.chs...)
	b.mu.Unlock()
	for _, ch := range chs {
		ch <- blk
	}
}

func TestJSONRPC_ConfigurableMaxFilterItemsOverflow(t *testing.T) {
	be := &blockFeedBackend{stubBackend: &stubBackend{blockNumber: 10}}
	srv := jsonrpc.NewServerWithOptions(be, 0, jsonrpc.ServerOptions{
		MaxFilters:     5,
		MaxFilterItems: 2,
	})
	defer srv.Stop()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	rawID, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":1,"method":"eth_newBlockFilter","params":[]}`)
	if errObj != nil {
		t.Fatalf("eth_newBlockFilter: %+v", errObj)
	}
	var fid string
	if err := json.Unmarshal(rawID, &fid); err != nil {
		t.Fatal(err)
	}
	for i := int64(1); i <= 3; i++ {
		be.emit(types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: i, Timestamp: i * 3000}},
		}))
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		_, errObj = postRPC(t, ts.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":2,"method":"eth_getFilterChanges","params":[%q]}`, fid))
		if errObj != nil {
			if errObj.Code != -32005 || !strings.Contains(errObj.Message, "exceeded max pending items (2)") {
				t.Fatalf("overflow error = %+v, want -32005 exceeded max pending items (2)", errObj)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for filter overflow")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestJSONRPC_ConfigurableWebSocketLimitsAndPingInterval(t *testing.T) {
	be := &stubBackend{blockNumber: 10}
	srv := jsonrpc.NewServerWithOptions(be, 0, jsonrpc.ServerOptions{
		LogQueryLimits: jsonrpc.LogQueryLimits{
			MaxAddresses: 2,
		},
		WSMaxConns:       1,
		WSMaxSubsPerConn: 2,
		WSPingInterval:   40 * time.Millisecond,
	})
	defer srv.Stop()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")
	c1, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("1st WS dial: %v", err)
	}
	defer c1.Close()

	var pings atomic.Int32
	c1.SetPingHandler(func(appData string) error {
		pings.Add(1)
		return c1.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(time.Second))
	})

	// 2nd concurrent WS connection rejected because WSMaxConns=1
	_, resp2, err2 := websocket.DefaultDialer.Dial(wsURL, nil)
	if err2 == nil || resp2 == nil || resp2.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("2nd WS conn expected 429, err=%v resp=%v", err2, resp2)
	}

	readResp := func(id int) map[string]any {
		t.Helper()
		_ = c1.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, data, err := c1.ReadMessage()
		if err != nil {
			t.Fatalf("read WS resp %d: %v", id, err)
		}
		var out map[string]any
		if err := json.Unmarshal(data, &out); err != nil {
			t.Fatalf("decode WS resp %d: %v", id, err)
		}
		return out
	}

	// WS log subscription also enforces MaxAddresses=2
	_ = c1.WriteMessage(websocket.TextMessage, []byte(`{"jsonrpc":"2.0","id":10,"method":"eth_subscribe","params":["logs",{"address":["0x0000000000000000000000000000000000000001","0x0000000000000000000000000000000000000002","0x0000000000000000000000000000000000000003"]}]}`))
	if r := readResp(10); r["error"] == nil {
		t.Fatalf("WS subscribe with 3 addresses expected error, got %+v", r)
	}

	// WSMaxSubsPerConn=2 allows 2 subscriptions, rejects 3rd
	for i := 1; i <= 2; i++ {
		_ = c1.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"eth_subscribe","params":["newHeads"]}`, i)))
		if r := readResp(i); r["result"] == nil {
			t.Fatalf("subscribe #%d expected result, got %+v", i, r)
		}
	}
	_ = c1.WriteMessage(websocket.TextMessage, []byte(`{"jsonrpc":"2.0","id":3,"method":"eth_subscribe","params":["newHeads"]}`))
	r3 := readResp(3)
	errMap, _ := r3["error"].(map[string]any)
	if errMap == nil || !strings.Contains(fmt.Sprint(errMap["message"]), "too many subscriptions") {
		t.Fatalf("3rd subscribe expected too many subscriptions error, got %+v", r3)
	}

	// Verify Ping frames arrive from WSPingInterval=40ms.
	// ReadMessage drives the gorilla/websocket PingHandler; issue a lightweight
	// request after sleeping ~100ms so at least one ping frame is processed.
	time.Sleep(110 * time.Millisecond)
	_ = c1.WriteMessage(websocket.TextMessage, []byte(`{"jsonrpc":"2.0","id":99,"method":"eth_unsubscribe","params":["0xnonexistent"]}`))
	_ = readResp(99)
	if pings.Load() < 1 {
		t.Fatalf("expected >= 1 ping frame with WSPingInterval=40ms, got %d", pings.Load())
	}
}

type eip1898TraceBackend struct {
	*stubBackend
	byNum        map[uint64]*types.Block
	byHash       map[common.Hash]*types.Block
	onTrace      func()
	gotExpNum    uint64
	gotExpHash   common.Hash
	gotExpOK     bool
	gotMultiCall bool
}

func (b *eip1898TraceBackend) GetBlockByNumber(num uint64) (*types.Block, error) {
	return b.byNum[num], nil
}

func (b *eip1898TraceBackend) GetBlockByHash(h common.Hash) (*types.Block, error) {
	return b.byHash[h], nil
}

func (b *eip1898TraceBackend) TraceCallContext(ctx context.Context, from, to *common.Address, data []byte, value int64, blockNumber *uint64, cfg *tracers.TraceConfig) (interface{}, error) {
	b.gotExpNum, b.gotExpHash, b.gotExpOK = jsonrpc.ExpectedBlockHashFromContext(ctx)
	b.gotMultiCall = false
	res, err := b.stubBackend.TraceCall(from, to, data, value, blockNumber, cfg)
	if b.onTrace != nil {
		b.onTrace()
	}
	return res, err
}

type eip1898MultiTraceBackend struct {
	*eip1898TraceBackend
}

func (b *eip1898MultiTraceBackend) TraceCallMultiContext(
	ctx context.Context, from, to *common.Address, data []byte, value int64,
	blockNumber *uint64, wantTrace, wantStateDiff bool, cfg *tracers.TraceConfig,
) ([]byte, interface{}, interface{}, error) {
	b.gotExpNum, b.gotExpHash, b.gotExpOK = jsonrpc.ExpectedBlockHashFromContext(ctx)
	b.gotMultiCall = true
	res, err := b.stubBackend.TraceCall(from, to, data, value, blockNumber, cfg)
	if b.onTrace != nil {
		b.onTrace()
	}
	if err != nil {
		return nil, nil, nil, err
	}
	var traceOut interface{}
	if wantTrace {
		traceOut = res
	}
	return []byte{0xaa}, traceOut, nil, nil
}

func TestEIP1898_DebugTraceCallAndTraceCall(t *testing.T) {
	canonBlk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 42, Timestamp: 1700000042000}},
	})
	forkBlk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 42, Timestamp: 1700000099000}},
	})
	reorgBlk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 42, Timestamp: 1700000123000}},
	})

	canonHash := "0x" + canonBlk.Hash().Hex()
	forkHash := "0x" + forkBlk.Hash().Hex()
	missingHash := "0x" + common.Hash{0xde, 0xad}.Hex()

	flatFrames := []tracers.FlatCallFrame{{
		Action:       tracers.FlatCallAction{CallType: "call"},
		Result:       &tracers.FlatCallResult{GasUsed: "0x10", Output: "0xaa"},
		TraceAddress: []int{},
		Type:         "call",
	}}

	be := &eip1898TraceBackend{
		stubBackend: &stubBackend{
			blockNumber:        100,
			solidifiedBlockNum: 88,
			traceResult:        flatFrames,
		},
		byNum:  map[uint64]*types.Block{42: canonBlk},
		byHash: map[common.Hash]*types.Block{canonBlk.Hash(): canonBlk, forkBlk.Hash(): forkBlk},
	}

	srv := jsonrpc.NewServer(be, 0)
	defer srv.Stop()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. debug_traceCall with {"blockHash": canonical}
	if _, errObj := postRPC(t, ts.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"debug_traceCall","params":[{"to":%q},{"blockHash":%q},null]}`, debugTestAddr, canonHash)); errObj != nil {
		t.Fatalf("debug_traceCall canonical blockHash failed: %+v", errObj)
	}
	if be.gotTraceBlock == nil || *be.gotTraceBlock != 42 {
		t.Fatalf("debug_traceCall canonical blockHash resolved to %v, want 42", be.gotTraceBlock)
	}

	// 2. debug_traceCall with {"blockNumber": "0x10"}
	if _, errObj := postRPC(t, ts.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":2,"method":"debug_traceCall","params":[{"to":%q},{"blockNumber":"0x10"},null]}`, debugTestAddr)); errObj != nil {
		t.Fatalf("debug_traceCall blockNumber object failed: %+v", errObj)
	}
	if be.gotTraceBlock == nil || *be.gotTraceBlock != 16 {
		t.Fatalf("debug_traceCall blockNumber object resolved to %v, want 16", be.gotTraceBlock)
	}

	// 3. debug_traceCall with {"blockNumber": "finalized"}
	if _, errObj := postRPC(t, ts.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":3,"method":"debug_traceCall","params":[{"to":%q},{"blockNumber":"finalized"},null]}`, debugTestAddr)); errObj != nil {
		t.Fatalf("debug_traceCall finalized object failed: %+v", errObj)
	}
	if be.gotTraceBlock == nil || *be.gotTraceBlock != 88 {
		t.Fatalf("debug_traceCall finalized object resolved to %v, want 88", be.gotTraceBlock)
	}

	// 4. debug_traceCall rejects unknown / non-canonical / conflicting EIP-1898 objects
	if _, errObj := postRPC(t, ts.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":4,"method":"debug_traceCall","params":[{"to":%q},{"blockHash":%q},null]}`, debugTestAddr, missingHash)); errObj == nil || !strings.Contains(errObj.Message, "block not found") {
		t.Fatalf("debug_traceCall missing hash err = %+v, want block not found", errObj)
	}
	if _, errObj := postRPC(t, ts.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":5,"method":"debug_traceCall","params":[{"to":%q},{"blockHash":%q},null]}`, debugTestAddr, forkHash)); errObj == nil || !strings.Contains(errObj.Message, "not canonical") {
		t.Fatalf("debug_traceCall fork hash err = %+v, want not canonical", errObj)
	}
	if _, errObj := postRPC(t, ts.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":6,"method":"debug_traceCall","params":[{"to":%q},{"blockNumber":"0x1","blockHash":%q},null]}`, debugTestAddr, canonHash)); errObj == nil || errObj.Code != -32602 {
		t.Fatalf("debug_traceCall both blockNumber+blockHash err = %+v, want -32602", errObj)
	}

	// 5. trace_call with {"blockHash": canonical}, {"blockNumber":"0x10"}, {"blockNumber":"finalized"}
	if _, errObj := postRPC(t, ts.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":7,"method":"trace_call","params":[{"to":%q},["trace"],{"blockHash":%q}]}`, debugTestAddr, canonHash)); errObj != nil {
		t.Fatalf("trace_call canonical blockHash failed: %+v", errObj)
	}
	if be.gotTraceBlock == nil || *be.gotTraceBlock != 42 {
		t.Fatalf("trace_call canonical blockHash resolved to %v, want 42", be.gotTraceBlock)
	}
	if _, errObj := postRPC(t, ts.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":8,"method":"trace_call","params":[{"to":%q},["trace"],{"blockNumber":"0x10"}]}`, debugTestAddr)); errObj != nil {
		t.Fatalf("trace_call blockNumber object failed: %+v", errObj)
	}
	if be.gotTraceBlock == nil || *be.gotTraceBlock != 16 {
		t.Fatalf("trace_call blockNumber object resolved to %v, want 16", be.gotTraceBlock)
	}
	if _, errObj := postRPC(t, ts.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":9,"method":"trace_call","params":[{"to":%q},["trace"],{"blockNumber":"finalized"}]}`, debugTestAddr)); errObj != nil {
		t.Fatalf("trace_call finalized object failed: %+v", errObj)
	}
	if be.gotTraceBlock == nil || *be.gotTraceBlock != 88 {
		t.Fatalf("trace_call finalized object resolved to %v, want 88", be.gotTraceBlock)
	}
	if _, errObj := postRPC(t, ts.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":10,"method":"trace_call","params":[{"to":%q},["trace"],{"blockHash":%q}]}`, debugTestAddr, forkHash)); errObj == nil || !strings.Contains(errObj.Message, "not canonical") {
		t.Fatalf("trace_call fork hash err = %+v, want not canonical", errObj)
	}

	// 6. Mid-call reorg invalidates canonical blockHash for both debug_traceCall and trace_call
	be.onTrace = func() { be.byNum[42] = reorgBlk }
	if _, errObj := postRPC(t, ts.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":11,"method":"debug_traceCall","params":[{"to":%q},{"blockHash":%q},null]}`, debugTestAddr, canonHash)); errObj == nil || !strings.Contains(errObj.Message, "no longer canonical") {
		t.Fatalf("debug_traceCall mid-call reorg err = %+v, want no longer canonical", errObj)
	}
	be.byNum[42] = canonBlk
	if _, errObj := postRPC(t, ts.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":12,"method":"trace_call","params":[{"to":%q},["trace"],{"blockHash":%q}]}`, debugTestAddr, canonHash)); errObj == nil || !strings.Contains(errObj.Message, "no longer canonical") {
		t.Fatalf("trace_call mid-call reorg err = %+v, want no longer canonical", errObj)
	}
}

func TestC01_EIP1898ExpectedBlockHashContextPropagation(t *testing.T) {
	canonBlk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 42, Timestamp: 1700000042000}},
	})
	canonHash := types.CanonicalJavaBlockHash(canonBlk)
	canonHashHex := "0x" + canonHash.Hex()

	flatFrames := []tracers.FlatCallFrame{{
		Action:       tracers.FlatCallAction{CallType: "call"},
		Result:       &tracers.FlatCallResult{GasUsed: "0x10", Output: "0xaa"},
		TraceAddress: []int{},
		Type:         "call",
	}}

	newBase := func() *eip1898TraceBackend {
		return &eip1898TraceBackend{
			stubBackend: &stubBackend{
				blockNumber:        100,
				solidifiedBlockNum: 88,
				traceResult:        flatFrames,
			},
			byNum:  map[uint64]*types.Block{42: canonBlk},
			byHash: map[common.Hash]*types.Block{canonHash: canonBlk},
		}
	}

	// 1. Fallback backend (no TraceCallMultiBackend): exercises DebugAPI.TraceCall
	//    and TraceAPI.Call fallback TraceCallContext path.
	fallbackBase := newBase()
	fallbackSrv := jsonrpc.NewServer(fallbackBase, 0)
	defer fallbackSrv.Stop()
	fallbackTS := httptest.NewServer(fallbackSrv.Handler())
	defer fallbackTS.Close()

	// debug_traceCall with {"blockHash": ...} attaches expected block hash binding.
	if _, errObj := postRPC(t, fallbackTS.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"debug_traceCall","params":[{"to":%q},{"blockHash":%q},null]}`, debugTestAddr, canonHashHex)); errObj != nil {
		t.Fatalf("debug_traceCall(blockHash): %+v", errObj)
	}
	if !fallbackBase.gotExpOK || fallbackBase.gotExpNum != 42 || fallbackBase.gotExpHash != canonHash {
		t.Fatalf("debug_traceCall expected block binding = (%d, %s, %v), want (42, %s, true)",
			fallbackBase.gotExpNum, fallbackBase.gotExpHash.Hex(), fallbackBase.gotExpOK, canonHash.Hex())
	}

	// trace_call fallback path with {"blockHash": ...} attaches expected block hash binding.
	if _, errObj := postRPC(t, fallbackTS.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":2,"method":"trace_call","params":[{"to":%q},["trace"],{"blockHash":%q}]}`, debugTestAddr, canonHashHex)); errObj != nil {
		t.Fatalf("trace_call fallback(blockHash): %+v", errObj)
	}
	if fallbackBase.gotMultiCall || !fallbackBase.gotExpOK || fallbackBase.gotExpNum != 42 || fallbackBase.gotExpHash != canonHash {
		t.Fatalf("trace_call fallback expected block binding = (multi=%v, %d, %s, %v), want (false, 42, %s, true)",
			fallbackBase.gotMultiCall, fallbackBase.gotExpNum, fallbackBase.gotExpHash.Hex(), fallbackBase.gotExpOK, canonHash.Hex())
	}

	// Non-blockHash selectors must NOT attach expected block hash binding.
	for i, sel := range []string{`{"blockNumber":"0x2a"}`, `"0x2a"`, `"latest"`, `"finalized"`} {
		if _, errObj := postRPC(t, fallbackTS.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"debug_traceCall","params":[{"to":%q},%s,null]}`, 10+i, debugTestAddr, sel)); errObj != nil {
			t.Fatalf("debug_traceCall(%s): %+v", sel, errObj)
		}
		if fallbackBase.gotExpOK {
			t.Fatalf("debug_traceCall(%s) unexpectedly attached ExpectedBlockHashFromContext", sel)
		}
		if _, errObj := postRPC(t, fallbackTS.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"trace_call","params":[{"to":%q},["trace"],%s]}`, 20+i, debugTestAddr, sel)); errObj != nil {
			t.Fatalf("trace_call(%s): %+v", sel, errObj)
		}
		if fallbackBase.gotExpOK {
			t.Fatalf("trace_call(%s) unexpectedly attached ExpectedBlockHashFromContext", sel)
		}
	}

	// 2. Multi-tracer backend (TraceCallMultiBackend): exercises TraceAPI.Call multi path.
	multiBase := newBase()
	multiSrv := jsonrpc.NewServer(&eip1898MultiTraceBackend{eip1898TraceBackend: multiBase}, 0)
	defer multiSrv.Stop()
	multiTS := httptest.NewServer(multiSrv.Handler())
	defer multiTS.Close()

	if _, errObj := postRPC(t, multiTS.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":30,"method":"trace_call","params":[{"to":%q},["trace"],{"blockHash":%q}]}`, debugTestAddr, canonHashHex)); errObj != nil {
		t.Fatalf("trace_call multi(blockHash): %+v", errObj)
	}
	if !multiBase.gotMultiCall || !multiBase.gotExpOK || multiBase.gotExpNum != 42 || multiBase.gotExpHash != canonHash {
		t.Fatalf("trace_call multi expected block binding = (multi=%v, %d, %s, %v), want (true, 42, %s, true)",
			multiBase.gotMultiCall, multiBase.gotExpNum, multiBase.gotExpHash.Hex(), multiBase.gotExpOK, canonHash.Hex())
	}
	if _, errObj := postRPC(t, multiTS.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":31,"method":"trace_call","params":[{"to":%q},["trace"],{"blockNumber":"0x2a"}]}`, debugTestAddr)); errObj != nil {
		t.Fatalf("trace_call multi(blockNumber): %+v", errObj)
	}
	if !multiBase.gotMultiCall || multiBase.gotExpOK {
		t.Fatalf("trace_call multi(blockNumber) expected multi=true expOK=false, got multi=%v expOK=%v",
			multiBase.gotMultiCall, multiBase.gotExpOK)
	}
}

func TestC02_EIP1898AcceptsCanonicalJavaBlockHashWithNonMinimalProto(t *testing.T) {
	// BlockHeader with reordered/non-minimal unknown protobuf fields on RawData
	// (matching core/tron_backend_audit_fixes_test.go:9600-9626): Go's blk.Hash()
	// differs from Java's CanonicalJavaBlockHash(blk).
	ncHdrBytes, err := hex.DecodeString("0a093805f80101f0018200")
	if err != nil {
		t.Fatal(err)
	}
	var ncHdr corepb.BlockHeader
	if err := proto.Unmarshal(ncHdrBytes, &ncHdr); err != nil {
		t.Fatalf("unmarshal ncHdr: %v", err)
	}
	ncBlock := types.NewBlockFromPB(&corepb.Block{BlockHeader: &ncHdr})
	javaHash := types.CanonicalJavaBlockHash(ncBlock)
	if ncBlock.Hash() == javaHash {
		t.Fatal("expected non-minimal BlockHeader to have distinct Go vs Java BlockID")
	}
	javaHashHex := "0x" + javaHash.Hex()

	flatFrames := []tracers.FlatCallFrame{{
		Action:       tracers.FlatCallAction{CallType: "call"},
		Result:       &tracers.FlatCallResult{GasUsed: "0x10", Output: "0xaa"},
		TraceAddress: []int{},
		Type:         "call",
	}}
	be := &eip1898TraceBackend{
		stubBackend: &stubBackend{
			blockNumber:        10,
			solidifiedBlockNum: 10,
			traceResult:        flatFrames,
		},
		byNum:  map[uint64]*types.Block{ncBlock.Number(): ncBlock},
		byHash: map[common.Hash]*types.Block{javaHash: ncBlock},
	}

	srv := jsonrpc.NewServer(be, 0)
	defer srv.Stop()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	for _, method := range []string{"eth_getBalance", "eth_getCode", "eth_getStorageAt", "eth_call", "eth_estimateGas"} {
		var arg any = debugTestAddr
		if method == "eth_call" || method == "eth_estimateGas" {
			arg = map[string]any{"to": debugTestAddr}
		}
		params := []any{arg}
		if method == "eth_getStorageAt" {
			params = append(params, "0x0")
		}
		params = append(params, map[string]any{"blockHash": javaHashHex})
		if got := postParityRPC(t, srv.Handler(), method, params); got["error"] != nil {
			t.Fatalf("%s rejected Java BlockID: %v", method, got)
		}
	}
	if _, errObj := postRPC(t, ts.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"debug_traceCall","params":[{"to":%q},{"blockHash":%q},null]}`, debugTestAddr, javaHashHex)); errObj != nil {
		t.Fatalf("debug_traceCall with Java BlockID failed: %+v", errObj)
	}
	if be.gotTraceBlock == nil || *be.gotTraceBlock != ncBlock.Number() {
		t.Fatalf("debug_traceCall block = %v, want %d", be.gotTraceBlock, ncBlock.Number())
	}
	if !be.gotExpOK || be.gotExpNum != ncBlock.Number() || be.gotExpHash != javaHash {
		t.Fatalf("debug_traceCall expected binding = (%d, %s, %v), want (%d, %s, true)",
			be.gotExpNum, be.gotExpHash.Hex(), be.gotExpOK, ncBlock.Number(), javaHash.Hex())
	}

	if _, errObj := postRPC(t, ts.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":2,"method":"trace_call","params":[{"to":%q},["trace"],{"blockHash":%q}]}`, debugTestAddr, javaHashHex)); errObj != nil {
		t.Fatalf("trace_call with Java BlockID failed: %+v", errObj)
	}
	if be.gotTraceBlock == nil || *be.gotTraceBlock != ncBlock.Number() {
		t.Fatalf("trace_call block = %v, want %d", be.gotTraceBlock, ncBlock.Number())
	}
	if !be.gotExpOK || be.gotExpNum != ncBlock.Number() || be.gotExpHash != javaHash {
		t.Fatalf("trace_call expected binding = (%d, %s, %v), want (%d, %s, true)",
			be.gotExpNum, be.gotExpHash.Hex(), be.gotExpOK, ncBlock.Number(), javaHash.Hex())
	}
}
