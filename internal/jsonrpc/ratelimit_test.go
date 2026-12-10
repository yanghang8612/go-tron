package jsonrpc_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/internal/ratelimit"
)

func TestServer_RateLimitAndBatchLimits(t *testing.T) {
	now := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	cfg := ratelimit.DefaultConfig()
	cfg.APINonBlocking = true
	cfg.NowFunc = func() time.Time { return now }
	cfg.HTTPRules = []ratelimit.Rule{
		{Component: ratelimit.JSONRPCComponentName, Strategy: ratelimit.AdapterQps, ParamString: "qps=1"},
	}
	mgr, err := ratelimit.NewManager(cfg)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	srv := jsonrpc.NewServerWithOptions(&stubBackend{}, 0, jsonrpc.ServerOptions{
		MaxBatchSize: 2,
		RateLimiter:  mgr,
	})
	defer srv.Stop()

	// Request 1: batch of 3 exceeds MaxBatchSize=2 (passes rate limiter once).
	batch3 := `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"},{"jsonrpc":"2.0","id":2,"method":"eth_blockNumber"},{"jsonrpc":"2.0","id":3,"method":"eth_blockNumber"}]`
	req1 := httptest.NewRequest(http.MethodPost, "/jsonrpc", strings.NewReader(batch3))
	req1.Header.Set("Content-Type", "application/json")
	req1.RemoteAddr = "10.0.0.1:1000"
	rec1 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec1, req1)

	var errResp []map[string]any
	if err := json.Unmarshal(rec1.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("expected JSON-RPC error array for batch too large, got %q (%v)", rec1.Body.String(), err)
	}
	if len(errResp) == 0 || errResp[0]["error"] == nil {
		t.Fatalf("expected batch-too-large error, got %v", errResp)
	}

	// Request 2 at same timestamp: rate-limited at JsonRpcServlet tier!
	req2 := httptest.NewRequest(http.MethodPost, "/jsonrpc", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"}`))
	req2.Header.Set("Content-Type", "application/json")
	req2.RemoteAddr = "10.0.0.1:1000"
	rec2 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200 on rate-limit rejection, got %d", rec2.Code)
	}
	if got := strings.TrimSpace(rec2.Body.String()); got != `{"Error":"lack of computing resources"}` {
		t.Fatalf("unexpected rate-limited body: %q", got)
	}
}

func TestServer_BatchRateLimitAndSingleResponseSizeCap(t *testing.T) {
	now := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	cfg := ratelimit.DefaultConfig()
	cfg.APINonBlocking = true
	cfg.NowFunc = func() time.Time { return now }
	cfg.HTTPRules = []ratelimit.Rule{
		{Component: ratelimit.JSONRPCComponentName, Strategy: ratelimit.AdapterQps, ParamString: "qps=1"},
	}
	mgr, err := ratelimit.NewManager(cfg)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	srv := jsonrpc.NewServerWithOptions(&stubBackend{}, 0, jsonrpc.ServerOptions{
		MaxBatchSize:    10,
		MaxResponseSize: 1024,
		RateLimiter:     mgr,
	})
	defer srv.Stop()

	// Batch of 3 calls against QPS=1: item 0 passes HTTP middleware, item 1+ must be rate-limited!
	batch3 := `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"},{"jsonrpc":"2.0","id":2,"method":"eth_blockNumber"},{"jsonrpc":"2.0","id":3,"method":"eth_blockNumber"}]`
	req := httptest.NewRequest(http.MethodPost, "/jsonrpc", strings.NewReader(batch3))
	req.Header.Set("Content-Type", "application/json")
	req.RemoteAddr = "10.0.0.5:1000"
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	var resp []map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal batch resp %q: %v", rec.Body.String(), err)
	}
	if len(resp) != 3 {
		t.Fatalf("expected 3 batch entries, got %d (%v)", len(resp), resp)
	}
	if resp[0]["error"] != nil {
		t.Fatalf("item 0 should succeed, got %v", resp[0])
	}
	if resp[1]["error"] == nil || resp[2]["error"] == nil {
		t.Fatalf("items 1..2 must be rate-limited, got %v", resp)
	}

	// Single non-batch response exceeding MaxResponseSize must return response-too-large error.
	srvSmall := jsonrpc.NewServerWithOptions(&stubBackend{}, 0, jsonrpc.ServerOptions{
		MaxResponseSize: 4,
	})
	defer srvSmall.Stop()
	reqSmall := httptest.NewRequest(http.MethodPost, "/jsonrpc", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"web3_clientVersion"}`))
	reqSmall.Header.Set("Content-Type", "application/json")
	recSmall := httptest.NewRecorder()
	srvSmall.Handler().ServeHTTP(recSmall, reqSmall)
	var singleResp map[string]any
	if err := json.Unmarshal(recSmall.Body.Bytes(), &singleResp); err != nil {
		t.Fatalf("unmarshal single resp %q: %v", recSmall.Body.String(), err)
	}
	errObj, ok := singleResp["error"].(map[string]any)
	if !ok || errObj["code"] != float64(-32003) {
		t.Fatalf("expected single response too large (-32003), got %v", singleResp)
	}

	// Leading underscore "_buildTransaction" must NOT alias top-level "buildTransaction".
	reqAlias := httptest.NewRequest(http.MethodPost, "/jsonrpc", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"_buildTransaction","params":[{}]}`))
	reqAlias.Header.Set("Content-Type", "application/json")
	recAlias := httptest.NewRecorder()
	srvSmall.Handler().ServeHTTP(recAlias, reqAlias)
	var aliasResp map[string]any
	if err := json.Unmarshal(recAlias.Body.Bytes(), &aliasResp); err != nil {
		t.Fatalf("unmarshal alias resp %q: %v", recAlias.Body.String(), err)
	}
	errAlias, ok := aliasResp["error"].(map[string]any)
	if !ok || errAlias["code"] != float64(-32601) {
		t.Fatalf("expected method not found (-32601) for _buildTransaction, got %v", aliasResp)
	}
}

func TestServer_WebSocketDoesNotLockPreemptibleAndEnforcesLimits(t *testing.T) {
	cfg := ratelimit.DefaultConfig()
	cfg.APINonBlocking = true
	cfg.HTTPRules = []ratelimit.Rule{
		{Component: ratelimit.JSONRPCComponentName, Strategy: ratelimit.AdapterGlobalPreemptible, ParamString: "permit=1"},
	}
	mgr, err := ratelimit.NewManager(cfg)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	srv := jsonrpc.NewServerWithOptions(&stubBackend{}, 0, jsonrpc.ServerOptions{
		MaxRequestSize: 256,
		RateLimiter:    mgr,
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()

	wsURL := "ws://" + srv.ListenAddr() + "/ws"
	conn1, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Dial conn1: %v", err)
	}
	defer conn1.Close()

	// While conn1 is open and idle, HTTP JSON-RPC MUST still succeed (permit=1 not held by WS!).
	httpResp, err := http.Post("http://"+srv.ListenAddr()+"/jsonrpc", "application/json", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"}`))
	if err != nil {
		t.Fatalf("HTTP POST while WS open: %v", err)
	}
	defer httpResp.Body.Close()
	var rpcRes map[string]any
	if err := json.NewDecoder(httpResp.Body).Decode(&rpcRes); err != nil {
		t.Fatalf("decode HTTP resp: %v", err)
	}
	if rpcRes["result"] == nil {
		t.Fatalf("expected HTTP JSON-RPC to succeed while WS open, got %v", rpcRes)
	}

	// Subscribe on conn1 and verify conn2 cannot unsubscribe conn1's subscription ID.
	if err := conn1.WriteMessage(websocket.TextMessage, []byte(`{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`)); err != nil {
		t.Fatalf("conn1 subscribe write: %v", err)
	}
	_, rawSub, err := conn1.ReadMessage()
	if err != nil {
		t.Fatalf("conn1 subscribe read: %v", err)
	}
	var subResp struct {
		Result string `json:"result"`
	}
	if err := json.Unmarshal(rawSub, &subResp); err != nil || subResp.Result == "" {
		t.Fatalf("unexpected subscribe response: %q", string(rawSub))
	}

	conn2, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Dial conn2: %v", err)
	}
	defer conn2.Close()
	if err := conn2.WriteMessage(websocket.TextMessage, []byte(`{"jsonrpc":"2.0","id":2,"method":"eth_unsubscribe","params":["`+subResp.Result+`"]}`)); err != nil {
		t.Fatalf("conn2 unsub write: %v", err)
	}
	_, rawUnsub, err := conn2.ReadMessage()
	if err != nil {
		t.Fatalf("conn2 unsub read: %v", err)
	}
	var unsubResp struct {
		Result bool `json:"result"`
	}
	if err := json.Unmarshal(rawUnsub, &unsubResp); err != nil || unsubResp.Result {
		t.Fatalf("conn2 must NOT unsubscribe conn1's sub, got %q", string(rawUnsub))
	}

	// Oversized WS frame (> 256 bytes) must terminate conn2.
	oversized := `{"jsonrpc":"2.0","id":3,"method":"eth_subscribe","params":["` + strings.Repeat("a", 400) + `"]}`
	_ = conn2.WriteMessage(websocket.TextMessage, []byte(oversized))
	_ = conn2.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := conn2.ReadMessage(); err == nil {
		t.Fatal("expected oversized WS message to close connection")
	}
}

func TestServer_WebSocketHeartbeatReapsDeadAndKeepsAlive(t *testing.T) {
	srv := jsonrpc.NewServerWithOptions(&stubBackend{}, 0, jsonrpc.ServerOptions{
		WSPingInterval: 30 * time.Millisecond,
		WSPongWait:     110 * time.Millisecond,
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()

	wsURL := "ws://" + srv.ListenAddr() + "/ws"

	// 1. Healthy client that reads continuously (default PingHandler sends Pong)
	// must survive well beyond WSPongWait.
	aliveConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Dial aliveConn: %v", err)
	}
	defer aliveConn.Close()

	aliveFrames := make(chan []byte, 4)
	aliveErr := make(chan error, 1)
	go func() {
		for {
			_, msg, rerr := aliveConn.ReadMessage()
			if rerr != nil {
				aliveErr <- rerr
				return
			}
			aliveFrames <- msg
		}
	}()

	// 2. Unresponsive half-open client that ignores Pings (never sends Pong)
	// must be reaped shortly after WSPongWait.
	deadConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Dial deadConn: %v", err)
	}
	defer deadConn.Close()
	deadConn.SetPingHandler(func(string) error { return nil })

	deadClosed := make(chan error, 1)
	go func() {
		for {
			if _, _, rerr := deadConn.ReadMessage(); rerr != nil {
				deadClosed <- rerr
				return
			}
		}
	}()

	select {
	case <-deadClosed:
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("expected unresponsive WS connection to be reaped by pongWait timeout")
	}

	// Wait >2x WSPongWait to confirm aliveConn survives multiple Ping/Pong rounds.
	time.Sleep(240 * time.Millisecond)
	select {
	case rerr := <-aliveErr:
		t.Fatalf("responsive WS connection unexpectedly closed: %v", rerr)
	default:
	}
	if err := aliveConn.WriteMessage(websocket.TextMessage, []byte(`{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`)); err != nil {
		t.Fatalf("aliveConn subscribe write: %v", err)
	}
	select {
	case raw := <-aliveFrames:
		if !strings.Contains(string(raw), `"result"`) {
			t.Fatalf("expected subscribe result on aliveConn, got %q", string(raw))
		}
	case rerr := <-aliveErr:
		t.Fatalf("aliveConn read error after subscribe: %v", rerr)
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for subscribe response on aliveConn")
	}
}
