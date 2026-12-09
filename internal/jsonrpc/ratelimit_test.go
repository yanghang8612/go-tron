package jsonrpc_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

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
