package tronapi_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/internal/ratelimit"
	"github.com/tronprotocol/go-tron/internal/tronapi"
)

func TestServer_RateLimitMiddleware(t *testing.T) {
	now := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	cfg := ratelimit.DefaultConfig()
	cfg.APINonBlocking = true
	cfg.NowFunc = func() time.Time { return now }
	cfg.HTTPRules = []ratelimit.Rule{
		{Component: "GetNowBlockServlet", Strategy: ratelimit.AdapterQps, ParamString: "qps=1"},
	}
	mgr, err := ratelimit.NewManager(cfg)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	srv := tronapi.NewServerWithOptions(&stubBackend{}, 0, tronapi.ServerOptions{RateLimiter: mgr})

	req1 := httptest.NewRequest(http.MethodPost, "/wallet/getnowblock", nil)
	req1.RemoteAddr = "10.0.0.1:1234"
	rec1 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec1, req1)
	if strings.Contains(rec1.Body.String(), ratelimit.RateLimitErrorMessage) {
		t.Fatalf("first request should not be rate limited, got status=%d body=%q", rec1.Code, rec1.Body.String())
	}

	req2 := httptest.NewRequest(http.MethodPost, "/wallet/getnowblock", nil)
	req2.RemoteAddr = "10.0.0.1:1234"
	rec2 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("rate limited response should use HTTP 200 (java-tron parity), got %d", rec2.Code)
	}
	if got := strings.TrimSpace(rec2.Body.String()); got != `{"Error":"lack of computing resources"}` {
		t.Fatalf("unexpected rate limited body: %q", got)
	}
}
