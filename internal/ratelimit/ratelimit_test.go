package ratelimit

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestParseRuleSpec(t *testing.T) {
	r, err := ParseRuleSpec("GetAccountServlet:IPQPSRateLimiterAdapter:qps=2.5")
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if r.Component != "GetAccountServlet" || r.Strategy != AdapterIPQPS || r.ParamString != "qps=2.5" {
		t.Fatalf("unexpected rule: %+v", r)
	}

	r2, err := ParseRuleSpec("/wallet/getnowblock:GlobalPreemptibleAdapter")
	if err != nil {
		t.Fatalf("unexpected err for default params: %v", err)
	}
	if r2.Component != "/wallet/getnowblock" || r2.Strategy != AdapterGlobalPreemptible || r2.ParamString != "" {
		t.Fatalf("unexpected rule2: %+v", r2)
	}

	for _, bad := range []string{
		"",
		"onlyone",
		":QpsRateLimiterAdapter:qps=1",
		"comp:UnknownAdapter:qps=1",
		"comp:QpsRateLimiterAdapter:qsp=5",
		"comp:QpsRateLimiterAdapter:qps=-1",
		"comp:QpsRateLimiterAdapter:qps=1e-12",
		"comp:QpsRateLimiterAdapter:permit=2",
		"comp:GlobalPreemptibleAdapter:qps=5",
		"comp:GlobalPreemptibleAdapter:permit=0",
		"comp:IPQPSRateLimiterAdapter:qps=abc",
		"comp:QpsRateLimiterAdapter:qps=1,qps=2",
	} {
		if _, err := ParseRuleSpec(bad); err == nil {
			t.Fatalf("expected error for invalid rule %q", bad)
		}
	}
}

func TestHTTPComponentName(t *testing.T) {
	cases := map[string]string{
		"/wallet/getaccount":                  "GetAccountServlet",
		"/wallet/createtransaction":           "TransferServlet",
		"/wallet/broadcasttransaction":        "BroadcastServlet",
		"/wallet/getmemofee":                  "GetMemoFeePricesServlet",
		"/wallet/getapprovedlist":             "GetTransactionApprovedListServlet",
		"/wallet/getsignweight":               "GetTransactionSignWeightServlet",
		"/wallet/candelegateresource":         "GetCanDelegatedMaxSizeServlet",
		"/wallet/getcandelegatedmaxsize":      "GetCanDelegatedMaxSizeServlet",
		"/wallet/getmarketordersfromaccount":  "GetMarketOrderByAccountServlet",
		"/wallet/getblockbalancetrace":        "GetBlockBalanceServlet",
		"/walletsolidity/getaccount":          "GetAccountOnSolidityServlet",
		"/walletarchive/getaccount":           "GetAccountOnArchiveServlet",
		"/walletarchive/getcontractinfo":      "GetContractInfoOnArchiveServlet",
		"/walletarchive/getmemofee":           "GetMemoFeePricesOnArchiveServlet",
		"/walletpbft/getaccount":              "GetAccountOnPBFTServlet",
		"/walletsolidity/getnowblock":         "GetNowBlockOnSolidityServlet",
		"/walletpbft/triggerconstantcontract": "TriggerConstantContractOnPBFTServlet",
		"/wallet/metrics":                     "MetricsServlet",
		"//wallet//getaccount/":               "GetAccountServlet",
		"/jsonrpc":                            "JsonRpcServlet",
		"/":                                   "JsonRpcServlet",
		"GetAccountServlet":                   "GetAccountServlet",
		"GetAccountOnSolidityServlet":         "GetAccountOnSolidityServlet",
		"GetAccountOnArchiveServlet":          "GetAccountOnArchiveServlet",
		"GetContractInfoOnArchiveServlet":     "GetContractInfoOnArchiveServlet",
		"GetMemoFeePricesOnArchiveServlet":    "GetMemoFeePricesOnArchiveServlet",
		"/custom/unknown":                     "/custom/unknown",
	}
	for in, want := range cases {
		if got := HTTPComponentName(in); got != want {
			t.Errorf("HTTPComponentName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestSmoothRateLimiter_TryAcquireAndBurst(t *testing.T) {
	clk := newFakeClock()
	// 2 QPS => stableInterval = 500ms, maxPermits = 2.0
	lim := newSmoothRateLimiter(2.0, clk.Now)

	// First permit succeeds immediately and advances nextFreeTicket by 500ms.
	if !lim.TryAcquire() {
		t.Fatal("first TryAcquire should succeed")
	}
	// Immediate second call must fail in non-blocking mode.
	if lim.TryAcquire() {
		t.Fatal("immediate second TryAcquire should fail")
	}

	// After 500ms, next permit succeeds.
	clk.Advance(500 * time.Millisecond)
	if !lim.TryAcquire() {
		t.Fatal("TryAcquire after 500ms should succeed")
	}

	// After 2s idle (capped at 1s = 2 stored permits), 3 rapid calls succeed:
	// call 1 spends 1 stored (1 left), call 2 spends 1 stored (0 left), call 3 borrows 1 fresh (nextFree=+500ms).
	clk.Advance(2 * time.Second)
	for i := 0; i < 3; i++ {
		if !lim.TryAcquire() {
			t.Fatalf("burst call %d should succeed", i)
		}
	}
	if lim.TryAcquire() {
		t.Fatal("4th call after burst exhaustion should fail")
	}
}

func TestManager_PerEndpointCheckedBeforeGlobal(t *testing.T) {
	clk := newFakeClock()
	cfg := DefaultConfig()
	cfg.GlobalQPS = 1.0
	cfg.GlobalIPQPS = 1.0
	cfg.GlobalAPIQPS = 100.0
	cfg.APINonBlocking = true
	cfg.NowFunc = clk.Now
	cfg.HTTPRules = []Rule{
		{Component: "GetAccountServlet", Strategy: AdapterQps, ParamString: "qps=1"},
	}

	mgr, err := NewManager(cfg)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	// Request 1 to GetAccount consumes endpoint(1) + globalIP(1) + global(1).
	if _, tier, ok := mgr.AcquireHTTP(context.Background(), "/wallet/getaccount", "10.0.0.1"); !ok || tier != RejectNone {
		t.Fatalf("first request expected allow, got ok=%v tier=%q", ok, tier)
	}

	// Advance clock by 1s so global resets, then consume GetAccount once more via another IP
	// Wait: simpler test — consume GetAccount endpoint via IP1 when global has 2 QPS!
	cfg2 := DefaultConfig()
	cfg2.GlobalQPS = 1.0
	cfg2.GlobalIPQPS = 1.0
	cfg2.GlobalAPIQPS = 100.0
	cfg2.APINonBlocking = true
	cfg2.NowFunc = clk.Now
	cfg2.HTTPRules = []Rule{
		{Component: "/wallet/getaccount", Strategy: AdapterQps, ParamString: "qps=1"},
	}
	mgr2, err := NewManager(cfg2)
	if err != nil {
		t.Fatalf("NewManager2: %v", err)
	}

	// Consume endpoint on /wallet/getaccount from IP A.
	if _, _, ok := mgr2.AcquireHTTP(context.Background(), "/wallet/getaccount", "10.0.0.1"); !ok {
		t.Fatal("first acquire should pass")
	}
	// Advance 1s so global QPS is fresh, then check:
	// First reject on /wallet/getaccount (still fresh? No, endpoint also refilled).
	// Instead use GlobalPreemptible permit=1 held by request 1!
	cfg3 := DefaultConfig()
	cfg3.GlobalQPS = 1.0
	cfg3.GlobalIPQPS = 10.0
	cfg3.GlobalAPIQPS = 10.0
	cfg3.APINonBlocking = true
	cfg3.NowFunc = clk.Now
	cfg3.HTTPRules = []Rule{
		{Component: "GetNowBlockServlet", Strategy: AdapterGlobalPreemptible, ParamString: "permit=1"},
	}
	mgr3, err := NewManager(cfg3)
	if err != nil {
		t.Fatalf("NewManager3: %v", err)
	}

	rel1, _, ok := mgr3.AcquireHTTP(context.Background(), "/wallet/getnowblock", "10.0.0.1")
	if !ok || rel1 == nil {
		t.Fatal("first preemptible request should succeed with non-nil release")
	}
	defer rel1()

	// Refill global QPS completely while permit=1 is still held.
	clk.Advance(2 * time.Second)

	// Second request to /wallet/getnowblock must be rejected at endpoint tier
	// WITHOUT consuming the fresh global QPS token!
	if _, tier, ok := mgr3.AcquireHTTP(context.Background(), "/wallet/getnowblock", "10.0.0.2"); ok || tier != RejectEndpoint {
		t.Fatalf("expected RejectEndpoint, got ok=%v tier=%q", ok, tier)
	}

	// Because endpoint rejected first, a different endpoint MUST still get the global token!
	if _, tier, ok := mgr3.AcquireHTTP(context.Background(), "/wallet/getaccount", "10.0.0.2"); !ok || tier != RejectNone {
		t.Fatalf("different endpoint should still have global quota, got ok=%v tier=%q", ok, tier)
	}
}

func TestManager_PreemptibleReleasedWhenGlobalRejects(t *testing.T) {
	clk := newFakeClock()
	cfg := DefaultConfig()
	cfg.GlobalQPS = 1.0
	cfg.GlobalIPQPS = 10.0
	cfg.GlobalAPIQPS = 10.0
	cfg.APINonBlocking = true
	cfg.NowFunc = clk.Now
	cfg.HTTPRules = []Rule{
		{Component: "GetNowBlockServlet", Strategy: AdapterGlobalPreemptible, ParamString: "permit=1"},
	}

	mgr, err := NewManager(cfg)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	// Exhaust global QPS via another endpoint first.
	if _, _, ok := mgr.AcquireHTTP(context.Background(), "/wallet/getaccount", "10.0.0.1"); !ok {
		t.Fatal("expected first call to exhaust global QPS")
	}

	// Now call preemptible endpoint: acquires permit=1, then global rejects -> MUST release permit=1!
	if rel, tier, ok := mgr.AcquireHTTP(context.Background(), "/wallet/getnowblock", "10.0.0.2"); ok || tier != RejectGlobal || rel != nil {
		t.Fatalf("expected RejectGlobal with nil release, got ok=%v tier=%q hasRel=%v", ok, tier, rel != nil)
	}

	// Refill global QPS: preemptible endpoint MUST succeed immediately (proving zero semaphore leak!).
	clk.Advance(1 * time.Second)
	rel, tier, ok := mgr.AcquireHTTP(context.Background(), "/wallet/getnowblock", "10.0.0.2")
	if !ok || tier != RejectNone || rel == nil {
		t.Fatalf("expected allow after global refill (no semaphore leak), got ok=%v tier=%q", ok, tier)
	}
	// Double release must be safe (sync.Once).
	rel()
	rel()
}

func TestManager_SharedGlobalQuotaAcrossProtocols(t *testing.T) {
	clk := newFakeClock()
	cfg := DefaultConfig()
	cfg.GlobalQPS = 1.0
	cfg.GlobalIPQPS = 100.0
	cfg.GlobalAPIQPS = 100.0
	cfg.APINonBlocking = true
	cfg.NowFunc = clk.Now

	mgr, err := NewManager(cfg)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	// Consume global quota via HTTP.
	httpSrv := mgr.HTTPMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/wallet/getnowblock", nil)
	req.RemoteAddr = "10.0.0.1:12345"
	httpSrv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ok":true`) {
		t.Fatalf("expected HTTP allow, got status=%d body=%q", rec.Code, rec.Body.String())
	}

	// JSON-RPC must now be rejected with java-tron's exact wire response!
	jrpcSrv := mgr.JSONRPCMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("downstream JSON-RPC handler should not be invoked when rate limited")
	}))
	jrec := httptest.NewRecorder()
	jreq := httptest.NewRequest(http.MethodPost, "/jsonrpc", strings.NewReader(`{"jsonrpc":"2.0","method":"eth_blockNumber","id":1}`))
	jreq.RemoteAddr = "10.0.0.2:54321"
	jrpcSrv.ServeHTTP(jrec, jreq)
	if jrec.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200 (java-tron RateLimiterServlet parity), got %d", jrec.Code)
	}
	if ct := jrec.Header().Get("Content-Type"); ct != RateLimitContentType {
		t.Fatalf("expected Content-Type %q, got %q", RateLimitContentType, ct)
	}
	if got := strings.TrimSpace(jrec.Body.String()); got != `{"Error":"lack of computing resources"}` {
		t.Fatalf("unexpected rate-limit body: %q", got)
	}

	// gRPC must also be rejected with codes.ResourceExhausted!
	unary := mgr.GRPCUnaryInterceptor()
	gctx := peer.NewContext(context.Background(), &peer.Peer{
		Addr: &net.TCPAddr{IP: net.ParseIP("10.0.0.3"), Port: 9999},
	})
	_, gerr := unary(gctx, nil, &grpc.UnaryServerInfo{FullMethod: "/protocol.Wallet/GetNowBlock"}, func(ctx context.Context, req interface{}) (interface{}, error) {
		t.Fatal("gRPC handler should not run when rate limited")
		return nil, nil
	})
	if status.Code(gerr) != codes.ResourceExhausted {
		t.Fatalf("expected codes.ResourceExhausted, got %v", gerr)
	}

	stats := mgr.Stats()
	if stats.HTTPAllowed != 1 || stats.JSONRPCRejected != 1 || stats.GRPCRejected != 1 || stats.RejectedGlobalTotal != 2 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestManager_TrustProxyHeaders(t *testing.T) {
	// Simulate client spoofing leftmost "1.2.3.4" while Nginx appends real IP "5.6.7.8".
	req := httptest.NewRequest(http.MethodGet, "/wallet/getnowblock", nil)
	req.RemoteAddr = "192.168.1.10:5555"
	req.Header.Set("X-Forwarded-For", "1.2.3.4, 5.6.7.8")

	cfgUntrusted := DefaultConfig()
	mgrUntrusted, _ := NewManager(cfgUntrusted)
	if ip := mgrUntrusted.ClientIP(req); ip != "192.168.1.10" {
		t.Fatalf("untrusted proxy should use RemoteAddr, got %q", ip)
	}

	cfgTrusted := DefaultConfig()
	cfgTrusted.TrustProxyHeaders = true
	if _, err := NewManager(cfgTrusted); err == nil {
		t.Fatal("HTTP header trust requires trusted proxies")
	}
	cfgTrusted.TrustedProxies = []string{"192.168.1.10"}
	mgrTrusted, err := NewManager(cfgTrusted)
	if err != nil {
		t.Fatal(err)
	}
	if ip := mgrTrusted.ClientIP(req); ip != "5.6.7.8" {
		t.Fatalf("trusted proxy should use rightmost X-Forwarded-For, got %q", ip)
	}

	// With TrustedProxies CIDR: spoofed header from untrusted direct peer is ignored.
	cfgCIDR := DefaultConfig()
	cfgCIDR.TrustProxyHeaders = true
	cfgCIDR.TrustedProxies = []string{"10.0.0.0/8", "127.0.0.1"}
	mgrCIDR, err := NewManager(cfgCIDR)
	if err != nil {
		t.Fatalf("NewManager CIDR: %v", err)
	}
	if ip := mgrCIDR.ClientIP(req); ip != "192.168.1.10" {
		t.Fatalf("untrusted peer 192.168.1.10 must ignore XFF, got %q", ip)
	}
	// From a trusted proxy hop chaining through another trusted hop: strips trusted hops right-to-left.
	reqProxy := httptest.NewRequest(http.MethodGet, "/wallet/getnowblock", nil)
	reqProxy.RemoteAddr = "127.0.0.1:5555"
	reqProxy.Header.Set("X-Forwarded-For", "9.9.9.9, 203.0.113.42, 10.1.2.3")
	if ip := mgrCIDR.ClientIP(reqProxy); ip != "203.0.113.42" {
		t.Fatalf("trusted proxy chain should yield 203.0.113.42, got %q", ip)
	}
	// Malformed XFF (":1" / "[]") must NEVER yield "" or skip Tier-2; must fall back to RemoteAddr.
	reqBad := httptest.NewRequest(http.MethodGet, "/wallet/getnowblock", nil)
	reqBad.RemoteAddr = "127.0.0.1:5555"
	reqBad.Header.Set("X-Forwarded-For", ":1, []")
	if ip := mgrCIDR.ClientIP(reqBad); ip != "127.0.0.1" {
		t.Fatalf("malformed XFF must fall back to RemoteAddr 127.0.0.1, got %q", ip)
	}
	// IPv4-mapped IPv6 canonicalizes to IPv4; non-loopback IPv6 buckets by /64.
	reqV6A := httptest.NewRequest(http.MethodGet, "/wallet/getnowblock", nil)
	reqV6A.RemoteAddr = "[2001:db8:1:2::1]:1234"
	reqV6B := httptest.NewRequest(http.MethodGet, "/wallet/getnowblock", nil)
	reqV6B.RemoteAddr = "[2001:db8:1:2::ffff]:5678"
	if a, b := mgrUntrusted.ClientIP(reqV6A), mgrUntrusted.ClientIP(reqV6B); a != "2001:db8:1:2::/64" || a != b {
		t.Fatalf("IPv6 /64 bucketing mismatch: a=%q b=%q", a, b)
	}
	reqMapped := httptest.NewRequest(http.MethodGet, "/wallet/getnowblock", nil)
	reqMapped.RemoteAddr = "[::ffff:198.51.100.7]:4321"
	if got := mgrUntrusted.ClientIP(reqMapped); got != "198.51.100.7" {
		t.Fatalf("IPv4-mapped IPv6 should unmap to 198.51.100.7, got %q", got)
	}
}

func TestManager_UnknownPathsBoundedAndIsolatedFromJSONRPC(t *testing.T) {
	clk := newFakeClock()
	cfg := DefaultConfig()
	cfg.GlobalQPS = 10000
	cfg.GlobalIPQPS = 10000
	cfg.GlobalAPIQPS = 100
	cfg.APINonBlocking = true
	cfg.NowFunc = clk.Now
	cfg.HTTPRules = []Rule{
		{Component: JSONRPCComponentName, Strategy: AdapterQps, ParamString: "qps=1"},
	}
	mgr, err := NewManager(cfg)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	before := mgr.HTTPLimiterCount()
	// Flood 500 distinct 404 paths plus "/" and "/jsonrpc" on TRON HTTP (:8090).
	for i := 0; i < 500; i++ {
		_, _, _ = mgr.AcquireHTTP(context.Background(), "/nonexistent/path/"+strings.Repeat("x", i%17)+string(rune('a'+i%26))+string(rune('A'+(i/26)%26)), "10.0.0.1")
	}
	_, _, _ = mgr.AcquireHTTP(context.Background(), "/", "10.0.0.2")
	_, _, _ = mgr.AcquireHTTP(context.Background(), "/jsonrpc", "10.0.0.2")
	if after := mgr.HTTPLimiterCount(); after != before {
		t.Fatalf("unknown HTTP paths grew httpLimiters map: before=%d after=%d", before, after)
	}

	// Advance 5ms so GlobalQPS (10000, 0.1ms interval) is refilled while JsonRpcServlet
	// (1 QPS, 1s interval) would still be exhausted if TRON HTTP "/" or "/jsonrpc" touched it.
	clk.Advance(5 * time.Millisecond)
	if _, tier, ok := mgr.AcquireJSONRPC(context.Background(), "10.0.0.3"); !ok || tier != RejectNone {
		t.Fatalf("JSON-RPC quota was polluted by TRON HTTP 404s: ok=%v tier=%q", ok, tier)
	}

	// Unknown gRPC methods must not grow rpcLimiters unboundedly either.
	rpcBefore := mgr.RPCLimiterCount()
	for i := 0; i < 50; i++ {
		_, _, _ = mgr.AcquireGRPC(context.Background(), "/evil.UnknownService/Method"+string(rune('a'+i%26)), "10.0.0.1")
	}
	if rpcAfter := mgr.RPCLimiterCount(); rpcAfter != rpcBefore {
		t.Fatalf("unknown gRPC services grew rpcLimiters: before=%d after=%d", rpcBefore, rpcAfter)
	}
}

func TestSmoothRateLimiter_BoundedBlockingWaitAndCancelRefund(t *testing.T) {
	clk := newFakeClock()
	// 1 QPS -> 1s interval. MaxBlockingWait = 2s.
	lim := newSmoothRateLimiter(1.0, clk.Now)
	// First acquires immediately (nextFreeTicket = +1s).
	if !lim.Acquire(context.Background(), 2*time.Second) {
		t.Fatal("1st acquire should succeed")
	}
	// Cancel a waiter mid-wait: reservation must be refunded so subsequent caller is not starved.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan bool, 1)
	go func() {
		done <- lim.Acquire(ctx, 2*time.Second)
	}()
	time.Sleep(15 * time.Millisecond)
	cancel()
	if <-done {
		t.Fatal("cancelled acquire should return false")
	}
	// After 1s advance, next caller must succeed immediately (refund restored nextFreeTicket to +1s).
	clk.Advance(1 * time.Second)
	if !lim.TryAcquire() {
		t.Fatal("cancelled reservation was not refunded")
	}
	// Overflow guard: tiny QPS rejected by validatePositiveFloat, and maxWait caps queue depth.
	if err := validatePositiveFloat("qps", 1e-12); err == nil {
		t.Fatal("expected sub-MinQPS to be rejected")
	}
	// With nextFreeTicket at +1s and maxWait=500ms, Acquire rejects immediately without advancing nextFreeTicket.
	if lim.Acquire(context.Background(), 500*time.Millisecond) {
		t.Fatal("acquire exceeding maxWait should reject immediately")
	}
	clk.Advance(1 * time.Second)
	if !lim.TryAcquire() {
		t.Fatal("rejected over-maxWait call must not advance nextFreeTicket")
	}
}

func TestManager_EmptyRemoteIPStillEnforcesTier2(t *testing.T) {
	clk := newFakeClock()
	cfg := DefaultConfig()
	cfg.GlobalQPS = 100
	cfg.GlobalIPQPS = 1
	cfg.GlobalAPIQPS = 100
	cfg.APINonBlocking = true
	cfg.NowFunc = clk.Now
	mgr, err := NewManager(cfg)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if _, _, ok := mgr.AcquireHTTP(context.Background(), "/wallet/getnowblock", ""); !ok {
		t.Fatal("first empty-IP call should pass")
	}
	// Advance 20ms so endpoint (100 QPS, 10ms) and global (100 QPS, 10ms) refill while
	// GlobalIPQPS (1 QPS, 1s) remains exhausted.
	clk.Advance(20 * time.Millisecond)
	if _, tier, ok := mgr.AcquireHTTP(context.Background(), "/wallet/getnowblock", ""); ok || tier != RejectGlobalIP {
		t.Fatalf("second empty-IP call must hit RejectGlobalIP, got ok=%v tier=%q", ok, tier)
	}
}

func TestIPLimiterCache_LRUAndTTL(t *testing.T) {
	clk := newFakeClock()
	cache := newIPLimiterCache(2, 10*time.Second, 1.0, clk.Now)

	l1 := cache.getOrCreate("1.1.1.1")
	_ = cache.getOrCreate("2.2.2.2")
	if cache.Len() != 2 {
		t.Fatalf("expected len 2, got %d", cache.Len())
	}
	// Touch 1.1.1.1 so 2.2.2.2 becomes LRU.
	if got := cache.getOrCreate("1.1.1.1"); got != l1 {
		t.Fatal("expected same limiter instance before TTL")
	}
	// Adding 3.3.3.3 evicts 2.2.2.2.
	_ = cache.getOrCreate("3.3.3.3")
	if cache.Len() != 2 {
		t.Fatalf("expected len capped at 2, got %d", cache.Len())
	}
	// Advance past TTL: 1.1.1.1 gets fresh instance.
	clk.Advance(11 * time.Second)
	if got := cache.getOrCreate("1.1.1.1"); got == l1 {
		t.Fatal("expected fresh limiter after TTL expiry")
	}
}

func TestManager_BlockingPreemptibleTimeoutAndConcurrency(t *testing.T) {
	cfg := DefaultConfig()
	cfg.APINonBlocking = false
	cfg.PreemptibleAcquireTimeout = 60 * time.Millisecond
	cfg.RPCRules = []Rule{
		{Component: "protocol.Wallet/GetNowBlock", Strategy: AdapterGlobalPreemptible, ParamString: "permit=2"},
	}

	mgr, err := NewManager(cfg)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	rel1, _, ok1 := mgr.AcquireGRPC(context.Background(), "/protocol.Wallet/GetNowBlock", "10.0.0.1")
	rel2, _, ok2 := mgr.AcquireGRPC(context.Background(), "/protocol.Wallet/GetNowBlock", "10.0.0.2")
	if !ok1 || !ok2 {
		t.Fatal("first two permits should succeed")
	}

	// Third caller blocks and times out after ~60ms because permits remain held.
	start := time.Now()
	_, tier, ok3 := mgr.AcquireGRPC(context.Background(), "/protocol.Wallet/GetNowBlock", "10.0.0.3")
	elapsed := time.Since(start)
	if ok3 || tier != RejectEndpoint {
		t.Fatalf("expected timeout RejectEndpoint, got ok=%v tier=%q", ok3, tier)
	}
	if elapsed < 40*time.Millisecond {
		t.Fatalf("expected blocking wait near 60ms, returned too fast in %v", elapsed)
	}

	// Fourth caller succeeds once rel1 is released mid-wait.
	go func() {
		time.Sleep(15 * time.Millisecond)
		rel1()
	}()
	rel4, _, ok4 := mgr.AcquireGRPC(context.Background(), "/protocol.Wallet/GetNowBlock", "10.0.0.4")
	if !ok4 || rel4 == nil {
		t.Fatal("expected 4th caller to acquire released permit")
	}
	rel2()
	rel4()
}

func TestManager_ConcurrentRace(t *testing.T) {
	cfg := DefaultConfig()
	cfg.GlobalQPS = 10000
	cfg.GlobalIPQPS = 5000
	cfg.GlobalAPIQPS = 5000
	cfg.APINonBlocking = true
	cfg.HTTPRules = []Rule{
		{Component: "GetAccountServlet", Strategy: AdapterIPQPS, ParamString: "qps=100"},
		{Component: "GetNowBlockServlet", Strategy: AdapterGlobalPreemptible, ParamString: "permit=4"},
	}
	mgr, err := NewManager(cfg)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	var wg sync.WaitGroup
	var okCount atomic.Int64
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ip := "10.0.0." + string(rune('1'+id%5))
			for i := 0; i < 50; i++ {
				rel, _, ok := mgr.AcquireHTTP(context.Background(), "/wallet/getnowblock", ip)
				if ok {
					okCount.Add(1)
					if rel != nil {
						rel()
					}
				}
				_, _, _ = mgr.AcquireHTTP(context.Background(), "/wallet/getaccount", ip)
				_, _, _ = mgr.AcquireGRPC(context.Background(), "/protocol.Wallet/GetAccount", ip)
			}
		}(g)
	}
	wg.Wait()
	if okCount.Load() == 0 {
		t.Fatal("expected some concurrent acquisitions to succeed")
	}
}

func TestNormalizeIPBucketFastPathsAndMiddlewareParity(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"127.0.0.1", "127.0.0.1"},
		{" 10.20.30.40 ", "10.20.30.40"},
		{"10.20.30.40:54321", "10.20.30.40"},
		{"::1", "::1"},
		{"[::1]:8080", "::1"},
		{"::ffff:10.20.30.40", "10.20.30.40"},
		{"2001:db8:abcd:1234::99", "2001:db8:abcd:1234::/64"},
		{"[2001:db8:abcd:1234::99]:443", "2001:db8:abcd:1234::/64"},
		{"2001:db8:abcd:1234::/64", "2001:db8:abcd:1234::/64"},
		{"not-an-ip", "not-an-ip"},
	}
	for _, tc := range cases {
		if got := normalizeIPBucket(tc.in); got != tc.want {
			t.Fatalf("normalizeIPBucket(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	// Verify middleware path shares the exact same IP bucket as direct AcquireHTTP.
	now := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	cfg := DefaultConfig()
	cfg.GlobalIPQPS = 1
	cfg.APINonBlocking = true
	cfg.NowFunc = func() time.Time { return now }
	mgr, err := NewManager(cfg)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	h := mgr.HTTPMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	req := httptest.NewRequest(http.MethodPost, "/wallet/getnowblock", nil)
	req.RemoteAddr = "[2001:db8:1:2::1]:12345"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if strings.Contains(rec.Body.String(), RateLimitErrorMessage) {
		t.Fatalf("first middleware request should pass, got %q", rec.Body.String())
	}

	// Second request on a different endpoint from a different host in the same
	// /64 must share the Tier-2 IP bucket and hit RejectGlobalIP.
	if _, tier, ok := mgr.AcquireHTTP(context.Background(), "/wallet/getaccount", "2001:db8:1:2::ffff"); ok || tier != RejectGlobalIP {
		t.Fatalf("expected second request in same /64 to hit RejectGlobalIP, got ok=%v tier=%s", ok, tier)
	}
}

func TestManager_FakeGRPCMethodsDoNotExhaustDynamicBuckets(t *testing.T) {
	runCase := func(t *testing.T, registerExplicit bool) {
		clk := newFakeClock()
		cfg := DefaultConfig()
		cfg.GlobalQPS = 100000
		cfg.GlobalIPQPS = 100000
		cfg.GlobalAPIQPS = 1 // 1 QPS per endpoint bucket
		cfg.APINonBlocking = true
		cfg.NowFunc = clk.Now

		mgr, err := NewManager(cfg)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		if registerExplicit {
			mgr.RegisterKnownGRPCMethods([]string{
				"protocol.Wallet/GetNowBlock",
				"/protocol.Wallet/GetAccount",
			})
		}

		// Flood 600 arbitrary fake method names under known service prefix.
		for i := 0; i < 600; i++ {
			method := "/protocol.Wallet/Fake" + string(rune('A'+i%26)) + "_" + strings.Repeat("x", i%5) + string(rune('0'+(i/26)%10)) + string(rune('0'+(i/260)%10))
			_, _, _ = mgr.AcquireGRPC(context.Background(), method, "10.0.0.1")
		}
		if got := mgr.RPCLimiterCount(); got != 0 {
			t.Fatalf("fake gRPC methods grew rpcLimiters map: got %d, want 0", got)
		}
		if got := mgr.rpcLimiterCount.Load(); got != 0 {
			t.Fatalf("fake gRPC methods incremented rpcLimiterCount: got %d, want 0", got)
		}

		// Advance 5ms so GlobalQPS (100k QPS, 10us) and GlobalIPQPS (100k QPS) refill,
		// while unknownRPCLimiter (1 QPS, 1s) remains exhausted.
		clk.Advance(5 * time.Millisecond)

		// Exhausted unknownRPCLimiter must still reject fake methods at endpoint tier.
		_, tierFake, okFake := mgr.AcquireGRPC(context.Background(), "/protocol.Wallet/FakeExtra", "10.0.0.2")
		if okFake || tierFake != RejectEndpoint {
			t.Fatalf("expected fake method to be rejected on exhausted unknownRPCLimiter, got ok=%v tier=%q", okFake, tierFake)
		}

		// Legitimate registered method must still allocate its own dedicated bucket
		// and succeed immediately even though unknownRPCLimiter is exhausted!
		if _, tier, ok := mgr.AcquireGRPC(context.Background(), "/protocol.Wallet/GetNowBlock", "10.0.0.3"); !ok || tier != RejectNone {
			t.Fatalf("legitimate GetNowBlock must get dedicated bucket, got ok=%v tier=%q", ok, tier)
		}
		if got := mgr.RPCLimiterCount(); got != 1 {
			t.Fatalf("RPCLimiterCount = %d, want 1 after GetNowBlock", got)
		}
		if got := mgr.rpcLimiterCount.Load(); got != 1 {
			t.Fatalf("rpcLimiterCount = %d, want 1 after GetNowBlock", got)
		}
	}

	t.Run("static-descriptors", func(t *testing.T) { runCase(t, false) })
	t.Run("registered-allowlist", func(t *testing.T) { runCase(t, true) })
}

func TestManager_RegisterKnownGRPCMethodsConcurrentRace(t *testing.T) {
	cfg := DefaultConfig()
	cfg.GlobalQPS = 100000
	cfg.GlobalIPQPS = 100000
	cfg.GlobalAPIQPS = 10000
	cfg.APINonBlocking = true
	mgr, err := NewManager(cfg)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			mgr.RegisterKnownGRPCMethods([]string{
				"protocol.Wallet/GetNowBlock",
				"protocol.Wallet/GetAccount",
				"protocol.WalletSolidity/GetNowBlock",
			})
		}
	}()
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				_, _, _ = mgr.AcquireGRPC(context.Background(), "/protocol.Wallet/FakeMethod", "10.0.0.1")
				_, _, _ = mgr.AcquireGRPC(context.Background(), "/protocol.Wallet/GetNowBlock", "10.0.0.2")
			}
		}(g)
	}
	wg.Wait()
	if got := mgr.RPCLimiterCount(); got > 1 {
		t.Fatalf("unexpected rpcLimiterCount = %d, want <= 1", got)
	}
}

func TestArchiveNamespaceIndependentRateLimiting(t *testing.T) {
	// Verify all archive servlet variants are recognized as known components.
	for _, comp := range []string{
		"GetAccountOnArchiveServlet",
		"GetContractInfoOnArchiveServlet",
		"GetMemoFeePricesOnArchiveServlet",
		"TriggerConstantContractOnArchiveServlet",
	} {
		if !IsKnownHTTPComponent(comp) {
			t.Fatalf("expected %q to be a known HTTP component", comp)
		}
	}
	if got := TRONHTTPComponentName("/walletarchive/getcontractinfo"); got != "GetContractInfoOnArchiveServlet" {
		t.Fatalf("TRONHTTPComponentName(/walletarchive/getcontractinfo) = %q", got)
	}
	if got := TRONHTTPComponentName("/walletarchive/getmemofee"); got != "GetMemoFeePricesOnArchiveServlet" {
		t.Fatalf("TRONHTTPComponentName(/walletarchive/getmemofee) = %q", got)
	}

	clk := newFakeClock()
	cfg := DefaultConfig()
	cfg.GlobalQPS = 1000
	cfg.GlobalIPQPS = 1000
	cfg.GlobalAPIQPS = 2
	cfg.APINonBlocking = true
	cfg.NowFunc = clk.Now
	cfg.HTTPRules = []Rule{
		{Component: "GetAccountOnArchiveServlet", Strategy: AdapterQps, ParamString: "qps=1"},
	}

	mgr, err := NewManager(cfg)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	// Archive rule allows 1 request, then rejects immediately on the 2nd.
	if _, tier, ok := mgr.AcquireHTTP(context.Background(), "/walletarchive/getaccount", "10.0.0.1"); !ok || tier != RejectNone {
		t.Fatalf("1st /walletarchive/getaccount expected allow, got ok=%v tier=%q", ok, tier)
	}
	clk.Advance(10 * time.Millisecond) // refill global/ip (1000 QPS = 1ms/req) while 1 QPS archive rule stays exhausted (1000ms)
	if _, tier, ok := mgr.AcquireHTTP(context.Background(), "/walletarchive/getaccount", "10.0.0.1"); ok || tier != RejectEndpoint {
		t.Fatalf("2nd /walletarchive/getaccount expected RejectEndpoint, got ok=%v tier=%q", ok, tier)
	}

	// /walletsolidity/getaccount must NOT be affected by GetAccountOnArchiveServlet!
	if _, tier, ok := mgr.AcquireHTTP(context.Background(), "/walletsolidity/getaccount", "10.0.0.1"); !ok || tier != RejectNone {
		t.Fatalf("/walletsolidity/getaccount must be independent of archive rule, got ok=%v tier=%q", ok, tier)
	}

	// Archive endpoints without an explicit rule still inherit GlobalAPIQPS automatically.
	clk.Advance(10 * time.Millisecond)
	if _, tier, ok := mgr.AcquireHTTP(context.Background(), "/walletarchive/getcontractinfo", "10.0.0.1"); !ok || tier != RejectNone {
		t.Fatalf("1st /walletarchive/getcontractinfo expected allow, got ok=%v tier=%q", ok, tier)
	}
	// GlobalAPIQPS = 2 => 500ms per permit; advancing 10ms refills global/ip while endpoint stays exhausted.
	clk.Advance(10 * time.Millisecond)
	if _, tier, ok := mgr.AcquireHTTP(context.Background(), "/walletarchive/getcontractinfo", "10.0.0.1"); ok || tier != RejectEndpoint {
		t.Fatalf("2nd /walletarchive/getcontractinfo expected RejectEndpoint from default GlobalAPIQPS, got ok=%v tier=%q", ok, tier)
	}
	// /walletarchive/getmemofee has its own independent default GlobalAPIQPS bucket.
	if _, tier, ok := mgr.AcquireHTTP(context.Background(), "/walletarchive/getmemofee", "10.0.0.1"); !ok || tier != RejectNone {
		t.Fatalf("/walletarchive/getmemofee expected allow in own bucket, got ok=%v tier=%q", ok, tier)
	}
}

func TestRateLimitAuditEdgeCases_MiddleCancelXFFAndExactPath(t *testing.T) {
	// 1. Middle waiter cancellation must not rewind nextFreeTicket onto later active waiters.
	clk := newFakeClock()
	lim := newSmoothRateLimiter(1.0, clk.Now)
	if !lim.TryAcquire() {
		t.Fatal("initial TryAcquire must succeed")
	}
	ctxMid, cancelMid := context.WithCancel(context.Background())
	midDone := make(chan bool, 1)
	go func() { midDone <- lim.Acquire(ctxMid, 5*time.Second) }()
	time.Sleep(10 * time.Millisecond)

	ctxTail, cancelTail := context.WithCancel(context.Background())
	defer cancelTail()
	tailDone := make(chan bool, 1)
	go func() { tailDone <- lim.Acquire(ctxTail, 5*time.Second) }()
	time.Sleep(10 * time.Millisecond)

	cancelMid()
	if <-midDone {
		t.Fatal("cancelled middle waiter must return false")
	}
	// Advancing 2s reaches the tail waiter's slot (+2s); a new TryAcquire must NOT
	// steal that +2s slot before advancing past +3s.
	clk.Advance(2 * time.Second)
	if lim.TryAcquire() {
		t.Fatal("middle waiter cancellation rewound nextFreeTicket onto tail waiter's +2s slot")
	}
	cancelTail()
	<-tailDone

	// 2. X-Forwarded-For stops on unparseable token ("unknown"), strips IPv6 zone IDs,
	//    and ClientIP picks the rightmost X-Real-IP header.
	cfg := DefaultConfig()
	cfg.TrustProxyHeaders = true
	cfg.TrustedProxies = []string{"127.0.0.1/32", "::1/128"}
	mgr, err := NewManager(cfg)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	reqXFF, _ := http.NewRequest(http.MethodGet, "http://localhost/wallet/getnowblock", nil)
	reqXFF.RemoteAddr = "127.0.0.1:54321"
	reqXFF.Header.Set("X-Forwarded-For", "203.0.113.9, unknown, 127.0.0.1")
	if got := mgr.ClientIP(reqXFF); got == "203.0.113.9" {
		t.Fatalf("ClientIP walked past unparseable XFF hop into client-spoofed IP: got %q", got)
	}
	reqZone, _ := http.NewRequest(http.MethodGet, "http://localhost/wallet/getnowblock", nil)
	reqZone.RemoteAddr = "[::1%lo0]:54321"
	reqZone.Header.Add("X-Real-IP", "198.51.100.1")
	reqZone.Header.Add("X-Real-IP", "198.51.100.2")
	if got := mgr.ClientIP(reqZone); got != "198.51.100.2" {
		t.Fatalf("zoned IPv6 proxy + multi X-Real-IP = %q, want 198.51.100.2", got)
	}

	// 3. TRONHTTPComponentName matches exact ServeMux casing and rejects traversal / uppercase 404 paths.
	for _, bad := range []string{
		"/wallet/TRIGGERCONSTANTCONTRACT",
		"/wallet/foo/../triggerconstantcontract",
		"/WALLET/getnowblock",
		"/wallet//getnowblock",
	} {
		if got := TRONHTTPComponentName(bad); got != UnknownHTTPComponentName {
			t.Fatalf("TRONHTTPComponentName(%q) = %q, want %q", bad, got, UnknownHTTPComponentName)
		}
	}
	if got := TRONHTTPComponentName("/wallet/getReward"); got != "GetRewardServlet" {
		t.Fatalf("TRONHTTPComponentName(/wallet/getReward) = %q, want GetRewardServlet", got)
	}
	if got := TRONHTTPComponentName("/wallet/getBrokerage"); got != "GetBrokerageServlet" {
		t.Fatalf("TRONHTTPComponentName(/wallet/getBrokerage) = %q, want GetBrokerageServlet", got)
	}
}

func TestManagerGRPCProxyTrustIndependentOfHTTP(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.GRPCTrustProxyHeaders {
		t.Fatal("gRPC proxy trust must default to off")
	}
	cfg.GRPCTrustProxyHeaders = true
	if _, err := NewManager(cfg); err == nil {
		t.Fatal("gRPC header trust requires trusted proxies")
	}
	cfg.TrustedProxies = []string{"127.0.0.1"}
	for _, tc := range []struct {
		httpTrust, grpcTrust bool
		wantHTTP, wantGRPC   string
	}{
		{true, false, "203.0.113.7", "127.0.0.1"},
		{false, true, "127.0.0.1", "203.0.113.7"},
		{true, true, "203.0.113.7", "203.0.113.7"},
	} {
		cfg.TrustProxyHeaders, cfg.GRPCTrustProxyHeaders = tc.httpTrust, tc.grpcTrust
		m, err := NewManager(cfg)
		if err != nil {
			t.Fatal(err)
		}
		for _, header := range []string{"x-forwarded-for", "x-real-ip"} {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.RemoteAddr = "127.0.0.1:5000"
			req.Header.Set(header, "203.0.113.7")
			if got := m.ClientIP(req); got != tc.wantHTTP {
				t.Errorf("HTTP %s = %q, want %q", header, got, tc.wantHTTP)
			}
			ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(header, "203.0.113.7"))
			for ip, want := range map[string]string{"127.0.0.1": tc.wantGRPC, "192.0.2.1": "192.0.2.1"} {
				p := &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP(ip), Port: 5000}}
				if got := m.grpcClientIP(peer.NewContext(ctx, p)); got != want {
					t.Errorf("gRPC %s via %s = %q, want %q", header, ip, got, want)
				}
			}
		}
	}
}

func TestManagerEagerRulesAndCamelCaseQuotas(t *testing.T) {
	clock := newFakeClock()
	cfg := DefaultConfig()
	cfg.NowFunc = clock.Now
	cfg.APINonBlocking = true
	routes := map[string]string{
		"/wallet/createCommonTransaction": "CreateCommonTransactionServlet",
		"/wallet/updateBrokerage":         "UpdateBrokerageServlet",
	}
	for path, servlet := range routes {
		if got := TRONHTTPComponentName(path); got != servlet {
			t.Fatalf("%s resolved to %q, want %q", path, got, servlet)
		}
		cfg.HTTPRules = append(cfg.HTTPRules, Rule{Component: path, Strategy: AdapterGlobalPreemptible, ParamString: "permit=1"})
	}
	cfg.RPCRules = []Rule{{Component: "/protocol.Wallet/GetAccount", Strategy: AdapterIPQPS}}
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if m.HTTPLimiterCount() != len(routes) || m.RPCLimiterCount() != 1 {
		t.Fatalf("startup limiter counts: HTTP=%d RPC=%d", m.HTTPLimiterCount(), m.RPCLimiterCount())
	}
	if v, ok := m.rpcLimiters.Load(keyPrefixRPC + "protocol.Wallet/GetAccount"); !ok || v.(Limiter).Name() != AdapterIPQPS {
		t.Fatal("missing configured gRPC adapter at startup")
	}
	for path, servlet := range routes {
		if v, ok := m.httpLimiters.Load(keyPrefixHTTP + servlet); !ok || v.(Limiter).Name() != AdapterGlobalPreemptible {
			t.Fatalf("missing %s adapter at startup", servlet)
		}
		release, _, ok := m.AcquireHTTP(t.Context(), path, "192.0.2.3")
		if !ok || release == nil {
			t.Fatalf("failed to acquire %s permit", path)
		}
		if _, tier, ok := m.AcquireHTTP(t.Context(), servlet, "192.0.2.4"); ok || tier != RejectEndpoint {
			t.Errorf("%s did not share its servlet quota, tier=%s", path, tier)
		}
		release()
		clock.Advance(time.Second)
	}
	m.getHTTPLimiter("GetAccountServlet")
	m.getRPCLimiter("/protocol.Wallet/GetNowBlock")
	if m.HTTPLimiterCount() != len(routes)+1 || m.RPCLimiterCount() != 2 {
		t.Fatal("unconfigured known endpoints should get lazy default limiters")
	}
}
