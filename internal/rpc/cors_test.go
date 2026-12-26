package rpc

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestCORSMiddleware_DisabledPassThrough(t *testing.T) {
	called := false
	h := NewCORSMiddleware(nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodPost, "/", nil)
	req.Header.Set("Origin", "https://a.com")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if !called || rec.Code != http.StatusOK {
		t.Fatalf("expected passthrough 200, called=%v code=%d", called, rec.Code)
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("disabled CORS should not set ACAO, got %q", got)
	}
	if got := rec.Header().Get("Vary"); got != "" {
		t.Fatalf("disabled CORS should not set Vary, got %q", got)
	}
}

func TestCORSMiddleware_ExplicitOriginsAndPreflight(t *testing.T) {
	downstreamCalls := 0
	h := NewCORSMiddleware([]string{"https://a.com", "https://B.com:8443/"}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		w.WriteHeader(http.StatusOK)
	}))

	// Allowed preflight
	req := httptest.NewRequest(http.MethodOptions, "/", nil)
	req.Header.Set("Origin", "https://a.com")
	req.Header.Set("Access-Control-Request-Method", "POST")
	req.Header.Set("Access-Control-Request-Headers", "Content-Type, X-Custom-Token")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("allowed preflight status = %d, want 204", rec.Code)
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "https://a.com" {
		t.Fatalf("ACAO = %q, want https://a.com", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Methods"); !strings.Contains(got, "POST") {
		t.Fatalf("ACAM = %q, want POST", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Headers"); got != "Content-Type, X-Custom-Token" {
		t.Fatalf("ACAH = %q, want Content-Type, X-Custom-Token", got)
	}
	if !strings.Contains(strings.Join(rec.Header().Values("Vary"), ","), "Origin") {
		t.Fatalf("Vary missing Origin: %v", rec.Header().Values("Vary"))
	}
	if downstreamCalls != 0 {
		t.Fatalf("preflight should not invoke downstream handler, got %d calls", downstreamCalls)
	}

	// Disallowed preflight (including prefix-spoofing evil origin)
	for _, badOrigin := range []string{"https://evil.com", "https://a.com.evil.com", "http://a.com"} {
		preq := httptest.NewRequest(http.MethodOptions, "/", nil)
		preq.Header.Set("Origin", badOrigin)
		preq.Header.Set("Access-Control-Request-Method", "POST")
		prec := httptest.NewRecorder()
		h.ServeHTTP(prec, preq)
		if prec.Code != http.StatusForbidden {
			t.Fatalf("disallowed preflight (%q) status = %d, want 403", badOrigin, prec.Code)
		}
		if got := prec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("disallowed preflight (%q) reflected ACAO = %q", badOrigin, got)
		}
	}

	// Allowed actual request (case-insensitive host match + normalized trailing slash in config)
	areq := httptest.NewRequest(http.MethodPost, "/", nil)
	areq.Header.Set("Origin", "https://b.com:8443")
	arec := httptest.NewRecorder()
	h.ServeHTTP(arec, areq)
	if arec.Code != http.StatusOK || arec.Header().Get("Access-Control-Allow-Origin") != "https://b.com:8443" {
		t.Fatalf("allowed POST status=%d ACAO=%q", arec.Code, arec.Header().Get("Access-Control-Allow-Origin"))
	}

	// Disallowed actual request must NOT reflect Origin
	dreq := httptest.NewRequest(http.MethodPost, "/", nil)
	dreq.Header.Set("Origin", "https://evil.com")
	drec := httptest.NewRecorder()
	h.ServeHTTP(drec, dreq)
	if drec.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("disallowed POST reflected ACAO = %q", drec.Header().Get("Access-Control-Allow-Origin"))
	}
	if !strings.Contains(strings.Join(drec.Header().Values("Vary"), ","), "Origin") {
		t.Fatalf("disallowed POST missing Vary: Origin")
	}
}

func TestCORSMiddleware_Wildcard(t *testing.T) {
	h := NewCORSMiddleware([]string{"*"}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodPost, "/", nil)
	req.Header.Set("Origin", "https://any.example")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "*" {
		t.Fatalf("wildcard ACAO = %q, want *", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Credentials"); got != "" {
		t.Fatalf("wildcard must never set ACAC, got %q", got)
	}
}

func TestContextRequestTimeout_ContinuousMonotonicExecutionBudget(t *testing.T) {
	cases := []struct {
		writeTimeout time.Duration
		want         time.Duration
	}{
		{50 * time.Millisecond, 25 * time.Millisecond},
		{100 * time.Millisecond, 50 * time.Millisecond},
		{101 * time.Millisecond, 50500 * time.Microsecond},
		{150 * time.Millisecond, 75 * time.Millisecond},
		{200 * time.Millisecond, 100 * time.Millisecond},
		{250 * time.Millisecond, 150 * time.Millisecond},
		{5 * time.Second, 4900 * time.Millisecond},
		{60 * time.Second, 59900 * time.Millisecond},
	}
	var prev time.Duration
	for _, tc := range cases {
		srv := &http.Server{WriteTimeout: tc.writeTimeout}
		ctx := context.WithValue(context.Background(), http.ServerContextKey, srv)
		d, ok := ContextRequestTimeout(ctx)
		if !ok || d != tc.want {
			t.Fatalf("ContextRequestTimeout(%v) = (%v, %v), want (%v, true)", tc.writeTimeout, d, ok, tc.want)
		}
		if d <= prev {
			t.Fatalf("ContextRequestTimeout not strictly monotonic: %v -> %v (prev %v)", tc.writeTimeout, d, prev)
		}
		prev = d
	}

	// Anchored HTTP deadline must never extend past an already-shorter parent deadline.
	srv := &http.Server{WriteTimeout: 10 * time.Second}
	parentCtx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	ctx := WithHTTPRequestDeadline(context.WithValue(parentCtx, http.ServerContextKey, srv), time.Now())
	rem, ok := ContextRequestTimeout(ctx)
	if !ok || rem <= 0 || rem > 90*time.Millisecond {
		t.Fatalf("shorter parent deadline overridden: rem=%v ok=%v", rem, ok)
	}
}

type slowBodyReader struct {
	delay time.Duration
	data  *strings.Reader
	slept bool
}

func (r *slowBodyReader) Read(p []byte) (int, error) {
	if !r.slept {
		r.slept = true
		time.Sleep(r.delay)
	}
	return r.data.Read(p)
}

func (r *slowBodyReader) Close() error { return nil }

type budgetObserveService struct {
	called   atomic.Int32
	observed chan time.Duration
}

func (s *budgetObserveService) Echo(ctx context.Context) (string, error) {
	s.called.Add(1)
	if rem, ok := ContextRequestTimeout(ctx); ok {
		select {
		case s.observed <- rem:
		default:
		}
	}
	return "ok", nil
}

func TestServeHTTP_SlowBodyUploadReducesExecutionBudget(t *testing.T) {
	rpcSrv := NewServer()
	defer rpcSrv.Stop()
	svc := &budgetObserveService{observed: make(chan time.Duration, 1)}
	if err := rpcSrv.RegisterName("test", svc); err != nil {
		t.Fatalf("RegisterName: %v", err)
	}

	// WriteTimeout = 300ms => execution budget = 200ms (reserve = 100ms).
	httpSrv := &http.Server{WriteTimeout: 300 * time.Millisecond}
	payload := `{"jsonrpc":"2.0","id":1,"method":"test_echo","params":[]}`

	// 1. Body upload consumes 100ms before decode completes -> handler sees <= 125ms remaining (not a fresh 200ms).
	req := httptest.NewRequest(http.MethodPost, "/", &slowBodyReader{
		delay: 100 * time.Millisecond,
		data:  strings.NewReader(payload),
	})
	req.Header.Set("Content-Type", "application/json")
	req = req.WithContext(context.WithValue(req.Context(), http.ServerContextKey, httpSrv))
	rec := httptest.NewRecorder()
	rpcSrv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("slow-body 100ms status = %d body=%s", rec.Code, rec.Body.String())
	}
	select {
	case rem := <-svc.observed:
		if rem <= 0 || rem >= 140*time.Millisecond {
			t.Fatalf("remaining budget after 100ms body upload = %v, want (0, 140ms) out of 200ms total", rem)
		}
	default:
		t.Fatal("service did not observe ContextRequestTimeout")
	}

	// 2. Body upload consumes 230ms (> 200ms budget) -> fails closed with timeout immediately, method never runs!
	svc.called.Store(0)
	reqExpired := httptest.NewRequest(http.MethodPost, "/", &slowBodyReader{
		delay: 230 * time.Millisecond,
		data:  strings.NewReader(payload),
	})
	reqExpired.Header.Set("Content-Type", "application/json")
	reqExpired = reqExpired.WithContext(context.WithValue(reqExpired.Context(), http.ServerContextKey, httpSrv))
	recExpired := httptest.NewRecorder()
	rpcSrv.ServeHTTP(recExpired, reqExpired)
	if svc.called.Load() != 0 {
		t.Fatalf("method was called %d times despite expired HTTP entry deadline", svc.called.Load())
	}
	bodyBytes, _ := io.ReadAll(recExpired.Body)
	var rpcResp struct {
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(bodyBytes, &rpcResp); err != nil || rpcResp.Error == nil || rpcResp.Error.Code != errcodeTimeout {
		t.Fatalf("expired body upload response = %q, want JSON-RPC timeout error %d", string(bodyBytes), errcodeTimeout)
	}
}

type blockingTimeoutService struct {
	called   atomic.Int32
	canceled atomic.Int32
}

func (s *blockingTimeoutService) Wait(ctx context.Context) (string, error) {
	s.called.Add(1)
	<-ctx.Done()
	s.canceled.Add(1)
	return "", ctx.Err()
}

func TestF5_SingleNotificationTimeoutProducesNoResponse(t *testing.T) {
	rpcSrv := NewServer()
	defer rpcSrv.Stop()
	svc := &blockingTimeoutService{}
	if err := rpcSrv.RegisterName("test", svc); err != nil {
		t.Fatalf("RegisterName: %v", err)
	}

	notifPayload := `{"jsonrpc":"2.0","method":"test_wait","params":[]}`

	// 1. Pre-expired notification (slow body upload > execution budget):
	//    method must NOT run and response body must be completely empty.
	httpSrv := &http.Server{WriteTimeout: 300 * time.Millisecond}
	reqExpired := httptest.NewRequest(http.MethodPost, "/", &slowBodyReader{
		delay: 230 * time.Millisecond,
		data:  strings.NewReader(notifPayload),
	})
	reqExpired.Header.Set("Content-Type", "application/json")
	reqExpired = reqExpired.WithContext(context.WithValue(reqExpired.Context(), http.ServerContextKey, httpSrv))
	recExpired := httptest.NewRecorder()
	rpcSrv.ServeHTTP(recExpired, reqExpired)
	if svc.called.Load() != 0 {
		t.Fatalf("expired notification invoked method %d times, want 0", svc.called.Load())
	}
	if body := strings.TrimSpace(recExpired.Body.String()); body != "" {
		t.Fatalf("expired notification wrote unsolicited body %q, want empty", body)
	}

	// 2. Async timeout on a slow notification: cancels method cleanly and writes
	//    NO unsolicited JSON-RPC response, and timer exits before ServeHTTP returns.
	fastSrv := &http.Server{WriteTimeout: 60 * time.Millisecond}
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(notifPayload))
		req.Header.Set("Content-Type", "application/json")
		req = req.WithContext(context.WithValue(req.Context(), http.ServerContextKey, fastSrv))
		rec := httptest.NewRecorder()
		rpcSrv.ServeHTTP(rec, req)
		if body := strings.TrimSpace(rec.Body.String()); body != "" {
			t.Fatalf("iter %d async timed-out notification wrote unsolicited body %q, want empty", i, body)
		}
	}
	if svc.canceled.Load() < 5 {
		t.Fatalf("expected all 5 notifications to observe cancellation, got %d", svc.canceled.Load())
	}
}

func TestF6_ParallelBatchTimeoutNeverLosesResponses(t *testing.T) {
	rpcSrv := NewServer()
	defer rpcSrv.Stop()
	rpcSrv.SetBatchConcurrency(4, func(string) bool { return true })
	svc := &blockingTimeoutService{}
	if err := rpcSrv.RegisterName("test", svc); err != nil {
		t.Fatalf("RegisterName: %v", err)
	}

	httpSrv := &http.Server{WriteTimeout: 60 * time.Millisecond}
	batchPayload := `[` +
		`{"jsonrpc":"2.0","id":1,"method":"test_wait","params":[]},` +
		`{"jsonrpc":"2.0","id":2,"method":"test_wait","params":[]},` +
		`{"jsonrpc":"2.0","id":3,"method":"test_wait","params":[]},` +
		`{"jsonrpc":"2.0","id":4,"method":"test_wait","params":[]}` +
		`]`

	for iter := 0; iter < 20; iter++ {
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(batchPayload))
		req.Header.Set("Content-Type", "application/json")
		req = req.WithContext(context.WithValue(req.Context(), http.ServerContextKey, httpSrv))
		rec := httptest.NewRecorder()
		rpcSrv.ServeHTTP(rec, req)

		var resps []struct {
			ID    int `json:"id"`
			Error *struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resps); err != nil {
			t.Fatalf("iter %d decode batch timeout body %q: %v", iter, rec.Body.String(), err)
		}
		if len(resps) != 4 {
			t.Fatalf("iter %d batch timeout response count = %d, want 4 (body=%q)", iter, len(resps), rec.Body.String())
		}
		seen := make(map[int]bool, 4)
		for _, r := range resps {
			if r.Error == nil || r.Error.Code != errcodeTimeout {
				t.Fatalf("iter %d item id=%d error = %+v, want code %d", iter, r.ID, r.Error, errcodeTimeout)
			}
			seen[r.ID] = true
		}
		for id := 1; id <= 4; id++ {
			if !seen[id] {
				t.Fatalf("iter %d missing timeout response for id=%d in %q", iter, id, rec.Body.String())
			}
		}
	}

	// Mixed batch with notification + calls: notification produces no response on timeout.
	mixedPayload := `[` +
		`{"jsonrpc":"2.0","method":"test_wait","params":[]},` +
		`{"jsonrpc":"2.0","id":10,"method":"test_wait","params":[]},` +
		`{"jsonrpc":"2.0","id":11,"method":"test_wait","params":[]}` +
		`]`
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(mixedPayload))
	req.Header.Set("Content-Type", "application/json")
	req = req.WithContext(context.WithValue(req.Context(), http.ServerContextKey, httpSrv))
	rec := httptest.NewRecorder()
	rpcSrv.ServeHTTP(rec, req)
	var mixedResps []struct {
		ID    int `json:"id"`
		Error *struct {
			Code int `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &mixedResps); err != nil {
		t.Fatalf("decode mixed batch timeout %q: %v", rec.Body.String(), err)
	}
	if len(mixedResps) != 2 {
		t.Fatalf("mixed batch timeout len = %d, want 2 (notification suppressed): %q", len(mixedResps), rec.Body.String())
	}
}

func TestF7_OversizedCORSPreflightClosesPromptlyWithoutStalling(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{
		Handler: NewCORSMiddleware([]string{"https://a.com"}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		})),
		ReadTimeout: 5 * time.Second,
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })

	conn, err := net.DialTimeout("tcp", ln.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

	// Send chunked OPTIONS preflight with a 5 KiB chunk (>4 KiB cap) and intentionally
	// stall WITHOUT sending the terminal 0-chunk. Server must respond and close
	// promptly (well under 500ms) instead of stalling for ReadTimeout (5s).
	start := time.Now()
	chunk5K := strings.Repeat("a", 5120)
	rawReq := "OPTIONS / HTTP/1.1\r\n" +
		"Host: localhost\r\n" +
		"Origin: https://a.com\r\n" +
		"Access-Control-Request-Method: POST\r\n" +
		"Transfer-Encoding: chunked\r\n\r\n" +
		"1400\r\n" + chunk5K + "\r\n"
	if _, err := io.WriteString(conn, rawReq); err != nil {
		t.Fatalf("write stalled preflight: %v", err)
	}

	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("ReadResponse: %v", err)
	}
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", resp.StatusCode)
	}
	if !resp.Close {
		t.Fatalf("expected resp.Close=true (Connection: close), got Close=%v headers=%v", resp.Close, resp.Header)
	}
	// Verify server actually closes the TCP connection promptly (does not stall
	// inside post-handler r.Body.Close() waiting for the rest of the chunked stream).
	var probe [1]byte
	_, readErr := br.Read(probe[:])
	elapsed := time.Since(start)
	if readErr == nil {
		t.Fatalf("expected EOF/close after oversized preflight, got byte %x", probe[0])
	}
	if elapsed > 1*time.Second {
		t.Fatalf("oversized preflight took %v to close, want < 1s (must not stall for 5s ReadTimeout)", elapsed)
	}
}

func TestCORSOriginMatcherNormalizesDefaultPorts(t *testing.T) {
	m := NewCORSOriginMatcher([]string{"https://app.example.com", "http://local.example.com:80"})
	if hdr, ok := m.Allows("https://app.example.com:443"); !ok || hdr != "https://app.example.com:443" {
		t.Fatalf("https :443 should match default https origin, got (%q, %v)", hdr, ok)
	}
	if hdr, ok := m.Allows("http://local.example.com"); !ok || hdr != "http://local.example.com" {
		t.Fatalf("http without port should match :80 allowlist entry, got (%q, %v)", hdr, ok)
	}
	if _, ok := m.Allows("https://app.example.com:8443"); ok {
		t.Fatal("non-default port :8443 must not match default https origin")
	}
}
