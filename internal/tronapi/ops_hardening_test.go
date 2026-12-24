package tronapi

import (
	"bufio"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
)

func TestFormatBindAddrIPv4AndIPv6(t *testing.T) {
	cases := []struct {
		addr string
		port int
		want string
	}{
		{"", 8090, ":8090"},
		{"127.0.0.1", 8090, "127.0.0.1:8090"},
		{"0.0.0.0", 8090, "0.0.0.0:8090"},
		{"::1", 8090, "[::1]:8090"},
		{"[::1]", 8090, "[::1]:8090"},
		{"::", 8090, "[::]:8090"},
		{" 127.0.0.1 ", 0, "127.0.0.1:0"},
	}
	for _, tc := range cases {
		if got := formatBindAddr(tc.addr, tc.port); got != tc.want {
			t.Errorf("formatBindAddr(%q, %d) = %q, want %q", tc.addr, tc.port, got, tc.want)
		}
	}
}

func TestServerOptionsBindAddrAndWriteTimeout(t *testing.T) {
	srvDefault := NewServerWithOptions(nil, 0, ServerOptions{})
	if srvDefault.httpServer.Addr != ":0" {
		t.Fatalf("default Addr = %q, want :0", srvDefault.httpServer.Addr)
	}
	if srvDefault.httpServer.WriteTimeout != DefaultHTTPWriteTimeout {
		t.Fatalf("default WriteTimeout = %v, want %v", srvDefault.httpServer.WriteTimeout, DefaultHTTPWriteTimeout)
	}

	srvCustom := NewServerWithOptions(nil, 0, ServerOptions{
		Addr:         "127.0.0.1",
		WriteTimeout: 15 * time.Second,
	})
	if srvCustom.httpServer.Addr != "127.0.0.1:0" {
		t.Fatalf("custom Addr = %q, want 127.0.0.1:0", srvCustom.httpServer.Addr)
	}
	if srvCustom.httpServer.WriteTimeout != 15*time.Second {
		t.Fatalf("custom WriteTimeout = %v, want 15s", srvCustom.httpServer.WriteTimeout)
	}
	if err := srvCustom.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = srvCustom.Stop() })
	if addr := srvCustom.ListenAddr(); !strings.HasPrefix(addr, "127.0.0.1:") {
		t.Fatalf("ListenAddr = %q, want 127.0.0.1:*", addr)
	}
}

func TestServerCORSAllowDenyPreflightAndOptionsStar(t *testing.T) {
	// 1. Disabled by default: no CORS headers emitted.
	srvDisabled := NewServerWithOptions(nil, 0, ServerOptions{})
	req := httptest.NewRequest(http.MethodGet, "/wallet/metrics", nil)
	req.Header.Set("Origin", "https://a.com")
	rec := httptest.NewRecorder()
	srvDisabled.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("disabled CORS GET /wallet/metrics status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("disabled CORS set ACAO = %q", got)
	}

	// 2. Explicit allowlist.
	srv := NewServerWithOptions(nil, 0, ServerOptions{
		CORSAllowedOrigins: []string{"https://a.com", "https://b.com:8443"},
	})

	// Allowed OPTIONS preflight
	preReq := httptest.NewRequest(http.MethodOptions, "/wallet/getaccount", nil)
	preReq.Header.Set("Origin", "https://a.com")
	preReq.Header.Set("Access-Control-Request-Method", "POST")
	preReq.Header.Set("Access-Control-Request-Headers", "Content-Type, X-Tron-Block-Number")
	preRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(preRec, preReq)
	if preRec.Code != http.StatusNoContent {
		t.Fatalf("allowed preflight status = %d, want 204", preRec.Code)
	}
	if got := preRec.Header().Get("Access-Control-Allow-Origin"); got != "https://a.com" {
		t.Fatalf("allowed preflight ACAO = %q, want https://a.com", got)
	}
	if got := preRec.Header().Get("Access-Control-Allow-Methods"); !strings.Contains(got, "POST") {
		t.Fatalf("allowed preflight ACAM = %q", got)
	}
	if got := preRec.Header().Get("Access-Control-Allow-Headers"); got != "Content-Type, X-Tron-Block-Number" {
		t.Fatalf("allowed preflight ACAH = %q", got)
	}
	if !strings.Contains(strings.Join(preRec.Header().Values("Vary"), ","), "Origin") {
		t.Fatalf("allowed preflight missing Vary: Origin")
	}

	// Disallowed OPTIONS preflight rejected with 403 and no ACAO
	for _, badOrigin := range []string{"https://evil.com", "https://a.com.evil.com"} {
		badPre := httptest.NewRequest(http.MethodOptions, "/wallet/getaccount", nil)
		badPre.Header.Set("Origin", badOrigin)
		badPre.Header.Set("Access-Control-Request-Method", "POST")
		badRec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(badRec, badPre)
		if badRec.Code != http.StatusForbidden {
			t.Fatalf("disallowed preflight (%q) status = %d, want 403", badOrigin, badRec.Code)
		}
		if got := badRec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("disallowed preflight (%q) leaked ACAO = %q", badOrigin, got)
		}
	}

	// Allowed actual GET
	okReq := httptest.NewRequest(http.MethodGet, "/wallet/metrics", nil)
	okReq.Header.Set("Origin", "https://b.com:8443")
	okRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(okRec, okReq)
	if okRec.Code != http.StatusOK || okRec.Header().Get("Access-Control-Allow-Origin") != "https://b.com:8443" {
		t.Fatalf("allowed GET status=%d ACAO=%q", okRec.Code, okRec.Header().Get("Access-Control-Allow-Origin"))
	}

	// Disallowed actual GET must NOT reflect origin
	denyReq := httptest.NewRequest(http.MethodGet, "/wallet/metrics", nil)
	denyReq.Header.Set("Origin", "https://evil.com")
	denyRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(denyRec, denyReq)
	if denyRec.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("disallowed GET reflected ACAO = %q", denyRec.Header().Get("Access-Control-Allow-Origin"))
	}
	if !strings.Contains(strings.Join(denyRec.Header().Values("Vary"), ","), "Origin") {
		t.Fatalf("disallowed GET missing Vary: Origin")
	}

	// OPTIONS * still passes through to the OPTIONS * handler
	starReq := httptest.NewRequest(http.MethodOptions, "/", nil)
	starReq.RequestURI = "*"
	starRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(starRec, starReq)
	if starRec.Code != http.StatusOK {
		t.Fatalf("OPTIONS * status = %d, want 200", starRec.Code)
	}

	// 3. Wildcard "*"
	srvWild := NewServerWithOptions(nil, 0, ServerOptions{CORSAllowedOrigins: []string{"*"}})
	wReq := httptest.NewRequest(http.MethodGet, "/wallet/metrics", nil)
	wReq.Header.Set("Origin", "https://anything.example")
	wRec := httptest.NewRecorder()
	srvWild.Handler().ServeHTTP(wRec, wReq)
	if wRec.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("wildcard ACAO = %q, want *", wRec.Header().Get("Access-Control-Allow-Origin"))
	}
}

func TestHTTPMetricsPerRouteAndBoundedCardinality(t *testing.T) {
	metrics.Enable()
	reg := metrics.NewRegistry()
	mux := http.NewServeMux()
	mux.HandleFunc("/wallet/getaccount", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("fail") == "1" {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/walletarchive/getaccount", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	h := httpMetricsMiddleware(reg, mux)

	// 1. Successful /wallet/getaccount
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/wallet/getaccount?address=4101", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}

	// 2. Failing /wallet/getaccount
	recErr := httptest.NewRecorder()
	h.ServeHTTP(recErr, httptest.NewRequest(http.MethodGet, "/wallet/getaccount?fail=1", nil))
	if recErr.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", recErr.Code)
	}

	// 3. Successful /walletarchive/getaccount
	recArch := httptest.NewRecorder()
	h.ServeHTTP(recArch, httptest.NewRequest(http.MethodGet, "/walletarchive/getaccount?block_number=42", nil))
	if recArch.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recArch.Code)
	}

	// 4. Flood 50 distinct arbitrary unknown paths concurrently -> all collapse to "_unknown"
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			r := httptest.NewRecorder()
			path := fmt.Sprintf("/wallet/random-404-path-%d/extra?secret=%d", idx, idx)
			h.ServeHTTP(r, httptest.NewRequest(http.MethodGet, path, nil))
		}(i)
	}
	wg.Wait()

	getCounter := func(name string) int64 {
		c, ok := reg.Get(name).(*metrics.Counter)
		if !ok {
			t.Fatalf("metric %q missing or not *metrics.Counter", name)
		}
		return c.Snapshot().Count()
	}
	getHistCount := func(name string) int64 {
		hist, ok := reg.Get(name).(metrics.Histogram)
		if !ok {
			t.Fatalf("metric %q missing or not Histogram", name)
		}
		return hist.Snapshot().Count()
	}

	if got := getCounter("http/requests"); got != 53 {
		t.Fatalf("http/requests = %d, want 53", got)
	}
	if got := getCounter("http/success"); got != 2 {
		t.Fatalf("http/success = %d, want 2", got)
	}
	if got := getCounter("http/failure"); got != 51 {
		t.Fatalf("http/failure = %d, want 51", got)
	}
	if got := getCounter("http/requests/GetAccountServlet"); got != 2 {
		t.Fatalf("GetAccountServlet requests = %d, want 2", got)
	}
	if got := getCounter("http/errors/GetAccountServlet"); got != 1 {
		t.Fatalf("GetAccountServlet errors = %d, want 1", got)
	}
	if got := getHistCount("http/duration/GetAccountServlet/success"); got != 1 {
		t.Fatalf("GetAccountServlet success hist count = %d, want 1", got)
	}
	// C-05 regression: consecutive snapshots with zero traffic must NOT reset _count to 0!
	if got := getHistCount("http/duration/GetAccountServlet/success"); got != 1 {
		t.Fatalf("GetAccountServlet success hist count on 2nd snapshot = %d, want 1 (must not reset on scrape)", got)
	}
	if got := getHistCount("http/duration/GetAccountServlet/failure"); got != 1 {
		t.Fatalf("GetAccountServlet failure hist count = %d, want 1", got)
	}
	if got := getCounter("http/requests/GetAccountOnArchiveServlet"); got != 1 {
		t.Fatalf("GetAccountOnArchiveServlet requests = %d, want 1", got)
	}
	if got := getCounter("http/requests/_unknown"); got != 50 {
		t.Fatalf("_unknown requests = %d, want 50", got)
	}
	if got := getCounter("http/errors/_unknown"); got != 50 {
		t.Fatalf("_unknown errors = %d, want 50", got)
	}

	// Verify NO raw URL path or query string ever leaked into registry keys.
	reg.Each(func(name string, _ any) {
		if strings.Contains(name, "random-404") || strings.Contains(name, "secret") || strings.Contains(name, "block_number") {
			t.Fatalf("unbounded raw URL leaked into metric name: %q", name)
		}
	})
}

// TestC04_KeepAliveChunkedCORSPreflightPreservesChunkTracking verifies that a
// chunked OPTIONS CORS preflight (both allowed 204 and disallowed 403) claims
// and retires its connection-level chunk tracking slot so a subsequent keep-alive
// chunked POST reports the exact Java-compatible first-chunk overflow (129>128,
// NOT 132>128).
func TestC04_KeepAliveChunkedCORSPreflightPreservesChunkTracking(t *testing.T) {
	srv := NewServerWithOptions(nil, 0, ServerOptions{
		Addr:               "127.0.0.1",
		MaxRequestSize:     128,
		CORSAllowedOrigins: []string{"https://a.com"},
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop() })

	body129 := strings.Repeat(" ", 129)
	req129Plus3KA := "POST /wallet/triggerconstantcontract HTTP/1.1\r\n" +
		"Host: localhost\r\n" +
		"Content-Type: application/json; charset=UTF-8\r\n" +
		"Transfer-Encoding: chunked\r\n\r\n" +
		"81\r\n" + body129 + "\r\n3\r\n   \r\n0\r\n\r\n"

	for _, tc := range []struct {
		name       string
		origin     string
		wantCode   int
		wantACAO   string
	}{
		{"allowed_preflight", "https://a.com", http.StatusNoContent, "https://a.com"},
		{"disallowed_preflight", "https://evil.com", http.StatusForbidden, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, err := net.DialTimeout("tcp", srv.ListenAddr(), 5*time.Second)
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			br := bufio.NewReader(conn)

			reqOpt := "OPTIONS /wallet/triggerconstantcontract HTTP/1.1\r\n" +
				"Host: localhost\r\n" +
				"Origin: " + tc.origin + "\r\n" +
				"Access-Control-Request-Method: POST\r\n" +
				"Transfer-Encoding: chunked\r\n\r\n" +
				"2\r\n{}\r\n0\r\n\r\n"
			if _, err := io.WriteString(conn, reqOpt); err != nil {
				t.Fatalf("write OPTIONS: %v", err)
			}
			optResp, err := http.ReadResponse(br, nil)
			if err != nil {
				t.Fatalf("read OPTIONS resp: %v", err)
			}
			_, _ = io.ReadAll(optResp.Body)
			optResp.Body.Close()
			if optResp.StatusCode != tc.wantCode || optResp.Header.Get("Access-Control-Allow-Origin") != tc.wantACAO {
				t.Fatalf("OPTIONS resp = (code=%d, ACAO=%q), want (%d, %q)",
					optResp.StatusCode, optResp.Header.Get("Access-Control-Allow-Origin"), tc.wantCode, tc.wantACAO)
			}

			// Send 129-byte + 3-byte chunked POST on the SAME keep-alive connection.
			if _, err := io.WriteString(conn, req129Plus3KA); err != nil {
				t.Fatalf("write POST 129+3: %v", err)
			}
			postResp, err := http.ReadResponse(br, nil)
			if err != nil {
				t.Fatalf("read POST resp: %v", err)
			}
			postBody, err := io.ReadAll(postResp.Body)
			postResp.Body.Close()
			if err != nil {
				t.Fatalf("read POST body: %v", err)
			}
			var parsed struct {
				Result struct {
					Code    string `json:"code"`
					Message string `json:"message"`
				} `json:"result"`
			}
			if err := json.Unmarshal(postBody, &parsed); err != nil {
				t.Fatalf("decode POST body %q: %v", string(postBody), err)
			}
			msgBytes, err := hex.DecodeString(parsed.Result.Message)
			if err != nil {
				t.Fatalf("hex decode result.message %q: %v", parsed.Result.Message, err)
			}
			const wantMsg = "class org.eclipse.jetty.http.BadMessageException : 413: Request body is too large: 129>128"
			if parsed.Result.Code != "OTHER_ERROR" || string(msgBytes) != wantMsg {
				t.Fatalf("post-CORS-preflight 129+3 = (code=%q, msg=%q), want (OTHER_ERROR, %q)",
					parsed.Result.Code, string(msgBytes), wantMsg)
			}
		})
	}
}

// TestF7_TronAPIOversizedOptionsAndPreflightClosePromptly verifies that both
// chunked CORS preflights and chunked OPTIONS * with >4 KiB stalled bodies
// close promptly through statusCaptureResponseWriter without stalling in
// net/http's post-handler 256 KiB drain (30s ReadTimeout).
func TestF7_TronAPIOversizedOptionsAndPreflightClosePromptly(t *testing.T) {
	srv := NewServerWithOptions(nil, 0, ServerOptions{
		Addr:               "127.0.0.1",
		CORSAllowedOrigins: []string{"https://a.com"},
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop() })

	chunk5K := strings.Repeat("b", 5120)
	cases := []struct {
		name     string
		reqHead  string
		wantCode int
	}{
		{
			name: "cors_preflight",
			reqHead: "OPTIONS /wallet/getaccount HTTP/1.1\r\n" +
				"Host: localhost\r\n" +
				"Origin: https://a.com\r\n" +
				"Access-Control-Request-Method: POST\r\n" +
				"Transfer-Encoding: chunked\r\n\r\n",
			wantCode: http.StatusNoContent,
		},
		{
			name: "options_star",
			reqHead: "OPTIONS * HTTP/1.1\r\n" +
				"Host: localhost\r\n" +
				"Transfer-Encoding: chunked\r\n\r\n",
			wantCode: http.StatusOK,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conn, err := net.DialTimeout("tcp", srv.ListenAddr(), 2*time.Second)
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

			start := time.Now()
			// Send 5 KiB chunk (>4 KiB bound) and intentionally stall without terminal 0-chunk.
			if _, err := io.WriteString(conn, tc.reqHead+"1400\r\n"+chunk5K+"\r\n"); err != nil {
				t.Fatalf("write: %v", err)
			}
			br := bufio.NewReader(conn)
			resp, err := http.ReadResponse(br, nil)
			if err != nil {
				t.Fatalf("ReadResponse: %v", err)
			}
			_, _ = io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != tc.wantCode {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tc.wantCode)
			}
			if !resp.Close {
				t.Fatalf("expected resp.Close=true (Connection: close), got Close=%v headers=%v", resp.Close, resp.Header)
			}
			var probe [1]byte
			_, readErr := br.Read(probe[:])
			elapsed := time.Since(start)
			if readErr == nil {
				t.Fatalf("expected server close/EOF after oversized %s", tc.name)
			}
			if elapsed > 1*time.Second {
				t.Fatalf("oversized %s took %v to close, want < 1s (must not stall for 30s ReadTimeout)", tc.name, elapsed)
			}
		})
	}
}
