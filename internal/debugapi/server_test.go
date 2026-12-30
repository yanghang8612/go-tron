package debugapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"google.golang.org/grpc/test/bufconn"
)

// TestServer_PProfIndexServes binds on an ephemeral port, fetches the pprof
// index, and verifies the standard "/debug/pprof/" page renders. This catches
// regressions where a route gets dropped (e.g. someone replaces the mux
// without re-mounting pprof.Index).
func TestServer_PProfIndexServes(t *testing.T) {
	s := NewServer("127.0.0.1:0")
	t.Cleanup(func() { _ = s.Stop() })
	client := startTestServer(t, s)

	addr := s.ListenAddr()
	if addr != "bufconn" && !strings.Contains(addr, ":") {
		t.Fatalf("expected host:port addr, got %q", addr)
	}
	url := "http://" + addr + "/debug/pprof/"
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "goroutine") {
		t.Fatalf("expected pprof index to mention 'goroutine', got:\n%s", body)
	}
}

func TestServer_MetricsSupportsPrefixFilter(t *testing.T) {
	const (
		includedName = "debugapi-test/cache/hit"
		excludedName = "debugapi-test/compact/debt"
	)
	metrics.DefaultRegistry.Unregister(includedName)
	metrics.DefaultRegistry.Unregister(excludedName)
	t.Cleanup(func() {
		metrics.DefaultRegistry.Unregister(includedName)
		metrics.DefaultRegistry.Unregister(excludedName)
	})
	metrics.GetOrRegisterGauge(includedName, nil).Update(42)
	metrics.GetOrRegisterGauge(excludedName, nil).Update(99)

	s := NewServer("127.0.0.1:0")
	t.Cleanup(func() { _ = s.Stop() })
	client := startTestServer(t, s)
	resp, err := client.Get("http://" + s.ListenAddr() + "/debug/pprof/metrics?prefix=debugapi-test/cache/")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var body struct {
		Prefix  string                            `json:"prefix"`
		Count   int                               `json:"count"`
		Metrics map[string]map[string]interface{} `json:"metrics"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body.Prefix != "debugapi-test/cache/" || body.Count != 1 {
		t.Fatalf("metrics response prefix/count = %q/%d, want debugapi-test/cache//1", body.Prefix, body.Count)
	}
	if got := body.Metrics[includedName]["value"]; got != float64(42) {
		t.Fatalf("included gauge value = %#v, want 42", got)
	}
	if _, ok := body.Metrics[excludedName]; ok {
		t.Fatal("prefix filter included unrelated metric")
	}
}

func TestServer_MetricsSupportsMultiplePrefixFilters(t *testing.T) {
	const (
		cacheName   = "debugapi-multi/cache/hit"
		compactName = "debugapi-multi/compact/debt"
		excluded    = "debugapi-multi/other/value"
	)
	for _, name := range []string{cacheName, compactName, excluded} {
		metrics.DefaultRegistry.Unregister(name)
		name := name
		t.Cleanup(func() { metrics.DefaultRegistry.Unregister(name) })
	}
	metrics.GetOrRegisterGauge(cacheName, nil).Update(1)
	metrics.GetOrRegisterGauge(compactName, nil).Update(2)
	metrics.GetOrRegisterGauge(excluded, nil).Update(3)

	s := NewServer("127.0.0.1:0")
	t.Cleanup(func() { _ = s.Stop() })
	client := startTestServer(t, s)
	resp, err := client.Get("http://" + s.ListenAddr() + "/debug/metrics?prefix=debugapi-multi%2Fcache%2F&prefix=debugapi-multi%2Fcompact%2F")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body struct {
		Prefix   string                            `json:"prefix"`
		Prefixes []string                          `json:"prefixes"`
		Count    int                               `json:"count"`
		Metrics  map[string]map[string]interface{} `json:"metrics"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body.Prefix != "" || len(body.Prefixes) != 2 || body.Count != 2 {
		t.Fatalf("metrics response prefix/prefixes/count = %q/%v/%d", body.Prefix, body.Prefixes, body.Count)
	}
	if _, ok := body.Metrics[cacheName]; !ok {
		t.Fatalf("missing %s", cacheName)
	}
	if _, ok := body.Metrics[compactName]; !ok {
		t.Fatalf("missing %s", compactName)
	}
	if _, ok := body.Metrics[excluded]; ok {
		t.Fatal("multi-prefix filter included unrelated metric")
	}
}

func TestDebugMutationGuardsBlockMutexAndStateHotspots(t *testing.T) {
	srv := NewServer("127.0.0.1:0")

	// Preserve and restore global runtime profiler and hotspot tracker state.
	prevMutexFrac := runtime.SetMutexProfileFraction(0)
	tracker := state.DefaultKVHotspotTracker()
	prevEnabled := tracker.Enabled()
	tracker.SetEnabled(false)
	tracker.Reset()
	t.Cleanup(func() {
		runtime.SetBlockProfileRate(0)
		runtime.SetMutexProfileFraction(prevMutexFrac)
		tracker.SetEnabled(prevEnabled)
		tracker.Reset()
	})

	// Seed one tracked entry while briefly enabled so we can verify GET cannot reset it.
	tracker.SetEnabled(true)
	tracker.Record(kvdomains.SystemDynamicProperty, []byte{0x01, 0x02}, false, 16)
	tracker.SetEnabled(false)

	// 1. Plain GET must be rejected (405) on /debug/block, /debug/mutex, and mutating /debug/state-hotspots.
	for _, target := range []string{
		"http://127.0.0.1:6062/debug/block?rate=1",
		"http://127.0.0.1:6062/debug/mutex?fraction=1",
		"http://127.0.0.1:6062/debug/state-hotspots?enabled=true",
		"http://127.0.0.1:6062/debug/state-hotspots?reset=true",
		"http://127.0.0.1:6062/debug/state-hotspots?enabled=false",
	} {
		rec := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("GET %s status = %d, want 405 body=%s", target, rec.Code, rec.Body.String())
		}
		if allow := rec.Header().Get("Allow"); !strings.Contains(allow, http.MethodPost) {
			t.Fatalf("GET %s Allow header = %q, want POST", target, allow)
		}
	}
	if got := runtime.SetMutexProfileFraction(-1); got != 0 {
		t.Fatalf("GET /debug/mutex mutated fraction to %d", got)
	}
	if tracker.Enabled() {
		t.Fatal("GET /debug/state-hotspots?enabled=true mutated enabled state")
	}
	if got := tracker.Top(10, state.HotspotSortByActivity, ""); len(got) != 1 {
		t.Fatalf("GET /debug/state-hotspots?reset=true cleared entries: len=%d", len(got))
	}

	// 2. Proxied, non-loopback Host, and missing-CSRF POSTs must be rejected on all three endpoints.
	for _, target := range []string{
		"/debug/block?rate=100",
		"/debug/mutex?fraction=5",
		"/debug/state-hotspots?enabled=true&reset=true",
	} {
		// Proxied X-Forwarded-For -> 403
		reqXFF := newDebugLogPost(target, nil)
		reqXFF.Header.Set("X-Forwarded-For", "203.0.113.10")
		rec := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(rec, reqXFF)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("X-Forwarded-For POST %s status = %d, want 403", target, rec.Code)
		}

		// Proxied X-Real-IP -> 403
		reqXRI := newDebugLogPost(target, nil)
		reqXRI.Header.Set("X-Real-IP", "203.0.113.11")
		rec = httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(rec, reqXRI)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("X-Real-IP POST %s status = %d, want 403", target, rec.Code)
		}

		// Non-loopback Host (DNS rebinding) -> 403
		reqHost := newDebugLogPost(target, nil)
		reqHost.Host = "evil.attacker:6062"
		rec = httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(rec, reqHost)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("non-loopback Host POST %s status = %d, want 403", target, rec.Code)
		}

		// Missing CSRF header -> 415
		reqNoCSRF := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:6062"+target, nil)
		rec = httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(rec, reqNoCSRF)
		if rec.Code != http.StatusUnsupportedMediaType {
			t.Fatalf("POST without CSRF header %s status = %d, want 415", target, rec.Code)
		}
	}
	if got := runtime.SetMutexProfileFraction(-1); got != 0 {
		t.Fatalf("rejected POST mutated mutex fraction to %d", got)
	}
	if tracker.Enabled() || len(tracker.Top(10, state.HotspotSortByActivity, "")) != 1 {
		t.Fatal("rejected POST mutated hotspot tracker")
	}

	// 3. Read-only GET /debug/state-hotspots (with top/sort/domain) continues to work without CSRF header.
	rec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:6062/debug/state-hotspots?top=10&sort=puts&domain=SystemDynamicProperty", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("read-only GET /debug/state-hotspots status = %d body=%s", rec.Code, rec.Body.String())
	}
	var snap struct {
		Enabled bool `json:"enabled"`
		Count   int  `json:"count"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
		t.Fatalf("decode read-only state-hotspots JSON: %v", err)
	}
	if snap.Enabled || snap.Count != 1 {
		t.Fatalf("read-only state-hotspots snapshot = %+v, want enabled=false count=1", snap)
	}

	// 4. Valid loopback POST with X-Gtron-Debug: 1 succeeds and mutates runtime state.
	rec = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, newDebugLogPost("/debug/block?rate=1000", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "1000 ns") {
		t.Fatalf("valid POST /debug/block = %d %s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, newDebugLogPost("/debug/mutex?fraction=7", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "7") {
		t.Fatalf("valid POST /debug/mutex = %d %s", rec.Code, rec.Body.String())
	}
	if got := runtime.SetMutexProfileFraction(-1); got != 7 {
		t.Fatalf("mutex fraction after valid POST = %d, want 7", got)
	}

	rec = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, newDebugLogPost("/debug/state-hotspots?enabled=true&reset=true", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("valid POST /debug/state-hotspots = %d %s", rec.Code, rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
		t.Fatalf("decode POST state-hotspots JSON: %v", err)
	}
	if !snap.Enabled || snap.Count != 0 {
		t.Fatalf("POST state-hotspots snapshot = %+v, want enabled=true count=0", snap)
	}

	// 5. Invalid mutation arguments return 400 without partial mutation.
	for _, target := range []string{
		"/debug/block?rate=-1",
		"/debug/block?rate=bogus",
		"/debug/mutex?fraction=-5",
		"/debug/state-hotspots?enabled=false&reset=notabool",
	} {
		rec = httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(rec, newDebugLogPost(target, nil))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("invalid param POST %s status = %d, want 400", target, rec.Code)
		}
	}
	if !tracker.Enabled() {
		t.Fatal("invalid reset param should not have partially applied enabled=false")
	}
}

// Exercise net/http over an in-memory listener when the test sandbox denies
// loopback binds. Other listen failures must still fail the test.
func startTestServer(t *testing.T, s *Server) *http.Client {
	t.Helper()
	err := s.Start()
	client := &http.Client{Timeout: 5 * time.Second}
	if errors.Is(err, syscall.EPERM) {
		ln := bufconn.Listen(1 << 20)
		err = s.start(func(string, string) (net.Listener, error) { return ln, nil })
		client.Transport = &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return ln.DialContext(ctx)
		}}
		t.Cleanup(client.CloseIdleConnections)
	}
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	return client
}

func TestServerConcurrentLifecycle(t *testing.T) {
	s := NewServer("127.0.0.1:0")
	if s.ListenAddr() != "" || s.httpServer.IdleTimeout != 120*time.Second {
		t.Fatal("unexpected initial listener or idle timeout")
	}
	var wg sync.WaitGroup
	var listens int
	listen := func(string, string) (net.Listener, error) {
		listens++
		return bufconn.Listen(1024), nil
	}
	for range 8 {
		wg.Go(func() {
			_ = s.start(listen)
			_ = s.ListenAddr()
		})
	}
	wg.Wait()
	addr := s.ListenAddr()
	if addr == "" || listens != 1 || s.Start() == nil || s.ListenAddr() != addr {
		t.Fatalf("duplicate Start replaced listener: address=%q listens=%d", addr, listens)
	}
	for range 8 {
		wg.Go(func() {
			_ = s.ListenAddr()
			if err := s.Stop(); err != nil {
				t.Error(err)
			}
		})
		wg.Go(func() {
			if s.start(listen) == nil {
				t.Error("restarted a single-use server")
			}
		})
	}
	wg.Wait()
	if s.ListenAddr() != "" || listens != 1 {
		t.Fatal("listener leaked after Stop")
	}
}

func TestDebugMetricsRefreshFreezerWork(t *testing.T) {
	const name = "chain/freezer/v2/work/refresh_unix_nanos"
	s := NewServer("127.0.0.1:0")
	for _, path := range []string{"/debug/metrics", "/debug/pprof/metrics"} {
		metrics.GetOrRegisterGauge(name, nil).Update(0)
		rec := httptest.NewRecorder()
		s.httpServer.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path+"?prefix="+name, nil))
		var body struct {
			Metrics map[string]map[string]int64
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if body.Metrics[name]["value"] <= 0 {
			t.Fatalf("%s did not refresh work metrics: %s", path, rec.Body.String())
		}
	}
}

func TestStateHotspotsTopBound(t *testing.T) {
	tracker := state.DefaultKVHotspotTracker()
	enabled := tracker.Enabled()
	t.Cleanup(func() {
		tracker.SetEnabled(enabled)
		tracker.Reset()
	})
	tracker.Reset()
	tracker.SetEnabled(true)
	for i := 0; i <= maxStateHotspotsTop; i++ {
		tracker.Record(kvdomains.SystemDynamicProperty, []byte{byte(i >> 8), byte(i)}, false, 1)
	}
	s := NewServer("127.0.0.1:0")
	for _, top := range []string{"0", "10001", "-1", "3bad"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/debug/state-hotspots?top="+top, nil)
		s.httpServer.Handler.ServeHTTP(rec, req)
		if top == "-1" || top == "3bad" {
			if rec.Code != http.StatusBadRequest {
				t.Errorf("top=%s status=%d, want 400", top, rec.Code)
			}
			continue
		}
		var body struct {
			Count int
			Top   []struct{}
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if body.Count != 10000 || len(body.Top) != 10000 {
			t.Errorf("top=%s returned count=%d, rows=%d", top, body.Count, len(body.Top))
		}
	}
}
