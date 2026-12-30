package metricsapi

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
	"google.golang.org/grpc/test/bufconn"
)

func TestServerExportsMetricsWithoutDebugRoutes(t *testing.T) {
	registry := metrics.NewRegistry()
	gauge := metrics.NewRegisteredGauge("gtron/test/value", registry)
	gauge.Update(42)

	server := newServer("127.0.0.1:0", registry)
	client := startTestServer(t, server)
	t.Cleanup(func() {
		if err := server.Stop(); err != nil {
			t.Errorf("stop metrics server: %v", err)
		}
	})

	baseURL := "http://" + server.ListenAddr()
	for _, path := range []string{"/metrics", "/debug/metrics/prometheus"} {
		resp, err := client.Get(baseURL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			t.Fatalf("read %s: %v", path, readErr)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d", path, resp.StatusCode)
		}
		if !strings.Contains(string(body), "gtron_test_value 42") {
			t.Fatalf("GET %s body does not contain exported gauge: %q", path, body)
		}
	}

	resp, err := client.Get(baseURL + "/debug/pprof/")
	if err != nil {
		t.Fatalf("GET pprof route: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("pprof status = %d, want 404", resp.StatusCode)
	}
}

func TestServerExportsHTTPAndGRPCPerRouteMetricsInValidPrometheusFormat(t *testing.T) {
	metrics.Enable()
	registry := metrics.NewRegistry()
	metrics.GetOrRegisterCounter("http/requests", registry).Inc(3)
	metrics.GetOrRegisterCounter("http/requests/GetAccountOnArchiveServlet", registry).Inc(2)
	metrics.GetOrRegisterCounter("http/errors/GetAccountOnArchiveServlet", registry).Inc(1)
	metrics.GetOrRegisterHistogramLazy("http/duration/GetAccountOnArchiveServlet/success", registry, func() metrics.Sample {
		return metrics.NewExpDecaySample(1028, 0.015)
	}).Update(12345)

	metrics.GetOrRegisterCounter("grpc/requests", registry).Inc(4)
	metrics.GetOrRegisterCounter("grpc/requests/protocol_Wallet/GetAccount", registry).Inc(4)
	metrics.GetOrRegisterCounter("grpc/errors/protocol_Wallet/GetAccount", registry).Inc(1)
	metrics.GetOrRegisterHistogramLazy("grpc/duration/protocol_Wallet/GetAccount/success", registry, func() metrics.Sample {
		return metrics.NewExpDecaySample(1028, 0.015)
	}).Update(54321)

	server := newServer("127.0.0.1:0", registry)
	client := startTestServer(t, server)
	t.Cleanup(func() { _ = server.Stop() })

	// C-05 regression: scrape /metrics TWICE consecutively with zero traffic
	// between scrapes and verify duration _count counters never reset to 0.
	for scrape := 1; scrape <= 2; scrape++ {
		resp, err := client.Get("http://" + server.ListenAddr() + "/metrics")
		if err != nil {
			t.Fatalf("scrape %d GET /metrics: %v", scrape, err)
		}
		bodyBytes, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatalf("scrape %d read /metrics: %v", scrape, err)
		}
		body := string(bodyBytes)
		for _, want := range []string{
			"http_requests 3",
			"http_requests_GetAccountOnArchiveServlet 2",
			"http_errors_GetAccountOnArchiveServlet 1",
			"http_duration_GetAccountOnArchiveServlet_success_count 1",
			"grpc_requests 4",
			"grpc_requests_protocol_Wallet_GetAccount 4",
			"grpc_errors_protocol_Wallet_GetAccount 1",
			"grpc_duration_protocol_Wallet_GetAccount_success_count 1",
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("scrape %d missing %q in /metrics output:\n%s", scrape, want, body)
			}
		}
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
	s := newServer("127.0.0.1:0", metrics.NewRegistry())
	if s.ListenAddr() != "" || s.httpServer.IdleTimeout != 120*time.Second {
		t.Fatal("unexpected initial listener or idle timeout")
	}
	if s.httpServer.ReadTimeout != 15*time.Second || s.httpServer.WriteTimeout != 30*time.Second {
		t.Fatal("unexpected metrics timeouts")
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

type blockingRegistry struct {
	metrics.Registry
	entered, resume chan struct{}
}

func (b *blockingRegistry) Each(visit func(string, any)) {
	close(b.entered)
	<-b.resume
	b.Registry.Each(visit)
}

func TestStopDrainsMetricsRequest(t *testing.T) {
	// Dispatch directly to isolate handler tracking from net/http's own
	// connection draining, which can finish earlier on timeout.
	synctest.Test(t, func(t *testing.T) {
		reg := &blockingRegistry{metrics.NewRegistry(), make(chan struct{}), make(chan struct{})}
		s := newServer("127.0.0.1:0", reg)
		base := s.httpServer.BaseContext(nil)
		req := httptest.NewRequestWithContext(base, http.MethodGet, "/metrics", nil)
		rec := httptest.NewRecorder()
		go s.httpServer.Handler.ServeHTTP(rec, req)
		<-reg.entered
		stopped := make(chan error, 1)
		go func() { stopped <- s.Stop() }()
		synctest.Wait()
		if base.Err() != context.Canceled {
			t.Fatal("Stop did not cancel the server context")
		}
		select {
		case <-stopped:
			t.Fatal("Stop returned with a scrape still active")
		default:
		}
		close(reg.resume)
		if err := <-stopped; err != nil || rec.Code != http.StatusOK {
			t.Fatalf("drain: Stop=%v, HTTP=%d", err, rec.Code)
		}
	})
}

func TestPrometheusCounterTypesAndLength(t *testing.T) {
	reg := metrics.NewRegistry()
	c := newNodeCollector(NodeSources{
		APIRateLimitStats:           func() APIRateLimitSnapshot { return APIRateLimitSnapshot{AllowedTotal: 17} },
		StateLifecycleFailureActive: func() bool { return true },
	}, reg, time.Hour)
	c.collect()
	metrics.NewRegisteredCounterFloat64("test/total_cost", reg).Inc(2.5)
	chain := NewChainMetrics()
	chain.witnessSetChanges.WithLabelValues("add", "test").Inc()
	for i, s := range []*Server{newServer("", reg), newServer("", reg, chain.registry)} {
		rec := httptest.NewRecorder()
		s.httpServer.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		body := rec.Body.String()
		for _, want := range []string{
			"# TYPE api_ratelimit_allowed counter\napi_ratelimit_allowed 17\n",
			"# TYPE test_total_cost counter\ntest_total_cost 2.5\n",
			"# TYPE api_ratelimit_global_ip_cache_size gauge\n",
			"# TYPE state_lifecycle_failure_active gauge\nstate_lifecycle_failure_active 1\n",
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("missing %q in %s", want, body)
			}
		}
		if i == 1 && !strings.Contains(body, "# TYPE tron:sr_set_change_total counter") {
			t.Fatal("chain metrics missing from combined response")
		}
		if got := rec.Result().ContentLength; (i == 0 || got >= 0) && got != int64(len(body)) {
			t.Fatalf("Content-Length = %d for %d bytes", got, len(body))
		}
	}
}
