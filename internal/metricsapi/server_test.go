package metricsapi

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/metrics"
)

func TestServerExportsMetricsWithoutDebugRoutes(t *testing.T) {
	registry := metrics.NewRegistry()
	gauge := metrics.NewRegisteredGauge("gtron/test/value", registry)
	gauge.Update(42)

	server := newServer("127.0.0.1:0", registry)
	if err := server.Start(); err != nil {
		t.Fatalf("start metrics server: %v", err)
	}
	t.Cleanup(func() {
		if err := server.Stop(); err != nil {
			t.Errorf("stop metrics server: %v", err)
		}
	})

	baseURL := "http://" + server.ListenAddr()
	for _, path := range []string{"/metrics", "/debug/metrics/prometheus"} {
		resp, err := http.Get(baseURL + path)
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

	resp, err := http.Get(baseURL + "/debug/pprof/")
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
	if err := server.Start(); err != nil {
		t.Fatalf("start metrics server: %v", err)
	}
	t.Cleanup(func() { _ = server.Stop() })

	// C-05 regression: scrape /metrics TWICE consecutively with zero traffic
	// between scrapes and verify duration _count counters never reset to 0.
	for scrape := 1; scrape <= 2; scrape++ {
		resp, err := http.Get("http://" + server.ListenAddr() + "/metrics")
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
