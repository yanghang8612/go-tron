// Package metricsapi exposes the process-wide metrics registry in Prometheus
// format on a dedicated, opt-in HTTP listener.
//
// The listener intentionally does not serve pprof or any other debug route.
// This lets operators scrape metrics without making runtime profiles remotely
// reachable.
package metricsapi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
	metricsprometheus "github.com/ethereum/go-ethereum/metrics/prometheus"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/expfmt"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/internal/rpc"
)

var log = gtronlog.NewModule("api/metrics")

// Server hosts Prometheus metrics. It implements node.Lifecycle.
type Server struct {
	httpServer *http.Server
	addr       string
	mu         sync.Mutex
	started    bool
	stopped    bool
	stopOnce   sync.Once
	stopErr    error
	listener   net.Listener
	baseCancel context.CancelFunc
	inFlightWG sync.WaitGroup
}

// NewServer constructs a server backed by the process-wide metrics registry.
func NewServer(addr string) *Server {
	return newServer(addr, metrics.DefaultRegistry)
}

// NewServerWithChainMetrics adds the node's isolated TRON metric families to
// the existing geth-compatible /metrics endpoint.
func NewServerWithChainMetrics(addr string, chain *ChainMetrics) *Server {
	return newServer(addr, metrics.DefaultRegistry, chain.registry)
}

func newServer(addr string, registry metrics.Registry, chainRegistry ...*prometheus.Registry) *Server {
	mux := http.NewServeMux()
	handler := prometheusHandler(registry)
	if len(chainRegistry) != 0 {
		handler = appendChainMetrics(handler, chainRegistry[0])
	}
	mux.Handle("/metrics", handler)
	// Keep an Erigon-compatible alias for existing dashboards and scrape jobs.
	mux.Handle("/debug/metrics/prometheus", handler)

	baseCtx, baseCancel := context.WithCancel(context.Background())
	srv := &Server{addr: addr, baseCancel: baseCancel}
	tracked := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Close admission under the same lock as Stop, including requests
		// dispatched just as graceful shutdown reaches its deadline.
		srv.mu.Lock()
		if srv.stopped {
			srv.mu.Unlock()
			http.Error(w, "server shutting down", http.StatusServiceUnavailable)
			return
		}
		srv.inFlightWG.Add(1)
		srv.mu.Unlock()
		defer srv.inFlightWG.Done()
		mux.ServeHTTP(w, r)
	})
	srv.httpServer = &http.Server{
		Addr:              addr,
		Handler:           rpc.NewTraceRejectMiddleware(tracked),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       120 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
	}
	return srv
}

// geth formats counters as gauges. Record the concrete types seen by its
// collector on this scrape, without a second registry walk or snapshot.
type prometheusScrape struct {
	metrics.Registry
	http.ResponseWriter
	counters map[string]struct{}
}

func prometheusHandler(registry metrics.Registry) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scrape := &prometheusScrape{Registry: registry, ResponseWriter: w, counters: make(map[string]struct{})}
		metricsprometheus.Handler(scrape).ServeHTTP(scrape, r)
	})
}

func (s *prometheusScrape) Get(name string) any {
	metric := s.Registry.Get(name)
	switch metric.(type) {
	case *metrics.Counter, *metrics.CounterFloat64:
		s.counters[strings.ReplaceAll(name, "/", "_")] = struct{}{}
	}
	return metric
}

// geth writes its entire exposition in one buffer. Change only TYPE lines,
// preserving the sample text, ordering and summary families.
func (s *prometheusScrape) Write(data []byte) (int, error) {
	if len(s.counters) == 0 {
		return s.ResponseWriter.Write(data)
	}
	var out bytes.Buffer
	out.Grow(len(data) + 2*len(s.counters))
	for line := range bytes.Lines(data) {
		if rest, ok := bytes.CutPrefix(line, []byte("# TYPE ")); ok {
			if name, ok := bytes.CutSuffix(rest, []byte(" gauge\n")); ok {
				if _, counter := s.counters[string(name)]; counter {
					out.WriteString("# TYPE ")
					out.Write(name)
					out.WriteString(" counter\n")
					continue
				}
			}
		}
		out.Write(line)
	}
	s.Header().Set("Content-Length", strconv.Itoa(out.Len()))
	_, err := s.ResponseWriter.Write(out.Bytes())
	if err != nil {
		return 0, err
	}
	return len(data), nil
}

type combinedMetricsWriter struct {
	http.ResponseWriter
}

func (w combinedMetricsWriter) Write(data []byte) (int, error) {
	// The geth handler's length describes only its own contribution.
	w.Header().Del("Content-Length")
	return w.ResponseWriter.Write(data)
}

func appendChainMetrics(base http.Handler, registry *prometheus.Registry) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		families, err := registry.Gather()
		if err != nil {
			http.Error(w, "collect TRON metrics", http.StatusInternalServerError)
			return
		}
		var chain bytes.Buffer
		for _, family := range families {
			if _, err := expfmt.MetricFamilyToText(&chain, family); err != nil {
				http.Error(w, "encode TRON metrics", http.StatusInternalServerError)
				return
			}
		}
		base.ServeHTTP(combinedMetricsWriter{w}, r)
		_, _ = w.Write(chain.Bytes())
	})
}

// ListenAddr returns the actual bound address after Start.
func (s *Server) ListenAddr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// Start begins listening.
func (s *Server) Start() error {
	return s.start(net.Listen)
}

func (s *Server) start(listen func(string, string) (net.Listener, error)) error {
	s.mu.Lock()
	if s.started || s.stopped {
		s.mu.Unlock()
		return errors.New("metrics server already started or stopped")
	}
	ln, err := listen("tcp", s.addr)
	if err != nil {
		s.mu.Unlock()
		return fmt.Errorf("metrics listen: %w", err)
	}
	s.listener = ln
	s.started = true
	// Also wait for Serve if Stop races with the initial listener handoff.
	s.inFlightWG.Add(1)
	s.mu.Unlock()
	log.Info("Prometheus metrics listening", "addr", ln.Addr().String())
	go func() {
		defer s.inFlightWG.Done()
		if err := s.httpServer.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("Prometheus metrics server stopped", "err", err)
		}
	}()
	return nil
}

// Stop closes admission and drains all active handlers before returning.
// A stopped http.Server cannot be reused, even if it never started serving.
func (s *Server) Stop() error {
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.stopped = true
		s.started = false
		s.listener = nil
		s.mu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		s.stopErr = s.httpServer.Shutdown(ctx)
		s.baseCancel()
		s.inFlightWG.Wait()
	})
	return s.stopErr
}
