// Package debugapi serves runtime profiling endpoints for live diagnosis of a
// running gtron process — CPU profiles, heap snapshots, goroutine dumps,
// block/mutex profiles, and the standard /debug/pprof/ index.
//
// Mirrors the layering of internal/tronapi: a thin Server type that owns an
// *http.Server, started/stopped as a node.Lifecycle. Routes are mounted on a
// dedicated mux so they never leak into the public HTTP API surface (port
// 8090).
//
// The server is opt-in: gtron registers it only when --pprof.port > 0. The
// default bind address is 127.0.0.1 so an operator must explicitly opt in to
// remote profiling — pprof exposes runtime internals and is not authenticated.
//
// Why not reuse the tronapi mux? Two reasons. (1) Security: pprof endpoints
// can be used to denial-of-service the process via repeated CPU profiles or
// to leak heap contents; keeping them on a separate, default-localhost port
// makes the exposure footprint a deliberate operator choice. (2) Future
// surface: /debug/metrics exposes the go-ethereum-style Timer/Meter dump here
// too; bundling them keeps the diagnostic surface in one place.
package debugapi

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"runtime"
	runtimepprof "runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/internal/rpc"
)

const maxStateHotspotsTop = 10000

var log = gtronlog.NewModule("api/debug")

// processStartUnixNano is a stable identity for one gtron process. Exposing it
// with the diagnostic metrics lets interval samplers discard every
// process-scoped delta across a restart, including counters which happened to
// catch up past their previous value before the next sample.
var processStartUnixNano = time.Now().UnixNano()

// Server hosts the pprof endpoints. Implements node.Lifecycle.
type Server struct {
	httpServer *http.Server
	addr       string
	mu         sync.Mutex
	started    bool
	stopped    bool
	stopOnce   sync.Once
	stopErr    error
	listener   net.Listener // populated after Start; exposes the bound port when addr used :0
	baseCancel context.CancelFunc
	inFlightWG sync.WaitGroup
}

// ListenAddr returns the actual bind address after Start. Returns the empty
// string if Start has not been called yet. Useful for tests that bind to :0.
func (s *Server) ListenAddr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// NewServer constructs the server bound to addr (e.g. "127.0.0.1:6060").
// The caller is expected to gate construction on a non-zero port.
func NewServer(addr string) *Server {
	metrics.GetOrRegisterGauge("process/start/unix_nano", nil).Update(processStartUnixNano)
	mux := http.NewServeMux()

	// Standard pprof index + per-profile handlers. Mounting these explicitly
	// (rather than via DefaultServeMux side-effects on net/http/pprof import)
	// keeps the mux isolated from anything else that might want pprof on the
	// default mux in a test binary.
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	// Toggle block + mutex profilers via loopback POST (with X-Gtron-Debug or
	// Content-Type: application/json): ?rate=N for block (nanoseconds between
	// samples, 0 disables), ?fraction=N for mutex (1/N events sampled, 0
	// disables). Both default to off on a Go process; enabling them adds
	// per-event overhead so we expose the toggle here rather than turning them
	// on unconditionally at startup.
	mux.HandleFunc("/debug/block", func(w http.ResponseWriter, r *http.Request) {
		if !validateDebugMutationRequest(w, r, "/debug/block") {
			return
		}
		rate, err := parseOptionalNonNegativeInt(r.URL.Query().Get("rate"), 0)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": fmt.Sprintf("invalid rate: %v", err),
			})
			return
		}
		runtime.SetBlockProfileRate(rate)
		fmt.Fprintf(w, "block profile rate set to %d ns\n", rate)
	})
	mux.HandleFunc("/debug/mutex", func(w http.ResponseWriter, r *http.Request) {
		if !validateDebugMutationRequest(w, r, "/debug/mutex") {
			return
		}
		frac, err := parseOptionalNonNegativeInt(r.URL.Query().Get("fraction"), 0)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": fmt.Sprintf("invalid fraction: %v", err),
			})
			return
		}
		runtime.SetMutexProfileFraction(frac)
		fmt.Fprintf(w, "mutex profile fraction set to %d\n", frac)
	})

	// Plain text dumps for ad-hoc inspection without a pprof toolchain.
	mux.HandleFunc("/debug/goroutines", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		runtimepprof.Lookup("goroutine").WriteTo(w, 2)
	})
	mux.HandleFunc("/debug/metrics", metricsHandler)
	// Keep metrics under the protected pprof gateway prefix as well. The
	// deployment's Nginx configuration exposes /debug/pprof/ but not the
	// standalone /debug/metrics path.
	mux.HandleFunc("/debug/pprof/metrics", metricsHandler)

	// /debug/state-hotspots: per-(domain,key) write activity since process
	// start. Supports query params:
	//   ?top=N            limit results (default 100, 0 or larger than 10000 returns up to 10000)
	//   ?sort=activity|puts|deletes|bytes  (default activity)
	//   ?domain=Name      filter to a single KVDomain (e.g. SystemDynamicProperty)
	//   ?enabled=true|false  toggle tracker recording (requires loopback POST + CSRF header)
	//   ?reset=true       clear all tracked entries (requires loopback POST + CSRF header)
	// Returns JSON: { enabled: bool, count: int, top: [ { domain, keyHex,
	// puts, deletes, putBytes } ] }
	mux.HandleFunc("/debug/state-hotspots", stateHotspotsHandler)
	mux.HandleFunc("/debug/log", logConfigHandler)

	baseCtx, baseCancel := context.WithCancel(context.Background())
	srv := &Server{
		addr:       addr,
		baseCancel: baseCancel,
	}
	tracked := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
	}
	return srv
}

// Start begins listening. Implements node.Lifecycle.
func (s *Server) Start() error {
	return s.start(net.Listen)
}

func (s *Server) start(listen func(string, string) (net.Listener, error)) error {
	s.mu.Lock()
	if s.started || s.stopped {
		s.mu.Unlock()
		return errors.New("debug server already started or stopped")
	}
	ln, err := listen("tcp", s.addr)
	if err != nil {
		s.mu.Unlock()
		return fmt.Errorf("debug listen: %w", err)
	}
	s.listener = ln
	s.started = true
	// Also wait for Serve if Stop races with the initial listener handoff.
	s.inFlightWG.Add(1)
	s.mu.Unlock()
	addr := ln.Addr().String()
	log.Info("Debug API listening", "addr", addr)
	go func() {
		defer s.inFlightWG.Done()
		if err := s.httpServer.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("Debug API serve failed", "addr", addr, "err", err)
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

func parseOptionalNonNegativeInt(s string, def int) (int, error) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return def, nil
	}
	n, err := strconv.Atoi(trimmed)
	if err != nil {
		return 0, fmt.Errorf("expected integer, got %q", s)
	}
	if n < 0 {
		return 0, fmt.Errorf("must be non-negative, got %d", n)
	}
	return n, nil
}

// metricsHandler serves /debug/metrics as an operator-facing JSON snapshot of
// the process-wide go-ethereum metrics registry. Repeat ?prefix= to select
// multiple families from one registry snapshot without returning unrelated
// metrics or taking temporally skewed snapshots.
func metricsHandler(w http.ResponseWriter, r *http.Request) {
	// The periodic collector may be disabled on a debug-only node.
	rawdbfreezer.RefreshV2WorkMetrics()
	requested := r.URL.Query()["prefix"]
	prefixes := requested[:0]
	for _, prefix := range requested {
		if prefix != "" {
			prefixes = append(prefixes, prefix)
		}
	}
	all := metrics.DefaultRegistry.GetAll()
	selected := make(map[string]map[string]interface{}, len(all))
	for name, values := range all {
		matched := len(prefixes) == 0
		for _, prefix := range prefixes {
			if strings.HasPrefix(name, prefix) {
				matched = true
				break
			}
		}
		if matched {
			selected[name] = values
		}
	}
	out := struct {
		Prefix   string                            `json:"prefix,omitempty"`
		Prefixes []string                          `json:"prefixes,omitempty"`
		Count    int                               `json:"count"`
		Metrics  map[string]map[string]interface{} `json:"metrics"`
	}{
		Prefixes: prefixes,
		Count:    len(selected),
		Metrics:  selected,
	}
	if len(prefixes) == 1 {
		out.Prefix = prefixes[0]
	}

	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(out)
}

// stateHotspotsHandler serves /debug/state-hotspots. Uses the process
// singleton state.DefaultKVHotspotTracker. Read-only GET/HEAD queries return a
// snapshot; mutating ?enabled= or ?reset= queries require a loopback POST with
// CSRF header (matching /debug/log).
func stateHotspotsHandler(w http.ResponseWriter, r *http.Request) {
	tracker := state.DefaultKVHotspotTracker()
	q := r.URL.Query()
	top, err := parseOptionalNonNegativeInt(q.Get("top"), 100)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("invalid top: %v", err)})
		return
	}
	// The tracker treats zero as unlimited. Always pass it a positive bound.
	if top == 0 || top > maxStateHotspotsTop {
		top = maxStateHotspotsTop
	}
	wantsMutation := q.Has("enabled") || q.Has("reset")

	switch r.Method {
	case http.MethodGet, http.MethodHead, "":
		if wantsMutation {
			w.Header().Set("Allow", "POST")
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{
				"error": "mutating /debug/state-hotspots (enabled/reset) requires POST",
			})
			return
		}
	case http.MethodPost:
		if !validateDebugMutationRequest(w, r, "/debug/state-hotspots") {
			return
		}
		var setEnabled *bool
		var doReset bool
		if q.Has("enabled") {
			b, err := strconv.ParseBool(q.Get("enabled"))
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{
					"error": fmt.Sprintf("invalid enabled %q", q.Get("enabled")),
				})
				return
			}
			setEnabled = &b
		}
		if q.Has("reset") {
			b, err := strconv.ParseBool(q.Get("reset"))
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{
					"error": fmt.Sprintf("invalid reset %q", q.Get("reset")),
				})
				return
			}
			doReset = b
		}
		if setEnabled != nil {
			tracker.SetEnabled(*setEnabled)
		}
		if doReset {
			tracker.Reset()
		}
	default:
		w.Header().Set("Allow", "GET, HEAD, POST")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}

	sortKey := state.HotspotSortByActivity
	switch q.Get("sort") {
	case "puts":
		sortKey = state.HotspotSortByPuts
	case "deletes":
		sortKey = state.HotspotSortByDeletes
	case "bytes":
		sortKey = state.HotspotSortByBytes
	}
	domainFilter := q.Get("domain")

	entries := tracker.Top(top, sortKey, domainFilter)

	type row struct {
		Domain   string `json:"domain"`
		KeyHex   string `json:"keyHex"`
		Puts     uint64 `json:"puts"`
		Deletes  uint64 `json:"deletes"`
		PutBytes uint64 `json:"putBytes"`
	}
	out := struct {
		Enabled bool  `json:"enabled"`
		Count   int   `json:"count"`
		Top     []row `json:"top"`
	}{
		Enabled: tracker.Enabled(),
		Count:   len(entries),
		Top:     make([]row, 0, len(entries)),
	}
	for _, e := range entries {
		out.Top = append(out.Top, row{
			Domain:   kvdomains.Name(e.Domain),
			KeyHex:   hex.EncodeToString(e.Key),
			Puts:     e.Puts,
			Deletes:  e.Deletes,
			PutBytes: e.PutBytes,
		})
	}

	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(out)
}
