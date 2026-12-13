package tronapi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"time"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/internal/ratelimit"
)

const (
	// DefaultMaxRequestSize bounds HTTP request bodies on TRON HTTP (:8090),
	// matching JSON-RPC's 4 MiB default and preventing unbounded io.ReadAll OOM.
	DefaultMaxRequestSize = 4 * 1024 * 1024

	defaultHTTPReadHeaderTimeout = 10 * time.Second
	defaultHTTPReadTimeout       = 30 * time.Second
	defaultHTTPWriteTimeout      = 60 * time.Second
	defaultHTTPIdleTimeout       = 120 * time.Second
)

var log = gtronlog.NewModule("api/http")

// ServerOptions configures optional HTTP API server behavior.
type ServerOptions struct {
	RateLimiter    *ratelimit.Manager
	MaxRequestSize int // <= 0 uses DefaultMaxRequestSize
}

type Server struct {
	httpServer *http.Server
	api        *API
	listener   net.Listener
}

func NewServer(backend Backend, port int) *Server {
	return NewServerWithOptions(backend, port, ServerOptions{})
}

func NewServerWithOptions(backend Backend, port int, opts ServerOptions) *Server {
	api := NewAPI(backend)
	mux := http.NewServeMux()
	api.RegisterRoutes(mux)

	maxReqBytes := int64(opts.MaxRequestSize)
	if maxReqBytes <= 0 {
		maxReqBytes = DefaultMaxRequestSize
	}
	api.SetMaxRequestSize(int(maxReqBytes))

	var inner http.Handler = mux
	if opts.RateLimiter.Enabled() {
		inner = opts.RateLimiter.HTTPMiddleware(inner)
	}
	// Mirror java-tron HttpService.java:113-122 + RequestSizeLimitHandler.java:29-53:
	// enforce known Content-Length > maxReqBytes OUTSIDE servlet-level rate limiting
	// (rejecting oversized fixed-length requests with Jetty's HTML 413 without consuming
	// or blocking on rate-limiter permits), and install the chunked/streaming body size
	// interceptor before dispatching through the rate limiter to the servlet.
	var handler http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength > maxReqBytes {
			w.Header().Set("Content-Type", "text/html;charset=iso-8859-1")
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			_, _ = io.WriteString(w, "<h1>Bad Message 413</h1><pre>reason: Payload Too Large</pre>")
			return
		}
		if r.Body != nil {
			r.Body = &requestSizeLimitReadCloser{rc: r.Body, limit: maxReqBytes}
		}
		inner.ServeHTTP(w, r)
	})

	return &Server{
		httpServer: &http.Server{
			Addr:              fmt.Sprintf(":%d", port),
			Handler:           handler,
			ReadHeaderTimeout: defaultHTTPReadHeaderTimeout,
			ReadTimeout:       defaultHTTPReadTimeout,
			WriteTimeout:      defaultHTTPWriteTimeout,
			IdleTimeout:       defaultHTTPIdleTimeout,
		},
		api: api,
	}
}

// Handler returns the configured HTTP handler (including middleware) for tests.
func (s *Server) Handler() http.Handler {
	return s.httpServer.Handler
}

// ListenAddr returns the actual bind address after Start. It is useful for
// tests that start the server on port 0.
func (s *Server) ListenAddr() string {
	if s == nil || s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.httpServer.Addr)
	if err != nil {
		return fmt.Errorf("http listen: %w", err)
	}
	s.listener = ln
	addr := ln.Addr().String()
	log.Info("HTTP API listening", "addr", addr)
	go func() {
		if err := s.httpServer.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("HTTP API serve failed", "addr", addr, "err", err)
		}
	}()
	return nil
}

func (s *Server) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.httpServer.Shutdown(ctx)
}

// jettyBadMessageError mirrors org.eclipse.jetty.http.BadMessageException raised
// by RequestSizeLimitHandler when a chunked / unknown-length HTTP body exceeds
// the configured transport limit during servlet reading.
type jettyBadMessageError struct {
	code   int
	reason string
	limit  int64
}

func (e *jettyBadMessageError) Error() string {
	return fmt.Sprintf("%d: %s", e.code, e.reason)
}

type requestSizeLimitReadCloser struct {
	rc       io.ReadCloser
	limit    int64
	read     int64
	exceeded *jettyBadMessageError
}

func (r *requestSizeLimitReadCloser) Read(p []byte) (int, error) {
	if r.exceeded != nil {
		return 0, r.exceeded
	}
	buf := p
	const maxOverreadWindow int64 = 64 * 1024
	if remaining := r.limit - r.read; remaining >= 0 {
		if remaining <= math.MaxInt64-maxOverreadWindow {
			capLen := remaining + maxOverreadWindow
			if int64(len(buf)) > capLen {
				buf = buf[:capLen]
			}
		}
	} else if len(buf) > int(maxOverreadWindow) {
		buf = buf[:maxOverreadWindow]
	}
	n, err := r.rc.Read(buf)
	if n > 0 {
		if int64(n) > r.limit-r.read {
			total := uint64(r.read) + uint64(n)
			r.read = r.limit
			r.exceeded = &jettyBadMessageError{
				code:   http.StatusRequestEntityTooLarge,
				reason: fmt.Sprintf("Request body is too large: %d>%d", total, r.limit),
				limit:  r.limit,
			}
			return 0, r.exceeded
		}
		r.read += int64(n)
	}
	return n, err
}

func (r *requestSizeLimitReadCloser) Close() error {
	return r.rc.Close()
}

// readServletRequestBody reads r.Body using a 32 KiB initial buffer (rather than
// io.ReadAll's 512 B buffer) so contiguous chunked payloads (e.g. a 600-byte chunk)
// are counted in a single read matching Jetty HttpInput.getContentReceived().
func readServletRequestBody(r *http.Request) ([]byte, error) {
	if r == nil || r.Body == nil || r.Body == http.NoBody {
		return nil, nil
	}
	const initBufSize = 32 * 1024
	buf := make([]byte, 0, initBufSize)
	for {
		if len(buf) == cap(buf) {
			buf = append(buf, 0)[:len(buf)]
		}
		n, err := r.Body.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if err != nil {
			if errors.Is(err, io.EOF) {
				return buf, nil
			}
			return nil, err
		}
	}
}
