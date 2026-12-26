package tronapi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/internal/ratelimit"
	"github.com/tronprotocol/go-tron/internal/rpc"
)

const (
	// DefaultMaxRequestSize bounds HTTP request bodies on TRON HTTP (:8090),
	// matching JSON-RPC's 4 MiB default and preventing unbounded io.ReadAll OOM.
	DefaultMaxRequestSize = 4 * 1024 * 1024

	defaultHTTPReadHeaderTimeout = 10 * time.Second
	defaultHTTPReadTimeout       = 30 * time.Second
	defaultHTTPWriteTimeout      = 60 * time.Second
	defaultHTTPIdleTimeout       = 120 * time.Second

	// DefaultHTTPWriteTimeout is the default write timeout for the TRON HTTP API server.
	DefaultHTTPWriteTimeout = defaultHTTPWriteTimeout
)

var log = gtronlog.NewModule("api/http")

// ServerOptions configures optional HTTP API server behavior.
type ServerOptions struct {
	Addr               string // optional bind host (empty binds all interfaces, e.g. ":8090")
	RateLimiter        *ratelimit.Manager
	MaxRequestSize     int           // <= 0 uses DefaultMaxRequestSize
	CORSAllowedOrigins []string      // empty disables CORS headers/preflight
	WriteTimeout       time.Duration // <= 0 uses DefaultHTTPWriteTimeout
}

func formatBindAddr(addr string, port int) string {
	host := strings.TrimSpace(addr)
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}
	return net.JoinHostPort(host, strconv.Itoa(port))
}

type Server struct {
	mu         sync.Mutex
	httpServer *http.Server
	api        *API
	listener   net.Listener
	started    bool
	baseCancel context.CancelFunc
	inFlightWG sync.WaitGroup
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
	// Run CORS INSIDE request-size/chunk-boundary tracking (so chunked OPTIONS
	// preflights still claim and retire their connection-level chunk tracking
	// slot on persistent keep-alive connections) and BEFORE servlet rate limiting.
	corsMatcher := rpc.NewCORSOriginMatcher(opts.CORSAllowedOrigins)
	inner = rpc.NewCORSMiddleware(opts.CORSAllowedOrigins, inner)

	// Mirror java-tron HttpService.java:113-122 + RequestSizeLimitHandler.java:29-53:
	// enforce known Content-Length > maxReqBytes OUTSIDE servlet-level rate limiting
	// (rejecting oversized fixed-length requests with Jetty's HTML 413 without consuming
	// or blocking on rate-limiter permits), and install the chunked/streaming body size
	// interceptor before dispatching through CORS and the rate limiter to the servlet.
	var handler http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength > maxReqBytes {
			corsMatcher.ApplyHeaders(w, r)
			w.Header().Set("Content-Type", "text/html;charset=iso-8859-1")
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			_, _ = io.WriteString(w, "<h1>Bad Message 413</h1><pre>reason: Payload Too Large</pre>")
			return
		}
		if r.Body != nil {
			var (
				tracker  *chunkBoundaryState
				reqState *chunkedReqState
			)
			if r.ContentLength < 0 && len(r.TransferEncoding) > 0 && strings.EqualFold(r.TransferEncoding[0], "chunked") {
				tracker, _ = r.Context().Value(chunkBoundaryCtxKey{}).(*chunkBoundaryState)
				reqState = tracker.claimNextRequest()
				if reqState != nil {
					defer tracker.retireRequest(reqState)
				}
			}
			r.Body = &requestSizeLimitReadCloser{rc: r.Body, limit: maxReqBytes, tracker: tracker, reqState: reqState}
		}
		// Handle HTTP/1.1 "OPTIONS *" inside the middleware (with DisableGeneralOptionsHandler
		// enabled on http.Server) so chunked OPTIONS * requests still claim and retire their
		// chunkBoundaryState entry instead of being intercepted by net/http's globalOptionsHandler.
		// Mirror net/http globalOptionsHandler's 4 KiB bounded body drain: small bodies are
		// drained so keep-alive connections remain reusable, while bodies > 4 KiB force close
		// rather than letting net/http silently drain up to 256 KiB.
		if r.Method == http.MethodOptions && r.RequestURI == "*" {
			rpc.DrainBoundedOptionsBody(w, r)
			w.Header().Set("Content-Length", "0")
			w.WriteHeader(http.StatusOK)
			return
		}
		inner.ServeHTTP(w, r)
	})
	handler = httpMetricsMiddleware(nil, handler)
	handler = rpc.NewTraceRejectMiddleware(handler)

	writeTimeout := opts.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = defaultHTTPWriteTimeout
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())
	srv := &Server{
		api:        api,
		baseCancel: baseCancel,
	}
	trackedHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		srv.inFlightWG.Add(1)
		defer srv.inFlightWG.Done()
		reqCtx, cancel := rpc.WithHTTPRequestDeadlineCancel(r.Context(), time.Now())
		defer cancel()
		handler.ServeHTTP(w, r.WithContext(reqCtx))
	})
	srv.httpServer = &http.Server{
		Addr:                         formatBindAddr(opts.Addr, port),
		Handler:                      trackedHandler,
		DisableGeneralOptionsHandler: true,
		ReadHeaderTimeout:            defaultHTTPReadHeaderTimeout,
		ReadTimeout:                  defaultHTTPReadTimeout,
		WriteTimeout:                 writeTimeout,
		IdleTimeout:                  defaultHTTPIdleTimeout,
		BaseContext:                  func(net.Listener) context.Context { return baseCtx },
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			if cc, ok := c.(*chunkBoundaryConn); ok {
				return context.WithValue(ctx, chunkBoundaryCtxKey{}, cc.state)
			}
			return ctx
		},
	}
	return srv
}

// Handler returns the configured HTTP handler (including middleware) for tests.
func (s *Server) Handler() http.Handler {
	return s.httpServer.Handler
}

// ListenAddr returns the actual bind address after Start. It is useful for
// tests that start the server on port 0.
func (s *Server) ListenAddr() string {
	if s == nil {
		return ""
	}
	s.mu.Lock()
	ln := s.listener
	s.mu.Unlock()
	if ln == nil {
		return ""
	}
	return ln.Addr().String()
}

func (s *Server) Start() error {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return errors.New("http server already started")
	}
	ln, err := net.Listen("tcp", s.httpServer.Addr)
	if err != nil {
		s.mu.Unlock()
		return fmt.Errorf("http listen: %w", err)
	}
	wrapped := &chunkObservingListener{Listener: ln}
	s.listener = wrapped
	s.started = true
	s.mu.Unlock()

	addr := wrapped.Addr().String()
	log.Info("HTTP API listening", "addr", addr)
	go func(l net.Listener) {
		if err := s.httpServer.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("HTTP API serve failed", "addr", addr, "err", err)
		}
	}(wrapped)
	return nil
}

func (s *Server) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := s.httpServer.Shutdown(ctx)
	if s.baseCancel != nil {
		s.baseCancel()
	}
	s.inFlightWG.Wait()
	return err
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

type chunkBoundaryCtxKey struct{}

type chunkObservingListener struct {
	net.Listener
}

func (l *chunkObservingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &chunkBoundaryConn{Conn: c, state: &chunkBoundaryState{}}, nil
}

const (
	chunkObsHeaders = iota
	chunkObsFixedBody
	chunkObsChunkSize
	chunkObsChunkData
	chunkObsChunkCRLF
	chunkObsTrailers
)

const (
	maxObservedChunksPerReq = 4096
	maxPendingChunkedReqs   = 64
)

type chunkedReqState struct {
	chunks     []int64 // wire chunk sizes observed for this request; 0 marks chunked EOF
	head       int     // read cursor into chunks
	complete   bool    // observer finished terminal 0-chunk + trailers for this request
	retired    bool    // middleware finished this request; discard remaining wire chunks for it
	overflowed bool    // unconsumed chunk queue exceeded bound; fall back for this request only
}

// chunkBoundaryState passively observes HTTP/1.1 chunk sizes on a TCP connection
// without modifying or buffering bytes, associating observations per chunked
// request so requestSizeLimitReadCloser can bound each chunked Read to exact
// wire chunk boundaries across keep-alive, pipelining, early rejection, and
// post-limit draining (matching Jetty HttpInput).
type chunkBoundaryState struct {
	mu           sync.Mutex
	phase        int
	lineBuf      []byte
	reqChunked   bool
	reqFixedCL   int64
	bodyRem      int64
	desynced     bool
	sawCR        bool
	firstHdrLine bool
	activeObs    *chunkedReqState
	pendingReqs  []*chunkedReqState
}

func (s *chunkBoundaryState) observe(p []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.desynced {
		return
	}
	const maxObsLine = 16 * 1024
	for i := 0; i < len(p); {
		switch s.phase {
		case chunkObsHeaders:
			b := p[i]
			i++
			if b == '\n' {
				line := s.lineBuf
				if len(line) > 0 && line[len(line)-1] == '\r' {
					line = line[:len(line)-1]
				}
				if len(line) == 0 {
					s.lineBuf = s.lineBuf[:0]
					if !s.firstHdrLine {
						// Ignore RFC 7230 §3.5 empty lines prior to the request-line.
						continue
					}
					if s.reqChunked {
						if len(s.pendingReqs) >= maxPendingChunkedReqs {
							s.desynced = true
							s.activeObs = nil
							s.pendingReqs = nil
							return
						}
						req := &chunkedReqState{}
						s.activeObs = req
						s.pendingReqs = append(s.pendingReqs, req)
						s.phase = chunkObsChunkSize
					} else if s.reqFixedCL > 0 {
						s.bodyRem = s.reqFixedCL
						s.phase = chunkObsFixedBody
					}
					s.reqChunked = false
					s.reqFixedCL = 0
					s.firstHdrLine = false
				} else {
					if !s.firstHdrLine {
						s.firstHdrLine = true
					} else if colon := strings.IndexByte(string(line), ':'); colon > 0 {
						name := strings.ToLower(strings.TrimSpace(string(line[:colon])))
						val := strings.TrimSpace(string(line[colon+1:]))
						switch name {
						case "transfer-encoding":
							if strings.Contains(strings.ToLower(val), "chunked") {
								s.reqChunked = true
							}
						case "content-length":
							if n, err := strconv.ParseInt(val, 10, 64); err == nil && n >= 0 {
								s.reqFixedCL = n
							}
						}
					}
					s.lineBuf = s.lineBuf[:0]
				}
			} else {
				if len(s.lineBuf) >= maxObsLine {
					s.desynced = true
					s.activeObs = nil
					s.pendingReqs = nil
					return
				}
				s.lineBuf = append(s.lineBuf, b)
			}
		case chunkObsFixedBody:
			avail := int64(len(p) - i)
			if avail < s.bodyRem {
				s.bodyRem -= avail
				return
			}
			i += int(s.bodyRem)
			s.bodyRem = 0
			s.phase = chunkObsHeaders
		case chunkObsChunkSize:
			b := p[i]
			i++
			if b == '\n' {
				line := strings.TrimSpace(string(s.lineBuf))
				s.lineBuf = s.lineBuf[:0]
				if semi := strings.IndexByte(line, ';'); semi >= 0 {
					line = strings.TrimSpace(line[:semi])
				}
				sz, err := strconv.ParseInt(line, 16, 64)
				if err != nil || sz < 0 {
					s.desynced = true
					s.activeObs = nil
					s.pendingReqs = nil
					return
				}
				if req := s.activeObs; req != nil && !req.retired && !req.overflowed {
					if len(req.chunks)-req.head >= maxObservedChunksPerReq {
						req.overflowed = true
						req.chunks = nil
						req.head = 0
					} else {
						req.chunks = append(req.chunks, sz)
					}
				}
				if sz == 0 {
					s.phase = chunkObsTrailers
				} else {
					s.bodyRem = sz
					s.phase = chunkObsChunkData
				}
			} else {
				if len(s.lineBuf) >= maxObsLine {
					s.desynced = true
					s.activeObs = nil
					s.pendingReqs = nil
					return
				}
				s.lineBuf = append(s.lineBuf, b)
			}
		case chunkObsChunkData:
			avail := int64(len(p) - i)
			if avail < s.bodyRem {
				s.bodyRem -= avail
				return
			}
			i += int(s.bodyRem)
			s.bodyRem = 0
			s.sawCR = false
			s.phase = chunkObsChunkCRLF
		case chunkObsChunkCRLF:
			b := p[i]
			i++
			if !s.sawCR {
				if b == '\r' {
					s.sawCR = true
					continue
				}
				if b == '\n' {
					s.phase = chunkObsChunkSize
					continue
				}
				s.desynced = true
				s.activeObs = nil
				s.pendingReqs = nil
				return
			}
			if b == '\n' {
				s.sawCR = false
				s.phase = chunkObsChunkSize
				continue
			}
			s.desynced = true
			s.activeObs = nil
			s.pendingReqs = nil
			return
		case chunkObsTrailers:
			b := p[i]
			i++
			if b == '\n' {
				line := s.lineBuf
				if len(line) > 0 && line[len(line)-1] == '\r' {
					line = line[:len(line)-1]
				}
				s.lineBuf = s.lineBuf[:0]
				if len(line) == 0 {
					if s.activeObs != nil {
						s.activeObs.complete = true
						s.activeObs = nil
					}
					s.phase = chunkObsHeaders
				}
			} else {
				if len(s.lineBuf) >= maxObsLine {
					s.desynced = true
					s.activeObs = nil
					s.pendingReqs = nil
					return
				}
				s.lineBuf = append(s.lineBuf, b)
			}
		}
	}
}

func (s *chunkBoundaryState) claimNextRequest() *chunkedReqState {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.desynced || len(s.pendingReqs) == 0 {
		return nil
	}
	req := s.pendingReqs[0]
	s.pendingReqs[0] = nil
	s.pendingReqs = s.pendingReqs[1:]
	if len(s.pendingReqs) == 0 {
		s.pendingReqs = nil
	}
	return req
}

func (s *chunkBoundaryState) retireRequest(req *chunkedReqState) {
	if s == nil || req == nil {
		return
	}
	s.mu.Lock()
	req.retired = true
	req.chunks = nil
	req.head = 0
	s.mu.Unlock()
}

func (s *chunkBoundaryState) popChunkSize(req *chunkedReqState) (int64, bool, bool) {
	if s == nil || req == nil {
		return 0, false, true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.desynced || req.overflowed || req.retired {
		return 0, false, true
	}
	if req.head >= len(req.chunks) {
		if req.complete {
			return 0, true, false
		}
		return 0, false, false
	}
	sz := req.chunks[req.head]
	req.head++
	if req.head >= len(req.chunks) {
		req.chunks = req.chunks[:0]
		req.head = 0
	} else if req.head >= 64 {
		n := copy(req.chunks, req.chunks[req.head:])
		req.chunks = req.chunks[:n]
		req.head = 0
	}
	return sz, true, false
}

type chunkBoundaryConn struct {
	net.Conn
	state *chunkBoundaryState
}

func (c *chunkBoundaryConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.state.observe(p[:n])
	}
	return n, err
}

type requestSizeLimitReadCloser struct {
	rc       io.ReadCloser
	limit    int64
	read     int64
	exceeded *jettyBadMessageError
	tracker  *chunkBoundaryState
	reqState *chunkedReqState
	chunkRem int64
	chunkEOF bool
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
	var (
		n   int
		err error
	)
	if r.tracker != nil && r.reqState != nil && !r.chunkEOF && len(buf) > 0 {
		if r.chunkRem == 0 {
			sz, ok, fallback := r.tracker.popChunkSize(r.reqState)
			if fallback {
				r.reqState = nil
			} else if ok {
				if sz == 0 {
					r.chunkEOF = true
				} else {
					r.chunkRem = sz
				}
			} else {
				// Chunks have not yet been read from the underlying net.Conn (e.g.
				// headers arrived in an earlier TCP packet). Read 1 byte to trigger
				// chunkedReader.beginChunk() so chunkBoundaryConn observes the wire
				// chunk size before reading the rest of the chunk.
				n1, err1 := r.rc.Read(buf[:1])
				n = n1
				err = err1
				if n1 > 0 {
					if sz2, ok2, fallback2 := r.tracker.popChunkSize(r.reqState); fallback2 {
						r.reqState = nil
					} else if ok2 {
						if sz2 == 0 {
							r.chunkEOF = true
						} else if sz2 > int64(n1) {
							r.chunkRem = sz2 - int64(n1)
						}
					}
					if err1 == nil && r.chunkRem > 0 && len(buf) > n1 {
						rest := buf[n1:]
						if int64(len(rest)) > r.chunkRem {
							rest = rest[:r.chunkRem]
						}
						n2, err2 := r.rc.Read(rest)
						n += n2
						err = err2
						if int64(n2) <= r.chunkRem {
							r.chunkRem -= int64(n2)
						} else {
							r.chunkRem = 0
						}
					}
				} else if sz2, ok2, _ := r.tracker.popChunkSize(r.reqState); ok2 && sz2 == 0 {
					r.chunkEOF = true
				}
				goto accountBytes
			}
		}
		if r.chunkRem > 0 && int64(len(buf)) > r.chunkRem {
			buf = buf[:r.chunkRem]
		}
	}
	n, err = r.rc.Read(buf)
	if n > 0 && r.chunkRem > 0 {
		if int64(n) <= r.chunkRem {
			r.chunkRem -= int64(n)
		} else {
			r.chunkRem = 0
		}
	}
accountBytes:
	if n > 0 {
		if int64(n) > r.limit-r.read {
			total := uint64(r.read) + uint64(n)
			r.read = r.limit
			r.exceeded = &jettyBadMessageError{
				code:   http.StatusRequestEntityTooLarge,
				reason: fmt.Sprintf("Request body is too large: %d>%d", total, r.limit),
				limit:  r.limit,
			}
			// Retire only this request's chunk queue; keep connection observation
			// intact so subsequent keep-alive requests after net/http drains the
			// remainder of this body continue to track exact wire chunk boundaries.
			r.tracker.retireRequest(r.reqState)
			r.reqState = nil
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
