package jsonrpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/internal/ratelimit"
	"github.com/tronprotocol/go-tron/internal/rpc"
)

const (
	// Default JSON-RPC DoS limits matching java-tron reference.conf (node.jsonrpc.*).
	DefaultMaxBatchSize    = 100
	DefaultMaxResponseSize = 25 * 1024 * 1024 // 26214400 bytes
	DefaultMaxRequestSize  = 4 * 1024 * 1024  // 4194304 bytes

	defaultHTTPReadHeaderTimeout = 10 * time.Second
	defaultHTTPReadTimeout       = 30 * time.Second
	defaultHTTPWriteTimeout      = 60 * time.Second
	defaultHTTPIdleTimeout       = 120 * time.Second

	// DefaultHTTPWriteTimeout is the default write/request timeout for JSON-RPC HTTP.
	DefaultHTTPWriteTimeout = defaultHTTPWriteTimeout

	defaultBatchConcurrency = 8

	codeRateLimited = -32005
)

// isParallelSafeJSONRPCMethod reports whether a JSON-RPC method is strictly
// read-only and safe to execute concurrently with other read-only items in the
// same JSON-RPC batch request.
func isParallelSafeJSONRPCMethod(method string) bool {
	switch method {
	case "eth_call",
		"eth_estimateGas",
		"eth_getBalance",
		"eth_getCode",
		"eth_getStorageAt",
		"eth_getLogs",
		"eth_getTransactionCount",
		"eth_getBlockByNumber",
		"eth_getBlockByHash",
		"eth_getBlockTransactionCountByNumber",
		"eth_getBlockTransactionCountByHash",
		"eth_getUncleCountByBlockNumber",
		"eth_getUncleCountByBlockHash",
		"eth_getUncleByBlockNumberAndIndex",
		"eth_getUncleByBlockHashAndIndex",
		"eth_getTransactionByHash",
		"eth_getTransactionByBlockNumberAndIndex",
		"eth_getTransactionByBlockHashAndIndex",
		"eth_getTransactionReceipt",
		"eth_getBlockReceipts",
		"eth_blockNumber",
		"eth_chainId",
		"eth_gasPrice",
		"eth_maxPriorityFeePerGas",
		"eth_feeHistory",
		"eth_syncing",
		"eth_mining",
		"eth_coinbase",
		"eth_hashrate",
		"eth_accounts",
		"eth_protocolVersion",
		"ots_getApiLevel",
		"ots_hasCode",
		"ots_getTransactionError",
		"ots_searchTransactionsBefore",
		"ots_searchTransactionsAfter",
		"ots_getBlockDetails",
		"ots_getBlockDetailsByHash",
		"ots_getBlockTransactions",
		"ots_getTransactionBySenderAndNonce",
		"web3_clientVersion",
		"web3_sha3",
		"net_version",
		"net_peerCount",
		"net_listening",
		"gtron_freezerStatus":
		return true
	default:
		return false
	}
}

type jsonrpcClientIPKey struct{}

type rateLimitRPCError struct{}

func (*rateLimitRPCError) Error() string  { return ratelimit.RateLimitErrorMessage }
func (*rateLimitRPCError) ErrorCode() int { return codeRateLimited }

var log = gtronlog.NewModule("api/jsonrpc")

// Server runs the Ethereum-compatible JSON-RPC server. HTTP JSON-RPC requests
// are dispatched by the reflection-based internal/rpc framework over the
// Web3API/NetAPI/EthAPI services; WebSocket upgrades are handed to the TRON
// subscription manager (newHeads/logs), which the framework does not own.
type Server struct {
	httpServer       *http.Server
	filters          *FilterManager
	subMgr           *SubscriptionManager
	mu               sync.Mutex // serializes lifecycle and handler admission
	started, stopped bool
	listener         net.Listener
	baseCancel       context.CancelFunc
	inFlightWG       sync.WaitGroup
	stopOnce         sync.Once
	stopErr          error
}

// ServerOptions configures optional JSON-RPC server behavior.
type ServerOptions struct {
	Addr               string // optional bind host (empty binds all interfaces, e.g. ":8545")
	LogQueryLimits     LogQueryLimits
	MaxBatchSize       int // <= 0 means unlimited
	MaxResponseSize    int // <= 0 means unlimited
	MaxRequestSize     int // <= 0 uses DefaultMaxRequestSize
	MaxFilters         int // <= 0 uses DefaultMaxFilters (1000)
	MaxFilterItems     int // <= 0 uses DefaultMaxFilterItems (10000)
	RateLimiter        *ratelimit.Manager
	CORSAllowedOrigins []string      // empty disables CORS headers/preflight
	WriteTimeout       time.Duration // <= 0 uses DefaultHTTPWriteTimeout (60s)
	WSMaxConns         int           // <= 0 uses DefaultMaxWSConnections (1024)
	WSMaxSubsPerConn   int           // <= 0 uses DefaultMaxWSSubsPerConn (128)
	WSPingInterval     time.Duration // <= 0 uses DefaultWSPingInterval (30s)
	WSPongWait         time.Duration // <= 0 uses defaultWSPongWait (75s)
}

func formatBindAddr(addr string, port int) string {
	host := strings.TrimSpace(addr)
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}
	return net.JoinHostPort(host, strconv.Itoa(port))
}

// NewServer creates a JSON-RPC server on the given port with default options.
func NewServer(backend Backend, port int) *Server {
	return NewServerWithOptions(backend, port, ServerOptions{MaxResponseSize: DefaultMaxResponseSize})
}

// NewServerWithOptions creates a JSON-RPC server on the given port with
// operator-configured options such as log query limits, batch/size caps, and
// shared API rate limiting.
func NewServerWithOptions(backend Backend, port int, opts ServerOptions) *Server {
	limits := opts.LogQueryLimits.normalized()
	if opts.MaxRequestSize <= 0 {
		opts.MaxRequestSize = DefaultMaxRequestSize
	}
	maxReqBytes := int64(opts.MaxRequestSize)
	sm := newSubscriptionManagerWithConfig(subscriptionManagerOptions{
		LogLimits:          limits,
		RateLimiter:        opts.RateLimiter,
		CORSAllowedOrigins: opts.CORSAllowedOrigins,
		MaxReadBytes:       maxReqBytes,
		MaxConns:           opts.WSMaxConns,
		MaxSubsPerConn:     opts.WSMaxSubsPerConn,
		PingInterval:       opts.WSPingInterval,
		PongWait:           opts.WSPongWait,
	})
	fm := NewFilterManagerWithLimits(backend, limits)
	if opts.MaxFilters > 0 || opts.MaxFilterItems > 0 {
		fm.SetLimits(opts.MaxFilters, opts.MaxFilterItems)
	}
	fm.subMgr = sm
	sm.filterMgr.Store(fm)
	fm.Start()

	rpcSrv := rpc.NewServer()
	batchItems := opts.MaxBatchSize
	if batchItems < 0 {
		batchItems = 0
	}
	batchResp := opts.MaxResponseSize
	if batchResp < 0 {
		batchResp = 0
	}
	if batchItems > 0 || batchResp > 0 {
		rpcSrv.SetBatchLimits(batchItems, batchResp)
	}
	rpcSrv.SetBatchConcurrency(defaultBatchConcurrency, isParallelSafeJSONRPCMethod)
	if bcb, ok := backend.(BatchContextBackend); ok {
		rpcSrv.SetBatchContextWrapper(bcb.BeginBatchContext)
	}
	rpcSrv.SetHTTPBodyLimit(opts.MaxRequestSize)
	if opts.RateLimiter.Enabled() {
		rl := opts.RateLimiter
		rpcSrv.SetBatchItemRateLimiter(func(ctx context.Context) error {
			ip, _ := ctx.Value(jsonrpcClientIPKey{}).(string)
			if _, ok := rl.AcquireJSONRPCBatchItem(ctx, ip); !ok {
				return &rateLimitRPCError{}
			}
			return nil
		})
	}
	for _, reg := range []struct {
		name string
		svc  interface{}
	}{
		{"web3", new(Web3API)},
		{"net", NewNetAPI(backend)},
		{"eth", NewEthAPIWithOptions(backend, fm, limits, batchResp)},
		{"debug", NewDebugAPI(backend)},
		{"trace", NewTraceAPI(backend)},
		{"ots", NewOtsAPI(backend)},
		{"gtron", NewGtronAPI(backend)},
	} {
		// RegisterName only fails if a service exposes no eligible methods,
		// which is a static programming error for these fixed structs.
		if err := rpcSrv.RegisterName(reg.name, reg.svc); err != nil {
			panic(fmt.Sprintf("jsonrpc: register %q service: %v", reg.name, err))
		}
	}
	if err := rpcSrv.RegisterTopLevel(NewTronTopLevelAPI(backend)); err != nil {
		panic(fmt.Sprintf("jsonrpc: register top-level TRON service: %v", err))
	}

	var httpHandler http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if opts.RateLimiter.Enabled() {
			r = r.WithContext(context.WithValue(r.Context(), jsonrpcClientIPKey{}, opts.RateLimiter.ClientIP(r)))
		}
		rpcSrv.ServeHTTP(w, r)
	})
	httpHandler = gzipHTTPMiddleware(httpHandler)
	if opts.RateLimiter.Enabled() {
		httpHandler = opts.RateLimiter.JSONRPCMiddleware(httpHandler)
	}
	httpHandler = rpc.NewCORSMiddleware(opts.CORSAllowedOrigins, httpHandler)

	corsMatcher := rpc.NewCORSOriginMatcher(opts.CORSAllowedOrigins)
	baseCtx, baseCancel := context.WithCancel(context.Background())
	srv := &Server{
		filters:    fm,
		subMgr:     sm,
		baseCancel: baseCancel,
	}

	// Handle WebSocket upgrades outside JSONRPCMiddleware so long-lived idle
	// WebSocket connections never hold GlobalPreemptibleAdapter concurrency
	// permits across their entire lifetime; ServeWS enforces handshake + per-message
	// rate limits, read-size caps, and subscription bounds directly.
	var handler http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Stop closes admission under the same lock before waiting on the group.
		srv.mu.Lock()
		if srv.stopped {
			srv.mu.Unlock()
			http.Error(w, "server shutting down", http.StatusServiceUnavailable)
			return
		}
		srv.inFlightWG.Add(1)
		srv.mu.Unlock()
		defer srv.inFlightWG.Done()
		if websocket.IsWebSocketUpgrade(r) {
			sm.ServeWS(w, r)
			return
		}
		if maxReqBytes > 0 && r.ContentLength > maxReqBytes {
			w.Header().Set("Connection", "close")
			corsMatcher.ApplyHeaders(w, r)
			http.Error(w, "request entity too large", http.StatusRequestEntityTooLarge)
			return
		}
		// Handler can also be mounted on another HTTP server, whose request
		// contexts do not inherit our BaseContext.
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		defer context.AfterFunc(baseCtx, cancel)()
		reqCtx, stopDeadline := rpc.WithHTTPRequestDeadlineCancel(ctx, time.Now())
		defer stopDeadline()
		r = r.WithContext(reqCtx)
		httpHandler.ServeHTTP(w, r)
	})
	handler = rpc.NewTraceRejectMiddleware(handler)

	writeTimeout := opts.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = defaultHTTPWriteTimeout
	}

	srv.httpServer = &http.Server{
		Addr:              formatBindAddr(opts.Addr, port),
		Handler:           handler,
		ReadHeaderTimeout: defaultHTTPReadHeaderTimeout,
		ReadTimeout:       defaultHTTPReadTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       defaultHTTPIdleTimeout,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
	}
	return srv
}

// Handler returns the HTTP handler for use in tests.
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
	defer s.mu.Unlock()
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

func (s *Server) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return errors.New("jsonrpc server stopped")
	}
	if s.started {
		return errors.New("jsonrpc server already started")
	}
	ln, err := net.Listen("tcp", s.httpServer.Addr)
	if err != nil {
		return fmt.Errorf("jsonrpc listen: %w", err)
	}
	s.listener = ln
	s.started = true
	s.inFlightWG.Add(1)
	addr := ln.Addr().String()
	log.Info("JSON-RPC listening", "addr", addr)
	go func() {
		defer s.inFlightWG.Done()
		if err := s.httpServer.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("JSON-RPC serve failed", "addr", addr, "err", err)
		}
	}()
	return nil
}

func (s *Server) Stop() error {
	if s == nil {
		return nil
	}
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.stopped = true
		s.mu.Unlock()
		if s.subMgr != nil {
			s.subMgr.beginClose()
		}
		var httpErr error
		if s.httpServer != nil {
			httpCtx, httpCancel := context.WithTimeout(context.Background(), 5*time.Second)
			httpErr = s.httpServer.Shutdown(httpCtx)
			httpCancel()
		}
		if s.baseCancel != nil {
			s.baseCancel()
		}
		if httpErr != nil {
			_ = s.httpServer.Close()
		}
		if s.filters != nil {
			s.filters.Stop()
		}
		s.inFlightWG.Wait()
		if s.subMgr != nil {
			s.subMgr.connWG.Wait()
		}
		s.stopErr = httpErr
	})
	return s.stopErr
}
