package ratelimit

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// RejectTier identifies which tier rejected an API request.
type RejectTier string

const (
	RejectNone     RejectTier = ""
	RejectEndpoint RejectTier = "endpoint"
	RejectGlobalIP RejectTier = "global_ip"
	RejectGlobal   RejectTier = "global"
)

// Stats holds cumulative rate-limiter admission and rejection counts.
type Stats struct {
	AllowedTotal          uint64
	RejectedEndpointTotal uint64
	RejectedGlobalIPTotal uint64
	RejectedGlobalTotal   uint64
	HTTPAllowed           uint64
	HTTPRejected          uint64
	JSONRPCAllowed        uint64
	JSONRPCRejected       uint64
	GRPCAllowed           uint64
	GRPCRejected          uint64
}

// Manager enforces java-tron's shared 3-tier API rate limiting across HTTP,
// JSON-RPC, and gRPC servers:
//  1. Per-endpoint limiter (default QpsRateLimiterAdapter at global.api.qps, or
//     explicit per-component rule: QpsRateLimiterAdapter, IPQPSRateLimiterAdapter,
//     GlobalPreemptibleAdapter, DefaultBaseQqsAdapter).
//  2. Global per-source-IP QPS limiter (global.ip.qps, max 10,000 IPs, 1h TTL).
//  3. Global node-wide QPS limiter (global.qps).
//
// Matching java-tron RateLimiterServlet and RateLimiterInterceptor, per-endpoint
// is always checked BEFORE global IP/QPS so rejected endpoint calls do not burn
// global quota; if global rejects after a preemptible endpoint permit was
// acquired, the endpoint permit is immediately released to prevent leaks.
type Manager struct {
	cfg Config

	globalLimiter *smoothRateLimiter
	globalIPCache *ipLimiterCache

	httpMu       sync.RWMutex
	httpLimiters map[string]Limiter

	rpcMu       sync.RWMutex
	rpcLimiters map[string]Limiter

	allowedTotal          atomic.Uint64
	rejectedEndpointTotal atomic.Uint64
	rejectedGlobalIPTotal atomic.Uint64
	rejectedGlobalTotal   atomic.Uint64
	httpAllowed           atomic.Uint64
	httpRejected          atomic.Uint64
	jsonrpcAllowed        atomic.Uint64
	jsonrpcRejected       atomic.Uint64
	grpcAllowed           atomic.Uint64
	grpcRejected          atomic.Uint64
}

// NewManager constructs a rate-limit manager from cfg.
// If cfg.Enabled is false, NewManager returns nil, nil (pass-through).
func NewManager(cfg Config) (*Manager, error) {
	if !cfg.Enabled {
		return nil, nil
	}
	norm, err := cfg.normalized()
	if err != nil {
		return nil, err
	}

	m := &Manager{
		cfg:           norm,
		globalLimiter: newSmoothRateLimiter(norm.GlobalQPS, norm.NowFunc),
		globalIPCache: newIPLimiterCache(norm.GlobalIPCacheMaxSize, norm.GlobalIPCacheTTL, norm.GlobalIPQPS, norm.NowFunc),
		httpLimiters:  make(map[string]Limiter),
		rpcLimiters:   make(map[string]Limiter),
	}

	for _, r := range norm.HTTPRules {
		if strings.TrimSpace(r.Strategy) == "" {
			continue
		}
		lim, err := buildAdapter(r.Strategy, r.ParamString, norm)
		if err != nil {
			return nil, fmt.Errorf("ratelimit http component %q: %w", r.Component, err)
		}
		comp := HTTPComponentName(r.Component)
		m.httpLimiters[keyPrefixHTTP+comp] = lim
	}

	for _, r := range norm.RPCRules {
		if strings.TrimSpace(r.Strategy) == "" {
			continue
		}
		lim, err := buildAdapter(r.Strategy, r.ParamString, norm)
		if err != nil {
			return nil, fmt.Errorf("ratelimit rpc component %q: %w", r.Component, err)
		}
		comp := GRPCComponentName(r.Component)
		m.rpcLimiters[keyPrefixRPC+comp] = lim
	}

	return m, nil
}

// Enabled reports whether m actively enforces rate limits.
func (m *Manager) Enabled() bool {
	return m != nil && m.cfg.Enabled
}

// Stats returns a point-in-time snapshot of admission and rejection counters.
func (m *Manager) Stats() Stats {
	if m == nil {
		return Stats{}
	}
	return Stats{
		AllowedTotal:          m.allowedTotal.Load(),
		RejectedEndpointTotal: m.rejectedEndpointTotal.Load(),
		RejectedGlobalIPTotal: m.rejectedGlobalIPTotal.Load(),
		RejectedGlobalTotal:   m.rejectedGlobalTotal.Load(),
		HTTPAllowed:           m.httpAllowed.Load(),
		HTTPRejected:          m.httpRejected.Load(),
		JSONRPCAllowed:        m.jsonrpcAllowed.Load(),
		JSONRPCRejected:       m.jsonrpcRejected.Load(),
		GRPCAllowed:           m.grpcAllowed.Load(),
		GRPCRejected:          m.grpcRejected.Load(),
	}
}

func (m *Manager) getHTTPLimiter(component string) Limiter {
	key := keyPrefixHTTP + component
	m.httpMu.RLock()
	lim, ok := m.httpLimiters[key]
	m.httpMu.RUnlock()
	if ok {
		return lim
	}

	m.httpMu.Lock()
	defer m.httpMu.Unlock()
	if lim, ok = m.httpLimiters[key]; ok {
		return lim
	}
	lim = newQpsAdapter(AdapterDefaultBaseQps, "", m.cfg.GlobalAPIQPS, m.cfg.NowFunc)
	m.httpLimiters[key] = lim
	return lim
}

func (m *Manager) getRPCLimiter(fullMethod string) Limiter {
	key := keyPrefixRPC + fullMethod
	m.rpcMu.RLock()
	lim, ok := m.rpcLimiters[key]
	m.rpcMu.RUnlock()
	if ok {
		return lim
	}

	m.rpcMu.Lock()
	defer m.rpcMu.Unlock()
	if lim, ok = m.rpcLimiters[key]; ok {
		return lim
	}
	lim = newQpsAdapter(AdapterDefaultBaseQps, "", m.cfg.GlobalAPIQPS, m.cfg.NowFunc)
	m.rpcLimiters[key] = lim
	return lim
}

func (m *Manager) acquireGlobal(ctx context.Context, remoteIP string) (RejectTier, bool) {
	if remoteIP != "" {
		ipLim := m.globalIPCache.getOrCreate(remoteIP)
		var ok bool
		if m.cfg.APINonBlocking {
			ok = ipLim.TryAcquire()
		} else {
			ok = ipLim.Acquire(ctx)
		}
		if !ok {
			return RejectGlobalIP, false
		}
	}

	var ok bool
	if m.cfg.APINonBlocking {
		ok = m.globalLimiter.TryAcquire()
	} else {
		ok = m.globalLimiter.Acquire(ctx)
	}
	if !ok {
		return RejectGlobal, false
	}
	return RejectNone, true
}

func (m *Manager) acquireWithEndpoint(ctx context.Context, endpoint Limiter, remoteIP string) (func(), RejectTier, bool) {
	var release func()
	if endpoint != nil {
		var ok bool
		release, ok = endpoint.Acquire(ctx, remoteIP, m.cfg.APINonBlocking)
		if !ok {
			m.rejectedEndpointTotal.Add(1)
			return nil, RejectEndpoint, false
		}
	}

	if tier, ok := m.acquireGlobal(ctx, remoteIP); !ok {
		if release != nil {
			release()
		}
		switch tier {
		case RejectGlobalIP:
			m.rejectedGlobalIPTotal.Add(1)
		case RejectGlobal:
			m.rejectedGlobalTotal.Add(1)
		}
		return nil, tier, false
	}

	m.allowedTotal.Add(1)
	return release, RejectNone, true
}

// AcquireHTTP attempts to acquire rate-limit permits for an HTTP route path or
// component name.
func (m *Manager) AcquireHTTP(ctx context.Context, pathOrComponent, remoteIP string) (func(), RejectTier, bool) {
	if !m.Enabled() {
		return nil, RejectNone, true
	}
	comp := HTTPComponentName(pathOrComponent)
	release, tier, ok := m.acquireWithEndpoint(ctx, m.getHTTPLimiter(comp), remoteIP)
	if ok {
		m.httpAllowed.Add(1)
	} else {
		m.httpRejected.Add(1)
	}
	return release, tier, ok
}

// AcquireJSONRPC attempts to acquire rate-limit permits for a JSON-RPC HTTP
// request under java-tron's JsonRpcServlet component.
func (m *Manager) AcquireJSONRPC(ctx context.Context, remoteIP string) (func(), RejectTier, bool) {
	if !m.Enabled() {
		return nil, RejectNone, true
	}
	release, tier, ok := m.acquireWithEndpoint(ctx, m.getHTTPLimiter(JSONRPCComponentName), remoteIP)
	if ok {
		m.jsonrpcAllowed.Add(1)
	} else {
		m.jsonrpcRejected.Add(1)
	}
	return release, tier, ok
}

// AcquireGRPC attempts to acquire rate-limit permits for a gRPC full method name.
func (m *Manager) AcquireGRPC(ctx context.Context, fullMethod, remoteIP string) (func(), RejectTier, bool) {
	if !m.Enabled() {
		return nil, RejectNone, true
	}
	comp := GRPCComponentName(fullMethod)
	release, tier, ok := m.acquireWithEndpoint(ctx, m.getRPCLimiter(comp), remoteIP)
	if ok {
		m.grpcAllowed.Add(1)
	} else {
		m.grpcRejected.Add(1)
	}
	return release, tier, ok
}

// ClientIP extracts the client IP from an HTTP request.
// By default it uses r.RemoteAddr (matching java-tron's req.getRemoteAddr()).
// When TrustProxyHeaders is enabled, X-Forwarded-For (leftmost entry) or
// X-Real-IP takes precedence if non-empty.
func (m *Manager) ClientIP(r *http.Request) string {
	if r == nil {
		return ""
	}
	if m != nil && m.cfg.TrustProxyHeaders {
		if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
			if first, _, _ := strings.Cut(xff, ","); strings.TrimSpace(first) != "" {
				return normalizeIP(strings.TrimSpace(first))
			}
		}
		if xri := strings.TrimSpace(r.Header.Get("X-Real-IP")); xri != "" {
			return normalizeIP(xri)
		}
	}
	return normalizeIP(r.RemoteAddr)
}

func normalizeIP(addr string) string {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(addr); err == nil {
		return host
	}
	return strings.Trim(addr, "[]")
}

func grpcPeerIP(ctx context.Context) string {
	p, ok := peer.FromContext(ctx)
	if !ok || p == nil || p.Addr == nil {
		return ""
	}
	return normalizeIP(p.Addr.String())
}

// WriteHTTPRateLimitError writes java-tron's exact rate-limit rejection payload:
// HTTP 200, Content-Type: application/json; charset=utf-8,
// body: {"Error":"lack of computing resources"}\n.
func WriteHTTPRateLimitError(w http.ResponseWriter) {
	w.Header().Set("Content-Type", RateLimitContentType)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(RateLimitHTTPBody))
}

// HTTPMiddleware wraps a TRON HTTP API handler with 3-tier rate limiting.
func (m *Manager) HTTPMiddleware(next http.Handler) http.Handler {
	if !m.Enabled() {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		release, _, ok := m.AcquireHTTP(r.Context(), r.URL.Path, m.ClientIP(r))
		if !ok {
			WriteHTTPRateLimitError(w)
			return
		}
		if release != nil {
			defer release()
		}
		next.ServeHTTP(w, r)
	})
}

// JSONRPCMiddleware wraps a JSON-RPC HTTP handler with 3-tier rate limiting
// matching java-tron's JsonRpcServlet extends RateLimiterServlet.
func (m *Manager) JSONRPCMiddleware(next http.Handler) http.Handler {
	if !m.Enabled() {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		release, _, ok := m.AcquireJSONRPC(r.Context(), m.ClientIP(r))
		if !ok {
			WriteHTTPRateLimitError(w)
			return
		}
		if release != nil {
			defer release()
		}
		next.ServeHTTP(w, r)
	})
}

// GRPCUnaryInterceptor returns a gRPC UnaryServerInterceptor enforcing the
// shared 3-tier rate limiter and returning codes.ResourceExhausted on rejection.
func (m *Manager) GRPCUnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		if !m.Enabled() {
			return handler(ctx, req)
		}
		release, _, ok := m.AcquireGRPC(ctx, info.FullMethod, grpcPeerIP(ctx))
		if !ok {
			return nil, status.Error(codes.ResourceExhausted, RateLimitErrorMessage)
		}
		if release != nil {
			defer release()
		}
		return handler(ctx, req)
	}
}

// GRPCStreamInterceptor returns a gRPC StreamServerInterceptor enforcing the
// shared 3-tier rate limiter and returning codes.ResourceExhausted on rejection.
func (m *Manager) GRPCStreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if !m.Enabled() {
			return handler(srv, ss)
		}
		release, _, ok := m.AcquireGRPC(ss.Context(), info.FullMethod, grpcPeerIP(ss.Context()))
		if !ok {
			return status.Error(codes.ResourceExhausted, RateLimitErrorMessage)
		}
		if release != nil {
			defer release()
		}
		return handler(srv, ss)
	}
}
