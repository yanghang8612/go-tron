package ratelimit

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

var log = gtronlog.NewModule("api/ratelimit")

const (
	// Missing or malformed client addresses share one bucket to retain the IP tier.
	unknownIPBucket       = "_unknown_ip"
	maxDynamicRPCLimiters = 512
	rejectWarnInterval    = 30 * time.Second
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
	GlobalIPCacheSize     int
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
	cfg            Config
	trustedProxies []netip.Prefix

	globalLimiter      *smoothRateLimiter
	globalIPCache      *ipLimiterCache
	unknownHTTPLimiter Limiter
	unknownRPCLimiter  Limiter

	// Lock-free read-mostly per-endpoint limiter maps (string -> Limiter),
	// avoiding RWMutex cache-line bouncing across multi-core API workers.
	httpLimiters          sync.Map
	rpcLimiters           sync.Map
	rpcLimiterCount       atomic.Int32
	registeredGRPCMu      sync.Mutex
	registeredGRPCMethods atomic.Pointer[map[string]struct{}]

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

	warnLastNano   atomic.Int64
	warnSuppressed atomic.Uint64
}

// NewManager constructs a rate-limit manager from cfg.
// If cfg.Enabled is false, NewManager returns nil, nil (pass-through).
func NewManager(cfg Config) (*Manager, error) {
	if !cfg.Enabled {
		return nil, nil
	}
	norm, proxies, err := cfg.normalized()
	if err != nil {
		return nil, err
	}

	if (norm.TrustProxyHeaders || norm.GRPCTrustProxyHeaders) && len(proxies) == 0 {
		return nil, fmt.Errorf("ratelimit: proxy header trust requires non-empty TrustedProxies")
	}

	unknownHTTP, err := newQpsAdapter(AdapterDefaultBaseQps, "", norm.GlobalAPIQPS, norm.MaxBlockingWait, norm.NowFunc)
	if err != nil {
		return nil, err
	}
	unknownRPC, err := newQpsAdapter(AdapterDefaultBaseQps, "", norm.GlobalAPIQPS, norm.MaxBlockingWait, norm.NowFunc)
	if err != nil {
		return nil, err
	}

	m := &Manager{
		cfg:                norm,
		trustedProxies:     proxies,
		globalLimiter:      newSmoothRateLimiter(norm.GlobalQPS, norm.NowFunc),
		globalIPCache:      newIPLimiterCache(norm.GlobalIPCacheMaxSize, norm.GlobalIPCacheTTL, norm.GlobalIPQPS, norm.NowFunc),
		unknownHTTPLimiter: unknownHTTP,
		unknownRPCLimiter:  unknownRPC,
	}

	// Build configured adapters before admission starts. Only unconfigured,
	// known endpoints allocate their default QPS limiter on first use.
	for _, r := range norm.HTTPRules {
		if strings.TrimSpace(r.Strategy) == "" {
			continue
		}
		lim, err := buildAdapter(r.Strategy, r.ParamString, norm)
		if err != nil {
			return nil, fmt.Errorf("ratelimit http component %q: %w", r.Component, err)
		}
		comp := HTTPComponentName(r.Component)
		if !IsKnownHTTPComponent(comp) {
			log.Warn("ratelimit: configured HTTP component is not a recognized servlet name", "component", r.Component, "normalized", comp)
		}
		m.httpLimiters.Store(keyPrefixHTTP+comp, lim)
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
		m.rpcLimiters.Store(keyPrefixRPC+comp, lim)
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
		GlobalIPCacheSize:     m.globalIPCache.Len(),
	}
}

// HTTPLimiterCount reports the number of distinct entries stored in httpLimiters.
// Intended for diagnostics and regression tests.
func (m *Manager) HTTPLimiterCount() int {
	if m == nil {
		return 0
	}
	n := 0
	m.httpLimiters.Range(func(_, _ any) bool {
		n++
		return true
	})
	return n
}

// RPCLimiterCount reports the number of distinct entries stored in rpcLimiters.
// Intended for diagnostics and regression tests.
func (m *Manager) RPCLimiterCount() int {
	if m == nil {
		return 0
	}
	n := 0
	m.rpcLimiters.Range(func(_, _ any) bool {
		n++
		return true
	})
	return n
}

func (m *Manager) logRejection(protocol, component, remoteIP string, tier RejectTier) {
	m.warnSuppressed.Add(1)
	nowNano := m.cfg.NowFunc().UnixNano()
	last := m.warnLastNano.Load()
	if last != 0 && time.Duration(nowNano-last) < rejectWarnInterval {
		return
	}
	if !m.warnLastNano.CompareAndSwap(last, nowNano) {
		return
	}
	suppressed := m.warnSuppressed.Swap(0)
	if suppressed > 0 {
		suppressed--
	}
	log.Warn("API request rate-limited",
		"protocol", protocol,
		"component", component,
		"tier", string(tier),
		"client", remoteIP,
		"suppressed", suppressed,
	)
}

func (m *Manager) resolveHTTPRequestComponent(pathOrComponent string) string {
	s := strings.TrimSpace(pathOrComponent)
	if !strings.HasPrefix(s, "/") {
		if strings.EqualFold(s, "jsonrpc") {
			return JSONRPCComponentName
		}
		return s
	}
	if comp := TRONHTTPComponentName(s); comp != UnknownHTTPComponentName {
		return comp
	}
	cleaned := path.Clean(s)
	// Never route TRON HTTP "/" or "/jsonrpc" 404s onto JsonRpcServlet.
	if cleaned != "/" && !strings.EqualFold(cleaned, "/jsonrpc") {
		if _, ok := m.httpLimiters.Load(keyPrefixHTTP + cleaned); ok {
			return cleaned
		}
	}
	return UnknownHTTPComponentName
}

func (m *Manager) getHTTPLimiter(component string) Limiter {
	key := keyPrefixHTTP + component
	if v, ok := m.httpLimiters.Load(key); ok {
		return v.(Limiter)
	}
	if !IsKnownHTTPComponent(component) {
		return m.unknownHTTPLimiter
	}
	lim, _ := newQpsAdapter(AdapterDefaultBaseQps, "", m.cfg.GlobalAPIQPS, m.cfg.MaxBlockingWait, m.cfg.NowFunc)
	actual, _ := m.httpLimiters.LoadOrStore(key, lim)
	return actual.(Limiter)
}

// RegisterKnownGRPCMethods registers the exact set of gRPC full method names
// exposed by a running gRPC server (e.g. from grpc.Server.GetServiceInfo()).
// Once registered, only methods in this exact allowlist (plus explicitly
// configured RPCRules) may allocate dedicated per-method limiters; all other
// methods — including arbitrary fake names under known service prefixes — route
// directly to unknownRPCLimiter without consuming dynamic bucket capacity.
func (m *Manager) RegisterKnownGRPCMethods(methods []string) {
	if m == nil {
		return
	}
	m.registeredGRPCMu.Lock()
	defer m.registeredGRPCMu.Unlock()

	var merged map[string]struct{}
	if prev := m.registeredGRPCMethods.Load(); prev != nil {
		merged = make(map[string]struct{}, len(*prev)+len(methods))
		for k := range *prev {
			merged[k] = struct{}{}
		}
	} else {
		merged = make(map[string]struct{}, len(methods))
	}
	for _, method := range methods {
		comp := GRPCComponentName(method)
		svc, name, ok := strings.Cut(comp, "/")
		if !ok || svc == "" || name == "" || strings.Contains(name, "/") {
			continue
		}
		merged[comp] = struct{}{}
	}
	m.registeredGRPCMethods.Store(&merged)
}

func (m *Manager) isKnownGRPCMethod(comp string) bool {
	if reg := m.registeredGRPCMethods.Load(); reg != nil {
		_, ok := (*reg)[comp]
		return ok
	}
	return IsKnownGRPCMethod(comp)
}

func (m *Manager) getRPCLimiter(fullMethod string) Limiter {
	comp := GRPCComponentName(fullMethod)
	key := keyPrefixRPC + comp
	if v, ok := m.rpcLimiters.Load(key); ok {
		return v.(Limiter)
	}
	if !m.isKnownGRPCMethod(comp) || m.rpcLimiterCount.Load() >= maxDynamicRPCLimiters {
		return m.unknownRPCLimiter
	}
	lim, _ := newQpsAdapter(AdapterDefaultBaseQps, "", m.cfg.GlobalAPIQPS, m.cfg.MaxBlockingWait, m.cfg.NowFunc)
	actual, loaded := m.rpcLimiters.LoadOrStore(key, lim)
	if !loaded {
		m.rpcLimiterCount.Add(1)
	}
	return actual.(Limiter)
}

func (m *Manager) acquireGlobal(ctx context.Context, remoteIP string, maxWait time.Duration) (RejectTier, bool) {
	ipKey := remoteIP
	if ipKey == "" {
		ipKey = unknownIPBucket
	}
	ipLim := m.globalIPCache.getOrCreate(ipKey)
	var ok bool
	if m.cfg.APINonBlocking {
		ok = ipLim.TryAcquire()
	} else {
		ok = ipLim.Acquire(ctx, maxWait)
	}
	if !ok {
		return RejectGlobalIP, false
	}

	if m.cfg.APINonBlocking {
		ok = m.globalLimiter.TryAcquire()
	} else {
		ok = m.globalLimiter.Acquire(ctx, maxWait)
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
	committed := false
	defer func() {
		if !committed && release != nil {
			release()
		}
	}()

	globalMaxWait := m.cfg.MaxBlockingWait
	if release != nil && m.cfg.PreemptibleAcquireTimeout > 0 && m.cfg.PreemptibleAcquireTimeout < globalMaxWait {
		globalMaxWait = m.cfg.PreemptibleAcquireTimeout
	}
	if tier, ok := m.acquireGlobal(ctx, remoteIP, globalMaxWait); !ok {
		switch tier {
		case RejectGlobalIP:
			m.rejectedGlobalIPTotal.Add(1)
		case RejectGlobal:
			m.rejectedGlobalTotal.Add(1)
		}
		return nil, tier, false
	}

	committed = true
	m.allowedTotal.Add(1)
	return release, RejectNone, true
}

// acquireWithEndpointQPSOnly charges QPS tiers (skipping concurrency permits
// already held by the outer request) for additional calls within a JSON-RPC batch.
func (m *Manager) acquireWithEndpointQPSOnly(ctx context.Context, endpoint Limiter, remoteIP string) (RejectTier, bool) {
	if endpoint != nil {
		if _, isPreemptible := endpoint.(*globalPreemptibleAdapter); !isPreemptible {
			if _, ok := endpoint.Acquire(ctx, remoteIP, m.cfg.APINonBlocking); !ok {
				m.rejectedEndpointTotal.Add(1)
				return RejectEndpoint, false
			}
		}
	}
	if tier, ok := m.acquireGlobal(ctx, remoteIP, m.cfg.MaxBlockingWait); !ok {
		switch tier {
		case RejectGlobalIP:
			m.rejectedGlobalIPTotal.Add(1)
		case RejectGlobal:
			m.rejectedGlobalTotal.Add(1)
		}
		return tier, false
	}
	m.allowedTotal.Add(1)
	return RejectNone, true
}

// AcquireHTTP attempts to acquire rate-limit permits for an HTTP route path or
// component name.
func (m *Manager) AcquireHTTP(ctx context.Context, pathOrComponent, remoteIP string) (func(), RejectTier, bool) {
	if !m.Enabled() {
		return nil, RejectNone, true
	}
	return m.acquireHTTPBucket(ctx, pathOrComponent, normalizeIPBucket(remoteIP))
}

func (m *Manager) acquireHTTPBucket(ctx context.Context, pathOrComponent, ipBucket string) (func(), RejectTier, bool) {
	comp := m.resolveHTTPRequestComponent(pathOrComponent)
	release, tier, ok := m.acquireWithEndpoint(ctx, m.getHTTPLimiter(comp), ipBucket)
	if ok {
		m.httpAllowed.Add(1)
	} else {
		m.httpRejected.Add(1)
		m.logRejection("http", comp, ipBucket, tier)
	}
	return release, tier, ok
}

// AcquireJSONRPC attempts to acquire rate-limit permits for a JSON-RPC HTTP or
// WebSocket request under java-tron's JsonRpcServlet component.
func (m *Manager) AcquireJSONRPC(ctx context.Context, remoteIP string) (func(), RejectTier, bool) {
	if !m.Enabled() {
		return nil, RejectNone, true
	}
	return m.acquireJSONRPCBucket(ctx, normalizeIPBucket(remoteIP))
}

func (m *Manager) acquireJSONRPCBucket(ctx context.Context, ipBucket string) (func(), RejectTier, bool) {
	release, tier, ok := m.acquireWithEndpoint(ctx, m.getHTTPLimiter(JSONRPCComponentName), ipBucket)
	if ok {
		m.jsonrpcAllowed.Add(1)
	} else {
		m.jsonrpcRejected.Add(1)
		m.logRejection("jsonrpc", JSONRPCComponentName, ipBucket, tier)
	}
	return release, tier, ok
}

// AcquireJSONRPCBatchItem charges QPS permits for subsequent items (index >= 1)
// inside an already-admitted JSON-RPC batch request without re-acquiring a
// GlobalPreemptibleAdapter concurrency slot.
func (m *Manager) AcquireJSONRPCBatchItem(ctx context.Context, remoteIP string) (RejectTier, bool) {
	if !m.Enabled() {
		return RejectNone, true
	}
	ipBucket := normalizeIPBucket(remoteIP)
	tier, ok := m.acquireWithEndpointQPSOnly(ctx, m.getHTTPLimiter(JSONRPCComponentName), ipBucket)
	if ok {
		m.jsonrpcAllowed.Add(1)
	} else {
		m.jsonrpcRejected.Add(1)
		m.logRejection("jsonrpc_batch", JSONRPCComponentName, ipBucket, tier)
	}
	return tier, ok
}

// AcquireGRPC attempts to acquire rate-limit permits for a gRPC full method name.
func (m *Manager) AcquireGRPC(ctx context.Context, fullMethod, remoteIP string) (func(), RejectTier, bool) {
	if !m.Enabled() {
		return nil, RejectNone, true
	}
	return m.acquireGRPCBucket(ctx, fullMethod, normalizeIPBucket(remoteIP))
}

func (m *Manager) acquireGRPCBucket(ctx context.Context, fullMethod, ipBucket string) (func(), RejectTier, bool) {
	comp := GRPCComponentName(fullMethod)
	release, tier, ok := m.acquireWithEndpoint(ctx, m.getRPCLimiter(comp), ipBucket)
	if ok {
		m.grpcAllowed.Add(1)
	} else {
		m.grpcRejected.Add(1)
		m.logRejection("grpc", comp, ipBucket, tier)
	}
	return release, tier, ok
}

// ClientIP extracts the canonical rate-limit client IP bucket from an HTTP request.
// By default it uses r.RemoteAddr (matching java-tron's req.getRemoteAddr()).
// When TrustProxyHeaders is enabled and r.RemoteAddr matches TrustedProxies,
// X-Forwarded-For is parsed right-to-left skipping trusted proxies,
// falling back to X-Real-IP and finally r.RemoteAddr. Malformed header values
// never suppress per-IP rate limiting.
func (m *Manager) ClientIP(r *http.Request) string {
	if r == nil {
		return ""
	}
	if m == nil || !m.cfg.TrustProxyHeaders {
		return canonicalIPBucket(parseAddrOnly(r.RemoteAddr))
	}
	var xri string
	if vals := r.Header.Values("X-Real-IP"); len(vals) > 0 {
		xri = vals[len(vals)-1]
	}
	return m.extractClientIP(r.RemoteAddr, r.Header.Values("X-Forwarded-For"), xri)
}

func (m *Manager) grpcClientIP(ctx context.Context) string {
	var peerAddr string
	if p, ok := peer.FromContext(ctx); ok && p != nil && p.Addr != nil {
		peerAddr = p.Addr.String()
	}
	if m == nil || !m.cfg.GRPCTrustProxyHeaders {
		return canonicalIPBucket(parseAddrOnly(peerAddr))
	}
	md, _ := metadata.FromIncomingContext(ctx)
	var xri string
	if vals := md.Get("x-real-ip"); len(vals) > 0 {
		xri = vals[len(vals)-1]
	}
	return m.extractClientIP(peerAddr, md.Get("x-forwarded-for"), xri)
}

func (m *Manager) extractClientIP(peerRaw string, xffValues []string, xRealIP string) string {
	peerAddr, peerValid := parseAddrOnly(peerRaw)
	peerBucket := canonicalIPBucket(peerAddr, peerValid)

	if !peerValid || !m.isTrustedProxy(peerAddr) {
		return peerBucket
	}

	// Walk X-Forwarded-For from right to left (most-recently appended hop first),
	// stripping any trusted proxy hops so clients cannot spoof leftmost entries.
	// Stop immediately on any unparseable hop (e.g. "unknown") rather than
	// continuing leftward into untrusted client-supplied tokens.
	var lastValid netip.Addr
	hasValid := false
	stopWalk := false
	for i := len(xffValues) - 1; i >= 0 && !stopWalk; i-- {
		parts := strings.Split(xffValues[i], ",")
		for j := len(parts) - 1; j >= 0; j-- {
			addr, ok := parseAddrOnly(parts[j])
			if !ok {
				stopWalk = true
				break
			}
			lastValid = addr
			hasValid = true
			if m.isTrustedProxy(addr) {
				continue
			}
			return canonicalIPBucket(addr, true)
		}
	}
	if hasValid {
		return canonicalIPBucket(lastValid, true)
	}

	if xriAddr, ok := parseAddrOnly(xRealIP); ok {
		return canonicalIPBucket(xriAddr, true)
	}
	return peerBucket
}

func (m *Manager) isTrustedProxy(addr netip.Addr) bool {
	if !addr.IsValid() {
		return false
	}
	addr = addr.Unmap().WithZone("")
	for _, p := range m.trustedProxies {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

func parseAddrOnly(raw string) (netip.Addr, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return netip.Addr{}, false
	}
	if strings.IndexByte(s, ':') >= 0 {
		if host, _, err := net.SplitHostPort(s); err == nil {
			s = host
		}
		s = strings.TrimSpace(strings.Trim(s, "[]"))
		if s == "" {
			return netip.Addr{}, false
		}
	}
	addr, err := netip.ParseAddr(s)
	if err != nil {
		return netip.Addr{}, false
	}
	return addr.Unmap().WithZone(""), true
}

func canonicalIPBucket(addr netip.Addr, ok bool) string {
	if !ok || !addr.IsValid() {
		return ""
	}
	addr = addr.Unmap()
	if addr.Is4() {
		return addr.String()
	}
	if addr.IsLoopback() {
		return "::1"
	}
	// Bucket non-loopback IPv6 by /64 prefix to prevent host-bit rotation bypass
	// and LRU cache thrashing.
	return netip.PrefixFrom(addr, 64).Masked().String()
}

func normalizeIPBucket(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.IndexByte(s, '/') >= 0 {
		if p, err := netip.ParsePrefix(s); err == nil {
			return p.Masked().String()
		}
	} else if strings.IndexByte(s, ':') < 0 {
		// Fast path for canonical dotted-quad IPv4 (no port, no prefix):
		// netip.ParseAddr rejects leading zeros so accepted IPv4 strings are
		// already canonical and need no heap allocation.
		if addr, err := netip.ParseAddr(s); err == nil && addr.Is4() {
			return s
		}
	}
	if addr, ok := parseAddrOnly(s); ok {
		return canonicalIPBucket(addr, true)
	}
	return s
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
		release, _, ok := m.acquireHTTPBucket(r.Context(), r.URL.Path, m.ClientIP(r))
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
		release, _, ok := m.acquireJSONRPCBucket(r.Context(), m.ClientIP(r))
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
		release, _, ok := m.acquireGRPCBucket(ctx, info.FullMethod, m.grpcClientIP(ctx))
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
		release, _, ok := m.acquireGRPCBucket(ss.Context(), info.FullMethod, m.grpcClientIP(ss.Context()))
		if !ok {
			return status.Error(codes.ResourceExhausted, RateLimitErrorMessage)
		}
		if release != nil {
			defer release()
		}
		return handler(srv, ss)
	}
}
