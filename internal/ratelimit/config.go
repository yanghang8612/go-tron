package ratelimit

import (
	"fmt"
	"math"
	"net/netip"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const (
	// Defaults matching java-tron common/src/main/resources/reference.conf (rate.limiter).
	DefaultGlobalQPS    = 50000.0
	DefaultGlobalIPQPS  = 10000.0
	DefaultGlobalAPIQPS = 1000.0

	// MinQPS prevents int64 time.Duration overflow when computing 1s / qps.
	MinQPS = 1e-6

	// Per-strategy defaults matching java-tron QpsStrategy, IPQpsStrategy, and GlobalPreemptibleStrategy.
	DefaultIPQPS              = 2.0
	DefaultPreemptiblePermits = 1
	// Bound blocking requests, with a shorter cap while contending for or
	// holding a preemptible permit so queued calls cannot monopolize slots.
	DefaultPreemptibleAcquireTimeout = 2 * time.Second
	DefaultMaxBlockingWait           = 5 * time.Second

	// Per-IP cache bounds matching java-tron GlobalRateLimiter and IPQpsStrategy.
	DefaultGlobalIPCacheMaxSize   = 10000
	DefaultGlobalIPCacheTTL       = time.Hour
	DefaultEndpointIPCacheMaxSize = 10000
	DefaultEndpointIPCacheTTL     = 600 * time.Second

	// Strategy adapter names matching java-tron RateLimiterServlet.ALLOWED_ADAPTERS.
	AdapterGlobalPreemptible = "GlobalPreemptibleAdapter"
	AdapterQps               = "QpsRateLimiterAdapter"
	AdapterIPQPS             = "IPQPSRateLimiterAdapter"
	AdapterDefaultBaseQps    = "DefaultBaseQqsAdapter"

	// Wire-compatible HTTP/JSON-RPC rejection message matching java-tron Util.RATE_LIMITER_ERROR_MSG.
	RateLimitErrorMessage = "lack of computing resources"
	RateLimitHTTPBody     = "{\"Error\":\"lack of computing resources\"}\n"
	RateLimitContentType  = "application/json; charset=utf-8"

	// Key prefixes matching java-tron RateLimiterServlet and RateLimiterInterceptor.
	keyPrefixHTTP = "http_"
	keyPrefixRPC  = "rpc_"
)

// Rule defines one per-endpoint rate-limiter override, mirroring java-tron's
// rate.limiter.http / rate.limiter.rpc items.
type Rule struct {
	Component   string
	Strategy    string
	ParamString string
}

// Config configures the node-wide 3-tier API rate limiter shared across
// TRON HTTP (/wallet/*, /walletsolidity/*, /walletpbft/*), JSON-RPC, and gRPC.
type Config struct {
	// Enabled turns on rate limiting. Zero-value Config{} is disabled so unit
	// tests constructing servers directly stay pass-through unless configured.
	Enabled bool

	// GlobalQPS is the node-wide QPS ceiling across all HTTP + JSON-RPC + gRPC
	// requests combined (java-tron rate.limiter.global.qps, default 50000).
	GlobalQPS float64

	// GlobalIPQPS is the per-source-IP QPS ceiling across all HTTP + JSON-RPC +
	// gRPC requests from that IP (java-tron rate.limiter.global.ip.qps, default 10000).
	GlobalIPQPS float64

	// GlobalAPIQPS is the default per-endpoint QPS limit applied to any endpoint
	// with no explicit rule (java-tron rate.limiter.global.api.qps, default 1000).
	GlobalAPIQPS float64

	// APINonBlocking switches between immediate rejection (true) and blocking/queueing
	// (false, default) matching java-tron rate.limiter.apiNonBlocking.
	APINonBlocking bool

	// TrustProxyHeaders lets HTTP and JSON-RPC use X-Forwarded-For or X-Real-IP.
	// The default uses the immediate peer, matching java-tron's req.getRemoteAddr().
	TrustProxyHeaders bool

	// GRPCTrustProxyHeaders independently opts gRPC into forwarded metadata.
	// A trusted HTTP proxy may share its IP with direct gRPC clients.
	GRPCTrustProxyHeaders bool

	// TrustedProxies is required by either opt-in. It limits which peers can
	// supply forwarded addresses and which proxy hops are stripped from the
	// right of X-Forwarded-For. Each entry may be
	// a CIDR (e.g. "127.0.0.1/32", "10.0.0.0/8") or single IP (e.g. "127.0.0.1").
	TrustedProxies []string

	// HTTPRules overrides per-endpoint rate-limit strategies for HTTP and JSON-RPC
	// endpoints. Component accepts either a java-tron servlet name (e.g.
	// "GetAccountServlet", "GetAccountOnSolidityServlet", "JsonRpcServlet") or a
	// route path (e.g. "/wallet/getaccount", "/walletsolidity/getaccount", "/jsonrpc").
	HTTPRules []Rule

	// RPCRules overrides per-method rate-limit strategies for gRPC methods.
	// Component is "protocol.Wallet/GetAccount" (with or without leading "/").
	RPCRules []Rule

	// Optional clock and cache/timeout overrides for deterministic testing.
	NowFunc                   func() time.Time
	PreemptibleAcquireTimeout time.Duration
	MaxBlockingWait           time.Duration
	GlobalIPCacheMaxSize      int
	GlobalIPCacheTTL          time.Duration
	EndpointIPCacheMaxSize    int
	EndpointIPCacheTTL        time.Duration
}

// DefaultConfig returns a Config populated with java-tron's reference.conf defaults.
func DefaultConfig() Config {
	return Config{
		Enabled:                   true,
		GlobalQPS:                 DefaultGlobalQPS,
		GlobalIPQPS:               DefaultGlobalIPQPS,
		GlobalAPIQPS:              DefaultGlobalAPIQPS,
		APINonBlocking:            false,
		TrustProxyHeaders:         false,
		GRPCTrustProxyHeaders:     false,
		PreemptibleAcquireTimeout: DefaultPreemptibleAcquireTimeout,
		MaxBlockingWait:           DefaultMaxBlockingWait,
		GlobalIPCacheMaxSize:      DefaultGlobalIPCacheMaxSize,
		GlobalIPCacheTTL:          DefaultGlobalIPCacheTTL,
		EndpointIPCacheMaxSize:    DefaultEndpointIPCacheMaxSize,
		EndpointIPCacheTTL:        DefaultEndpointIPCacheTTL,
	}
}

// Validate checks configuration invariants and returns a normalized copy.
func (c Config) normalized() (Config, []netip.Prefix, error) {
	out := c
	if !out.Enabled {
		return out, nil, nil
	}
	if out.GlobalQPS == 0 {
		out.GlobalQPS = DefaultGlobalQPS
	}
	if out.GlobalIPQPS == 0 {
		out.GlobalIPQPS = DefaultGlobalIPQPS
	}
	if out.GlobalAPIQPS == 0 {
		out.GlobalAPIQPS = DefaultGlobalAPIQPS
	}
	if err := validatePositiveFloat("global.qps", out.GlobalQPS); err != nil {
		return Config{}, nil, err
	}
	if err := validatePositiveFloat("global.ip.qps", out.GlobalIPQPS); err != nil {
		return Config{}, nil, err
	}
	if err := validatePositiveFloat("global.api.qps", out.GlobalAPIQPS); err != nil {
		return Config{}, nil, err
	}
	proxies, err := parseTrustedProxies(out.TrustedProxies)
	if err != nil {
		return Config{}, nil, err
	}
	if out.NowFunc == nil {
		out.NowFunc = time.Now
	}
	if out.PreemptibleAcquireTimeout <= 0 {
		out.PreemptibleAcquireTimeout = DefaultPreemptibleAcquireTimeout
	}
	if out.MaxBlockingWait <= 0 {
		out.MaxBlockingWait = DefaultMaxBlockingWait
	}
	if out.GlobalIPCacheMaxSize <= 0 {
		out.GlobalIPCacheMaxSize = DefaultGlobalIPCacheMaxSize
	}
	if out.GlobalIPCacheTTL <= 0 {
		out.GlobalIPCacheTTL = DefaultGlobalIPCacheTTL
	}
	if out.EndpointIPCacheMaxSize <= 0 {
		out.EndpointIPCacheMaxSize = DefaultEndpointIPCacheMaxSize
	}
	if out.EndpointIPCacheTTL <= 0 {
		out.EndpointIPCacheTTL = DefaultEndpointIPCacheTTL
	}
	return out, proxies, nil
}

func parseTrustedProxies(specs []string) ([]netip.Prefix, error) {
	if len(specs) == 0 {
		return nil, nil
	}
	out := make([]netip.Prefix, 0, len(specs))
	for _, raw := range specs {
		for _, part := range strings.Split(raw, ",") {
			s := strings.TrimSpace(part)
			if s == "" {
				continue
			}
			if strings.Contains(s, "/") {
				p, err := netip.ParsePrefix(s)
				if err != nil {
					return nil, fmt.Errorf("ratelimit: invalid trusted proxy CIDR %q: %w", s, err)
				}
				if p.Addr().Is4In6() {
					bits := p.Bits() - 96
					if bits < 0 {
						bits = 0
					}
					p = netip.PrefixFrom(p.Addr().Unmap(), bits)
				}
				out = append(out, p.Masked())
			} else {
				addr, err := netip.ParseAddr(strings.Trim(s, "[]"))
				if err != nil {
					return nil, fmt.Errorf("ratelimit: invalid trusted proxy IP %q: %w", s, err)
				}
				addr = addr.Unmap()
				out = append(out, netip.PrefixFrom(addr, addr.BitLen()))
			}
		}
	}
	return out, nil
}

func validatePositiveFloat(name string, v float64) error {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < MinQPS {
		return fmt.Errorf("ratelimit: %s must be a finite number >= %g, got %v", name, MinQPS, v)
	}
	return nil
}

// ParseRuleSpec parses a CLI flag rule specification of the form:
//
//	<component>:<strategy>:<paramString>
//
// For example:
//
//	GetAccountServlet:IPQPSRateLimiterAdapter:qps=5
//	/wallet/getnowblock:GlobalPreemptibleAdapter:permit=2
//	protocol.Wallet/GetAccount:QpsRateLimiterAdapter:qps=50
//
// If paramString is omitted (only "<component>:<strategy>"), the strategy's
// default parameters are used. Malformed or unrecognized parameters fail fast.
func ParseRuleSpec(spec string) (Rule, error) {
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" {
		return Rule{}, fmt.Errorf("ratelimit: empty rule specification")
	}
	parts := strings.SplitN(trimmed, ":", 3)
	if len(parts) < 2 {
		return Rule{}, fmt.Errorf("ratelimit: invalid rule %q: expected <component>:<strategy>[:<params>]", spec)
	}
	comp := strings.TrimSpace(parts[0])
	strategy := strings.TrimSpace(parts[1])
	var params string
	if len(parts) == 3 {
		params = strings.TrimSpace(parts[2])
	}
	if comp == "" {
		return Rule{}, fmt.Errorf("ratelimit: empty component in rule %q", spec)
	}
	if strategy == "" {
		return Rule{}, fmt.Errorf("ratelimit: empty strategy in rule %q", spec)
	}
	if !IsAllowedAdapter(strategy) {
		return Rule{}, fmt.Errorf("ratelimit: unknown strategy %q in rule %q (allowed: %s)",
			strategy, spec, strings.Join(AllowedAdapterNames(), ", "))
	}
	if err := validateStrategyParams(strategy, params); err != nil {
		return Rule{}, fmt.Errorf("ratelimit: invalid params in rule %q: %w", spec, err)
	}
	return Rule{
		Component:   comp,
		Strategy:    strategy,
		ParamString: params,
	}, nil
}

// IsAllowedAdapter reports whether name is one of java-tron's supported adapters.
func IsAllowedAdapter(name string) bool {
	switch name {
	case AdapterGlobalPreemptible, AdapterQps, AdapterIPQPS, AdapterDefaultBaseQps:
		return true
	default:
		return false
	}
}

// AllowedAdapterNames returns the sorted list of supported strategy adapter names.
func AllowedAdapterNames() []string {
	return []string{
		AdapterDefaultBaseQps,
		AdapterGlobalPreemptible,
		AdapterIPQPS,
		AdapterQps,
	}
}

func parseStrategyParamTokens(paramString string) (map[string]string, error) {
	trimmed := strings.TrimSpace(paramString)
	if trimmed == "" {
		return nil, nil
	}
	tokens := strings.FieldsFunc(trimmed, func(r rune) bool {
		return unicode.IsSpace(r) || r == ','
	})
	if len(tokens) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(tokens))
	for _, tok := range tokens {
		k, v, ok := strings.Cut(tok, "=")
		if !ok || k == "" || v == "" || strings.Contains(v, "=") {
			return nil, fmt.Errorf("malformed parameter %q (expected key=value)", tok)
		}
		if _, dup := out[k]; dup {
			return nil, fmt.Errorf("duplicate parameter %q", k)
		}
		out[k] = v
	}
	return out, nil
}

func validateStrategyParams(strategy, paramString string) error {
	switch strategy {
	case AdapterGlobalPreemptible:
		_, err := parsePermitParamStrict(paramString, DefaultPreemptiblePermits)
		return err
	case AdapterQps, AdapterDefaultBaseQps, AdapterIPQPS:
		_, err := parseQPSParamStrict(paramString, DefaultGlobalAPIQPS)
		return err
	default:
		return fmt.Errorf("unknown adapter %q", strategy)
	}
}

func parseQPSParamStrict(paramString string, defaultQPS float64) (float64, error) {
	params, err := parseStrategyParamTokens(paramString)
	if err != nil {
		return 0, err
	}
	if len(params) == 0 {
		return defaultQPS, nil
	}
	var qps float64
	hasQPS := false
	for k, v := range params {
		if k != "qps" {
			return 0, fmt.Errorf("unsupported parameter %q for QPS strategy (only 'qps' is allowed)", k)
		}
		parsed, err := strconv.ParseFloat(v, 64)
		if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) || parsed < MinQPS {
			return 0, fmt.Errorf("qps must be a finite number >= %g, got %q", MinQPS, v)
		}
		qps = parsed
		hasQPS = true
	}
	if !hasQPS {
		return defaultQPS, nil
	}
	return qps, nil
}

func parsePermitParamStrict(paramString string, defaultPermit int) (int, error) {
	params, err := parseStrategyParamTokens(paramString)
	if err != nil {
		return 0, err
	}
	if len(params) == 0 {
		return defaultPermit, nil
	}
	var permit int
	hasPermit := false
	for k, v := range params {
		if k != "permit" {
			return 0, fmt.Errorf("unsupported parameter %q for %s (only 'permit' is allowed)", k, AdapterGlobalPreemptible)
		}
		parsed, err := strconv.Atoi(v)
		if err != nil || parsed <= 0 {
			return 0, fmt.Errorf("permit must be a positive integer, got %q", v)
		}
		permit = parsed
		hasPermit = true
	}
	if !hasPermit {
		return defaultPermit, nil
	}
	return permit, nil
}
