package ratelimit

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	// Defaults matching java-tron common/src/main/resources/reference.conf (rate.limiter).
	DefaultGlobalQPS    = 50000.0
	DefaultGlobalIPQPS  = 10000.0
	DefaultGlobalAPIQPS = 1000.0

	// Per-strategy defaults matching java-tron QpsStrategy, IPQpsStrategy, and GlobalPreemptibleStrategy.
	DefaultIPQPS                     = 2.0
	DefaultPreemptiblePermits        = 1
	DefaultPreemptibleAcquireTimeout = 2 * time.Second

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

	// TrustProxyHeaders allows reading client IP from X-Forwarded-For / X-Real-IP
	// when running behind a trusted reverse proxy. Default false matches java-tron's
	// req.getRemoteAddr() so untrusted clients cannot spoof their IP.
	TrustProxyHeaders bool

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
		PreemptibleAcquireTimeout: DefaultPreemptibleAcquireTimeout,
		GlobalIPCacheMaxSize:      DefaultGlobalIPCacheMaxSize,
		GlobalIPCacheTTL:          DefaultGlobalIPCacheTTL,
		EndpointIPCacheMaxSize:    DefaultEndpointIPCacheMaxSize,
		EndpointIPCacheTTL:        DefaultEndpointIPCacheTTL,
	}
}

// Validate checks configuration invariants and returns a normalized copy.
func (c Config) normalized() (Config, error) {
	out := c
	if !out.Enabled {
		return out, nil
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
		return Config{}, err
	}
	if err := validatePositiveFloat("global.ip.qps", out.GlobalIPQPS); err != nil {
		return Config{}, err
	}
	if err := validatePositiveFloat("global.api.qps", out.GlobalAPIQPS); err != nil {
		return Config{}, err
	}
	if out.NowFunc == nil {
		out.NowFunc = time.Now
	}
	if out.PreemptibleAcquireTimeout <= 0 {
		out.PreemptibleAcquireTimeout = DefaultPreemptibleAcquireTimeout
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
	return out, nil
}

func validatePositiveFloat(name string, v float64) error {
	if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
		return fmt.Errorf("ratelimit: %s must be a positive finite number, got %v", name, v)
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
// default parameters are used.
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

// strategyParamPattern mirrors java-tron Strategy.parseStrategyParams: `\b([^\s]+)=([^\s]+)\b`
// constrained so key does not swallow '='.
var strategyParamPattern = regexp.MustCompile(`\b([^\s=]+)=([^\s=]+)\b`)

func parseQPSParam(paramString string, defaultQPS float64) float64 {
	if strings.TrimSpace(paramString) == "" {
		return defaultQPS
	}
	val := defaultQPS
	matches := strategyParamPattern.FindAllStringSubmatch(paramString, -1)
	for _, m := range matches {
		if m[1] != "qps" {
			continue
		}
		parsed, err := strconv.ParseFloat(m[2], 64)
		if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) || parsed <= 0 {
			return defaultQPS
		}
		val = parsed
	}
	return val
}

func parsePermitParam(paramString string, defaultPermit int) int {
	if strings.TrimSpace(paramString) == "" {
		return defaultPermit
	}
	val := defaultPermit
	matches := strategyParamPattern.FindAllStringSubmatch(paramString, -1)
	for _, m := range matches {
		if m[1] != "permit" {
			continue
		}
		parsed, err := strconv.Atoi(m[2])
		if err != nil || parsed <= 0 {
			return defaultPermit
		}
		val = parsed
	}
	return val
}
