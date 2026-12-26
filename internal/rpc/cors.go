package rpc

import (
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	defaultCORSAllowMethods   = "GET, POST, OPTIONS"
	defaultCORSAllowHeaders   = "Content-Type, Authorization, Accept, X-Tron-Block-Number, TRON-PRO-API-KEY"
	defaultCORSMaxAge         = "600"
	maxCORSPreflightBodyBytes = 4096
)

// CORSOriginMatcher evaluates HTTP Origin headers against a configured
// allowlist (supporting "*" wildcard or explicit scheme://host[:port] origins).
type CORSOriginMatcher struct {
	enabled  bool
	allowAll bool
	allowed  map[string]struct{}
}

// NewCORSOriginMatcher constructs a matcher from allowedOrigins. When empty or
// containing only blank entries, the returned matcher is disabled.
func NewCORSOriginMatcher(allowedOrigins []string) *CORSOriginMatcher {
	m := &CORSOriginMatcher{}
	for _, raw := range allowedOrigins {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		m.enabled = true
		if s == "*" {
			m.allowAll = true
			continue
		}
		if norm, ok := normalizeCORSOrigin(s); ok {
			if m.allowed == nil {
				m.allowed = make(map[string]struct{})
			}
			m.allowed[norm] = struct{}{}
		}
	}
	return m
}

// Enabled reports whether CORS enforcement is active.
func (m *CORSOriginMatcher) Enabled() bool {
	return m != nil && m.enabled
}

// Allows reports whether origin is permitted and returns the exact
// Access-Control-Allow-Origin header value to emit ("*" for wildcard, or the
// matched origin value). Disallowed or malformed origins return ("", false).
func (m *CORSOriginMatcher) Allows(origin string) (string, bool) {
	if !m.Enabled() || origin == "" || hasUnsafeHeaderChars(origin) {
		return "", false
	}
	if m.allowAll {
		return "*", true
	}
	norm, ok := normalizeCORSOrigin(origin)
	if !ok {
		return "", false
	}
	if _, matched := m.allowed[norm]; matched {
		return origin, true
	}
	return "", false
}

// ApplyHeaders emits Vary: Origin and, if the request carries an allowed Origin,
// Access-Control-Allow-Origin. Safe to invoke on early error responses (e.g. 413).
func (m *CORSOriginMatcher) ApplyHeaders(w http.ResponseWriter, r *http.Request) {
	if !m.Enabled() {
		return
	}
	addVaryHeader(w.Header(), "Origin")
	if origin := r.Header.Get("Origin"); origin != "" {
		if allowHdr, ok := m.Allows(origin); ok {
			w.Header().Set("Access-Control-Allow-Origin", allowHdr)
		}
	}
}

// DrainBoundedOptionsBody drains up to maxCORSPreflightBodyBytes (4 KiB) of
// r.Body so small chunked OPTIONS bodies keep HTTP/1.1 keep-alive connections
// reusable. On overflow or read error it marks Connection: close and, on
// HTTP/1.x, expires the socket read deadline via http.ResponseController so
// Go's post-handler r.Body.Close() aborts immediately instead of draining up
// to 256 KiB or stalling until ReadTimeout.
func DrainBoundedOptionsBody(w http.ResponseWriter, r *http.Request) {
	if r == nil || r.Body == nil || r.Body == http.NoBody {
		return
	}
	if _, err := io.Copy(io.Discard, http.MaxBytesReader(unwrapResponseWriter(w), r.Body, maxCORSPreflightBodyBytes)); err != nil {
		w.Header().Set("Connection", "close")
		if r.ProtoMajor == 1 {
			_ = http.NewResponseController(w).SetReadDeadline(time.Now())
		}
	}
}

func unwrapResponseWriter(w http.ResponseWriter) http.ResponseWriter {
	for {
		u, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return w
		}
		next := u.Unwrap()
		if next == nil || next == w {
			return w
		}
		w = next
	}
}

// NewCORSMiddleware wraps next with safe CORS handling when allowedOrigins is
// non-empty. When allowedOrigins is empty, next is returned unchanged.
func NewCORSMiddleware(allowedOrigins []string, next http.Handler) http.Handler {
	matcher := NewCORSOriginMatcher(allowedOrigins)
	if !matcher.Enabled() {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.RequestURI == "*" {
			next.ServeHTTP(w, r)
			return
		}
		addVaryHeader(w.Header(), "Origin")
		origin := r.Header.Get("Origin")
		if r.Method == http.MethodOptions && origin != "" {
			DrainBoundedOptionsBody(w, r)
			addVaryHeader(w.Header(), "Access-Control-Request-Method")
			addVaryHeader(w.Header(), "Access-Control-Request-Headers")
			allowHdr, ok := matcher.Allows(origin)
			if !ok {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.Header().Set("Access-Control-Allow-Origin", allowHdr)
			w.Header().Set("Access-Control-Allow-Methods", defaultCORSAllowMethods)
			w.Header().Set("Access-Control-Allow-Headers", resolveCORSAllowHeaders(r.Header.Get("Access-Control-Request-Headers")))
			w.Header().Set("Access-Control-Max-Age", defaultCORSMaxAge)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if origin != "" {
			if allowHdr, ok := matcher.Allows(origin); ok {
				w.Header().Set("Access-Control-Allow-Origin", allowHdr)
			}
		}
		next.ServeHTTP(w, r)
	})
}

func normalizeCORSOrigin(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	if s == "" || hasUnsafeHeaderChars(s) {
		return "", false
	}
	for i := 0; i < len(s); i++ {
		if s[i] == ' ' || s[i] == '\t' {
			return "", false
		}
	}
	s = strings.TrimRight(s, "/")
	if s == "" {
		return "", false
	}
	if strings.Contains(s, "://") {
		u, err := url.Parse(s)
		if err != nil || u.Scheme == "" || u.Host == "" || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
			return "", false
		}
		scheme := strings.ToLower(u.Scheme)
		host := strings.ToLower(u.Host)
		switch {
		case scheme == "http" && strings.HasSuffix(host, ":80"):
			host = strings.TrimSuffix(host, ":80")
		case scheme == "https" && strings.HasSuffix(host, ":443"):
			host = strings.TrimSuffix(host, ":443")
		}
		return scheme + "://" + host, true
	}
	return strings.ToLower(s), true
}

func hasUnsafeHeaderChars(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == '\r' || s[i] == '\n' || s[i] == 0 {
			return true
		}
	}
	return false
}

func addVaryHeader(h http.Header, val string) {
	for _, existing := range h.Values("Vary") {
		for _, part := range strings.Split(existing, ",") {
			if strings.EqualFold(strings.TrimSpace(part), val) {
				return
			}
		}
	}
	h.Add("Vary", val)
}

func resolveCORSAllowHeaders(requested string) string {
	trimmed := strings.TrimSpace(requested)
	if trimmed == "" || hasUnsafeHeaderChars(trimmed) {
		return defaultCORSAllowHeaders
	}
	parts := strings.Split(trimmed, ",")
	cleaned := make([]string, 0, len(parts))
	for _, part := range parts {
		tok := strings.TrimSpace(part)
		if tok == "" {
			continue
		}
		if !isHTTPHeaderToken(tok) {
			return defaultCORSAllowHeaders
		}
		cleaned = append(cleaned, tok)
	}
	if len(cleaned) == 0 {
		return defaultCORSAllowHeaders
	}
	return strings.Join(cleaned, ", ")
}

func isHTTPHeaderToken(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
			continue
		}
		switch c {
		case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
			continue
		default:
			return false
		}
	}
	return true
}
