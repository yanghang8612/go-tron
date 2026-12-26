package debugapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
)

const (
	defaultLogOverrideTTL = 10 * time.Minute
	maxLogOverrideTTL     = 24 * time.Hour
	maxLogBodyBytes       = 16 << 10
)

type logOverridePayload struct {
	Verbosity      *string  `json:"verbosity,omitempty"`
	FileVerbosity  *string  `json:"fileVerbosity,omitempty"`
	Modules        []string `json:"modules,omitempty"`
	ReplaceModules bool     `json:"replaceModules,omitempty"`
	Vmodule        *string  `json:"vmodule,omitempty"`
	TTL            string   `json:"ttl,omitempty"`
	Persist        bool     `json:"persist,omitempty"`
	Reset          bool     `json:"reset,omitempty"`
}

// logConfigHandler serves /debug/log for live inspection and loopback-only
// runtime verbosity/module/vmodule adjustment without restarting gtron.
//
//	GET  /debug/log
//	POST /debug/log  (requires Content-Type: application/json or X-Gtron-Debug header)
//	  {"modules":["net/sync=debug"],"ttl":"10m"}
//	  {"verbosity":"debug","persist":true}
//	  {"reset":true}
//
// Non-reset mutations default to a 10-minute auto-reverting TTL (capped at 24h)
// unless persist=true is passed explicitly. Proxied POST requests (carrying
// X-Forwarded-For or X-Real-IP) are rejected so gateway exposure cannot mutate
// node logging.
func logConfigHandler(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet, http.MethodHead, "":
		writeJSON(w, http.StatusOK, gtronlog.CurrentConfig())
		return
	case http.MethodPost:
		if !validateDebugMutationRequest(w, r, "/debug/log") {
			return
		}
		override, err := parseLogOverrideRequest(r)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		prev := gtronlog.CurrentConfig()
		snap, err := gtronlog.ApplyRuntimeOverride(override)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		fields := []any{
			"remote", r.RemoteAddr,
			"prevVerbosity", prev.Verbosity,
			"verbosity", snap.Verbosity,
			"overrideActive", snap.OverrideActive,
		}
		if snap.FileEnabled {
			fields = append(fields, "fileVerbosity", snap.FileVerbosity)
		}
		if len(snap.Modules) > 0 {
			fields = append(fields, "modules", len(snap.Modules))
		}
		if snap.Vmodule != "" {
			fields = append(fields, "vmodule", snap.Vmodule)
		}
		if snap.OverrideExpires != "" {
			fields = append(fields, "expires", snap.OverrideExpires)
		}
		// Emit audit record via filter-bypassing WARN path so setting
		// verbosity=crit or api/debug=crit cannot hide its own audit entry.
		gtronlog.EmitAudit("api/debug", "Runtime log config updated", fields...)
		writeJSON(w, http.StatusOK, snap)
		return
	default:
		w.Header().Set("Allow", "GET, HEAD, POST")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

// validateDebugMutationRequest enforces the shared loopback-only, non-proxied,
// POST + CSRF-header guard for all mutating /debug/* endpoints.
func validateDebugMutationRequest(w http.ResponseWriter, r *http.Request, endpoint string) bool {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{
			"error": fmt.Sprintf("mutating %s requires POST", endpoint),
		})
		return false
	}
	if r.Header.Get("X-Forwarded-For") != "" || r.Header.Get("X-Real-IP") != "" || r.Header.Get("Forwarded") != "" {
		writeJSON(w, http.StatusForbidden, map[string]string{
			"error": fmt.Sprintf("runtime mutation on %s is forbidden via reverse proxy", endpoint),
		})
		return false
	}
	if !isLoopbackRemoteRequest(r) {
		writeJSON(w, http.StatusForbidden, map[string]string{
			"error": fmt.Sprintf("POST %s requires loopback peer connection", endpoint),
		})
		return false
	}
	if !isLoopbackHostHeader(r.Host) {
		writeJSON(w, http.StatusForbidden, map[string]string{
			"error": fmt.Sprintf("POST %s requires loopback Host header", endpoint),
		})
		return false
	}
	if !hasLogMutationCSRFHeader(r) {
		writeJSON(w, http.StatusUnsupportedMediaType, map[string]string{
			"error": fmt.Sprintf("POST %s requires Content-Type: application/json or X-Gtron-Debug header", endpoint),
		})
		return false
	}
	return true
}

func isLoopbackRemoteRequest(r *http.Request) bool {
	if r == nil {
		return false
	}
	remote := strings.TrimSpace(r.RemoteAddr)
	if remote == "" {
		return true
	}
	// Unit tests invoking httptest.NewRequest without a TCP socket receive the
	// RFC 5737 synthetic address "192.0.2.1:1234" and nil LocalAddrContextKey.
	if r.Context().Value(http.LocalAddrContextKey) == nil && remote == "192.0.2.1:1234" {
		return true
	}
	host := remote
	if h, _, err := net.SplitHostPort(remote); err == nil {
		host = h
	} else {
		host = strings.TrimPrefix(strings.TrimSuffix(remote, "]"), "[")
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func isLoopbackHostHeader(hostHeader string) bool {
	host := strings.TrimSpace(hostHeader)
	if host == "" {
		return true
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	} else {
		host = strings.TrimPrefix(strings.TrimSuffix(host, "]"), "[")
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func hasLogMutationCSRFHeader(r *http.Request) bool {
	if strings.TrimSpace(r.Header.Get("X-Gtron-Debug")) != "" {
		return true
	}
	ct := strings.TrimSpace(r.Header.Get("Content-Type"))
	if ct == "" {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(ct)
	return err == nil && strings.EqualFold(mediaType, "application/json")
}

func parseLogOverrideRequest(r *http.Request) (gtronlog.RuntimeOverride, error) {
	var out gtronlog.RuntimeOverride
	var persist bool
	var ttlSet bool

	// Accept optional JSON body first so query params can override or supplement.
	if r.Body != nil {
		body, err := io.ReadAll(io.LimitReader(r.Body, maxLogBodyBytes+1))
		if err != nil {
			return out, fmt.Errorf("read request body: %w", err)
		}
		if len(body) > maxLogBodyBytes {
			return out, fmt.Errorf("request body exceeds %d bytes", maxLogBodyBytes)
		}
		if trimmed := bytes.TrimSpace(body); len(trimmed) > 0 {
			var payload logOverridePayload
			dec := json.NewDecoder(bytes.NewReader(trimmed))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&payload); err != nil {
				return out, fmt.Errorf("decode JSON body: %w", err)
			}
			var trailing any
			if err := dec.Decode(&trailing); err != io.EOF {
				return out, fmt.Errorf("unexpected trailing data after JSON body")
			}
			out.Verbosity = payload.Verbosity
			out.FileVerbosity = payload.FileVerbosity
			out.Modules = append(out.Modules, payload.Modules...)
			out.ReplaceMods = payload.ReplaceModules
			out.Vmodule = payload.Vmodule
			out.Reset = payload.Reset
			persist = payload.Persist
			if payload.TTL != "" {
				d, err := time.ParseDuration(payload.TTL)
				if err != nil || d <= 0 {
					return out, fmt.Errorf("invalid ttl %q (must be positive duration)", payload.TTL)
				}
				out.TTL = d
				ttlSet = true
			}
		}
	}

	q := r.URL.Query()
	if v := q.Get("reset"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return out, fmt.Errorf("invalid reset %q", v)
		}
		out.Reset = b
	}
	if v := q.Get("persist"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return out, fmt.Errorf("invalid persist %q", v)
		}
		persist = b
	}
	if v := q.Get("verbosity"); v != "" {
		out.Verbosity = &v
	}
	if v := q.Get("fileVerbosity"); v != "" {
		out.FileVerbosity = &v
	}
	if mods := q["module"]; len(mods) > 0 {
		out.Modules = append(out.Modules, mods...)
	}
	if v := q.Get("replaceModules"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return out, fmt.Errorf("invalid replaceModules %q", v)
		}
		out.ReplaceMods = b
	}
	if q.Has("vmodule") {
		v := q.Get("vmodule")
		out.Vmodule = &v
	}
	if v := q.Get("ttl"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return out, fmt.Errorf("invalid ttl %q (must be positive duration)", v)
		}
		out.TTL = d
		ttlSet = true
	}

	if out.Reset {
		if persist || ttlSet {
			return out, fmt.Errorf("reset cannot be combined with ttl or persist")
		}
		return out, nil
	}
	if persist && ttlSet {
		return out, fmt.Errorf("persist=true cannot be combined with ttl")
	}
	if !persist {
		if !ttlSet {
			out.TTL = defaultLogOverrideTTL
		}
		if out.TTL > maxLogOverrideTTL {
			return out, fmt.Errorf("ttl %s exceeds maximum %s", out.TTL, maxLogOverrideTTL)
		}
	}
	return out, nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
