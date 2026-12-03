package debugapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
)

func newDebugLogPost(target string, body *bytes.Buffer) *http.Request {
	fullURL := target
	if strings.HasPrefix(target, "/") {
		fullURL = "http://127.0.0.1:6062" + target
	}
	var req *http.Request
	if body != nil {
		req = httptest.NewRequest(http.MethodPost, fullURL, body)
		req.Header.Set("Content-Type", "application/json")
	} else {
		req = httptest.NewRequest(http.MethodPost, fullURL, nil)
		req.Header.Set("X-Gtron-Debug", "1")
	}
	return req
}

func TestDebugLogEndpoint_QueryJSONSecurityAndTTLReset(t *testing.T) {
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	logPath := filepath.Join(t.TempDir(), "gtron.log")
	if err := gtronlog.SetupWithOptions(gtronlog.SetupOptions{
		Verbosity:      3,
		Format:         "terminal",
		File:           logPath,
		FileFormat:     "json",
		FileVerbosity:  3,
		FileMaxSizeMB:  1,
		FileMaxBackups: 1,
		FileMaxAgeDays: 1,
	}); err != nil {
		t.Fatalf("SetupWithOptions: %v", err)
	}
	t.Cleanup(func() {
		_, _ = gtronlog.ApplyRuntimeOverride(gtronlog.RuntimeOverride{Reset: true})
		_ = gtronlog.Close()
	})

	srv := NewServer("127.0.0.1:0")

	// /debug/pprof/log must NOT be mounted (mutating endpoints stay off /debug/pprof/).
	rec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pprof/log", nil))
	if rec.Code == http.StatusOK && strings.Contains(rec.Body.String(), `"verbosity"`) {
		t.Fatalf("/debug/pprof/log should not serve log config, got %d %s", rec.Code, rec.Body.String())
	}

	// GET returns baseline info.
	rec = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/log", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /debug/log status = %d", rec.Code)
	}
	var snap gtronlog.ConfigSnapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
		t.Fatalf("decode GET response: %v", err)
	}
	if snap.Verbosity != "info" || snap.OverrideActive {
		t.Fatalf("unexpected baseline snapshot: %+v", snap)
	}

	// Reject CSRF-able POST without Content-Type: application/json or X-Gtron-Debug.
	rec = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "http://127.0.0.1:6062/debug/log?verbosity=debug", nil))
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("POST without CSRF header status = %d, want 415", rec.Code)
	}

	// Reject DNS-rebinding non-loopback Host header on POST.
	rebindReq := newDebugLogPost("/debug/log?verbosity=debug", nil)
	rebindReq.Host = "evil.attacker:6062"
	rec = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, rebindReq)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("non-loopback Host POST status = %d, want 403", rec.Code)
	}

	// Reject proxied POST carrying X-Forwarded-For / X-Real-IP.
	proxied := newDebugLogPost("/debug/log?verbosity=debug", nil)
	proxied.Header.Set("X-Forwarded-For", "10.0.0.5")
	rec = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, proxied)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("proxied POST status = %d, want 403", rec.Code)
	}

	// POST with query params & short TTL updates net/sync to debug and reverts.
	rec = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, newDebugLogPost("/debug/log?module=net/sync=debug&ttl=80ms", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /debug/log status = %d body=%s", rec.Code, rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
		t.Fatalf("decode POST response: %v", err)
	}
	if !snap.OverrideActive || snap.Modules["net/sync"] != "debug" {
		t.Fatalf("unexpected override snapshot: %+v", snap)
	}
	time.Sleep(150 * time.Millisecond)
	if gtronlog.CurrentConfig().OverrideActive {
		t.Fatal("override should have reverted after TTL")
	}

	// POST without ttl or persist automatically applies default 10m TTL.
	body := bytes.NewBufferString(`{"verbosity":"warn","modules":["state/snapshots=debug"],"vmodule":"sync.go=debug"}`)
	rec = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, newDebugLogPost("/debug/log", body))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST JSON /debug/log status = %d body=%s", rec.Code, rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
		t.Fatalf("decode JSON response: %v", err)
	}
	if !snap.OverrideActive || snap.OverrideExpires == "" || snap.Verbosity != "warn" || snap.Modules["state/snapshots"] != "debug" || snap.Vmodule != "sync.go=debug" {
		t.Fatalf("unexpected default-TTL snapshot: %+v", snap)
	}

	// Unknown JSON fields are rejected (DisallowUnknownFields).
	rec = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, newDebugLogPost("/debug/log", bytes.NewBufferString(`{"module":["p2p=warn"]}`)))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown JSON field status = %d, want 400", rec.Code)
	}

	// TTL exceeding max (24h) is rejected.
	rec = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, newDebugLogPost("/debug/log?verbosity=debug&ttl=48h", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("excessive TTL status = %d, want 400", rec.Code)
	}

	// Setting verbosity=crit & fileVerbosity=crit & api/debug=crit MUST NOT hide its own audit log.
	critBody := bytes.NewBufferString(`{"verbosity":"crit","fileVerbosity":"crit","modules":["api/debug=crit"],"ttl":"1m"}`)
	rec = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, newDebugLogPost("/debug/log", critBody))
	if rec.Code != http.StatusOK {
		t.Fatalf("crit POST status = %d body=%s", rec.Code, rec.Body.String())
	}
	rawLog, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read audit log file: %v", err)
	}
	if !strings.Contains(string(rawLog), `"verbosity":"crit"`) || !strings.Contains(string(rawLog), `"remote":`) {
		t.Fatalf("audit record was suppressed or missing remote:\n%s", string(rawLog))
	}

	// Reset restores startup baseline.
	rec = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, newDebugLogPost("/debug/log?reset=true", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("reset status = %d body=%s", rec.Code, rec.Body.String())
	}
	if got := gtronlog.CurrentConfig(); got.Verbosity != "info" || got.OverrideActive {
		t.Fatalf("after reset = %+v, want info baseline", got)
	}

	// Reject invalid verbosity.
	rec = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, newDebugLogPost("/debug/log?verbosity=bogus", nil))
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "invalid verbosity") {
		t.Fatalf("expected 400 for invalid verbosity, got %d %s", rec.Code, rec.Body.String())
	}
}
