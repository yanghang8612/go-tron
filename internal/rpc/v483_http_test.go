package rpc

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

type v483TestService struct{}

func (*v483TestService) Echo(s string) string { return s }

func newV483HTTPServer(t *testing.T) *Server {
	t.Helper()
	s := NewServer()
	if err := s.RegisterName("v483", new(v483TestService)); err != nil {
		t.Fatalf("RegisterName: %v", err)
	}
	return s
}

func postRawHTTP(t *testing.T, h http.Handler, contentType string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body))
	req.Header.Set("Content-Type", contentType)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestV483_TraceRejectMiddleware(t *testing.T) {
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodOptions {
			w.Header().Set("Allow", "GET, POST, TRACE, OPTIONS")
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	h := NewTraceRejectMiddleware(inner)

	reqTrace := httptest.NewRequest(http.MethodTrace, "/wallet/getnowblock", nil)
	recTrace := httptest.NewRecorder()
	h.ServeHTTP(recTrace, reqTrace)
	if recTrace.Code != http.StatusMethodNotAllowed {
		t.Fatalf("TRACE status = %d, want 405", recTrace.Code)
	}
	if recTrace.Header().Get("Content-Length") != "0" || recTrace.Body.Len() != 0 {
		t.Fatalf("TRACE response must be empty with Content-Length: 0, got cl=%q body=%q",
			recTrace.Header().Get("Content-Length"), recTrace.Body.String())
	}

	reqOpt := httptest.NewRequest(http.MethodOptions, "/", nil)
	recOpt := httptest.NewRecorder()
	h.ServeHTTP(recOpt, reqOpt)
	if got := recOpt.Header().Get("Allow"); got != "GET, POST, OPTIONS" {
		t.Fatalf("OPTIONS Allow = %q, want %q", got, "GET, POST, OPTIONS")
	}

	// Direct rpc.Server.ServeHTTP also rejects TRACE with 405.
	srv := newV483HTTPServer(t)
	recSrvTrace := httptest.NewRecorder()
	srv.ServeHTTP(recSrvTrace, httptest.NewRequest(http.MethodTrace, "/", nil))
	if recSrvTrace.Code != http.StatusMethodNotAllowed {
		t.Fatalf("rpc.Server TRACE status = %d, want 405", recSrvTrace.Code)
	}
}

func TestV483_HTTPUTF8NulAndTrailingTokens(t *testing.T) {
	srv := newV483HTTPServer(t)

	// Invalid UTF-8, raw NUL byte, and trailing tokens must return -32700 with id: null.
	badBodies := []struct {
		name string
		body []byte
	}{
		{"invalid_utf8_ff", []byte("{\"jsonrpc\":\"2.0\",\"method\":\"v483_echo\",\"params\":[\"\xff\"],\"id\":1}")},
		{"utf16_bom", []byte{0xFF, 0xFE, '{', 0x00, '}', 0x00}},
		{"raw_nul_byte", []byte("{\"jsonrpc\":\"2.0\",\"method\":\"v483_echo\",\"params\":[\"a\x00b\"],\"id\":1}")},
		{"trailing_object", []byte(`{"jsonrpc":"2.0","method":"v483_echo","params":["ok"],"id":1} {"jsonrpc":"2.0","method":"v483_echo","params":["two"],"id":2}`)},
		{"trailing_brace", []byte(`{"jsonrpc":"2.0","method":"v483_echo","params":["ok"],"id":1}}`)},
	}
	for _, tc := range badBodies {
		rec := postRawHTTP(t, srv, "application/json", tc.body)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: HTTP status = %d, want 200", tc.name, rec.Code)
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("%s: decode response %q: %v", tc.name, rec.Body.String(), err)
		}
		if resp["id"] != nil {
			t.Fatalf("%s: id = %#v, want nil", tc.name, resp["id"])
		}
		errObj, _ := resp["error"].(map[string]any)
		if errObj == nil || errObj["code"] != float64(-32700) {
			t.Fatalf("%s: error = %#v, want code -32700", tc.name, resp["error"])
		}
	}

	// Valid UTF-8 BOM, escaped \u0000, and trailing whitespace must succeed.
	validBodies := []struct {
		name string
		body []byte
		want string
	}{
		{"utf8_bom", append([]byte{0xEF, 0xBB, 0xBF}, []byte(`{"jsonrpc":"2.0","method":"v483_echo","params":["hello"],"id":1}`)...), "hello"},
		{"escaped_nul", []byte(`{"jsonrpc":"2.0","method":"v483_echo","params":["a\u0000b"],"id":2}   ` + "\n\t"), "a\x00b"},
	}
	for _, tc := range validBodies {
		rec := postRawHTTP(t, srv, "application/json", tc.body)
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("%s: decode response %q: %v", tc.name, rec.Body.String(), err)
		}
		if resp["error"] != nil || resp["result"] != tc.want {
			t.Fatalf("%s: resp = %#v, want result %q", tc.name, resp, tc.want)
		}
	}
}

func TestV483_HTTPRequestIDAndMediaTypeValidation(t *testing.T) {
	srv := newV483HTTPServer(t)

	// Explicit id: null and boolean -> -32600 with id: null; non-int64 numeric IDs
	// (float, scientific, >int64) -> -32600 echoing the numeric ID with Java's exact message.
	badNullIDs := []string{
		`{"jsonrpc":"2.0","method":"v483_echo","params":["x"],"id":null}`,
		`{"jsonrpc":"2.0","method":"v483_echo","params":["x"],"id":true}`,
	}
	for _, raw := range badNullIDs {
		rec := postRawHTTP(t, srv, "application/json", []byte(raw))
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("raw=%s decode %q: %v", raw, rec.Body.String(), err)
		}
		if resp["id"] != nil {
			t.Fatalf("raw=%s: id = %#v, want nil", raw, resp["id"])
		}
		errObj, _ := resp["error"].(map[string]any)
		if errObj == nil || errObj["code"] != float64(-32600) {
			t.Fatalf("raw=%s: error = %#v, want code -32600", raw, resp["error"])
		}
	}
	badNumericIDs := []string{
		`{"jsonrpc":"2.0","method":"v483_echo","params":["x"],"id":1.5}`,
		`{"jsonrpc":"2.0","method":"v483_echo","params":["x"],"id":1e2}`,
		`{"jsonrpc":"2.0","method":"v483_echo","params":["x"],"id":9223372036854775808}`,
	}
	for _, raw := range badNumericIDs {
		rec := postRawHTTP(t, srv, "application/json", []byte(raw))
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("raw=%s decode %q: %v", raw, rec.Body.String(), err)
		}
		if resp["id"] == nil {
			t.Fatalf("raw=%s: expected numeric id echo, got nil", raw)
		}
		errObj, _ := resp["error"].(map[string]any)
		if errObj == nil || errObj["code"] != float64(-32600) {
			t.Fatalf("raw=%s: error = %#v, want code -32600", raw, resp["error"])
		}
	}

	// Valid string and signed 64-bit integer IDs succeed, including RFC 6838 +json media type.
	rec := postRawHTTP(t, srv, "application/vnd.tron+json", []byte(`{"jsonrpc":"2.0","method":"v483_echo","params":["ok"],"id":9223372036854775807}`))
	if rec.Code != http.StatusOK {
		t.Fatalf("application/vnd.tron+json status = %d, want 200", rec.Code)
	}
	var okResp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &okResp); err != nil {
		t.Fatalf("decode okResp: %v", err)
	}
	if okResp["result"] != "ok" {
		t.Fatalf("result = %#v, want ok", okResp["result"])
	}

	// Invalid +json media type rejected with 415.
	recBadCT := postRawHTTP(t, srv, "application/+json", []byte(`{"jsonrpc":"2.0","method":"v483_echo","params":["ok"],"id":1}`))
	if recBadCT.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("application/+json status = %d, want 415", recBadCT.Code)
	}
}
