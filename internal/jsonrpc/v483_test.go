package jsonrpc_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/internal/jsonrpc"
)

func TestV483_ServerRejectsTraceAndBuildTxUnpairedSurrogateName(t *testing.T) {
	srv := jsonrpc.NewServer(&parityStubBackend{}, 0)
	defer srv.Stop()

	// #7083: HTTP TRACE rejected with 405 and Content-Length: 0.
	recTrace := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recTrace, httptest.NewRequest(http.MethodTrace, "/", nil))
	if recTrace.Code != http.StatusMethodNotAllowed {
		t.Fatalf("JSON-RPC TRACE status = %d, want 405", recTrace.Code)
	}
	if recTrace.Header().Get("Content-Length") != "0" || recTrace.Body.Len() != 0 {
		t.Fatalf("JSON-RPC TRACE body must be empty with Content-Length: 0")
	}

	// #7102: buildTransaction rejects unpaired UTF-16 surrogate in contract name with -32602 "invalid name".
	badBody := `{"jsonrpc":"2.0","id":1,"method":"buildTransaction","params":[{"from":"0x0000000000000000000000000000000000000001","data":"0x60006000f3","name":"bad\uD800name"}]}`
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(badBody))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response %q: %v", rec.Body.String(), err)
	}
	errObj, _ := resp["error"].(map[string]any)
	if errObj == nil || errObj["code"] != float64(-32602) || errObj["message"] != "invalid name" {
		t.Fatalf("unpaired surrogate name response = %#v, want -32602 invalid name", resp)
	}

	// Valid surrogate pair in name must NOT trigger the unpaired-surrogate guard.
	okBody := `{"jsonrpc":"2.0","id":2,"method":"buildTransaction","params":[{"from":"0x0000000000000000000000000000000000000001","data":"0x60006000f3","name":"ok\uD83D\uDE00"}]}`
	reqOK := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(okBody))
	reqOK.Header.Set("Content-Type", "application/json")
	recOK := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recOK, reqOK)
	var respOK map[string]any
	if err := json.Unmarshal(recOK.Body.Bytes(), &respOK); err != nil {
		t.Fatalf("decode valid surrogate response %q: %v", recOK.Body.String(), err)
	}
	if errObjOK, _ := respOK["error"].(map[string]any); errObjOK != nil && errObjOK["message"] == "invalid name" {
		t.Fatalf("valid surrogate pair falsely rejected as invalid name: %#v", respOK)
	}
}
