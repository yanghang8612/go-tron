package tronapi_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/internal/tronapi"
)

func TestV483_HTTPTraceRejectedAndDeployContractUnpairedSurrogateName(t *testing.T) {
	srv := tronapi.NewServer(&stubBackend{}, 0)

	// #7083: TRACE rejected with 405 and Content-Length: 0.
	recTrace := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recTrace, httptest.NewRequest(http.MethodTrace, "/wallet/getnowblock", nil))
	if recTrace.Code != http.StatusMethodNotAllowed {
		t.Fatalf("TRON HTTP TRACE status = %d, want 405", recTrace.Code)
	}
	if recTrace.Header().Get("Content-Length") != "0" || recTrace.Body.Len() != 0 {
		t.Fatalf("TRON HTTP TRACE must have empty body and Content-Length: 0")
	}

	// #7102: /wallet/deploycontract rejects unpaired UTF-16 surrogate in name.
	badBody := `{"owner_address":"410000000000000000000000000000000000000001","bytecode":"60006000f3","fee_limit":100000000,"name":"bad\uD800name"}`
	req := httptest.NewRequest(http.MethodPost, "/wallet/deploycontract", strings.NewReader(badBody))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode deploycontract error response %q: %v", rec.Body.String(), err)
	}
	if out["Error"] != "Invalid name: contains an unpaired surrogate" {
		t.Fatalf("deploycontract unpaired surrogate Error = %#v, want %q",
			out["Error"], "Invalid name: contains an unpaired surrogate")
	}
}
