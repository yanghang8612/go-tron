package jsonrpc

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/tronprotocol/go-tron/core/types"
)

func TestGzipHTTPMiddleware(t *testing.T) {
	largeBody := strings.Repeat(`{"jsonrpc":"2.0","id":1,"result":"abcdef0123456789"}`, 64)
	smallBody := `{"jsonrpc":"2.0","id":1,"result":"0x1"}`

	largeHandler := gzipHTTPMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(largeBody))
	}))
	smallHandler := gzipHTTPMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(smallBody))
	}))
	preEncodedHandler := gzipHTTPMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "br")
		_, _ = w.Write([]byte(largeBody))
	}))

	// 1. Large body with Accept-Encoding: gzip -> compressed.
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	req.Header.Set("Accept-Encoding", "gzip, deflate")
	rec := httptest.NewRecorder()
	largeHandler.ServeHTTP(rec, req)
	if got := rec.Header().Get("Content-Encoding"); got != "gzip" {
		t.Fatalf("Content-Encoding = %q, want gzip", got)
	}
	if got := rec.Header().Get("Vary"); !strings.Contains(got, "Accept-Encoding") {
		t.Fatalf("Vary = %q, want Accept-Encoding", got)
	}
	zr, err := gzip.NewReader(rec.Body)
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	decoded, err := io.ReadAll(zr)
	_ = zr.Close()
	if err != nil {
		t.Fatalf("gzip ReadAll: %v", err)
	}
	if string(decoded) != largeBody {
		t.Fatalf("decompressed mismatch: len=%d want=%d", len(decoded), len(largeBody))
	}

	// 2. Small body (< 1 KiB) stays uncompressed even with Accept-Encoding: gzip.
	reqSmall := httptest.NewRequest(http.MethodPost, "/", nil)
	reqSmall.Header.Set("Accept-Encoding", "gzip")
	recSmall := httptest.NewRecorder()
	smallHandler.ServeHTTP(recSmall, reqSmall)
	if got := recSmall.Header().Get("Content-Encoding"); got != "" {
		t.Fatalf("small body unexpectedly compressed: Content-Encoding=%q", got)
	}
	if recSmall.Body.String() != smallBody {
		t.Fatalf("small body mismatch: %q", recSmall.Body.String())
	}

	// 3. Explicit gzip;q=0 disables compression.
	reqReject := httptest.NewRequest(http.MethodPost, "/", nil)
	reqReject.Header.Set("Accept-Encoding", "gzip;q=0")
	recReject := httptest.NewRecorder()
	largeHandler.ServeHTTP(recReject, reqReject)
	if got := recReject.Header().Get("Content-Encoding"); got != "" {
		t.Fatalf("q=0 unexpectedly compressed: %q", got)
	}
	if recReject.Body.String() != largeBody {
		t.Fatalf("q=0 body mismatch")
	}

	// 4. Pre-encoded response passes through untouched without panic.
	reqPre := httptest.NewRequest(http.MethodPost, "/", nil)
	reqPre.Header.Set("Accept-Encoding", "gzip")
	recPre := httptest.NewRecorder()
	preEncodedHandler.ServeHTTP(recPre, reqPre)
	if got := recPre.Header().Get("Content-Encoding"); got != "br" {
		t.Fatalf("pre-encoded Content-Encoding = %q, want br", got)
	}
	if recPre.Body.String() != largeBody {
		t.Fatalf("pre-encoded body mismatch")
	}
}

type earlyCutoffLogsBackend struct {
	Backend
	seenMaxBytes atomic.Int64
}

func (*earlyCutoffLogsBackend) BlockNumber() uint64                   { return 10 }
func (*earlyCutoffLogsBackend) SolidifiedBlockNum() uint64            { return 10 }
func (*earlyCutoffLogsBackend) SubscribeBlocks(chan<- *types.Block)   {}
func (*earlyCutoffLogsBackend) UnsubscribeBlocks(chan<- *types.Block) {}

func (b *earlyCutoffLogsBackend) GetLogsContext(ctx context.Context, filter LogFilter) ([]*RPCLog, error) {
	b.seenMaxBytes.Store(int64(filter.MaxResponseBytes))
	if filter.MaxResponseBytes > 0 && filter.MaxResponseBytes <= 2048 {
		return nil, ErrResponseTooLarge
	}
	return []*RPCLog{}, nil
}

func TestEthGetLogsPropagatesMaxResponseBytesAndErrorCode(t *testing.T) {
	be := &earlyCutoffLogsBackend{}
	srv := NewServerWithOptions(be, 0, ServerOptions{MaxResponseSize: 1024})
	defer srv.Stop()

	req := httptest.NewRequest(http.MethodPost, "/jsonrpc", strings.NewReader(`{"jsonrpc":"2.0","id":7,"method":"eth_getLogs","params":[{"fromBlock":"0x0","toBlock":"0x0"}]}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if got := be.seenMaxBytes.Load(); got != 1024 {
		t.Fatalf("GetLogsContext MaxResponseBytes = %d, want 1024", got)
	}
	var resp struct {
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response %q: %v", rec.Body.String(), err)
	}
	if resp.Error == nil || resp.Error.Code != -32003 {
		t.Fatalf("expected -32003 response too large error, got %+v", resp.Error)
	}
}
