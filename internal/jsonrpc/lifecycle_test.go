package jsonrpc

import (
	"bufio"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gorilla/websocket"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestServerLifecycleAdmission(t *testing.T) {
	s := NewServerWithOptions(&noopWSInternalBackend{}, 0, ServerOptions{Addr: "127.0.0.1"})
	defer s.Stop()
	if s.ListenAddr() != "" {
		t.Fatal("unexpected listener before Start")
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	addr := s.ListenAddr()
	if err := s.Start(); err == nil || addr == "" || s.ListenAddr() != addr {
		t.Fatal("duplicate Start replaced the listener")
	}
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			_ = s.ListenAddr()
			if err := s.Start(); err == nil {
				t.Error("duplicate start succeeded")
			}
			if err := s.Stop(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if err := s.Start(); err == nil {
		t.Fatal("restarted stopped server")
	}
}

type pipeHandshake struct {
	*httptest.ResponseRecorder
	conn net.Conn
}

func (p pipeHandshake) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return p.conn, bufio.NewReadWriter(bufio.NewReader(p.conn), bufio.NewWriter(p.conn)), nil
}

func TestShutdownInterruptsHijackedHandshake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewServer(&noopWSInternalBackend{}, 0)
		client, server := net.Pipe()
		defer client.Close()
		defer server.Close()
		r := httptest.NewRequest("GET", "/ws", nil)
		r.Header.Set("Connection", "Upgrade")
		r.Header.Set("Upgrade", "websocket")
		r.Header.Set("Sec-WebSocket-Version", "13")
		r.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
		go s.Handler().ServeHTTP(pipeHandshake{httptest.NewRecorder(), server}, r)
		synctest.Wait()
		if len(s.subMgr.upgrading) != 1 {
			t.Fatal("expected a blocked 101 write")
		}
		before := time.Now()
		if err := s.Stop(); err != nil {
			t.Fatal(err)
		}
		if time.Since(before) != 0 || len(s.subMgr.upgrading) != 0 || s.subMgr.activeConns != 0 {
			t.Fatal("handshake not drained on shutdown")
		}
	})
}

type drainBackend struct {
	noopWSInternalBackend
	entered, release chan struct{}
}

func (b *drainBackend) BlockNumber() uint64 { close(b.entered); <-b.release; return 42 }

func TestShutdownJoinsHTTPHandlers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &drainBackend{entered: make(chan struct{}), release: make(chan struct{})}
		s := NewServer(b, 0)
		r := httptest.NewRequest("POST", "/", strings.NewReader(`{"jsonrpc":"2.0","method":"eth_blockNumber","id":1}`))
		r.Header.Set("Content-Type", "application/json")
		go s.Handler().ServeHTTP(httptest.NewRecorder(), r)
		<-b.entered
		done := make(chan error, 1)
		go func() { done <- s.Stop() }()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("Stop returned before HTTP callback")
		default:
		}
		rec := httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, r)
		if rec.Code != 503 {
			t.Fatalf("admitted after shutdown: %d", rec.Code)
		}
		close(b.release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

// Dial over a synchronous pipe so a client that stops reading deterministically
// stalls the server writer without any TCP socket buffer.
func pipeWebSocket(t *testing.T, s *Server) *websocket.Conn {
	t.Helper()
	c, p := net.Pipe()
	go func() {
		defer p.Close()
		r, err := http.ReadRequest(bufio.NewReader(p))
		if err != nil {
			t.Error(err)
			return
		}
		s.Handler().ServeHTTP(pipeHandshake{httptest.NewRecorder(), p}, r)
	}()
	dialer := websocket.Dialer{NetDialContext: func(context.Context, string, string) (net.Conn, error) { return c, nil }}
	client, _, err := dialer.Dial("ws://example.test/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestWSStrictEnvelopeAndControlDuringLogBurst(t *testing.T) {
	s := NewServer(&noopWSInternalBackend{}, 0)
	defer s.Stop()
	c := pipeWebSocket(t, s)
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	send := func(raw string) {
		t.Helper()
		if err := c.WriteMessage(websocket.TextMessage, []byte(raw)); err != nil {
			t.Fatal(err)
		}
	}
	read := func() map[string]any {
		t.Helper()
		var reply map[string]any
		if err := c.ReadJSON(&reply); err != nil {
			t.Fatal(err)
		}
		return reply
	}
	for _, id := range []string{"null", "true", "{}", "[]", "2.1", "1e3", "9223372036854775808"} {
		send(`{"jsonrpc":"2.0","id":` + id + `,"method":"eth_subscribe","params":["logs"]}`)
		if got := read(); got["error"].(map[string]any)["code"] != float64(-32600) {
			t.Fatal(got)
		}
	}
	send(`{"id":1,"method":"eth_subscribe","params":["logs"]}`)
	if got := read(); got["error"].(map[string]any)["code"] != float64(-32600) {
		t.Fatal(got)
	}
	send(`{"jsonrpc":"2.0","method":"eth_subscribe","params":["logs"]}`)
	send(`{"jsonrpc":"2.0","id":"sub","method":"eth_subscribe","params":["logs"]}`)
	reply := read()
	if reply["id"] != "sub" {
		t.Fatal(reply)
	}
	s.subMgr.mu.RLock()
	count := len(s.subMgr.subs)
	s.subMgr.mu.RUnlock()
	if count != 1 {
		t.Fatalf("unexpected subscriptions: %d", count)
	}
	logs := make([]*RPCLog, 512)
	for i := range logs {
		logs[i] = &RPCLog{LogIndex: hexUint64(uint64(i))}
	}
	s.subMgr.notify(nil, logs, false)
	send(`{"jsonrpc":"2.0","id":-42,"method":"eth_unsubscribe","params":["other"]}`)
	received := 0
	control := false
	for range len(logs) + 1 {
		msg := read()
		if msg["id"] == float64(-42) {
			control = true
			continue
		}
		event := msg["params"].(map[string]any)["result"].(map[string]any)
		if event["logIndex"] != hexUint64(uint64(received)) {
			t.Fatalf("gap at %d: %v", received, msg)
		}
		received++
	}
	if received != len(logs) || !control {
		t.Fatalf("pushes=%d control=%t", received, control)
	}
}

func TestWSOverflowClosesConnection(t *testing.T) {
	s := NewServer(&noopWSInternalBackend{}, 0)
	defer s.Stop()
	s.subMgr.queueSize = 1
	c := pipeWebSocket(t, s)
	defer c.Close()
	if err := c.WriteMessage(websocket.TextMessage, []byte(`{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["logs"]}`)); err != nil {
		t.Fatal(err)
	}
	var reply rpcResponse
	if err := c.ReadJSON(&reply); err != nil || reply.Error != nil {
		t.Fatal(err, reply)
	}
	s.subMgr.notify(nil, []*RPCLog{{}, {}, {}}, false)
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	if _, _, err := c.ReadMessage(); err == nil || strings.Contains(err.Error(), "timeout") {
		t.Fatalf("expected connection close on overflow, got %v", err)
	}
}

func TestFilterIDTTLAndCanonicalMatch(t *testing.T) {
	fm := NewFilterManager(&earlyCutoffLogsBackend{})
	id, err := fm.NewLogFilter(LogFilter{})
	if err != nil {
		t.Fatal(err)
	}
	previous := time.Now().Add(-time.Minute)
	fm.filters[id].lastPoll = previous
	bare := strings.ToUpper(id[2:])
	if _, err := fm.GetFilterLogs(bare); err != nil || !fm.filters[id].lastPoll.Equal(previous) {
		t.Fatalf("getFilterLogs refreshed TTL: %v", err)
	}
	if _, ok := fm.GetFilterChanges("0X" + bare); !ok || !fm.filters[id].lastPoll.After(previous) {
		t.Fatal("poll did not refresh TTL")
	}
	if !fm.UninstallFilter(bare) {
		t.Fatal("bare ID not removed")
	}
	hdr := &corepb.BlockHeaderRaw{Number: 23}
	hdr.ProtoReflect().SetUnknown([]byte{0xf8, 1, 1, 0xf0, 1, 0x82, 0})
	block := types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: hdr}})
	hash := types.CanonicalJavaBlockHash(block)
	if hash == block.Hash() || !compileLogFilter(&LogFilter{BlockHash: &hash}).matchesBlock(block) {
		t.Fatal("compiled filter rejected canonical block")
	}
}

func TestDefaultRequestLimitsAndReplayScheduling(t *testing.T) {
	s := NewServerWithOptions(&noopWSInternalBackend{}, 0, ServerOptions{MaxRequestSize: -1})
	defer s.Stop()
	if s.subMgr.maxReadBytes != DefaultMaxRequestSize {
		t.Fatal(s.subMgr.maxReadBytes)
	}
	req := httptest.NewRequest("POST", "/", strings.NewReader(strings.Repeat(" ", DefaultMaxRequestSize+1)))
	req.ContentLength = -1
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != 413 || rec.Header().Get("Connection") != "close" {
		t.Fatal(rec.Code, rec.Header())
	}
	for _, name := range []string{"debug_traceBlockByNumber", "debug_traceBlockByHash", "debug_traceTransaction", "debug_traceCall", "trace_block", "trace_filter", "trace_replayBlockTransactions", "trace_replayTransaction", "trace_transaction", "trace_call", "trace_callMany"} {
		if isParallelSafeJSONRPCMethod(name) {
			t.Errorf("parallel replay: %s", name)
		}
	}
	if !isParallelSafeJSONRPCMethod("eth_getBalance") || !isParallelSafeJSONRPCMethod("eth_blockNumber") {
		t.Fatal("lightweight parallelism disabled")
	}
}
