package tronapi

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
)

type simultaneousEOFReader struct {
	data []byte
	done bool
}

func (r *simultaneousEOFReader) Read(p []byte) (int, error) {
	if r.done {
		return 0, io.EOF
	}
	n := copy(p, r.data)
	r.done = true
	return n, io.EOF
}

func (r *simultaneousEOFReader) Close() error { return nil }

type scriptedChunkReader struct {
	chunks [][]byte
	idx    int
}

func (r *scriptedChunkReader) Read(p []byte) (int, error) {
	if r.idx >= len(r.chunks) {
		return 0, io.EOF
	}
	cur := r.chunks[r.idx]
	n := copy(p, cur)
	if n == len(cur) {
		r.idx++
	} else {
		r.chunks[r.idx] = cur[n:]
	}
	return n, nil
}

func (r *scriptedChunkReader) Close() error { return nil }

func TestChunkBoundaryState_SimultaneousEOFAndKeepAliveIsolation(t *testing.T) {
	st := &chunkBoundaryState{}
	body129 := strings.Repeat("a", 129)
	req1 := "POST /wallet/triggerconstantcontract HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n" +
		"2\r\n{}\r\n0\r\n\r\n"
	req2 := "POST /wallet/triggerconstantcontract HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n" +
		"81;ext=1\r\n" + body129 + "\r\n3\r\n   \r\n0\r\nX-Tr: ok\r\n\r\n"

	// Coalesced single observe delivering BOTH requests in one read.
	st.observe([]byte(req1 + req2))

	// Request 1 returns simultaneous (2, io.EOF) without ever reading again to pop chunk 0.
	r1State := st.claimNextRequest()
	if r1State == nil {
		t.Fatal("expected claimed state for request 1")
	}
	r1 := &requestSizeLimitReadCloser{
		rc:       &simultaneousEOFReader{data: []byte("{}")},
		limit:    128,
		tracker:  st,
		reqState: r1State,
	}
	buf := make([]byte, 32*1024)
	n, err := r1.Read(buf)
	if n != 2 || !errors.Is(err, io.EOF) {
		t.Fatalf("req1 simultaneous EOF Read = (%d, %v), want (2, io.EOF)", n, err)
	}
	// Middleware retires request 1 even though its trailing 0-chunk was not popped.
	st.retireRequest(r1State)

	// Request 2 MUST still get exact chunk-1 boundary (129>128, not 132>128 or stale 0-EOF).
	r2State := st.claimNextRequest()
	if r2State == nil {
		t.Fatal("expected claimed state for request 2")
	}
	r2 := &requestSizeLimitReadCloser{
		rc:       &scriptedChunkReader{chunks: [][]byte{[]byte(body129 + "   ")}},
		limit:    128,
		tracker:  st,
		reqState: r2State,
	}
	_, err2 := r2.Read(buf)
	var bm *jettyBadMessageError
	if !errors.As(err2, &bm) || bm.reason != "Request body is too large: 129>128" {
		t.Fatalf("req2 Read err = %v, want 129>128", err2)
	}
	st.retireRequest(r2State)
	if st.desynced {
		t.Fatal("connection tracker must NOT desync on post-limit retirement")
	}
}

func TestChunkBoundaryState_ByteByByteAndRFC7230EmptyLines(t *testing.T) {
	st := &chunkBoundaryState{}
	wire := "\r\n\r\nPOST /wallet/triggerconstantcontract HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n" +
		"5;foo=bar\r\nhello\r\n0;end\r\nX-One: 1\r\n\r\n" +
		"POST /wallet/triggerconstantcontract HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\n\r\ntest" +
		"POST /wallet/triggerconstantcontract HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n" +
		"3\r\nabc\r\n0\r\n\r\n"
	for i := 0; i < len(wire); i++ {
		st.observe([]byte{wire[i]})
	}
	if st.desynced {
		t.Fatal("byte-by-byte observation unexpectedly desynced")
	}
	req1 := st.claimNextRequest()
	req2 := st.claimNextRequest()
	if req1 == nil || req2 == nil {
		t.Fatalf("claimed = (%v, %v), want 2 chunked requests (skipping fixed-length request)", req1, req2)
	}
	if sz, ok, fb := st.popChunkSize(req1); !ok || fb || sz != 5 {
		t.Fatalf("req1 chunk 0 = (%d, %v, %v), want (5, true, false)", sz, ok, fb)
	}
	if sz, ok, fb := st.popChunkSize(req1); !ok || fb || sz != 0 {
		t.Fatalf("req1 chunk 1 = (%d, %v, %v), want (0, true, false)", sz, ok, fb)
	}
	if sz, ok, fb := st.popChunkSize(req2); !ok || fb || sz != 3 {
		t.Fatalf("req2 chunk 0 = (%d, %v, %v), want (3, true, false)", sz, ok, fb)
	}
}

func TestChunkBoundaryState_CRLFJunkDesyncs(t *testing.T) {
	st := &chunkBoundaryState{}
	wire := "POST /wallet/triggerconstantcontract HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n" +
		"2\r\nabXY"
	st.observe([]byte(wire))
	if !st.desynced {
		t.Fatal("expected desync on non-CRLF garbage after chunk data")
	}
	if req := st.claimNextRequest(); req != nil {
		t.Fatalf("expected nil claim after desync, got %+v", req)
	}
}

func TestChunkBoundaryState_PerRequestChunkOverflowDoesNotDesyncNextRequest(t *testing.T) {
	st := &chunkBoundaryState{}
	var b strings.Builder
	b.WriteString("POST /wallet/triggerconstantcontract HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n")
	for i := 0; i < maxObservedChunksPerReq+5; i++ {
		b.WriteString("1\r\na\r\n")
	}
	b.WriteString("0\r\n\r\n")
	b.WriteString("POST /wallet/triggerconstantcontract HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n7\r\n1234567\r\n0\r\n\r\n")
	st.observe([]byte(b.String()))
	if st.desynced {
		t.Fatal("single-request chunk queue overflow must NOT desync the connection")
	}
	req1 := st.claimNextRequest()
	req2 := st.claimNextRequest()
	if req1 == nil || req2 == nil {
		t.Fatalf("expected both req1 and req2 claimed, got (%v, %v)", req1, req2)
	}
	if _, _, fb := st.popChunkSize(req1); !fb {
		t.Fatal("req1 must fall back after chunk queue overflow")
	}
	if sz, ok, fb := st.popChunkSize(req2); !ok || fb || sz != 7 {
		t.Fatalf("req2 after req1 overflow = (%d, %v, %v), want (7, true, false)", sz, ok, fb)
	}
}

func TestServer_ConcurrentRepeatedStartSafe(t *testing.T) {
	srv := NewServerWithOptions(nil, 0, ServerOptions{MaxRequestSize: 128})
	defer func() { _ = srv.Stop() }()

	const workers = 8
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		started int
	)
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			if err := srv.Start(); err == nil {
				mu.Lock()
				started++
				mu.Unlock()
			}
			_ = srv.ListenAddr()
		}()
	}
	wg.Wait()
	if started != 1 {
		t.Fatalf("concurrent Start() succeeded %d times, want exactly 1", started)
	}
	if srv.ListenAddr() == "" {
		t.Fatal("expected non-empty ListenAddr after Start()")
	}
}

func BenchmarkDecodeJavaGB18030(b *testing.B) {
	payload := bytes.Repeat([]byte("{\"owner_address\":\"T\",\"extra_data\":\"abc\xa8\xbf\xfe\x50\x81\x35\xf4\x37\"}"), 64)
	want := bytes.Repeat([]byte("{\"owner_address\":\"T\",\"extra_data\":\"abc\xc7\xb9\xe2\xba\x81\xee\x9f\x87\"}"), 64)
	if got := decodeJavaGB18030(payload); !bytes.Equal(got, want) {
		b.Fatalf("decodeJavaGB18030 mismatch: got %x want %x", got[:64], want[:64])
	}
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out := decodeJavaGB18030(payload)
		if len(out) != len(want) {
			b.Fatalf("decodeJavaGB18030 len = %d, want %d", len(out), len(want))
		}
	}
}
