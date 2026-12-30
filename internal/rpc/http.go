// Copyright 2015 The go-ethereum Authors
// This file is part of the go-ethereum library.
//
// The go-ethereum library is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// The go-ethereum library is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with the go-ethereum library. If not, see <http://www.gnu.org/licenses/>.

package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

const (
	defaultBodyLimit     = 5 * 1024 * 1024
	DefaultHTTPBodyLimit = defaultBodyLimit
	contentType          = "application/json"
)

// https://www.jsonrpc.org/historical/json-rpc-over-http.html#id13
var acceptedContentTypes = []string{contentType, "application/json-rpc", "application/jsonrequest"}

type httpConn struct {
	client    *http.Client
	url       string
	closeOnce sync.Once
	closeCh   chan interface{}
	mu        sync.Mutex // protects headers
	headers   http.Header
	auth      HTTPAuth
}

// httpConn implements ServerCodec, but it is treated specially by Client
// and some methods don't work. The panic() stubs here exist to ensure
// this special treatment is correct.

func (hc *httpConn) writeJSON(context.Context, interface{}, bool) error {
	panic("writeJSON called on httpConn")
}

func (hc *httpConn) peerInfo() PeerInfo {
	panic("peerInfo called on httpConn")
}

func (hc *httpConn) remoteAddr() string {
	return hc.url
}

func (hc *httpConn) readBatch() ([]*jsonrpcMessage, bool, error) {
	<-hc.closeCh
	return nil, false, io.EOF
}

func (hc *httpConn) close() {
	hc.closeOnce.Do(func() { close(hc.closeCh) })
}

func (hc *httpConn) closed() <-chan interface{} {
	return hc.closeCh
}

// HTTPTimeouts represents the configuration params for the HTTP RPC server.
type HTTPTimeouts struct {
	// ReadTimeout is the maximum duration for reading the entire
	// request, including the body.
	//
	// Because ReadTimeout does not let Handlers make per-request
	// decisions on each request body's acceptable deadline or
	// upload rate, most users will prefer to use
	// ReadHeaderTimeout. It is valid to use them both.
	ReadTimeout time.Duration

	// ReadHeaderTimeout is the amount of time allowed to read
	// request headers. The connection's read deadline is reset
	// after reading the headers and the Handler can decide what
	// is considered too slow for the body. If ReadHeaderTimeout
	// is zero, the value of ReadTimeout is used. If both are
	// zero, there is no timeout.
	ReadHeaderTimeout time.Duration

	// WriteTimeout is the maximum duration before timing out
	// writes of the response. It is reset whenever a new
	// request's header is read. Like ReadTimeout, it does not
	// let Handlers make decisions on a per-request basis.
	WriteTimeout time.Duration

	// IdleTimeout is the maximum amount of time to wait for the
	// next request when keep-alives are enabled. If IdleTimeout
	// is zero, the value of ReadTimeout is used. If both are
	// zero, ReadHeaderTimeout is used.
	IdleTimeout time.Duration
}

// DefaultHTTPTimeouts represents the default timeout values used if further
// configuration is not provided.
var DefaultHTTPTimeouts = HTTPTimeouts{
	ReadTimeout:       30 * time.Second,
	ReadHeaderTimeout: 30 * time.Second,
	WriteTimeout:      30 * time.Second,
	IdleTimeout:       120 * time.Second,
}

// DialHTTP creates a new RPC client that connects to an RPC server over HTTP.
func DialHTTP(endpoint string) (*Client, error) {
	return DialHTTPWithClient(endpoint, new(http.Client))
}

// DialHTTPWithClient creates a new RPC client that connects to an RPC server over HTTP
// using the provided HTTP Client.
//
// Deprecated: use DialOptions and the WithHTTPClient option.
func DialHTTPWithClient(endpoint string, client *http.Client) (*Client, error) {
	// Sanity check URL so we don't end up with a client that will fail every request.
	_, err := url.Parse(endpoint)
	if err != nil {
		return nil, err
	}

	var cfg clientConfig
	cfg.httpClient = client
	fn := newClientTransportHTTP(endpoint, &cfg)
	return newClient(context.Background(), &cfg, fn)
}

func newClientTransportHTTP(endpoint string, cfg *clientConfig) reconnectFunc {
	headers := make(http.Header, 2+len(cfg.httpHeaders))
	headers.Set("accept", contentType)
	headers.Set("content-type", contentType)
	for key, values := range cfg.httpHeaders {
		headers[key] = values
	}

	client := cfg.httpClient
	if client == nil {
		client = new(http.Client)
	}

	hc := &httpConn{
		client:  client,
		headers: headers,
		url:     endpoint,
		auth:    cfg.httpAuth,
		closeCh: make(chan interface{}),
	}

	return func(ctx context.Context) (ServerCodec, error) {
		return hc, nil
	}
}

// cleanlyCloseBody avoids sending unnecessary RST_STREAM and PING frames by
// ensuring the whole body is read before being closed.
// See https://blog.cloudflare.com/go-and-enhance-your-calm/#reading-bodies-in-go-can-be-unintuitive
func cleanlyCloseBody(body io.ReadCloser) error {
	io.Copy(io.Discard, body)
	return body.Close()
}

func (c *Client) sendHTTP(ctx context.Context, op *requestOp, msg interface{}) error {
	hc := c.writeConn.(*httpConn)
	respBody, err := hc.doRequest(ctx, msg)
	if err != nil {
		return err
	}
	defer cleanlyCloseBody(respBody)
	if op.resp == nil {
		return nil
	} // HTTP notification, no response to decode

	var resp jsonrpcMessage
	batch := [1]*jsonrpcMessage{&resp}
	if err := json.NewDecoder(respBody).Decode(&resp); err != nil {
		return err
	}
	op.resp <- batch[:]
	return nil
}

func (c *Client) sendBatchHTTP(ctx context.Context, op *requestOp, msgs []*jsonrpcMessage) error {
	hc := c.writeConn.(*httpConn)
	respBody, err := hc.doRequest(ctx, msgs)
	if err != nil {
		return err
	}
	defer cleanlyCloseBody(respBody)

	var respmsgs []*jsonrpcMessage
	if err := json.NewDecoder(respBody).Decode(&respmsgs); err != nil {
		return err
	}
	op.resp <- respmsgs
	return nil
}

func (hc *httpConn) doRequest(ctx context.Context, msg interface{}) (io.ReadCloser, error) {
	body, err := json.Marshal(msg)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, hc.url, io.NopCloser(bytes.NewReader(body)))
	if err != nil {
		return nil, err
	}
	req.ContentLength = int64(len(body))
	req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(body)), nil }

	// set headers
	hc.mu.Lock()
	req.Header = hc.headers.Clone()
	hc.mu.Unlock()
	setHeaders(req.Header, headersFromContext(ctx))

	if hc.auth != nil {
		if err := hc.auth(req.Header); err != nil {
			return nil, err
		}
	}

	// do request
	resp, err := hc.client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var buf bytes.Buffer
		var body []byte
		if _, err := buf.ReadFrom(resp.Body); err == nil {
			body = buf.Bytes()
		}
		cleanlyCloseBody(resp.Body)
		return nil, HTTPError{
			Status:     resp.Status,
			StatusCode: resp.StatusCode,
			Body:       body,
		}
	}
	return resp.Body, nil
}

// httpServerConn turns a HTTP connection into a Conn.
type httpServerConn struct {
	io.Reader
	io.Writer
	r *http.Request
}

func (s *Server) newHTTPServerConn(r *http.Request, w http.ResponseWriter) ServerCodec {
	body := http.MaxBytesReader(w, r.Body, int64(s.httpBodyLimit))
	conn := &httpServerConn{Reader: body, Writer: w, r: r}

	encoder := func(v any, isErrorResponse bool) error {
		if !isErrorResponse {
			return json.NewEncoder(conn).Encode(v)
		}

		// It's an error response and requires special treatment.
		//
		// In case of a timeout error, the response must be written before the HTTP
		// server's write timeout occurs. So we need to flush the response. The
		// Content-Length header also needs to be set to ensure the client knows
		// when it has the full response.
		encdata, err := json.Marshal(v)
		if err != nil {
			return err
		}
		w.Header().Set("content-length", strconv.Itoa(len(encdata)))

		// If this request is wrapped in a handler that might remove Content-Length (such
		// as the automatic gzip we do in package node), we need to ensure the HTTP server
		// doesn't perform chunked encoding. In case WriteTimeout is reached, the chunked
		// encoding might not be finished correctly, and some clients do not like it when
		// the final chunk is missing.
		w.Header().Set("transfer-encoding", "identity")

		_, err = w.Write(encdata)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		return err
	}

	decode := func(v interface{}) error {
		// Mirror java-tron #7103: read the bounded HTTP body, reject malformed
		// UTF-8 and raw NUL bytes before JSON parsing, accept an optional UTF-8
		// BOM, and reject any trailing non-whitespace tokens after the first
		// JSON value with a -32700 parse error.
		raw, err := io.ReadAll(conn)
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			w.Header().Set("Connection", "close")
			http.Error(w, "request entity too large", http.StatusRequestEntityTooLarge)
			return io.EOF // already answered at HTTP level
		}
		if err != nil {
			return err
		}
		if !utf8.Valid(raw) || bytes.IndexByte(raw, 0) >= 0 {
			return errors.New("invalid UTF-8")
		}
		payload := bytes.TrimPrefix(raw, []byte{0xEF, 0xBB, 0xBF})
		if len(bytes.TrimSpace(payload)) == 0 {
			return errors.New("empty JSON body")
		}
		dec := json.NewDecoder(bytes.NewReader(payload))
		dec.UseNumber()
		if err := dec.Decode(v); err != nil {
			return err
		}
		var trailing json.RawMessage
		if err := dec.Decode(&trailing); err != io.EOF {
			return errors.New("trailing content after JSON value")
		}
		return nil
	}

	return NewFuncCodec(conn, encoder, decode)
}

// Close does nothing and always returns nil.
func (t *httpServerConn) Close() error { return nil }

// RemoteAddr returns the peer address of the underlying connection.
func (t *httpServerConn) RemoteAddr() string {
	return t.r.RemoteAddr
}

// SetWriteDeadline does nothing and always returns nil.
func (t *httpServerConn) SetWriteDeadline(time.Time) error { return nil }

// ServeHTTP serves JSON-RPC requests over HTTP.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	entryTime := time.Now()
	// Permit dumb empty requests for remote health-checks (AWS)
	if r.Method == http.MethodGet && r.ContentLength == 0 && r.URL.RawQuery == "" {
		w.WriteHeader(http.StatusOK)
		return
	}
	if code, err := s.validateRequest(r); err != nil {
		if code == http.StatusRequestEntityTooLarge {
			w.Header().Set("Connection", "close")
		}
		http.Error(w, err.Error(), code)
		return
	}

	// Create request-scoped context anchored to HTTP handler entry so slow body
	// uploads cannot extend execution past the server's WriteTimeout.
	connInfo := PeerInfo{Transport: "http", RemoteAddr: r.RemoteAddr}
	connInfo.HTTP.Version = r.Proto
	connInfo.HTTP.Host = r.Host
	connInfo.HTTP.Origin = r.Header.Get("Origin")
	connInfo.HTTP.UserAgent = r.Header.Get("User-Agent")
	ctx, cancel := WithHTTPRequestDeadlineCancel(r.Context(), entryTime)
	defer cancel()
	ctx = context.WithValue(ctx, peerInfoContextKey{}, connInfo)

	// Extract trace context from incoming headers.
	ctx = otel.GetTextMapPropagator().Extract(ctx, propagation.HeaderCarrier(r.Header))

	// All checks passed, create a codec that reads directly from the request body
	// until EOF, writes the response to w, and orders the server to process a
	// single request.
	w.Header().Set("content-type", contentType)
	codec := s.newHTTPServerConn(r, w)
	defer codec.close()
	s.serveSingleRequest(ctx, codec)
}

// validateRequest returns a non-zero response code and error message if the
// request is invalid.
func (s *Server) validateRequest(r *http.Request) (int, error) {
	if r.Method == http.MethodPut || r.Method == http.MethodDelete || r.Method == http.MethodTrace {
		return http.StatusMethodNotAllowed, errors.New("method not allowed")
	}
	if r.ContentLength > int64(s.httpBodyLimit) {
		err := fmt.Errorf("content length too large (%d>%d)", r.ContentLength, s.httpBodyLimit)
		return http.StatusRequestEntityTooLarge, err
	}
	// Allow OPTIONS (regardless of content-type)
	if r.Method == http.MethodOptions {
		return 0, nil
	}
	// Check content-type
	if mt, _, err := mime.ParseMediaType(r.Header.Get("content-type")); err == nil {
		if isAcceptedJSONRPCMediaType(mt) {
			return 0, nil
		}
	}
	// Invalid content-type
	err := fmt.Errorf("invalid content type, only %s is supported", contentType)
	return http.StatusUnsupportedMediaType, err
}

// isAcceptedJSONRPCMediaType mirrors java-tron JsonRpcMediaType (#7085) while
// preserving go-ethereum's legacy application/jsonrequest compatibility.
func isAcceptedJSONRPCMediaType(mt string) bool {
	mt = strings.ToLower(strings.TrimSpace(mt))
	for _, accepted := range acceptedContentTypes {
		if accepted == mt {
			return true
		}
	}
	// RFC 6838 structured syntax suffix: application/<subtype>+json where
	// <subtype> starts with an ASCII alphanumeric and total subtype length <= 127.
	if !strings.HasPrefix(mt, "application/") || !strings.HasSuffix(mt, "+json") {
		return false
	}
	base := mt[len("application/") : len(mt)-len("+json")]
	if len(base) == 0 || len(base) > 122 {
		return false
	}
	c0 := base[0]
	if !((c0 >= 'a' && c0 <= 'z') || (c0 >= '0' && c0 <= '9')) {
		return false
	}
	for i := 1; i < len(base); i++ {
		c := base[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			continue
		}
		switch c {
		case '!', '#', '$', '&', '^', '_', '.', '+', '-':
			continue
		default:
			return false
		}
	}
	return true
}

// NewTraceRejectMiddleware mirrors java-tron HttpService.TraceRejectHandler (#7083):
// rejects HTTP TRACE requests with 405 Method Not Allowed and Content-Length: 0
// before downstream dispatch, and strips TRACE from the Allow response header on
// OPTIONS responses.
func NewTraceRejectMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodTrace {
			w.Header().Set("Content-Length", "0")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if r.Method == http.MethodOptions {
			next.ServeHTTP(&traceAllowFilterResponseWriter{ResponseWriter: w}, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

type traceAllowFilterResponseWriter struct {
	http.ResponseWriter
	wroteHeader bool
}

func (w *traceAllowFilterResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *traceAllowFilterResponseWriter) stripTraceAllow() {
	if w.wroteHeader {
		return
	}
	w.wroteHeader = true
	if allow := w.Header().Get("Allow"); allow != "" {
		filtered := stripTraceFromAllow(allow)
		if filtered == "" {
			w.Header().Del("Allow")
		} else {
			w.Header().Set("Allow", filtered)
		}
	}
}

func (w *traceAllowFilterResponseWriter) WriteHeader(code int) {
	w.stripTraceAllow()
	w.ResponseWriter.WriteHeader(code)
}

func (w *traceAllowFilterResponseWriter) Write(p []byte) (int, error) {
	w.stripTraceAllow()
	return w.ResponseWriter.Write(p)
}

func (w *traceAllowFilterResponseWriter) Flush() {
	w.stripTraceAllow()
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func stripTraceFromAllow(allow string) string {
	parts := strings.Split(allow, ",")
	out := make([]string, 0, len(parts))
	for _, tok := range parts {
		name := strings.TrimSpace(tok)
		if name != "" && !strings.EqualFold(name, http.MethodTrace) {
			out = append(out, name)
		}
	}
	return strings.Join(out, ", ")
}

type httpRequestDeadlineKey struct{}

// executionBudgetFromWriteTimeout computes a continuous, monotonic execution
// budget from an HTTP WriteTimeout by reserving up to 100ms (capped at half
// of WriteTimeout) to flush the JSON timeout error before net/http cuts the
// connection.
func executionBudgetFromWriteTimeout(wt time.Duration) time.Duration {
	reserve := min(100*time.Millisecond, wt/2)
	return wt - reserve
}

// WithHTTPRequestDeadlineCancel anchors an absolute request execution deadline
// derived from the HTTP server's WriteTimeout AND binds a real context deadline
// so ctx.Done() cancels runaway TVM/archive loops when the HTTP budget expires.
func WithHTTPRequestDeadlineCancel(ctx context.Context, now time.Time) (context.Context, context.CancelFunc) {
	if ctx == nil {
		return nil, func() {}
	}
	if entryDeadline, exists := ctx.Value(httpRequestDeadlineKey{}).(time.Time); exists {
		if curDL, ok := ctx.Deadline(); ok && !curDL.After(entryDeadline) {
			return ctx, func() {}
		}
		return context.WithDeadline(ctx, entryDeadline)
	}
	httpSrv, ok := ctx.Value(http.ServerContextKey).(*http.Server)
	if !ok || httpSrv.WriteTimeout <= 0 {
		return ctx, func() {}
	}
	deadline := now.Add(executionBudgetFromWriteTimeout(httpSrv.WriteTimeout))
	ctx = context.WithValue(ctx, httpRequestDeadlineKey{}, deadline)
	return context.WithDeadline(ctx, deadline)
}

// WithHTTPRequestDeadline anchors an absolute request execution deadline derived
// from the HTTP server's WriteTimeout at handler entry (before middleware wait
// or request body decoding). Existing anchored deadlines are preserved.
func WithHTTPRequestDeadline(ctx context.Context, now time.Time) context.Context {
	if ctx == nil {
		return nil
	}
	if _, exists := ctx.Value(httpRequestDeadlineKey{}).(time.Time); exists {
		return ctx
	}
	httpSrv, ok := ctx.Value(http.ServerContextKey).(*http.Server)
	if !ok || httpSrv.WriteTimeout <= 0 {
		return ctx
	}
	deadline := now.Add(executionBudgetFromWriteTimeout(httpSrv.WriteTimeout))
	return context.WithValue(ctx, httpRequestDeadlineKey{}, deadline)
}

// ContextRequestTimeout returns the request timeout derived from the given context.
func ContextRequestTimeout(ctx context.Context) (time.Duration, bool) {
	timeout := time.Duration(math.MaxInt64)
	hasTimeout := false
	setTimeout := func(d time.Duration) {
		if d < timeout {
			timeout = d
			hasTimeout = true
		}
	}

	if deadline, ok := ctx.Deadline(); ok {
		setTimeout(time.Until(deadline))
	}

	if entryDeadline, ok := ctx.Value(httpRequestDeadlineKey{}).(time.Time); ok {
		setTimeout(time.Until(entryDeadline))
		return timeout, hasTimeout
	}

	// If the context is an HTTP request context without an anchored entry
	// deadline, derive the budget from the server's WriteTimeout.
	httpSrv, ok := ctx.Value(http.ServerContextKey).(*http.Server)
	if ok && httpSrv.WriteTimeout > 0 {
		setTimeout(executionBudgetFromWriteTimeout(httpSrv.WriteTimeout))
	}

	return timeout, hasTimeout
}
