package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type countedValue struct{ calls *int }

func (c countedValue) MarshalJSON() ([]byte, error) { *c.calls++; return []byte(`"some data"`), nil }

func TestBoundedResponseEncoding(t *testing.T) {
	type result struct {
		A       any             `json:"a"`
		Missing []int           `json:"missing,omitempty"`
		Raw     json.RawMessage `json:"raw"`
	}
	value := result{A: []any{map[string]any{"z": true, "a": []byte{1, 2, 3}}, nil, strings.Repeat("a", 8191) + "界\\<&\n" + strings.Repeat("☃", 7000)}, Raw: json.RawMessage(`{ "key": true }`)}
	want, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	got, err := marshalResponse(value, len(want))
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("exact fit: len %d, want %d: %v", len(got), len(want), err)
	}
	if _, err := marshalResponse(value, len(want)-1); !errors.Is(err, errResponseTooLarge) {
		t.Fatalf("over cap: %v", err)
	}
	calls := 0
	large := make([]countedValue, 10000)
	for i := range large {
		large[i].calls = &calls
	}
	if _, err := marshalResponse(result{A: large}, 32); !errors.Is(err, errResponseTooLarge) || calls > 3 {
		t.Fatalf("marshaled %d elements before %v", calls, err)
	}
}

func TestResponseLimitMetricsAndEarlyErrorIDs(t *testing.T) {
	for _, workers := range []int{1, 3} {
		s := newV483HTTPServer(t)
		s.SetBatchLimits(20, 5)
		s.SetBatchConcurrency(workers, nil)
		beforeOK, beforeFail := successfulRequestGauge.Snapshot().Value(), failedRequestGauge.Snapshot().Value()
		raw := `[{"jsonrpc":"2.0","id":"one","method":"v483_echo","params":["a"]},{"jsonrpc":"2.0","id":"two","method":"v483_echo","params":["b"]}]`
		rec := postRawHTTP(t, s, "application/json", []byte(raw))
		var replies []jsonrpcMessage
		if err := json.Unmarshal(rec.Body.Bytes(), &replies); err != nil || len(replies) != 2 || string(replies[0].Result) != `"a"` || replies[1].Error == nil || replies[1].Error.Code != -32003 {
			t.Fatal(rec.Body.String())
		}
		if successfulRequestGauge.Snapshot().Value() != beforeOK+1 || failedRequestGauge.Snapshot().Value() != beforeFail+1 {
			t.Fatalf("incorrect final metrics with %d workers", workers)
		}
		s.Stop()
	}
	s := newV483HTTPServer(t)
	defer s.Stop()
	s.SetBatchLimits(20, 1)
	rec := postRawHTTP(t, s, "application/json", []byte(`[{"jsonrpc":"2.0","id":1,"method":"v483_echo","params":["a"]},{},{"id":true},{"id":{}},{"id":[]},{"id":1.5},{"jsonrpc":"2.0","method":"v483_echo"}]`))
	var replies []jsonrpcMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &replies); err != nil || len(replies) != 6 {
		t.Fatal(rec.Body.String())
	}
	for i, want := range []string{"1", "null", "null", "null", "null", "1.5"} {
		if string(replies[i].ID) != want || replies[i].Error == nil || replies[i].Error.Code != -32003 {
			t.Fatal(rec.Body.String())
		}
	}
}

func TestHTTPChunkedLimitAndEmptyPost(t *testing.T) {
	s := newV483HTTPServer(t)
	defer s.Stop()
	body := `{"jsonrpc":"2.0","id":1,"method":"v483_echo","params":["ok"]}`
	s.SetHTTPBodyLimit(len(body))
	for _, extra := range []string{"", " ", " more"} {
		r := httptest.NewRequest("POST", "/", strings.NewReader(body+extra))
		r.ContentLength = -1
		r.TransferEncoding = []string{"chunked"}
		r.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, r)
		if extra == "" {
			if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"result":"ok"`) {
				t.Fatal(rec.Body.String())
			}
		} else if rec.Code != 413 || rec.Header().Get("Connection") != "close" || strings.Contains(rec.Body.String(), "result") {
			t.Fatalf("oversized chunked response: %+v", rec)
		}
	}
	for _, raw := range []string{"", " \n\t", "\xef\xbb\xbf "} {
		rec := postRawHTTP(t, s, "application/json", []byte(raw))
		var reply jsonrpcMessage
		if err := json.Unmarshal(rec.Body.Bytes(), &reply); err != nil || string(reply.ID) != "null" || reply.Error == nil || reply.Error.Code != -32700 {
			t.Fatalf("body %q: %s", raw, rec.Body.String())
		}
	}
}

// Hide the timer from ContextRequestTimeout to force the parent deadline
// to win independently of scheduler timing.
type parentDeadline struct{ context.Context }

func (parentDeadline) Deadline() (time.Time, bool) { return time.Time{}, false }

type deadlineService struct{}

func (deadlineService) Wait(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }

func TestHTTPParentDeadlineCompletesEveryCall(t *testing.T) {
	const call = `{"jsonrpc":"2.0","id":1,"method":"deadline_wait"}`
	for _, workers := range []int{1, 3} {
		s := newV483HTTPServer(t)
		if err := s.RegisterName("deadline", deadlineService{}); err != nil {
			t.Fatal(err)
		}
		s.SetBatchConcurrency(workers, nil)
		for _, batch := range []bool{false, true} {
			raw := call
			if batch {
				raw = "[" + call + `,{"jsonrpc":"2.0","id":2,"method":"deadline_wait"}]`
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
			req := httptest.NewRequestWithContext(parentDeadline{ctx}, "POST", "/", strings.NewReader(raw))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			s.ServeHTTP(rec, req)
			cancel()
			data := rec.Body.String()
			count := 2
			if !batch {
				data = "[" + data + "]"
				count = 1
			}
			var replies []jsonrpcMessage
			if err := json.Unmarshal([]byte(data), &replies); err != nil || len(replies) != count {
				t.Fatalf("incomplete timeout response %q", data)
			}
			for i, msg := range replies {
				if msg.Error == nil || msg.Error.Code != -32002 || msg.Error.Message != "request timed out" || string(msg.ID) != []string{"1", "2"}[i] {
					t.Fatalf("unexpected reply %s", data)
				}
			}
		}
		s.Stop()
	}
}

func TestServeCodecBatchLimiterAndDiscardedResults(t *testing.T) {
	s := newV483HTTPServer(t)
	defer s.Stop()
	var charges atomic.Int32
	s.SetBatchItemRateLimiter(func(context.Context) error {
		if charges.Add(1) == 2 {
			return &internalServerError{-32005, "limited"}
		}
		return nil
	})
	c := DialInProc(s)
	defer c.Close()
	var value string
	batch := []BatchElem{{Method: "v483_echo", Args: []any{"discard"}}, {Method: "v483_echo", Args: []any{"keep"}, Result: &value}, {Method: "v483_echo", Args: []any{"limited"}}}
	if err := c.BatchCallContext(t.Context(), batch); err != nil {
		t.Fatal(err)
	}
	if batch[0].Error != nil || batch[1].Error != nil || value != "keep" || batch[2].Error == nil || batch[2].Error.Error() != "limited" || charges.Load() != 2 {
		t.Fatalf("batch %+v, charges %d", batch, charges.Load())
	}
}

type notifyBody struct {
	*strings.Reader
	closed bool
}

func (b *notifyBody) Close() error { b.closed = true; return nil }
func (b *notifyBody) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 200, Body: b}, nil
}
func TestHTTPNotifyDrainsAndMatchesUnsupported(t *testing.T) {
	for _, raw := range []string{"", "ignored"} {
		body := &notifyBody{Reader: strings.NewReader(raw)}
		c, err := DialHTTPWithClient("http://localhost", &http.Client{Transport: body})
		if err != nil {
			t.Fatal(err)
		}
		err = c.Notify(t.Context(), "v483_echo", "hello")
		c.Close()
		if err != nil || !body.closed || body.Len() != 0 {
			t.Fatalf("notify: %v body %+v", err, body)
		}
	}
	for _, code := range []int{-32601, -32001, -32000} {
		if errors.Is(&jsonError{Code: code}, ErrNotificationsUnsupported) != (code != -32000) {
			t.Fatalf("unsupported code %d", code)
		}
	}

}
