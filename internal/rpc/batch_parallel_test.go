package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type parallelBatchTestService struct {
	active     atomic.Int32
	maxActive  atomic.Int32
	batchSeen  atomic.Int32
	writeOrder atomic.Int32
}

type parallelBatchCtxKey struct{}

func (s *parallelBatchTestService) SlowRead(ctx context.Context, id int) (int, error) {
	if ctx.Value(parallelBatchCtxKey{}) != nil {
		s.batchSeen.Add(1)
	}
	cur := s.active.Add(1)
	for {
		prev := s.maxActive.Load()
		if cur <= prev || s.maxActive.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer s.active.Add(-1)
	select {
	case <-time.After(35 * time.Millisecond):
		return id * 10, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (s *parallelBatchTestService) SerialWrite(ctx context.Context, id int) (int, error) {
	// Must run strictly sequentially when batch contains a non-parallel-safe method.
	if s.active.Add(1) > 1 {
		s.active.Add(-1)
		return 0, errors.New("concurrent execution detected in serial batch")
	}
	time.Sleep(10 * time.Millisecond)
	seq := s.writeOrder.Add(1)
	s.active.Add(-1)
	return int(seq)*100 + id, nil
}

func TestServerBatchParallelExecutionOrderContextAndLimits(t *testing.T) {
	svc := &parallelBatchTestService{}
	srv := NewServer()
	defer srv.Stop()
	if err := srv.RegisterName("par", svc); err != nil {
		t.Fatal(err)
	}
	srv.SetBatchConcurrency(4, func(method string) bool {
		return method == "par_slowRead"
	})
	var closed atomic.Int32
	srv.SetBatchContextWrapper(func(ctx context.Context) (context.Context, func()) {
		return context.WithValue(ctx, parallelBatchCtxKey{}, true), func() {
			closed.Add(1)
		}
	})

	client := DialInProc(srv)
	defer client.Close()

	// 1. 8 parallel-safe slow calls with concurrency=4 must overlap and preserve order.
	batch := make([]BatchElem, 8)
	out := make([]int, 8)
	for i := range batch {
		batch[i] = BatchElem{
			Method: "par_slowRead",
			Args:   []any{i + 1},
			Result: &out[i],
		}
	}
	if err := client.BatchCall(batch); err != nil {
		t.Fatalf("BatchCall: %v", err)
	}
	for i, elem := range batch {
		if elem.Error != nil {
			t.Fatalf("elem %d error: %v", i, elem.Error)
		}
		if out[i] != (i+1)*10 {
			t.Fatalf("elem %d result = %d, want %d", i, out[i], (i+1)*10)
		}
	}
	if svc.maxActive.Load() < 2 {
		t.Fatalf("expected parallel execution (maxActive >= 2), got %d", svc.maxActive.Load())
	}
	if svc.batchSeen.Load() != 8 {
		t.Fatalf("expected batch context seen by all 8 items, got %d", svc.batchSeen.Load())
	}
	if closed.Load() != 1 {
		t.Fatalf("expected batch context cleanup called once, got %d", closed.Load())
	}

	// 2. Mixed batch with a non-parallel-safe method falls back to strict sequential order.
	mixed := []BatchElem{
		{Method: "par_serialWrite", Args: []any{1}, Result: new(int)},
		{Method: "par_slowRead", Args: []any{2}, Result: new(int)},
		{Method: "par_serialWrite", Args: []any{3}, Result: new(int)},
	}
	if err := client.BatchCall(mixed); err != nil {
		t.Fatalf("mixed BatchCall: %v", err)
	}
	for i, elem := range mixed {
		if elem.Error != nil {
			t.Fatalf("mixed elem %d error: %v", i, elem.Error)
		}
	}
	if got := *mixed[0].Result.(*int); got != 101 {
		t.Fatalf("mixed[0] = %d, want 101", got)
	}
	if got := *mixed[2].Result.(*int); got != 203 {
		t.Fatalf("mixed[2] = %d, want 203", got)
	}
}

func TestServerBatchParallelResponseSizeLimit(t *testing.T) {
	srv := newTestServer()
	defer srv.Stop()
	srv.SetBatchLimits(100, 60)
	srv.SetBatchConcurrency(4, func(method string) bool { return method == "test_echo" })

	client := DialInProc(srv)
	defer client.Close()

	var batch []BatchElem
	for i := 0; i < 5; i++ {
		batch = append(batch, BatchElem{
			Method: "test_echo",
			Args:   []any{"x", 1},
			Result: new(echoResult),
		})
	}
	if err := client.BatchCall(batch); err != nil {
		t.Fatalf("BatchCall: %v", err)
	}
	for i := range batch {
		// Each echoResult is 34 bytes; under limit 60 only item 0 fits (34 <= 60).
		if i < 1 {
			if batch[i].Error != nil {
				t.Fatalf("batch elem %d unexpected error: %v", i, batch[i].Error)
			}
			continue
		}
		re, ok := batch[i].Error.(Error)
		if !ok || re.ErrorCode() != errcodeResponseTooLarge {
			t.Fatalf("batch elem %d error = %v, want code %d", i, batch[i].Error, errcodeResponseTooLarge)
		}
	}
}

type windowThrottleService struct {
	invoked     atomic.Int32
	slow0Done   chan struct{}
	item1Done   chan struct{}
	item1Once   sync.Once
	payloadSize int
}

func (s *windowThrottleService) Read(ctx context.Context, i int) (string, error) {
	s.invoked.Add(1)
	if i == 0 {
		select {
		case <-s.slow0Done:
		case <-time.After(80 * time.Millisecond):
		case <-ctx.Done():
			return "", ctx.Err()
		}
	} else if i == 1 {
		s.item1Once.Do(func() { close(s.item1Done) })
	}
	return strings.Repeat("a", s.payloadSize), nil
}

func TestServerBatchParallelSlidingWindowAndSerialParity(t *testing.T) {
	run := func(workers int) (invoked int32, rateCalls int32, results []string, codes []int) {
		svc := &windowThrottleService{
			slow0Done:   make(chan struct{}),
			item1Done:   make(chan struct{}),
			payloadSize: 80, // 82 JSON bytes per item
		}
		srv := NewServer()
		defer srv.Stop()
		if err := srv.RegisterName("win", svc); err != nil {
			t.Fatal(err)
		}
		srv.SetBatchLimits(100, 100)
		srv.SetBatchConcurrency(workers, func(string) bool { return true })
		var rlCount atomic.Int32
		srv.SetBatchItemRateLimiter(func(ctx context.Context) error {
			rlCount.Add(1)
			return nil
		})

		client := DialInProc(srv)
		defer client.Close()

		batch := make([]BatchElem, 20)
		out := make([]string, 20)
		for i := range batch {
			batch[i] = BatchElem{Method: "win_read", Args: []any{i}, Result: &out[i]}
		}
		if err := client.BatchCall(batch); err != nil {
			t.Fatalf("workers=%d BatchCall: %v", workers, err)
		}
		codes = make([]int, len(batch))
		for i, elem := range batch {
			if elem.Error != nil {
				re, ok := elem.Error.(Error)
				if !ok {
					t.Fatalf("workers=%d elem %d non-RPC error: %v", workers, i, elem.Error)
				}
				codes[i] = re.ErrorCode()
			}
		}
		return svc.invoked.Load(), rlCount.Load(), out, codes
	}

	serialInvoked, serialRL, serialRes, serialCodes := run(1)
	parInvoked, parRL, parRes, parCodes := run(2)

	if serialInvoked != 2 {
		t.Fatalf("serial invoked = %d, want 2", serialInvoked)
	}
	if parInvoked > 2 {
		t.Fatalf("parallel (workers=2) invoked = %d, want <= 2 (sliding window must not drain trailing calls while item 0 is slow)", parInvoked)
	}
	if parRL > 1 {
		t.Fatalf("parallel (workers=2) rate limiter calls = %d, want <= 1 (serial=%d)", parRL, serialRL)
	}
	for i := range serialCodes {
		if parCodes[i] != serialCodes[i] {
			t.Fatalf("elem %d error code = %d, want serial parity %d", i, parCodes[i], serialCodes[i])
		}
		if parRes[i] != serialRes[i] {
			t.Fatalf("elem %d result mismatch vs serial", i)
		}
	}
}

type earlyCutoffService struct {
	invoked        atomic.Int32
	item3Started   chan struct{}
	item3Canceled  chan struct{}
	item3StartOnce sync.Once
	item3CancOnce  sync.Once
}

func (s *earlyCutoffService) Call(ctx context.Context, i int) (string, error) {
	s.invoked.Add(1)
	switch i {
	case 0:
		// Wait until item 3 is canceled by the early lower-bound cutoff triggered
		// by items 1 and 2 completing, proving cancellation occurs BEFORE item 0 finishes.
		select {
		case <-s.item3Canceled:
			return strings.Repeat("0", 10), nil // 12 JSON bytes
		case <-time.After(2 * time.Second):
			return "", errors.New("timed out waiting for early cutoff cancellation of item 3")
		case <-ctx.Done():
			return "", ctx.Err()
		}
	case 1, 2:
		// Wait until item 3 has started so we specifically exercise canceling an in-flight item.
		select {
		case <-s.item3Started:
		case <-time.After(2 * time.Second):
			return "", errors.New("timed out waiting for item 3 to start")
		case <-ctx.Done():
			return "", ctx.Err()
		}
		return strings.Repeat("b", 60), nil // 62 JSON bytes; items 1+2 = 124 > 100
	case 3:
		s.item3StartOnce.Do(func() { close(s.item3Started) })
		select {
		case <-ctx.Done():
			s.item3CancOnce.Do(func() { close(s.item3Canceled) })
			return "", ctx.Err()
		case <-time.After(2 * time.Second):
			return strings.Repeat("d", 60), nil
		}
	default:
		return strings.Repeat("z", 60), nil
	}
}

func TestServerBatchParallelEarlyCutoffCancelsTrailingInFlightItems(t *testing.T) {
	svc := &earlyCutoffService{
		item3Started:  make(chan struct{}),
		item3Canceled: make(chan struct{}),
	}
	srv := NewServer()
	defer srv.Stop()
	if err := srv.RegisterName("cut", svc); err != nil {
		t.Fatal(err)
	}
	srv.SetBatchLimits(100, 100)
	srv.SetBatchConcurrency(4, func(string) bool { return true })

	client := DialInProc(srv)
	defer client.Close()

	batch := make([]BatchElem, 10)
	out := make([]string, 10)
	for i := range batch {
		batch[i] = BatchElem{Method: "cut_call", Args: []any{i}, Result: &out[i]}
	}
	if err := client.BatchCall(batch); err != nil {
		t.Fatalf("BatchCall: %v", err)
	}
	// Items 0 (12B) + 1 (62B) = 74B <= 100B succeed; item 2 (62B -> 136B > 100B) and 3..9 fail with -32003.
	for i := range batch {
		if i < 2 {
			if batch[i].Error != nil {
				t.Fatalf("elem %d unexpected error: %v", i, batch[i].Error)
			}
			continue
		}
		re, ok := batch[i].Error.(Error)
		if !ok || re.ErrorCode() != errcodeResponseTooLarge {
			t.Fatalf("elem %d error = %v, want code %d", i, batch[i].Error, errcodeResponseTooLarge)
		}
	}
	if got := svc.invoked.Load(); got != 4 {
		t.Fatalf("invoked = %d, want 4 (items 4..9 must never dispatch after early cutoff)", got)
	}
}

type cancelParkedService struct {
	item0Started chan struct{}
	item0Once    sync.Once
	trailingDone atomic.Int32
	allFastDone  chan struct{}
	fastDoneOnce sync.Once
	invoked      atomic.Int32
}

func (s *cancelParkedService) Call(ctx context.Context, i int) (string, error) {
	s.invoked.Add(1)
	if i == 0 {
		s.item0Once.Do(func() { close(s.item0Started) })
		<-ctx.Done()
		return "", ctx.Err()
	}
	if s.trailingDone.Add(1) == 3 {
		s.fastDoneOnce.Do(func() { close(s.allFastDone) })
	}
	return "ok", nil
}

func TestServerBatchParallelContextCancelWakesParkedWorkers(t *testing.T) {
	svc := &cancelParkedService{
		item0Started: make(chan struct{}),
		allFastDone:  make(chan struct{}),
	}
	srv := NewServer()
	defer srv.Stop()
	if err := srv.RegisterName("park", svc); err != nil {
		t.Fatal(err)
	}
	srv.SetBatchLimits(100, 1024)
	srv.SetBatchConcurrency(4, func(string) bool { return true })

	// Build a 20-item JSON-RPC batch request. With workers=4 and batchResponseMaxSize>0,
	// window=4: worker 0 blocks on item 0, workers 1..3 finish items 1..3 quickly and park
	// on cond.Wait(). Canceling the request context must wake all parked workers cleanly.
	type rpcReq struct {
		JSONRPC string `json:"jsonrpc"`
		ID      int    `json:"id"`
		Method  string `json:"method"`
		Params  []int  `json:"params"`
	}
	reqs := make([]rpcReq, 20)
	for i := range reqs {
		reqs[i] = rpcReq{JSONRPC: "2.0", ID: i + 1, Method: "park_call", Params: []int{i}}
	}
	payload, err := json.Marshal(reqs)
	if err != nil {
		t.Fatal(err)
	}

	reqCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(string(payload))).WithContext(reqCtx)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.ServeHTTP(rec, req)
	}()

	select {
	case <-svc.item0Started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for item 0 to start")
	}
	select {
	case <-svc.allFastDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for items 1..3 to finish and park")
	}
	// Brief yield so workers 1..3 enter cond.Wait() before cancel.
	time.Sleep(15 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("ServeHTTP did not exit promptly after context cancellation (possible parked worker deadlock)")
	}
	if got := svc.invoked.Load(); got != 4 {
		t.Fatalf("invoked = %d, want 4 (window bound must prevent dispatching items 4..19)", got)
	}
}

func TestServerBatchParallelFastBatchStaysConcurrentWithSizeLimit(t *testing.T) {
	svc := &parallelBatchTestService{}
	srv := NewServer()
	defer srv.Stop()
	if err := srv.RegisterName("par", svc); err != nil {
		t.Fatal(err)
	}
	srv.SetBatchLimits(100, 1024*1024)
	srv.SetBatchConcurrency(4, func(method string) bool { return method == "par_slowRead" })

	client := DialInProc(srv)
	defer client.Close()

	batch := make([]BatchElem, 12)
	out := make([]int, 12)
	for i := range batch {
		batch[i] = BatchElem{Method: "par_slowRead", Args: []any{i + 1}, Result: &out[i]}
	}
	if err := client.BatchCall(batch); err != nil {
		t.Fatalf("BatchCall: %v", err)
	}
	for i, elem := range batch {
		if elem.Error != nil {
			t.Fatalf("elem %d error: %v", i, elem.Error)
		}
		if out[i] != (i+1)*10 {
			t.Fatalf("elem %d result = %d, want %d", i, out[i], (i+1)*10)
		}
	}
	if got := svc.maxActive.Load(); got < 3 {
		t.Fatalf("expected concurrent worker saturation (maxActive >= 3), got %d", got)
	}
}

type oversizedBatchService struct {
	delayItem0 time.Duration
}

func (s *oversizedBatchService) Blob(ctx context.Context, size int) (string, error) {
	if size == 0 && s.delayItem0 > 0 {
		select {
		case <-time.After(s.delayItem0):
		case <-ctx.Done():
			return "", ctx.Err()
		}
		return "ok", nil
	}
	return strings.Repeat("A", size), nil
}

func TestServerBatchResponseSizeLimitEnforcedBeforePush(t *testing.T) {
	t.Run("single_element_batch_oversized_never_transmitted", func(t *testing.T) {
		svc := &oversizedBatchService{}
		srv := NewServer()
		defer srv.Stop()
		if err := srv.RegisterName("big", svc); err != nil {
			t.Fatal(err)
		}
		srv.SetBatchLimits(100, 1024)

		reqBody := `[{"jsonrpc":"2.0","id":1,"method":"big_blob","params":[65536]}]`
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(reqBody))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)

		if rec.Body.Len() > 1024 {
			t.Fatalf("oversized 1-element batch leaked payload: body len=%d > 1024", rec.Body.Len())
		}
		var resp []struct {
			ID     int             `json:"id"`
			Result json.RawMessage `json:"result"`
			Error  *struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal response %q: %v", rec.Body.String(), err)
		}
		if len(resp) != 1 || resp[0].Error == nil || resp[0].Error.Code != errcodeResponseTooLarge {
			t.Fatalf("expected 1-element -32003 error, got %+v", resp)
		}
		if len(resp[0].Result) != 0 {
			t.Fatalf("expected empty result on error item, got %s", resp[0].Result)
		}
	})

	t.Run("two_item_serial_item1_exceeds", func(t *testing.T) {
		svc := &oversizedBatchService{}
		srv := NewServer()
		defer srv.Stop()
		if err := srv.RegisterName("big", svc); err != nil {
			t.Fatal(err)
		}
		srv.SetBatchLimits(100, 128)

		reqBody := `[{"jsonrpc":"2.0","id":1,"method":"big_blob","params":[50]},{"jsonrpc":"2.0","id":2,"method":"big_blob","params":[8192]}]`
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(reqBody))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)

		if rec.Body.Len() > 512 {
			t.Fatalf("oversized item 1 leaked payload: body len=%d", rec.Body.Len())
		}
		var resp []struct {
			ID     int    `json:"id"`
			Result string `json:"result"`
			Error  *struct {
				Code int `json:"code"`
			} `json:"error"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal response %q: %v", rec.Body.String(), err)
		}
		if len(resp) != 2 {
			t.Fatalf("len(resp) = %d, want 2", len(resp))
		}
		if resp[0].Error != nil || len(resp[0].Result) != 50 {
			t.Fatalf("item 0 expected 50B success, got err=%v len=%d", resp[0].Error, len(resp[0].Result))
		}
		if resp[1].Error == nil || resp[1].Error.Code != errcodeResponseTooLarge || resp[1].Result != "" {
			t.Fatalf("item 1 expected -32003 error with no payload, got %+v", resp[1])
		}
	})

	t.Run("parallel_item0_exceeds", func(t *testing.T) {
		svc := &oversizedBatchService{}
		srv := NewServer()
		defer srv.Stop()
		if err := srv.RegisterName("big", svc); err != nil {
			t.Fatal(err)
		}
		srv.SetBatchLimits(100, 128)
		srv.SetBatchConcurrency(4, func(string) bool { return true })

		reqBody := `[{"jsonrpc":"2.0","id":1,"method":"big_blob","params":[8192]},{"jsonrpc":"2.0","id":2,"method":"big_blob","params":[10]}]`
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(reqBody))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)

		if rec.Body.Len() > 512 {
			t.Fatalf("oversized parallel item 0 leaked payload: body len=%d", rec.Body.Len())
		}
		var resp []struct {
			ID     int    `json:"id"`
			Result string `json:"result"`
			Error  *struct {
				Code int `json:"code"`
			} `json:"error"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal response %q: %v", rec.Body.String(), err)
		}
		if len(resp) != 2 {
			t.Fatalf("len(resp) = %d, want 2", len(resp))
		}
		for i := range resp {
			if resp[i].Error == nil || resp[i].Error.Code != errcodeResponseTooLarge || resp[i].Result != "" {
				t.Fatalf("parallel item %d expected -32003, got %+v", i, resp[i])
			}
		}
	})

	t.Run("parallel_slow_item0_fast_oversized_item1", func(t *testing.T) {
		svc := &oversizedBatchService{delayItem0: 30 * time.Millisecond}
		srv := NewServer()
		defer srv.Stop()
		if err := srv.RegisterName("big", svc); err != nil {
			t.Fatal(err)
		}
		srv.SetBatchLimits(100, 128)
		srv.SetBatchConcurrency(4, func(string) bool { return true })

		// Item 0 is slow and small ("ok", 4B); item 1 finishes first with 8192B > 128B,
		// triggering lower-bound shrink to j=1 before item 0 completes.
		reqBody := `[{"jsonrpc":"2.0","id":1,"method":"big_blob","params":[0]},{"jsonrpc":"2.0","id":2,"method":"big_blob","params":[8192]},{"jsonrpc":"2.0","id":3,"method":"big_blob","params":[10]}]`
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(reqBody))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)

		if rec.Body.Len() > 512 {
			t.Fatalf("oversized parallel item 1 leaked payload: body len=%d", rec.Body.Len())
		}
		var resp []struct {
			ID     int    `json:"id"`
			Result string `json:"result"`
			Error  *struct {
				Code int `json:"code"`
			} `json:"error"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal response %q: %v", rec.Body.String(), err)
		}
		if len(resp) != 3 {
			t.Fatalf("len(resp) = %d, want 3", len(resp))
		}
		if resp[0].Error != nil || resp[0].Result != "ok" {
			t.Fatalf("item 0 expected ok, got %+v", resp[0])
		}
		for i := 1; i < 3; i++ {
			if resp[i].Error == nil || resp[i].Error.Code != errcodeResponseTooLarge || resp[i].Result != "" {
				t.Fatalf("item %d expected -32003, got %+v", i, resp[i])
			}
		}
	})

	t.Run("parallel_successful_batches_do_not_use_error_response_path", func(t *testing.T) {
		// Each Blob(10) produces `"AAAAAAAAAA"` (12 JSON bytes); 3 items = 36 bytes total.
		for _, tc := range []struct {
			name     string
			maxBytes int
		}{
			{name: "unlimited", maxBytes: 0},
			{name: "below_limit", maxBytes: 100},
			{name: "exact_at_limit", maxBytes: 36},
		} {
			t.Run(tc.name, func(t *testing.T) {
				svc := &oversizedBatchService{}
				srv := NewServer()
				defer srv.Stop()
				if err := srv.RegisterName("big", svc); err != nil {
					t.Fatal(err)
				}
				srv.SetBatchLimits(100, tc.maxBytes)
				srv.SetBatchConcurrency(4, func(string) bool { return true })

				reqBody := `[{"jsonrpc":"2.0","id":1,"method":"big_blob","params":[10]},{"jsonrpc":"2.0","id":2,"method":"big_blob","params":[10]},{"jsonrpc":"2.0","id":3,"method":"big_blob","params":[10]}]`
				req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(reqBody))
				req.Header.Set("Content-Type", "application/json")
				rec := httptest.NewRecorder()
				srv.ServeHTTP(rec, req)

				// Successful batches must write via normal encoder (isErrorResponse == false),
				// never setting Transfer-Encoding: identity from http.go's error encoder.
				if te := rec.Header().Get("Transfer-Encoding"); te != "" {
					t.Fatalf("successful parallel batch (%s) unexpectedly set Transfer-Encoding=%q", tc.name, te)
				}
				var resp []struct {
					ID     int    `json:"id"`
					Result string `json:"result"`
					Error  any    `json:"error"`
				}
				if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
					t.Fatalf("unmarshal response %q: %v", rec.Body.String(), err)
				}
				if len(resp) != 3 {
					t.Fatalf("len(resp) = %d, want 3", len(resp))
				}
				for i := range resp {
					if resp[i].Error != nil || len(resp[i].Result) != 10 {
						t.Fatalf("item %d unexpected: %+v", i, resp[i])
					}
				}
			})
		}
	})
}
