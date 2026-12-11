package rpc

import (
	"context"
	"errors"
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
		if i < 2 {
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
