package node

import (
	"bytes"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
)

type mockService struct {
	started    bool
	stopped    bool
	startCount atomic.Int32
	stopCount  atomic.Int32
	failStart  bool
	failStop   bool
	stopDelay  time.Duration
}

func (s *mockService) Start() error {
	if s.failStart {
		return errors.New("start failed")
	}
	s.startCount.Add(1)
	s.started = true
	return nil
}

func (s *mockService) Stop() error {
	if s.stopDelay > 0 {
		time.Sleep(s.stopDelay)
	}
	s.stopCount.Add(1)
	s.stopped = true
	if s.failStop {
		return errors.New("stop boom")
	}
	return nil
}

func TestNodeStartStop(t *testing.T) {
	cfg := &Config{DataDir: t.TempDir()}
	n, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}

	svc := &mockService{}
	n.RegisterLifecycle(svc)

	if err := n.Start(); err != nil {
		t.Fatal(err)
	}
	if !svc.started {
		t.Fatal("service should be started")
	}

	n.Stop()
	if !svc.stopped {
		t.Fatal("service should be stopped")
	}
}

func TestNodeStartFailure(t *testing.T) {
	cfg := &Config{DataDir: t.TempDir()}
	n, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}

	good := &mockService{}
	bad := &mockService{failStart: true}
	n.RegisterLifecycle(good)
	n.RegisterLifecycle(bad)

	if err := n.Start(); err == nil {
		t.Fatal("should fail when service fails to start")
	}
	if !good.stopped {
		t.Fatal("previously started service should be stopped on failure")
	}
}

func TestNodeStopLogsErrorsAndSlowComponent(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

	cfg := &Config{DataDir: t.TempDir()}
	n, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.RegisterLifecycle(&mockService{failStop: true})
	n.RegisterLifecycle(&mockService{stopDelay: 520 * time.Millisecond})
	if err := n.Start(); err != nil {
		t.Fatal(err)
	}
	n.Stop()

	out := buf.String()
	for _, want := range []string{`msg="Component stop failed"`, `err="stop boom"`, `msg="Component stopped"`, "component=*node.mockService"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in node stop logs:\n%s", want, out)
		}
	}
}

func TestNodeLifecycleGuards(t *testing.T) {
	// 1. Double Start rejects without duplicating lifecycle Start calls.
	n, err := New(&Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	svc := &mockService{}
	n.RegisterLifecycle(svc)
	if err := n.Start(); err != nil {
		t.Fatalf("first Start failed: %v", err)
	}
	if err := n.Start(); !errors.Is(err, ErrNodeRunning) {
		t.Fatalf("second Start = %v, want ErrNodeRunning", err)
	}
	if got := svc.startCount.Load(); got != 1 {
		t.Fatalf("startCount = %d, want 1", got)
	}

	// 2. Late RegisterLifecycle after Start is ignored so Stop does not stop an unstarted component.
	lateSvc := &mockService{}
	n.RegisterLifecycle(lateSvc)

	// 3. Start -> Stop -> Start -> Stop never panics and rejects restart.
	n.Stop()
	if got := svc.stopCount.Load(); got != 1 {
		t.Fatalf("stopCount = %d, want 1", got)
	}
	if lateSvc.startCount.Load() != 0 || lateSvc.stopCount.Load() != 0 {
		t.Fatalf("late component touched: start=%d stop=%d", lateSvc.startCount.Load(), lateSvc.stopCount.Load())
	}
	if err := n.Start(); !errors.Is(err, ErrNodeStopped) {
		t.Fatalf("Start after Stop = %v, want ErrNodeStopped", err)
	}
	n.Stop() // idempotent second Stop must not panic
	if got := svc.stopCount.Load(); got != 1 {
		t.Fatalf("stopCount after second Stop = %d, want 1", got)
	}

	// 4. Late RegisterLifecycle after Stop is ignored.
	postStopSvc := &mockService{}
	n.RegisterLifecycle(postStopSvc)
	n.Stop()
	if postStopSvc.stopCount.Load() != 0 {
		t.Fatalf("post-stop registered component was stopped")
	}
}

func TestNodeConcurrentStopAndWait(t *testing.T) {
	n, err := New(&Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	svc := &mockService{stopDelay: 40 * time.Millisecond}
	n.RegisterLifecycle(svc)
	if err := n.Start(); err != nil {
		t.Fatal(err)
	}

	waited := make(chan struct{})
	go func() {
		n.Wait()
		close(waited)
	}()

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n.Stop()
		}()
	}
	wg.Wait()

	select {
	case <-waited:
	case <-time.After(time.Second):
		t.Fatal("Wait() did not unblock after concurrent Stop()")
	}
	if got := svc.stopCount.Load(); got != 1 {
		t.Fatalf("concurrent Stop called lifecycle Stop %d times, want 1", got)
	}
}
