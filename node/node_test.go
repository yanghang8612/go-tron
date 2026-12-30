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
	requireNodeStopped(t, n)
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

type callbackLifecycle struct {
	start, stop func() error
}

func (lc callbackLifecycle) Start() error { return lc.start() }
func (lc callbackLifecycle) Stop() error  { return lc.stop() }

func requireNodeStopped(t *testing.T, n *Node) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		n.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Wait blocked after shutdown")
	}
	if err := n.Start(); !errors.Is(err, ErrNodeStopped) {
		t.Fatalf("restart returned %v", err)
	}
}

func TestNodePanicCleanup(t *testing.T) {
	for _, phase := range []string{"start", "stop"} {
		t.Run(phase, func(t *testing.T) {
			n, _ := New(&Config{})
			var order string
			for _, id := range []string{"a", "b", "c"} {
				n.RegisterLifecycle(callbackLifecycle{
					start: func() error {
						if phase == "start" && id == "c" {
							panic("start")
						}
						return nil
					},
					stop: func() error {
						order += id
						if id == "b" {
							panic("stop") // also exercise a panic during rollback
						}
						return nil
					},
				})
			}
			func() {
				defer func() {
					if got := recover(); got != phase {
						t.Fatalf("panic = %v, want %s", got, phase)
					}
				}()
				if err := n.Start(); err != nil {
					t.Fatal(err)
				}
				_ = n.Stop()
			}()
			requireNodeStopped(t, n)
			if want := map[string]string{"start": "ba", "stop": "cba"}[phase]; order != want {
				t.Fatalf("stop order = %s, want %s", order, want)
			}
		})
	}
}

func TestNodeReentrantCallbacks(t *testing.T) {
	cfg := &Config{}
	n, _ := New(cfg)
	late, next := &mockService{}, &mockService{}
	var stops int
	check := func(want error) error {
		n.RegisterLifecycle(late)
		if n.Config() != cfg || !errors.Is(n.Start(), want) {
			return errors.New("unexpected config or nested Start result")
		}
		return n.Stop()
	}
	n.RegisterLifecycle(callbackLifecycle{
		start: func() error { return check(ErrNodeRunning) },
		stop: func() error {
			stops++
			if err := check(ErrNodeStopped); err != nil {
				t.Error(err)
			}
			return nil
		},
	})
	n.RegisterLifecycle(next)
	result := make(chan error, 1)
	go func() { result <- n.Start() }()
	select {
	case err := <-result:
		if !errors.Is(err, ErrNodeStopped) {
			t.Fatalf("interrupted Start returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("reentrant lifecycle deadlocked")
	}
	requireNodeStopped(t, n)
	if stops != 1 || late.started || late.stopped || next.started || next.stopped {
		t.Fatal("shutdown did not stop exactly the started prefix")
	}
}

func TestNodeStopDuringStart(t *testing.T) {
	n, _ := New(&Config{})
	entered, resume := make(chan struct{}), make(chan struct{})
	var stopped atomic.Bool
	n.RegisterLifecycle(callbackLifecycle{
		start: func() error { close(entered); <-resume; return nil },
		stop:  func() error { stopped.Store(true); return nil },
	})
	result := make(chan error, 1)
	go func() { result <- n.Start() }()
	<-entered
	if err := n.Stop(); err != nil || stopped.Load() {
		t.Fatalf("Stop during Start: err=%v, stopped=%v", err, stopped.Load())
	}
	close(resume)
	if err := <-result; !errors.Is(err, ErrNodeStopped) {
		t.Fatalf("interrupted Start returned %v", err)
	}
	requireNodeStopped(t, n)
	if !stopped.Load() {
		t.Fatal("in-flight component was not stopped")
	}
}
