package node

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
)

type mockService struct {
	started   bool
	stopped   bool
	failStart bool
	failStop  bool
	stopDelay time.Duration
}

func (s *mockService) Start() error {
	if s.failStart {
		return errors.New("start failed")
	}
	s.started = true
	return nil
}

func (s *mockService) Stop() error {
	if s.stopDelay > 0 {
		time.Sleep(s.stopDelay)
	}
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
