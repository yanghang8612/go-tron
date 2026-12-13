package producer

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestBackupManager_ConcurrentStartStopAndDualStop verifies CHAIN-10 part 1:
// concurrent Start()/Stop() and dual concurrent Stop() calls must never race
// on WaitGroup registration or return before all workers and callbacks have
// completely exited.
func TestBackupManager_ConcurrentStartStopAndDualStop(t *testing.T) {
	for range 20 {
		bm, err := NewBackupManager(BackupConfig{
			Port:              10001,
			ListenAddr:        "127.0.0.1:0",
			Priority:          10,
			KeepAliveInterval: 20 * time.Millisecond,
			InitialDelay:      5 * time.Millisecond,
			Members:           []string{"127.0.0.1:10002"},
			LocalIP:           "127.0.0.1",
		})
		if err != nil {
			t.Fatal(err)
		}

		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			_ = bm.Start()
		}()
		go func() {
			defer wg.Done()
			_ = bm.Stop()
		}()
		go func() {
			defer wg.Done()
			_ = bm.Stop()
		}()
		wg.Wait()
		// Final Stop ensures cleanup if Start won after earlier Stop returned early.
		_ = bm.Stop()
	}

	// Verify dual concurrent Stop() callers BOTH block until callbacks finish.
	bm, err := NewBackupManager(BackupConfig{
		Port:              10001,
		ListenAddr:        "127.0.0.1:0",
		Priority:          10,
		KeepAliveInterval: 5 * time.Second,
		InitialDelay:      5 * time.Second,
		Members:           []string{"127.0.0.2:10001"},
		LocalIP:           "127.0.0.1",
	})
	if err != nil {
		t.Fatal(err)
	}
	inCallback := make(chan struct{})
	releaseCallback := make(chan struct{})
	var callbackDone atomic.Bool
	bm.SetStatusChangeHook(func(BackupStatus) {
		close(inCallback)
		<-releaseCallback
		callbackDone.Store(true)
	})
	if err := bm.Start(); err != nil {
		t.Fatal(err)
	}
	// Trigger INIT -> SLAVER so callback blocks inside dispatcher.
	bm.HandleKeepAlive("127.0.0.2", 10001, true, 20)
	<-inCallback

	stop1Done := make(chan struct{})
	stop2Done := make(chan struct{})
	go func() {
		_ = bm.Stop()
		close(stop1Done)
	}()
	// Give stop1 a moment to enter Stop and set bm.stopped = true.
	time.Sleep(15 * time.Millisecond)
	go func() {
		_ = bm.Stop()
		close(stop2Done)
	}()

	select {
	case <-stop2Done:
		t.Fatal("second concurrent Stop() returned before first Stop() drained callback")
	case <-time.After(30 * time.Millisecond):
	}

	close(releaseCallback)
	<-stop1Done
	<-stop2Done
	if !callbackDone.Load() {
		t.Fatal("Stop() returned before in-flight status callback completed")
	}
}

// TestBackupManager_StopCancelsHangingDNSLookup verifies CHAIN-10 part 2:
// an in-flight DNS lookup during dnsRefreshLoop must be cancelled promptly by Stop().
func TestBackupManager_StopCancelsHangingDNSLookup(t *testing.T) {
	bm, err := NewBackupManager(BackupConfig{
		Port:              10001,
		ListenAddr:        "127.0.0.1:0",
		Priority:          10,
		KeepAliveInterval: 5 * time.Second,
		InitialDelay:      5 * time.Second,
		DNSRefreshPeriod:  10 * time.Millisecond,
		LocalIP:           "127.0.0.1",
	})
	if err != nil {
		t.Fatal(err)
	}

	lookupStarted := make(chan struct{}, 1)
	bm.mu.Lock()
	bm.members = append(bm.members, backupMember{
		raw:      "slow-sr.example.invalid",
		host:     "slow-sr.example.invalid",
		ip:       "10.0.0.2",
		port:     10001,
		isDomain: true,
	})
	bm.dnsLookupTimeout = 30 * time.Second
	bm.lookupIPAddrFn = func(ctx context.Context, host string) ([]net.IPAddr, error) {
		select {
		case lookupStarted <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	bm.mu.Unlock()

	if err := bm.Start(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-lookupStarted:
	case <-time.After(2 * time.Second):
		_ = bm.Stop()
		t.Fatal("DNS refresh lookup never started")
	}

	startedStop := time.Now()
	if err := bm.Stop(); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(startedStop); elapsed > time.Second {
		t.Fatalf("Stop() blocked %v waiting for hung DNS lookup", elapsed)
	}
}

// TestBackupManager_OrderedStatusCallbacksAndNoneAfterStop verifies CHAIN-10 part 3:
// rapid Master <-> Slave transitions deliver callbacks in strictly FIFO order
// and zero callbacks fire after Stop() returns.
func TestBackupManager_OrderedStatusCallbacksAndNoneAfterStop(t *testing.T) {
	var nowMs atomic.Int64
	nowMs.Store(10_000)

	bm, err := NewBackupManager(BackupConfig{
		Port:              10001,
		ListenAddr:        "127.0.0.1:0",
		Priority:          8,
		KeepAliveInterval: 1000 * time.Millisecond, // timeout = 6000ms
		InitialDelay:      10 * time.Second,        // disable automatic timer ticks
		Members:           []string{"10.0.0.2"},
		LocalIP:           "10.0.0.1",
		NowFunc:           func() int64 { return nowMs.Load() },
	})
	if err != nil {
		t.Fatal(err)
	}

	var (
		mu       sync.Mutex
		observed []BackupStatus
		stopped  atomic.Bool
		afterErr atomic.Bool
	)
	bm.SetStatusChangeHook(func(s BackupStatus) {
		if stopped.Load() {
			afterErr.Store(true)
		}
		// Small work to maximize concurrency hazard if callbacks were unordered.
		time.Sleep(time.Millisecond)
		mu.Lock()
		observed = append(observed, s)
		mu.Unlock()
	})
	if err := bm.Start(); err != nil {
		t.Fatal(err)
	}

	// Drive 10 full deterministic cycles:
	// Start begins at INIT -> timeout -> MASTER -> higher-prio peer -> SLAVER -> timeout -> INIT -> ...
	var expected []BackupStatus
	for range 10 {
		nowMs.Add(6_001)
		bm.Tick() // INIT -> MASTER
		expected = append(expected, BackupStatusMaster)

		bm.HandleKeepAlive("10.0.0.2", 10001, true, 20) // MASTER -> SLAVER
		expected = append(expected, BackupStatusSlave)

		nowMs.Add(6_001)
		bm.Tick() // SLAVER -> INIT
		expected = append(expected, BackupStatusInit)
	}

	if err := bm.Stop(); err != nil {
		t.Fatal(err)
	}
	stopped.Store(true)

	// Any transitions attempted after Stop must NOT invoke callback.
	nowMs.Add(6_001)
	bm.Tick()
	time.Sleep(10 * time.Millisecond)

	if afterErr.Load() {
		t.Fatal("status callback fired after Stop() returned")
	}

	mu.Lock()
	got := append([]BackupStatus(nil), observed...)
	mu.Unlock()
	if len(got) != len(expected) {
		t.Fatalf("observed %d callbacks, want %d: got=%v", len(got), len(expected), got)
	}
	for i := range expected {
		if got[i] != expected[i] {
			t.Fatalf("callback[%d] = %s, want %s (full got=%v)", i, got[i], expected[i], got)
		}
	}
}
