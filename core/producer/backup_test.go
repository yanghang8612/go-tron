package producer

import (
	"context"
	"errors"
	"math"
	"net"
	"strings"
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

// TestBackupManager_CallbackInitiatedShutdownDoesNotDeadlock verifies CHAIN-10:
// both RequestStop() and direct synchronous Stop() called from inside
// SetStatusChangeHook (including when another goroutine has already entered
// Stop()) complete promptly without self-deadlocking on dispatchWG/stopDone.
func TestBackupManager_CallbackInitiatedShutdownDoesNotDeadlock(t *testing.T) {
	for _, mode := range []string{"callback_request_stop", "callback_direct_stop", "callback_direct_stop_racing_external_stop"} {
		t.Run(mode, func(t *testing.T) {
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

			entered := make(chan struct{})
			proceed := make(chan struct{})
			callbackReturned := make(chan struct{})
			bm.SetStatusChangeHook(func(BackupStatus) {
				close(entered)
				<-proceed
				switch mode {
				case "callback_request_stop":
					bm.RequestStop()
				default:
					if err := bm.Stop(); err != nil {
						t.Errorf("callback Stop() err = %v", err)
					}
				}
				close(callbackReturned)
			})
			if err := bm.Start(); err != nil {
				t.Fatal(err)
			}
			bm.HandleKeepAlive("127.0.0.2", 10001, true, 20)
			<-entered

			extDone := make(chan struct{})
			if mode == "callback_direct_stop_racing_external_stop" {
				go func() {
					_ = bm.Stop()
					close(extDone)
				}()
				// Wait until external Stop() has transitioned bm.stopped = true.
				deadline := time.Now().Add(time.Second)
				for {
					bm.mu.Lock()
					st := bm.stopped
					bm.mu.Unlock()
					if st || time.Now().After(deadline) {
						break
					}
					time.Sleep(time.Millisecond)
				}
			}

			close(proceed)
			select {
			case <-callbackReturned:
			case <-time.After(2 * time.Second):
				t.Fatalf("%s: callback deadlocked during shutdown", mode)
			}

			if mode == "callback_direct_stop_racing_external_stop" {
				select {
				case <-extDone:
				case <-time.After(2 * time.Second):
					t.Fatal("external Stop() did not complete after callback returned")
				}
			} else {
				// External Stop() joins workers + dispatcher cleanly.
				done := make(chan struct{})
				go func() {
					_ = bm.Stop()
					close(done)
				}()
				select {
				case <-done:
				case <-time.After(2 * time.Second):
					t.Fatal("external Stop() blocked after callback-initiated shutdown")
				}
			}
		})
	}
}

// TestBackupManager_LosslessStatusQueueOver1024Transitions verifies CHAIN-10:
// saturating the status dispatcher with >1024 queued transitions while the
// first callback is blocked delivers every single transition in exact FIFO
// order with zero drops.
func TestBackupManager_LosslessStatusQueueOver1024Transitions(t *testing.T) {
	var nowMs atomic.Int64
	nowMs.Store(10_000)

	bm, err := NewBackupManager(BackupConfig{
		Port:              10001,
		ListenAddr:        "127.0.0.1:0",
		Priority:          8,
		KeepAliveInterval: 1000 * time.Millisecond, // timeout = 6000ms
		InitialDelay:      10 * time.Second,
		Members:           []string{"10.0.0.2"},
		LocalIP:           "10.0.0.1",
		NowFunc:           func() int64 { return nowMs.Load() },
	})
	if err != nil {
		t.Fatal(err)
	}

	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var (
		mu       sync.Mutex
		observed []BackupStatus
		first    atomic.Bool
	)
	bm.SetStatusChangeHook(func(s BackupStatus) {
		if first.CompareAndSwap(false, true) {
			close(firstEntered)
			<-releaseFirst
		}
		mu.Lock()
		observed = append(observed, s)
		mu.Unlock()
	})
	if err := bm.Start(); err != nil {
		t.Fatal(err)
	}

	// Trigger transition #1 and wait until the dispatcher blocks inside it.
	var expected []BackupStatus
	nowMs.Add(6_001)
	bm.Tick() // INIT -> MASTER
	expected = append(expected, BackupStatusMaster)
	<-firstEntered

	// While transition #1 is blocked, enqueue 1,500 more transitions (> 1024).
	for range 500 {
		bm.HandleKeepAlive("10.0.0.2", 10001, true, 20) // MASTER -> SLAVER
		expected = append(expected, BackupStatusSlave)

		nowMs.Add(6_001)
		bm.Tick() // SLAVER -> INIT
		expected = append(expected, BackupStatusInit)

		nowMs.Add(6_001)
		bm.Tick() // INIT -> MASTER
		expected = append(expected, BackupStatusMaster)
	}

	close(releaseFirst)
	if err := bm.Stop(); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	got := append([]BackupStatus(nil), observed...)
	mu.Unlock()
	if len(got) != len(expected) {
		t.Fatalf("lossy status queue: observed %d transitions, want %d", len(got), len(expected))
	}
	for i := range expected {
		if got[i] != expected[i] {
			t.Fatalf("transition[%d] = %s, want %s", i, got[i], expected[i])
		}
	}
}

// TestBackupManager_PreStartNoUntrackedCallbacksAndBindAfterStopRejected verifies
// CHAIN-10 lifecycle guards:
//  1. Pre-start HandleKeepAlive/Tick update Status() without executing untracked
//     inline callbacks outside dispatchWG.
//  2. Bind() and Start() called after Stop() return ErrBackupManagerStopped
//     without leaking a UDP socket; Bind() before Stop() closes its socket on Stop().
func TestBackupManager_PreStartNoUntrackedCallbacksAndBindAfterStopRejected(t *testing.T) {
	// 1. Pre-start transitions must not fire untracked inline callbacks.
	var nowMs atomic.Int64
	nowMs.Store(10_000)
	bm, err := NewBackupManager(BackupConfig{
		Port:              10001,
		ListenAddr:        "127.0.0.1:0",
		Priority:          8,
		KeepAliveInterval: 1000 * time.Millisecond,
		InitialDelay:      10 * time.Second,
		Members:           []string{"10.0.0.2"},
		LocalIP:           "10.0.0.1",
		NowFunc:           func() int64 { return nowMs.Load() },
	})
	if err != nil {
		t.Fatal(err)
	}
	var cbCalls atomic.Int32
	bm.SetStatusChangeHook(func(BackupStatus) {
		cbCalls.Add(1)
	})
	bm.HandleKeepAlive("10.0.0.2", 10001, true, 20)
	if bm.Status() != BackupStatusSlave {
		t.Fatalf("pre-start HandleKeepAlive status = %s, want SLAVER", bm.Status())
	}
	nowMs.Add(6_001)
	bm.Tick()
	if bm.Status() != BackupStatusInit {
		t.Fatalf("pre-start Tick status = %s, want INIT", bm.Status())
	}
	if got := cbCalls.Load(); got != 0 {
		t.Fatalf("pre-start transitions invoked untracked inline callbacks %d times, want 0", got)
	}

	// 2. Stop() before Start() rejects subsequent Bind() and Start() cleanly.
	if err := bm.Stop(); err != nil {
		t.Fatalf("Stop before Start: %v", err)
	}
	if err := bm.Bind(); !errors.Is(err, ErrBackupManagerStopped) {
		t.Fatalf("Bind after Stop err = %v, want ErrBackupManagerStopped", err)
	}
	if addr := bm.LocalAddr(); addr != nil {
		t.Fatalf("Bind after Stop leaked UDP socket at %v", addr)
	}
	if err := bm.Start(); !errors.Is(err, ErrBackupManagerStopped) {
		t.Fatalf("Start after Stop err = %v, want ErrBackupManagerStopped", err)
	}

	// 3. Bind() before Stop() (without Start()) closes its bound socket on Stop().
	bmBound, err := NewBackupManager(BackupConfig{
		Port:       10001,
		ListenAddr: "127.0.0.1:0",
		Priority:   8,
		Members:    []string{"10.0.0.2"},
		LocalIP:    "10.0.0.1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := bmBound.Bind(); err != nil {
		t.Fatalf("Bind before Stop: %v", err)
	}
	if bmBound.LocalAddr() == nil {
		t.Fatal("expected non-nil LocalAddr after Bind")
	}
	if err := bmBound.Stop(); err != nil {
		t.Fatalf("Stop after Bind: %v", err)
	}
	if bmBound.LocalAddr() != nil {
		t.Fatal("expected LocalAddr to be nil after Stop closed bound socket")
	}
}

//go:noinline
func deepRecursiveStop(depth int, bm *BackupManager) error {
	if depth <= 0 {
		return bm.Stop()
	}
	return deepRecursiveStop(depth-1, bm)
}

// TestBackupManager_DeepCallbackStopAndCrossManagerIdentity verifies CHAIN-10:
//  1. A status callback reaching bm.Stop() through >80 non-inlined stack frames
//     still identifies its own dispatcher goroutine (O(1) goroutine ID) and
//     completes without self-deadlock.
//  2. Manager A's status callback calling bmB.Stop() while manager B is blocked
//     inside its OWN callback does NOT misclassify itself as B's dispatcher:
//     bmB.Stop() still waits until bmB's callback finishes and drains.
//  3. AddMember is rejected with ErrBackupManagerStarted after Start (including
//     on a 0-member manager) and ErrBackupManagerStopped after Stop.
func TestBackupManager_DeepCallbackStopAndCrossManagerIdentity(t *testing.T) {
	t.Run("deep_callback_stop_over_80_frames", func(t *testing.T) {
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
		cbDone := make(chan struct{})
		bm.SetStatusChangeHook(func(BackupStatus) {
			if err := deepRecursiveStop(90, bm); err != nil {
				t.Errorf("deepRecursiveStop err = %v", err)
			}
			close(cbDone)
		})
		if err := bm.Start(); err != nil {
			t.Fatal(err)
		}
		bm.HandleKeepAlive("127.0.0.2", 10001, true, 20)
		select {
		case <-cbDone:
		case <-time.After(2 * time.Second):
			t.Fatal("deep (>80 frame) callback Stop() self-deadlocked")
		}
		if err := bm.Stop(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("cross_manager_callback_stop_still_blocks_on_target", func(t *testing.T) {
		bmA, err := NewBackupManager(BackupConfig{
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
		bmB, err := NewBackupManager(BackupConfig{
			Port:              10001,
			ListenAddr:        "127.0.0.1:0",
			Priority:          10,
			KeepAliveInterval: 5 * time.Second,
			InitialDelay:      5 * time.Second,
			Members:           []string{"127.0.0.3:10001"},
			LocalIP:           "127.0.0.1",
		})
		if err != nil {
			t.Fatal(err)
		}

		bEntered := make(chan struct{})
		bRelease := make(chan struct{})
		var bDone atomic.Bool
		bmB.SetStatusChangeHook(func(BackupStatus) {
			close(bEntered)
			<-bRelease
			bDone.Store(true)
		})

		aStopBStarted := make(chan struct{})
		aStopBReturned := make(chan struct{})
		bmA.SetStatusChangeHook(func(BackupStatus) {
			close(aStopBStarted)
			_ = bmB.Stop()
			close(aStopBReturned)
		})

		if err := bmA.Start(); err != nil {
			t.Fatal(err)
		}
		defer bmA.Stop()
		if err := bmB.Start(); err != nil {
			t.Fatal(err)
		}

		// Block bmB inside its own callback first.
		bmB.HandleKeepAlive("127.0.0.3", 10001, true, 20)
		<-bEntered

		// Now trigger bmA's callback which calls bmB.Stop().
		bmA.HandleKeepAlive("127.0.0.2", 10001, true, 20)
		<-aStopBStarted

		select {
		case <-aStopBReturned:
			t.Fatal("bmA's callback returned from bmB.Stop() prematurely while bmB's callback was still active")
		case <-time.After(30 * time.Millisecond):
		}

		close(bRelease)
		select {
		case <-aStopBReturned:
		case <-time.After(2 * time.Second):
			t.Fatal("bmB.Stop() did not unblock after bmB's callback finished")
		}
		if !bDone.Load() {
			t.Fatal("bmB.Stop() returned before bmB callback completed")
		}
	})

	t.Run("add_member_rejected_after_start_and_stop", func(t *testing.T) {
		// 0-member manager starts cleanly without dispatcher; AddMember after Start must fail.
		bm, err := NewBackupManager(BackupConfig{
			Port:     10001,
			Priority: 8,
			LocalIP:  "127.0.0.1",
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := bm.Start(); err != nil {
			t.Fatal(err)
		}
		if err := bm.AddMember("127.0.0.2:10001"); !errors.Is(err, ErrBackupManagerStarted) {
			t.Fatalf("AddMember after Start err = %v, want ErrBackupManagerStarted", err)
		}
		if err := bm.Stop(); err != nil {
			t.Fatal(err)
		}
		if err := bm.AddMember("127.0.0.2:10001"); !errors.Is(err, ErrBackupManagerStopped) {
			t.Fatalf("AddMember after Stop err = %v, want ErrBackupManagerStopped", err)
		}
	})

	t.Run("self_ip_port_filtered_before_start_and_nat_source_port", func(t *testing.T) {
		bm, err := NewBackupManager(BackupConfig{
			Port:     10001,
			Priority: 10,
			LocalIP:  "10.0.0.1",
			Members:  []string{"10.0.0.1:10001", "10.0.0.2:10001"},
		})
		if err != nil {
			t.Fatal(err)
		}
		bm.mu.Lock()
		gotMembers := len(bm.members)
		bm.mu.Unlock()
		if gotMembers != 1 {
			t.Fatalf("len(members) = %d, want 1 (self ip:port must be skipped)", gotMembers)
		}
		// Non-loopback peer behind NAT with rewritten UDP source port must still be accepted by IP.
		if !bm.HandleKeepAlive("10.0.0.2", 54321, false, 8) {
			t.Fatal("expected non-loopback peer with NAT-rewritten source port to be recognized")
		}
	})

	t.Run("require_live_block_delays_election_until_synced_live_block", func(t *testing.T) {
		var nowMs atomic.Int64
		nowMs.Store(1_700_000_000_000)
		bm, err := NewBackupManager(BackupConfig{
			Port:             10001,
			Priority:         10,
			LocalIP:          "10.0.0.1",
			Members:          []string{"10.0.0.2:10001"},
			RequireLiveBlock: true,
			NowFunc:          func() int64 { return nowMs.Load() },
		})
		if err != nil {
			t.Fatal(err)
		}
		if bm.Status() != BackupStatusSlave {
			t.Fatalf("initial status = %v, want SLAVER while waiting for live block", bm.Status())
		}
		// Advancing time well past 6*interval must NOT promote while waiting for a live block.
		nowMs.Add(60_000)
		bm.Tick()
		if bm.Status() != BackupStatusSlave {
			t.Fatalf("status after idle ticks = %v, want SLAVER", bm.Status())
		}
		// Stale block (>3s old) or syncing=true must NOT activate election.
		bm.NotifyLiveBlock(nowMs.Load()-5_000, false)
		bm.NotifyLiveBlock(nowMs.Load()-500, true)
		if bm.Status() != BackupStatusSlave {
			t.Fatalf("status after stale/syncing blocks = %v, want SLAVER", bm.Status())
		}
		// Fresh live block while synced transitions SLAVER -> INIT so normal election begins.
		bm.NotifyLiveBlock(nowMs.Load()-500, false)
		if bm.Status() != BackupStatusInit {
			t.Fatalf("status after fresh live block = %v, want INIT", bm.Status())
		}
		nowMs.Add(20_000)
		bm.Tick()
		if bm.Status() != BackupStatusMaster {
			t.Fatalf("status after election timeout = %v, want MASTER", bm.Status())
		}
	})
}

func TestBackupManagerPriorityAndInitTie(t *testing.T) {
	now := int64(0)
	build := func(local, peer string) *BackupManager {
		bm, err := NewBackupManager(BackupConfig{Priority: -1, LocalIP: local, Members: []string{peer}, NowFunc: func() int64 { return now }})
		if err != nil {
			t.Fatal(err)
		}
		if bm.priority <= 0 {
			t.Fatal("nonpositive priority")
		}
		return bm
	}
	low, high := "192.0.2.1", "192.0.2.2"
	a, b := build(low, high), build(high, low)
	a.HandleKeepAlive(high, 10001, false, b.priority)
	b.HandleKeepAlive(low, 10001, false, a.priority)
	if a.Status() != BackupStatusSlave || b.Status() != BackupStatusInit {
		t.Fatal("INIT tie did not elect one candidate")
	}
	now += b.keepAliveTimeout + 1
	b.Tick()
	if !b.IsMaster() {
		t.Fatal("winner did not become MASTER")
	}
	pkt, err := EncodeKeepAlive(false, 0)
	if err != nil || len(pkt) <= 1 {
		t.Fatalf("packet: %x err %v", pkt, err)
	}
	if _, p, err := DecodeKeepAlive(pkt); err != nil || p <= 0 {
		t.Fatalf("priority %d err %v", p, err)
	}
}

func TestBackupManagerUnresolvedPeerAndSelfRefresh(t *testing.T) {
	now := int64(0)
	bm, err := NewBackupManager(BackupConfig{LocalIP: "192.0.2.1", NowFunc: func() int64 { return now }})
	if err != nil {
		t.Fatal(err)
	}
	bm.members = []backupMember{{host: "peer.invalid", raw: "peer.invalid", isDomain: true, port: bm.port}}
	bm.status = BackupStatusInit
	now = 18001
	bm.Tick()
	if bm.IsMaster() {
		t.Fatal("promoted before resolving peer")
	}
	// Simulate secondary addresses independently of the test machine's NICs.
	bm.localIPs["2001:db8::8"] = true
	bm.localIPs["192.0.2.8"] = true
	if !bm.isSelfMemberLocked(backupMember{ip: "192.0.2.8"}) {
		t.Fatal("secondary IPv4 peer retained")
	}
	bm.lookupIPAddrFn = func(context.Context, string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.ParseIP("2001:db8::8")}}, nil
	}
	bm.refreshMemberIPs(context.Background())
	if len(bm.members) != 0 {
		t.Fatal("secondary IPv6 peer retained after refresh")
	}
}

func TestBackupAuthenticatedTimestampBoundsAndMACOrder(t *testing.T) {
	key := []byte("test key")
	for _, times := range [][2]int64{{math.MinInt64, 0}, {0, math.MinInt64}, {math.MaxInt64, math.MinInt64}, {math.MinInt64, math.MaxInt64}} {
		pkt, err := EncodeAuthenticatedKeepAlive(false, 1, times[0], key)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := DecodeAuthenticatedKeepAlive(pkt, key, times[1]); err == nil || !strings.Contains(err.Error(), "freshness") {
			t.Fatalf("timestamp pair %v: %v", times, err)
		}
		pkt[9] ^= 1
		if _, _, err := DecodeAuthenticatedKeepAlive(pkt, key, times[1]); err == nil || !strings.Contains(err.Error(), "HMAC") {
			t.Fatalf("timestamp tested before MAC: %v", err)
		}
	}
}
