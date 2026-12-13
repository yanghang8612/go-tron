package main

import (
	"errors"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/node"
)

func TestAppCommandTreeSetup(t *testing.T) {
	testApp := *app
	testApp.Writer = io.Discard
	testApp.ErrWriter = io.Discard
	if err := testApp.Run([]string{"gtron", "--version"}); err != nil {
		t.Fatalf("run gtron --version: %v", err)
	}
}

func TestCloseRuntimeStoreReportsErrorsAndRecoversPanics(t *testing.T) {
	want := errors.New("close failed")
	if err := closeRuntimeStore("test", func() error { return want }); !errors.Is(err, want) {
		t.Fatalf("close error = %v, want %v", err, want)
	}
	err := closeRuntimeStore("test", func() error { panic("boom") })
	if err == nil || !strings.Contains(err.Error(), "test close panic: boom") || !strings.Contains(err.Error(), "TestCloseRuntimeStoreReportsErrorsAndRecoversPanics") {
		t.Fatalf("panic error = %v, want named panic and stack", err)
	}
	if err := closeRuntimeStore("test", nil); err != nil {
		t.Fatalf("nil close = %v", err)
	}
}

func TestRedactStartupArgsRedactsBackupAuthKey(t *testing.T) {
	raw := []string{
		"gtron",
		"--backup.auth-key", "super-secret-1",
		"--backup.auth-key=super-secret-2",
		"-backup.auth-key", "super-secret-3",
		"--witness.key=deadbeef",
		"--p2p.port", "18888",
	}
	got := redactStartupArgs(raw)
	joined := strings.Join(got, " ")
	for _, secret := range []string{"super-secret-1", "super-secret-2", "super-secret-3", "deadbeef"} {
		if strings.Contains(joined, secret) {
			t.Fatalf("secret %q leaked in redacted args: %v", secret, got)
		}
	}
	want := []string{
		"gtron",
		"--backup.auth-key", "<redacted>",
		"--backup.auth-key=<redacted>",
		"-backup.auth-key", "<redacted>",
		"--witness.key=<redacted>",
		"--p2p.port", "18888",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("redactStartupArgs = %v, want %v", got, want)
	}
}

func TestFinalizeNodeShutdownReturnsErrors(t *testing.T) {
	// Success path returns nil and invokes all three cleanup hooks in order.
	var order []string
	err := finalizeNodeShutdown(
		time.Now(),
		42,
		func() error { order = append(order, "flush"); return nil },
		func() error { order = append(order, "bc"); return nil },
		func() error { order = append(order, "stores"); return nil },
	)
	if err != nil {
		t.Fatalf("finalizeNodeShutdown(success) = %v, want nil", err)
	}
	if !slices.Equal(order, []string{"flush", "bc", "stores"}) {
		t.Fatalf("shutdown order = %v, want [flush bc stores]", order)
	}

	// Failure path runs all remaining cleanup steps and returns every joined error.
	flushErr := errors.New("verify cache flush failed")
	bcErr := errors.New("blockchain close failed")
	storeErr := errors.New("pebble close failed")
	order = nil
	err = finalizeNodeShutdown(
		time.Now(),
		42,
		func() error { order = append(order, "flush"); return flushErr },
		func() error { order = append(order, "bc"); return bcErr },
		func() error { order = append(order, "stores"); return storeErr },
	)
	if !errors.Is(err, flushErr) || !errors.Is(err, bcErr) || !errors.Is(err, storeErr) {
		t.Fatalf("finalizeNodeShutdown(errors) = %v, want all three joined errors", err)
	}
	if !slices.Equal(order, []string{"flush", "bc", "stores"}) {
		t.Fatalf("shutdown error order = %v, want all steps executed", order)
	}
}

type stubStopLifecycle struct {
	startErr error
	stops    atomic.Int32
}

func (s *stubStopLifecycle) Start() error { return s.startErr }
func (s *stubStopLifecycle) Stop() error {
	s.stops.Add(1)
	return nil
}

func TestStartupFailureTeardownOrderAndOnceStopLifecycle(t *testing.T) {
	var order []string
	runStartupFailureTeardown(startupTeardownHooks{
		netServicesStarted: true,
		stopBroadcaster:    func() { order = append(order, "broadcaster") },
		stopHandler:        func() { order = append(order, "handler") },
		stopSyncService:    func() { order = append(order, "sync") },
		stopDiscovery:      func() { order = append(order, "discovery") },
		stopJSONRPC:        func() error { order = append(order, "jsonrpc"); return nil },
		closeBlockchain:    func() error { order = append(order, "bc"); return nil },
		closeStores:        func() { order = append(order, "stores") },
	})
	wantOrder := []string{"broadcaster", "handler", "sync", "discovery", "jsonrpc", "bc", "stores"}
	if !slices.Equal(order, wantOrder) {
		t.Fatalf("teardown order = %v, want %v", order, wantOrder)
	}

	// When netServicesStarted is false, net services are not stopped, but
	// discovery, jsonrpc, blockchain, and stores still unwind in order.
	order = nil
	runStartupFailureTeardown(startupTeardownHooks{
		netServicesStarted: false,
		stopBroadcaster:    func() { order = append(order, "broadcaster") },
		stopHandler:        func() { order = append(order, "handler") },
		stopSyncService:    func() { order = append(order, "sync") },
		stopDiscovery:      func() { order = append(order, "discovery") },
		stopJSONRPC:        func() error { order = append(order, "jsonrpc"); return nil },
		closeBlockchain:    func() error { order = append(order, "bc"); return nil },
		closeStores:        func() { order = append(order, "stores") },
	})
	wantPreNet := []string{"discovery", "jsonrpc", "bc", "stores"}
	if !slices.Equal(order, wantPreNet) {
		t.Fatalf("pre-net teardown order = %v, want %v", order, wantPreNet)
	}

	// Verify onceStopLifecycle makes real jsonrpc.Server.Stop idempotent even
	// when Start() never ran AND when node.Node.Start() rollback already called Stop().
	memDB := rawdb.NewMemoryDatabase()
	defer storedReplayTestClose(t, memDB)
	var witnessAddr tcommon.Address
	witnessAddr[0] = tcommon.AddressPrefixMainnet
	witnessAddr[20] = 0x01
	genesis := makeDevGenesis(witnessAddr, false, 0)
	cfg, _, err := core.SetupGenesisBlock(memDB, genesis)
	if err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	bc, err := core.NewBlockChain(memDB, state.NewDatabase(rawdb.WrapKeyValueStore(memDB)), cfg)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer storedReplayTestClose(t, bc)
	backend := core.NewTronBackend(bc, txpool.New())
	jrpc := jsonrpc.NewServerWithOptions(backend, 0, jsonrpc.ServerOptions{})
	wrapped := newOnceStopLifecycle(jrpc)
	if err := wrapped.Stop(); err != nil {
		t.Fatalf("first Stop (never started): %v", err)
	}
	if err := wrapped.Stop(); err != nil {
		t.Fatalf("second Stop (idempotent): %v", err)
	}

	// Simulate node.Node.Start rollback stopping wrapped once, followed by defer Stop().
	stub := &stubStopLifecycle{}
	wrappedStub := newOnceStopLifecycle(stub)
	stack, err := node.New(&node.Config{})
	if err != nil {
		t.Fatal(err)
	}
	stack.RegisterLifecycle(wrappedStub)
	stack.RegisterLifecycle(&stubStopLifecycle{startErr: errors.New("later service failed")})
	if err := stack.Start(); err == nil {
		t.Fatal("expected stack.Start failure")
	}
	if err := wrappedStub.Stop(); err != nil {
		t.Fatalf("defer Stop after rollback: %v", err)
	}
	if got := stub.stops.Load(); got != 1 {
		t.Fatalf("underlying Stop calls = %d, want 1", got)
	}
}

func TestGtronStartupFailureAfterNetServicesStartsCleansUpCleanly(t *testing.T) {
	fixture := seedStoredReplayTestDatadir(t, false)
	// Pick ephemeral free ports so discovery creation succeeds and we reach the
	// error return after netServicesStarted=true (line ~1878: history backlog
	// admission requires enabled cold state history in full mode).
	reserveFreePort := func(t *testing.T) string {
		t.Helper()
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
		_ = ln.Close()
		return port
	}
	reserveFreeUDPPort := func(t *testing.T) string {
		t.Helper()
		pc, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := strconv.Itoa(pc.LocalAddr().(*net.UDPAddr).Port)
		_ = pc.Close()
		return port
	}
	args := []string{
		"--datadir", fixture.dir,
		"--genesis", fixture.genesisPath,
		"--prune.mode", "full",
		"--history.backlog-admission",
		"--history.backlog-high-blocks", "1000000",
		"--history.backlog-low-blocks", "990000",
		"--freezer.disable",
		"--db.cache", "32",
		"--db.memtable", "8",
		"--state.trie.cache", "0",
		"--p2p.port", reserveFreePort(t),
		"--discover.port", reserveFreeUDPPort(t),
		"--http.port", reserveFreePort(t),
		"--jsonrpc.port", reserveFreePort(t),
		"--grpc.port", "0",
		"--pprof.port", "0",
	}
	err := gtron(storedReplayTestContext(t, args...))
	if err == nil || !strings.Contains(err.Error(), "history backlog admission requires enabled cold state history") {
		t.Fatalf("gtron startup failure error = %v, want backlog admission error", err)
	}

	// Database must have been cleanly closed (no lingering lock or panic) and reopenable.
	db, err := openPebbleDB(makeDBFlagSet(t, nil), chainDataDir(fixture.dir))
	if err != nil {
		t.Fatalf("reopen db after startup failure: %v", err)
	}
	storedReplayTestClose(t, db)
}
