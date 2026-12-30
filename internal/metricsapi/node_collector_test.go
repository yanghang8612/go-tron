package metricsapi

import (
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
)

func TestNodeCollectorPublishesSnapshot(t *testing.T) {
	registry := metrics.NewRegistry()
	collector := newNodeCollector(NodeSources{
		HeadBlock:           func() uint64 { return 100 },
		SolidifiedBlock:     func() int64 { return 92 },
		LowestBlock:         func() uint64 { return 64 },
		MuHashHeadBlock:     func() uint64 { return 100 },
		ConnectedPeers:      func() int { return 9 },
		HandshakedPeers:     func() int { return 7 },
		PendingTransactions: func() int { return 12 },
		Syncing:             func() bool { return true },
		SyncRemainingBlocks: func() (int64, bool) { return 55, true },
		P2PTraffic:          func() (int64, int64, int64, int64, int64, int64, int64, int64) { return 10, 20, 1, 2, 30, 40, 3, 4 },
		APIRateLimitStats: func() APIRateLimitSnapshot {
			return APIRateLimitSnapshot{
				AllowedTotal:      150,
				RejectedEndpoint:  3,
				RejectedGlobalIP:  2,
				RejectedGlobal:    1,
				HTTPAllowed:       70,
				HTTPRejected:      4,
				JSONRPCAllowed:    50,
				JSONRPCRejected:   1,
				GRPCAllowed:       30,
				GRPCRejected:      1,
				GlobalIPCacheSize: 17,
			}
		},
	}, registry, time.Hour)

	if err := collector.Start(); err != nil {
		t.Fatalf("start node collector: %v", err)
	}
	if err := collector.Stop(); err != nil {
		t.Fatalf("stop node collector: %v", err)
	}

	wants := map[string]int64{
		"chain/head/block":                   100,
		"chain/solidified/block":             92,
		"chain/solidified/lag":               8,
		"chain/lowest/block":                 64,
		"state/muhash/head/block":            100,
		"p2p/peers/connected":                9,
		"p2p/peers/handshaked":               7,
		"txpool/pending":                     12,
		"sync/active":                        1,
		"sync/remaining/blocks":              55,
		"p2p/traffic/tcp/in/bytes":           10,
		"p2p/traffic/tcp/out/bytes":          20,
		"p2p/traffic/tcp/in/packets":         1,
		"p2p/traffic/tcp/out/packets":        2,
		"p2p/traffic/udp/in/bytes":           30,
		"p2p/traffic/udp/out/bytes":          40,
		"p2p/traffic/udp/in/packets":         3,
		"p2p/traffic/udp/out/packets":        4,
		"state/lifecycle/failure_active":     0,
		"api/ratelimit/global_ip_cache_size": 17,
	}
	for name, want := range wants {
		gauge, ok := registry.Get(name).(*metrics.Gauge)
		if !ok {
			t.Fatalf("metric %q is not a gauge", name)
		}
		if got := gauge.Snapshot().Value(); got != want {
			t.Errorf("metric %q = %d, want %d", name, got, want)
		}
	}
	for name, want := range map[string]int64{
		"api/ratelimit/allowed":           150,
		"api/ratelimit/rejected/endpoint": 3,
		"api/ratelimit/rejected/ip":       2,
		"api/ratelimit/rejected/global":   1,
		"api/ratelimit/http/allowed":      70,
		"api/ratelimit/http/rejected":     4,
		"api/ratelimit/jsonrpc/allowed":   50,
		"api/ratelimit/jsonrpc/rejected":  1,
		"api/ratelimit/grpc/allowed":      30,
		"api/ratelimit/grpc/rejected":     1,
	} {
		counter, ok := registry.Get(name).(*metrics.Counter)
		if !ok {
			t.Fatalf("metric %q is not a counter", name)
		}
		if got := counter.Snapshot().Count(); got != want {
			t.Errorf("metric %q = %d, want %d", name, got, want)
		}
	}
}

func TestClampUint64(t *testing.T) {
	if got := clampUint64(^uint64(0)); got != int64(^uint64(0)>>1) {
		t.Fatalf("clampUint64(max) = %d", got)
	}
}

func TestNodeCollectorStopBeforeStartAndDoubleStop(t *testing.T) {
	collector := newNodeCollector(NodeSources{}, metrics.NewRegistry(), time.Hour)
	done := make(chan error, 1)
	go func() {
		done <- collector.Stop()
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Stop before Start returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Stop before Start blocked")
	}

	if err := collector.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := collector.Start(); err != nil {
		t.Fatalf("double Start: %v", err)
	}
	if err := collector.Stop(); err != nil {
		t.Fatalf("Stop after Start: %v", err)
	}
	if err := collector.Stop(); err != nil {
		t.Fatalf("double Stop: %v", err)
	}
}

func TestNodeCollectorMonotonicCountersAndLifecycleFailure(t *testing.T) {
	registry := metrics.NewRegistry()
	var snapshot APIRateLimitSnapshot
	var failed bool
	c := newNodeCollector(NodeSources{
		APIRateLimitStats:           func() APIRateLimitSnapshot { return snapshot },
		StateLifecycleFailureActive: func() bool { return failed },
	}, registry, time.Hour)
	for _, tc := range []struct {
		total                  uint64
		failure                bool
		cache                  int
		wantCount, wantFailure int64
	}{
		{7, false, 4, 7, 0},
		{7, true, 2, 7, 1},
		{3, false, 0, 7, 0},
		{12, true, 1, 12, 1},
		{^uint64(0), false, 3, 1<<63 - 1, 0},
	} {
		snapshot = APIRateLimitSnapshot{AllowedTotal: tc.total, GlobalIPCacheSize: tc.cache}
		failed = tc.failure
		c.collect()
		if got := c.rlAllowed.Snapshot().Count(); got != tc.wantCount {
			t.Errorf("allowed = %d, want %d", got, tc.wantCount)
		}
		if got := c.rlGlobalIPCacheSize.Snapshot().Value(); got != int64(tc.cache) {
			t.Errorf("cache size = %d, want %d", got, tc.cache)
		}
		if got := c.stateLifecycleFailure.Snapshot().Value(); got != tc.wantFailure {
			t.Errorf("failure active = %d, want %d", got, tc.wantFailure)
		}
	}
}
