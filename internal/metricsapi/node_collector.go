package metricsapi

import (
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
)

const defaultCollectionInterval = 3 * time.Second

// APIRateLimitSnapshot holds the rate-limiter counters published by NodeCollector.
type APIRateLimitSnapshot struct {
	AllowedTotal      uint64
	RejectedEndpoint  uint64
	RejectedGlobalIP  uint64
	RejectedGlobal    uint64
	HTTPAllowed       uint64
	HTTPRejected      uint64
	JSONRPCAllowed    uint64
	JSONRPCRejected   uint64
	GRPCAllowed       uint64
	GRPCRejected      uint64
	GlobalIPCacheSize int
}

// NodeSources contains concurrency-safe snapshots of the node's core state.
// Function fields keep this package independent of the chain, P2P and sync
// implementations and make the collection loop cheap to test.
type NodeSources struct {
	// RefreshMaintenanceMetrics publishes open spans without adding a goroutine.
	RefreshMaintenanceMetrics   func()
	HeadBlock                   func() uint64
	SolidifiedBlock             func() int64
	LowestBlock                 func() uint64
	MuHashHeadBlock             func() uint64
	ConnectedPeers              func() int
	HandshakedPeers             func() int
	PendingTransactions         func() int
	Syncing                     func() bool
	SyncRemainingBlocks         func() (int64, bool)
	P2PTraffic                  func() (tcpInBytes, tcpOutBytes, tcpInPkts, tcpOutPkts, udpInBytes, udpOutBytes, udpInPkts, udpOutPkts int64)
	APIRateLimitStats           func() APIRateLimitSnapshot
	StateLifecycleFailureActive func() bool
}

// NodeCollector periodically publishes the most useful operator-level node
// gauges and counters. It implements node.Lifecycle.
type NodeCollector struct {
	sources  NodeSources
	interval time.Duration

	headBlock             *metrics.Gauge
	solidifiedBlock       *metrics.Gauge
	solidifiedLag         *metrics.Gauge
	lowestBlock           *metrics.Gauge
	muHashHeadBlock       *metrics.Gauge
	connectedPeers        *metrics.Gauge
	handshakedPeers       *metrics.Gauge
	pendingTxs            *metrics.Gauge
	syncing               *metrics.Gauge
	syncRemaining         *metrics.Gauge
	tcpInBytes            *metrics.Gauge
	tcpOutBytes           *metrics.Gauge
	tcpInPackets          *metrics.Gauge
	tcpOutPackets         *metrics.Gauge
	udpInBytes            *metrics.Gauge
	udpOutBytes           *metrics.Gauge
	udpInPackets          *metrics.Gauge
	udpOutPackets         *metrics.Gauge
	stateLifecycleFailure *metrics.Gauge
	rlAllowed             *metrics.Counter
	rlRejEndpoint         *metrics.Counter
	rlRejIP               *metrics.Counter
	rlRejGlobal           *metrics.Counter
	rlHTTPAllowed         *metrics.Counter
	rlHTTPRej             *metrics.Counter
	rlJSONRPCAllowed      *metrics.Counter
	rlJSONRPCRej          *metrics.Counter
	rlGRPCAllowed         *metrics.Counter
	rlGRPCRej             *metrics.Counter
	rlGlobalIPCacheSize   *metrics.Gauge

	mu       sync.Mutex
	started  bool
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
}

// NewNodeCollector constructs a collector backed by the process-wide registry.
func NewNodeCollector(sources NodeSources) *NodeCollector {
	return newNodeCollector(sources, metrics.DefaultRegistry, defaultCollectionInterval)
}

func newNodeCollector(sources NodeSources, registry metrics.Registry, interval time.Duration) *NodeCollector {
	return &NodeCollector{
		sources:               sources,
		interval:              interval,
		headBlock:             metrics.NewRegisteredGauge("chain/head/block", registry),
		solidifiedBlock:       metrics.NewRegisteredGauge("chain/solidified/block", registry),
		solidifiedLag:         metrics.NewRegisteredGauge("chain/solidified/lag", registry),
		lowestBlock:           metrics.NewRegisteredGauge("chain/lowest/block", registry),
		muHashHeadBlock:       metrics.NewRegisteredGauge("state/muhash/head/block", registry),
		connectedPeers:        metrics.NewRegisteredGauge("p2p/peers/connected", registry),
		handshakedPeers:       metrics.NewRegisteredGauge("p2p/peers/handshaked", registry),
		pendingTxs:            metrics.NewRegisteredGauge("txpool/pending", registry),
		syncing:               metrics.NewRegisteredGauge("sync/active", registry),
		syncRemaining:         metrics.NewRegisteredGauge("sync/remaining/blocks", registry),
		tcpInBytes:            metrics.NewRegisteredGauge("p2p/traffic/tcp/in/bytes", registry),
		tcpOutBytes:           metrics.NewRegisteredGauge("p2p/traffic/tcp/out/bytes", registry),
		tcpInPackets:          metrics.NewRegisteredGauge("p2p/traffic/tcp/in/packets", registry),
		tcpOutPackets:         metrics.NewRegisteredGauge("p2p/traffic/tcp/out/packets", registry),
		udpInBytes:            metrics.NewRegisteredGauge("p2p/traffic/udp/in/bytes", registry),
		udpOutBytes:           metrics.NewRegisteredGauge("p2p/traffic/udp/out/bytes", registry),
		udpInPackets:          metrics.NewRegisteredGauge("p2p/traffic/udp/in/packets", registry),
		udpOutPackets:         metrics.NewRegisteredGauge("p2p/traffic/udp/out/packets", registry),
		stateLifecycleFailure: metrics.NewRegisteredGauge("state/lifecycle/failure_active", registry),
		rlAllowed:             metrics.NewRegisteredCounter("api/ratelimit/allowed", registry),
		rlRejEndpoint:         metrics.NewRegisteredCounter("api/ratelimit/rejected/endpoint", registry),
		rlRejIP:               metrics.NewRegisteredCounter("api/ratelimit/rejected/ip", registry),
		rlRejGlobal:           metrics.NewRegisteredCounter("api/ratelimit/rejected/global", registry),
		rlHTTPAllowed:         metrics.NewRegisteredCounter("api/ratelimit/http/allowed", registry),
		rlHTTPRej:             metrics.NewRegisteredCounter("api/ratelimit/http/rejected", registry),
		rlJSONRPCAllowed:      metrics.NewRegisteredCounter("api/ratelimit/jsonrpc/allowed", registry),
		rlJSONRPCRej:          metrics.NewRegisteredCounter("api/ratelimit/jsonrpc/rejected", registry),
		rlGRPCAllowed:         metrics.NewRegisteredCounter("api/ratelimit/grpc/allowed", registry),
		rlGRPCRej:             metrics.NewRegisteredCounter("api/ratelimit/grpc/rejected", registry),
		rlGlobalIPCacheSize:   metrics.NewRegisteredGauge("api/ratelimit/global_ip_cache_size", registry),
		stop:                  make(chan struct{}),
		done:                  make(chan struct{}),
	}
}

// Start publishes an initial snapshot and begins periodic collection.
func (c *NodeCollector) Start() error {
	c.mu.Lock()
	if c.started {
		c.mu.Unlock()
		return nil
	}
	c.started = true
	c.mu.Unlock()

	c.collect()
	go func() {
		defer close(c.done)
		ticker := time.NewTicker(c.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				c.collect()
			case <-c.stop:
				return
			}
		}
	}()
	return nil
}

// Stop ends periodic collection. Calling Stop before Start is a safe no-op.
func (c *NodeCollector) Stop() error {
	c.mu.Lock()
	started := c.started
	c.mu.Unlock()
	if !started {
		return nil
	}
	c.stopOnce.Do(func() { close(c.stop) })
	<-c.done
	return nil
}

func (c *NodeCollector) collect() {
	if c.sources.RefreshMaintenanceMetrics != nil {
		c.sources.RefreshMaintenanceMetrics()
	}
	var head int64
	if c.sources.HeadBlock != nil {
		head = clampUint64(c.sources.HeadBlock())
		c.headBlock.Update(head)
	}
	if c.sources.SolidifiedBlock != nil {
		solidified := c.sources.SolidifiedBlock()
		if solidified < 0 {
			solidified = 0
		}
		c.solidifiedBlock.Update(solidified)
		lag := head - solidified
		if lag < 0 {
			lag = 0
		}
		c.solidifiedLag.Update(lag)
	}
	if c.sources.LowestBlock != nil {
		c.lowestBlock.Update(clampUint64(c.sources.LowestBlock()))
	}
	if c.sources.MuHashHeadBlock != nil {
		c.muHashHeadBlock.Update(clampUint64(c.sources.MuHashHeadBlock()))
	}
	if c.sources.ConnectedPeers != nil {
		c.connectedPeers.Update(int64(c.sources.ConnectedPeers()))
	}
	if c.sources.HandshakedPeers != nil {
		c.handshakedPeers.Update(int64(c.sources.HandshakedPeers()))
	}
	if c.sources.PendingTransactions != nil {
		c.pendingTxs.Update(int64(c.sources.PendingTransactions()))
	}
	if c.sources.Syncing != nil && c.sources.Syncing() {
		c.syncing.Update(1)
	} else {
		c.syncing.Update(0)
	}
	remaining := int64(0)
	if c.sources.SyncRemainingBlocks != nil {
		if value, ok := c.sources.SyncRemainingBlocks(); ok && value > 0 {
			remaining = value
		}
	}
	c.syncRemaining.Update(remaining)
	if c.sources.P2PTraffic != nil {
		tiB, toB, tiP, toP, uiB, uoB, uiP, uoP := c.sources.P2PTraffic()
		c.tcpInBytes.Update(tiB)
		c.tcpOutBytes.Update(toB)
		c.tcpInPackets.Update(tiP)
		c.tcpOutPackets.Update(toP)
		c.udpInBytes.Update(uiB)
		c.udpOutBytes.Update(uoB)
		c.udpInPackets.Update(uiP)
		c.udpOutPackets.Update(uoP)
	}
	if c.sources.StateLifecycleFailureActive != nil && c.sources.StateLifecycleFailureActive() {
		c.stateLifecycleFailure.Update(1)
	} else {
		c.stateLifecycleFailure.Update(0)
	}
	if c.sources.APIRateLimitStats != nil {
		st := c.sources.APIRateLimitStats()
		advanceCounter(c.rlAllowed, st.AllowedTotal)
		advanceCounter(c.rlRejEndpoint, st.RejectedEndpoint)
		advanceCounter(c.rlRejIP, st.RejectedGlobalIP)
		advanceCounter(c.rlRejGlobal, st.RejectedGlobal)
		advanceCounter(c.rlHTTPAllowed, st.HTTPAllowed)
		advanceCounter(c.rlHTTPRej, st.HTTPRejected)
		advanceCounter(c.rlJSONRPCAllowed, st.JSONRPCAllowed)
		advanceCounter(c.rlJSONRPCRej, st.JSONRPCRejected)
		advanceCounter(c.rlGRPCAllowed, st.GRPCAllowed)
		advanceCounter(c.rlGRPCRej, st.GRPCRejected)
		c.rlGlobalIPCacheSize.Update(int64(st.GlobalIPCacheSize))
	}
}

// The collector is the sole writer. Ignore repeated or older snapshots so
// a cumulative metric never decreases or double-counts a scrape.
func advanceCounter(counter *metrics.Counter, value uint64) {
	if delta := clampUint64(value) - counter.Snapshot().Count(); delta > 0 {
		counter.Inc(delta)
	}
}

func clampUint64(value uint64) int64 {
	const maxInt64 = int64(^uint64(0) >> 1)
	if value > uint64(maxInt64) {
		return maxInt64
	}
	return int64(value)
}
