package p2p

import (
	"sync/atomic"

	"github.com/tronprotocol/go-tron/p2p/discover"
)

// TrafficSnapshot holds cumulative P2P byte and packet counts matching
// libp2p TrafficStats.
type TrafficSnapshot struct {
	InBytes    int64
	OutBytes   int64
	InPackets  int64
	OutPackets int64
}

// TrafficCounter tracks cumulative bytes and packets in both directions.
type TrafficCounter struct {
	inBytes    atomic.Int64
	outBytes   atomic.Int64
	inPackets  atomic.Int64
	outPackets atomic.Int64
}

// AddIn records a received frame of size n bytes.
func (c *TrafficCounter) AddIn(n int) {
	if c == nil || n <= 0 {
		return
	}
	c.inPackets.Add(1)
	c.inBytes.Add(int64(n))
}

// AddOut records a transmitted frame of size n bytes.
func (c *TrafficCounter) AddOut(n int) {
	if c == nil || n <= 0 {
		return
	}
	c.outPackets.Add(1)
	c.outBytes.Add(int64(n))
}

// Snapshot returns an atomic-consistent best-effort copy of the counters.
func (c *TrafficCounter) Snapshot() TrafficSnapshot {
	if c == nil {
		return TrafficSnapshot{}
	}
	return TrafficSnapshot{
		InBytes:    c.inBytes.Load(),
		OutBytes:   c.outBytes.Load(),
		InPackets:  c.inPackets.Load(),
		OutPackets: c.outPackets.Load(),
	}
}

// TCPTraffic tracks wire-level TCP P2P frame bytes and packet counts across
// all connected peers (mirroring org.tron.p2p.stats.TrafficStats.tcp).
var TCPTraffic TrafficCounter

// TrafficStatsSnapshot returns the cumulative TCP and UDP P2P traffic stats.
func TrafficStatsSnapshot() (tcp, udp TrafficSnapshot) {
	tcp = TCPTraffic.Snapshot()
	inB, outB, inP, outP := discover.UDPTrafficSnapshot()
	udp = TrafficSnapshot{
		InBytes:    inB,
		OutBytes:   outB,
		InPackets:  inP,
		OutPackets: outP,
	}
	return tcp, udp
}
