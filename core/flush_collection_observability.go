package core

import "github.com/ethereum/go-ethereum/metrics"

type flushCollectionEnd uint8

const (
	flushCollectionQueued flushCollectionEnd = iota
	flushCollectionTimeout
	flushCollectionClosed
)

var flushCollectionCounters = func() [3]*metrics.Counter {
	var counters [3]*metrics.Counter
	for i, name := range [...]string{"queued_snapshot", "window_timeout", "queue_closed"} {
		counters[i] = metrics.NewRegisteredCounter("chain/flush/collect/"+name, nil)
	}
	return counters
}()
var (
	flushInlineUnavailable           = metrics.NewRegisteredCounter("chain/flush/inline/not_started_or_closed", nil)
	flushInlineFull                  = metrics.NewRegisteredCounter("chain/flush/inline/queue_full", nil)
	flushCollectionExpeditedCounter  = metrics.NewRegisteredCounter("chain/flush/collect/expedited_backpressure", nil)
	bufferBackpressureSoftLimitGauge = metrics.NewRegisteredGauge("blockbuffer/backpressure/soft_limit_bytes", nil)
	bufferBackpressureHardLimitGauge = metrics.NewRegisteredGauge("blockbuffer/backpressure/hard_limit_bytes", nil)
	bufferBackpressureUnsolidGauge   = metrics.NewRegisteredGauge("blockbuffer/backpressure/unsolidified_bytes", nil)
	bufferBackpressureExpediteCount  = metrics.NewRegisteredCounter("blockbuffer/backpressure/expedite_flushes", nil)
	bufferBackpressureSyncCount      = metrics.NewRegisteredCounter("blockbuffer/backpressure/sync_flushes", nil)
	bufferBackpressureSyncNanos      = metrics.NewRegisteredCounter("blockbuffer/backpressure/sync_flush_nanos", nil)
)
