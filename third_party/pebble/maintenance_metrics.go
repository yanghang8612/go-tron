// Copyright 2026 The Pebble Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

package pebble

// MaintenanceMetrics is the engine state needed to schedule external
// maintenance. It excludes cache, table, WAL and object-provider statistics.
type MaintenanceMetrics struct {
	L0Sublevels    int32
	L0ReadAmp      int32 // Peak interval overlap, used by the write stall gate.
	MemTableCount  int64
	MemTableBytes  uint64
	CompactionDebt uint64
}

// MaintenanceMetrics returns a current scheduling observation under the DB
// mutex, using the same sources as Metrics. It does not collect cache metrics
// or walk table properties. Like Metrics, the caller must exclude Close.
func (d *DB) MaintenanceMetrics() MaintenanceMetrics {
	d.mu.Lock()
	defer d.mu.Unlock()
	var memBytes uint64
	for i := range d.mu.mem.queue {
		if m := d.mu.mem.queue[i]; m != nil && m.flushable != nil {
			memBytes += m.totalBytes()
		}
	}
	var amp int32
	if curr := d.mu.versions.currentVersion(); curr != nil && curr.L0Sublevels != nil {
		amp = int32(curr.L0Sublevels.ReadAmplification())
	}
	return MaintenanceMetrics{
		L0ReadAmp:      amp,
		L0Sublevels:    d.mu.versions.metrics.Levels[0].Sublevels,
		MemTableCount:  int64(len(d.mu.mem.queue)),
		MemTableBytes:  memBytes,
		CompactionDebt: d.mu.versions.picker.estimatedCompactionDebt(0),
	}
}
