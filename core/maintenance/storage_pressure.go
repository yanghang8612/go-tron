package maintenance

import "time"

// StoragePressure is a bounded snapshot of the foreground database's write
// pressure. It describes the storage engine, not the utilization or spare
// bandwidth of its underlying (possibly shared) device. An unavailable sample
// must not be interpreted as an idle database.
type StoragePressure struct {
	Available bool
	SampledAt time.Time

	WriteStalled bool
	StallCount   uint64
	// StallDuration accumulates completed write stalls. A stall still in
	// progress is represented by WriteStalled and is not included here yet.
	StallDuration time.Duration

	L0Sublevels                 int
	L0ReadAmp                   int
	L0CompactionThreshold       int
	L0StopWritesThreshold       int
	MemTableCount               int64
	MemTableBytes               uint64
	MemTableSizeBytes           uint64
	MemTableStopWritesThreshold int
	CompactionDebt              uint64

	// Device observations are optional and independent of engine availability.
	// A shared device includes the I/O of other databases and processes.
	DeviceAvailable  bool
	DeviceSampledAt  time.Time
	DeviceBusyPPM    uint64
	DeviceQueueMilli uint64
	DeviceAwait      time.Duration
}

func (p StoragePressure) l0Overlap() int {
	// Legacy samples only reported the sublevel count. A non-empty L0
	// always has positive overlap on a live Pebble version.
	if p.L0ReadAmp == 0 && p.L0Sublevels > 0 {
		return p.L0Sublevels
	}
	return p.L0ReadAmp
}

// HardLimitReached rejects new optional heavy work when a fresh engine sample
// shows foreground writes stalled or approaching their engine stop thresholds.
// Missing or stale engine measurements and device utilization alone do not
// prove a hard limit. This is an instantaneous admission check, not a limit on
// work or I/O already in flight; callers must budget those jobs separately.
func (p StoragePressure) HardLimitReached(now time.Time) bool {
	if !p.Available || p.SampledAt.IsZero() {
		return false
	}
	age := now.Sub(p.SampledAt)
	if age > 15*time.Second || age < -time.Second {
		return false
	}
	if p.WriteStalled {
		return true
	}
	if p.MemTableStopWritesThreshold > 0 {
		// One mutable arena remains allocated even after a complete drain.
		limitMultiplier := max(2, p.MemTableStopWritesThreshold-1)
		// Pebble's makeRoomForWrite enforces memtable stop-writes on total
		// queued bytes (MemTableStopWritesThreshold * MemTableSize), NOT raw
		// queue length: during initial startup ramp (256 KiB -> 512 KiB -> ...
		// -> 16 MiB) on a 256 MiB MemTableSize, len(mem.queue) legitimately
		// reaches 7+ while total queued bytes remain below passedFlushThreshold
		// (MemTableSize/2 = 128 MiB). Checking count alone would deadlock
		// foreground writers waiting for Pebble to flush while Pebble waits for
		// more writes to reach MemTableSize/2.
		if p.MemTableSizeBytes > 0 {
			if p.MemTableBytes/p.MemTableSizeBytes >= uint64(limitMultiplier) {
				return true
			}
		} else if p.MemTableCount >= int64(limitMultiplier) {
			return true
		}
	}
	if p.L0StopWritesThreshold > 0 {
		// Compute floor(3*stop/4) without overflowing an otherwise valid int.
		stop := p.L0StopWritesThreshold
		limit := max(1, (stop/4)*3+(stop%4)*3/4)
		return p.l0Overlap() >= limit
	}
	return false
}
