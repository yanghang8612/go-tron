package log

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

const memStatsCacheTTL = 5 * time.Second

var memStatsCache struct {
	mu     sync.Mutex
	lastNS atomic.Int64
	alloc  atomic.Uint64
	sys    atomic.Uint64
}

// MemStatsSnapshot returns a cached (alloc, sys) pair in bytes, refreshing
// runtime.ReadMemStats at most once every 5 seconds so periodic progress logs
// carry Erigon-style memory telemetry with negligible STW overhead.
func MemStatsSnapshot() (alloc, sys uint64) {
	nowNS := time.Now().UnixNano()
	if last := memStatsCache.lastNS.Load(); last != 0 && nowNS-last < int64(memStatsCacheTTL) {
		return memStatsCache.alloc.Load(), memStatsCache.sys.Load()
	}
	memStatsCache.mu.Lock()
	defer memStatsCache.mu.Unlock()
	nowNS = time.Now().UnixNano()
	if last := memStatsCache.lastNS.Load(); last != 0 && nowNS-last < int64(memStatsCacheTTL) {
		return memStatsCache.alloc.Load(), memStatsCache.sys.Load()
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	memStatsCache.alloc.Store(ms.Alloc)
	memStatsCache.sys.Store(ms.Sys)
	memStatsCache.lastNS.Store(nowNS)
	return ms.Alloc, ms.Sys
}

// AppendMemStats appends Erigon-style "alloc" and "sys" fields to ctx.
func AppendMemStats(ctx []any) []any {
	alloc, sys := MemStatsSnapshot()
	return append(ctx, "alloc", Bytes(alloc), "sys", Bytes(sys))
}
