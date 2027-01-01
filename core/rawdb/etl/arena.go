package etl

import (
	"sync"
	"unsafe"
)

const (
	// collectorArenaChunkSize bounds each standard pooled arena chunk. Oversized
	// single allocations detach directly instead of growing the chunk slice.
	collectorArenaChunkSize = 64 << 10
	// collectorCopyArenaMaxSize caps copied Put/Delete rows packed into 64 KiB
	// arena chunks so chunk utilization stays >=80% and half-chunk rows cannot
	// double retained backing storage across spills.
	collectorCopyArenaMaxSize = collectorArenaChunkSize / 4
)

var collectorArenaPool = sync.Pool{New: func() any { return new(collectorByteArena) }}

// collectorByteArena owns stable chunks rather than one growing byte slice so
// entry key/value views never move while append expands the collector. Reset
// reuses every chunk after a successful spill, matching Erigon's compact
// sortable-buffer lifecycle without changing Collector's existing entry type.
type collectorByteArena struct {
	chunks   [][]byte
	chunk    int
	offset   int
	capacity int
}

type arenaCheckpoint struct {
	chunk    int
	offset   int
	chunks   int
	capacity int
}

func (a *collectorByteArena) checkpoint() arenaCheckpoint {
	return arenaCheckpoint{
		chunk:    a.chunk,
		offset:   a.offset,
		chunks:   len(a.chunks),
		capacity: a.capacity,
	}
}

func (a *collectorByteArena) rollback(cp arenaCheckpoint) {
	if a == nil {
		return
	}
	if len(a.chunks) > cp.chunks {
		clear(a.chunks[cp.chunks:])
		a.chunks = a.chunks[:cp.chunks]
	}
	a.chunk = cp.chunk
	a.offset = cp.offset
	a.capacity = cp.capacity
}

func (a *collectorByteArena) pooledBytes() int {
	if a == nil {
		return 0
	}
	return int(unsafe.Sizeof(*a)) + cap(a.chunks)*int(unsafe.Sizeof([]byte(nil))) + a.capacity
}

// alloc returns a capacity-clipped view that can contain prior spill data.
func (a *collectorByteArena) alloc(size int) []byte {
	if size == 0 {
		return nil
	}
	if size > collectorArenaChunkSize {
		// Detach oversized allocations directly so they neither advance a.chunk
		// past reusable 64 KiB chunks nor inflate the arena across spills.
		return make([]byte, size)
	}
	for a.chunk < len(a.chunks) {
		current := a.chunks[a.chunk]
		if len(current)-a.offset >= size {
			start := a.offset
			a.offset += size
			return current[start:a.offset:a.offset]
		}
		a.chunk++
		a.offset = 0
	}
	current := make([]byte, collectorArenaChunkSize)
	a.chunks = append(a.chunks, current)
	a.capacity += collectorArenaChunkSize
	a.chunk = len(a.chunks) - 1
	a.offset = size
	return current[:size:size]
}

func (a *collectorByteArena) reset() {
	if len(a.chunks) > 0 {
		dst := a.chunks[:0]
		for _, ch := range a.chunks {
			if len(ch) > collectorArenaChunkSize {
				a.capacity -= len(ch)
				continue
			}
			dst = append(dst, ch)
		}
		clear(a.chunks[len(dst):])
		a.chunks = dst
	}
	a.chunk = 0
	a.offset = 0
}

func (a *collectorByteArena) resetForNextSpill() {
	if a == nil {
		return
	}
	usedChunks := a.chunk
	if a.offset > 0 {
		usedChunks++
	}
	if usedChunks < len(a.chunks) {
		for _, ch := range a.chunks[usedChunks:] {
			a.capacity -= len(ch)
		}
		clear(a.chunks[usedChunks:])
		a.chunks = a.chunks[:usedChunks]
	}
	a.reset()
}

func (a *collectorByteArena) clearPayloads() {
	if a == nil {
		return
	}
	for _, ch := range a.chunks {
		clear(ch)
	}
}
