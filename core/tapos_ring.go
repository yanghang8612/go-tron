package core

import (
	"sync"

	tcommon "github.com/tronprotocol/go-tron/common"
)

// vmTaposEntry is one generation-stamped slot of the 65,536-entry canonical
// TAPOS recent-block hash ring (16 bytes/entry = 1 MiB total, pointer-free).
type vmTaposEntry struct {
	gen   uint32
	found bool
	_     [3]byte
	hash  [8]byte
}

// vmTaposRing caches the 65,536-slot TAPOS recent-block hash ring across
// contiguous linear blocks on a canonical executor.
//
// Like vmBlockHashMemo, continuity across blocks is cryptographically gated on
// (blockNum == headBlock+1 && parentHash == headHash). Any fork, rewind,
// failed block, or first block bumps gen in O(1) to invalidate the entire ring
// without zeroing 1 MiB.
type vmTaposRing struct {
	mu            sync.Mutex
	gen           uint32
	preparedBlock uint64
	hasPrepared   bool
	headBlock     uint64
	headHash      tcommon.Hash
	hasHead       bool
	entries       [65536]vmTaposEntry
}

func (m *vmTaposRing) resetLocked() {
	m.gen++
	if m.gen == 0 {
		clear(m.entries[:])
		m.gen = 1
	}
	m.preparedBlock = 0
	m.hasPrepared = false
	m.headBlock = 0
	m.headHash = tcommon.Hash{}
	m.hasHead = false
}

func (m *vmTaposRing) reset() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.resetLocked()
	m.mu.Unlock()
}

// prepareBlock retains the 65,536-slot canonical ring across contiguous linear
// blocks (where parentHash cryptographically matches the previously applied
// canonical head) and invalidates the entire ring in O(1) on any discontinuity,
// fork, rollback, or first block.
func (m *vmTaposRing) prepareBlock(blockNum uint64, parentHash tcommon.Hash) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if blockNum > 0 && m.hasHead && blockNum == m.headBlock+1 && parentHash == m.headHash {
		m.hasHead = false
		m.preparedBlock = blockNum
		m.hasPrepared = true
		slot := uint16((blockNum - 1) & 0xFFFF)
		var h [8]byte
		copy(h[:], parentHash[8:16])
		m.entries[slot] = vmTaposEntry{
			gen:   m.gen,
			found: true,
			hash:  h,
		}
		m.mu.Unlock()
		return
	}
	m.resetLocked()
	m.preparedBlock = blockNum
	m.hasPrepared = true
	m.mu.Unlock()
}

// markApplied records a successfully applied canonical block so the immediate
// child block retains the ring in O(1) and sees the new block's TAPOS slot
// without touching blockbuffer or Pebble. If markApplied is called without a
// matching prepareBlock(blockNum, ...), the ring resets before recording the
// single new slot so stale entries from an earlier height cannot survive.
func (m *vmTaposRing) markApplied(blockNum uint64, blockHash tcommon.Hash) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if !m.hasPrepared || m.preparedBlock != blockNum {
		m.resetLocked()
	}
	m.hasPrepared = false
	m.preparedBlock = 0
	m.headBlock = blockNum
	m.headHash = blockHash
	m.hasHead = true
	slot := uint16(blockNum & 0xFFFF)
	var h [8]byte
	copy(h[:], blockHash[8:16])
	m.entries[slot] = vmTaposEntry{
		gen:   m.gen,
		found: true,
		hash:  h,
	}
	m.mu.Unlock()
}

func (m *vmTaposRing) lookup(slot uint16) ([8]byte, bool, bool) {
	if m == nil {
		return [8]byte{}, false, false
	}
	m.mu.Lock()
	gen := m.gen
	if gen == 0 {
		m.mu.Unlock()
		return [8]byte{}, false, false
	}
	e := m.entries[slot]
	m.mu.Unlock()
	if e.gen == gen {
		return e.hash, e.found, true
	}
	return [8]byte{}, false, false
}

func (m *vmTaposRing) remember(slot uint16, hash [8]byte, found bool) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if m.gen != 0 {
		m.entries[slot] = vmTaposEntry{
			gen:   m.gen,
			found: found,
			hash:  hash,
		}
	}
	m.mu.Unlock()
}
