package vm

import (
	"bytes"

	tcommon "github.com/tronprotocol/go-tron/common"
)

// Java Storage caches by DataWord and commits the physical row captured at
// insertion. Cached reads can affect the HashMap traversal of dirty rows when
// two distinct dirty slots map to the same physical storage row.
type legacyStorageRow struct {
	key          tcommon.Hash
	value        tcommon.Hash
	initialValue tcommon.Hash
	beforeWidth  uint8 // zero if absent, otherwise the physical byte length plus one
	dirty        bool
}

func encodeLegacyBeforeWidth(hasBefore, before32 bool, beforeNon32 []byte) uint8 {
	if len(beforeNon32) > tcommon.HashLength {
		panic("legacy storage before-image exceeds one word")
	}
	if !hasBefore {
		return 0
	}
	if before32 {
		return tcommon.HashLength + 1
	}
	if len(beforeNon32) == tcommon.HashLength {
		panic("legacy storage full-word before-image requires before32")
	}
	return uint8(len(beforeNon32) + 1)
}

// StateDB right-aligns the raw bytes in initialValue. The width preserves
// leading zeroes and distinguishes a present empty row from an absent row.
func (r legacyStorageRow) decodeBeforeImage() (hasBefore, before32 bool, beforeNon32 []byte) {
	switch r.beforeWidth {
	case 0:
		return false, false, nil
	case 1:
		return true, false, []byte{}
	case tcommon.HashLength + 1:
		return true, true, nil
	default:
		n := int(r.beforeWidth) - 1
		return true, false, bytes.Clone(r.initialValue[tcommon.HashLength-n:])
	}
}

type legacyOrderOp struct {
	slot   tcommon.Hash
	isCopy bool
}

type legacyStorageCache struct {
	addr            tcommon.Address
	rows            map[tcommon.Hash]legacyStorageRow
	rowsHighWater   int
	owners          map[tcommon.Hash]tcommon.Hash
	ownersHighWater int
	orderOps        []legacyOrderOp
	dirtySlots      []tcommon.Hash
	touchedDepth    int
}

const (
	legacyStoragePoolMaxCaches = 16
	// Align map retention with Go's 7/8 SwissTable load boundary for a 128-slot
	// table (~20.6 KiB): retains heavy 22M DApp and 50M-88M DeFi single-contract
	// working sets without per-tx map growth churn while keeping clear() bounded
	// for 8-28 slot txs. Keeping legacyStorageSmallResetLimit = 7 (< 8-slot
	// SwissTable group width) guarantees an 8/8-full group — and thus persistent
	// delete tombstones — can never form on the O(k) delete fast path.
	legacyStorageMaxRetainMapRows   = 112
	legacyStorageMaxRetainOwnerRows = 28
	legacyStorageSmallResetLimit    = 7
	legacyStorageMaxRetainSliceRows = 128
	legacyStorageMaxRetainOps       = 256
)

func newLegacyJavaHashMap() *javaHashMap[tcommon.Hash] {
	return newJavaHashMap(func(key tcommon.Hash) int32 {
		h := int32(1) // java.util.Arrays.hashCode(byte[])
		for _, b := range key {
			h = h*31 + int32(int8(b))
		}
		return h
	}, func(a, b tcommon.Hash) int { return bytes.Compare(a[:], b[:]) }, nil)
}

func newLegacyStorageCache() *legacyStorageCache {
	return &legacyStorageCache{
		rows: make(map[tcommon.Hash]legacyStorageRow, 8),
	}
}

func (c *legacyStorageCache) reset() {
	c.addr = tcommon.Address{}
	c.touchedDepth = 0
	if len(c.rows) > legacyStorageMaxRetainMapRows || c.rowsHighWater > legacyStorageMaxRetainMapRows {
		c.rows = make(map[tcommon.Hash]legacyStorageRow, 8)
	} else if len(c.rows) > 0 || c.rowsHighWater > 0 {
		if len(c.rows) <= legacyStorageSmallResetLimit && c.rowsHighWater <= legacyStorageSmallResetLimit && len(c.orderOps) <= legacyStorageSmallResetLimit*2 {
			for _, op := range c.orderOps {
				if !op.isCopy {
					delete(c.rows, op.slot)
				}
			}
			if len(c.rows) > 0 {
				clear(c.rows)
			}
		} else {
			clear(c.rows)
		}
	}
	c.rowsHighWater = 0
	if len(c.owners) > legacyStorageMaxRetainOwnerRows || c.ownersHighWater > legacyStorageMaxRetainOwnerRows {
		c.owners = nil
	} else if len(c.owners) > 0 || c.ownersHighWater > 0 {
		clear(c.owners)
	}
	c.ownersHighWater = 0
	if cap(c.orderOps) > legacyStorageMaxRetainOps {
		c.orderOps = nil
	} else {
		c.orderOps = c.orderOps[:0]
	}
	if cap(c.dirtySlots) > legacyStorageMaxRetainSliceRows {
		c.dirtySlots = nil
	} else {
		c.dirtySlots = c.dirtySlots[:0]
	}
}

func (c *legacyStorageCache) put(slot tcommon.Hash, row legacyStorageRow) {
	prev, exists := c.rows[slot]
	if !exists {
		c.orderOps = append(c.orderOps, legacyOrderOp{slot: slot})
	}
	if row.dirty && (!exists || !prev.dirty) {
		c.dirtySlots = append(c.dirtySlots, slot)
	}
	c.rows[slot] = row
	if len(c.rows) > c.rowsHighWater {
		c.rowsHighWater = len(c.rows)
	}
}

func (c *legacyStorageCache) putNewClean(slot tcommon.Hash, row legacyStorageRow) {
	c.orderOps = append(c.orderOps, legacyOrderOp{slot: slot})
	c.rows[slot] = row
	if len(c.rows) > c.rowsHighWater {
		c.rowsHighWater = len(c.rows)
	}
}

func (c *legacyStorageCache) putDirty(slot tcommon.Hash, row legacyStorageRow, exists, prevDirty bool) {
	if !exists {
		c.orderOps = append(c.orderOps, legacyOrderOp{slot: slot})
	}
	if !exists || !prevDirty {
		c.dirtySlots = append(c.dirtySlots, slot)
	}
	c.rows[slot] = row
	if len(c.rows) > c.rowsHighWater {
		c.rowsHighWater = len(c.rows)
	}
}

// claim guards even a storage read that finds no backing row.
func (c *legacyStorageCache) claim(row, slot tcommon.Hash) (ok bool, added bool) {
	if owner, exists := c.owners[row]; exists {
		return owner == slot, false
	}
	if c.owners == nil {
		c.owners = make(map[tcommon.Hash]tcommon.Hash, 8)
	}
	c.owners[row] = slot
	if len(c.owners) > c.ownersHighWater {
		c.ownersHighWater = len(c.owners)
	}
	return true, true
}

func (c *legacyStorageCache) hasDirtyPhysicalCollision() bool {
	n := len(c.dirtySlots)
	if n < 2 {
		return false
	}
	if n <= 8 {
		for i := 0; i < n; i++ {
			ki := c.rows[c.dirtySlots[i]].key
			for j := i + 1; j < n; j++ {
				if c.rows[c.dirtySlots[j]].key == ki {
					return true
				}
			}
		}
		return false
	}
	seen := make(map[tcommon.Hash]struct{}, n)
	for _, slot := range c.dirtySlots {
		key := c.rows[slot].key
		if _, dup := seen[key]; dup {
			return true
		}
		seen[key] = struct{}{}
	}
	return false
}

func (c *legacyStorageCache) commit(publish func(legacyStorageRow) error) error {
	return c.commitWithSlot(func(_ tcommon.Hash, row legacyStorageRow) error {
		return publish(row)
	})
}

func (c *legacyStorageCache) commitWithSlot(publish func(slot tcommon.Hash, row legacyStorageRow) error) error {
	if len(c.dirtySlots) == 0 {
		return nil
	}
	if !c.hasDirtyPhysicalCollision() {
		// All dirty slots target distinct physical storage rows. StateDB records
		// each distinct physical key independently and sorts dirty keys on commit,
		// so publication order is strictly commutative with zero HashMap overhead.
		for _, slot := range c.dirtySlots {
			row := c.rows[slot]
			if row.dirty {
				if err := publish(slot, row); err != nil {
					return err
				}
			}
		}
		return nil
	}
	// Exact Java HashMap order replay when two distinct dirty slots collide on
	// the same physical row key (including multi-level copyForChild re-hashing).
	hm := newLegacyJavaHashMap()
	for _, op := range c.orderOps {
		if op.isCopy {
			if hm.size > 0 {
				order := hm.iterationOrder()
				hm = newLegacyJavaHashMap()
				for _, s := range order {
					hm.put(s)
				}
			}
			continue
		}
		hm.put(op.slot)
	}
	for _, slot := range hm.iterationOrder() {
		row := c.rows[slot]
		if row.dirty {
			if err := publish(slot, row); err != nil {
				return err
			}
		}
	}
	return nil
}

type legacyJournalKind uint8

const (
	legacyJournalNewCache legacyJournalKind = iota + 1
	legacyJournalTouchDepth
	legacyJournalPut
	legacyJournalClaim
)

type legacyJournalEntry struct {
	kind         legacyJournalKind
	cache        *legacyStorageCache
	slot         tcommon.Hash // slot for put, physical row for claim
	prevRow      legacyStorageRow
	hadPrev      bool
	prevDepth    int
	prevOrderLen int
	prevDirtyLen int
}

// legacyStorageState maintains the active transaction's per-contract legacy
// storage caches in place with an undo journal instead of eagerly deep-copying
// javaHashMap caches on every nested CALL frame. Pooled on TVM across
// transactions to eliminate per-call heap churn.
type legacyStorageState struct {
	depth           int
	caches          map[tcommon.Address]*legacyStorageCache
	cachesHighWater int
	lastCache       *legacyStorageCache
	active          []*legacyStorageCache
	pool            []*legacyStorageCache
	journal         []legacyJournalEntry
	touchedStack    []*legacyStorageCache
}

func (s *legacyStorageState) borrowCache(addr tcommon.Address, depth int) *legacyStorageCache {
	var c *legacyStorageCache
	if n := len(s.pool); n > 0 {
		c = s.pool[n-1]
		s.pool[n-1] = nil
		s.pool = s.pool[:n-1]
	} else {
		c = newLegacyStorageCache()
	}
	c.addr = addr
	c.touchedDepth = depth
	return c
}

func (s *legacyStorageState) releaseCache(c *legacyStorageCache) {
	if c == nil {
		return
	}
	c.reset()
	if len(s.pool) < legacyStoragePoolMaxCaches {
		s.pool = append(s.pool, c)
	}
}

func (s *legacyStorageState) resetAll() {
	s.lastCache = nil
	dropCachesMap := len(s.caches) > legacyStoragePoolMaxCaches || s.cachesHighWater > legacyStoragePoolMaxCaches
	deleteFromCaches := !dropCachesMap && len(s.caches) > 0
	for _, c := range s.active {
		if deleteFromCaches {
			delete(s.caches, c.addr)
		}
		s.releaseCache(c)
	}
	if len(s.active) > 0 {
		clear(s.active)
	}
	if cap(s.active) > legacyStoragePoolMaxCaches {
		s.active = nil
	} else {
		s.active = s.active[:0]
	}
	if dropCachesMap {
		s.caches = nil
	} else if len(s.caches) > 0 {
		clear(s.caches)
	}
	s.cachesHighWater = 0
	if len(s.journal) > 0 {
		clear(s.journal)
	}
	if cap(s.journal) > legacyStorageMaxRetainOps {
		s.journal = nil
	} else {
		s.journal = s.journal[:0]
	}
	if len(s.touchedStack) > 0 {
		clear(s.touchedStack)
	}
	if cap(s.touchedStack) > legacyStorageMaxRetainSliceRows {
		s.touchedStack = nil
	} else {
		s.touchedStack = s.touchedStack[:0]
	}
	s.depth = 0
}

func (s *legacyStorageState) rollbackTo(journalMark, touchedMark int) {
	s.lastCache = nil
	for i := len(s.journal) - 1; i >= journalMark; i-- {
		e := &s.journal[i]
		c := e.cache
		switch e.kind {
		case legacyJournalNewCache:
			if len(s.caches) > 0 {
				delete(s.caches, c.addr)
			}
			if n := len(s.active); n > 0 && s.active[n-1] == c {
				s.active[n-1] = nil
				s.active = s.active[:n-1]
			} else {
				for j, item := range s.active {
					if item == c {
						copy(s.active[j:], s.active[j+1:])
						s.active[len(s.active)-1] = nil
						s.active = s.active[:len(s.active)-1]
						break
					}
				}
			}
			s.releaseCache(c)
		case legacyJournalTouchDepth:
			c.touchedDepth = e.prevDepth
			c.orderOps = c.orderOps[:e.prevOrderLen]
		case legacyJournalPut:
			if e.hadPrev {
				c.rows[e.slot] = e.prevRow
			} else {
				delete(c.rows, e.slot)
				c.orderOps = c.orderOps[:e.prevOrderLen]
			}
			c.dirtySlots = c.dirtySlots[:e.prevDirtyLen]
		case legacyJournalClaim:
			delete(c.owners, e.slot)
		}
		*e = legacyJournalEntry{}
	}
	s.journal = s.journal[:journalMark]
	clear(s.touchedStack[touchedMark:])
	s.touchedStack = s.touchedStack[:touchedMark]
}

type legacyStorageFrameMark struct {
	depth       int
	journalMark int
	touchedMark int
}

func (tvm *TVM) pushLegacyStorageFrame() legacyStorageFrameMark {
	s := tvm.legacyStorage
	if s == nil {
		s = tvm.legacyStoragePool
		if s == nil {
			s = &legacyStorageState{}
			tvm.legacyStoragePool = s
		}
		tvm.legacyStorage = s
	}
	s.depth++
	return legacyStorageFrameMark{
		depth:       s.depth,
		journalMark: len(s.journal),
		touchedMark: len(s.touchedStack),
	}
}

func (tvm *TVM) finishLegacyStorageFrame(mark legacyStorageFrameMark, snapshot int, outErr *error, completed bool) {
	s := tvm.legacyStorage
	frameOK := completed && *outErr == nil
	if mark.depth > 1 {
		if !frameOK {
			s.rollbackTo(mark.journalMark, mark.touchedMark)
		} else {
			// Promote caches touched or created in this frame to parent depth.
			// Keep entries on touchedStack so an eventual revert or success of
			// the parent frame also adjusts their depth cleanly.
			for i := mark.touchedMark; i < len(s.touchedStack); i++ {
				c := s.touchedStack[i]
				if c.touchedDepth == mark.depth {
					c.touchedDepth = mark.depth - 1
				}
			}
			if mark.depth == 2 {
				// Returning to the root frame: root revert discards all
				// caches via resetAll(), so committed child undo entries
				// are no longer needed and can be reclaimed immediately.
				clear(s.journal[mark.journalMark:])
				s.journal = s.journal[:mark.journalMark]
				clear(s.touchedStack[mark.touchedMark:])
				s.touchedStack = s.touchedStack[:mark.touchedMark]
			}
		}
		s.depth = mark.depth - 1
		return
	}

	// Root frame exit: publish dirty rows on success, then recycle state.
	if frameOK && len(s.active) > 0 {
		for _, cache := range s.active {
			if len(cache.dirtySlots) == 0 {
				continue
			}
			var err error
			if !cache.hasDirtyPhysicalCollision() {
				committer := tvm.StateDB.BeginLegacyTVMStorageCommit(cache.addr, true)
				for _, slot := range cache.dirtySlots {
					row := cache.rows[slot]
					if !row.dirty {
						continue
					}
					hasBefore, before32, beforeNon32 := row.decodeBeforeImage()
					if err = committer.WriteRowWithSlot(slot, row.key, row.value, row.initialValue, hasBefore, before32, beforeNon32); err != nil {
						break
					}
				}
			} else {
				committer := tvm.StateDB.BeginLegacyTVMStorageCommit(cache.addr, false)
				err = cache.commitWithSlot(func(slot tcommon.Hash, row legacyStorageRow) error {
					hasBefore, before32, beforeNon32 := row.decodeBeforeImage()
					return committer.WriteRowWithSlot(slot, row.key, row.value, row.initialValue, hasBefore, before32, beforeNon32)
				})
			}
			if err != nil {
				tvm.StateDB.RevertToSnapshot(snapshot)
				*outErr = err
				break
			}
		}
	}
	s.resetAll()
	tvm.legacyStorage = nil
}

func (tvm *TVM) enterLegacyStorageFrame(snapshot int, outErr *error, completed ...*bool) func() {
	mark := tvm.pushLegacyStorageFrame()
	return func() {
		done := len(completed) == 0 || (completed[0] != nil && *completed[0])
		tvm.finishLegacyStorageFrame(mark, snapshot, outErr, done)
	}
}

func (tvm *TVM) legacyStorageCache(addr tcommon.Address) (*legacyStorageCache, bool) {
	s := tvm.legacyStorage
	share := tvm.cfg.ShareLegacyStorage
	cache := s.lastCache
	if cache == nil || cache.addr != addr {
		if len(s.active) == 1 && s.active[0].addr == addr {
			cache = s.active[0]
			s.lastCache = cache
		} else if len(s.caches) > 0 {
			cache = s.caches[addr]
			if cache != nil {
				s.lastCache = cache
			}
		} else {
			cache = nil
		}
	}
	if cache != nil {
		if !share && cache.touchedDepth < s.depth {
			// Record copyForChild boundaries matching java-tron RepositoryImpl's
			// per-uncached-child copy semantics, without eagerly cloning maps.
			prevDepth := cache.touchedDepth
			prevOrderLen := len(cache.orderOps)
			if prevOrderLen > 0 {
				copies := s.depth - prevDepth
				for i := 0; i < copies; i++ {
					cache.orderOps = append(cache.orderOps, legacyOrderOp{isCopy: true})
				}
			}
			s.journal = append(s.journal, legacyJournalEntry{
				kind:         legacyJournalTouchDepth,
				cache:        cache,
				prevDepth:    prevDepth,
				prevOrderLen: prevOrderLen,
			})
			cache.touchedDepth = s.depth
			s.touchedStack = append(s.touchedStack, cache)
		}
		// Under ShareLegacyStorage (pre-EnergyLimit fork), mutations to a cache
		// created by an ancestor frame share the parent's Storage reference and
		// survive child reverts.
		recordMutations := !share && s.depth > 1
		return cache, recordMutations
	}

	cache = s.borrowCache(addr, s.depth)
	if len(s.active) > 0 {
		if s.caches == nil {
			s.caches = make(map[tcommon.Address]*legacyStorageCache, 8)
		}
		if len(s.caches) == 0 {
			for _, existing := range s.active {
				s.caches[existing.addr] = existing
			}
		}
		s.caches[addr] = cache
		if len(s.caches) > s.cachesHighWater {
			s.cachesHighWater = len(s.caches)
		}
	}
	s.lastCache = cache
	s.active = append(s.active, cache)
	if s.depth > 1 {
		s.journal = append(s.journal, legacyJournalEntry{
			kind:  legacyJournalNewCache,
			cache: cache,
		})
		s.touchedStack = append(s.touchedStack, cache)
	}
	// A newly created cache at s.depth > 1 is dropped wholesale by
	// legacyJournalNewCache if this frame reverts; per-slot undo is only needed
	// for sub-frames deeper than its creation frame.
	return cache, false
}

func (tvm *TVM) lookupLegacyStorage(addr tcommon.Address, slot tcommon.Hash) (tcommon.Hash, bool) {
	if tvm == nil || tvm.legacyStorage == nil {
		return tcommon.Hash{}, false
	}
	s := tvm.legacyStorage
	cache := s.lastCache
	if cache == nil || cache.addr != addr {
		if len(s.active) == 1 && s.active[0].addr == addr {
			cache = s.active[0]
		} else if len(s.caches) > 0 {
			cache = s.caches[addr]
		} else {
			cache = nil
		}
	}
	if cache != nil {
		if row, exists := cache.rows[slot]; exists {
			return row.value, true
		}
	}
	return tcommon.Hash{}, false
}

func (tvm *TVM) readLegacyStorage(addr tcommon.Address, slot tcommon.Hash) (tcommon.Hash, bool, error) {
	cache, recordMutations := tvm.legacyStorageCache(addr)
	row, cached := cache.rows[slot]
	if cached && !tvm.cfg.StorageAliasCheck {
		return row.value, true, nil
	}
	var (
		key         tcommon.Hash
		value       tcommon.Hash
		beforeNon32 []byte
		hasBefore   bool
		before32    bool
		exists      bool
		err         error
	)
	if tvm.cfg.StorageAliasCheck {
		key = tvm.StateDB.LegacyTVMStorageRowKey(addr, slot)
		ok, added := cache.claim(key, slot)
		if !ok {
			return tcommon.Hash{}, false, storageAliasTimeout
		}
		if added && recordMutations {
			tvm.legacyStorage.journal = append(tvm.legacyStorage.journal, legacyJournalEntry{
				kind:  legacyJournalClaim,
				cache: cache,
				slot:  key,
			})
		}
		if cached {
			return row.value, true, nil
		}
		value, beforeNon32, hasBefore, before32, exists, err = tvm.StateDB.ReadLegacyTVMStorageRow(addr, slot, key)
	} else {
		key, value, beforeNon32, hasBefore, before32, exists, err = tvm.StateDB.ReadLegacyTVMStorageSlot(addr, slot)
	}
	if exists {
		if recordMutations {
			tvm.legacyStorage.journal = append(tvm.legacyStorage.journal, legacyJournalEntry{
				kind:         legacyJournalPut,
				cache:        cache,
				slot:         slot,
				hadPrev:      false,
				prevOrderLen: len(cache.orderOps),
				prevDirtyLen: len(cache.dirtySlots),
			})
		}
		cache.putNewClean(slot, legacyStorageRow{
			key:          key,
			value:        value,
			initialValue: value,
			beforeWidth:  encodeLegacyBeforeWidth(hasBefore, before32, beforeNon32),
		})
	}
	return value, exists, err
}

func (tvm *TVM) writeLegacyStorage(addr tcommon.Address, slot, value tcommon.Hash) {
	cache, recordMutations := tvm.legacyStorageCache(addr)
	prev, exists := cache.rows[slot]
	if recordMutations {
		tvm.legacyStorage.journal = append(tvm.legacyStorage.journal, legacyJournalEntry{
			kind:         legacyJournalPut,
			cache:        cache,
			slot:         slot,
			prevRow:      prev,
			hadPrev:      exists,
			prevOrderLen: len(cache.orderOps),
			prevDirtyLen: len(cache.dirtySlots),
		})
	}
	row := prev
	if !exists {
		row.key = tvm.StateDB.LegacyTVMStorageRowKey(addr, slot)
	}
	row.dirty = true
	row.value = value
	cache.putDirty(slot, row, exists, prev.dirty)
}
