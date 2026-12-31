// Copyright 2026 The go-tron Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

package pebble

import (
	"context"
	"errors"
	"math/bits"
	"sync"

	"github.com/cockroachdb/pebble/internal/keyspan"
	"github.com/cockroachdb/pebble/internal/manifest"
)

const (
	getCursorTableLimit    = 4
	getCursorMaxTableLimit = 128
)

type getCursorExtended124 [getCursorMaxTableLimit - getCursorTableLimit]getCursorTable

var getCursorExtended124Pool = sync.Pool{
	New: func() any { return new(getCursorExtended124) },
}

// GetCursorStats counts cursor-local table iterator construction and reuse.
// TableOpens counts successful newIters calls, not physical file opens or IO.
type GetCursorStats struct {
	TableRequests, TableOpens, TableReuses, TableFallbacks, TableEvictions uint64
	MaxRetained                                                            uint64
	TableFallbackIncompatible, TableFallbackAllLeased                      uint64
}

// GetCursor performs snapshot-scoped, lazy point lookups. It is owned by one
// reader and is not safe for concurrent use. Get returns read-only borrowed
// bytes, valid until ReleaseValue, the next Get, or Close. It cannot hold values
// from multiple calls simultaneously. Independent cursors may run concurrently.
//
// Close every cursor before closing its Snapshot or DB. Like an Iterator, a
// cursor pins a readState (including memtables and obsolete SSTs) for its short
// lifetime. By default at most four point/range-deletion iterator pairs are retained.
// An explicit immutable option can retain at most 128 pairs. This
// bounds table handles, not their variable-size blocks or zombie bytes.
// An operation error poisons subsequent Get calls. The failing operation
// cleans up all table resources and joins their errors with the operation error.
// Upstream Iterator/individual Close methods retain their first-error precedence;
// errors suppressed within those methods cannot be recovered here. ReleaseValue
// and Close do not re-report an error already delivered by an earlier operation;
// Close reports fresh cleanup failures and releases every resource.
type GetCursor struct {
	db         *DB
	seqNum     uint64
	readState  *readState
	tableIters tableNewIters
	iterOpts   IterOptions // Scratch for one retained table open.
	iter       *Iterator
	active     bool
	closed     bool
	err        error
	clock      uint64
	tables     [getCursorTableLimit]getCursorTable
	// extendedTables holds only overflow slots. It is allocated once when a
	// compatible miss needs a fifth retained table. Inline slots never move,
	// and overflow is never resized: wrappers and filters borrow both arrays.
	// When tableLimit == getCursorMaxTableLimit, extendedTables aliases the
	// pooled extended124 array returned on clean Close.
	extendedTables []getCursorTable
	extended124    *getCursorExtended124
	tableLimit     int
	// leasedMask tracks slots leased by the active Get (bits 0..3 = inline
	// tables, bits 4..127 = extendedTables[0..123]) so ReleaseValue clears only
	// leased slots instead of scanning all 128 slots on every memtable hit.
	leasedMask   [2]uint64
	retained     uint64
	stats        GetCursorStats
	useL6Filters bool
}

type getCursorTable struct {
	file     *manifest.FileMetadata
	level    manifest.Level
	lastUsed uint64
	// A lease lasts through the entire Get and its borrowed value. In particular,
	// getIter may retain a tombstone Span after logically closing its iterator.
	leased     bool
	point      getCursorPointIter
	rangeDel   getCursorRangeDelIter
	filtersBuf [1]BlockPropertyFilter
}

type getCursorPointIter struct{ internalIterator }

func (i *getCursorPointIter) Close() error { return i.Error() }
func (i *getCursorPointIter) MaybeFilteredKeys() bool {
	if f, ok := i.internalIterator.(filteredIter); ok {
		return f.MaybeFilteredKeys()
	}
	return false
}

type getCursorRangeDelIter struct{ keyspan.FragmentIterator }

func (i *getCursorRangeDelIter) Close() error { return i.Error() }

// GetCursorOptions fixes optional read policy for one snapshot-scoped cursor.
// Zero values preserve the default Get behavior.
type GetCursorOptions struct {
	// UseL6Filters checks existing L6 point-key Bloom filters. Missing filters
	// fall back to ordinary lookup. Range deletions remain independently read.
	UseL6Filters bool
	// MaxRetainedTables bounds retained point/range-deletion pairs. Zero uses
	// the default four inline slots. Supported explicit bounds are 4, 8, 16, 32, 64, 128.
	// Overflow storage is allocated only when all four inline slots are occupied
	// and a compatible lookup needs another retained table, never at scope creation.
	MaxRetainedTables int
}

// NewGetCursor opens a cursor with the default Get read policy, without SST IO.
// Ordinary DB.Get and Batch.Get remain unchanged.
func (s *Snapshot) NewGetCursor() (*GetCursor, error) {
	return s.NewGetCursorWithOptions(GetCursorOptions{})
}

// NewGetCursorWithOptions opens a cursor with immutable read options. It does
// not read an SST until the first Get.
func (s *Snapshot) NewGetCursorWithOptions(opts GetCursorOptions) (*GetCursor, error) {
	if s.db == nil {
		return nil, ErrClosed
	}
	if err := s.db.closed.Load(); err != nil {
		return nil, ErrClosed
	}
	limit := opts.MaxRetainedTables
	if limit == 0 {
		limit = getCursorTableLimit
	}
	switch limit {
	case getCursorTableLimit, 8, 16, 32, 64, getCursorMaxTableLimit:
	default:
		return nil, errors.New("pebble: GetCursor MaxRetainedTables must be 0, 4, 8, 16, 32, 64 or 128")
	}
	c := &GetCursor{db: s.db, seqNum: s.seqNum, readState: s.db.loadReadState(), useL6Filters: opts.UseL6Filters, tableLimit: limit}
	c.tableIters = c.newIters
	return c, nil
}

// Get returns the value or ErrNotFound. It releases the previous value first,
// propagating any release error before beginning another lookup. Missing keys
// are not errors that poison the cursor. Call ReleaseValue after consuming a
// successful value to observe merge/value-close errors promptly.
func (c *GetCursor) Get(key []byte) ([]byte, error) {
	if c == nil || c.closed {
		return nil, ErrClosed
	}
	if err := c.ReleaseValue(); err != nil {
		return nil, err
	}
	if c.err != nil {
		return nil, c.err
	}
	buf := getIterAllocPool.Get().(*getIterAlloc)
	get := &buf.get
	*get = getIter{
		logger: c.db.opts.Logger, comparer: c.db.opts.Comparer, newIters: c.tableIters,
		snapshot: c.seqNum, key: key, mem: c.readState.memtables,
		l0: c.readState.current.L0SublevelFiles, version: c.readState.current, useL6Filters: c.useL6Filters,
	}
	// Mutable memtables may receive writes after cursor construction. Preserve
	// Get's sequence filtering rather than treating their contents as immutable.
	for len(get.mem) > 0 {
		n := len(get.mem)
		if get.mem[n-1].logSeqNum < c.seqNum {
			break
		}
		get.mem = get.mem[:n-1]
	}
	c.readState.ref()
	c.iter = &buf.dbi
	*c.iter = Iterator{ctx: context.Background(), getIterAlloc: buf, iter: get, pointIter: get,
		merge: c.db.merge, comparer: *c.db.opts.Comparer, readState: c.readState, keyBuf: buf.keyBuf}
	c.active = true
	if !c.iter.First() {
		if err := c.ReleaseValue(); err != nil {
			return nil, err
		}
		return nil, ErrNotFound
	}
	value, err := c.iter.ValueAndErr()
	if err != nil {
		return nil, c.ReleaseValue()
	}
	return value, nil
}

// ReleaseValue invalidates the borrowed value and closes its merge/value closer.
// It preserves only the bounded SST iterator pairs for subsequent lookups.
// It is idempotent and must also be called when a consumer callback fails/panics.
func (c *GetCursor) ReleaseValue() error {
	if c == nil || !c.active {
		return nil
	}
	err := c.iter.Close()
	c.active = false
	// Iterator.Close returns its allocation to the upstream pool and clears
	// all borrowed state except the existing bounded key buffer. Do not access
	// the allocation after Close: another independent cursor may already own it.
	c.iter = nil
	for wordIdx := range c.leasedMask {
		for m := c.leasedMask[wordIdx]; m != 0; m &= m - 1 {
			idx := wordIdx*64 + bits.TrailingZeros64(m)
			if idx < getCursorTableLimit {
				c.tables[idx].leased = false
			} else {
				c.extendedTables[idx-getCursorTableLimit].leased = false
			}
		}
		c.leasedMask[wordIdx] = 0
	}
	if err != nil {
		// Do all cleanup in the failing operation, so a speculative read error
		// cannot reappear later as an unrelated session-close error.
		err = errors.Join(err, c.closeTables())
		c.extended124 = nil
		c.extendedTables = nil
		c.err = err
	}
	return err
}

// Stats returns cumulative local counters and does not reset them.
func (c *GetCursor) Stats() GetCursorStats { return c.stats }

// Close invalidates values, closes all retained iterators, then releases the
// readState. It attempts every close even when an earlier close fails.
func (c *GetCursor) Close() error {
	if c == nil || c.closed {
		return nil
	}
	err := c.ReleaseValue()
	err = errors.Join(err, c.closeTables())
	if c.readState != nil {
		c.readState.unref()
		c.readState = nil
	}
	c.db = nil
	c.tableIters = nil
	c.iter = nil
	c.closed = true
	if c.extended124 != nil {
		if err == nil && c.err == nil {
			*c.extended124 = getCursorExtended124{}
			getCursorExtended124Pool.Put(c.extended124)
		}
		c.extended124 = nil
	}
	c.extendedTables = nil
	return err
}

// reusableGetCursorTable and availableGetCursorTable never allocate or move a
// slot. The ordinary four-slot path never scans unallocated overflow capacity.
func reusableGetCursorTable(slots []getCursorTable, file *manifest.FileMetadata, level manifest.Level) (*getCursorTable, int) {
	for i := range slots {
		t := &slots[i]
		if t.file == file && t.level == level && !t.leased {
			return t, i
		}
	}
	return nil, -1
}

func availableGetCursorTable(slots []getCursorTable) (*getCursorTable, int) {
	var slot *getCursorTable
	slotIdx := -1
	for i := range slots {
		t := &slots[i]
		if t.leased {
			continue
		}
		if t.file == nil {
			return t, i
		}
		if slot == nil || t.lastUsed < slot.lastUsed {
			slot = t
			slotIdx = i
		}
	}
	return slot, slotIdx
}

func (c *GetCursor) closeTable(t *getCursorTable) error {
	var err error
	wasOccupied := t.file != nil
	if t.point.internalIterator != nil {
		err = t.point.internalIterator.Close()
	}
	if t.rangeDel.FragmentIterator != nil {
		err = errors.Join(err, t.rangeDel.FragmentIterator.Close())
	}
	*t = getCursorTable{}
	if wasOccupied && c.retained > 0 {
		c.retained--
	}
	return err
}
func (c *GetCursor) closeTables() error {
	var err error
	for i := range c.tables {
		err = errors.Join(err, c.closeTable(&c.tables[i]))
	}
	for i := range c.extendedTables {
		err = errors.Join(err, c.closeTable(&c.extendedTables[i]))
	}
	c.leasedMask = [2]uint64{}
	c.retained = 0
	return err
}

func (c *GetCursor) newIters(ctx context.Context, file *manifest.FileMetadata,
	opts *IterOptions, internalOpts internalIterOpts) (internalIterator, keyspan.FragmentIterator, error) {
	c.stats.TableRequests++
	// The private Get driver uses only these default, unbounded table options.
	// Anything else must retain upstream construction/ownership, not reuse a
	// cached iterator configured for different bounds, filters or statistics.
	compatible := opts != nil && opts.snapshotForHideObsoletePoints == c.seqNum &&
		opts.LowerBound == nil && opts.UpperBound == nil && opts.TableFilter == nil && opts.SkipPoint == nil &&
		len(opts.PointKeyFilters) == 0 && len(opts.RangeKeyFilters) == 0 && opts.UseL6Filters == (c.useL6Filters && manifest.LevelToInt(opts.level) == numLevels-1) &&
		opts.KeyTypes == IterKeyTypePointsOnly && !opts.OnlyReadGuaranteedDurable && !opts.disableLazyCombinedIteration &&
		internalOpts.bytesIterated == nil && internalOpts.bufferPool == nil && internalOpts.stats == nil && internalOpts.boundLimitedFilter == nil
	if compatible {
		t, slotIdx := reusableGetCursorTable(c.tables[:], file, opts.level)
		if t == nil && c.extendedTables != nil {
			if et, eidx := reusableGetCursorTable(c.extendedTables, file, opts.level); et != nil {
				t = et
				slotIdx = getCursorTableLimit + eidx
			}
		}
		if t != nil {
			c.clock++
			t.lastUsed = c.clock
			t.leased = true
			c.leasedMask[slotIdx>>6] |= uint64(1) << uint(slotIdx&63)
			c.stats.TableReuses++
			var rd keyspan.FragmentIterator
			if t.rangeDel.FragmentIterator != nil {
				rd = &t.rangeDel
			}
			return &t.point, rd, nil
		}
	}
	var slot *getCursorTable
	slotIdx := -1
	if compatible {
		slot, slotIdx = availableGetCursorTable(c.tables[:])
		if slot == nil || slot.file != nil {
			// All inline slots contain tables. Allocate only the remaining
			// capacity before lending its first address, without moving any
			// inline wrapper, filter backing or whole-Get lease.
			if c.extendedTables == nil && c.tableLimit > getCursorTableLimit {
				if c.tableLimit == getCursorMaxTableLimit {
					ext := getCursorExtended124Pool.Get().(*getCursorExtended124)
					c.extended124 = ext
					c.extendedTables = ext[:]
				} else {
					c.extendedTables = make([]getCursorTable, c.tableLimit-getCursorTableLimit)
				}
			}
			if extra, eidx := availableGetCursorTable(c.extendedTables); extra != nil &&
				(extra.file == nil || slot == nil || extra.lastUsed < slot.lastUsed) {
				slot = extra
				slotIdx = getCursorTableLimit + eidx
			}
		}
	}
	if slot == nil {
		c.stats.TableFallbacks++
		if compatible {
			c.stats.TableFallbackAllLeased++
		} else {
			c.stats.TableFallbackIncompatible++
		}
		point, rd, err := c.db.newIters(ctx, file, opts, internalOpts)
		if err == nil {
			c.stats.TableOpens++
		}
		return point, rd, err
	}
	if slot.file != nil {
		c.stats.TableEvictions++
		if err := c.closeTable(slot); err != nil {
			return nil, nil, err
		}
	}
	// The options are borrowed only during construction. The SST filterer
	// retains the slice with the appended obsolete-key filter, so its backing
	// must belong to the slot for the entire lifetime of the iterator.
	c.iterOpts = *opts
	c.iterOpts.PointKeyFilters = slot.filtersBuf[:0:1]
	point, rd, err := c.db.newIters(ctx, file, &c.iterOpts, internalOpts)
	c.iterOpts = IterOptions{}
	if err != nil {
		return nil, nil, err
	}
	c.stats.TableOpens++
	c.clock++
	*slot = getCursorTable{file: file, level: opts.level, lastUsed: c.clock, leased: true,
		point: getCursorPointIter{point}, rangeDel: getCursorRangeDelIter{rd}, filtersBuf: slot.filtersBuf}
	c.leasedMask[slotIdx>>6] |= uint64(1) << uint(slotIdx&63)
	c.retained++
	if c.retained > c.stats.MaxRetained {
		c.stats.MaxRetained = c.retained
	}
	var rangeDel keyspan.FragmentIterator
	if rd != nil {
		rangeDel = &slot.rangeDel
	}
	return &slot.point, rangeDel, nil
}
