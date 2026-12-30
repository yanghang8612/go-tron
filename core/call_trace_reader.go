package core

import (
	"container/heap"
	"context"
	"errors"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
)

// ErrCallTraceIndexUnavailableCode is the JSON-RPC error code returned when
// CallTraces indexing is disabled or has an unindexed coverage gap over the
// requested block range (fail-closed; never silently truncates).
const ErrCallTraceIndexUnavailableCode = -32012

var (
	ErrCallTraceIndexDisabled = errors.New("call-trace index is not enabled (start with --index.call-traces)")
	ErrCallTraceCoverageGap   = errors.New("call-trace index coverage incomplete")
)

// CallTraceIndexDisabledError reports that a query requires the CallTraces
// inverted index, which is disabled on this node.
type CallTraceIndexDisabledError struct{}

func (*CallTraceIndexDisabledError) Error() string { return ErrCallTraceIndexDisabled.Error() }
func (*CallTraceIndexDisabledError) Unwrap() error { return ErrCallTraceIndexDisabled }
func (*CallTraceIndexDisabledError) ErrorCode() int {
	return ErrCallTraceIndexUnavailableCode
}

// CallTraceCoverageIncompleteError reports that the requested block range
// exceeds the contiguous CallTraces index coverage available locally.
type CallTraceCoverageIncompleteError struct {
	RequestedFrom uint64
	RequestedTo   uint64
	AvailableFrom uint64
	AvailableTo   uint64
	HasCoverage   bool
}

func (e *CallTraceCoverageIncompleteError) Error() string {
	if !e.HasCoverage {
		return fmt.Sprintf("%s: requested [%d,%d], no indexed call-trace coverage available",
			ErrCallTraceCoverageGap, e.RequestedFrom, e.RequestedTo)
	}
	return fmt.Sprintf("%s: requested [%d,%d], available [%d,%d]",
		ErrCallTraceCoverageGap, e.RequestedFrom, e.RequestedTo, e.AvailableFrom, e.AvailableTo)
}

func (e *CallTraceCoverageIncompleteError) Unwrap() error { return ErrCallTraceCoverageGap }
func (e *CallTraceCoverageIncompleteError) ErrorCode() int {
	return ErrCallTraceIndexUnavailableCode
}

type resolvedCallTraceBounds struct {
	enabled      bool
	hasCold      bool
	coldFrom     uint64
	coldTo       uint64
	hasHot       bool
	hotFrom      uint64
	hotTo        uint64
	hasHotTo     bool
	indexedHotTo uint64
	head         uint64
	availFrom    uint64
	availTo      uint64
	hasAvail     bool
	hasGap       bool
}

// pinCallTraceJournalSnapshot pins both the committed blockbuffer CallTrace
// layers and the ArchiveJournal CallTraceView (including .ctip chunks and
// active live-tip map) atomically under Buffer.flushMu. Callers MUST pin this
// BEFORE inspecting cold coverage so ManifestPublisher.Publish -> ReclaimCallTraceUpTo
// never opens a visibility gap.
func (b *TronBackend) pinCallTraceJournalSnapshot() (*blockbuffer.CallTraceBufferSnapshot, uint64, bool, func()) {
	if b == nil || b.chain == nil || b.chain.ArchiveJournal() == nil || b.chain.buffer == nil || !b.chain.CallTracesEnabled() {
		return nil, 0, false, func() {}
	}
	b.chain.archiveSnapshotMu.RLock()
	var head uint64
	if cur := b.chain.archiveHead.Load(); cur != nil {
		head = cur.Number()
	} else if cur := b.chain.CurrentBlock(); cur != nil {
		head = cur.Number()
	}
	snap, release := b.chain.buffer.PinCallTraceSnapshot(head)
	b.chain.archiveSnapshotMu.RUnlock()
	// State-only journals have no call-trace stream. An empty pinned
	// view must not hide previously indexed Pebble rows.
	if _, _, ok := snap.Bounds(); !ok {
		release()
		return nil, head, true, func() {}
	}
	return snap, head, true, release
}

// pinCallTraceReadViews pins BOTH the committed blockbuffer/ArchiveJournal
// CallTrace view (strictly FIRST) and any pinnable cold *snapshots.Manager
// read lease (strictly SECOND) so concurrent ManifestPublisher.Publish ->
// ReclaimCallTraceUpTo never opens a visibility gap and ColdMaintenanceWorker
// retired-file pruning never unlinks a cold .cti/.ctr file mid-iteration.
func (b *TronBackend) pinCallTraceReadViews(ctx context.Context) (*blockbuffer.CallTraceBufferSnapshot, uint64, bool, rawdb.CallTraceColdReader, func(), error) {
	ctSnap, pinnedHead, hasPinned, releaseCT := b.pinCallTraceJournalSnapshot()
	var coldReader rawdb.CallTraceColdReader
	if b != nil && b.chain != nil && b.chain.chaindb != nil {
		coldReader = b.chain.chaindb.CallTraceColdReader()
	}
	if coldManager, ok := coldReader.(*snapshots.Manager); ok && coldManager != nil {
		var (
			pinned      *snapshots.Manager
			releaseCold func()
		)
		err := retryHistoryReadLeaseBusy(ctx, historyReadLeaseRetryBudget, func() error {
			var pinErr error
			pinned, releaseCold, pinErr = coldManager.PinHistoryReadView()
			return pinErr
		})
		if err != nil {
			releaseCT()
			return nil, 0, false, nil, func() {}, err
		}
		if pinned != nil {
			pinned.SetColdRangeCache(b.archiveColdRangeCache())
			coldReader = pinned
		} else {
			coldReader = nil
		}
		return ctSnap, pinnedHead, hasPinned, coldReader, func() {
			if releaseCold != nil {
				releaseCold()
			}
			releaseCT()
		}, nil
	}
	return ctSnap, pinnedHead, hasPinned, coldReader, releaseCT, nil
}

func (b *TronBackend) resolveCallTraceBounds() (resolvedCallTraceBounds, error) {
	ctSnap, pinnedHead, hasPinned, coldReader, release, err := b.pinCallTraceReadViews(context.Background())
	if err != nil {
		return resolvedCallTraceBounds{}, err
	}
	defer release()
	return b.resolveCallTraceBoundsWithSnapshot(ctSnap, pinnedHead, hasPinned, coldReader)
}

func (b *TronBackend) resolveCallTraceBoundsWithSnapshot(ctSnap *blockbuffer.CallTraceBufferSnapshot, pinnedHead uint64, hasPinnedHead bool, coldReader rawdb.CallTraceColdReader) (resolvedCallTraceBounds, error) {
	var out resolvedCallTraceBounds
	if b == nil || b.chain == nil {
		return out, &CallTraceIndexDisabledError{}
	}
	out.enabled = b.chain.CallTracesEnabled()
	if hasPinnedHead {
		out.head = pinnedHead
	} else if cur := b.CurrentBlock(); cur != nil {
		out.head = cur.Number()
	}

	if coldReader == nil && b.chain.chaindb != nil {
		coldReader = b.chain.chaindb.CallTraceColdReader()
	}
	if coldReader != nil {
		cf, ct, hasCold, err := coldReader.CallTraceColdCoverage()
		if err != nil {
			return out, fmt.Errorf("calltrace: verify cold coverage: %w", err)
		}
		if hasCold {
			if out.head > 0 && cf > out.head {
				hasCold = false
			} else if out.head > 0 && ct > out.head {
				ct = out.head
			}
		}
		out.hasCold = hasCold
		out.coldFrom = cf
		out.coldTo = ct
	}

	if ctSnap != nil {
		if hf, ht, hasHot := ctSnap.Bounds(); hasHot {
			out.hasHot = true
			out.hotFrom = hf
			out.hotTo = ht
			out.hasHotTo = true
		}
	} else {
		if hotMeta, hasHot, err := rawdb.ReadCallTraceHotCoverage(b.chain.buffer); err != nil {
			return out, fmt.Errorf("calltrace: read hot coverage: %w", err)
		} else if hasHot {
			out.hasHot = true
			out.hotFrom = hotMeta.FromBlock
		}

		if stageRow, ok, err := rawdb.ReadStageProgressRow(b.chain.buffer, rawdb.StageCallTraceIndex); err != nil {
			return out, fmt.Errorf("calltrace: read index progress: %w", err)
		} else if ok {
			out.indexedHotTo = stageRow.BlockNum
		}
	}

	hotEnd := out.head
	if out.hasHotTo {
		hotEnd = min(out.head, out.hotTo)
	} else if !out.enabled {
		// The persisted FromBlock marker says nothing about the uncaptured
		// tail after capture stops. Only the index watermark proves coverage.
		hotEnd = min(out.head, out.indexedHotTo)
	}
	if out.hasHot && hotEnd < out.hotFrom {
		if !out.hasCold {
			return out, nil
		}
		out.hasHot = false
	}
	out.hotTo = hotEnd

	switch {
	case out.hasCold && out.hasHot:
		if (out.hotFrom > out.coldTo && out.hotFrom-out.coldTo > 1) || (out.coldFrom > hotEnd && out.coldFrom-hotEnd > 1) {
			out.hasGap = true
		}
		out.availFrom = out.coldFrom
		if out.hotFrom < out.availFrom {
			out.availFrom = out.hotFrom
		}
		out.availTo = hotEnd
		if out.coldTo > out.availTo {
			out.availTo = out.coldTo
		}
		out.hasAvail = true
	case out.hasCold:
		out.availFrom = out.coldFrom
		out.availTo = out.coldTo
		out.hasAvail = true
	case out.hasHot:
		out.availFrom = out.hotFrom
		out.availTo = hotEnd
		out.hasAvail = true
	case out.enabled && out.head == 0:
		out.availFrom = 0
		out.availTo = 0
		out.hasAvail = true
	}
	return out, nil
}

// CallTraceCoverage reports the contiguous CallTraces index coverage available
// on this node.
func (b *TronBackend) CallTraceCoverage() (rawdb.CallTraceCoverage, error) {
	bounds, err := b.resolveCallTraceBounds()
	if err != nil {
		return rawdb.CallTraceCoverage{}, err
	}
	return rawdb.CallTraceCoverage{
		Enabled:   bounds.enabled || bounds.hasCold,
		HasData:   bounds.hasAvail && !bounds.hasGap,
		FromBlock: bounds.availFrom,
		ToBlock:   bounds.availTo,
	}, nil
}

// validateCallTraceQueryRange enforces the strict 3-gate fail-closed contract:
//  1. EIP-4444 block expiry (< LowestBlockNum) -> 4444
//  2. Index disabled (no cold & capture off)   -> -32012
//  3. Incomplete coverage / cold-hot gap       -> -32012
func (b *TronBackend) validateCallTraceQueryRange(fromBlock, toBlock uint64) (resolvedCallTraceBounds, error) {
	ctSnap, pinnedHead, hasPinned, coldReader, release, err := b.pinCallTraceReadViews(context.Background())
	if err != nil {
		return resolvedCallTraceBounds{}, err
	}
	defer release()
	return b.validateCallTraceQueryRangeWithSnapshot(ctSnap, pinnedHead, hasPinned, coldReader, fromBlock, toBlock)
}

func (b *TronBackend) validateCallTraceQueryRangeWithSnapshot(ctSnap *blockbuffer.CallTraceBufferSnapshot, pinnedHead uint64, hasPinnedHead bool, coldReader rawdb.CallTraceColdReader, fromBlock, toBlock uint64) (resolvedCallTraceBounds, error) {
	if err := b.checkBlockRangeNotExpired(fromBlock, toBlock); err != nil {
		return resolvedCallTraceBounds{}, err
	}
	bounds, err := b.resolveCallTraceBoundsWithSnapshot(ctSnap, pinnedHead, hasPinnedHead, coldReader)
	if err != nil {
		return bounds, err
	}
	if !bounds.enabled && !bounds.hasCold && !bounds.hasHot {
		return bounds, &CallTraceIndexDisabledError{}
	}
	if !bounds.hasAvail {
		return bounds, &CallTraceCoverageIncompleteError{
			RequestedFrom: fromBlock,
			RequestedTo:   toBlock,
			HasCoverage:   false,
		}
	}
	// Genesis block 0 has zero transactions; coverage starting at block 1 covers
	// [0, availTo] completely.
	effectiveFrom := bounds.availFrom
	if effectiveFrom == 1 {
		effectiveFrom = 0
	}
	if fromBlock < effectiveFrom || toBlock > bounds.availTo {
		return bounds, &CallTraceCoverageIncompleteError{
			RequestedFrom: fromBlock,
			RequestedTo:   toBlock,
			AvailableFrom: bounds.availFrom,
			AvailableTo:   bounds.availTo,
			HasCoverage:   true,
		}
	}
	// Either tier can come first. Accept requests wholly inside one island.
	if bounds.hasGap {
		leftEnd, rightStart := bounds.coldTo, bounds.hotFrom
		if bounds.coldFrom > bounds.hotTo {
			leftEnd, rightStart = bounds.hotTo, bounds.coldFrom
		}
		if fromBlock < rightStart && toBlock > leftEnd {
			return bounds, &CallTraceCoverageIncompleteError{RequestedFrom: fromBlock, RequestedTo: toBlock, AvailableFrom: rightStart, AvailableTo: bounds.availTo, HasCoverage: true}
		}
	}
	return bounds, nil
}

// IterateAddressCallTraces streams CallTraceHit entries for addr over
// [fromBlock, toBlock] across cold .cti/.ctr + hot epoch postings + unindexed
// live call-trace-block-v1 tail (including blockbuffer), strictly fail-closed.
type callTraceHotPostingSource interface {
	ethdb.KeyValueReader
	ethdb.Iteratee
}

func (b *TronBackend) pinCallTraceHotPostingSource() (callTraceHotPostingSource, func()) {
	if b != nil && b.chain != nil && b.chain.db != nil {
		if snapshotter, ok := b.chain.db.(pointread.KeyValueSnapshotter); ok {
			if snap, err := snapshotter.NewKeyValueSnapshot(); err == nil && snap != nil {
				return snap, func() { _ = snap.Close() }
			}
		}
	}
	return nil, func() {}
}

func (b *TronBackend) IterateAddressCallTraces(
	ctx context.Context,
	addr tcommon.AccountID,
	fromBlock, toBlock uint64,
	roleFilter rawdb.CallTraceRole,
	desc bool,
	cursorTxNum uint64,
	useCursor bool,
	fn func(rawdb.CallTraceHit) (bool, error),
) error {
	if toBlock < fromBlock {
		return nil
	}
	ctSnap, pinnedHead, hasPinned, coldReader, releaseCT, err := b.pinCallTraceReadViews(ctx)
	if err != nil {
		return err
	}
	defer releaseCT()
	var (
		pinnedHot  callTraceHotPostingSource
		releaseHot func()
	)
	if ctSnap == nil {
		pinnedHot, releaseHot = b.pinCallTraceHotPostingSource()
		defer releaseHot()
	}
	bounds, err := b.validateCallTraceQueryRangeWithSnapshot(ctSnap, pinnedHead, hasPinned, coldReader, fromBlock, toBlock)
	if err != nil {
		return err
	}
	return b.iterateAddressCallTracesWithSnapshot(ctx, bounds, pinnedHot, ctSnap, coldReader, addr, fromBlock, toBlock, roleFilter, desc, cursorTxNum, useCursor, fn)
}

func (b *TronBackend) iterateAddressCallTracesUnchecked(
	ctx context.Context,
	bounds resolvedCallTraceBounds,
	ctSnap *blockbuffer.CallTraceBufferSnapshot,
	coldReader rawdb.CallTraceColdReader,
	addr tcommon.AccountID,
	fromBlock, toBlock uint64,
	roleFilter rawdb.CallTraceRole,
	desc bool,
	cursorTxNum uint64,
	useCursor bool,
	fn func(rawdb.CallTraceHit) (bool, error),
) error {
	return b.iterateAddressCallTracesWithSnapshot(ctx, bounds, nil, ctSnap, coldReader, addr, fromBlock, toBlock, roleFilter, desc, cursorTxNum, useCursor, fn)
}

func (b *TronBackend) iterateAddressCallTracesWithSnapshot(
	ctx context.Context,
	bounds resolvedCallTraceBounds,
	pinnedHot callTraceHotPostingSource,
	ctSnap *blockbuffer.CallTraceBufferSnapshot,
	coldReader rawdb.CallTraceColdReader,
	addr tcommon.AccountID,
	fromBlock, toBlock uint64,
	roleFilter rawdb.CallTraceRole,
	desc bool,
	cursorTxNum uint64,
	useCursor bool,
	fn func(rawdb.CallTraceHit) (bool, error),
) error {
	if toBlock < fromBlock {
		return nil
	}
	// Partition [fromBlock, toBlock] into non-overlapping sub-ranges across
	// any hot prefix (< coldFrom), cold [coldS, coldE], and hot/journal tail.
	type segRange struct {
		kind int // 0=cold, 1=hotPosting, 2=hotTail, 3=journal+buffer
		from uint64
		to   uint64
	}
	var ranges []segRange

	cursor := fromBlock
	if bounds.hasHot && bounds.hasCold && bounds.coldFrom > 0 && cursor < bounds.coldFrom {
		prefixEnd := min(toBlock, bounds.coldFrom-1)
		if ctSnap != nil {
			s := max(cursor, bounds.hotFrom)
			e := prefixEnd
			if s <= e {
				ranges = append(ranges, segRange{kind: 3, from: s, to: e})
				cursor = e + 1
			}
		} else {
			if bounds.indexedHotTo >= cursor {
				s := max(cursor, bounds.hotFrom)
				e := min(prefixEnd, bounds.indexedHotTo)
				if s <= e {
					ranges = append(ranges, segRange{kind: 1, from: s, to: e})
					cursor = e + 1
				}
			}
			if cursor <= prefixEnd {
				s := max(cursor, bounds.hotFrom)
				e := prefixEnd
				if s <= e {
					ranges = append(ranges, segRange{kind: 2, from: s, to: e})
					cursor = e + 1
				}
			}
		}
	}
	if bounds.hasCold && cursor <= bounds.coldTo && bounds.coldFrom <= toBlock {
		s := max(cursor, bounds.coldFrom)
		e := min(toBlock, bounds.coldTo)
		if s <= e {
			ranges = append(ranges, segRange{kind: 0, from: s, to: e})
			cursor = e + 1
		}
	}
	if cursor <= toBlock && bounds.hasHot {
		if ctSnap != nil {
			s := max(cursor, bounds.hotFrom)
			e := toBlock
			if s <= e {
				ranges = append(ranges, segRange{kind: 3, from: s, to: e})
			}
		} else {
			if bounds.indexedHotTo >= cursor {
				s := max(cursor, bounds.hotFrom)
				e := min(toBlock, bounds.indexedHotTo)
				if s <= e {
					ranges = append(ranges, segRange{kind: 1, from: s, to: e})
					cursor = e + 1
				}
			}
			if cursor <= toBlock {
				s := max(cursor, bounds.hotFrom)
				e := toBlock
				if s <= e {
					ranges = append(ranges, segRange{kind: 2, from: s, to: e})
				}
			}
		}
	}

	if desc {
		for i, j := 0, len(ranges)-1; i < j; i, j = i+1, j-1 {
			ranges[i], ranges[j] = ranges[j], ranges[i]
		}
	}

	var hotPostingReader callTraceHotPostingSource
	if ctSnap == nil {
		hotPostingReader = callTraceHotPostingSource(b.chain.db)
		if pinnedHot != nil {
			hotPostingReader = pinnedHot
		} else {
			if snapshotter, ok := b.chain.db.(pointread.KeyValueSnapshotter); ok {
				if snap, err := snapshotter.NewKeyValueSnapshot(); err == nil && snap != nil {
					defer snap.Close()
					hotPostingReader = snap
				}
			}
		}
	}

	if coldReader == nil && b.chain.chaindb != nil {
		coldReader = b.chain.chaindb.CallTraceColdReader()
	}
	stopped := false
	wrapFn := func(h rawdb.CallTraceHit) (bool, error) {
		cont, err := fn(h)
		if err != nil || !cont {
			stopped = true
			return false, err
		}
		return true, nil
	}

	for _, r := range ranges {
		if stopped {
			break
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		switch r.kind {
		case 0:
			if coldReader != nil {
				if err := coldReader.IterateColdCallTraces(ctx, addr, r.from, r.to, roleFilter, desc, cursorTxNum, useCursor, wrapFn); err != nil {
					return err
				}
			}
		case 1:
			if err := rawdb.IterateHotCallTracePostings(ctx, hotPostingReader, addr, r.from, r.to, roleFilter, desc, cursorTxNum, useCursor, wrapFn); err != nil {
				return err
			}
		case 2:
			if err := rawdb.IterateUnindexedCallTraceBlocks(ctx, b.chain.buffer, addr, r.from, r.to, roleFilter, desc, cursorTxNum, useCursor, b.chain.resolveCallTraceBlockBeginTxNum, wrapFn); err != nil {
				return err
			}
		case 3:
			if ctSnap != nil {
				if err := ctSnap.IterateAddressCallTraces(ctx, addr, r.from, r.to, roleFilter, desc, cursorTxNum, useCursor, wrapFn); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// FindContractCreation locates the earliest committed contract creation
// transaction (CallTraceRoleCreate) for addr across cold .ctr/.cti + hot storage.
// Returns (hit, found, indexedAvailable, err).
func (b *TronBackend) FindContractCreation(ctx context.Context, addr tcommon.AccountID) (rawdb.CallTraceHit, bool, bool, error) {
	ctSnap, pinnedHead, hasPinned, coldReader, releaseCT, err := b.pinCallTraceReadViews(ctx)
	if err != nil {
		return rawdb.CallTraceHit{}, false, false, err
	}
	defer releaseCT()
	bounds, err := b.resolveCallTraceBoundsWithSnapshot(ctSnap, pinnedHead, hasPinned, coldReader)
	if err != nil {
		return rawdb.CallTraceHit{}, false, false, err
	}
	if !bounds.hasAvail || bounds.hasGap || (bounds.availFrom > 1) {
		return rawdb.CallTraceHit{}, false, false, nil
	}
	scanHot := func(from, to uint64) (rawdb.CallTraceHit, bool, error) {
		var hit rawdb.CallTraceHit
		found := false
		err := b.iterateAddressCallTracesUnchecked(ctx, bounds, ctSnap, coldReader, addr, from, to, rawdb.CallTraceRoleCreate, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
			hit, found = h, true
			return false, nil
		})
		return hit, found, err
	}
	if bounds.hasCold && bounds.availFrom < bounds.coldFrom {
		if hit, found, err := scanHot(bounds.availFrom, bounds.coldFrom-1); err != nil || found {
			return hit, found, found || bounds.availTo >= bounds.head, err
		}
	}
	// Fast path: cold .ctr routing + .cti RoleCreate lookup on pinned read view.
	if bounds.hasCold && coldReader != nil {
		hit, found, err := coldReader.FindColdContractCreation(ctx, addr)
		if err != nil {
			return rawdb.CallTraceHit{}, false, bounds.availTo >= bounds.head, err
		}
		if found && (bounds.head == 0 || hit.BlockNum <= bounds.head) {
			return hit, true, true, nil
		}
	}
	// Check hot/journal portion after coldTo (or from availFrom if no cold).
	hotStart := bounds.availFrom
	if bounds.hasCold && bounds.coldTo+1 > hotStart {
		hotStart = bounds.coldTo + 1
	}
	if hotStart <= bounds.availTo {
		if hit, found, err := scanHot(hotStart, bounds.availTo); err != nil || found {
			return hit, found, found || bounds.availTo >= bounds.head, err
		}
	}
	return rawdb.CallTraceHit{}, false, bounds.availTo >= bounds.head, nil
}

// ── Multi-address merge & two-pointer intersection for trace_filter / precompiles ──

type hitSliceCursor struct {
	hits []rawdb.CallTraceHit
	idx  int
}

type hitCursorHeap struct {
	items []*hitSliceCursor
	desc  bool
}

func (h hitCursorHeap) Len() int { return len(h.items) }
func (h hitCursorHeap) Less(i, j int) bool {
	a := h.items[i].hits[h.items[i].idx].TxNum
	b := h.items[j].hits[h.items[j].idx].TxNum
	if h.desc {
		return a > b
	}
	return a < b
}
func (h hitCursorHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *hitCursorHeap) Push(x any)   { h.items = append(h.items, x.(*hitSliceCursor)) }
func (h *hitCursorHeap) Pop() any {
	old := h.items
	n := len(old)
	item := old[n-1]
	h.items = old[:n-1]
	return item
}

func mergeDedupCallTraceHits(lists [][]rawdb.CallTraceHit, desc bool, limit int) []rawdb.CallTraceHit {
	if len(lists) == 0 {
		return nil
	}
	if len(lists) == 1 {
		out := lists[0]
		if limit > 0 && len(out) > limit {
			out = out[:limit]
		}
		return out
	}
	h := &hitCursorHeap{desc: desc}
	for _, list := range lists {
		if len(list) > 0 {
			h.items = append(h.items, &hitSliceCursor{hits: list})
		}
	}
	heap.Init(h)
	var out []rawdb.CallTraceHit
	for h.Len() > 0 {
		cur := heap.Pop(h).(*hitSliceCursor)
		hit := cur.hits[cur.idx]
		cur.idx++
		if cur.idx < len(cur.hits) {
			heap.Push(h, cur)
		}
		if n := len(out); n > 0 && out[n-1].TxNum == hit.TxNum {
			out[n-1].Role |= hit.Role
			continue
		}
		out = append(out, hit)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out
}

// FindCallTraceCandidates resolves candidate transactions matching optional
// fromAddrs (OR) AND optional toAddrs (OR) over [fromBlock, toBlock] using
// bounded streaming & two-pointer txNum intersection.
func (b *TronBackend) FindCallTraceCandidates(
	ctx context.Context,
	fromAddrs, toAddrs []tcommon.AccountID,
	fromRole, toRole rawdb.CallTraceRole,
	fromBlock, toBlock uint64,
	desc bool,
	cursorTxNum uint64,
	useCursor bool,
	maxHits int,
) ([]rawdb.CallTraceHit, bool, error) {
	ctSnap, pinnedHead, hasPinned, coldReader, releaseCT, err := b.pinCallTraceReadViews(ctx)
	if err != nil {
		return nil, false, err
	}
	defer releaseCT()
	var (
		pinnedHot  callTraceHotPostingSource
		releaseHot func()
	)
	if ctSnap == nil {
		pinnedHot, releaseHot = b.pinCallTraceHotPostingSource()
		defer releaseHot()
	}
	bounds, err := b.validateCallTraceQueryRangeWithSnapshot(ctSnap, pinnedHead, hasPinned, coldReader, fromBlock, toBlock)
	if err != nil {
		return nil, false, err
	}
	if maxHits <= 0 {
		maxHits = 500
	}
	collectUnion := func(addrs []tcommon.AccountID, role rawdb.CallTraceRole, capPerAddr int) ([]rawdb.CallTraceHit, bool, error) {
		lists := make([][]rawdb.CallTraceHit, 0, len(addrs))
		anyMore := false
		for _, addr := range addrs {
			var list []rawdb.CallTraceHit
			err := b.iterateAddressCallTracesWithSnapshot(ctx, bounds, pinnedHot, ctSnap, coldReader, addr, fromBlock, toBlock, role, desc, cursorTxNum, useCursor, func(h rawdb.CallTraceHit) (bool, error) {
				if capPerAddr > 0 && len(list) >= capPerAddr {
					anyMore = true
					return false, nil
				}
				list = append(list, h)
				return true, nil
			})
			if err != nil {
				return nil, false, err
			}
			lists = append(lists, list)
		}
		merged := mergeDedupCallTraceHits(lists, desc, capPerAddr)
		return merged, anyMore, nil
	}

	switch {
	case len(fromAddrs) > 0 && len(toAddrs) == 0:
		hits, more, err := collectUnion(fromAddrs, fromRole, maxHits+1)
		if err != nil {
			return nil, false, err
		}
		if len(hits) > maxHits {
			return hits[:maxHits], true, nil
		}
		return hits, more, nil

	case len(fromAddrs) == 0 && len(toAddrs) > 0:
		hits, more, err := collectUnion(toAddrs, toRole, maxHits+1)
		if err != nil {
			return nil, false, err
		}
		if len(hits) > maxHits {
			return hits[:maxHits], true, nil
		}
		return hits, more, nil

	case len(fromAddrs) > 0 && len(toAddrs) > 0:
		// Intersect fromAddrs and toAddrs in bounded streaming windows so
		// hotspot combinations (smallAddr × USDT) avoid loading unbounded lists.
		const windowSize = 4096
		var matched []rawdb.CallTraceHit
		fromCur := cursorTxNum
		toCur := cursorTxNum
		useFromCur := useCursor
		useToCur := useCursor

		for len(matched) <= maxHits {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return nil, false, err
				}
			}
			fromLists := make([][]rawdb.CallTraceHit, 0, len(fromAddrs))
			fromExhausted := true
			for _, addr := range fromAddrs {
				var l []rawdb.CallTraceHit
				err := b.iterateAddressCallTracesWithSnapshot(ctx, bounds, pinnedHot, ctSnap, coldReader, addr, fromBlock, toBlock, fromRole, desc, fromCur, useFromCur, func(h rawdb.CallTraceHit) (bool, error) {
					if len(l) >= windowSize {
						fromExhausted = false
						return false, nil
					}
					l = append(l, h)
					return true, nil
				})
				if err != nil {
					return nil, false, err
				}
				fromLists = append(fromLists, l)
			}
			fromBatch := mergeDedupCallTraceHits(fromLists, desc, windowSize+1)
			if len(fromBatch) > windowSize {
				fromExhausted = false
				fromBatch = fromBatch[:windowSize]
			}
			if len(fromBatch) == 0 {
				break
			}

			// Clamp to-side scan cursor to the start of fromBatch so skip-ahead
			// jumps directly past irrelevant hotspot chunks!
			if !desc {
				if !useToCur || fromBatch[0].TxNum > toCur+1 {
					if fromBatch[0].TxNum > 0 {
						toCur = fromBatch[0].TxNum - 1
						useToCur = true
					}
				}
			} else {
				if !useToCur || fromBatch[0].TxNum+1 < toCur {
					toCur = fromBatch[0].TxNum + 1
					useToCur = true
				}
			}

			fromLast := fromBatch[len(fromBatch)-1].TxNum
			toLists := make([][]rawdb.CallTraceHit, 0, len(toAddrs))
			toExhausted := true
			hasTruncatedToBound := false
			var truncatedToBound uint64
			for _, addr := range toAddrs {
				var l []rawdb.CallTraceHit
				truncatedThisAddr := false
				err := b.iterateAddressCallTracesWithSnapshot(ctx, bounds, pinnedHot, ctSnap, coldReader, addr, fromBlock, toBlock, toRole, desc, toCur, useToCur, func(h rawdb.CallTraceHit) (bool, error) {
					if (!desc && h.TxNum > fromLast) || (desc && h.TxNum < fromLast) {
						toExhausted = false
						return false, nil
					}
					if len(l) >= windowSize*2 {
						toExhausted = false
						truncatedThisAddr = true
						return false, nil
					}
					l = append(l, h)
					return true, nil
				})
				if err != nil {
					return nil, false, err
				}
				if truncatedThisAddr && len(l) > 0 {
					addrLast := l[len(l)-1].TxNum
					if !hasTruncatedToBound || (!desc && addrLast < truncatedToBound) || (desc && addrLast > truncatedToBound) {
						truncatedToBound = addrLast
						hasTruncatedToBound = true
					}
				}
				toLists = append(toLists, l)
			}
			toBatch := mergeDedupCallTraceHits(toLists, desc, 0)
			if hasTruncatedToBound {
				cut := len(toBatch)
				for k, h := range toBatch {
					if (!desc && h.TxNum > truncatedToBound) || (desc && h.TxNum < truncatedToBound) {
						cut = k
						break
					}
				}
				toBatch = toBatch[:cut]
			}

			// Two-pointer intersection of fromBatch and toBatch.
			i, j := 0, 0
			for i < len(fromBatch) && j < len(toBatch) {
				fa, tb := fromBatch[i].TxNum, toBatch[j].TxNum
				if fa == tb {
					h := fromBatch[i]
					h.Role |= toBatch[j].Role
					matched = append(matched, h)
					if len(matched) > maxHits {
						return matched[:maxHits], true, nil
					}
					i++
					j++
				} else if (!desc && fa < tb) || (desc && fa > tb) {
					i++
				} else {
					j++
				}
			}

			// Advance both cursors cleanly.
			if len(toBatch) == 0 {
				if hasTruncatedToBound {
					fromCur = truncatedToBound
					toCur = truncatedToBound
					useFromCur = true
					useToCur = true
					continue
				}
				if fromExhausted {
					break
				}
				fromCur = fromLast
				useFromCur = true
				continue
			}
			toLast := fromLast
			if hasTruncatedToBound {
				toLast = truncatedToBound
			}
			if fromExhausted && toExhausted {
				break
			}
			if !desc {
				nextCur := min(fromLast, toLast)
				if useFromCur && nextCur <= fromCur {
					nextCur = fromLast
				}
				fromCur = nextCur
				toCur = nextCur
			} else {
				nextCur := max(fromLast, toLast)
				if useFromCur && nextCur >= fromCur {
					nextCur = fromLast
				}
				fromCur = nextCur
				toCur = nextCur
			}
			useFromCur = true
			useToCur = true
		}

		if len(matched) > maxHits {
			return matched[:maxHits], true, nil
		}
		return matched, false, nil
	}

	return nil, false, nil
}
