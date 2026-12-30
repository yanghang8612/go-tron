package blockbuffer

import (
	"bytes"
	"context"
	"errors"
	"math"
	"sort"
	"sync"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

// LayerHistoryData carries one block's pre-encoded ArchiveJournal frames and
// unsolidified RPC/rewind metadata attached directly onto a blockbuffer layer.
// When an ArchiveJournal is attached to Buffer, canonical execution stages
// StateDomainChange+StateTxRange and CallTraceBlockRecord here instead of
// writing state-changeset-v2-*/state-tx-range-v1-*/call-trace-block-v1-* rows
// into layer shards or Pebble.
//
// Instances are immutable once attached before CommitBlock / CommitInflight.
type LayerHistoryData struct {
	BlockNum         uint64
	BlockHash        common.Hash
	BeginTxNum       uint64
	EndTxNum         uint64
	StateFrame       []byte // pre-encoded 80B GTSF frame (zero RLP/Snappy)
	CallTraceFrame   []byte // pre-encoded 80B GTCF frame
	CallTraceBeginTx uint64
	CallTraceRec     *rawdb.CallTraceBlockRecord // normalized; retained only on unsolidified layers
	StateRowCount    uint32
	CallTraceCount   uint32
	LogicalPrevBytes uint64

	// Lazy per-layer state lookup index decoded from StateFrame on first
	// unsolidified RPC query (never allocated during bulk sync).
	indexOnce sync.Once
	index     *layerStateHistoryIndex
	indexErr  error
}

type layerStateRowLoc struct {
	keyHash    uint64
	txNum      uint64
	seq        uint64
	keyStart   uint32
	keyLen     uint16
	prevExists bool
	prevStart  uint32
	prevLen    uint32
}

type layerStateHistoryIndex struct {
	hdr       archivejournal.StateFrameHeader
	rows      []layerStateRowLoc
	byKeyHash map[uint64][]uint32
	byOwner   map[common.AccountID][]uint32
}

// HasState reports whether this layer carries a StateJournal block frame.
func (h *LayerHistoryData) HasState() bool {
	return h != nil && len(h.StateFrame) > 0
}

// HasCallTrace reports whether this layer carries a CallTraceJournal block frame
// or normalized unsolidified CallTraceBlockRecord.
func (h *LayerHistoryData) HasCallTrace() bool {
	return h != nil && (len(h.CallTraceFrame) > 0 || h.CallTraceRec != nil)
}

// TxRange returns the block's StateTxRange when state history is present.
func (h *LayerHistoryData) TxRange() (*rawdb.StateTxRange, bool) {
	if !h.HasState() {
		return nil, false
	}
	return &rawdb.StateTxRange{
		BlockNum:   h.BlockNum,
		BlockHash:  h.BlockHash,
		BeginTxNum: h.BeginTxNum,
		EndTxNum:   h.EndTxNum,
	}, true
}

func (h *LayerHistoryData) byteCharge() int64 {
	if h == nil {
		return 0
	}
	n := int64(len(h.StateFrame)) + int64(len(h.CallTraceFrame))
	if h.CallTraceRec != nil {
		n += int64(len(h.CallTraceRec.Entries)) * 28
	}
	return n
}

// IterateStateChanges decodes every StateDomainChange row in canonical
// ascending (TxNum, Seq) order directly from h.StateFrame.
func (h *LayerHistoryData) IterateStateChanges(fn func(*rawdb.StateDomainChange) (bool, error)) error {
	if !h.HasState() {
		return nil
	}
	_, err := archivejournal.IterateStateFrameRows(0, h.StateFrame, false, func(hdr archivejournal.StateFrameHeader, row archivejournal.DecodedStateRow) (bool, error) {
		ch, err := row.ToStateDomainChange(hdr)
		if err != nil {
			return false, err
		}
		return fn(ch)
	})
	return err
}

func (h *LayerHistoryData) ensureStateIndex() (*layerStateHistoryIndex, error) {
	if !h.HasState() {
		return nil, nil
	}
	h.indexOnce.Do(func() {
		idx := &layerStateHistoryIndex{}
		hdr, err := archivejournal.IterateStateFrameRows(0, h.StateFrame, false, func(hdr archivejournal.StateFrameHeader, row archivejournal.DecodedStateRow) (bool, error) {
			owner, ok := archivejournal.LogicalKeyOwner(row.LogicalKey)
			if !ok {
				return false, errors.New("blockbuffer: invalid logical key in layer state frame")
			}
			if idx.byKeyHash == nil {
				capHint := int(hdr.RowCount)
				idx.rows = make([]layerStateRowLoc, 0, capHint)
				idx.byKeyHash = make(map[uint64][]uint32, capHint)
				idx.byOwner = make(map[common.AccountID][]uint32, min(capHint, 256))
			}
			kh := archivejournal.HashLogicalKey(row.LogicalKey)
			pos := uint32(len(idx.rows))
			idx.rows = append(idx.rows, layerStateRowLoc{
				keyHash:    kh,
				txNum:      row.TxNum,
				seq:        row.Seq,
				keyStart:   uint32(row.KeyFileOffset),
				keyLen:     uint16(len(row.LogicalKey)),
				prevExists: row.PrevExists,
				prevStart:  uint32(row.PrevFileOffset),
				prevLen:    row.PrevLen,
			})
			idx.byKeyHash[kh] = append(idx.byKeyHash[kh], pos)
			idx.byOwner[owner] = append(idx.byOwner[owner], pos)
			return true, nil
		})
		if err != nil {
			h.indexErr = err
			return
		}
		idx.hdr = hdr
		h.index = idx
	})
	return h.index, h.indexErr
}

func (h *LayerHistoryData) decodeRow(loc layerStateRowLoc) (*rawdb.StateDomainChange, error) {
	lk := h.StateFrame[loc.keyStart : loc.keyStart+uint32(loc.keyLen)]
	flat, owner, gen, dom, key, err := archivejournal.DecodeLogicalKey(lk)
	if err != nil {
		return nil, err
	}
	out := &rawdb.StateDomainChange{
		BlockNum:   h.BlockNum,
		BlockHash:  h.BlockHash,
		TxNum:      loc.txNum,
		Seq:        loc.seq,
		FlatDomain: flat,
		Owner:      owner,
		Generation: gen,
		Domain:     dom,
		PrevExists: loc.prevExists,
	}
	if len(key) > 0 {
		out.Key = append([]byte(nil), key...)
	}
	if loc.prevExists && loc.prevLen > 0 {
		out.Prev = append([]byte(nil), h.StateFrame[loc.prevStart:loc.prevStart+loc.prevLen]...)
	}
	return out, nil
}

func (h *LayerHistoryData) firstChangeByKey(targetTx, headTx uint64, logicalKey []byte, keyHash uint64) (*rawdb.StateDomainChange, error) {
	if !h.HasState() || h.EndTxNum <= targetTx || h.BeginTxNum > headTx {
		return nil, nil
	}
	idx, err := h.ensureStateIndex()
	if err != nil || idx == nil {
		return nil, err
	}
	list := idx.byKeyHash[keyHash]
	if len(list) == 0 {
		return nil, nil
	}
	start := sort.Search(len(list), func(i int) bool {
		return idx.rows[list[i]].txNum > targetTx
	})
	for i := start; i < len(list); i++ {
		loc := idx.rows[list[i]]
		if loc.txNum > headTx {
			break
		}
		if int(loc.keyLen) != len(logicalKey) {
			continue
		}
		if !bytes.Equal(h.StateFrame[loc.keyStart:loc.keyStart+uint32(loc.keyLen)], logicalKey) {
			continue
		}
		return h.decodeRow(loc)
	}
	return nil, nil
}

func (h *LayerHistoryData) iterateChangesByKey(targetTx, headTx uint64, logicalKey []byte, keyHash uint64, fn func(*rawdb.StateDomainChange) (bool, error)) (bool, error) {
	if !h.HasState() || h.EndTxNum <= targetTx || h.BeginTxNum > headTx {
		return true, nil
	}
	idx, err := h.ensureStateIndex()
	if err != nil || idx == nil {
		return false, err
	}
	list := idx.byKeyHash[keyHash]
	if len(list) == 0 {
		return true, nil
	}
	start := sort.Search(len(list), func(i int) bool {
		return idx.rows[list[i]].txNum > targetTx
	})
	for i := start; i < len(list); i++ {
		loc := idx.rows[list[i]]
		if loc.txNum > headTx {
			break
		}
		if int(loc.keyLen) != len(logicalKey) {
			continue
		}
		if !bytes.Equal(h.StateFrame[loc.keyStart:loc.keyStart+uint32(loc.keyLen)], logicalKey) {
			continue
		}
		ch, err := h.decodeRow(loc)
		if err != nil {
			return false, err
		}
		cont, err := fn(ch)
		if err != nil || !cont {
			return false, err
		}
	}
	return true, nil
}

func (h *LayerHistoryData) visitOwnerRows(targetTx, headTx uint64, owner common.AccountID, fn func(loc layerStateRowLoc, logicalKey []byte) (bool, error)) (bool, error) {
	if !h.HasState() || h.EndTxNum <= targetTx || h.BeginTxNum > headTx {
		return true, nil
	}
	idx, err := h.ensureStateIndex()
	if err != nil || idx == nil {
		return false, err
	}
	list := idx.byOwner[owner]
	if len(list) == 0 {
		return true, nil
	}
	start := sort.Search(len(list), func(i int) bool {
		return idx.rows[list[i]].txNum > targetTx
	})
	for i := start; i < len(list); i++ {
		loc := idx.rows[list[i]]
		if loc.txNum > headTx {
			break
		}
		lk := h.StateFrame[loc.keyStart : loc.keyStart+uint32(loc.keyLen)]
		cont, err := fn(loc, lk)
		if err != nil || !cont {
			return false, err
		}
	}
	return true, nil
}

func (h *LayerHistoryData) iterateCallTraces(
	addr common.AccountID,
	roleFilter rawdb.CallTraceRole,
	desc bool,
	cursorTxNum uint64,
	useCursor bool,
	fn func(rawdb.CallTraceHit) (bool, error),
) (bool, error) {
	if h == nil || h.CallTraceRec == nil || len(h.CallTraceRec.Entries) == 0 {
		return true, nil
	}
	entries := h.CallTraceRec.Entries
	idx := sort.Search(len(entries), func(i int) bool {
		return bytes.Compare(entries[i].Addr[:], addr[:]) >= 0
	})
	if idx >= len(entries) || entries[idx].Addr != addr {
		return true, nil
	}
	end := idx + 1
	for end < len(entries) && entries[end].Addr == addr {
		end++
	}
	if !desc {
		for i := idx; i < end; i++ {
			e := entries[i]
			txNum := h.CallTraceBeginTx + uint64(e.TxIndex)
			if useCursor && txNum <= cursorTxNum {
				continue
			}
			if roleFilter != 0 && e.Role&roleFilter == 0 {
				continue
			}
			cont, err := fn(rawdb.CallTraceHit{
				BlockNum: h.BlockNum,
				TxIndex:  e.TxIndex,
				TxNum:    txNum,
				Role:     e.Role,
			})
			if err != nil || !cont {
				return false, err
			}
		}
		return true, nil
	}
	for i := end - 1; i >= idx; i-- {
		e := entries[i]
		txNum := h.CallTraceBeginTx + uint64(e.TxIndex)
		if useCursor && txNum >= cursorTxNum {
			continue
		}
		if roleFilter != 0 && e.Role&roleFilter == 0 {
			continue
		}
		cont, err := fn(rawdb.CallTraceHit{
			BlockNum: h.BlockNum,
			TxIndex:  e.TxIndex,
			TxNum:    txNum,
			Role:     e.Role,
		})
		if err != nil || !cont {
			return false, err
		}
	}
	return true, nil
}

// --- Buffer ArchiveJournal & LayerHistoryData Wiring ---

// SetArchiveJournal attaches or detaches the dual-stream ArchiveJournal used
// by FlushUpTo/Flush and zero-gap ReadSnapshot pinning.
func (b *Buffer) SetArchiveJournal(j *archivejournal.Journal) {
	if b == nil {
		return
	}
	b.flushMu.Lock()
	b.journal.Store(j)
	b.flushMu.Unlock()
}

// ArchiveJournal returns the attached ArchiveJournal, or nil when running in
// legacy Pebble hot-history mode.
func (b *Buffer) ArchiveJournal() *archivejournal.Journal {
	if b == nil {
		return nil
	}
	return b.journal.Load()
}

// SetOnSolidifiedFlushed registers a callback invoked outside flushMu after
// FlushUpTo/Flush durably flushes layers through flushedUpTo and drops them
// from memory.
func (b *Buffer) SetOnSolidifiedFlushed(fn func(flushedUpTo uint64)) {
	if b == nil {
		return
	}
	if fn == nil {
		b.onSolidifiedFlushed.Store(nil)
		return
	}
	b.onSolidifiedFlushed.Store(&fn)
}

func (b *Buffer) notifySolidifiedFlushed(flushedUpTo uint64) {
	if b == nil {
		return
	}
	if fnPtr := b.onSolidifiedFlushed.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)(flushedUpTo)
	}
}

func setLayerHistoryData(target *layer, h *LayerHistoryData) {
	prev := target.history.Swap(h)
	delta := h.byteCharge() - prev.byteCharge()
	if delta != 0 {
		target.approxBytes.Add(delta)
	}
}

// SetActiveHistoryData attaches pre-encoded ArchiveJournal frames and
// unsolidified metadata to the newest in-flight layer before CommitBlock.
func (b *Buffer) SetActiveHistoryData(h *LayerHistoryData) error {
	if b == nil {
		return errors.New("blockbuffer: nil buffer")
	}
	b.mu.RLock()
	target := b.newestInflightLocked()
	b.mu.RUnlock()
	if target == nil {
		return errors.New("blockbuffer: set history data with no active layer")
	}
	setLayerHistoryData(target, h)
	return nil
}

// SetInflightHistoryData attaches pre-encoded ArchiveJournal frames and
// unsolidified metadata to a specific in-flight layer (used by async_commit).
func (b *Buffer) SetInflightHistoryData(handle InflightHandle, h *LayerHistoryData) error {
	if b == nil || !handle.Valid() {
		return errors.New("blockbuffer: set history data with invalid inflight handle")
	}
	b.mu.RLock()
	inflight := b.layerInflightLocked(handle.l)
	b.mu.RUnlock()
	if !inflight {
		return errors.New("blockbuffer: set history data for non-inflight layer")
	}
	setLayerHistoryData(handle.l, h)
	return nil
}

// LayerHistoryByBlock returns the LayerHistoryData attached to blockNum if it
// is currently present in any committed or in-flight layer of b.
func (b *Buffer) LayerHistoryByBlock(blockNum uint64) (*LayerHistoryData, bool) {
	if b == nil {
		return nil, false
	}
	view := b.loadReadView()
	if view == nil {
		return nil, false
	}
	for i := len(view.inflight) - 1; i >= 0; i-- {
		l := view.inflight[i]
		if l != nil && l.number == blockNum {
			if h := l.history.Load(); h != nil {
				return h, true
			}
		}
	}
	for i := len(view.layers) - 1; i >= 0; i-- {
		l := view.layers[i]
		if l != nil && l.number == blockNum {
			if h := l.history.Load(); h != nil {
				return h, true
			}
		}
	}
	return nil, false
}

func collectLayerHistoryFrames(layers []*layer) []archivejournal.FlushedBlockFrames {
	var frames []archivejournal.FlushedBlockFrames
	for _, l := range layers {
		if l == nil {
			continue
		}
		h := l.history.Load()
		if h == nil || (len(h.StateFrame) == 0 && len(h.CallTraceFrame) == 0) {
			continue
		}
		frames = append(frames, archivejournal.FlushedBlockFrames{
			BlockNum:       h.BlockNum,
			StateFrame:     h.StateFrame,
			CallTraceFrame: h.CallTraceFrame,
		})
	}
	return frames
}

// --- Zero-Gap Pinned State History View (blockbuffer + ArchiveJournal) ---

// HotHistoryView provides a zero-gap, refcount-pinned state history read view
// spanning [ArchiveJournal StateView -> committed blockbuffer layers <= maxBlock].
// It structurally satisfies state.HotStateHistoryReader.
type HotHistoryView struct {
	snapshot  *ReadSnapshot
	maxBlock  uint64
	stateView *archivejournal.StateView
	layers    []*LayerHistoryData // ascending by BlockNum, all HasState() && <= maxBlock
}

func buildHotHistoryView(stateView *archivejournal.StateView, layers []*layer, maxBlock uint64) *HotHistoryView {
	var histLayers []*LayerHistoryData
	for _, l := range layers {
		if l == nil || l.number > maxBlock {
			continue
		}
		if h := l.history.Load(); h != nil && h.HasState() {
			histLayers = append(histLayers, h)
		}
	}
	return &HotHistoryView{
		maxBlock:  maxBlock,
		stateView: stateView,
		layers:    histLayers,
	}
}

// NewHotHistoryView captures a zero-gap pinned HotHistoryView over committed
// buffer layers <= maxBlock plus the attached ArchiveJournal under flushMu.
// Returns (nil, noop) when no ArchiveJournal is attached.
func (b *Buffer) NewHotHistoryView(maxBlock uint64) (*HotHistoryView, func()) {
	if b == nil {
		return nil, func() {}
	}
	b.flushMu.Lock()
	j := b.journal.Load()
	if j == nil {
		b.flushMu.Unlock()
		return nil, func() {}
	}
	b.mu.RLock()
	sv, release := j.PinStateView(maxBlock)
	hv := buildHotHistoryView(sv, b.layers, maxBlock)
	b.mu.RUnlock()
	b.flushMu.Unlock()
	return hv, release
}

// HotHistory returns the zero-gap pinned HotHistoryView captured with this
// ReadSnapshot, or nil when Buffer had no ArchiveJournal attached.
func (s *ReadSnapshot) HotHistory() *HotHistoryView {
	if !s.retain() {
		return nil
	}
	defer s.release()
	if !s.hasArchiveJournal {
		return nil
	}
	return s.hotHistory
}

// Bounds returns the inclusive block range covered across the pinned
// ArchiveJournal StateView and unsolidified blockbuffer layers.
func (v *HotHistoryView) Bounds() (fromBlock, toBlock uint64, ok bool) {
	if v != nil && v.snapshot != nil {
		if !v.snapshot.retain() {
			return 0, 0, false
		}
		defer v.snapshot.release()
	}

	if v == nil {
		return 0, 0, false
	}
	if jf, jt, jok := v.stateView.Bounds(); jok {
		fromBlock, toBlock, ok = jf, jt, true
	}
	return contiguousLayerBounds(fromBlock, toBlock, ok, v.layers)
}

// A gap must remain visible to rewind preflight and archive readers.
func contiguousLayerBounds(fromBlock, toBlock uint64, ok bool, layers []*LayerHistoryData) (uint64, uint64, bool) {
	for _, l := range layers {
		n := l.BlockNum
		if !ok {
			fromBlock, toBlock, ok = n, n, true
			continue
		}
		if n > toBlock && n-toBlock > 1 {
			break
		}
		fromBlock = min(fromBlock, n)
		toBlock = max(toBlock, n)
	}
	return fromBlock, toBlock, ok
}

// ReadStateTxRange resolves blockNum's StateTxRange from blockbuffer layers
// first, then from the pinned ArchiveJournal StateView.
func (v *HotHistoryView) ReadStateTxRange(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	if v != nil && v.snapshot != nil {
		if !v.snapshot.retain() {
			return nil, false, ErrSnapshotClosed
		}
		defer v.snapshot.release()
	}

	if v == nil || blockNum > v.maxBlock {
		return nil, false, nil
	}
	if len(v.layers) > 0 && blockNum >= v.layers[0].BlockNum && blockNum <= v.layers[len(v.layers)-1].BlockNum {
		i := sort.Search(len(v.layers), func(i int) bool {
			return v.layers[i].BlockNum >= blockNum
		})
		if i < len(v.layers) && v.layers[i].BlockNum == blockNum {
			tr, ok := v.layers[i].TxRange()
			return tr, ok, nil
		}
	}
	if v.stateView != nil {
		return v.stateView.ReadStateTxRange(blockNum)
	}
	return nil, false, nil
}

func (v *HotHistoryView) FirstChangeByKey(
	ctx context.Context,
	fromBlock, toBlock, targetTxNum, headTxNum uint64,
	flatDomain rawdb.StateFlatDomain,
	owner common.Address,
	generation uint64,
	domain kvdomains.KVDomain,
	key []byte,
) (*rawdb.StateDomainChange, error) {
	if v != nil && v.snapshot != nil {
		if !v.snapshot.retain() {
			return nil, ErrSnapshotClosed
		}
		defer v.snapshot.release()
	}

	if v == nil || targetTxNum >= headTxNum || fromBlock >= toBlock {
		return nil, nil
	}
	if toBlock > v.maxBlock {
		toBlock = v.maxBlock
	}
	if fromBlock >= toBlock {
		return nil, nil
	}
	if v.stateView != nil {
		ch, err := v.stateView.FirstChangeByKey(ctx, fromBlock, toBlock, targetTxNum, headTxNum, flatDomain, owner, generation, domain, key)
		if err != nil || ch != nil {
			return ch, err
		}
	}
	if len(v.layers) == 0 {
		return nil, nil
	}
	minBlock := fromBlock + 1
	lk := archivejournal.EncodeLogicalKey(flatDomain, owner, generation, domain, key)
	kh := archivejournal.HashLogicalKey(lk)
	for _, h := range v.layers {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if h.BlockNum < minBlock {
			continue
		}
		if h.BlockNum > toBlock {
			break
		}
		ch, err := h.firstChangeByKey(targetTxNum, headTxNum, lk, kh)
		if err != nil || ch != nil {
			return ch, err
		}
	}
	return nil, nil
}

func (v *HotHistoryView) FirstChangesByKeys(
	ctx context.Context,
	fromBlock, toBlock, targetTxNum, headTxNum uint64,
	owner common.Address,
	generation uint64,
	domain kvdomains.KVDomain,
	keys [][]byte,
) (map[string]*rawdb.StateDomainChange, error) {
	if v != nil && v.snapshot != nil {
		if !v.snapshot.retain() {
			return nil, ErrSnapshotClosed
		}
		defer v.snapshot.release()
	}

	out := make(map[string]*rawdb.StateDomainChange)
	if v == nil || len(keys) == 0 || targetTxNum >= headTxNum || fromBlock >= toBlock {
		return out, nil
	}
	if toBlock > v.maxBlock {
		toBlock = v.maxBlock
	}
	if fromBlock >= toBlock {
		return out, nil
	}
	if v.stateView != nil {
		var err error
		out, err = v.stateView.FirstChangesByKeys(ctx, fromBlock, toBlock, targetTxNum, headTxNum, owner, generation, domain, keys)
		if err != nil {
			return nil, err
		}
	}
	if len(v.layers) == 0 {
		return out, nil
	}
	type pendingKey struct {
		ks string
		lk []byte
		kh uint64
	}
	var rem []pendingKey
	seen := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		ks := string(k)
		if _, done := out[ks]; done {
			continue
		}
		if _, dup := seen[ks]; dup {
			continue
		}
		seen[ks] = struct{}{}
		lk := archivejournal.EncodeLogicalKey(rawdb.StateFlatDomainKVLatest, owner, generation, domain, k)
		rem = append(rem, pendingKey{ks: ks, lk: lk, kh: archivejournal.HashLogicalKey(lk)})
	}
	if len(rem) == 0 {
		return out, nil
	}
	minBlock := fromBlock + 1
	for _, h := range v.layers {
		if len(rem) == 0 {
			break
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if h.BlockNum < minBlock {
			continue
		}
		if h.BlockNum > toBlock {
			break
		}
		nextRem := rem[:0]
		for _, pk := range rem {
			ch, err := h.firstChangeByKey(targetTxNum, headTxNum, pk.lk, pk.kh)
			if err != nil {
				return nil, err
			}
			if ch != nil {
				out[pk.ks] = ch
			} else {
				nextRem = append(nextRem, pk)
			}
		}
		rem = nextRem
	}
	return out, nil
}

func (v *HotHistoryView) FirstChangesByPrefix(
	ctx context.Context,
	fromBlock, toBlock, targetTxNum, headTxNum uint64,
	owner common.Address,
	generation uint64,
	domain kvdomains.KVDomain,
	prefix []byte,
	skipKey func(key []byte) bool,
) (map[string]*rawdb.StateDomainChange, error) {
	if v != nil && v.snapshot != nil {
		if !v.snapshot.retain() {
			return nil, ErrSnapshotClosed
		}
		defer v.snapshot.release()
	}

	out := make(map[string]*rawdb.StateDomainChange)
	if v == nil || targetTxNum >= headTxNum || fromBlock >= toBlock {
		return out, nil
	}
	if toBlock > v.maxBlock {
		toBlock = v.maxBlock
	}
	if fromBlock >= toBlock {
		return out, nil
	}
	if v.stateView != nil {
		var err error
		out, err = v.stateView.FirstChangesByPrefix(ctx, fromBlock, toBlock, targetTxNum, headTxNum, owner, generation, domain, prefix, skipKey)
		if err != nil {
			return nil, err
		}
	}
	if len(v.layers) == 0 {
		return out, nil
	}
	minBlock := fromBlock + 1
	wantPrefix := archivejournal.AppendLogicalKVPrefix(nil, owner, generation, domain, prefix)
	ownerID := owner.AccountID()
	for _, h := range v.layers {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if h.BlockNum < minBlock {
			continue
		}
		if h.BlockNum > toBlock {
			break
		}
		_, err := h.visitOwnerRows(targetTxNum, headTxNum, ownerID, func(loc layerStateRowLoc, logicalKey []byte) (bool, error) {
			if !bytes.HasPrefix(logicalKey, wantPrefix) {
				return true, nil
			}
			_, _, _, _, rowKey, err := archivejournal.DecodeLogicalKey(logicalKey)
			if err != nil {
				return false, err
			}
			ks := string(rowKey)
			if _, exists := out[ks]; exists {
				return true, nil
			}
			if skipKey != nil && skipKey(rowKey) {
				return true, nil
			}
			ch, err := h.decodeRow(loc)
			if err != nil {
				return false, err
			}
			out[ks] = ch
			return true, nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (v *HotHistoryView) FirstChangesByDomains(
	ctx context.Context,
	fromBlock, toBlock, targetTxNum, headTxNum uint64,
	owner common.Address,
	generation uint64,
	domains []kvdomains.KVDomain,
	skipKey func(d kvdomains.KVDomain, key []byte) bool,
) (map[kvdomains.KVDomain]map[string]*rawdb.StateDomainChange, error) {
	if v != nil && v.snapshot != nil {
		if !v.snapshot.retain() {
			return nil, ErrSnapshotClosed
		}
		defer v.snapshot.release()
	}

	out := make(map[kvdomains.KVDomain]map[string]*rawdb.StateDomainChange, len(domains))
	if v == nil || len(domains) == 0 || targetTxNum >= headTxNum || fromBlock >= toBlock {
		return out, nil
	}
	if toBlock > v.maxBlock {
		toBlock = v.maxBlock
	}
	if fromBlock >= toBlock {
		return out, nil
	}
	if v.stateView != nil {
		var err error
		out, err = v.stateView.FirstChangesByDomains(ctx, fromBlock, toBlock, targetTxNum, headTxNum, owner, generation, domains, skipKey)
		if err != nil {
			return nil, err
		}
	}
	if len(v.layers) == 0 {
		return out, nil
	}
	wantDom := make(map[kvdomains.KVDomain]struct{}, len(domains))
	for _, d := range domains {
		wantDom[d] = struct{}{}
	}
	minBlock := fromBlock + 1
	ownerID := owner.AccountID()
	for _, h := range v.layers {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if h.BlockNum < minBlock {
			continue
		}
		if h.BlockNum > toBlock {
			break
		}
		_, err := h.visitOwnerRows(targetTxNum, headTxNum, ownerID, func(loc layerStateRowLoc, logicalKey []byte) (bool, error) {
			if len(logicalKey) < 1+common.AccountIDLength+10 || rawdb.StateFlatDomain(logicalKey[0]) != rawdb.StateFlatDomainKVLatest {
				return true, nil
			}
			_, _, rowGen, rowDom, rowKey, err := archivejournal.DecodeLogicalKey(logicalKey)
			if err != nil {
				return false, err
			}
			if rowGen != generation {
				return true, nil
			}
			if _, ok := wantDom[rowDom]; !ok {
				return true, nil
			}
			byKey := out[rowDom]
			ks := string(rowKey)
			if byKey != nil {
				if _, exists := byKey[ks]; exists {
					return true, nil
				}
			}
			if skipKey != nil && skipKey(rowDom, rowKey) {
				return true, nil
			}
			ch, err := h.decodeRow(loc)
			if err != nil {
				return false, err
			}
			if byKey == nil {
				byKey = make(map[string]*rawdb.StateDomainChange)
				out[rowDom] = byKey
			}
			byKey[ks] = ch
			return true, nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (v *HotHistoryView) IterateChangesByKey(
	ctx context.Context,
	fromBlock, toBlock, targetTxNum, headTxNum uint64,
	flatDomain rawdb.StateFlatDomain,
	owner common.Address,
	generation uint64,
	domain kvdomains.KVDomain,
	key []byte,
	fn func(*rawdb.StateDomainChange) (bool, error),
) error {
	if v != nil && v.snapshot != nil {
		if !v.snapshot.retain() {
			return ErrSnapshotClosed
		}
		defer v.snapshot.release()
	}

	if v == nil || targetTxNum >= headTxNum || fromBlock >= toBlock {
		return nil
	}
	if toBlock > v.maxBlock {
		toBlock = v.maxBlock
	}
	if fromBlock >= toBlock {
		return nil
	}
	var (
		stopped     bool
		journalMaxB uint64
		hasJournalB bool
	)
	if v.stateView != nil {
		if _, jt, ok := v.stateView.Bounds(); ok {
			journalMaxB = jt
			hasJournalB = true
		}
		if err := v.stateView.IterateChangesByKey(ctx, fromBlock, toBlock, targetTxNum, headTxNum, flatDomain, owner, generation, domain, key, func(ch *rawdb.StateDomainChange) (bool, error) {
			cont, err := fn(ch)
			if err != nil || !cont {
				stopped = true
				return false, err
			}
			return true, nil
		}); err != nil {
			return err
		}
		if stopped {
			return nil
		}
	}
	if len(v.layers) == 0 {
		return nil
	}
	minBlock := fromBlock + 1
	if hasJournalB && journalMaxB+1 > minBlock {
		minBlock = journalMaxB + 1
	}
	lk := archivejournal.EncodeLogicalKey(flatDomain, owner, generation, domain, key)
	kh := archivejournal.HashLogicalKey(lk)
	for _, h := range v.layers {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if h.BlockNum < minBlock {
			continue
		}
		if h.BlockNum > toBlock {
			break
		}
		cont, err := h.iterateChangesByKey(targetTxNum, headTxNum, lk, kh, fn)
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

func (v *HotHistoryView) IterateChangesByPrefix(
	ctx context.Context,
	fromBlock, toBlock, targetTxNum, headTxNum uint64,
	owner common.Address,
	generation uint64,
	domain kvdomains.KVDomain,
	prefix []byte,
	fn func(*rawdb.StateDomainChange) (bool, error),
) error {
	if v != nil && v.snapshot != nil {
		if !v.snapshot.retain() {
			return ErrSnapshotClosed
		}
		defer v.snapshot.release()
	}

	if v == nil || targetTxNum >= headTxNum || fromBlock >= toBlock {
		return nil
	}
	if toBlock > v.maxBlock {
		toBlock = v.maxBlock
	}
	if fromBlock >= toBlock {
		return nil
	}
	var (
		stopped     bool
		journalMaxB uint64
		hasJournalB bool
	)
	if v.stateView != nil {
		if _, jt, ok := v.stateView.Bounds(); ok {
			journalMaxB = jt
			hasJournalB = true
		}
		if err := v.stateView.IterateChangesByPrefix(ctx, fromBlock, toBlock, targetTxNum, headTxNum, owner, generation, domain, prefix, func(ch *rawdb.StateDomainChange) (bool, error) {
			cont, err := fn(ch)
			if err != nil || !cont {
				stopped = true
				return false, err
			}
			return true, nil
		}); err != nil {
			return err
		}
		if stopped {
			return nil
		}
	}
	if len(v.layers) == 0 {
		return nil
	}
	minBlock := fromBlock + 1
	if hasJournalB && journalMaxB+1 > minBlock {
		minBlock = journalMaxB + 1
	}
	wantPrefix := archivejournal.AppendLogicalKVPrefix(nil, owner, generation, domain, prefix)
	ownerID := owner.AccountID()
	for _, h := range v.layers {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if h.BlockNum < minBlock {
			continue
		}
		if h.BlockNum > toBlock {
			break
		}
		cont, err := h.visitOwnerRows(targetTxNum, headTxNum, ownerID, func(loc layerStateRowLoc, logicalKey []byte) (bool, error) {
			if !bytes.HasPrefix(logicalKey, wantPrefix) {
				return true, nil
			}
			ch, err := h.decodeRow(loc)
			if err != nil {
				return false, err
			}
			return fn(ch)
		})
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

// --- Zero-Gap Pinned CallTrace Snapshot (blockbuffer + ArchiveJournal) ---

// CallTraceBufferSnapshot pins both the ArchiveJournal CallTraceView (including
// .ctip tip chunks and active live-tip map) and committed unsolidified
// blockbuffer layers <= maxBlock atomically under Buffer.flushMu.
type CallTraceBufferSnapshot struct {
	maxBlock uint64
	view     *archivejournal.CallTraceView
	layers   []*LayerHistoryData // ascending by BlockNum, all HasCallTrace() && <= maxBlock
}

// PinCallTraceSnapshot captures a zero-gap CallTraceBufferSnapshot through
// maxBlock under flushMu. Returns (nil, noop) when no ArchiveJournal is attached.
func (b *Buffer) PinCallTraceSnapshot(maxBlock uint64) (*CallTraceBufferSnapshot, func()) {
	if b == nil {
		return nil, func() {}
	}
	b.flushMu.Lock()
	j := b.journal.Load()
	if j == nil {
		b.flushMu.Unlock()
		return nil, func() {}
	}
	b.mu.RLock()
	ctView, release := j.PinCallTraceView(maxBlock)
	var ctLayers []*LayerHistoryData
	for _, l := range b.layers {
		if l == nil || l.number > maxBlock {
			continue
		}
		if h := l.history.Load(); h != nil && h.HasCallTrace() {
			ctLayers = append(ctLayers, h)
		}
	}
	b.mu.RUnlock()
	b.flushMu.Unlock()
	return &CallTraceBufferSnapshot{
		maxBlock: maxBlock,
		view:     ctView,
		layers:   ctLayers,
	}, release
}

// Bounds returns the inclusive block range covered across the pinned
// CallTraceJournal view and unsolidified blockbuffer layers.
func (s *CallTraceBufferSnapshot) Bounds() (fromBlock, toBlock uint64, ok bool) {
	if s == nil {
		return 0, 0, false
	}
	if jf, jt, jok := s.view.Bounds(); jok {
		fromBlock, toBlock, ok = jf, jt, true
	}
	// Only advertise the first continuous interval. Consumers compare its
	// upper bound with the canonical head to detect an uncaptured suffix.
	return contiguousLayerBounds(fromBlock, toBlock, ok, s.layers)
}

// IterateAddressCallTraces streams matching CallTraceHit entries for addr
// across [fromBlock, toBlock] in ascending (!desc) or descending (desc) global
// txNum order over CallTraceJournal + unsolidified blockbuffer layers with zero
// overlap or gap.
func (s *CallTraceBufferSnapshot) IterateAddressCallTraces(
	ctx context.Context,
	addr common.AccountID,
	fromBlock, toBlock uint64,
	roleFilter rawdb.CallTraceRole,
	desc bool,
	cursorTxNum uint64,
	useCursor bool,
	fn func(rawdb.CallTraceHit) (bool, error),
) error {
	if s == nil || toBlock < fromBlock {
		return nil
	}
	if toBlock > s.maxBlock {
		toBlock = s.maxBlock
	}
	if toBlock < fromBlock {
		return nil
	}

	var (
		hasJ    bool
		jFrom   uint64
		jTo     uint64
		bufFrom uint64
		bufTo   uint64
		hasBuf  bool
	)
	if jf, jt, ok := s.view.Bounds(); ok {
		if jt >= fromBlock && jf <= toBlock {
			jFrom = max(fromBlock, jf)
			jTo = min(toBlock, jt)
			hasJ = jFrom <= jTo
		}
	}
	if len(s.layers) > 0 {
		minBuf := fromBlock
		if hasJ && jTo+1 > minBuf {
			minBuf = jTo + 1
		}
		lf := s.layers[0].BlockNum
		lt := s.layers[len(s.layers)-1].BlockNum
		if lt >= minBuf && lf <= toBlock {
			bufFrom = max(minBuf, lf)
			bufTo = min(toBlock, lt)
			hasBuf = bufFrom <= bufTo
		}
	}

	stopped := false
	wrap := func(hit rawdb.CallTraceHit) (bool, error) {
		cont, err := fn(hit)
		if err != nil || !cont {
			stopped = true
			return false, err
		}
		return true, nil
	}

	runJournal := func() error {
		if !hasJ || stopped {
			return nil
		}
		return s.view.IterateAddressCallTraces(ctx, addr, jFrom, jTo, roleFilter, desc, cursorTxNum, useCursor, wrap)
	}
	runBuffer := func() error {
		if !hasBuf || stopped {
			return nil
		}
		if !desc {
			for _, h := range s.layers {
				if ctx != nil {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				if h.BlockNum < bufFrom {
					continue
				}
				if h.BlockNum > bufTo {
					break
				}
				cont, err := h.iterateCallTraces(addr, roleFilter, false, cursorTxNum, useCursor, wrap)
				if err != nil || !cont {
					return err
				}
			}
			return nil
		}
		for i := len(s.layers) - 1; i >= 0; i-- {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			h := s.layers[i]
			if h.BlockNum > bufTo {
				continue
			}
			if h.BlockNum < bufFrom {
				break
			}
			cont, err := h.iterateCallTraces(addr, roleFilter, true, cursorTxNum, useCursor, wrap)
			if err != nil || !cont {
				return err
			}
		}
		return nil
	}

	if !desc {
		if err := runJournal(); err != nil {
			return err
		}
		return runBuffer()
	}
	if err := runBuffer(); err != nil {
		return err
	}
	return runJournal()
}

func pinSnapshotArchiveState(b *Buffer, layers []*layer, maxBlock *uint64) (hasJournal bool, sv *archivejournal.StateView, release func(), hv *HotHistoryView) {
	j := b.journal.Load()
	if j == nil {
		return false, nil, nil, nil
	}
	limit := uint64(math.MaxUint64)
	if maxBlock != nil {
		limit = *maxBlock
	}
	sv, release = j.PinStateView(limit)
	hv = buildHotHistoryView(sv, layers, limit)
	return true, sv, release, hv
}
