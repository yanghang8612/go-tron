package state

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"unsafe"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	statedomains "github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const (
	maxPooledCommitmentItemBytes   = 1 << 20
	maxPooledCommitmentUpdates     = 4096
	maxPooledCommitmentKeyArena    = maxPooledCommitmentItemBytes - (8 << 10)
	maxPooledCommitmentBeforeArena = maxPooledCommitmentItemBytes - (8 << 10)
)

// commitmentUpdateBatch owns the transient update descriptors, their packed
// physical keys, and (when pooled via commitWithStatsOptions) the pre-encoded
// KV before-image arena until the commitment fold returns. Keeping these
// allocations behind one explicit lifetime lets the synchronous fold and the
// async CapturedCommit return them safely without changing any layer value's
// ownership.
type commitmentUpdateBatch struct {
	updates     []rawdb.StateCommitmentUpdate
	keyArena    []byte
	beforeArena *[]byte
}

var commitmentUpdateBatchPool = sync.Pool{
	New: func() any { return new(commitmentUpdateBatch) },
}

var commitmentBeforeArenaPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, 4<<10)
		return &buf
	},
}

func borrowCommitmentBeforeArena(size int) *[]byte {
	if size <= 0 {
		return nil
	}
	if size > maxPooledCommitmentBeforeArena {
		buf := make([]byte, 0, size)
		return &buf
	}
	ptr := commitmentBeforeArenaPool.Get().(*[]byte)
	if cap(*ptr) < size {
		*ptr = make([]byte, 0, size)
	} else {
		*ptr = (*ptr)[:0]
	}
	return ptr
}

func releaseCommitmentBeforeArena(ptr *[]byte) {
	if ptr == nil {
		return
	}
	if cap(*ptr) > maxPooledCommitmentBeforeArena {
		*ptr = nil
		return
	}
	*ptr = (*ptr)[:0]
	commitmentBeforeArenaPool.Put(ptr)
}

func borrowCommitmentUpdateBatch(updateCount, keyArenaSize int) *commitmentUpdateBatch {
	batch := commitmentUpdateBatchPool.Get().(*commitmentUpdateBatch)
	if cap(batch.updates) < updateCount {
		batch.updates = make([]rawdb.StateCommitmentUpdate, updateCount)
	} else {
		batch.updates = batch.updates[:updateCount]
	}
	if cap(batch.keyArena) < keyArenaSize {
		batch.keyArena = make([]byte, 0, keyArenaSize)
	} else {
		batch.keyArena = batch.keyArena[:0]
	}
	batch.beforeArena = nil
	return batch
}

func commitmentPoolPageRoundedBytes(n int) int {
	const goHeapPageSize = 8 << 10
	if n <= 0 {
		return 0
	}
	return ((n + goHeapPageSize - 1) / goHeapPageSize) * goHeapPageSize
}

func (b *commitmentUpdateBatch) pooledHeapBytes() int {
	if b == nil {
		return 0
	}
	wrapperBytes := max(int(unsafe.Sizeof(*b)), 128)
	return wrapperBytes +
		commitmentPoolPageRoundedBytes(cap(b.updates)*int(unsafe.Sizeof(rawdb.StateCommitmentUpdate{}))) +
		commitmentPoolPageRoundedBytes(cap(b.keyArena))
}

func (b *commitmentUpdateBatch) release() {
	if b == nil {
		return
	}
	clear(b.updates)
	// Release beforeArena unconditionally BEFORE the oversized early-return
	// check on updates/keyArena so a large key/update batch never strands a
	// normal-sized pooled before-image buffer.
	if b.beforeArena != nil {
		releaseCommitmentBeforeArena(b.beforeArena)
		b.beforeArena = nil
	}
	if cap(b.updates) > maxPooledCommitmentUpdates ||
		cap(b.keyArena) > maxPooledCommitmentKeyArena ||
		b.pooledHeapBytes() > maxPooledCommitmentItemBytes {
		b.updates = nil
		b.keyArena = nil
		return
	}
	b.updates = b.updates[:0]
	b.keyArena = b.keyArena[:0]
	commitmentUpdateBatchPool.Put(b)
}

var (
	_ statedomains.LatestReader               = (*DomainState)(nil)
	_ statedomains.Writer                     = (*DomainState)(nil)
	_ statedomains.AsOfReader                 = (*DomainHistoryState)(nil)
	_ statedomains.HeadTxNumSetter            = (*DomainHistoryState)(nil)
	_ statedomains.CommitmentProcessor        = (*DomainCommitmentState)(nil)
	_ statedomains.CommitmentMutationRecorder = (*DomainCommitmentState)(nil)
)

// DomainState adapts the current StateDB flat account-KV latest view to the
// domain engine interfaces.
type DomainState struct {
	state *StateDB
}

func NewDomainState(s *StateDB) *DomainState {
	return &DomainState{state: s}
}

func (s *StateDB) Domains() *DomainState {
	return NewDomainState(s)
}

func (s *StateDB) TemporalDomains(headTxNum uint64) statedomains.TemporalTx {
	commitment := NewDomainCommitmentState(s)
	commitment.captureBeforeOnRecord = true
	commitment.standalone = true
	tx := statedomains.NewSharedDomainTx(statedomains.SharedDomainTxConfig{
		Latest:     s.Domains(),
		Writer:     s.Domains(),
		History:    NewDomainHistoryState(s, headTxNum),
		Commitment: commitment,
	})
	tx.SetTxNum(headTxNum)
	return tx
}

func (d *DomainState) GetLatest(owner tcommon.Address, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	if d == nil || d.state == nil {
		return nil, false, nil
	}
	return d.state.GetAccountKV(owner, domain, key)
}

func (d *DomainState) DomainPut(owner tcommon.Address, domain kvdomains.KVDomain, key, value []byte) error {
	if d == nil || d.state == nil {
		return nil
	}
	return d.state.SetAccountKV(owner, domain, key, value)
}

func (d *DomainState) DomainDel(owner tcommon.Address, domain kvdomains.KVDomain, key []byte) error {
	if d == nil || d.state == nil {
		return nil
	}
	return d.state.DeleteAccountKV(owner, domain, key)
}

func (d *DomainState) DomainDelPrefix(owner tcommon.Address, domain kvdomains.KVDomain, prefix []byte) error {
	if d == nil || d.state == nil {
		return nil
	}
	return d.state.DeleteAccountKVPrefix(owner, domain, prefix)
}

type DomainHistoryState struct {
	state     *StateDB
	headTxNum uint64
}

func NewDomainHistoryState(s *StateDB, headTxNum uint64) *DomainHistoryState {
	return &DomainHistoryState{
		state:     s,
		headTxNum: headTxNum,
	}
}

func (d *DomainHistoryState) SetHeadTxNum(txNum uint64) {
	if d == nil {
		return
	}
	d.headTxNum = txNum
}

func (d *DomainHistoryState) GetAsOf(owner tcommon.Address, domain kvdomains.KVDomain, key []byte, txNum uint64) ([]byte, bool, error) {
	if d == nil || d.state == nil {
		return nil, false, nil
	}
	if !kvdomains.IsRegistered(domain) {
		return nil, false, fmt.Errorf("account kv: unregistered domain %#04x", uint16(domain))
	}
	s := d.state
	if txNum >= d.headTxNum {
		return s.GetAccountKV(owner, domain, key)
	}
	if view, ok := s.flatLatestReader.(historicalLatestView); ok && view.reader != nil {
		// The bound view may itself be historical. Its physical latest rows
		// are still anchored at the reader's head, not the view's txNum.
		head, err := view.reader.stateTxNumAtBlockEnd(view.reader.headNum)
		if err != nil {
			return nil, false, err
		}
		if head < d.headTxNum {
			return nil, false, ErrStateDomainHistoryUnavailable
		}
		return view.reader.temporalAccountKV(owner, domain, key, txNum, head)
	}
	index := s.accountKVIndex()
	if index == nil {
		return nil, false, ErrStateDomainHistoryUnavailable
	}
	cold, _ := s.codeColdHistory.(StateDomainChangeColdHistory)
	reader := NewPersistentHistoryReaderWithColdHistory(index, nil, 0, cold)
	switch source := index.(type) {
	case interface {
		HotHistory() *blockbuffer.HotHistoryView
	}:
		if hot := source.HotHistory(); hot != nil {
			reader.SetHotHistoryReader(hot)
		}
	case interface {
		NewHotHistoryView(uint64) (*blockbuffer.HotHistoryView, func())
	}:
		// Each block consumes at least one txNum, including empty blocks.
		hot, release := source.NewHotHistoryView(d.headTxNum)
		defer release()
		if hot != nil {
			reader.SetHotHistoryReader(hot)
		}
	case HotStateHistoryReader:
		reader.SetHotHistoryReader(source)
	}
	if reader.hotHistory == nil {
		_, capturing := s.changeSet.writer.(*noopHistoryKVWriter)
		_, published := s.domainPublishCheckpoint.writer.(*noopHistoryKVWriter)
		if capturing || published {
			// Only a complete cold interval is usable without the journal.
			if cold == nil {
				return nil, false, ErrStateDomainHistoryUnavailable
			}
			if err := reader.SetHotHistoryBlockRange(0, 0); err != nil {
				return nil, false, err
			}
		}
	}
	return reader.temporalAccountKV(owner, domain, key, txNum, d.headTxNum)
}

// temporalAccountKV must prove coverage before treating a missing change as
// "unchanged since target". ArchiveJournal keeps its changes outside chaindata.
func (r *PersistentHistoryReader) temporalAccountKV(owner tcommon.Address, domain kvdomains.KVDomain, key []byte, target, head uint64) ([]byte, bool, error) {
	covered := target
	if cold, ok := r.coldHistory.(StateDomainChangeColdCoverage); ok {
		end, present, err := cold.CoveredStateDomainChangeTxRange(target+1, head)
		if err != nil {
			return nil, false, err
		}
		if present && end > covered {
			covered = end
		}
	}
	if covered < head {
		if r.hotHistory != nil {
			first, last, ok := r.hotHistory.Bounds()
			if !ok {
				return nil, false, ErrStateDomainHistoryUnavailable
			}
			if r.hotHistoryBounded {
				first = max(first, r.hotHistoryFromBlock+1)
				last = min(last, r.hotHistoryToBlock)
			}
			// Check the pinned tail back to the cold frontier. A gap cannot
			// be repaired by reading the corresponding latest row.
			need := head
			for block := last; block >= first && need > covered; block-- {
				row, found, err := r.hotHistory.ReadStateTxRange(block)
				if err != nil {
					return nil, false, err
				}
				if !found || row == nil || row.EndTxNum != need || row.BeginTxNum == 0 || row.BeginTxNum > need {
					return nil, false, ErrStateDomainHistoryUnavailable
				}
				need = row.BeginTxNum - 1
				if block == 0 {
					break
				}
			}
			if need > covered {
				return nil, false, ErrStateDomainHistoryUnavailable
			}
		} else {
			if r.hotHistoryBounded && r.hotHistoryFromBlock >= r.hotHistoryToBlock {
				return nil, false, ErrStateDomainHistoryUnavailable
			}
			if err := verifyTemporalChangesets(r.db, covered, head); err != nil {
				return nil, false, err
			}
		}
	}
	gen, live, err := r.liveKVGenerationAtTxNum(owner, target, head)
	if err != nil || !live {
		return nil, false, err
	}
	return r.readStateKVAsOfTxNum(owner, gen, domain, key, target, head)
}

// Legacy standalone stores have no journal coverage manifest. Require a
// contiguous run of ranges with actual changesets, including the head block.
func verifyTemporalChangesets(db readerDB, covered, head uint64) error {
	err := rawdb.IterateStateTxRanges(db, func(row *rawdb.StateTxRange) (bool, error) {
		if row.EndTxNum <= covered {
			return true, nil
		}
		if row.BeginTxNum > covered+1 || row.EndTxNum > head {
			return false, ErrStateDomainHistoryUnavailable
		}
		found := false
		err := rawdb.IterateStateDomainChangesByBlockRange(db, row.BlockNum, row.BlockNum, func(ch *rawdb.StateDomainChange) (bool, error) {
			found = ch.BlockNum == row.BlockNum && ch.TxNum >= row.BeginTxNum && ch.TxNum <= row.EndTxNum
			return false, nil
		})
		if err != nil {
			return false, err
		}
		if !found {
			return false, ErrStateDomainHistoryUnavailable
		}
		covered = row.EndTxNum
		return covered < head, nil
	})
	if err != nil {
		return err
	}
	if covered != head {
		return ErrStateDomainHistoryUnavailable
	}
	return nil
}

type DomainCommitmentState struct {
	afterCompute          func()
	legacyBefore          map[string]rawdb.StateCommitmentDelta
	state                 *StateDB
	generation            statedomains.GenerationResolver
	latestReader          domainCommitmentLatestReader
	touches               map[domainCommitmentTouch]int
	touchCapacityHint     int
	touchKeys             []domainCommitmentTouch
	touchValues           []domainCommitmentCapturedValue
	touchedCount          int
	touchedKeyArenaSize   int
	captureBeforeOnRecord bool
	standalone            bool
}

type domainCommitmentTouch struct {
	flatDomain rawdb.StateFlatDomain
	owner      tcommon.AccountID
	generation uint64
	domain     kvdomains.KVDomain
	key        string
}

// domainCommitmentCapturedValue stores both the pre-write image (recorded
// before any physical mutation) and the final presence-prefixed post-image for
// a touch slot. Keeping both inside d.touches / d.touchValues avoids building
// physical commitment keys during capture and avoids a second map lookup when
// assembling commitment updates.
type domainCommitmentCapturedValue struct {
	encodedValue    []byte
	encodedBorrowed bool
	exists          bool
	loaded          bool
	touched         bool
	before          []byte
	beforeExists    bool
	beforeKnown     bool
}

type domainCommitmentLatestReader interface {
	AccountLatest(owner tcommon.Address) ([]byte, bool, error)
	KVGeneration(owner tcommon.Address) (uint64, bool, error)
	KVLatest(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error)
}

// domainCommitmentAccountBorrower is deliberately package-private: only the
// synchronous commit-scope reader can lend its immutable pending account value.
// General latest readers retain AccountLatest's defensive-copy contract.
type domainCommitmentAccountBorrower interface {
	accountLatestForCommitment(owner tcommon.Address) ([]byte, bool, error)
}

type domainCommitmentLatestPrefixIterator interface {
	KVLatestPrefix(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, fn func(key, value []byte) (bool, error)) error
}

type stateDomainCommitmentLatestReader struct {
	state *StateDB
}

func (r stateDomainCommitmentLatestReader) AccountLatest(owner tcommon.Address) ([]byte, bool, error) {
	if r.state == nil {
		return nil, false, nil
	}
	return r.state.readStateAccountLatest(owner)
}

func (r stateDomainCommitmentLatestReader) KVGeneration(owner tcommon.Address) (uint64, bool, error) {
	if r.state == nil {
		return 0, false, nil
	}
	return r.state.readStateKVGeneration(owner)
}

func (r stateDomainCommitmentLatestReader) KVLatest(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	if r.state == nil {
		return nil, false, nil
	}
	return r.state.readAccountKVLatest(owner, generation, domain, key)
}

func (r stateDomainCommitmentLatestReader) KVLatestPrefix(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, fn func(key, value []byte) (bool, error)) error {
	if r.state == nil {
		return nil
	}
	return r.state.iterateAccountKVLatest(owner, generation, domain, prefix, fn)
}

func NewDomainCommitmentState(s *StateDB) *DomainCommitmentState {
	return NewDomainCommitmentStateWithGenerationResolver(s, nil)
}

func NewDomainCommitmentStateWithGenerationResolver(s *StateDB, generation statedomains.GenerationResolver) *DomainCommitmentState {
	return &DomainCommitmentState{
		state:                 s,
		generation:            generation,
		captureBeforeOnRecord: generation == nil && s != nil && s.db != nil,
	}
}

func (d *DomainCommitmentState) resetForCommit(s *StateDB, generation statedomains.GenerationResolver) {
	if d == nil {
		return
	}
	d.finishCommit()
	d.state = s
	d.captureBeforeOnRecord = false
	d.generation = generation
}

// finishCommit drops references to per-block keys and captured values while
// retaining the allocation backing the touch index for the next scoped block.
// latestUpdatesFromTouches has already copied physical keys into its own arena;
// update values retain the immutable layer encodings and owned before images;
// clearing the map/slice headers never modifies their backing bytes.
func (d *DomainCommitmentState) finishCommit() {
	if d == nil {
		return
	}
	clear(d.legacyBefore)
	clear(d.touches)
	clear(d.touchKeys)
	clear(d.touchValues)
	d.touchKeys = d.touchKeys[:0]
	d.touchValues = d.touchValues[:0]
	d.touchedCount = 0
	d.touchedKeyArenaSize = 0
	d.generation = nil
	d.latestReader = nil
}

func (d *DomainCommitmentState) release() {
	if d == nil {
		return
	}
	d.finishCommit()
	d.state = nil
	d.touches = nil
	d.touchCapacityHint = 0
	d.touchKeys = nil
	d.touchValues = nil
}

func touchCommitmentKeySize(touch domainCommitmentTouch) int {
	switch touch.flatDomain {
	case rawdb.StateFlatDomainAccountLatest:
		return rawdb.StateAccountLatestCommitmentKeySize()
	case rawdb.StateFlatDomainKVGeneration:
		return rawdb.StateKVGenerationCommitmentKeySize()
	case rawdb.StateFlatDomainKVLatest:
		return rawdb.StateKVLatestCommitmentKeySize(len(touch.key))
	default:
		return 0
	}
}

func (d *DomainCommitmentState) markTouchIndexTouched(index int) {
	entry := &d.touchValues[index]
	if entry.touched {
		return
	}
	entry.touched = true
	d.touchedCount++
	d.touchedKeyArenaSize += touchCommitmentKeySize(d.touchKeys[index])
}

func (d *DomainCommitmentState) appendTouchEntry(touch domainCommitmentTouch, captured domainCommitmentCapturedValue) {
	idx := len(d.touchValues)
	d.touches[touch] = idx
	d.touchKeys = append(d.touchKeys, touch)
	d.touchValues = append(d.touchValues, captured)
	if captured.touched {
		d.touchedCount++
		d.touchedKeyArenaSize += touchCommitmentKeySize(touch)
	}
	if len(d.touches) > d.touchCapacityHint {
		d.touchCapacityHint = len(d.touches)
	}
}

// reserveTouches sizes the per-commit mutation index and its parallel captured-
// key/value slices from the commit plan's already-known upper bound. Scoped range
// execution retains these containers across blocks; standalone commits still
// reserve once instead of growing and rehashing through multiple sizes.
func (d *DomainCommitmentState) reserveTouches(capacity int) {
	if d == nil {
		return
	}
	if capacity <= 0 {
		if d.touchCapacityHint > 4096 {
			d.touches = nil
			d.touchCapacityHint = 0
		}
		if cap(d.touchKeys) > 4096 {
			d.touchKeys = nil
		}
		if cap(d.touchValues) > 4096 {
			d.touchValues = nil
		}
		return
	}
	if capacity <= len(d.touches) {
		return
	}
	// Reuse the prior block's exact-sized map while its capacity remains a good
	// fit. Grow explicitly from the commit plan's upper bound, and discard a
	// rare oversized outlier once the workload falls below a quarter of it so
	// map clear/GC scanning does not stay inflated for the rest of the range.
	resizeMap := d.touches == nil || capacity > d.touchCapacityHint
	if d.touchCapacityHint > 4096 && capacity < d.touchCapacityHint/4 {
		resizeMap = true
	}
	if resizeMap {
		touches := make(map[domainCommitmentTouch]int, capacity)
		for touch, index := range d.touches {
			touches[touch] = index
		}
		d.touches = touches
		d.touchCapacityHint = capacity
	}
	resizeKeys := cap(d.touchKeys) < capacity
	if cap(d.touchKeys) > 4096 && capacity < cap(d.touchKeys)/4 {
		resizeKeys = true
	}
	if resizeKeys {
		keys := make([]domainCommitmentTouch, len(d.touchKeys), capacity)
		copy(keys, d.touchKeys)
		d.touchKeys = keys
	}
	resizeValues := cap(d.touchValues) < capacity
	if cap(d.touchValues) > 4096 && capacity < cap(d.touchValues)/4 {
		resizeValues = true
	}
	if resizeValues {
		values := make([]domainCommitmentCapturedValue, len(d.touchValues), capacity)
		copy(values, d.touchValues)
		d.touchValues = values
	}
}

func (d *DomainCommitmentState) ensureKVLatestBeforeCaptured(reader domainCommitmentLatestReader, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) error {
	if d == nil || !d.captureBeforeOnRecord || d.hasKVLatestBefore(owner, generation, domain, key) {
		return nil
	}
	if len(d.legacyBefore) > 0 {
		if _, ok := d.legacyBefore[string(rawdb.StateKVLatestCommitmentKey(owner, generation, domain, key))]; ok {
			return nil
		}
	}
	if reader == nil || (d.latestReader == nil && (d.state == nil || (d.state.db == nil && d.state.accountKVIndexStore == nil && d.state.accountKVLatestReader == nil))) {
		d.recordKVLatestBefore(owner, generation, domain, key, nil, false, false, true)
		return nil
	}
	val, present, err := reader.KVLatest(owner, generation, domain, key)
	if err != nil {
		return err
	}
	var encoded []byte
	if present {
		encoded = rawdb.EncodeStateKVLatestValue(val)
	}
	d.recordKVLatestBefore(owner, generation, domain, key, encoded, present, false, true)
	return nil
}

func (d *DomainCommitmentState) RecordCommitmentMutations(ctx context.Context, mutations []statedomains.Mutation) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	if d == nil || d.state == nil || len(mutations) == 0 {
		return nil
	}
	reader := d.latestReaderOrDefault()
	for _, mutation := range mutations {
		if err := contextError(ctx); err != nil {
			return err
		}
		generation, err := d.resolveGeneration(mutation.Owner)
		if err != nil {
			return err
		}
		switch mutation.Kind {
		case statedomains.MutationPut:
			if err := d.recordRecreatedGeneration(reader, mutation.Owner, generation); err != nil {
				return err
			}
			if err := d.ensureKVLatestBeforeCaptured(reader, mutation.Owner, generation, mutation.Domain, mutation.Key); err != nil {
				return err
			}
			if len(mutation.EncodedValue) != 0 {
				d.recordKVLatestEncodedValue(mutation.Owner, generation, mutation.Domain, mutation.Key, mutation.EncodedValue)
			} else {
				d.recordKVLatestValue(mutation.Owner, generation, mutation.Domain, mutation.Key, mutation.Value, true, true)
			}
		case statedomains.MutationDel:
			if err := d.ensureKVLatestBeforeCaptured(reader, mutation.Owner, generation, mutation.Domain, mutation.Key); err != nil {
				return err
			}
			d.recordKVLatestValue(mutation.Owner, generation, mutation.Domain, mutation.Key, nil, false, true)
		case statedomains.MutationDelPrefix:
			if err := d.iterateKVLatestPrefix(mutation.Owner, generation, mutation.Domain, mutation.Key, func(key, val []byte) (bool, error) {
				if d.captureBeforeOnRecord && !d.hasKVLatestBefore(mutation.Owner, generation, mutation.Domain, key) {
					d.recordKVLatestBefore(mutation.Owner, generation, mutation.Domain, key, rawdb.EncodeStateKVLatestValue(val), true, false, true)
				}
				d.recordKVLatestValue(mutation.Owner, generation, mutation.Domain, key, nil, false, false)
				return true, nil
			}); err != nil {
				return err
			}
			// The latest reader does not include mutations still in this temporal
			// overlay. Apply the prefix tombstone to earlier captured puts too;
			// later mutations in the loop can overwrite it normally.
			ownerID := mutation.Owner.AccountID()
			prefix := string(mutation.Key)
			for index, touch := range d.touchKeys {
				if touch.flatDomain == rawdb.StateFlatDomainKVLatest && touch.owner == ownerID && touch.generation == generation && touch.domain == mutation.Domain && strings.HasPrefix(touch.key, prefix) {
					d.markTouchIndexTouched(index)
					entry := &d.touchValues[index]
					entry.encodedValue = nil
					entry.encodedBorrowed = false
					entry.exists = false
					entry.loaded = true
				}
			}
		}
	}
	return nil
}

func (d *DomainCommitmentState) latestReaderOrDefault() domainCommitmentLatestReader {
	if d == nil || d.state == nil {
		return nil
	}
	if d.latestReader != nil {
		return d.latestReader
	}
	return stateDomainCommitmentLatestReader{state: d.state}
}

func (d *DomainCommitmentState) iterateKVLatestPrefix(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, fn func(key, value []byte) (bool, error)) error {
	reader := d.latestReaderOrDefault()
	if iterator, ok := reader.(domainCommitmentLatestPrefixIterator); ok {
		return iterator.KVLatestPrefix(owner, generation, domain, prefix, fn)
	}
	if d == nil || d.state == nil {
		return nil
	}
	return d.state.iterateAccountKVLatest(owner, generation, domain, prefix, fn)
}

func (d *DomainCommitmentState) recordAccountLatestTouch(owner tcommon.Address) {
	if d == nil {
		return
	}
	touch := domainCommitmentTouch{
		flatDomain: rawdb.StateFlatDomainAccountLatest,
		owner:      owner.AccountID(),
	}
	if index, exists := d.touches[touch]; exists {
		d.markTouchIndexTouched(index)
		entry := &d.touchValues[index]
		entry.encodedValue = nil
		entry.encodedBorrowed = false
		entry.exists = false
		entry.loaded = false
		return
	}
	d.recordTouch(touch)
}

func (d *DomainCommitmentState) recordAccountLatestValue(owner tcommon.Address, encodedValue []byte, exists bool) {
	if d == nil {
		return
	}
	d.recordTouchWithValue(domainCommitmentTouch{
		flatDomain: rawdb.StateFlatDomainAccountLatest,
		owner:      owner.AccountID(),
	}, domainCommitmentCapturedValue{
		encodedValue:    encodedValue,
		encodedBorrowed: exists && len(encodedValue) > 0,
		exists:          exists,
		loaded:          true,
		touched:         true,
	})
}

func (d *DomainCommitmentState) recordKVGenerationTouch(owner tcommon.Address) {
	d.recordTouch(domainCommitmentTouch{
		flatDomain: rawdb.StateFlatDomainKVGeneration,
		owner:      owner.AccountID(),
	})
}

func (d *DomainCommitmentState) latestUpdatesFromTouches() ([]rawdb.StateCommitmentUpdate, error) {
	batch, err := d.latestUpdateBatchFromTouchesSorted(true)
	if err != nil || batch == nil {
		return nil, err
	}
	if len(batch.updates) == 0 {
		batch.release()
		return nil, nil
	}
	// Compatibility helper for tests and the domain interface: callers receive
	// the same independently-live update slice as before. Production commit
	// paths use latestUpdateBatchFromTouchesSorted(false) directly and release
	// it after Fold.
	return batch.updates, nil
}

func (d *DomainCommitmentState) latestUpdateBatchFromTouches() (*commitmentUpdateBatch, error) {
	return d.latestUpdateBatchFromTouchesSorted(true)
}

func (d *DomainCommitmentState) latestUpdateBatchFromTouchesSorted(sorted bool) (*commitmentUpdateBatch, error) {
	if d == nil || d.state == nil {
		return nil, nil
	}
	if d.touchedCount == 0 {
		return borrowCommitmentUpdateBatch(0, 0), nil
	}
	reader := d.latestReaderOrDefault()
	batch := borrowCommitmentUpdateBatch(d.touchedCount, d.touchedKeyArenaSize)
	updatePos := 0
	for index, touch := range d.touchKeys {
		captured := d.touchValues[index]
		if !captured.touched {
			continue
		}
		start := len(batch.keyArena)
		owner := touch.owner.Address(tcommon.AddressPrefixMainnet)
		switch touch.flatDomain {
		case rawdb.StateFlatDomainAccountLatest:
			batch.keyArena = rawdb.AppendStateAccountLatestCommitmentKey(batch.keyArena, owner)
		case rawdb.StateFlatDomainKVGeneration:
			batch.keyArena = rawdb.AppendStateKVGenerationCommitmentKey(batch.keyArena, owner)
		case rawdb.StateFlatDomainKVLatest:
			batch.keyArena = rawdb.AppendStateKVLatestCommitmentKeyString(batch.keyArena, owner, touch.generation, touch.domain, touch.key)
		}
		commitmentKey := batch.keyArena[start:len(batch.keyArena):len(batch.keyArena)]
		update, err := d.latestUpdateFromTouch(reader, touch, captured, commitmentKey)
		if err != nil {
			batch.release()
			return nil, err
		}
		if captured.beforeKnown {
			update.BeforeKnown = true
			update.BeforeExists = captured.beforeExists
			update.Before = captured.before
		} else {
			update, err = d.attachPhysicalBefore(update)
			if err != nil {
				batch.release()
				return nil, err
			}
		}
		batch.updates[updatePos] = update
		updatePos++
	}
	batch.updates = batch.updates[:updatePos]
	if sorted && len(batch.updates) > 1 {
		slices.SortFunc(batch.updates, func(a, b rawdb.StateCommitmentUpdate) int {
			return bytes.Compare(a.Key, b.Key)
		})
	}
	return batch, nil
}

func (d *DomainCommitmentState) latestUpdateFromTouch(reader domainCommitmentLatestReader, touch domainCommitmentTouch, captured domainCommitmentCapturedValue, commitmentKey []byte) (rawdb.StateCommitmentUpdate, error) {
	owner := touch.owner.Address(tcommon.AddressPrefixMainnet)
	switch touch.flatDomain {
	case rawdb.StateFlatDomainAccountLatest:
		if len(commitmentKey) == 0 {
			commitmentKey = rawdb.StateAccountLatestCommitmentKey(owner)
		}
		if captured.loaded {
			if captured.exists {
				return rawdb.NewStateCommitmentPutOwned(commitmentKey, captured.encodedValue), nil
			}
			return rawdb.NewStateCommitmentDeleteOwned(commitmentKey), nil
		}
		var value []byte
		var ok bool
		var err error
		if borrower, canBorrow := reader.(domainCommitmentAccountBorrower); canBorrow {
			value, ok, err = borrower.accountLatestForCommitment(owner)
		} else {
			value, ok, err = reader.AccountLatest(owner)
		}
		if err != nil {
			return rawdb.StateCommitmentUpdate{}, err
		}
		if ok {
			return rawdb.NewStateCommitmentPutOwned(commitmentKey, value), nil
		}
		return rawdb.NewStateCommitmentDeleteOwned(commitmentKey), nil
	case rawdb.StateFlatDomainKVGeneration:
		if len(commitmentKey) == 0 {
			commitmentKey = rawdb.StateKVGenerationCommitmentKey(owner)
		}
		if captured.loaded {
			return rawdb.NewStateCommitmentPutOwned(commitmentKey, captured.encodedValue), nil
		}
		generation, ok, err := reader.KVGeneration(owner)
		if err != nil {
			return rawdb.StateCommitmentUpdate{}, err
		}
		if ok {
			return rawdb.NewStateCommitmentPutOwned(commitmentKey, rawdb.EncodeStateKVGenerationValue(generation)), nil
		}
		return rawdb.NewStateCommitmentDeleteOwned(commitmentKey), nil
	case rawdb.StateFlatDomainKVLatest:
		var logicalKey []byte
		if len(commitmentKey) == 0 {
			logicalKey = []byte(touch.key)
			commitmentKey = rawdb.StateKVLatestCommitmentKey(owner, touch.generation, touch.domain, logicalKey)
		}
		if captured.loaded {
			if captured.exists {
				return rawdb.NewStateCommitmentPutOwned(commitmentKey, captured.encodedValue), nil
			}
			return rawdb.NewStateCommitmentDeleteOwned(commitmentKey), nil
		}
		if logicalKey == nil {
			logicalKey = []byte(touch.key)
		}
		value, ok, err := reader.KVLatest(owner, touch.generation, touch.domain, logicalKey)
		if err != nil {
			return rawdb.StateCommitmentUpdate{}, err
		}
		if ok {
			return rawdb.NewStateCommitmentPutOwned(commitmentKey, rawdb.EncodeStateKVLatestValue(value)), nil
		}
		return rawdb.NewStateCommitmentDeleteOwned(commitmentKey), nil
	default:
		return rawdb.StateCommitmentUpdate{}, nil
	}
}

func (d *DomainCommitmentState) recordKVLatestTouch(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) {
	ownerID := owner.AccountID()
	// A transaction can update the same storage slot many times. Probe with a
	// temporary string conversion first; the compiler keeps this map lookup
	// allocation-free. Only a genuinely new touch needs an immutable key copy.
	if d.hasKVLatestTouch(ownerID, generation, domain, key) {
		return
	}
	d.recordTouch(domainCommitmentTouch{
		flatDomain: rawdb.StateFlatDomainKVLatest,
		owner:      ownerID,
		generation: generation,
		domain:     domain,
		key:        string(key),
	})
}

func (d *DomainCommitmentState) recordKVLatestValue(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key, value []byte, exists, ownKey bool) {
	if d == nil {
		return
	}
	ownerID := owner.AccountID()
	if index, ok := d.kvLatestTouchIndex(ownerID, generation, domain, key); ok {
		d.markTouchIndexTouched(index)
		captured := &d.touchValues[index]
		captured.exists = exists
		captured.loaded = true
		if exists {
			if captured.encodedBorrowed {
				captured.encodedValue = rawdb.EncodeStateKVLatestValue(value)
				captured.encodedBorrowed = false
			} else {
				captured.encodedValue = rawdb.AppendStateKVLatestValue(captured.encodedValue[:0], value)
			}
		} else {
			captured.encodedValue = nil
			captured.encodedBorrowed = false
		}
		return
	}
	captured := domainCommitmentCapturedValue{exists: exists, loaded: true, touched: true}
	if exists {
		captured.encodedValue = rawdb.EncodeStateKVLatestValue(value)
	}
	var keyString string
	if ownKey {
		keyString = ownedBytesString(key)
	} else {
		keyString = string(key)
	}
	d.recordTouchWithValue(domainCommitmentTouch{
		flatDomain: rawdb.StateFlatDomainKVLatest,
		owner:      ownerID,
		generation: generation,
		domain:     domain,
		key:        keyString,
	}, captured)
}

func (d *DomainCommitmentState) recordKVLatestEncodedValue(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key, encodedValue []byte) {
	if d == nil {
		return
	}
	ownerID := owner.AccountID()
	if index, ok := d.kvLatestTouchIndex(ownerID, generation, domain, key); ok {
		d.markTouchIndexTouched(index)
		captured := &d.touchValues[index]
		captured.encodedValue = encodedValue
		captured.encodedBorrowed = true
		captured.exists = true
		captured.loaded = true
		return
	}
	d.recordTouchWithValue(domainCommitmentTouch{
		flatDomain: rawdb.StateFlatDomainKVLatest,
		owner:      ownerID,
		generation: generation,
		domain:     domain,
		key:        ownedBytesString(key),
	}, domainCommitmentCapturedValue{encodedValue: encodedValue, encodedBorrowed: true, exists: true, loaded: true, touched: true})
}

func (d *DomainCommitmentState) hasKVLatestTouch(owner tcommon.AccountID, generation uint64, domain kvdomains.KVDomain, key []byte) bool {
	index, ok := d.kvLatestTouchIndex(owner, generation, domain, key)
	return ok && d.touchValues[index].touched
}

func (d *DomainCommitmentState) kvLatestTouchIndex(owner tcommon.AccountID, generation uint64, domain kvdomains.KVDomain, key []byte) (int, bool) {
	if d == nil || d.touches == nil {
		return 0, false
	}
	index, ok := d.touches[domainCommitmentTouch{
		flatDomain: rawdb.StateFlatDomainKVLatest,
		owner:      owner,
		generation: generation,
		domain:     domain,
		key:        borrowedBytesString(key),
	}]
	return index, ok
}

func (d *DomainCommitmentState) recordTouch(touch domainCommitmentTouch) {
	d.recordTouchWithValue(touch, domainCommitmentCapturedValue{touched: true})
}

func (d *DomainCommitmentState) recordTouchWithValue(touch domainCommitmentTouch, captured domainCommitmentCapturedValue) {
	if d == nil {
		return
	}
	switch touch.flatDomain {
	case rawdb.StateFlatDomainAccountLatest, rawdb.StateFlatDomainKVGeneration, rawdb.StateFlatDomainKVLatest:
	default:
		return
	}
	if d.touches == nil {
		d.touches = make(map[domainCommitmentTouch]int)
	}
	if index, exists := d.touches[touch]; exists {
		if captured.touched {
			d.markTouchIndexTouched(index)
		}
		entry := &d.touchValues[index]
		if captured.loaded {
			entry.encodedValue = captured.encodedValue
			entry.encodedBorrowed = captured.encodedBorrowed
			entry.exists = captured.exists
			entry.loaded = true
		}
		if captured.beforeKnown && !entry.beforeKnown {
			entry.beforeKnown = true
			entry.beforeExists = captured.beforeExists
			entry.before = captured.before
		}
		return
	}
	d.appendTouchEntry(touch, captured)
}

func (d *DomainCommitmentState) resolveGeneration(owner tcommon.Address) (uint64, error) {
	if d == nil || d.state == nil {
		return 0, nil
	}
	if d.generation != nil {
		return d.generation(owner)
	}
	if obj := d.state.stateObjects[owner]; obj != nil {
		if obj.deleted {
			return d.state.nextAccountKVGeneration(owner, obj)
		}
		return obj.accountKVGeneration, nil
	}
	gen, ok, err := d.state.readStateKVGeneration(owner)
	if err != nil || !ok {
		return gen, err
	}
	// A retained generation without an account envelope is a tombstone,
	// including the first generation (zero).
	if _, live, err := d.state.readStateAccountLatest(owner); err != nil || live {
		return gen, err
	}
	return d.state.nextAccountKVGeneration(owner, nil)
}

func (d *DomainCommitmentState) recordRecreatedGeneration(reader domainCommitmentLatestReader, owner tcommon.Address, gen uint64) error {
	if gen == 0 || d.generation != nil {
		return nil
	}
	if obj := d.state.stateObjects[owner]; obj != nil && !obj.deleted && !obj.created {
		return nil
	}
	old, exists, err := reader.KVGeneration(owner)
	if err != nil || (exists && old == gen) {
		return err
	}
	d.recordKVGenerationBefore(owner, rawdb.EncodeStateKVGenerationValue(old), exists, true)
	d.recordTouchWithValue(domainCommitmentTouch{flatDomain: rawdb.StateFlatDomainKVGeneration, owner: owner.AccountID()}, domainCommitmentCapturedValue{
		loaded: true, touched: true, exists: true, encodedValue: rawdb.EncodeStateKVGenerationValue(gen),
	})
	return nil
}

func (d *DomainCommitmentState) SeekCommitment(ctx context.Context) (uint64, uint64, error) {
	if err := contextError(ctx); err != nil {
		return 0, 0, err
	}
	if d == nil || d.state == nil {
		return 0, 0, nil
	}
	index := d.state.accountKVIndex()
	head, present, err := rawdb.ReadStateCommitmentHead(index)
	if err != nil {
		return 0, 0, err
	}
	if !present {
		return 0, 0, rawdb.ErrStateCommitmentHead
	}
	return head.TxNum, head.BlockNum, nil
}

func (d *DomainCommitmentState) ComputeCommitment(ctx context.Context, blockNum, txNum uint64) (tcommon.Hash, error) {
	if err := contextError(ctx); err != nil {
		return tcommon.Hash{}, err
	}
	if d == nil || d.state == nil {
		return tcommon.Hash{}, nil
	}
	// DomainState.Flush updates StateDB's journal. Use its existing atomic
	// commit scope for the full cut, including created account envelopes and
	// generation counters. A prior explicit Commit has already consumed it.
	if d.standalone {
		root, _, err := d.state.CommitWithStatsOptions(CommitOptions{BlockNumber: blockNum, CommitmentTxNum: txNum})
		if err == nil {
			d.finishCommit()
		}
		return root, err
	}
	index := d.state.accountKVIndex()
	batch, err := d.latestUpdateBatchFromTouchesSorted(false)
	if err != nil {
		return tcommon.Hash{}, err
	}
	var updates []rawdb.StateCommitmentUpdate
	if batch != nil {
		defer batch.release()
		updates = batch.updates
	}
	root, err := statedomains.ApplyMuHashCommitment(index, updates, statedomains.CommitmentIdentity{BlockNum: blockNum, TxNum: txNum})
	if err == nil {
		if d.afterCompute != nil {
			d.afterCompute()
		}
		resolver, reader := d.generation, d.latestReader
		d.finishCommit()
		d.generation, d.latestReader = resolver, reader
	}
	return root, err
}

func contextError(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}
