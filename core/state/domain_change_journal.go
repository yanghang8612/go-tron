package state

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

const (
	domainChangeArenaInitChanges    = 128
	domainChangeArenaMaxSlabChanges = 512
	domainChangeArenaInitBytes      = 8192
	domainChangeArenaMaxSlabBytes   = 32768
	domainChangeArenaRetainMaxSlabs = 8
)

var domainChangeBlockArenaPool = sync.Pool{
	New: func() any {
		return &domainChangeBlockArena{}
	},
}

// domainChangeBlockArena slab-allocates rawdb.StateDomainChange values and
// small copied payloads for the duration of a single block capture. The async
// history publish tail owns the arena until finishCommitJob completes, then
// clears pointers and returns the bounded slabs to domainChangeBlockArenaPool.
type domainChangeBlockArena struct {
	changeSlabs   [][]rawdb.StateDomainChange
	changeSlabIdx int
	changeUsed    int
	changeIdx     int
	byteSlabs     [][]byte
	byteSlabIdx   int
	byteUsed      int
	byteSlab      []byte
	protoScratch  []byte
}

func acquireDomainChangeBlockArena() *domainChangeBlockArena {
	return domainChangeBlockArenaPool.Get().(*domainChangeBlockArena)
}

func (a *domainChangeBlockArena) Release() {
	if a == nil {
		return
	}
	for i := 0; i < a.changeUsed && i < len(a.changeSlabs); i++ {
		used := len(a.changeSlabs[i])
		if i == a.changeSlabIdx && a.changeIdx < used {
			used = a.changeIdx
		}
		clear(a.changeSlabs[i][:used])
	}
	if len(a.changeSlabs) > domainChangeArenaRetainMaxSlabs {
		clear(a.changeSlabs[domainChangeArenaRetainMaxSlabs:])
		a.changeSlabs = a.changeSlabs[:domainChangeArenaRetainMaxSlabs]
	}
	if cap(a.changeSlabs) > domainChangeArenaRetainMaxSlabs {
		compacted := make([][]rawdb.StateDomainChange, len(a.changeSlabs), domainChangeArenaRetainMaxSlabs)
		copy(compacted, a.changeSlabs)
		a.changeSlabs = compacted
	}
	keptBytes := 0
	for i := range a.byteSlabs {
		if cap(a.byteSlabs[i]) <= domainChangeArenaMaxSlabBytes && keptBytes < domainChangeArenaRetainMaxSlabs {
			a.byteSlabs[keptBytes] = a.byteSlabs[i][:0]
			keptBytes++
		}
	}
	clear(a.byteSlabs[keptBytes:])
	a.byteSlabs = a.byteSlabs[:keptBytes]
	if cap(a.byteSlabs) > domainChangeArenaRetainMaxSlabs {
		compacted := make([][]byte, len(a.byteSlabs), domainChangeArenaRetainMaxSlabs)
		copy(compacted, a.byteSlabs)
		a.byteSlabs = compacted
	}
	a.changeSlabIdx = 0
	a.changeUsed = 0
	a.changeIdx = 0
	a.byteSlabIdx = 0
	a.byteUsed = 0
	a.byteSlab = nil
	if cap(a.protoScratch) > 4096 {
		a.protoScratch = nil
	} else {
		a.protoScratch = a.protoScratch[:0]
	}
	domainChangeBlockArenaPool.Put(a)
}

func (a *domainChangeBlockArena) rewindByteSlab(start int, rewindable bool) {
	if rewindable && start <= len(a.byteSlab) {
		a.byteSlab = a.byteSlab[:start]
	}
}

func (a *domainChangeBlockArena) allocChange() *rawdb.StateDomainChange {
	if a.changeUsed == 0 {
		if len(a.changeSlabs) == 0 {
			a.changeSlabs = append(a.changeSlabs, make([]rawdb.StateDomainChange, domainChangeArenaInitChanges))
		}
		a.changeSlabIdx = 0
		a.changeUsed = 1
		a.changeIdx = 0
	} else if a.changeIdx >= len(a.changeSlabs[a.changeSlabIdx]) {
		nextIdx := a.changeSlabIdx + 1
		if nextIdx < len(a.changeSlabs) {
			a.changeSlabIdx = nextIdx
			a.changeUsed = max(a.changeUsed, nextIdx+1)
			a.changeIdx = 0
		} else {
			capHint := len(a.changeSlabs[a.changeSlabIdx]) * 2
			if capHint < domainChangeArenaInitChanges {
				capHint = domainChangeArenaInitChanges
			} else if capHint > domainChangeArenaMaxSlabChanges {
				capHint = domainChangeArenaMaxSlabChanges
			}
			a.changeSlabs = append(a.changeSlabs, make([]rawdb.StateDomainChange, capHint))
			a.changeSlabIdx = nextIdx
			a.changeUsed = len(a.changeSlabs)
			a.changeIdx = 0
		}
	}
	c := &a.changeSlabs[a.changeSlabIdx][a.changeIdx]
	a.changeIdx++
	return c
}

func (a *domainChangeBlockArena) allocBytes(n int) []byte {
	if n == 0 {
		return nil
	}
	if n > 2048 {
		return make([]byte, n)
	}
	a.ensureByteSpace(n)
	start := len(a.byteSlab)
	end := start + n
	a.byteSlab = a.byteSlab[:end]
	return a.byteSlab[start:end:end]
}

func (a *domainChangeBlockArena) ensureByteSpace(n int) {
	if cap(a.byteSlab)-len(a.byteSlab) >= n {
		return
	}
	startIdx := a.byteSlabIdx + 1
	if a.byteUsed == 0 {
		startIdx = 0
	}
	for idx := startIdx; idx < len(a.byteSlabs); idx++ {
		if cap(a.byteSlabs[idx]) >= n {
			a.byteSlabIdx = idx
			a.byteUsed = max(a.byteUsed, idx+1)
			a.byteSlab = a.byteSlabs[idx][:0]
			return
		}
	}
	slabCap := domainChangeArenaInitBytes
	if cap(a.byteSlab) > 0 {
		slabCap = cap(a.byteSlab) * 2
		if slabCap > domainChangeArenaMaxSlabBytes {
			slabCap = domainChangeArenaMaxSlabBytes
		}
	}
	if slabCap < n {
		slabCap = n
	}
	slab := make([]byte, 0, slabCap)
	if a.byteUsed == 0 && len(a.byteSlabs) > 0 {
		a.byteSlabs[0] = slab
		a.byteSlabIdx = 0
		a.byteUsed = 1
	} else {
		a.byteSlabs = append(a.byteSlabs, slab)
		a.byteSlabIdx = len(a.byteSlabs) - 1
		a.byteUsed = len(a.byteSlabs)
	}
	a.byteSlab = slab
}

func (a *domainChangeBlockArena) copyBytes(src []byte) []byte {
	if len(src) == 0 {
		return nil
	}
	dst := a.allocBytes(len(src))
	copy(dst, src)
	return dst
}

func (a *domainChangeBlockArena) copyStringBytes(src string) []byte {
	if len(src) == 0 {
		return nil
	}
	dst := a.allocBytes(len(src))
	copy(dst, src)
	return dst
}

func (a *domainChangeBlockArena) encodeUint64(v uint64) []byte {
	dst := a.allocBytes(8)
	binary.BigEndian.PutUint64(dst, v)
	return dst
}

func (a *domainChangeBlockArena) appendAccountLatest(obj *stateObject, flatRoot bool) (next []byte, nextExist bool, rewindStart int, rewindable bool, err error) {
	if obj == nil || obj.deleted || obj.selfDestructed || obj.account == nil {
		return nil, false, 0, false, nil
	}
	var accBytes []byte
	if obj.accountProto != nil && types.IsAccountStorageCoreV4(obj.accountProto) {
		accBytes = obj.accountProto
	} else {
		accBytes, err = obj.account.AppendStorageCoreV4(a.protoScratch[:0], obj.address)
		if err != nil {
			return nil, false, 0, false, err
		}
		a.protoScratch = accBytes
	}
	accountKVRoot := obj.accountKVRoot
	if flatRoot {
		accountKVRoot = EmptyKVRoot
	}
	size := stateAccountV5EncodedSize(accBytes, accountKVRoot, obj.accountKVGeneration, obj.codeHash)
	if size > 2048 {
		buf := make([]byte, 0, size)
		buf = appendStateAccountV3Fields(buf, StateAccountVersion, accBytes, accountKVRoot, obj.accountKVGeneration, obj.codeHash)
		return buf[:len(buf):len(buf)], true, 0, false, nil
	}
	a.ensureByteSpace(size)
	start := len(a.byteSlab)
	a.byteSlab = appendStateAccountV3Fields(a.byteSlab, StateAccountVersion, accBytes, accountKVRoot, obj.accountKVGeneration, obj.codeHash)
	end := len(a.byteSlab)
	return a.byteSlab[start:end:end], true, start, true, nil
}

type kvDomainTouchKey struct {
	addr   tcommon.Address
	mapKey string
}

type storageDomainTouchKey struct {
	addr tcommon.Address
	slot tcommon.Hash
}

type storagePhysicalKey struct {
	addr   tcommon.Address
	rowKey tcommon.Hash
}

type flushedPhysicalKVKey struct {
	addr   tcommon.Address
	gen    uint64
	domain kvdomains.KVDomain
	key    string
}

type flushedPhysicalKVState struct {
	origExists bool
	origVal    []byte
	curExists  bool
	curVal     []byte
}

type flushedStorageSlotKey struct {
	addr tcommon.Address
	gen  uint64
	slot tcommon.Hash
}

type flushedAddrGenKey struct {
	addr tcommon.Address
	gen  uint64
}

type pendingFlushedGenClear struct {
	addr                         tcommon.Address
	gen                          uint64
	preserveContractRuntimeState bool
}

type pendingFlushedPhysicalKV struct {
	key        flushedPhysicalKVKey
	prevExists bool
	prevVal    []byte
	nextExists bool
	nextVal    []byte
}

type pendingFlushedStorageSlot struct {
	key    flushedStorageSlotKey
	rowKey tcommon.Hash
	remove bool
}

type flushedKVGenState struct {
	origExists bool
	origGen    uint64
	curExists  bool
	curGen     uint64
}

type pendingFlushedKVGen struct {
	addr       tcommon.Address
	prevExists bool
	prevGen    uint64
	nextExists bool
	nextGen    uint64
}

type flushedLiveOwnerState struct {
	live bool
	gen  uint64
}

type pendingLiveOwnerUpdate struct {
	addr  tcommon.Address
	state flushedLiveOwnerState
}

type flushedSyntheticOwnerState struct {
	envelope      []byte
	gen           uint64
	hasGen        bool
	prevGen       uint64
	prevGenExists bool
}

type pendingSyntheticOwnerUpdate struct {
	addr               tcommon.Address
	state              flushedSyntheticOwnerState
	remove             bool
	evictIfNonMaterial bool
	evictGen           uint64
	hasEvictGen        bool
}

type storageOverlayClearRecord struct {
	addr              tcommon.Address
	slot              tcommon.Hash
	rowKey            tcommon.Hash
	hadPrevOriginRow  bool
	prevOriginRowKey  tcommon.Hash
	hadLogical        bool
	prevLogical       tcommon.Hash
	sameTxBeforeClear bool
	prevTouch         storageDomainJournalTouch
	seq               int
}

type clearedStorageSlotTouch struct {
	addr tcommon.Address
	slot tcommon.Hash
	seq  int
}

type ovPhysKVUndo struct {
	key     flushedPhysicalKVKey
	hadPrev bool
	prev    flushedPhysicalKVState
}

type ovKVClearedUndo struct {
	ag         flushedAddrGenKey
	hadPrev    bool
	prevKeepRT bool
}

type ovSlotUndo struct {
	key     flushedStorageSlotKey
	hadVal  bool
	prevRow tcommon.Hash
	hadDel  bool
}

type ovSlotClearedUndo struct {
	ag      flushedAddrGenKey
	hadPrev bool
}

type ovGenUndo struct {
	addr    tcommon.Address
	hadPrev bool
	prev    flushedKVGenState
}

type ovSynthUndo struct {
	addr     tcommon.Address
	hadVal   bool
	prev     flushedSyntheticOwnerState
	hadDel   bool
	hadEvict bool
}

type ovSynthOccUndo struct {
	addr    tcommon.Address
	hadPrev bool
	prev    flushedSyntheticOwnerState
}

type ovGenOccUndo struct {
	addr    tcommon.Address
	hadPrev bool
	prev    flushedKVGenState
}

type ovLiveOwnerUndo struct {
	addr    tcommon.Address
	hadPrev bool
	prev    flushedLiveOwnerState
}

type collectedOverlayFrame struct {
	startMark         int
	endMark           int
	prevValidAtMark   int
	prevSeq           uint64
	endSeq            uint64
	physUndo          []ovPhysKVUndo
	kvClearedUndo     []ovKVClearedUndo
	slotUndo          []ovSlotUndo
	slotClearedUndo   []ovSlotClearedUndo
	genUndo           []ovGenUndo
	genOccUndo        []ovGenOccUndo
	synthUndo         []ovSynthUndo
	synthOccUndo      []ovSynthOccUndo
	liveOwnerUndo     []ovLiveOwnerUndo
	retiredDirtySynth []dirtySynthEntry
}

type overlayTempRewindFrame struct {
	frame           collectedOverlayFrame
	validAtMark     int
	seq             uint64
	physRedo        []ovPhysKVUndo
	kvClearedRedo   []ovKVClearedUndo
	slotRedo        []ovSlotUndo
	slotClearedRedo []ovSlotClearedUndo
	genRedo         []ovGenUndo
	genOccRedo      []ovGenOccUndo
	synthRedo       []ovSynthUndo
	synthOccRedo    []ovSynthOccUndo
	liveOwnerRedo   []ovLiveOwnerUndo
}

// domainChangeCollectedOverlay maintains an O(1) rollback-capable, per-mark
// shadow view of standalone collectDomainChangesSince calls without mutating
// committed flushed* state. Each promoted step appends a lightweight undo frame
// so forward collections stay O(1) while partial RevertToSnapshot and
// earlier-mark recollections rewind only superseded tail frames (R11-P2-04,
// R11-P3-02, R12-P2-03, R12-P2-05).
type domainChangeCollectedOverlay struct {
	validAtMark          int
	seq                  uint64
	frames               []collectedOverlayFrame
	physicalKV           map[flushedPhysicalKVKey]flushedPhysicalKVState
	kvByAddrGen          map[flushedAddrGenKey]map[flushedPhysicalKVKey]struct{}
	kvCleared            map[flushedAddrGenKey]bool
	storageSlots         map[flushedStorageSlotKey]tcommon.Hash
	storageSlotsDel      map[flushedStorageSlotKey]struct{}
	storageSlotsByAG     map[flushedAddrGenKey]map[flushedStorageSlotKey]struct{}
	storageSlotsByAGCap  map[flushedAddrGenKey]int
	storageSlotsCleared  map[flushedAddrGenKey]struct{}
	kvGenerations        map[tcommon.Address]flushedKVGenState
	genOccupancyFloor    map[tcommon.Address]flushedKVGenState
	syntheticOwners      map[tcommon.Address]flushedSyntheticOwnerState
	synthOccupancyFloor  map[tcommon.Address]flushedSyntheticOwnerState
	syntheticOwnersDel   map[tcommon.Address]struct{}
	syntheticOwnersEvict map[tcommon.Address]struct{}
	liveOwners           map[tcommon.Address]flushedLiveOwnerState
}

type storagePhysicalEntryWinner struct {
	slot         tcommon.Hash
	prevExist    bool
	prevHash     tcommon.Hash
	prevRaw      []byte
	usePrevRaw   bool
	needDiskPrev bool
}

type storageLayoutSnapshot struct {
	prefix   [storageKeyPrefixBytes]byte
	hashSlot bool
}

const smallDomainChangeTouchThreshold = 8

type domainChangeCollectScratch struct {
	accounts              map[tcommon.Address]accountDomainJournalTouch
	kvs                   map[kvDomainTouchKey]kvDomainJournalTouch
	storageList           []storageDomainJournalTouch
	storageIndex          map[storageDomainTouchKey]int32
	generations           map[tcommon.Address]generationDomainJournalTouch
	layoutChangedAddrs    map[tcommon.Address]struct{}
	overlay               *domainChangeCollectedOverlay
	touchSeq              int
	discardedBefore       map[tcommon.Address]int
	accountList           []accountDomainJournalTouch
	kvList                []kvDomainJournalTouch
	accountKeys           []tcommon.Address
	generationKeys        []tcommon.Address
	kvKeys                []kvDomainTouchKey
	storageKeys           []storageDomainTouchKey
	storageExitRows       []cachedStorageExitRow
	extraStorageRows      []storagePhysicalKey
	clearedStorageSlots   []clearedStorageSlotTouch
	overlayClears         []storageOverlayClearRecord
	resetPrevGens         []flushedAddrGenKey
	resetPrevGenSet       map[flushedAddrGenKey]struct{}
	nilObjSynthCandidates []tcommon.Address
	// Reusable per-emit scratch maps cleared by resetDomainChangeCollectScratch.
	exitLayouts   map[tcommon.Address]storageLayoutSnapshot
	legacyIndexes map[tcommon.Address]map[tcommon.Hash]map[tcommon.Hash]struct{}
	legacyObjIdx  map[tcommon.Address]*dirtyStoragePhysicalIndex
	touchedSingle map[storagePhysicalKey]tcommon.Hash
	seenPhysical  map[storagePhysicalKey]struct{}
}

func lookupScratchStorage(scratch *domainChangeCollectScratch, id storageDomainTouchKey) (storageDomainJournalTouch, bool) {
	if len(scratch.storageIndex) == 0 {
		for i := range scratch.storageList {
			if scratch.storageList[i].addr == id.addr && scratch.storageList[i].slot == id.slot {
				return scratch.storageList[i], true
			}
		}
		return storageDomainJournalTouch{}, false
	}
	idx, ok := scratch.storageIndex[id]
	if !ok {
		return storageDomainJournalTouch{}, false
	}
	return scratch.storageList[idx], true
}

func setScratchStorage(scratch *domainChangeCollectScratch, id storageDomainTouchKey, touch storageDomainJournalTouch) (hadKey bool) {
	if len(scratch.storageIndex) == 0 {
		for i := range scratch.storageList {
			if scratch.storageList[i].addr == id.addr && scratch.storageList[i].slot == id.slot {
				scratch.storageList[i] = touch
				return true
			}
		}
		if len(scratch.storageList) < smallDomainChangeTouchThreshold {
			scratch.storageList = append(scratch.storageList, touch)
			return false
		}
		if scratch.storageIndex == nil {
			scratch.storageIndex = make(map[storageDomainTouchKey]int32, smallDomainChangeTouchThreshold*2)
		}
		for i := range scratch.storageList {
			existing := &scratch.storageList[i]
			scratch.storageIndex[storageDomainTouchKey{addr: existing.addr, slot: existing.slot}] = int32(i)
		}
	}
	if idx, exists := scratch.storageIndex[id]; exists {
		scratch.storageList[idx] = touch
		return true
	}
	idx := int32(len(scratch.storageList))
	scratch.storageList = append(scratch.storageList, touch)
	scratch.storageIndex[id] = idx
	return false
}

type cachedStorageExitRow struct {
	rowHash tcommon.Hash
	valid   bool
}

type accountDomainJournalTouch struct {
	addr      tcommon.Address
	obj       *stateObject
	prev      []byte
	prevExist bool
}

type kvDomainJournalTouch struct {
	addr              tcommon.Address
	obj               *stateObject
	mapKey            string
	domain            kvdomains.KVDomain
	keyStr            string
	prev              []byte
	prevExist         bool
	prevLoaded        bool
	allowMissingDirty bool
	seq               int
}

type storageDomainJournalTouch struct {
	addr               tcommon.Address
	slot               tcommon.Hash
	prev               tcommon.Hash
	prevRaw            []byte
	prevExist          bool
	prevDirty          bool
	usePrevRaw         bool
	needDurablePrevRaw bool
	rowKey             tcommon.Hash
	hasRowKey          bool
	seq                int
}

type generationDomainJournalTouch struct {
	addr      tcommon.Address
	prev      uint64
	prevExist bool
}

func splitKVCompositeKeyString(mapKey string) (kvdomains.KVDomain, string, bool) {
	if len(mapKey) < 2 {
		return 0, "", false
	}
	domain := kvdomains.KVDomain(uint16(mapKey[0])<<8 | uint16(mapKey[1]))
	return domain, mapKey[2:], true
}

// Deletion always persists a generation tombstone, including generation zero
// whose physical counter may not exist yet. Account creation followed by
// deletion can have no net account/KV journal change, so the account history
// cannot stand in for this separate physical source row.
func (s *StateDB) journalDeletedAccountGeneration(obj *stateObject) error {
	if obj == nil {
		return nil
	}
	if !s.mustRecordReplayableTemporalHistory() {
		s.recordDisabledCaptureUnreplayableMark()
		return nil
	}
	previous, present := obj.accountKVGeneration, obj.accountKVGenerationDirty
	if !present {
		var err error
		previous, present, err = s.readStateKVGeneration(obj.address)
		if err != nil {
			return err
		}
	}
	s.journal.append(kvGenerationHistoryChange{address: obj.address, previous: previous, prevExists: present})
	return nil
}

func (s *StateDB) collectAccountJournalTouch(scratch *domainChangeCollectScratch, addr tcommon.Address, prevLatest []byte, prevDeleted, prevSyntheticCandidate bool) {
	if prevSyntheticCandidate {
		// R14-P2-06: Resolve synthetic account before-images dynamically
		// against the collection's starting publication boundary so discarded
		// previews never fabricate an account before-image on recollection.
		if st, ok := s.effectiveFlushedSyntheticOwner(scratch.overlay, addr); ok && len(st.envelope) > 0 {
			prevLatest = st.envelope
			prevDeleted = false
		} else {
			prevLatest = nil
			prevDeleted = false
		}
	}
	prevExist := len(prevLatest) > 0 && !prevDeleted
	if len(scratch.accounts) == 0 {
		for i := range scratch.accountList {
			if scratch.accountList[i].addr == addr {
				return
			}
		}
		touch := accountDomainJournalTouch{
			addr:      addr,
			obj:       s.stateObjects[addr],
			prev:      prevLatest,
			prevExist: prevExist,
		}
		if len(scratch.accountList) < smallDomainChangeTouchThreshold {
			scratch.accountList = append(scratch.accountList, touch)
			return
		}
		if scratch.accounts == nil {
			scratch.accounts = make(map[tcommon.Address]accountDomainJournalTouch, smallDomainChangeTouchThreshold*2)
		}
		for i := range scratch.accountList {
			existing := scratch.accountList[i]
			scratch.accounts[existing.addr] = existing
			scratch.accountKeys = append(scratch.accountKeys, existing.addr)
		}
		clear(scratch.accountList)
		scratch.accountList = scratch.accountList[:0]
		scratch.accounts[addr] = touch
		scratch.accountKeys = append(scratch.accountKeys, addr)
		return
	}
	if _, ok := scratch.accounts[addr]; ok {
		return
	}
	scratch.accounts[addr] = accountDomainJournalTouch{
		addr:      addr,
		obj:       s.stateObjects[addr],
		prev:      prevLatest,
		prevExist: prevExist,
	}
	scratch.accountKeys = append(scratch.accountKeys, addr)
}

func nextScratchTouchSeq(scratch *domainChangeCollectScratch) int {
	scratch.touchSeq++
	return scratch.touchSeq
}

func isScratchTouchDiscarded(scratch *domainChangeCollectScratch, addr tcommon.Address, seq int) bool {
	if len(scratch.discardedBefore) == 0 {
		return false
	}
	cutoff, ok := scratch.discardedBefore[addr]
	return ok && seq < cutoff
}

func (s *StateDB) collectKVJournalTouch(scratch *domainChangeCollectScratch, e *kvChange) {
	if e == nil {
		return
	}
	domain, keyStr, ok := splitKVCompositeKeyString(e.mapKey)
	if !ok {
		return
	}
	if domain == kvdomains.ContractMetadata && keyStr == string(contractMetaKVKey) {
		markScratchLayoutChanged(scratch, e.address)
	}
	replaceListIdx := -1
	replaceInMap := false
	id := kvDomainTouchKey{addr: e.address, mapKey: e.mapKey}
	if len(scratch.kvs) == 0 {
		for i := range scratch.kvList {
			if scratch.kvList[i].addr == e.address && scratch.kvList[i].mapKey == e.mapKey {
				if !isScratchTouchDiscarded(scratch, e.address, scratch.kvList[i].seq) {
					return
				}
				replaceListIdx = i
				break
			}
		}
	} else {
		if existing, exists := scratch.kvs[id]; exists {
			if !isScratchTouchDiscarded(scratch, e.address, existing.seq) {
				return
			}
			replaceInMap = true
		}
	}
	obj := s.stateObjects[e.address]
	if obj == nil {
		// R20-P1-04: Preserve evicted non-material synthetic owner addresses
		// so emitSyntheticOwnerDisappearances still reconciles them against
		// the restored checkpoint baseline even after FromMark resets changeSet.
		if s.hasEffectiveFlushedSyntheticOwners(scratch.overlay) {
			scratch.nilObjSynthCandidates = append(scratch.nilObjSynthCandidates, e.address)
		}
		return
	}
	touch := kvDomainJournalTouch{
		addr:   e.address,
		obj:    obj,
		mapKey: e.mapKey,
		domain: domain,
		keyStr: keyStr,
		seq:    nextScratchTouchSeq(scratch),
	}
	if e.hasHistoryPrev {
		touch.prevLoaded = true
		touch.prevExist = e.historyPrevExists
		touch.prev = e.historyPrevVal
	} else if e.hadEntry {
		touch.prevLoaded = true
		if !e.prevEntry.deleted {
			touch.prevExist = true
			touch.prev = e.prevEntry.val
		}
	} else if cur, ok := obj.kvDirty[e.mapKey]; ok && cur.prevLoaded {
		touch.prevLoaded = true
		touch.prevExist = cur.prevExists
		touch.prev = cur.prev
	}
	if replaceListIdx >= 0 {
		scratch.kvList[replaceListIdx] = touch
		return
	}
	if replaceInMap {
		scratch.kvs[id] = touch
		return
	}
	if len(scratch.kvs) == 0 {
		if len(scratch.kvList) < smallDomainChangeTouchThreshold {
			scratch.kvList = append(scratch.kvList, touch)
			return
		}
		if scratch.kvs == nil {
			scratch.kvs = make(map[kvDomainTouchKey]kvDomainJournalTouch, smallDomainChangeTouchThreshold*2)
		}
		for i := range scratch.kvList {
			existing := scratch.kvList[i]
			if isScratchTouchDiscarded(scratch, existing.addr, existing.seq) {
				continue
			}
			k := kvDomainTouchKey{addr: existing.addr, mapKey: existing.mapKey}
			scratch.kvs[k] = existing
			scratch.kvKeys = append(scratch.kvKeys, k)
		}
		clear(scratch.kvList)
		scratch.kvList = scratch.kvList[:0]
	}
	scratch.kvs[id] = touch
	scratch.kvKeys = append(scratch.kvKeys, id)
}

func (s *StateDB) skipPendingLookupMaps() bool {
	return s.domainCaptureSinglePassActive && !s.changeSet.inPreview
}

func (s *StateDB) recordPendingSyntheticOwner(item pendingSyntheticOwnerUpdate) {
	s.changeSet.pendingSyntheticOwners = append(s.changeSet.pendingSyntheticOwners, item)
	if s.skipPendingLookupMaps() {
		return
	}
	if s.changeSet.pendingSyntheticOwnerMap == nil {
		s.changeSet.pendingSyntheticOwnerMap = make(map[tcommon.Address]pendingSyntheticOwnerUpdate, 4)
	}
	s.changeSet.pendingSyntheticOwnerMap[item.addr] = item
}

func (s *StateDB) recordPendingLiveOwner(item pendingLiveOwnerUpdate) {
	s.changeSet.pendingLiveOwners = append(s.changeSet.pendingLiveOwners, item)
	if s.skipPendingLookupMaps() {
		return
	}
	if s.changeSet.pendingLiveOwnerMap == nil {
		s.changeSet.pendingLiveOwnerMap = make(map[tcommon.Address]pendingLiveOwnerUpdate, 4)
	}
	s.changeSet.pendingLiveOwnerMap[item.addr] = item
}

func (s *StateDB) recordPendingFlushedGen(item pendingFlushedKVGen) {
	s.changeSet.pendingFlushedGenerations = append(s.changeSet.pendingFlushedGenerations, item)
	if s.skipPendingLookupMaps() {
		return
	}
	if s.changeSet.pendingFlushedGenMap == nil {
		s.changeSet.pendingFlushedGenMap = make(map[tcommon.Address]pendingFlushedKVGen, 4)
	}
	s.changeSet.pendingFlushedGenMap[item.addr] = item
}

func (s *StateDB) hasEmptyPendingDomainChangeFlushState() bool {
	if s == nil {
		return true
	}
	return !s.changeSet.hasPendingCollected &&
		!s.changeSet.pendingIsEarlierPreview &&
		s.changeSet.pendingCollectEndSeq == 0 &&
		s.changeSet.pendingCollectTxNum == 0 &&
		!s.changeSet.hasPendingCollectTxNum &&
		len(s.changeSet.pendingProcessedDirtySynth) == 0 &&
		len(s.changeSet.pendingFlushedPhysicalKV) == 0 &&
		len(s.changeSet.pendingFlushedSlots) == 0 &&
		len(s.changeSet.pendingFlushedGenerations) == 0 &&
		len(s.changeSet.pendingFlushedGenMap) == 0 &&
		len(s.changeSet.pendingResetClears) == 0 &&
		len(s.changeSet.pendingSyntheticOwners) == 0 &&
		len(s.changeSet.pendingSyntheticOwnerMap) == 0 &&
		len(s.changeSet.pendingLiveOwners) == 0 &&
		len(s.changeSet.pendingLiveOwnerMap) == 0 &&
		len(s.changeSet.pendingSinglePassAccountHashes) == 0
}

func (s *StateDB) clearPendingDomainChangeFlushState() {
	if s == nil {
		return
	}
	s.changeSet.hasPendingCollected = false
	s.changeSet.pendingIsEarlierPreview = false
	s.changeSet.pendingCollectEndSeq = 0
	s.changeSet.pendingCollectTxNum = 0
	s.changeSet.hasPendingCollectTxNum = false
	s.changeSet.pendingProcessedDirtySynth = resetSliceForReuse(s.changeSet.pendingProcessedDirtySynth, domainChangeReuseMaxSliceCap)
	s.changeSet.pendingFlushedPhysicalKV = resetSliceForReuse(s.changeSet.pendingFlushedPhysicalKV, domainChangeReuseMaxSliceCap)
	s.changeSet.pendingFlushedSlots = resetSliceForReuse(s.changeSet.pendingFlushedSlots, domainChangeReuseMaxSliceCap)
	s.changeSet.pendingFlushedGenerations = resetSliceForReuse(s.changeSet.pendingFlushedGenerations, domainChangeReuseMaxSliceCap)
	s.changeSet.pendingFlushedGenMap = resetMapForReuse(s.changeSet.pendingFlushedGenMap, domainChangeReuseMaxMapEntries)
	s.changeSet.pendingResetClears = resetSliceForReuse(s.changeSet.pendingResetClears, domainChangeReuseMaxSliceCap)
	s.changeSet.pendingSyntheticOwners = resetSliceForReuse(s.changeSet.pendingSyntheticOwners, domainChangeReuseMaxSliceCap)
	s.changeSet.pendingSyntheticOwnerMap = resetMapForReuse(s.changeSet.pendingSyntheticOwnerMap, domainChangeReuseMaxMapEntries)
	s.changeSet.pendingLiveOwners = resetSliceForReuse(s.changeSet.pendingLiveOwners, domainChangeReuseMaxSliceCap)
	s.changeSet.pendingLiveOwnerMap = resetMapForReuse(s.changeSet.pendingLiveOwnerMap, domainChangeReuseMaxMapEntries)
	s.changeSet.pendingSinglePassAccountHashes = resetSliceForReuse(s.changeSet.pendingSinglePassAccountHashes, domainChangeReuseMaxSliceCap)
}

func (s *StateDB) FlushDomainChangesSince(mark int, txNum uint64) error {
	if s == nil {
		return nil
	}
	if s.domainCaptureSinglePassActive || s.domainPublishCheckpoint.singlePassOnly {
		return fmt.Errorf("state domain change capture: cannot directly publish while single-pass commit stage is active; commit or reset StateDB first")
	}
	if !s.changeSet.enabled || s.changeSet.captureAtCommit {
		return nil
	}
	return s.publishDomainChangesSince(defaultStateDomainChangeRunner(s.changeSet.writer), mark, txNum)
}

func (s *StateDB) publishDomainChangesSince(publisher StateDomainChangePublisher, mark int, txNum uint64) error {
	if s.domainCaptureSinglePassActive || s.domainPublishCheckpoint.singlePassOnly {
		return fmt.Errorf("state domain change capture: cannot directly publish while single-pass commit stage is active; commit or reset StateDB first")
	}
	if s.changeSet.implicitInitErr != nil {
		return s.changeSet.implicitInitErr
	}
	if s.copiedUnpublishedUnreplayable {
		return fmt.Errorf("state domain change capture: cannot publish across unreplayable pre-copy disabled-capture or detached versioned-reader mutation")
	}
	if s.hasUnflushedAtomicScopeHeritage() {
		return fmt.Errorf("state domain change capture: cannot publish history from copy derived from an unflushed, pending, or mutated standalone atomic commit scope")
	}
	if s.changeSet.invalidTxNumErr != nil {
		return s.changeSet.invalidTxNumErr
	}
	destWriter := s.changeSet.writer
	if runner, ok := publisher.(StateDomainChangeRunner); ok {
		destWriter = runner.writer
	}
	if s.hasStalePublishedWriter(s.changeSet.blockNum, destWriter) {
		return fmt.Errorf("state domain change capture: cannot publish to writer containing stale history for block %d; reconstruct onto a fresh writer", s.changeSet.blockNum)
	}
	// R19-P1-02: Never allow direct row publication to bypass an active or
	// abandoned unpublished stage or mix rows into an already-published packed
	// block checkpoint.
	if s.domainCaptureHasUnpublishedStage {
		return fmt.Errorf("state domain change capture: cannot publish directly while an unpublished stage holds buffered history starting at journal mark %d; publish through the stage or reconstruct capture first", s.domainCaptureUnpublishedStageStartMark)
	}
	if s.copiedHasUnpublishedStage {
		return fmt.Errorf("state domain change capture: cannot publish directly from copy carrying buffered unpublished stage work")
	}
	if s.domainCapturePendingPackedTransfer {
		return fmt.Errorf("state domain change capture: cannot publish directly while a packed history prefix transfer is pending for block %d", s.changeSet.blockNum)
	}
	if cp := s.domainPublishCheckpoint; cp.valid && cp.hasWrittenRows &&
		cp.blockNum == s.changeSet.blockNum && cp.blockHash == s.changeSet.blockHash {
		if cp.packedBlock {
			return fmt.Errorf("state domain change capture: cannot mix direct row publication with packed block history already published for block %d", s.changeSet.blockNum)
		}
		if cp.hasLastTxNum && txNum < cp.lastTxNum {
			return fmt.Errorf("state domain change capture: non-monotonic txNum %d below published txNum %d for block %d", txNum, cp.lastTxNum, s.changeSet.blockNum)
		}
	}
	savedSeq := s.changeSet.seq
	savedTxNum := s.changeSet.txNum
	savedBeginTxNum := s.changeSet.beginTxNum
	savedEndTxNum := s.changeSet.endTxNum
	changes, err := s.appendDomainChangesSinceWithMode(nil, mark, txNum, false, true)
	if err != nil {
		s.changeSet.seq = savedSeq
		s.changeSet.txNum = savedTxNum
		s.changeSet.beginTxNum = savedBeginTxNum
		s.changeSet.endTxNum = savedEndTxNum
		s.clearPendingDomainChangeFlushState()
		return err
	}
	if len(changes) == 0 {
		delta := s.capturePendingFlushDeltaForCheckpoint()
		s.finishDomainChangeFlush()
		s.finalizeCapturedFlushDeltaEvictions(delta)
		s.recordDomainPublishCheckpoint(false, false, nil, txNum, false, []*domainPublishedDelta{delta})
		return nil
	}
	if publisher == nil {
		s.changeSet.seq = savedSeq
		s.changeSet.txNum = savedTxNum
		s.changeSet.beginTxNum = savedBeginTxNum
		s.changeSet.endTxNum = savedEndTxNum
		s.clearPendingDomainChangeFlushState()
		return fmt.Errorf("state domain change stage: nil publisher")
	}
	if runner, ok := publisher.(StateDomainChangeRunner); ok {
		if attemptedWrite, err := runner.publishChanges(changes); err != nil {
			if attemptedWrite {
				s.recordStalePublishedWriter(s.changeSet.blockNum, runner.writer)
			}
			s.changeSet.seq = savedSeq
			s.changeSet.txNum = savedTxNum
			s.changeSet.beginTxNum = savedBeginTxNum
			s.changeSet.endTxNum = savedEndTxNum
			s.clearPendingDomainChangeFlushState()
			return err
		}
	} else if err := publisher.PublishStateDomainChanges(changes); err != nil {
		s.changeSet.seq = savedSeq
		s.changeSet.txNum = savedTxNum
		s.changeSet.beginTxNum = savedBeginTxNum
		s.changeSet.endTxNum = savedEndTxNum
		s.clearPendingDomainChangeFlushState()
		return err
	}
	delta := s.capturePendingFlushDeltaForCheckpoint()
	s.finishDomainChangeFlush()
	s.finalizeCapturedFlushDeltaEvictions(delta)
	s.recordDomainPublishCheckpoint(false, true, nil, txNum, true, []*domainPublishedDelta{delta})
	return nil
}

func (s *StateDB) collectDomainChangesSince(mark int, txNum uint64) ([]*rawdb.StateDomainChange, error) {
	if s == nil || !s.changeSet.enabled || s.changeSet.captureAtCommit {
		return nil, nil
	}
	changes, err := s.appendDomainChangesSinceWithMode(nil, mark, txNum, true, true)
	if err != nil {
		return nil, err
	}
	endMark := s.journal.length()
	hasData := len(s.changeSet.pendingResetClears) > 0 ||
		len(s.changeSet.pendingFlushedPhysicalKV) > 0 ||
		len(s.changeSet.pendingFlushedSlots) > 0 ||
		len(s.changeSet.pendingFlushedGenerations) > 0 ||
		len(s.changeSet.pendingSyntheticOwners) > 0 ||
		len(s.changeSet.pendingLiveOwners) > 0 ||
		len(s.changeSet.pendingProcessedDirtySynth) > 0
	if hasData || len(changes) > 0 || endMark > s.changeSet.lastCollectedStartMark {
		startMark := s.changeSet.lastCollectedStartMark
		s.changeSet.hasPendingCollected = true
		s.changeSet.pendingCollectStart = startMark
		s.changeSet.pendingCollectEnd = endMark
		s.changeSet.pendingCollectTxNum = txNum
		s.changeSet.hasPendingCollectTxNum = true
		// R15-P2-03: Preserve the earliest uncovered unaccepted preview start
		// past journalMark independently of the most recently requested preview
		// so a narrowed suffix preview cannot mask earlier unaccepted work.
		if endMark > s.changeSet.journalMark {
			effStart := startMark
			if effStart < s.changeSet.journalMark {
				effStart = s.changeSet.journalMark
			}
			if !s.changeSet.hasUnacceptedPreviewMark {
				s.changeSet.hasUnacceptedPreviewMark = true
				s.changeSet.earliestUnacceptedPreviewStart = effStart
				s.changeSet.latestUnacceptedPreviewEnd = endMark
			} else {
				if effStart < s.changeSet.earliestUnacceptedPreviewStart {
					s.changeSet.earliestUnacceptedPreviewStart = effStart
				}
				if endMark > s.changeSet.latestUnacceptedPreviewEnd {
					s.changeSet.latestUnacceptedPreviewEnd = endMark
				}
			}
		}
	} else {
		s.changeSet.pendingIsEarlierPreview = false
	}
	return changes, nil
}

func purgeOverlayAddrGen(ov *domainChangeCollectedOverlay, frame *collectedOverlayFrame, ag flushedAddrGenKey, preserveContractRuntimeState bool) {
	if ov == nil {
		return
	}
	if ov.kvCleared == nil {
		ov.kvCleared = make(map[flushedAddrGenKey]bool, 4)
	}
	prevKeepRT, hadCleared := ov.kvCleared[ag]
	if !preserveContractRuntimeState {
		frame.kvClearedUndo = append(frame.kvClearedUndo, ovKVClearedUndo{ag: ag, hadPrev: hadCleared, prevKeepRT: prevKeepRT})
		ov.kvCleared[ag] = false
	} else if !hadCleared {
		frame.kvClearedUndo = append(frame.kvClearedUndo, ovKVClearedUndo{ag: ag, hadPrev: false})
		ov.kvCleared[ag] = true
	}
	if keys := ov.kvByAddrGen[ag]; len(keys) > 0 {
		if !preserveContractRuntimeState {
			for fk := range keys {
				if prev, ok := ov.physicalKV[fk]; ok {
					frame.physUndo = append(frame.physUndo, ovPhysKVUndo{key: fk, hadPrev: true, prev: prev})
				}
				delete(ov.physicalKV, fk)
			}
			delete(ov.kvByAddrGen, ag)
		} else {
			for fk := range keys {
				if fk.domain == kvdomains.ContractRuntimeState && fk.key == string(contractStateKVKey) {
					continue
				}
				if prev, ok := ov.physicalKV[fk]; ok {
					frame.physUndo = append(frame.physUndo, ovPhysKVUndo{key: fk, hadPrev: true, prev: prev})
				}
				delete(ov.physicalKV, fk)
				delete(keys, fk)
			}
			if len(keys) == 0 {
				delete(ov.kvByAddrGen, ag)
			}
		}
	}
	if ov.storageSlotsCleared == nil {
		ov.storageSlotsCleared = make(map[flushedAddrGenKey]struct{}, 4)
	}
	_, hadSlotCleared := ov.storageSlotsCleared[ag]
	frame.slotClearedUndo = append(frame.slotClearedUndo, ovSlotClearedUndo{ag: ag, hadPrev: hadSlotCleared})
	ov.storageSlotsCleared[ag] = struct{}{}
	if slots := ov.storageSlotsByAG[ag]; len(slots) > 0 {
		for sk := range slots {
			prevRow, hadVal := ov.storageSlots[sk]
			_, hadDel := ov.storageSlotsDel[sk]
			frame.slotUndo = append(frame.slotUndo, ovSlotUndo{key: sk, hadVal: hadVal, prevRow: prevRow, hadDel: hadDel})
			delete(ov.storageSlots, sk)
			delete(ov.storageSlotsDel, sk)
		}
		delete(ov.storageSlotsByAG, ag)
		delete(ov.storageSlotsByAGCap, ag)
	}
}

func deleteOverlayStorageSlot(ov *domainChangeCollectedOverlay, ag flushedAddrGenKey, sk flushedStorageSlotKey, visits *uint64) {
	delete(ov.storageSlots, sk)
	if slots := ov.storageSlotsByAG[ag]; len(slots) > 0 {
		delete(slots, sk)
		if len(slots) == 0 {
			delete(ov.storageSlotsByAG, ag)
			delete(ov.storageSlotsByAGCap, ag)
		} else if capHint := ov.storageSlotsByAGCap[ag]; capHint >= 16 && len(slots)*4 <= capHint {
			compact := make(map[flushedStorageSlotKey]struct{}, len(slots))
			for rem := range slots {
				if visits != nil {
					*visits++
				}
				compact[rem] = struct{}{}
			}
			ov.storageSlotsByAG[ag] = compact
			ov.storageSlotsByAGCap[ag] = len(compact)
		}
	}
}

func (s *StateDB) applyCurrentPendingToOverlay(ov *domainChangeCollectedOverlay, startMark, endMark int, endSeq uint64) {
	if ov == nil || s == nil {
		return
	}
	frame := collectedOverlayFrame{
		startMark:       startMark,
		endMark:         endMark,
		prevValidAtMark: ov.validAtMark,
		prevSeq:         ov.seq,
		endSeq:          endSeq,
	}
	for _, item := range s.changeSet.pendingResetClears {
		purgeOverlayAddrGen(ov, &frame, flushedAddrGenKey{addr: item.addr, gen: item.gen}, item.preserveContractRuntimeState)
	}
	if len(s.changeSet.pendingFlushedPhysicalKV) > 0 {
		if ov.physicalKV == nil {
			ov.physicalKV = make(map[flushedPhysicalKVKey]flushedPhysicalKVState, len(s.changeSet.pendingFlushedPhysicalKV))
		}
		if ov.kvByAddrGen == nil {
			ov.kvByAddrGen = make(map[flushedAddrGenKey]map[flushedPhysicalKVKey]struct{}, 4)
		}
		for _, item := range s.changeSet.pendingFlushedPhysicalKV {
			fk := cloneFlushedPhysicalKVKey(item.key)
			prevOv, hadOv := ov.physicalKV[fk]
			frame.physUndo = append(frame.physUndo, ovPhysKVUndo{key: fk, hadPrev: hadOv, prev: prevOv})
			if st, ok := s.effectiveFlushedPhysicalKV(ov, fk); ok {
				st.curExists = item.nextExists
				st.curVal = bytes.Clone(item.nextVal)
				ov.physicalKV[fk] = st
			} else {
				ov.physicalKV[fk] = flushedPhysicalKVState{
					origExists: item.prevExists,
					origVal:    bytes.Clone(item.prevVal),
					curExists:  item.nextExists,
					curVal:     bytes.Clone(item.nextVal),
				}
			}
			ag := flushedAddrGenKey{addr: fk.addr, gen: fk.gen}
			keys := ov.kvByAddrGen[ag]
			if keys == nil {
				keys = make(map[flushedPhysicalKVKey]struct{}, 4)
				ov.kvByAddrGen[ag] = keys
			}
			keys[fk] = struct{}{}
		}
	}
	if len(s.changeSet.pendingFlushedSlots) > 0 {
		if ov.storageSlots == nil {
			ov.storageSlots = make(map[flushedStorageSlotKey]tcommon.Hash, len(s.changeSet.pendingFlushedSlots))
		}
		if ov.storageSlotsByAG == nil {
			ov.storageSlotsByAG = make(map[flushedAddrGenKey]map[flushedStorageSlotKey]struct{}, 4)
		}
		for _, item := range s.changeSet.pendingFlushedSlots {
			ag := flushedAddrGenKey{addr: item.key.addr, gen: item.key.gen}
			if item.remove {
				// R18-P3-03 / R20-P3-01: On the first unfolded overlay removal for ag,
				// copy-on-write materialize remaining live lower-layer slots through
				// the rollback-aware effective iterator so post-rollback previews
				// never import reverted unpublished slots into ov.
				if _, cleared := ov.storageSlotsCleared[ag]; !cleared && s.hasAnyEffectiveFlushedStorageSlots(nil) {
					var materialized bool
					_ = s.forEachEffectiveFlushedStorageSlotInAddrGen(nil, ag, func(lsk flushedStorageSlotKey, lRow tcommon.Hash) error {
						if !materialized {
							materialized = true
							if ov.storageSlotsCleared == nil {
								ov.storageSlotsCleared = make(map[flushedAddrGenKey]struct{}, 4)
							}
							frame.slotClearedUndo = append(frame.slotClearedUndo, ovSlotClearedUndo{ag: ag, hadPrev: false})
							ov.storageSlotsCleared[ag] = struct{}{}
						}
						if lsk == item.key {
							return nil
						}
						if _, inOv := ov.storageSlots[lsk]; inOv {
							return nil
						}
						if _, inDel := ov.storageSlotsDel[lsk]; inDel {
							return nil
						}
						slots := ov.storageSlotsByAG[ag]
						if slots == nil {
							slots = make(map[flushedStorageSlotKey]struct{}, 4)
							ov.storageSlotsByAG[ag] = slots
						}
						frame.slotUndo = append(frame.slotUndo, ovSlotUndo{key: lsk, hadVal: false, hadDel: false})
						ov.storageSlots[lsk] = lRow
						slots[lsk] = struct{}{}
						return nil
					})
					if slots := ov.storageSlotsByAG[ag]; len(slots) > ov.storageSlotsByAGCap[ag] {
						if ov.storageSlotsByAGCap == nil {
							ov.storageSlotsByAGCap = make(map[flushedAddrGenKey]int, 4)
						}
						ov.storageSlotsByAGCap[ag] = len(slots)
					}
				}
				prevRow, hadVal := ov.storageSlots[item.key]
				_, hadDel := ov.storageSlotsDel[item.key]
				frame.slotUndo = append(frame.slotUndo, ovSlotUndo{key: item.key, hadVal: hadVal, prevRow: prevRow, hadDel: hadDel})
				deleteOverlayStorageSlot(ov, ag, item.key, &s.changeSet.flushedSlotSecondaryVisits)
				if ov.storageSlotsDel == nil {
					ov.storageSlotsDel = make(map[flushedStorageSlotKey]struct{}, 4)
				}
				ov.storageSlotsDel[item.key] = struct{}{}
			} else {
				prevRow, hadVal := ov.storageSlots[item.key]
				_, hadDel := ov.storageSlotsDel[item.key]
				frame.slotUndo = append(frame.slotUndo, ovSlotUndo{key: item.key, hadVal: hadVal, prevRow: prevRow, hadDel: hadDel})
				delete(ov.storageSlotsDel, item.key)
				ov.storageSlots[item.key] = item.rowKey
				slots := ov.storageSlotsByAG[ag]
				if slots == nil {
					slots = make(map[flushedStorageSlotKey]struct{}, 4)
					ov.storageSlotsByAG[ag] = slots
				}
				slots[item.key] = struct{}{}
				if len(slots) > ov.storageSlotsByAGCap[ag] {
					if ov.storageSlotsByAGCap == nil {
						ov.storageSlotsByAGCap = make(map[flushedAddrGenKey]int, 4)
					}
					ov.storageSlotsByAGCap[ag] = len(slots)
				}
			}
		}
	}
	if len(s.changeSet.pendingFlushedGenerations) > 0 {
		if ov.kvGenerations == nil {
			ov.kvGenerations = make(map[tcommon.Address]flushedKVGenState, len(s.changeSet.pendingFlushedGenerations))
		}
		for _, item := range s.changeSet.pendingFlushedGenerations {
			prevGen, hadPrev := ov.kvGenerations[item.addr]
			frame.genUndo = append(frame.genUndo, ovGenUndo{addr: item.addr, hadPrev: hadPrev, prev: prevGen})
			var nextSt flushedKVGenState
			if st, ok := s.effectiveFlushedKVGeneration(ov, item.addr); ok {
				st.curExists = item.nextExists
				st.curGen = item.nextGen
				nextSt = st
			} else {
				nextSt = flushedKVGenState{
					origExists: item.prevExists,
					origGen:    item.prevGen,
					curExists:  item.nextExists,
					curGen:     item.nextGen,
				}
			}
			ov.kvGenerations[item.addr] = nextSt
			if nextSt.curExists {
				prevOcc, hadOcc := ov.genOccupancyFloor[item.addr]
				if !hadOcc || !prevOcc.curExists || nextSt.curGen > prevOcc.curGen {
					frame.genOccUndo = append(frame.genOccUndo, ovGenOccUndo{addr: item.addr, hadPrev: hadOcc, prev: prevOcc})
					if ov.genOccupancyFloor == nil {
						ov.genOccupancyFloor = make(map[tcommon.Address]flushedKVGenState, 2)
					}
					ov.genOccupancyFloor[item.addr] = nextSt
				}
			}
		}
	}
	if len(s.changeSet.pendingSyntheticOwners) > 0 {
		for _, item := range s.changeSet.pendingSyntheticOwners {
			prevOv, hadVal := ov.syntheticOwners[item.addr]
			_, hadDel := ov.syntheticOwnersDel[item.addr]
			_, hadEvict := ov.syntheticOwnersEvict[item.addr]
			frame.synthUndo = append(frame.synthUndo, ovSynthUndo{addr: item.addr, hadVal: hadVal, prev: prevOv, hadDel: hadDel, hadEvict: hadEvict})
			if item.remove {
				prevSt, hadSynth := s.effectiveFlushedSyntheticOwner(ov, item.addr)
				delete(ov.syntheticOwners, item.addr)
				if ov.syntheticOwnersDel == nil {
					ov.syntheticOwnersDel = make(map[tcommon.Address]struct{}, 2)
				}
				ov.syntheticOwnersDel[item.addr] = struct{}{}
				if item.evictIfNonMaterial {
					if ov.syntheticOwnersEvict == nil {
						ov.syntheticOwnersEvict = make(map[tcommon.Address]struct{}, 2)
					}
					ov.syntheticOwnersEvict[item.addr] = struct{}{}
					if item.hasEvictGen {
						purgeOverlayAddrGen(ov, &frame, flushedAddrGenKey{addr: item.addr, gen: item.evictGen}, false)
					} else if hadSynth {
						purgeOverlayAddrGen(ov, &frame, flushedAddrGenKey{addr: item.addr, gen: prevSt.gen}, false)
					}
				} else {
					delete(ov.syntheticOwnersEvict, item.addr)
				}
			} else {
				delete(ov.syntheticOwnersDel, item.addr)
				delete(ov.syntheticOwnersEvict, item.addr)
				if ov.syntheticOwners == nil {
					ov.syntheticOwners = make(map[tcommon.Address]flushedSyntheticOwnerState, 2)
				}
				st := item.state
				st.envelope = bytes.Clone(st.envelope)
				ov.syntheticOwners[item.addr] = st
				prevOcc, hadOcc := ov.synthOccupancyFloor[item.addr]
				if !hadOcc || st.gen >= prevOcc.gen {
					frame.synthOccUndo = append(frame.synthOccUndo, ovSynthOccUndo{addr: item.addr, hadPrev: hadOcc, prev: prevOcc})
					if ov.synthOccupancyFloor == nil {
						ov.synthOccupancyFloor = make(map[tcommon.Address]flushedSyntheticOwnerState, 2)
					}
					ov.synthOccupancyFloor[item.addr] = st
				}
			}
		}
	}
	if len(s.changeSet.pendingLiveOwners) > 0 {
		if ov.liveOwners == nil {
			ov.liveOwners = make(map[tcommon.Address]flushedLiveOwnerState, len(s.changeSet.pendingLiveOwners))
		}
		for _, item := range s.changeSet.pendingLiveOwners {
			prevLO, hadPrev := ov.liveOwners[item.addr]
			frame.liveOwnerUndo = append(frame.liveOwnerUndo, ovLiveOwnerUndo{addr: item.addr, hadPrev: hadPrev, prev: prevLO})
			ov.liveOwners[item.addr] = item.state
		}
	}
	if len(s.changeSet.pendingProcessedDirtySynth) > 0 && len(s.changeSet.dirtySyntheticOwners) > 0 {
		if len(s.changeSet.dirtySyntheticOwners) > domainChangeReuseMaxMapEntries {
			s.changeSet.oversizedMaps = true
		}
		// R14-P2-07: Retire a candidate only if its current dirty revision
		// still matches the revision examined by this collection so a re-dirty
		// event occurring before promotion is never lost.
		for _, item := range s.changeSet.pendingProcessedDirtySynth {
			if curRev, present := s.changeSet.dirtySyntheticOwners[item.addr]; present && curRev == item.rev {
				delete(s.changeSet.dirtySyntheticOwners, item.addr)
				frame.retiredDirtySynth = append(frame.retiredDirtySynth, item)
			}
		}
	}
	ov.frames = append(ov.frames, frame)
	ov.validAtMark = endMark
	if endSeq > ov.seq {
		ov.seq = endSeq
	}
}

func applyOvLiveOwnerEntry(ov *domainChangeCollectedOverlay, u ovLiveOwnerUndo) {
	if u.hadPrev {
		if ov.liveOwners == nil {
			ov.liveOwners = make(map[tcommon.Address]flushedLiveOwnerState, 2)
		}
		ov.liveOwners[u.addr] = u.prev
	} else {
		delete(ov.liveOwners, u.addr)
	}
}

func applyOvSynthEntry(ov *domainChangeCollectedOverlay, u ovSynthUndo) {
	if u.hadVal {
		if ov.syntheticOwners == nil {
			ov.syntheticOwners = make(map[tcommon.Address]flushedSyntheticOwnerState, 2)
		}
		ov.syntheticOwners[u.addr] = u.prev
	} else {
		delete(ov.syntheticOwners, u.addr)
	}
	if u.hadDel {
		if ov.syntheticOwnersDel == nil {
			ov.syntheticOwnersDel = make(map[tcommon.Address]struct{}, 2)
		}
		ov.syntheticOwnersDel[u.addr] = struct{}{}
	} else {
		delete(ov.syntheticOwnersDel, u.addr)
	}
	if u.hadEvict {
		if ov.syntheticOwnersEvict == nil {
			ov.syntheticOwnersEvict = make(map[tcommon.Address]struct{}, 2)
		}
		ov.syntheticOwnersEvict[u.addr] = struct{}{}
	} else {
		delete(ov.syntheticOwnersEvict, u.addr)
	}
}

func applyOvSynthOccEntry(ov *domainChangeCollectedOverlay, u ovSynthOccUndo) {
	if u.hadPrev {
		if ov.synthOccupancyFloor == nil {
			ov.synthOccupancyFloor = make(map[tcommon.Address]flushedSyntheticOwnerState, 2)
		}
		ov.synthOccupancyFloor[u.addr] = u.prev
	} else {
		delete(ov.synthOccupancyFloor, u.addr)
	}
}

func applyOvGenOccEntry(ov *domainChangeCollectedOverlay, u ovGenOccUndo) {
	if u.hadPrev {
		if ov.genOccupancyFloor == nil {
			ov.genOccupancyFloor = make(map[tcommon.Address]flushedKVGenState, 2)
		}
		ov.genOccupancyFloor[u.addr] = u.prev
	} else {
		delete(ov.genOccupancyFloor, u.addr)
	}
}

func applyOvGenEntry(ov *domainChangeCollectedOverlay, u ovGenUndo) {
	if u.hadPrev {
		if ov.kvGenerations == nil {
			ov.kvGenerations = make(map[tcommon.Address]flushedKVGenState, 2)
		}
		ov.kvGenerations[u.addr] = u.prev
	} else {
		delete(ov.kvGenerations, u.addr)
	}
}

func applyOvSlotEntry(ov *domainChangeCollectedOverlay, u ovSlotUndo, visits *uint64) {
	ag := flushedAddrGenKey{addr: u.key.addr, gen: u.key.gen}
	if u.hadVal {
		if ov.storageSlots == nil {
			ov.storageSlots = make(map[flushedStorageSlotKey]tcommon.Hash, 4)
		}
		if ov.storageSlotsByAG == nil {
			ov.storageSlotsByAG = make(map[flushedAddrGenKey]map[flushedStorageSlotKey]struct{}, 4)
		}
		ov.storageSlots[u.key] = u.prevRow
		slots := ov.storageSlotsByAG[ag]
		if slots == nil {
			slots = make(map[flushedStorageSlotKey]struct{}, 4)
			ov.storageSlotsByAG[ag] = slots
		}
		slots[u.key] = struct{}{}
		if len(slots) > ov.storageSlotsByAGCap[ag] {
			if ov.storageSlotsByAGCap == nil {
				ov.storageSlotsByAGCap = make(map[flushedAddrGenKey]int, 4)
			}
			ov.storageSlotsByAGCap[ag] = len(slots)
		}
	} else {
		deleteOverlayStorageSlot(ov, ag, u.key, visits)
	}
	if u.hadDel {
		if ov.storageSlotsDel == nil {
			ov.storageSlotsDel = make(map[flushedStorageSlotKey]struct{}, 4)
		}
		ov.storageSlotsDel[u.key] = struct{}{}
	} else {
		delete(ov.storageSlotsDel, u.key)
	}
}

func applyOvSlotClearedEntry(ov *domainChangeCollectedOverlay, u ovSlotClearedUndo) {
	if u.hadPrev {
		if ov.storageSlotsCleared == nil {
			ov.storageSlotsCleared = make(map[flushedAddrGenKey]struct{}, 4)
		}
		ov.storageSlotsCleared[u.ag] = struct{}{}
	} else {
		delete(ov.storageSlotsCleared, u.ag)
	}
}

func applyOvPhysKVEntry(ov *domainChangeCollectedOverlay, u ovPhysKVUndo) {
	ag := flushedAddrGenKey{addr: u.key.addr, gen: u.key.gen}
	if u.hadPrev {
		if ov.physicalKV == nil {
			ov.physicalKV = make(map[flushedPhysicalKVKey]flushedPhysicalKVState, 4)
		}
		if ov.kvByAddrGen == nil {
			ov.kvByAddrGen = make(map[flushedAddrGenKey]map[flushedPhysicalKVKey]struct{}, 4)
		}
		ov.physicalKV[u.key] = u.prev
		keys := ov.kvByAddrGen[ag]
		if keys == nil {
			keys = make(map[flushedPhysicalKVKey]struct{}, 4)
			ov.kvByAddrGen[ag] = keys
		}
		keys[u.key] = struct{}{}
	} else {
		delete(ov.physicalKV, u.key)
		if keys := ov.kvByAddrGen[ag]; len(keys) > 0 {
			delete(keys, u.key)
			if len(keys) == 0 {
				delete(ov.kvByAddrGen, ag)
			}
		}
	}
}

func applyOvKVClearedEntry(ov *domainChangeCollectedOverlay, u ovKVClearedUndo) {
	if u.hadPrev {
		if ov.kvCleared == nil {
			ov.kvCleared = make(map[flushedAddrGenKey]bool, 4)
		}
		ov.kvCleared[u.ag] = u.prevKeepRT
	} else {
		delete(ov.kvCleared, u.ag)
	}
}

func undoCollectedOverlayFrame(ov *domainChangeCollectedOverlay, f *collectedOverlayFrame, restoreDirtySynth map[tcommon.Address]uint64, slotVisits *uint64) map[tcommon.Address]uint64 {
	if len(f.retiredDirtySynth) > 0 && restoreDirtySynth != nil {
		for _, item := range f.retiredDirtySynth {
			if curRev, exists := restoreDirtySynth[item.addr]; !exists || curRev < item.rev {
				restoreDirtySynth[item.addr] = item.rev
			}
		}
	}
	for i := len(f.liveOwnerUndo) - 1; i >= 0; i-- {
		applyOvLiveOwnerEntry(ov, f.liveOwnerUndo[i])
	}
	for i := len(f.synthOccUndo) - 1; i >= 0; i-- {
		applyOvSynthOccEntry(ov, f.synthOccUndo[i])
	}
	for i := len(f.synthUndo) - 1; i >= 0; i-- {
		applyOvSynthEntry(ov, f.synthUndo[i])
	}
	for i := len(f.genOccUndo) - 1; i >= 0; i-- {
		applyOvGenOccEntry(ov, f.genOccUndo[i])
	}
	for i := len(f.genUndo) - 1; i >= 0; i-- {
		applyOvGenEntry(ov, f.genUndo[i])
	}
	for i := len(f.slotUndo) - 1; i >= 0; i-- {
		applyOvSlotEntry(ov, f.slotUndo[i], slotVisits)
	}
	for i := len(f.slotClearedUndo) - 1; i >= 0; i-- {
		applyOvSlotClearedEntry(ov, f.slotClearedUndo[i])
	}
	for i := len(f.physUndo) - 1; i >= 0; i-- {
		applyOvPhysKVEntry(ov, f.physUndo[i])
	}
	for i := len(f.kvClearedUndo) - 1; i >= 0; i-- {
		applyOvKVClearedEntry(ov, f.kvClearedUndo[i])
	}
	ov.validAtMark = f.prevValidAtMark
	ov.seq = f.prevSeq
	return restoreDirtySynth
}

// tempRewindOverlayToMark temporarily rewinds only the K superseded tail frames
// of ov in place in O(K) time (avoiding O(N) full-overlay cloning, R14-P3-01)
// and records exact redo entries so restoreTempRewoundOverlay restores ov
// bit-for-bit before the preview call returns.
func (s *StateDB) tempRewindOverlayToMark(ov *domainChangeCollectedOverlay, targetMark int) ([]overlayTempRewindFrame, map[tcommon.Address]uint64) {
	if ov == nil || targetMark >= ov.validAtMark {
		return nil, nil
	}
	var (
		saved             []overlayTempRewindFrame
		previewDirtySynth map[tcommon.Address]uint64
	)
	for len(ov.frames) > 0 && ov.frames[len(ov.frames)-1].endMark > targetMark {
		last := len(ov.frames) - 1
		f := ov.frames[last]
		s.changeSet.overlayTempRewindFrames++
		rf := overlayTempRewindFrame{
			frame:       f,
			validAtMark: ov.validAtMark,
			seq:         ov.seq,
		}
		if len(f.retiredDirtySynth) > 0 {
			if previewDirtySynth == nil {
				previewDirtySynth = make(map[tcommon.Address]uint64, len(f.retiredDirtySynth))
			}
			for _, item := range f.retiredDirtySynth {
				s.changeSet.overlayTempRewindEntries++
				s.changeSet.overlayTempRewindRetiredDirty++
				if curRev, exists := previewDirtySynth[item.addr]; !exists || curRev < item.rev {
					previewDirtySynth[item.addr] = item.rev
				}
			}
		}
		if len(f.liveOwnerUndo) > 0 {
			rf.liveOwnerRedo = make([]ovLiveOwnerUndo, 0, len(f.liveOwnerUndo))
			for i := len(f.liveOwnerUndo) - 1; i >= 0; i-- {
				u := f.liveOwnerUndo[i]
				curLO, hadPrev := ov.liveOwners[u.addr]
				rf.liveOwnerRedo = append(rf.liveOwnerRedo, ovLiveOwnerUndo{addr: u.addr, hadPrev: hadPrev, prev: curLO})
				s.changeSet.overlayTempRewindEntries++
				applyOvLiveOwnerEntry(ov, u)
			}
		}
		if len(f.synthOccUndo) > 0 {
			rf.synthOccRedo = make([]ovSynthOccUndo, 0, len(f.synthOccUndo))
			for i := len(f.synthOccUndo) - 1; i >= 0; i-- {
				u := f.synthOccUndo[i]
				curOcc, hadPrev := ov.synthOccupancyFloor[u.addr]
				rf.synthOccRedo = append(rf.synthOccRedo, ovSynthOccUndo{addr: u.addr, hadPrev: hadPrev, prev: curOcc})
				s.changeSet.overlayTempRewindEntries++
				applyOvSynthOccEntry(ov, u)
			}
		}
		if len(f.synthUndo) > 0 {
			rf.synthRedo = make([]ovSynthUndo, 0, len(f.synthUndo))
			for i := len(f.synthUndo) - 1; i >= 0; i-- {
				u := f.synthUndo[i]
				curVal, hadVal := ov.syntheticOwners[u.addr]
				_, hadDel := ov.syntheticOwnersDel[u.addr]
				_, hadEvict := ov.syntheticOwnersEvict[u.addr]
				rf.synthRedo = append(rf.synthRedo, ovSynthUndo{addr: u.addr, hadVal: hadVal, prev: curVal, hadDel: hadDel, hadEvict: hadEvict})
				s.changeSet.overlayTempRewindEntries++
				applyOvSynthEntry(ov, u)
			}
		}
		if len(f.genOccUndo) > 0 {
			rf.genOccRedo = make([]ovGenOccUndo, 0, len(f.genOccUndo))
			for i := len(f.genOccUndo) - 1; i >= 0; i-- {
				u := f.genOccUndo[i]
				curOcc, hadPrev := ov.genOccupancyFloor[u.addr]
				rf.genOccRedo = append(rf.genOccRedo, ovGenOccUndo{addr: u.addr, hadPrev: hadPrev, prev: curOcc})
				s.changeSet.overlayTempRewindEntries++
				applyOvGenOccEntry(ov, u)
			}
		}
		if len(f.genUndo) > 0 {
			rf.genRedo = make([]ovGenUndo, 0, len(f.genUndo))
			for i := len(f.genUndo) - 1; i >= 0; i-- {
				u := f.genUndo[i]
				curGen, hadPrev := ov.kvGenerations[u.addr]
				rf.genRedo = append(rf.genRedo, ovGenUndo{addr: u.addr, hadPrev: hadPrev, prev: curGen})
				s.changeSet.overlayTempRewindEntries++
				applyOvGenEntry(ov, u)
			}
		}
		if len(f.slotUndo) > 0 {
			rf.slotRedo = make([]ovSlotUndo, 0, len(f.slotUndo))
			for i := len(f.slotUndo) - 1; i >= 0; i-- {
				u := f.slotUndo[i]
				curRow, hadVal := ov.storageSlots[u.key]
				_, hadDel := ov.storageSlotsDel[u.key]
				rf.slotRedo = append(rf.slotRedo, ovSlotUndo{key: u.key, hadVal: hadVal, prevRow: curRow, hadDel: hadDel})
				s.changeSet.overlayTempRewindEntries++
				applyOvSlotEntry(ov, u, &s.changeSet.flushedSlotSecondaryVisits)
			}
		}
		if len(f.slotClearedUndo) > 0 {
			rf.slotClearedRedo = make([]ovSlotClearedUndo, 0, len(f.slotClearedUndo))
			for i := len(f.slotClearedUndo) - 1; i >= 0; i-- {
				u := f.slotClearedUndo[i]
				_, hadPrev := ov.storageSlotsCleared[u.ag]
				rf.slotClearedRedo = append(rf.slotClearedRedo, ovSlotClearedUndo{ag: u.ag, hadPrev: hadPrev})
				s.changeSet.overlayTempRewindEntries++
				applyOvSlotClearedEntry(ov, u)
			}
		}
		if len(f.physUndo) > 0 {
			rf.physRedo = make([]ovPhysKVUndo, 0, len(f.physUndo))
			for i := len(f.physUndo) - 1; i >= 0; i-- {
				u := f.physUndo[i]
				curKV, hadPrev := ov.physicalKV[u.key]
				rf.physRedo = append(rf.physRedo, ovPhysKVUndo{key: u.key, hadPrev: hadPrev, prev: curKV})
				s.changeSet.overlayTempRewindEntries++
				applyOvPhysKVEntry(ov, u)
			}
		}
		if len(f.kvClearedUndo) > 0 {
			rf.kvClearedRedo = make([]ovKVClearedUndo, 0, len(f.kvClearedUndo))
			for i := len(f.kvClearedUndo) - 1; i >= 0; i-- {
				u := f.kvClearedUndo[i]
				curKeepRT, hadPrev := ov.kvCleared[u.ag]
				rf.kvClearedRedo = append(rf.kvClearedRedo, ovKVClearedUndo{ag: u.ag, hadPrev: hadPrev, prevKeepRT: curKeepRT})
				s.changeSet.overlayTempRewindEntries++
				applyOvKVClearedEntry(ov, u)
			}
		}
		ov.validAtMark = f.prevValidAtMark
		ov.seq = f.prevSeq
		ov.frames[last] = collectedOverlayFrame{}
		ov.frames = ov.frames[:last]
		saved = append(saved, rf)
	}
	return saved, previewDirtySynth
}

func restoreTempRewoundOverlay(ov *domainChangeCollectedOverlay, saved []overlayTempRewindFrame, slotVisits *uint64) {
	if ov == nil || len(saved) == 0 {
		return
	}
	for j := len(saved) - 1; j >= 0; j-- {
		rf := &saved[j]
		for i := len(rf.kvClearedRedo) - 1; i >= 0; i-- {
			applyOvKVClearedEntry(ov, rf.kvClearedRedo[i])
		}
		for i := len(rf.physRedo) - 1; i >= 0; i-- {
			applyOvPhysKVEntry(ov, rf.physRedo[i])
		}
		for i := len(rf.slotClearedRedo) - 1; i >= 0; i-- {
			applyOvSlotClearedEntry(ov, rf.slotClearedRedo[i])
		}
		for i := len(rf.slotRedo) - 1; i >= 0; i-- {
			applyOvSlotEntry(ov, rf.slotRedo[i], slotVisits)
		}
		for i := len(rf.genRedo) - 1; i >= 0; i-- {
			applyOvGenEntry(ov, rf.genRedo[i])
		}
		for i := len(rf.genOccRedo) - 1; i >= 0; i-- {
			applyOvGenOccEntry(ov, rf.genOccRedo[i])
		}
		for i := len(rf.synthRedo) - 1; i >= 0; i-- {
			applyOvSynthEntry(ov, rf.synthRedo[i])
		}
		for i := len(rf.synthOccRedo) - 1; i >= 0; i-- {
			applyOvSynthOccEntry(ov, rf.synthOccRedo[i])
		}
		for i := len(rf.liveOwnerRedo) - 1; i >= 0; i-- {
			applyOvLiveOwnerEntry(ov, rf.liveOwnerRedo[i])
		}
		ov.validAtMark = rf.validAtMark
		ov.seq = rf.seq
		ov.frames = append(ov.frames, rf.frame)
	}
}

func rewindOverlayToMark(ov *domainChangeCollectedOverlay, targetMark int, restoreDirtySynth map[tcommon.Address]uint64, slotVisits *uint64) (*domainChangeCollectedOverlay, map[tcommon.Address]uint64) {
	if ov == nil || targetMark >= ov.validAtMark {
		return ov, restoreDirtySynth
	}
	for len(ov.frames) > 0 && ov.frames[len(ov.frames)-1].endMark > targetMark {
		last := len(ov.frames) - 1
		if len(ov.frames[last].retiredDirtySynth) > 0 && restoreDirtySynth == nil {
			restoreDirtySynth = make(map[tcommon.Address]uint64, len(ov.frames[last].retiredDirtySynth))
		}
		restoreDirtySynth = undoCollectedOverlayFrame(ov, &ov.frames[last], restoreDirtySynth, slotVisits)
		ov.frames[last] = collectedOverlayFrame{}
		ov.frames = ov.frames[:last]
	}
	if len(ov.frames) == 0 {
		return nil, restoreDirtySynth
	}
	return ov, restoreDirtySynth
}

func (s *StateDB) rewindCollectedOverlayToMark(targetMark int) {
	ov := s.changeSet.collectedOverlay
	if ov == nil || targetMark >= ov.validAtMark {
		return
	}
	ov, restored := rewindOverlayToMark(ov, targetMark, s.changeSet.dirtySyntheticOwners, &s.changeSet.flushedSlotSecondaryVisits)
	s.changeSet.collectedOverlay = ov
	if len(restored) > 0 && s.changeSet.dirtySyntheticOwners == nil {
		s.changeSet.dirtySyntheticOwners = restored
	}
}

func (s *StateDB) promotePendingCollectedNow() {
	if !s.changeSet.hasPendingCollected {
		return
	}
	startMark := s.changeSet.pendingCollectStart
	endMark := s.changeSet.pendingCollectEnd
	endSeq := s.changeSet.pendingCollectEndSeq
	s.changeSet.hasPendingCollected = false
	s.changeSet.pendingIsEarlierPreview = false
	if s.changeSet.collectedOverlay != nil && startMark < s.changeSet.collectedOverlay.validAtMark {
		s.rewindCollectedOverlayToMark(startMark)
	}
	if s.changeSet.collectedOverlay == nil {
		s.changeSet.collectedOverlay = &domainChangeCollectedOverlay{
			validAtMark: startMark,
			seq:         s.changeSet.seq,
		}
	}
	s.applyCurrentPendingToOverlay(s.changeSet.collectedOverlay, startMark, endMark, endSeq)
}

func (s *StateDB) promotePendingCollectedIfAtOrBefore(mark int) {
	if !s.changeSet.hasPendingCollected {
		return
	}
	// R14-P2-04 / R21-P2-04(B): Never promote an overlapping earlier-mark
	// throwaway preview (whether overlapping collectedOverlay OR starting below
	// the accepted flushedJournalMark) onto collectedOverlay.
	if s.changeSet.pendingIsEarlierPreview || s.changeSet.pendingCollectStart < s.changeSet.flushedJournalMark {
		s.changeSet.hasPendingCollected = false
		s.changeSet.pendingIsEarlierPreview = false
		return
	}
	startMark := s.changeSet.pendingCollectStart
	endMark := s.changeSet.pendingCollectEnd
	if mark < endMark || mark <= startMark {
		s.changeSet.hasPendingCollected = false
		return
	}
	s.promotePendingCollectedNow()
}

// hasUnacceptedPreviewBefore reports whether advancing a staged flush to mark
// (> journalMark) would skip over unaccepted provisional preview work (R13-P2-04,
// R14-P2-05, R15-P2-03).
func (s *StateDB) hasUnacceptedPreviewBefore(mark int) bool {
	if s == nil || mark <= s.changeSet.journalMark {
		return false
	}
	if s.changeSet.hasUnacceptedPreviewMark && s.changeSet.earliestUnacceptedPreviewStart < mark {
		return true
	}
	if s.changeSet.hasPendingCollected &&
		s.changeSet.pendingCollectEnd > s.changeSet.journalMark &&
		s.changeSet.pendingCollectStart < mark {
		return true
	}
	if ov := s.changeSet.collectedOverlay; ov != nil && ov.validAtMark > s.changeSet.journalMark {
		return true
	}
	return false
}

func (s *StateDB) activeCollectedOverlay(mark int) *domainChangeCollectedOverlay {
	if ov := s.changeSet.collectedOverlay; ov != nil && mark >= ov.validAtMark {
		return ov
	}
	return nil
}

func (s *StateDB) captureInvalidatedByRollback() bool {
	return s != nil && (s.domainCaptureRevertedPastAccepted || s.changeSet.revertedPastAccepted)
}

// rawAcceptedSyntheticOwner returns flushed-or-inherited synthetic owner state
// without filtering on rollback invalidation; reserved for internal history
// emission and flush bookkeeping (e.g. post-rollback disappearance preview).
func (s *StateDB) rawAcceptedSyntheticOwner(addr tcommon.Address) (flushedSyntheticOwnerState, bool) {
	if s == nil {
		return flushedSyntheticOwnerState{}, false
	}
	if st, ok := s.changeSet.flushedSyntheticOwners[addr]; ok {
		return st, true
	}
	if _, del := s.changeSet.flushedSyntheticOwnersDel[addr]; del {
		return flushedSyntheticOwnerState{}, false
	}
	if s.copiedPublished != nil {
		if cg, ok := s.copiedPublished.gens[addr]; ok && cg.hasSynthetic {
			return cg.synthetic, true
		}
	}
	return flushedSyntheticOwnerState{}, false
}

// rawAcceptedKVGeneration returns flushed-or-inherited KV generation state
// without filtering on rollback invalidation; reserved for internal history
// emission and flush bookkeeping.
func (s *StateDB) rawAcceptedKVGeneration(addr tcommon.Address) (flushedKVGenState, bool) {
	if s == nil {
		return flushedKVGenState{}, false
	}
	if st, ok := s.changeSet.flushedKVGenerations[addr]; ok {
		return st, true
	}
	if s.copiedPublished != nil {
		if cg, ok := s.copiedPublished.gens[addr]; ok && cg.hasGen {
			return flushedKVGenState{
				origExists: true,
				origGen:    cg.gen,
				curExists:  true,
				curGen:     cg.gen,
			}, true
		}
	}
	return flushedKVGenState{}, false
}

// rollbackPublishedBaseline returns the surviving published checkpoint baseline
// (or nil -> immutable copiedPublished fallback) whenever rollback invalidation
// is active OR capture is temporarily disabled while a valid checkpoint exists
// (R19-P1-01, R19-P3-01, R20-P2-02(B)).
func (s *StateDB) rollbackPublishedBaseline() (*domainPublishedBaseline, bool) {
	if s == nil {
		return nil, false
	}
	if s.captureInvalidatedByRollback() {
		if s.domainPublishCheckpoint.valid {
			return s.domainPublishCheckpoint.publishedBaseline, true
		}
		return nil, true
	}
	if s.domainPublishCheckpoint.valid && !s.changeSet.enabled {
		return s.domainPublishCheckpoint.publishedBaseline, true
	}
	return nil, false
}

// useRollbackBaselineForPreview reports whether raw post-rollback previews
// must consult rollbackPublishedBaseline() instead of local flushed* maps.
// Preserves legacy historical disappearance cleanup when no unpublished stage
// was buffered and no surviving published checkpoint exists (TestRound9_R8P301).
func (s *StateDB) useRollbackBaselineForPreview() bool {
	if s == nil {
		return false
	}
	if s.captureInvalidatedByRollback() && (s.domainPublishCheckpoint.valid || s.domainCaptureHasUnpublishedStage) {
		return true
	}
	return s.domainPublishCheckpoint.valid && !s.changeSet.enabled
}

// acceptedSyntheticOwner returns the accepted (committed-to-flush or inherited
// via Copy) synthetic owner state, consulting any surviving published checkpoint
// baseline during rollback invalidation while excluding rolled-back unpublished
// layers and ignoring unaccepted provisional previews (R15-P1-04, R16-P1-03,
// R16-P1-04, R17-P1-01, R19-P1-01).
func (s *StateDB) acceptedSyntheticOwner(addr tcommon.Address) (flushedSyntheticOwnerState, bool) {
	if s == nil {
		return flushedSyntheticOwnerState{}, false
	}
	if base, invalidated := s.rollbackPublishedBaseline(); invalidated {
		return base.syntheticOwner(addr, s.copiedPublished)
	}
	return s.rawAcceptedSyntheticOwner(addr)
}

// acceptedKVGeneration returns the accepted (committed-to-flush or inherited
// via Copy) KV generation state, consulting any surviving published checkpoint
// baseline during rollback invalidation while excluding rolled-back unpublished
// layers and ignoring unaccepted provisional previews (R15-P1-02, R15-P1-04,
// R16-P1-04, R17-P1-01, R19-P1-01).
func (s *StateDB) acceptedKVGeneration(addr tcommon.Address) (flushedKVGenState, bool) {
	if s == nil {
		return flushedKVGenState{}, false
	}
	if base, invalidated := s.rollbackPublishedBaseline(); invalidated {
		return base.kvGeneration(addr, s.copiedPublished)
	}
	return s.rawAcceptedKVGeneration(addr)
}

// settledSyntheticOwner returns the settled-floor (collectedOverlay live or
// reversible floor -> flushed -> copiedPublished) synthetic owner state,
// honoring rollback invalidation while NEVER letting a reversible disappearance
// frame in collectedOverlay or pending* retire occupancy before genuine
// finishDomainChangeFlush acceptance (R17-P1-01, R17-P1-02, R18-P1-01).
func (s *StateDB) settledSyntheticOwner(addr tcommon.Address) (flushedSyntheticOwnerState, bool) {
	if s == nil {
		return flushedSyntheticOwnerState{}, false
	}
	if !s.captureInvalidatedByRollback() {
		if ov := s.changeSet.collectedOverlay; ov != nil {
			if st, ok := ov.syntheticOwners[addr]; ok {
				return st, true
			}
			if st, ok := ov.synthOccupancyFloor[addr]; ok {
				return st, true
			}
		}
	}
	return s.acceptedSyntheticOwner(addr)
}

// settledKVGeneration returns the settled-floor (collectedOverlay live or
// reversible floor -> flushed -> copiedPublished) KV generation state, honoring
// rollback invalidation while NEVER letting a reversible disappearance frame
// retire generation occupancy before genuine acceptance (R17-P1-01, R17-P1-02,
// R18-P1-01).
func (s *StateDB) settledKVGeneration(addr tcommon.Address) (flushedKVGenState, bool) {
	if s == nil {
		return flushedKVGenState{}, false
	}
	if !s.captureInvalidatedByRollback() {
		var (
			best    flushedKVGenState
			hasBest bool
		)
		if ov := s.changeSet.collectedOverlay; ov != nil {
			if st, ok := ov.kvGenerations[addr]; ok && st.curExists {
				best = st
				hasBest = true
			}
			if st, ok := ov.genOccupancyFloor[addr]; ok && st.curExists {
				if !hasBest || st.curGen > best.curGen {
					best = st
					hasBest = true
				}
			}
		}
		if acc, ok := s.acceptedKVGeneration(addr); ok && acc.curExists {
			if !hasBest || acc.curGen > best.curGen {
				best = acc
				hasBest = true
			}
		}
		if hasBest {
			return best, true
		}
		if ov := s.changeSet.collectedOverlay; ov != nil {
			if st, ok := ov.kvGenerations[addr]; ok {
				return st, true
			}
		}
	}
	return s.acceptedKVGeneration(addr)
}

// effectiveLivePublishedOwner returns the latest chronologically published
// live-owner incarnation across non-earlier pending, collectedOverlay,
// flushedLiveOwners, and immutable copiedPublished, consulting any surviving
// published checkpoint baseline during rollback invalidation (R16-P1-01,
// R16-P1-02, R17-P1-01, R19-P1-01).
func (s *StateDB) effectiveLivePublishedOwner(addr tcommon.Address) (uint64, bool) {
	if s == nil {
		return 0, false
	}
	if base, invalidated := s.rollbackPublishedBaseline(); invalidated {
		return base.liveOwner(addr, s.copiedPublished)
	}
	if s.changeSet.hasPendingCollected && !s.changeSet.pendingIsEarlierPreview {
		if len(s.changeSet.pendingLiveOwnerMap) > 0 {
			if item, ok := s.changeSet.pendingLiveOwnerMap[addr]; ok {
				return item.state.gen, item.state.live
			}
		}
		if len(s.changeSet.pendingSyntheticOwnerMap) > 0 {
			if item, ok := s.changeSet.pendingSyntheticOwnerMap[addr]; ok {
				if item.remove && item.evictIfNonMaterial {
					return 0, false
				}
				if !item.remove {
					return item.state.gen, true
				}
			}
		}
	}
	if ov := s.changeSet.collectedOverlay; ov != nil && len(ov.liveOwners) > 0 {
		if st, ok := ov.liveOwners[addr]; ok {
			return st.gen, st.live
		}
	}
	if len(s.changeSet.flushedLiveOwners) > 0 {
		if st, ok := s.changeSet.flushedLiveOwners[addr]; ok {
			return st.gen, st.live
		}
	}
	if s.copiedPublished != nil {
		if cg, ok := s.copiedPublished.gens[addr]; ok {
			return cg.liveOwnerGen, cg.liveOwner
		}
	}
	return 0, false
}

func (s *StateDB) effectiveCurrentSyntheticOwner(addr tcommon.Address) (flushedSyntheticOwnerState, bool) {
	if s == nil {
		return flushedSyntheticOwnerState{}, false
	}
	if s.captureInvalidatedByRollback() {
		return s.acceptedSyntheticOwner(addr)
	}
	if s.changeSet.hasPendingCollected && !s.changeSet.pendingIsEarlierPreview && len(s.changeSet.pendingSyntheticOwnerMap) > 0 {
		if item, ok := s.changeSet.pendingSyntheticOwnerMap[addr]; ok {
			if item.remove {
				return flushedSyntheticOwnerState{}, false
			}
			return item.state, true
		}
	}
	if ov := s.changeSet.collectedOverlay; ov != nil {
		if st, ok := ov.syntheticOwners[addr]; ok {
			return st, true
		}
		if _, del := ov.syntheticOwnersDel[addr]; del {
			return flushedSyntheticOwnerState{}, false
		}
	}
	return s.acceptedSyntheticOwner(addr)
}

func (s *StateDB) effectiveCurrentKVGeneration(addr tcommon.Address) (flushedKVGenState, bool) {
	if s == nil {
		return flushedKVGenState{}, false
	}
	if s.captureInvalidatedByRollback() {
		return s.acceptedKVGeneration(addr)
	}
	if s.changeSet.hasPendingCollected && !s.changeSet.pendingIsEarlierPreview && len(s.changeSet.pendingFlushedGenMap) > 0 {
		if item, ok := s.changeSet.pendingFlushedGenMap[addr]; ok {
			if base, hasBase := s.effectiveFlushedKVGeneration(s.changeSet.collectedOverlay, addr); hasBase {
				base.curExists = item.nextExists
				base.curGen = item.nextGen
				return base, true
			}
			return flushedKVGenState{
				origExists: item.prevExists,
				origGen:    item.prevGen,
				curExists:  item.nextExists,
				curGen:     item.nextGen,
			}, true
		}
	}
	if ov := s.changeSet.collectedOverlay; ov != nil {
		if st, ok := ov.kvGenerations[addr]; ok {
			return st, true
		}
	}
	return s.acceptedKVGeneration(addr)
}

func (s *StateDB) isFlushedKVCleared(fk flushedPhysicalKVKey) bool {
	if len(s.changeSet.flushedKVCleared) == 0 {
		return false
	}
	keepRT, cleared := s.changeSet.flushedKVCleared[flushedAddrGenKey{addr: fk.addr, gen: fk.gen}]
	if !cleared {
		return false
	}
	return !keepRT || !(fk.domain == kvdomains.ContractRuntimeState && fk.key == string(contractStateKVKey))
}

func (s *StateDB) effectiveFlushedPhysicalKV(ov *domainChangeCollectedOverlay, fk flushedPhysicalKVKey) (flushedPhysicalKVState, bool) {
	if ov != nil {
		if st, ok := ov.physicalKV[fk]; ok {
			return st, true
		}
		if len(ov.kvCleared) > 0 {
			ag := flushedAddrGenKey{addr: fk.addr, gen: fk.gen}
			if keepRT, cleared := ov.kvCleared[ag]; cleared {
				if !keepRT || !(fk.domain == kvdomains.ContractRuntimeState && fk.key == string(contractStateKVKey)) {
					return flushedPhysicalKVState{}, false
				}
			}
		}
	}
	if s.useRollbackBaselineForPreview() {
		base, _ := s.rollbackPublishedBaseline()
		return base.physicalKVState(fk, s.copiedPublished, &s.changeSet.copiedPhysicalKVLookups)
	}
	if st, ok := s.changeSet.flushedPhysicalKV[fk]; ok {
		return st, true
	}
	if s.isFlushedKVCleared(fk) {
		return flushedPhysicalKVState{}, false
	}
	if s.copiedPublished != nil && len(s.copiedPublished.physicalKV) > 0 {
		s.changeSet.copiedPhysicalKVLookups++
		if st, ok := s.copiedPublished.physicalKV[fk]; ok {
			return st, true
		}
	}
	return flushedPhysicalKVState{}, false
}

func (s *StateDB) effectiveFlushedStorageSlot(ov *domainChangeCollectedOverlay, sk flushedStorageSlotKey) (tcommon.Hash, bool) {
	if ov != nil {
		if row, ok := ov.storageSlots[sk]; ok {
			return row, true
		}
		if _, del := ov.storageSlotsDel[sk]; del {
			return tcommon.Hash{}, false
		}
		if len(ov.storageSlotsCleared) > 0 {
			if _, cleared := ov.storageSlotsCleared[flushedAddrGenKey{addr: sk.addr, gen: sk.gen}]; cleared {
				return tcommon.Hash{}, false
			}
		}
	}
	if s.useRollbackBaselineForPreview() {
		base, _ := s.rollbackPublishedBaseline()
		return base.storageSlot(sk, s.copiedPublished)
	}
	if row, ok := s.changeSet.getFlushedStorageSlot(sk); ok {
		return row, true
	}
	if _, del := s.changeSet.flushedStorageSlotsDel[sk]; del {
		return tcommon.Hash{}, false
	}
	if len(s.changeSet.flushedStorageSlotsCleared) > 0 {
		if _, cleared := s.changeSet.flushedStorageSlotsCleared[flushedAddrGenKey{addr: sk.addr, gen: sk.gen}]; cleared {
			return tcommon.Hash{}, false
		}
	}
	if s.copiedPublished != nil && len(s.copiedPublished.storageSlots) > 0 {
		if row, ok := s.copiedPublished.storageSlots[sk]; ok {
			return row, true
		}
	}
	return tcommon.Hash{}, false
}

func (s *StateDB) effectiveFlushedKVGeneration(ov *domainChangeCollectedOverlay, addr tcommon.Address) (flushedKVGenState, bool) {
	if ov != nil {
		if st, ok := ov.kvGenerations[addr]; ok {
			return st, true
		}
	}
	// R18-P3-01 / R19-P3-01: Never consult reverted local flushedKVGenerations
	// during a rollback-invalidated raw preview; fall back to any surviving
	// published checkpoint baseline or immutable copiedPublished.
	if base, invalidated := s.rollbackPublishedBaseline(); invalidated {
		return base.kvGeneration(addr, s.copiedPublished)
	}
	return s.rawAcceptedKVGeneration(addr)
}

func (s *StateDB) effectiveFlushedSyntheticOwner(ov *domainChangeCollectedOverlay, addr tcommon.Address) (flushedSyntheticOwnerState, bool) {
	if ov != nil {
		if st, ok := ov.syntheticOwners[addr]; ok {
			return st, true
		}
		if _, del := ov.syntheticOwnersDel[addr]; del {
			return flushedSyntheticOwnerState{}, false
		}
	}
	// R18-P3-01 / R19-P3-01: Exclude reverted unpublished-stage synthetic owners
	// from raw previews while preserving historical disappearance cleanup for
	// genuinely published synthetic owners (TestRound9_R8P301).
	if s.useRollbackBaselineForPreview() {
		base, _ := s.rollbackPublishedBaseline()
		return base.syntheticOwner(addr, s.copiedPublished)
	}
	return s.rawAcceptedSyntheticOwner(addr)
}

func (s *StateDB) hasCopiedSyntheticOwners() bool {
	if s == nil {
		return false
	}
	s.changeSet.copiedSynthOwnerChecks++
	return s.copiedPublished != nil && s.copiedPublished.syntheticCount > s.changeSet.flushedCopiedSynthRemoved
}

func (s *StateDB) hasEffectiveFlushedSyntheticOwners(ov *domainChangeCollectedOverlay) bool {
	if s.useRollbackBaselineForPreview() {
		if ov != nil && len(ov.syntheticOwners) > 0 {
			return true
		}
		base, _ := s.rollbackPublishedBaseline()
		return base.hasSyntheticOwners(s.copiedPublished)
	}
	return len(s.changeSet.flushedSyntheticOwners) > 0 || (ov != nil && len(ov.syntheticOwners) > 0) || s.hasCopiedSyntheticOwners()
}

func (s *StateDB) hasAnyEffectiveFlushedKV(ov *domainChangeCollectedOverlay) bool {
	if s.useRollbackBaselineForPreview() {
		if ov != nil && len(ov.kvByAddrGen) > 0 {
			return true
		}
		base, _ := s.rollbackPublishedBaseline()
		return base.hasAnyKV(s.copiedPublished)
	}
	return len(s.changeSet.flushedKVByAddrGenHead) > 0 ||
		(ov != nil && len(ov.kvByAddrGen) > 0) ||
		(s.copiedPublished != nil && len(s.copiedPublished.physicalKV) > 0)
}

func (s *StateDB) hasAnyEffectiveFlushedStorageSlots(ov *domainChangeCollectedOverlay) bool {
	if s.useRollbackBaselineForPreview() {
		if ov != nil && len(ov.storageSlotsByAG) > 0 {
			return true
		}
		base, _ := s.rollbackPublishedBaseline()
		return base.hasAnyStorageSlots(s.copiedPublished)
	}
	return len(s.changeSet.flushedStorageSlotHeads) > 0 ||
		(ov != nil && len(ov.storageSlotsByAG) > 0) ||
		(s.copiedPublished != nil && len(s.copiedPublished.storageSlots) > 0)
}

func (s *StateDB) combinedCopiedKVClear(ag flushedAddrGenKey, ovKeepRT, ovCleared bool) (keepRT, cleared bool) {
	cleared = ovCleared
	keepRT = ovKeepRT
	if len(s.changeSet.flushedKVCleared) > 0 {
		if fKeepRT, fCleared := s.changeSet.flushedKVCleared[ag]; fCleared {
			if !cleared {
				cleared = true
				keepRT = fKeepRT
			} else {
				keepRT = keepRT && fKeepRT
			}
		}
	}
	return keepRT, cleared
}

func (s *StateDB) hasCopiedPhysicalKVInAddrGen(ag flushedAddrGenKey, ovKeepRT, ovCleared bool) bool {
	if s.copiedPublished == nil || len(s.copiedPublished.kvByAddrGen[ag]) == 0 {
		return false
	}
	keepRT, cleared := s.combinedCopiedKVClear(ag, ovKeepRT, ovCleared)
	if !cleared {
		return true
	}
	if !keepRT {
		return false
	}
	_, ok := s.copiedPublished.physicalKV[flushedPhysicalKVKey{
		addr:   ag.addr,
		gen:    ag.gen,
		domain: kvdomains.ContractRuntimeState,
		key:    string(contractStateKVKey),
	}]
	return ok
}

func (s *StateDB) hasCopiedStorageSlotsInAddrGen(ag flushedAddrGenKey, ovCleared bool) bool {
	if ovCleared || s.copiedPublished == nil {
		return false
	}
	if _, fCleared := s.changeSet.flushedStorageSlotsCleared[ag]; fCleared {
		return false
	}
	slots := s.copiedPublished.storageSlotsByAddrGen[ag]
	if len(slots) == 0 {
		return false
	}
	if len(s.changeSet.flushedStorageSlotsDel) == 0 {
		return true
	}
	for sk := range slots {
		s.changeSet.flushedSlotSecondaryVisits++
		if _, del := s.changeSet.flushedStorageSlotsDel[sk]; !del {
			return true
		}
	}
	return false
}

func (s *StateDB) effectiveHasFlushedGenState(ov *domainChangeCollectedOverlay, ag flushedAddrGenKey) bool {
	if s.useRollbackBaselineForPreview() {
		base, _ := s.rollbackPublishedBaseline()
		if ov == nil {
			return base.hasGenState(ag, s.copiedPublished, false, false, false, &s.changeSet.flushedSlotSecondaryVisits)
		}
		if len(ov.kvByAddrGen[ag]) > 0 || len(ov.storageSlotsByAG[ag]) > 0 {
			return true
		}
		ovKeepRT, ovKVCleared := ov.kvCleared[ag]
		_, ovSlotCleared := ov.storageSlotsCleared[ag]
		return base.hasGenState(ag, s.copiedPublished, ovKeepRT, ovKVCleared, ovSlotCleared, &s.changeSet.flushedSlotSecondaryVisits)
	}
	if ov == nil {
		return s.changeSet.hasFlushedKVAddrGen(ag) ||
			s.changeSet.hasFlushedStorageSlotAddrGen(ag) ||
			s.hasCopiedPhysicalKVInAddrGen(ag, false, false) ||
			s.hasCopiedStorageSlotsInAddrGen(ag, false)
	}
	if len(ov.kvByAddrGen[ag]) > 0 || len(ov.storageSlotsByAG[ag]) > 0 {
		return true
	}
	if keepRT, cleared := ov.kvCleared[ag]; !cleared || keepRT {
		if !cleared {
			if s.changeSet.hasFlushedKVAddrGen(ag) {
				return true
			}
		} else if _, ok := s.changeSet.flushedPhysicalKV[flushedPhysicalKVKey{
			addr:   ag.addr,
			gen:    ag.gen,
			domain: kvdomains.ContractRuntimeState,
			key:    string(contractStateKVKey),
		}]; ok {
			return true
		}
		if s.hasCopiedPhysicalKVInAddrGen(ag, keepRT, cleared) {
			return true
		}
	}
	if _, cleared := ov.storageSlotsCleared[ag]; !cleared {
		if s.changeSet.hasFlushedStorageSlotAddrGen(ag) || s.hasCopiedStorageSlotsInAddrGen(ag, false) {
			return true
		}
	}
	return false
}

func (s *StateDB) forEachEffectiveFlushedKVInAddrGen(ov *domainChangeCollectedOverlay, ag flushedAddrGenKey, fn func(fk flushedPhysicalKVKey, st flushedPhysicalKVState)) {
	if s.useRollbackBaselineForPreview() {
		base, _ := s.rollbackPublishedBaseline()
		base.forEachKVInAddrGen(ag, s.copiedPublished, ov, &s.changeSet.flushedKVLookupVisits, fn)
		return
	}
	if ov == nil {
		if head, ok := s.changeSet.flushedKVByAddrGenHead[ag]; ok {
			for idx := head; idx >= 0; idx = s.changeSet.flushedKVByAddrGenPool[idx].next {
				fk := s.changeSet.flushedKVByAddrGenPool[idx].key
				s.changeSet.flushedKVLookupVisits++
				if st, ok := s.changeSet.flushedPhysicalKV[fk]; ok {
					fn(fk, st)
				}
			}
		}
		if s.copiedPublished != nil {
			keepRT, cleared := s.combinedCopiedKVClear(ag, false, false)
			if cleared && !keepRT {
				return
			}
			for fk := range s.copiedPublished.kvByAddrGen[ag] {
				s.changeSet.flushedKVLookupVisits++
				if cleared && keepRT && !(fk.domain == kvdomains.ContractRuntimeState && fk.key == string(contractStateKVKey)) {
					continue
				}
				if _, inFlushed := s.changeSet.flushedPhysicalKV[fk]; inFlushed {
					continue
				}
				if st, ok := s.copiedPublished.physicalKV[fk]; ok {
					fn(fk, st)
				}
			}
		}
		return
	}
	if keys := ov.kvByAddrGen[ag]; len(keys) > 0 {
		for fk := range keys {
			s.changeSet.flushedKVLookupVisits++
			if st, ok := ov.physicalKV[fk]; ok {
				fn(fk, st)
			}
		}
	}
	keepRT, cleared := ov.kvCleared[ag]
	if cleared && !keepRT {
		return
	}
	if head, ok := s.changeSet.flushedKVByAddrGenHead[ag]; ok {
		for idx := head; idx >= 0; idx = s.changeSet.flushedKVByAddrGenPool[idx].next {
			fk := s.changeSet.flushedKVByAddrGenPool[idx].key
			s.changeSet.flushedKVLookupVisits++
			if cleared && keepRT && !(fk.domain == kvdomains.ContractRuntimeState && fk.key == string(contractStateKVKey)) {
				continue
			}
			if _, inOv := ov.physicalKV[fk]; inOv {
				continue
			}
			if st, ok := s.changeSet.flushedPhysicalKV[fk]; ok {
				fn(fk, st)
			}
		}
	}
	if s.copiedPublished != nil {
		cKeepRT, cCleared := s.combinedCopiedKVClear(ag, keepRT, cleared)
		if cCleared && !cKeepRT {
			return
		}
		for fk := range s.copiedPublished.kvByAddrGen[ag] {
			s.changeSet.flushedKVLookupVisits++
			if cCleared && cKeepRT && !(fk.domain == kvdomains.ContractRuntimeState && fk.key == string(contractStateKVKey)) {
				continue
			}
			if _, inOv := ov.physicalKV[fk]; inOv {
				continue
			}
			if _, inFlushed := s.changeSet.flushedPhysicalKV[fk]; inFlushed {
				continue
			}
			if st, ok := s.copiedPublished.physicalKV[fk]; ok {
				fn(fk, st)
			}
		}
	}
}

func (s *StateDB) forEachEffectiveFlushedStorageSlotInAddrGen(ov *domainChangeCollectedOverlay, ag flushedAddrGenKey, fn func(sk flushedStorageSlotKey, rowKey tcommon.Hash) error) error {
	if s.useRollbackBaselineForPreview() {
		base, _ := s.rollbackPublishedBaseline()
		return base.forEachStorageSlotInAddrGen(ag, s.copiedPublished, ov, &s.changeSet.flushedSlotSecondaryVisits, fn)
	}
	if ov == nil {
		if head, ok := s.changeSet.flushedStorageSlotHeads[ag]; ok {
			for idx := head; idx >= 0; idx = s.changeSet.flushedStorageSlotNodes[idx].next {
				s.changeSet.flushedSlotSecondaryVisits++
				node := &s.changeSet.flushedStorageSlotNodes[idx]
				if err := fn(node.key, node.rowKey); err != nil {
					return err
				}
			}
		}
		if s.copiedPublished != nil {
			if _, fCleared := s.changeSet.flushedStorageSlotsCleared[ag]; !fCleared {
				for sk := range s.copiedPublished.storageSlotsByAddrGen[ag] {
					s.changeSet.flushedSlotSecondaryVisits++
					if _, inFlushed := s.changeSet.flushedStorageSlots[sk]; inFlushed {
						continue
					}
					if _, del := s.changeSet.flushedStorageSlotsDel[sk]; del {
						continue
					}
					if rowKey, ok := s.copiedPublished.storageSlots[sk]; ok {
						if err := fn(sk, rowKey); err != nil {
							return err
						}
					}
				}
			}
		}
		return nil
	}
	if slots := ov.storageSlotsByAG[ag]; len(slots) > 0 {
		for sk := range slots {
			s.changeSet.flushedSlotSecondaryVisits++
			if rowKey, ok := ov.storageSlots[sk]; ok {
				if err := fn(sk, rowKey); err != nil {
					return err
				}
			}
		}
	}
	if _, cleared := ov.storageSlotsCleared[ag]; cleared {
		return nil
	}
	if head, ok := s.changeSet.flushedStorageSlotHeads[ag]; ok {
		for idx := head; idx >= 0; idx = s.changeSet.flushedStorageSlotNodes[idx].next {
			s.changeSet.flushedSlotSecondaryVisits++
			node := &s.changeSet.flushedStorageSlotNodes[idx]
			sk := node.key
			if _, inOv := ov.storageSlots[sk]; inOv {
				continue
			}
			if _, del := ov.storageSlotsDel[sk]; del {
				continue
			}
			if err := fn(sk, node.rowKey); err != nil {
				return err
			}
		}
	}
	if s.copiedPublished != nil {
		if _, fCleared := s.changeSet.flushedStorageSlotsCleared[ag]; !fCleared {
			for sk := range s.copiedPublished.storageSlotsByAddrGen[ag] {
				s.changeSet.flushedSlotSecondaryVisits++
				if _, inOv := ov.storageSlots[sk]; inOv {
					continue
				}
				if _, del := ov.storageSlotsDel[sk]; del {
					continue
				}
				if _, inFlushed := s.changeSet.flushedStorageSlots[sk]; inFlushed {
					continue
				}
				if _, del := s.changeSet.flushedStorageSlotsDel[sk]; del {
					continue
				}
				if rowKey, ok := s.copiedPublished.storageSlots[sk]; ok {
					if err := fn(sk, rowKey); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func (s *StateDB) purgeFlushedKVAddrGen(ag flushedAddrGenKey, preserveContractRuntimeState bool) {
	if len(s.changeSet.flushedPhysicalKV) > domainChangeReuseMaxMapEntries ||
		len(s.changeSet.flushedKVByAddrGenHead) > domainChangeReuseMaxMapEntries ||
		len(s.changeSet.flushedKVByAddrGenPool) > domainChangeReuseMaxMapEntries {
		s.changeSet.oversizedMaps = true
	}
	if head, ok := s.changeSet.flushedKVByAddrGenHead[ag]; ok {
		if !preserveContractRuntimeState {
			for idx := head; idx >= 0; idx = s.changeSet.flushedKVByAddrGenPool[idx].next {
				s.changeSet.flushedKVLookupVisits++
				delete(s.changeSet.flushedPhysicalKV, s.changeSet.flushedKVByAddrGenPool[idx].key)
			}
			delete(s.changeSet.flushedKVByAddrGenHead, ag)
		} else {
			keptHead := int32(-1)
			keptTail := int32(-1)
			for idx := head; idx >= 0; {
				next := s.changeSet.flushedKVByAddrGenPool[idx].next
				fk := s.changeSet.flushedKVByAddrGenPool[idx].key
				s.changeSet.flushedKVLookupVisits++
				if fk.domain == kvdomains.ContractRuntimeState && fk.key == string(contractStateKVKey) {
					s.changeSet.flushedKVByAddrGenPool[idx].next = -1
					if keptHead < 0 {
						keptHead = idx
					} else {
						s.changeSet.flushedKVByAddrGenPool[keptTail].next = idx
					}
					keptTail = idx
				} else {
					delete(s.changeSet.flushedPhysicalKV, fk)
				}
				idx = next
			}
			if keptHead < 0 {
				delete(s.changeSet.flushedKVByAddrGenHead, ag)
			} else {
				s.changeSet.flushedKVByAddrGenHead[ag] = keptHead
			}
		}
	}
	// R16-P1-03: Never mutate s.copiedPublished in place; mask inherited entries
	// with a local flushedKVCleared tombstone so capture reconstruction restores
	// the original immutable copiedPublished baseline cleanly.
	if s.copiedPublished != nil && len(s.copiedPublished.kvByAddrGen[ag]) > 0 {
		if s.changeSet.flushedKVCleared == nil {
			s.changeSet.flushedKVCleared = make(map[flushedAddrGenKey]bool, 4)
		}
		if !preserveContractRuntimeState {
			s.changeSet.flushedKVCleared[ag] = false
		} else if _, already := s.changeSet.flushedKVCleared[ag]; !already {
			s.changeSet.flushedKVCleared[ag] = true
		}
	}
}

func (s *StateDB) purgeFlushedStorageSlotsAddrGen(ag flushedAddrGenKey) {
	if len(s.changeSet.flushedStorageSlots) > domainChangeReuseMaxMapEntries ||
		len(s.changeSet.flushedStorageSlotHeads) > domainChangeReuseMaxMapEntries ||
		len(s.changeSet.flushedStorageSlotNodes) > domainChangeReuseMaxMapEntries {
		s.changeSet.oversizedMaps = true
	}
	s.changeSet.purgeFlushedStorageSlotsAddrGenLocal(ag)
	if s.copiedPublished != nil && len(s.copiedPublished.storageSlotsByAddrGen[ag]) > 0 {
		if s.changeSet.flushedStorageSlotsCleared == nil {
			s.changeSet.flushedStorageSlotsCleared = make(map[flushedAddrGenKey]struct{}, 4)
		}
		s.changeSet.flushedStorageSlotsCleared[ag] = struct{}{}
	}
}

func (s *StateDB) purgeFlushedAddrGenIndexes(ag flushedAddrGenKey, preserveContractRuntimeState bool) {
	s.purgeFlushedKVAddrGen(ag, preserveContractRuntimeState)
	s.purgeFlushedStorageSlotsAddrGen(ag)
}

func (s *StateDB) markFlushedSyntheticOwnerDeleted(addr tcommon.Address) {
	if len(s.changeSet.flushedSyntheticOwners) > domainChangeReuseMaxMapEntries {
		s.changeSet.oversizedMaps = true
	}
	delete(s.changeSet.flushedSyntheticOwners, addr)
	if s.changeSet.flushedSyntheticOwnersDel == nil {
		s.changeSet.flushedSyntheticOwnersDel = make(map[tcommon.Address]struct{}, 2)
	}
	if _, alreadyDel := s.changeSet.flushedSyntheticOwnersDel[addr]; !alreadyDel {
		s.changeSet.flushedSyntheticOwnersDel[addr] = struct{}{}
		if s.copiedPublished != nil {
			if cg, ok := s.copiedPublished.gens[addr]; ok && cg.hasSynthetic {
				s.changeSet.flushedCopiedSynthRemoved++
			}
		}
	}
}

func (s *StateDB) setFlushedSyntheticOwner(addr tcommon.Address, st flushedSyntheticOwnerState) {
	if _, wasDel := s.changeSet.flushedSyntheticOwnersDel[addr]; wasDel {
		if len(s.changeSet.flushedSyntheticOwnersDel) > domainChangeReuseMaxMapEntries {
			s.changeSet.oversizedMaps = true
		}
		delete(s.changeSet.flushedSyntheticOwnersDel, addr)
		if s.copiedPublished != nil {
			if cg, ok := s.copiedPublished.gens[addr]; ok && cg.hasSynthetic && s.changeSet.flushedCopiedSynthRemoved > 0 {
				s.changeSet.flushedCopiedSynthRemoved--
			}
		}
	}
	if s.changeSet.flushedSyntheticOwners == nil {
		s.changeSet.flushedSyntheticOwners = make(map[tcommon.Address]flushedSyntheticOwnerState, 4)
	}
	s.changeSet.flushedSyntheticOwners[addr] = st
}

func (s *StateDB) setFlushedLiveOwner(addr tcommon.Address, lo flushedLiveOwnerState) {
	if s.changeSet.flushedLiveOwners == nil {
		s.changeSet.flushedLiveOwners = make(map[tcommon.Address]flushedLiveOwnerState, 4)
	}
	s.changeSet.flushedLiveOwners[addr] = lo
}

// deleteFlushedStorageSlot removes sk from capture-local flushed storage-slot
// indexes. When deleting an inherited copied slot in ag for the first time, it
// copy-on-write materializes remaining live copied slots for ag into
// capture-local flushedStorageSlots and sets flushedStorageSlotsCleared[ag]
// (leaving s.copiedPublished strictly immutable for rollback) so subsequent
// metadata flushes on ag visit ONLY live surviving slots in O(K) instead of
// repeatedly rescanning N tombstoned inherited slots (R17-P3-03).
func (s *StateDB) deleteFlushedStorageSlot(sk flushedStorageSlotKey) {
	ag := flushedAddrGenKey{addr: sk.addr, gen: sk.gen}
	if s.copiedPublished != nil {
		if _, cleared := s.changeSet.flushedStorageSlotsCleared[ag]; !cleared {
			if copiedSlots := s.copiedPublished.storageSlotsByAddrGen[ag]; len(copiedSlots) > 0 {
				if s.changeSet.flushedStorageSlotsCleared == nil {
					s.changeSet.flushedStorageSlotsCleared = make(map[flushedAddrGenKey]struct{}, 4)
				}
				s.changeSet.flushedStorageSlotsCleared[ag] = struct{}{}
				for csk := range copiedSlots {
					s.changeSet.flushedSlotSecondaryVisits++
					if csk == sk {
						continue
					}
					if _, alreadyLocal := s.changeSet.flushedStorageSlots[csk]; alreadyLocal {
						continue
					}
					if _, alreadyDel := s.changeSet.flushedStorageSlotsDel[csk]; alreadyDel {
						continue
					}
					if rowKey, ok := s.copiedPublished.storageSlots[csk]; ok {
						if s.changeSet.flushedStorageSlots == nil {
							s.changeSet.flushedStorageSlots = make(map[flushedStorageSlotKey]int32, min(len(copiedSlots), domainChangeReuseMaxMapEntries))
						}
						s.changeSet.setFlushedStorageSlot(csk, rowKey)
					}
				}
			}
		}
	}
	if len(s.changeSet.flushedStorageSlots) > domainChangeReuseMaxMapEntries ||
		len(s.changeSet.flushedStorageSlotHeads) > domainChangeReuseMaxMapEntries ||
		len(s.changeSet.flushedStorageSlotNodes) > domainChangeReuseMaxMapEntries {
		s.changeSet.oversizedMaps = true
	}
	s.changeSet.deleteFlushedStorageSlotLocal(sk)
}

func (s *StateDB) evictNonMaterialDurableAbsentWrapper(addr tcommon.Address) bool {
	if obj := s.stateObjects[addr]; obj != nil && !obj.deleted && !obj.selfDestructed &&
		obj.blockStartLatestLoaded && !obj.blockStartLatestExists && !stateObjectHasMaterialLocalState(obj) {
		delete(s.stateObjects, addr)
		delete(s.dirtyObjects, addr)
		delete(s.dirtyContractMeta, addr)
		if s.lastStateObject == obj {
			s.lastStateObject = nil
		}
		return true
	}
	return false
}

// foldCollectedOverlayIntoFlushed merges all accepted prefix transitions in ov
// directly into s.changeSet.flushed* (without mutating s.copiedPublished) so
// acceptedSyntheticOwner, acceptedKVGeneration, and effectiveLivePublishedOwner
// reflect the complete accepted prefix across mixed independent-collection and
// real-flush sequences (R16-P1-04).
func (s *StateDB) foldCollectedOverlayIntoFlushed(ov *domainChangeCollectedOverlay) {
	if ov == nil {
		return
	}
	for ag, keepRT := range ov.kvCleared {
		s.purgeFlushedKVAddrGen(ag, keepRT)
	}
	if len(ov.physicalKV) > 0 {
		if s.changeSet.flushedPhysicalKV == nil {
			s.changeSet.flushedPhysicalKV = make(map[flushedPhysicalKVKey]flushedPhysicalKVState, len(ov.physicalKV))
		}
		for fk, st := range ov.physicalKV {
			if existing, ok := s.changeSet.flushedPhysicalKV[fk]; ok {
				existing.curExists = st.curExists
				existing.curVal = bytes.Clone(st.curVal)
				s.changeSet.flushedPhysicalKV[fk] = existing
			} else {
				s.changeSet.flushedPhysicalKV[fk] = cloneFlushedPhysicalKVState(st)
				s.changeSet.addFlushedKVAddrGen(flushedAddrGenKey{addr: fk.addr, gen: fk.gen}, fk)
			}
		}
	}
	for ag := range ov.storageSlotsCleared {
		s.purgeFlushedStorageSlotsAddrGen(ag)
	}
	for sk := range ov.storageSlotsDel {
		s.deleteFlushedStorageSlot(sk)
	}
	if len(ov.storageSlots) > 0 {
		if s.changeSet.flushedStorageSlots == nil {
			s.changeSet.flushedStorageSlots = make(map[flushedStorageSlotKey]int32, min(len(ov.storageSlots), domainChangeReuseMaxMapEntries))
		}
		for sk, rowKey := range ov.storageSlots {
			delete(s.changeSet.flushedStorageSlotsDel, sk)
			s.changeSet.setFlushedStorageSlot(sk, rowKey)
		}
	}
	if len(ov.kvGenerations) > 0 {
		if s.changeSet.flushedKVGenerations == nil {
			s.changeSet.flushedKVGenerations = make(map[tcommon.Address]flushedKVGenState, min(len(ov.kvGenerations), domainChangeReuseMaxMapEntries))
		}
		for addr, st := range ov.kvGenerations {
			if existing, ok := s.changeSet.flushedKVGenerations[addr]; ok {
				existing.curExists = st.curExists
				existing.curGen = st.curGen
				s.changeSet.flushedKVGenerations[addr] = existing
			} else {
				s.changeSet.flushedKVGenerations[addr] = st
			}
		}
	}
	for addr := range ov.syntheticOwnersDel {
		s.markFlushedSyntheticOwnerDeleted(addr)
		if _, shouldEvict := ov.syntheticOwnersEvict[addr]; shouldEvict {
			// R17-P2-01: Execute conditional non-material wrapper eviction
			// when folding a disappearance from collectedOverlay into flushed*.
			s.evictNonMaterialDurableAbsentWrapper(addr)
		}
	}
	for addr, st := range ov.syntheticOwners {
		s.setFlushedSyntheticOwner(addr, cloneFlushedSyntheticOwnerState(st))
	}
	for addr, lo := range ov.liveOwners {
		s.setFlushedLiveOwner(addr, lo)
	}
	s.changeSet.noteMapOversized()
}

type accountFinalDomainTouch struct {
	journalPos             int
	address                tcommon.Address
	prevLatest             []byte
	prevDeleted            bool
	prevSyntheticCandidate bool
}

type kvFinalDomainTouch struct {
	journalPos int
	change     kvChange
}

func (s *StateDB) appendDomainChangesSince(dst []*rawdb.StateDomainChange, mark int, txNum uint64) ([]*rawdb.StateDomainChange, error) {
	return s.appendDomainChangesSinceWithMode(dst, mark, txNum, false, false)
}

func (s *StateDB) appendDomainChangesSinceWithMode(dst []*rawdb.StateDomainChange, mark int, txNum uint64, forPreview, importOverlaySeq bool) ([]*rawdb.StateDomainChange, error) {
	if s == nil || !s.changeSet.enabled || s.changeSet.captureAtCommit {
		return dst, nil
	}
	if !forPreview && (s.domainCaptureRevertedPastAccepted || s.changeSet.revertedPastAccepted) {
		return nil, fmt.Errorf("state domain change capture: invalidated by snapshot revert to journal mark %d below accepted mark %d; reconstruct capture via BeginDomainChangeJournalCaptureFromMark / BeginDomainChangeStageFromMark before publishing", s.domainCaptureRevertedToMark, s.domainCaptureRevertedAcceptedMark)
	}
	if !forPreview && s.changeSet.implicitInitErr != nil {
		return nil, s.changeSet.implicitInitErr
	}
	if !forPreview && s.copiedUnpublishedUnreplayable {
		return nil, fmt.Errorf("state domain change capture: cannot publish across unreplayable pre-copy disabled-capture or detached versioned-reader mutation")
	}
	if !forPreview && s.hasUnflushedAtomicScopeHeritage() {
		return nil, fmt.Errorf("state domain change capture: cannot publish history from copy derived from an unflushed, pending, or mutated standalone atomic commit scope")
	}
	if !forPreview && s.changeSet.invalidTxNumErr != nil {
		return nil, s.changeSet.invalidTxNumErr
	}
	// R20-P2-05(A): Reject real publication marks preceding already-accepted
	// flushedJournalMark while preserving intentional earlier raw previews.
	if !forPreview && mark < s.changeSet.flushedJournalMark {
		return nil, fmt.Errorf("state domain change capture: flush mark %d precedes already accepted journal mark %d", mark, s.changeSet.flushedJournalMark)
	}
	if !forPreview && (s.domainCaptureReconstructPending || s.changeSet.reconstructPrefixPending) && mark > s.domainCaptureReconstructStartMark {
		return nil, fmt.Errorf("state domain change capture: flush mark %d skips surviving reconstructed journal prefix starting at mark %d", mark, s.domainCaptureReconstructStartMark)
	}
	if !forPreview && mark > 0 && s.hasCopiedUnpublishedHistory() {
		return nil, fmt.Errorf("state domain change capture: flush mark %d skips inherited pre-copy unpublished history at mark 0", mark)
	}
	if !forPreview && s.domainCaptureHasUnpublishedStage && s.domainCaptureUnpublishedStageEpoch != s.captureEpoch {
		return nil, fmt.Errorf("state domain change capture: abandoned unpublished staged changes starting at mark %d; reconstruct capture via BeginDomainChangeJournalCaptureFromMark / BeginDomainChangeStageFromMark before publishing", s.domainCaptureUnpublishedStageStartMark)
	}
	if err := s.Error(); err != nil {
		return nil, err
	}
	prevInPreview := s.changeSet.inPreview
	s.changeSet.inPreview = forPreview
	defer func() {
		s.changeSet.inPreview = prevInPreview
	}()
	if s.needContractMetaReconcile {
		if err := s.reconcileDirtyContractMetadata(); err != nil {
			return nil, err
		}
		s.needContractMetaReconcile = false
	}
	if s.needStorageOptReconcile {
		if err := s.reconcileUnreconciledDirtyStorage(); err != nil {
			return nil, err
		}
		s.needStorageOptReconcile = false
	}
	if err := s.Error(); err != nil {
		return nil, err
	}
	if mark < 0 {
		mark = 0
	}
	if mark > s.journal.length() {
		mark = s.journal.length()
	}
	var (
		ov                *domainChangeCollectedOverlay
		previewDirtySynth map[tcommon.Address]uint64
		tempRewindOv      *domainChangeCollectedOverlay
		tempRewindSaved   []overlayTempRewindFrame
		isEarlierPreview  bool
	)
	if forPreview {
		// R13-P2-02 / R14-P2-04 / R21-P2-04(B): Before an earlier-mark
		// throwaway preview clears pending state, promote any completed
		// non-earlier pending interval at or after flushedJournalMark into the
		// reversible overlay so surviving checkpoint frames are preserved,
		// while never promoting an overlapping or pre-flushed throwaway preview.
		if s.changeSet.hasPendingCollected && !s.changeSet.pendingIsEarlierPreview &&
			s.changeSet.pendingCollectStart >= s.changeSet.flushedJournalMark &&
			s.changeSet.pendingCollectEnd > s.changeSet.pendingCollectStart &&
			s.changeSet.pendingCollectEnd <= s.journal.length() &&
			mark < s.changeSet.pendingCollectEnd &&
			(s.changeSet.pendingCollectStart > mark || s.changeSet.pendingCollectEnd < s.journal.length()) {
			s.promotePendingCollectedNow()
		} else {
			s.promotePendingCollectedIfAtOrBefore(mark)
		}
		s.clearPendingDomainChangeFlushState()
		s.changeSet.lastCollectedStartMark = mark
		if mark < s.changeSet.flushedJournalMark {
			isEarlierPreview = true
		}
		// R22-P2-04: A preview requesting an earlier txNum than a written
		// checkpoint's lastTxNum for this block (matching SetDomainChangeTxNum)
		// is also a throwaway preview and must never promote into
		// collectedOverlay or advance accepted seq.
		if cp := s.domainPublishCheckpoint; cp.valid && cp.hasWrittenRows && cp.hasLastTxNum &&
			cp.blockNum == s.changeSet.blockNum && txNum < cp.lastTxNum {
			isEarlierPreview = true
		}
		if curOv := s.changeSet.collectedOverlay; curOv != nil && mark < curOv.validAtMark {
			// R14-P2-04 / R14-P3-01: Temporarily rewind ONLY the K superseded
			// tail frames in place in O(K) time, run the read-only preview scan,
			// and restore curOv intact before returning.
			isEarlierPreview = true
			tempRewindOv = curOv
			tempRewindSaved, previewDirtySynth = s.tempRewindOverlayToMark(curOv, mark)
			if len(curOv.frames) > 0 {
				ov = curOv
			} else {
				ov = nil
				s.changeSet.collectedOverlay = nil
			}
			defer func() {
				s.changeSet.collectedOverlay = tempRewindOv
				restoreTempRewoundOverlay(tempRewindOv, tempRewindSaved, &s.changeSet.flushedSlotSecondaryVisits)
			}()
		} else {
			ov = s.activeCollectedOverlay(mark)
		}
	} else {
		s.promotePendingCollectedIfAtOrBefore(mark)
		s.rewindCollectedOverlayToMark(mark)
		s.clearPendingDomainChangeFlushState()
		s.changeSet.lastCollectedStartMark = mark
		ov = s.activeCollectedOverlay(mark)
	}
	savedSeq := s.changeSet.seq
	savedTxNum := s.changeSet.txNum
	savedBeginTxNum := s.changeSet.beginTxNum
	savedEndTxNum := s.changeSet.endTxNum
	savedInvalidTxNumErr := s.changeSet.invalidTxNumErr
	if importOverlaySeq && ov != nil && ov.seq > s.changeSet.seq {
		s.changeSet.seq = ov.seq
	}
	// R21-P2-04(A): Isolate preview txNum assignment from SetDomainChangeTxNum
	// so earlier-txNum previews stamp their requested txNum without latching
	// invalidTxNumErr and valid-txNum previews never clear a latched error.
	if forPreview {
		s.changeSet.txNum = txNum
	} else {
		s.SetDomainChangeTxNum(txNum)
		if s.changeSet.invalidTxNumErr != nil {
			err := s.changeSet.invalidTxNumErr
			s.changeSet.seq = savedSeq
			s.changeSet.txNum = savedTxNum
			s.changeSet.beginTxNum = savedBeginTxNum
			s.changeSet.endTxNum = savedEndTxNum
			s.clearPendingDomainChangeFlushState()
			return nil, err
		}
		// R22-P2-03 / R23-P2-03: Stage final ContractABI tombstones only after
		// txNum validation succeeds, passing the active mark and overlay so
		// copied published baselines emit B -> absent while retries stay idempotent.
		if txNum == s.changeSet.endTxNum {
			if err := s.stageFinalContractABIHistoryFromMark(mark, ov); err != nil {
				s.changeSet.seq = savedSeq
				s.changeSet.txNum = savedTxNum
				s.changeSet.beginTxNum = savedBeginTxNum
				s.changeSet.endTxNum = savedEndTxNum
				s.clearPendingDomainChangeFlushState()
				return nil, err
			}
		}
	}
	includeCopiedUnpub := s.hasCopiedUnpublishedHistory() && (!forPreview || mark == 0)
	hasJournal := mark < s.journal.length()
	hasNoJournal := len(s.domainChangeNoJournalAccounts) > 0 || len(s.domainChangeNoJournalKVs) > 0
	origDstLen := len(dst)
	var err error
	switch {
	case includeCopiedUnpub:
		dst, err = s.appendCombinedWithCopiedUnpublishedDomainChanges(dst, mark, s.journal.entries[mark:], s.domainChangeNoJournalAccounts, s.domainChangeNoJournalKVs, ov, previewDirtySynth)
	case hasJournal && hasNoJournal:
		dst, err = s.appendCombinedDomainChanges(dst, mark, s.journal.entries[mark:], s.domainChangeNoJournalAccounts, s.domainChangeNoJournalKVs, ov, previewDirtySynth)
	case hasJournal:
		dst, err = s.appendJournalDomainChanges(dst, s.journal.entries[mark:], ov, previewDirtySynth)
	case hasNoJournal:
		dst, err = s.appendNoJournalDomainChanges(dst, s.domainChangeNoJournalAccounts, s.domainChangeNoJournalKVs, ov, previewDirtySynth)
	default:
		if (len(s.changeSet.dirtySyntheticOwners) > 0 || len(previewDirtySynth) > 0) && s.hasEffectiveFlushedSyntheticOwners(ov) {
			cands := make(map[tcommon.Address]struct{}, len(s.changeSet.dirtySyntheticOwners)+len(previewDirtySynth))
			for addr, rev := range s.changeSet.dirtySyntheticOwners {
				cands[addr] = struct{}{}
				s.changeSet.dirtySynthCandidateVisits++
				if pRev, inPreview := previewDirtySynth[addr]; inPreview && pRev > rev {
					rev = pRev
				}
				s.changeSet.pendingProcessedDirtySynth = append(s.changeSet.pendingProcessedDirtySynth, dirtySynthEntry{addr: addr, rev: rev})
			}
			for addr, rev := range previewDirtySynth {
				if _, seen := cands[addr]; seen {
					continue
				}
				cands[addr] = struct{}{}
				s.changeSet.dirtySynthCandidateVisits++
				s.changeSet.pendingProcessedDirtySynth = append(s.changeSet.pendingProcessedDirtySynth, dirtySynthEntry{addr: addr, rev: rev})
			}
			dst, err = s.emitSyntheticOwnerDisappearances(dst, ov, cands, nil)
		}
	}
	if err == nil && forPreview && txNum == s.changeSet.endTxNum && len(s.dirtyContractMeta) > 0 {
		var synthPreviewABI bool
		dst, synthPreviewABI, err = s.appendPreviewFinalContractABIDeletions(dst, origDstLen, ov)
		if synthPreviewABI {
			isEarlierPreview = true
		}
	}
	if err != nil {
		s.changeSet.seq = savedSeq
		s.changeSet.txNum = savedTxNum
		s.changeSet.beginTxNum = savedBeginTxNum
		s.changeSet.endTxNum = savedEndTxNum
		if forPreview {
			s.changeSet.invalidTxNumErr = savedInvalidTxNumErr
		}
		s.clearPendingDomainChangeFlushState()
		return nil, err
	}
	if err := s.Error(); err != nil {
		s.changeSet.seq = savedSeq
		s.changeSet.txNum = savedTxNum
		s.changeSet.beginTxNum = savedBeginTxNum
		s.changeSet.endTxNum = savedEndTxNum
		if forPreview {
			s.changeSet.invalidTxNumErr = savedInvalidTxNumErr
		}
		s.clearPendingDomainChangeFlushState()
		return nil, err
	}
	if forPreview {
		// R12-P2-05 / R14-P2-04 / R21-P2-04: Keep standalone preview sequencing,
		// txNum bookkeeping, and invalidTxNumErr isolated from accepted state,
		// and stamp whether this preview started before collectedOverlay or
		// flushedJournalMark.
		s.changeSet.pendingIsEarlierPreview = isEarlierPreview
		s.changeSet.pendingCollectEndSeq = s.changeSet.seq
		s.changeSet.seq = savedSeq
		s.changeSet.txNum = savedTxNum
		s.changeSet.beginTxNum = savedBeginTxNum
		s.changeSet.endTxNum = savedEndTxNum
		s.changeSet.invalidTxNumErr = savedInvalidTxNumErr
	}
	return dst, nil
}

// appendPreviewFinalContractABIDeletions synthesizes block-final ContractABI
// deletion rows for raw end-txNum previews (forPreview == true) strictly
// read-only, without mutating obj.kvDirty, s.journal, or transaction-access
// records, and using the same effective overlay/flushed/copied before-image
// precedence as emitKVChange (R22-P2-03 / R23-P2-03).
func (s *StateDB) appendPreviewFinalContractABIDeletions(dst []*rawdb.StateDomainChange, startIdx int, ov *domainChangeCollectedOverlay) ([]*rawdb.StateDomainChange, bool, error) {
	if len(s.dirtyContractMeta) == 0 {
		return dst, false, nil
	}
	addrs := make([]tcommon.Address, 0, len(s.dirtyContractMeta))
	for addr := range s.dirtyContractMeta {
		obj := s.stateObjects[addr]
		if obj == nil || obj.deleted || obj.selfDestructed || !obj.contractMetaDirty || obj.contractMeta != nil {
			continue
		}
		if hasFreshAccountKVGeneration(obj) {
			if _, dirty := obj.kvDirty[contractABICompositeKey]; !dirty {
				continue
			}
		}
		addrs = append(addrs, addr)
	}
	if len(addrs) == 0 {
		return dst, false, nil
	}
	if len(addrs) > 1 {
		slices.SortFunc(addrs, func(a, b tcommon.Address) int {
			return bytes.Compare(a[:], b[:])
		})
	}
	synthesized := false
	for _, addr := range addrs {
		obj := s.stateObjects[addr]
		existingIdx := -1
		for i := startIdx; i < len(dst); i++ {
			ch := dst[i]
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr &&
				ch.Generation == obj.accountKVGeneration &&
				ch.Domain == kvdomains.ContractABI && bytes.Equal(ch.Key, contractABIKVKey) {
				existingIdx = i
				break
			}
		}
		if existingIdx >= 0 {
			ch := dst[existingIdx]
			if !ch.PrevExists {
				synthesized = true
				dst = append(dst[:existingIdx], dst[existingIdx+1:]...)
				for j := existingIdx; j < len(dst); j++ {
					if dst[j].Seq > 0 {
						dst[j].Seq--
					}
				}
				if s.changeSet.seq > 0 {
					s.changeSet.seq--
				}
			} else if ch.NextExists {
				synthesized = true
				ch.NextExists = false
				ch.Next = nil
			}
			continue
		}
		fk := flushedPhysicalKVKey{
			addr:   addr,
			gen:    obj.accountKVGeneration,
			domain: kvdomains.ContractABI,
			key:    string(contractABIKVKey),
		}
		var (
			prevVal   []byte
			prevExist bool
		)
		if flushed, hasFlushed := s.effectiveFlushedPhysicalKV(ov, fk); hasFlushed {
			prevExist = flushed.curExists
			prevVal = flushed.curVal
		} else if cur, dirty := obj.kvDirty[contractABICompositeKey]; dirty {
			if !cur.deleted {
				prevExist = true
				prevVal = cur.val
			} else if !hasFreshAccountKVGeneration(obj) && !s.journalHasKVChangeSince(0, addr, contractABICompositeKey) {
				// R25-P2-02: Mirror stageFinalContractABIHistoryFromMark for an
				// inherited pre-copy dirty ABI tombstone over a durable-only ABI.
				raw, ok, err := s.readAccountKVLatestBorrowed(addr, obj.accountKVGeneration, kvdomains.ContractABI, contractABIKVKey, false)
				if err != nil {
					return nil, false, err
				}
				prevExist = ok
				prevVal = raw
			}
		} else if hasFreshAccountKVGeneration(obj) {
			prevExist = false
		} else {
			raw, ok, err := s.readAccountKVLatestBorrowed(addr, obj.accountKVGeneration, kvdomains.ContractABI, contractABIKVKey, false)
			if err != nil {
				return nil, false, err
			}
			prevExist = ok
			prevVal = raw
		}
		if !prevExist {
			continue
		}
		synthesized = true
		ch := &rawdb.StateDomainChange{
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      addr,
			Generation: obj.accountKVGeneration,
			Domain:     kvdomains.ContractABI,
			Key:        bytes.Clone(contractABIKVKey),
			PrevExists: true,
			Prev:       bytes.Clone(prevVal),
			NextExists: false,
		}
		dst = append(dst, s.prepareJournalDomainChange(ch))
	}
	return dst, synthesized, nil
}

func (s *StateDB) finishDomainChangeFlush() {
	if s == nil || !s.changeSet.enabled || s.changeSet.captureAtCommit {
		return
	}
	if s.changeSet.hasPendingCollected {
		// R22-P2-04: Never commit an earlier throwaway preview's provisional
		// sequence, txNum, or pending flushed mutations into accepted state.
		if s.changeSet.pendingIsEarlierPreview {
			s.clearPendingDomainChangeFlushState()
			return
		}
		// Caller followed collectDomainChangesSince with manual finishDomainChangeFlush:
		// commit the preview's sequence and txNum range into accepted bookkeeping
		// (including txNum == 0 via hasPendingCollectTxNum, R13-P2-05).
		if s.changeSet.pendingCollectEndSeq > s.changeSet.seq {
			s.changeSet.seq = s.changeSet.pendingCollectEndSeq
		}
		if s.changeSet.hasPendingCollectTxNum {
			s.SetDomainChangeTxNum(s.changeSet.pendingCollectTxNum)
		}
		s.changeSet.hasPendingCollected = false
		s.changeSet.pendingIsEarlierPreview = false
		s.changeSet.pendingCollectEndSeq = 0
		s.changeSet.pendingCollectTxNum = 0
		s.changeSet.hasPendingCollectTxNum = false
	}
	if ov := s.changeSet.collectedOverlay; ov != nil {
		if s.changeSet.lastCollectedStartMark < ov.validAtMark {
			s.rewindCollectedOverlayToMark(s.changeSet.lastCollectedStartMark)
		}
		// R16-P1-04: Fold the surviving accepted collectedOverlay prefix directly
		// into flushed* (using local tombstones so copiedPublished stays
		// immutable) and clear collectedOverlay so accepted* lookups never miss
		// independently published prefixes.
		if ov = s.changeSet.collectedOverlay; ov != nil {
			s.foldCollectedOverlayIntoFlushed(ov)
			s.changeSet.collectedOverlay = nil
		}
	}
	if len(s.changeSet.pendingResetClears) > 0 {
		for _, item := range s.changeSet.pendingResetClears {
			s.purgeFlushedAddrGenIndexes(flushedAddrGenKey{addr: item.addr, gen: item.gen}, item.preserveContractRuntimeState)
		}
		s.changeSet.pendingResetClears = resetSliceForReuse(s.changeSet.pendingResetClears, domainChangeReuseMaxSliceCap)
	}
	if len(s.changeSet.pendingFlushedPhysicalKV) > 0 {
		if s.changeSet.flushedPhysicalKV == nil {
			s.changeSet.flushedPhysicalKV = make(map[flushedPhysicalKVKey]flushedPhysicalKVState, min(len(s.changeSet.pendingFlushedPhysicalKV), domainChangeReuseMaxMapEntries))
		}
		for _, item := range s.changeSet.pendingFlushedPhysicalKV {
			if st, ok := s.changeSet.flushedPhysicalKV[item.key]; ok {
				st.curExists = item.nextExists
				st.curVal = s.changeSet.copyFlushedVal(item.nextVal)
				s.changeSet.flushedPhysicalKV[item.key] = st
			} else {
				origExists := item.prevExists
				origVal := item.prevVal
				// R15-P2-01 / R16-P1-03: Preserve the inherited pre-block physical
				// origin when an unmasked copied key receives its first local
				// override so later DeleteAccount / ResetAccountKV reverts cleanly.
				if !s.isFlushedKVCleared(item.key) && s.copiedPublished != nil {
					if base, okBase := s.copiedPublished.physicalKV[item.key]; okBase {
						origExists = base.origExists
						origVal = base.origVal
					}
				}
				s.changeSet.flushedPhysicalKV[item.key] = flushedPhysicalKVState{
					origExists: origExists,
					origVal:    s.changeSet.copyFlushedVal(origVal),
					curExists:  item.nextExists,
					curVal:     s.changeSet.copyFlushedVal(item.nextVal),
				}
				s.changeSet.addFlushedKVAddrGen(flushedAddrGenKey{addr: item.key.addr, gen: item.key.gen}, item.key)
			}
		}
		s.changeSet.pendingFlushedPhysicalKV = resetSliceForReuse(s.changeSet.pendingFlushedPhysicalKV, domainChangeReuseMaxSliceCap)
	}
	if len(s.changeSet.pendingFlushedSlots) > 0 {
		if s.changeSet.flushedStorageSlots == nil {
			s.changeSet.flushedStorageSlots = make(map[flushedStorageSlotKey]int32, min(len(s.changeSet.pendingFlushedSlots), domainChangeReuseMaxMapEntries))
		}
		for _, item := range s.changeSet.pendingFlushedSlots {
			if item.remove {
				s.deleteFlushedStorageSlot(item.key)
			} else {
				delete(s.changeSet.flushedStorageSlotsDel, item.key)
				s.changeSet.setFlushedStorageSlot(item.key, item.rowKey)
			}
		}
		s.changeSet.pendingFlushedSlots = resetSliceForReuse(s.changeSet.pendingFlushedSlots, domainChangeReuseMaxSliceCap)
	}
	if len(s.changeSet.pendingFlushedGenerations) > 0 {
		if s.changeSet.flushedKVGenerations == nil {
			s.changeSet.flushedKVGenerations = make(map[tcommon.Address]flushedKVGenState, min(len(s.changeSet.pendingFlushedGenerations), domainChangeReuseMaxMapEntries))
		}
		for _, item := range s.changeSet.pendingFlushedGenerations {
			if st, ok := s.changeSet.flushedKVGenerations[item.addr]; ok {
				st.curExists = item.nextExists
				st.curGen = item.nextGen
				s.changeSet.flushedKVGenerations[item.addr] = st
			} else {
				s.changeSet.flushedKVGenerations[item.addr] = flushedKVGenState{
					origExists: item.prevExists,
					origGen:    item.prevGen,
					curExists:  item.nextExists,
					curGen:     item.nextGen,
				}
			}
		}
		s.changeSet.pendingFlushedGenerations = resetSliceForReuse(s.changeSet.pendingFlushedGenerations, domainChangeReuseMaxSliceCap)
		s.changeSet.pendingFlushedGenMap = resetMapForReuse(s.changeSet.pendingFlushedGenMap, domainChangeReuseMaxMapEntries)
	}
	if len(s.changeSet.pendingSyntheticOwners) > 0 {
		for _, item := range s.changeSet.pendingSyntheticOwners {
			if item.remove {
				prevSt, hadSynth := s.rawAcceptedSyntheticOwner(item.addr)
				s.markFlushedSyntheticOwnerDeleted(item.addr)
				if item.evictIfNonMaterial {
					s.setFlushedLiveOwner(item.addr, flushedLiveOwnerState{live: false})
					evicted := s.evictNonMaterialDurableAbsentWrapper(item.addr)
					if evicted || s.stateObjects[item.addr] == nil {
						// R11-P3-01 / R12-P3-01 / R16-P1-03: Purge disappeared
						// synthetic-owner KV and slot secondary indexes using
						// local flushed* tombstones (never mutating copiedPublished).
						if item.hasEvictGen {
							s.purgeFlushedAddrGenIndexes(flushedAddrGenKey{addr: item.addr, gen: item.evictGen}, false)
						} else if hadSynth {
							s.purgeFlushedAddrGenIndexes(flushedAddrGenKey{addr: item.addr, gen: prevSt.gen}, false)
						}
					}
				}
			} else {
				s.setFlushedSyntheticOwner(item.addr, item.state)
				s.setFlushedLiveOwner(item.addr, flushedLiveOwnerState{live: true, gen: item.state.gen})
			}
		}
		s.changeSet.pendingSyntheticOwners = resetSliceForReuse(s.changeSet.pendingSyntheticOwners, domainChangeReuseMaxSliceCap)
		s.changeSet.pendingSyntheticOwnerMap = resetMapForReuse(s.changeSet.pendingSyntheticOwnerMap, domainChangeReuseMaxMapEntries)
	}
	if len(s.changeSet.pendingLiveOwners) > 0 {
		for _, item := range s.changeSet.pendingLiveOwners {
			s.setFlushedLiveOwner(item.addr, item.state)
		}
		s.changeSet.pendingLiveOwners = resetSliceForReuse(s.changeSet.pendingLiveOwners, domainChangeReuseMaxSliceCap)
		s.changeSet.pendingLiveOwnerMap = resetMapForReuse(s.changeSet.pendingLiveOwnerMap, domainChangeReuseMaxMapEntries)
	}
	if len(s.changeSet.pendingSinglePassAccountHashes) > 0 {
		if s.changeSet.flushedSinglePassAccountHashes == nil {
			s.changeSet.flushedSinglePassAccountHashes = make(map[tcommon.Address]singlePassAccountHashState, min(len(s.changeSet.pendingSinglePassAccountHashes)*2, domainChangeReuseMaxMapEntries))
		}
		for _, item := range s.changeSet.pendingSinglePassAccountHashes {
			s.changeSet.flushedSinglePassAccountHashes[item.addr] = item.state
		}
		s.changeSet.pendingSinglePassAccountHashes = resetSliceForReuse(s.changeSet.pendingSinglePassAccountHashes, domainChangeReuseMaxSliceCap)
	}
	s.changeSet.noteMapOversized()
	if len(s.changeSet.pendingProcessedDirtySynth) > 0 && len(s.changeSet.dirtySyntheticOwners) > 0 {
		for _, item := range s.changeSet.pendingProcessedDirtySynth {
			if curRev, present := s.changeSet.dirtySyntheticOwners[item.addr]; present && curRev == item.rev {
				delete(s.changeSet.dirtySyntheticOwners, item.addr)
			}
		}
	}
	if len(s.changeSet.dirtySyntheticOwners) > 0 && !s.hasEffectiveFlushedSyntheticOwners(s.changeSet.collectedOverlay) {
		s.changeSet.dirtySyntheticOwners = resetMapForReuse(s.changeSet.dirtySyntheticOwners, domainChangeReuseMaxMapEntries)
	}
	if len(s.changeSet.pendingProcessedDirtySynth) > 0 {
		s.changeSet.pendingProcessedDirtySynth = resetSliceForReuse(s.changeSet.pendingProcessedDirtySynth, domainChangeReuseMaxSliceCap)
	}
	if len(s.domainChangeNoJournalAccounts) > 0 {
		clear(s.domainChangeNoJournalAccounts)
		s.domainChangeNoJournalAccounts = s.domainChangeNoJournalAccounts[:0]
	}
	if len(s.domainChangeNoJournalKVs) > 0 {
		clear(s.domainChangeNoJournalKVs)
		s.domainChangeNoJournalKVs = s.domainChangeNoJournalKVs[:0]
	}
	if len(s.copiedUnpublishedJournal) > 0 {
		clear(s.copiedUnpublishedJournal)
		s.copiedUnpublishedJournal = s.copiedUnpublishedJournal[:0]
	}
	if len(s.copiedUnpublishedNoJournalAccounts) > 0 {
		clear(s.copiedUnpublishedNoJournalAccounts)
		s.copiedUnpublishedNoJournalAccounts = s.copiedUnpublishedNoJournalAccounts[:0]
	}
	if len(s.copiedUnpublishedNoJournalKVs) > 0 {
		clear(s.copiedUnpublishedNoJournalKVs)
		s.copiedUnpublishedNoJournalKVs = s.copiedUnpublishedNoJournalKVs[:0]
	}
	if (s.domainCaptureReconstructPending || s.changeSet.reconstructPrefixPending) && s.changeSet.lastCollectedStartMark <= s.domainCaptureReconstructStartMark {
		s.domainCaptureReconstructPending = false
		s.domainCaptureReconstructStartMark = 0
		s.changeSet.reconstructPrefixPending = false
		s.changeSet.reconstructStartMark = 0
	}
	s.changeSet.journalMark = s.journal.length()
	s.changeSet.flushedJournalMark = s.journal.length()
	if s.changeSet.hasUnacceptedPreviewMark && s.journal.length() >= s.changeSet.latestUnacceptedPreviewEnd {
		s.changeSet.hasUnacceptedPreviewMark = false
		s.changeSet.earliestUnacceptedPreviewStart = 0
		s.changeSet.latestUnacceptedPreviewEnd = 0
	}
}

func (s *StateDB) ensureDomainChangeCollectScratch() *domainChangeCollectScratch {
	scratch := s.changeSet.scratch
	if scratch == nil {
		scratch = &domainChangeCollectScratch{}
		s.changeSet.scratch = scratch
	}
	return scratch
}

func resetDomainChangeCollectScratch(scratch *domainChangeCollectScratch) {
	const (
		maxRetainedTouchScratch     = 2048
		perKeyDeleteScratchMaxCount = 32
	)
	if len(scratch.accountList) > 0 {
		clear(scratch.accountList)
		scratch.accountList = scratch.accountList[:0]
	}
	if len(scratch.kvList) > 0 {
		clear(scratch.kvList)
		scratch.kvList = scratch.kvList[:0]
	}
	if n := len(scratch.accountKeys); n > 0 {
		if n > maxRetainedTouchScratch {
			scratch.accounts = nil
			scratch.accountKeys = nil
		} else {
			if n <= perKeyDeleteScratchMaxCount {
				for _, k := range scratch.accountKeys {
					delete(scratch.accounts, k)
				}
			} else {
				clear(scratch.accounts)
			}
			scratch.accountKeys = scratch.accountKeys[:0]
		}
	}
	if n := len(scratch.generationKeys); n > 0 {
		if n > maxRetainedTouchScratch {
			scratch.generations = nil
			scratch.generationKeys = nil
		} else {
			if n <= perKeyDeleteScratchMaxCount {
				for _, k := range scratch.generationKeys {
					delete(scratch.generations, k)
				}
			} else {
				clear(scratch.generations)
			}
			scratch.generationKeys = scratch.generationKeys[:0]
		}
	}
	if n := len(scratch.kvKeys); n > 0 {
		if n > maxRetainedTouchScratch {
			scratch.kvs = nil
			scratch.kvKeys = nil
		} else {
			if n <= perKeyDeleteScratchMaxCount {
				for _, k := range scratch.kvKeys {
					delete(scratch.kvs, k)
				}
			} else {
				clear(scratch.kvs)
			}
			clear(scratch.kvKeys)
			scratch.kvKeys = scratch.kvKeys[:0]
		}
	}
	if len(scratch.storageList) > 0 {
		if cap(scratch.storageList) > maxRetainedTouchScratch {
			scratch.storageList = nil
		} else {
			clear(scratch.storageList)
			scratch.storageList = scratch.storageList[:0]
		}
	}
	if n := len(scratch.storageKeys); n > 0 {
		if n > maxRetainedTouchScratch {
			scratch.storageIndex = nil
			scratch.storageKeys = nil
		} else {
			if len(scratch.storageIndex) > 0 {
				if n <= perKeyDeleteScratchMaxCount {
					for _, k := range scratch.storageKeys {
						delete(scratch.storageIndex, k)
					}
				} else {
					clear(scratch.storageIndex)
				}
			}
			scratch.storageKeys = scratch.storageKeys[:0]
		}
	} else if len(scratch.storageIndex) > 0 {
		clear(scratch.storageIndex)
	}
	if len(scratch.exitLayouts) > 0 {
		if len(scratch.exitLayouts) > maxRetainedTouchScratch {
			scratch.exitLayouts = nil
		} else {
			clear(scratch.exitLayouts)
		}
	}
	if len(scratch.legacyIndexes) > 0 {
		if len(scratch.legacyIndexes) > maxRetainedTouchScratch {
			scratch.legacyIndexes = nil
		} else {
			clear(scratch.legacyIndexes)
		}
	}
	if len(scratch.legacyObjIdx) > 0 {
		if len(scratch.legacyObjIdx) > maxRetainedTouchScratch {
			scratch.legacyObjIdx = nil
		} else {
			clear(scratch.legacyObjIdx)
		}
	}
	if len(scratch.touchedSingle) > 0 {
		if len(scratch.touchedSingle) > maxRetainedTouchScratch {
			scratch.touchedSingle = nil
		} else {
			clear(scratch.touchedSingle)
		}
	}
	if len(scratch.seenPhysical) > 0 {
		if len(scratch.seenPhysical) > maxRetainedTouchScratch {
			scratch.seenPhysical = nil
		} else {
			clear(scratch.seenPhysical)
		}
	}
	if len(scratch.layoutChangedAddrs) > 0 {
		clear(scratch.layoutChangedAddrs)
	}
	scratch.overlay = nil
	scratch.touchSeq = 0
	if len(scratch.discardedBefore) > 0 {
		clear(scratch.discardedBefore)
	}
	if len(scratch.extraStorageRows) > 0 {
		scratch.extraStorageRows = scratch.extraStorageRows[:0]
	}
	if cap(scratch.storageExitRows) > maxRetainedTouchScratch {
		scratch.storageExitRows = nil
	} else if len(scratch.storageExitRows) > 0 {
		clear(scratch.storageExitRows)
		scratch.storageExitRows = scratch.storageExitRows[:0]
	}
	if len(scratch.clearedStorageSlots) > 0 {
		scratch.clearedStorageSlots = scratch.clearedStorageSlots[:0]
	}
	if len(scratch.overlayClears) > 0 {
		clear(scratch.overlayClears)
		scratch.overlayClears = scratch.overlayClears[:0]
	}
	if len(scratch.resetPrevGens) > 0 {
		scratch.resetPrevGens = scratch.resetPrevGens[:0]
	}
	if len(scratch.resetPrevGenSet) > 0 {
		clear(scratch.resetPrevGenSet)
	}
	if len(scratch.nilObjSynthCandidates) > 0 {
		scratch.nilObjSynthCandidates = scratch.nilObjSynthCandidates[:0]
	}
}

func (s *StateDB) appendNoJournalDomainChanges(dst []*rawdb.StateDomainChange, accounts []accountFinalDomainTouch, kvs []kvFinalDomainTouch, ov *domainChangeCollectedOverlay, extraDirtySynth map[tcommon.Address]uint64) ([]*rawdb.StateDomainChange, error) {
	if len(accounts) == 0 && len(kvs) == 0 {
		return dst, nil
	}
	scratch := s.ensureDomainChangeCollectScratch()
	defer resetDomainChangeCollectScratch(scratch)
	scratch.overlay = ov
	for i := range accounts {
		a := &accounts[i]
		s.collectAccountJournalTouch(scratch, a.address, a.prevLatest, a.prevDeleted, a.prevSyntheticCandidate)
	}
	for i := range kvs {
		s.collectKVJournalTouch(scratch, &kvs[i].change)
	}
	return s.emitDomainChangeScratch(dst, scratch, extraDirtySynth)
}

func (s *StateDB) collectCopiedUnpublishedIntoScratch(scratch *domainChangeCollectScratch) {
	ai, ki := 0, 0
	accounts := s.copiedUnpublishedNoJournalAccounts
	kvs := s.copiedUnpublishedNoJournalKVs
	for i, entry := range s.copiedUnpublishedJournal {
		s.changeSet.journalScanEntries++
		for ai < len(accounts) && accounts[ai].journalPos <= i {
			a := &accounts[ai]
			s.collectAccountJournalTouch(scratch, a.address, a.prevLatest, a.prevDeleted, a.prevSyntheticCandidate)
			ai++
		}
		for ki < len(kvs) && kvs[ki].journalPos <= i {
			s.collectKVJournalTouch(scratch, &kvs[ki].change)
			ki++
		}
		s.collectJournalEntryTouch(scratch, entry)
	}
	for ; ai < len(accounts); ai++ {
		a := &accounts[ai]
		s.collectAccountJournalTouch(scratch, a.address, a.prevLatest, a.prevDeleted, a.prevSyntheticCandidate)
	}
	for ; ki < len(kvs); ki++ {
		s.collectKVJournalTouch(scratch, &kvs[ki].change)
	}
}

func (s *StateDB) appendCombinedWithCopiedUnpublishedDomainChanges(dst []*rawdb.StateDomainChange, mark int, entries []journalChange, accounts []accountFinalDomainTouch, kvs []kvFinalDomainTouch, ov *domainChangeCollectedOverlay, extraDirtySynth map[tcommon.Address]uint64) ([]*rawdb.StateDomainChange, error) {
	scratch := s.ensureDomainChangeCollectScratch()
	defer resetDomainChangeCollectScratch(scratch)
	scratch.overlay = ov
	s.collectCopiedUnpublishedIntoScratch(scratch)
	ai, ki := 0, 0
	for i, entry := range entries {
		s.changeSet.journalScanEntries++
		pos := mark + i
		for ai < len(accounts) && accounts[ai].journalPos <= pos {
			a := &accounts[ai]
			s.collectAccountJournalTouch(scratch, a.address, a.prevLatest, a.prevDeleted, a.prevSyntheticCandidate)
			ai++
		}
		for ki < len(kvs) && kvs[ki].journalPos <= pos {
			s.collectKVJournalTouch(scratch, &kvs[ki].change)
			ki++
		}
		s.collectJournalEntryTouch(scratch, entry)
	}
	for ; ai < len(accounts); ai++ {
		a := &accounts[ai]
		s.collectAccountJournalTouch(scratch, a.address, a.prevLatest, a.prevDeleted, a.prevSyntheticCandidate)
	}
	for ; ki < len(kvs); ki++ {
		s.collectKVJournalTouch(scratch, &kvs[ki].change)
	}
	return s.emitDomainChangeScratch(dst, scratch, extraDirtySynth)
}

func (s *StateDB) appendCombinedDomainChanges(dst []*rawdb.StateDomainChange, mark int, entries []journalChange, accounts []accountFinalDomainTouch, kvs []kvFinalDomainTouch, ov *domainChangeCollectedOverlay, extraDirtySynth map[tcommon.Address]uint64) ([]*rawdb.StateDomainChange, error) {
	scratch := s.ensureDomainChangeCollectScratch()
	defer resetDomainChangeCollectScratch(scratch)
	scratch.overlay = ov
	ai, ki := 0, 0
	for i, entry := range entries {
		s.changeSet.journalScanEntries++
		pos := mark + i
		for ai < len(accounts) && accounts[ai].journalPos <= pos {
			a := &accounts[ai]
			s.collectAccountJournalTouch(scratch, a.address, a.prevLatest, a.prevDeleted, a.prevSyntheticCandidate)
			ai++
		}
		for ki < len(kvs) && kvs[ki].journalPos <= pos {
			s.collectKVJournalTouch(scratch, &kvs[ki].change)
			ki++
		}
		s.collectJournalEntryTouch(scratch, entry)
	}
	for ; ai < len(accounts); ai++ {
		a := &accounts[ai]
		s.collectAccountJournalTouch(scratch, a.address, a.prevLatest, a.prevDeleted, a.prevSyntheticCandidate)
	}
	for ; ki < len(kvs); ki++ {
		s.collectKVJournalTouch(scratch, &kvs[ki].change)
	}
	return s.emitDomainChangeScratch(dst, scratch, extraDirtySynth)
}

func (s *StateDB) appendJournalDomainChanges(dst []*rawdb.StateDomainChange, entries []journalChange, ov *domainChangeCollectedOverlay, extraDirtySynth map[tcommon.Address]uint64) ([]*rawdb.StateDomainChange, error) {
	if len(entries) == 0 {
		return dst, nil
	}
	scratch := s.ensureDomainChangeCollectScratch()
	defer resetDomainChangeCollectScratch(scratch)
	scratch.overlay = ov

	// Copy journal-owned slices into block-stage ownership only when a domain
	// change actually emits. The values must remain stable across later
	// transactions until the complete block changeset is encoded by FlushFinal.
	for _, entry := range entries {
		s.changeSet.journalScanEntries++
		s.collectJournalEntryTouch(scratch, entry)
	}

	return s.emitDomainChangeScratch(dst, scratch, extraDirtySynth)
}

func findKVDomainTouch(scratch *domainChangeCollectScratch, addr tcommon.Address, mapKey string) (kvDomainJournalTouch, bool) {
	if len(scratch.kvs) == 0 {
		for i := range scratch.kvList {
			if scratch.kvList[i].addr == addr && scratch.kvList[i].mapKey == mapKey {
				if isScratchTouchDiscarded(scratch, addr, scratch.kvList[i].seq) {
					return kvDomainJournalTouch{}, false
				}
				return scratch.kvList[i], true
			}
		}
		return kvDomainJournalTouch{}, false
	}
	touch, ok := scratch.kvs[kvDomainTouchKey{addr: addr, mapKey: mapKey}]
	if ok && isScratchTouchDiscarded(scratch, addr, touch.seq) {
		return kvDomainJournalTouch{}, false
	}
	return touch, ok
}

func findKVDomainTouchByHash(scratch *domainChangeCollectScratch, addr tcommon.Address, domain kvdomains.KVDomain, key tcommon.Hash) (kvDomainJournalTouch, bool) {
	if len(scratch.kvList) == 0 && len(scratch.kvs) == 0 {
		return kvDomainJournalTouch{}, false
	}
	var buf [2 + tcommon.HashLength]byte
	binary.BigEndian.PutUint16(buf[:2], uint16(domain))
	copy(buf[2:], key[:])
	return findKVDomainTouch(scratch, addr, borrowedBytesString(buf[:]))
}

func (s *StateDB) collectGenerationJournalTouch(scratch *domainChangeCollectScratch, addr tcommon.Address, prev uint64, prevExist bool) {
	if scratch.generations == nil {
		scratch.generations = make(map[tcommon.Address]generationDomainJournalTouch, 2)
	} else if _, ok := scratch.generations[addr]; ok {
		return
	}
	scratch.generations[addr] = generationDomainJournalTouch{
		addr:      addr,
		prev:      prev,
		prevExist: prevExist,
	}
	scratch.generationKeys = append(scratch.generationKeys, addr)
}

// collectStorageOverlayClearTouch records an O(1) overlay-clear event during
// the journal scan. Physical-row entry-winner arbitration and layout-relocation
// pairing run ONCE in emitDomainChangeScratch after all first-touches and final
// rowAliases are complete (fixing R8-P1-02, R8-P2-07, and R8-P3-01).
func (s *StateDB) collectStorageOverlayClearTouch(scratch *domainChangeCollectScratch, e storageOverlayClearChange) {
	obj := s.stateObjects[e.address]
	if obj == nil {
		// R20-P1-04: Preserve evicted non-material synthetic owner addresses
		// so emitSyntheticOwnerDisappearances still reconciles them against
		// the restored checkpoint baseline even after FromMark resets changeSet.
		if s.hasEffectiveFlushedSyntheticOwners(scratch.overlay) {
			scratch.nilObjSynthCandidates = append(scratch.nilObjSynthCandidates, e.address)
		}
		return
	}
	seq := nextScratchTouchSeq(scratch)
	scratch.clearedStorageSlots = append(scratch.clearedStorageSlots, clearedStorageSlotTouch{addr: e.address, slot: e.key, seq: seq})
	st, sameTx := lookupScratchStorage(scratch, storageDomainTouchKey{addr: e.address, slot: e.key})
	if sameTx && isScratchTouchDiscarded(scratch, e.address, st.seq) {
		sameTx = false
		st = storageDomainJournalTouch{}
	}
	scratch.overlayClears = append(scratch.overlayClears, storageOverlayClearRecord{
		addr:              e.address,
		slot:              e.key,
		rowKey:            e.rowKey,
		hadPrevOriginRow:  e.prevOrigin.hasRowKey,
		prevOriginRowKey:  e.prevOrigin.rowKey,
		hadLogical:        e.hadLogical,
		prevLogical:       e.prevLogical,
		sameTxBeforeClear: sameTx,
		prevTouch:         st,
		seq:               seq,
	})
}

func markScratchLayoutChanged(scratch *domainChangeCollectScratch, addr tcommon.Address) {
	if scratch.layoutChangedAddrs == nil {
		scratch.layoutChangedAddrs = make(map[tcommon.Address]struct{}, 2)
	}
	scratch.layoutChangedAddrs[addr] = struct{}{}
}

func addScratchResetPrevGen(scratch *domainChangeCollectScratch, rg flushedAddrGenKey) {
	if scratch.resetPrevGenSet == nil {
		scratch.resetPrevGenSet = make(map[flushedAddrGenKey]struct{}, 4)
	} else if _, dup := scratch.resetPrevGenSet[rg]; dup {
		return
	}
	scratch.resetPrevGenSet[rg] = struct{}{}
	scratch.resetPrevGens = append(scratch.resetPrevGens, rg)
}

// discardScratchAddrGenTouches records an O(1) per-owner discard cutoff so
// superseded pre-reset / pre-displacement touches are filtered once linearly
// in emitDomainChangeScratch instead of compacting slices on every reset
// (R11-P3-02).
func discardScratchAddrGenTouches(scratch *domainChangeCollectScratch, addr tcommon.Address) {
	seq := nextScratchTouchSeq(scratch)
	if scratch.discardedBefore == nil {
		scratch.discardedBefore = make(map[tcommon.Address]int, 4)
	}
	scratch.discardedBefore[addr] = seq
	if len(scratch.layoutChangedAddrs) > 0 {
		delete(scratch.layoutChangedAddrs, addr)
	}
}

func (s *StateDB) filterDiscardedScratchTouches(scratch *domainChangeCollectScratch) {
	if len(scratch.discardedBefore) == 0 {
		return
	}
	if len(scratch.kvList) > 0 {
		kept := scratch.kvList[:0]
		for i := range scratch.kvList {
			s.changeSet.discardFilterVisits++
			if !isScratchTouchDiscarded(scratch, scratch.kvList[i].addr, scratch.kvList[i].seq) {
				kept = append(kept, scratch.kvList[i])
			}
		}
		clear(scratch.kvList[len(kept):])
		scratch.kvList = kept
	}
	if len(scratch.kvKeys) > 0 {
		kept := scratch.kvKeys[:0]
		for _, k := range scratch.kvKeys {
			s.changeSet.discardFilterVisits++
			touch := scratch.kvs[k]
			if isScratchTouchDiscarded(scratch, k.addr, touch.seq) {
				delete(scratch.kvs, k)
			} else {
				kept = append(kept, k)
			}
		}
		clear(scratch.kvKeys[len(kept):])
		scratch.kvKeys = kept
	}
	if len(scratch.storageKeys) > 0 {
		if len(scratch.storageIndex) == 0 {
			keptList := scratch.storageList[:0]
			keptKeys := scratch.storageKeys[:0]
			for i := range scratch.storageList {
				s.changeSet.discardFilterVisits++
				t := scratch.storageList[i]
				if !isScratchTouchDiscarded(scratch, t.addr, t.seq) {
					keptList = append(keptList, t)
					keptKeys = append(keptKeys, storageDomainTouchKey{addr: t.addr, slot: t.slot})
				}
			}
			clear(scratch.storageList[len(keptList):])
			scratch.storageList = keptList
			scratch.storageKeys = keptKeys
		} else {
			kept := scratch.storageKeys[:0]
			for _, k := range scratch.storageKeys {
				s.changeSet.discardFilterVisits++
				idx, ok := scratch.storageIndex[k]
				if !ok {
					continue
				}
				touch := scratch.storageList[idx]
				if isScratchTouchDiscarded(scratch, k.addr, touch.seq) {
					delete(scratch.storageIndex, k)
				} else {
					kept = append(kept, k)
				}
			}
			scratch.storageKeys = kept
		}
	}
	if len(scratch.clearedStorageSlots) > 0 {
		kept := scratch.clearedStorageSlots[:0]
		for _, c := range scratch.clearedStorageSlots {
			s.changeSet.discardFilterVisits++
			if !isScratchTouchDiscarded(scratch, c.addr, c.seq) {
				kept = append(kept, c)
			}
		}
		scratch.clearedStorageSlots = kept
	}
	if len(scratch.overlayClears) > 0 {
		kept := scratch.overlayClears[:0]
		for _, c := range scratch.overlayClears {
			s.changeSet.discardFilterVisits++
			if !isScratchTouchDiscarded(scratch, c.addr, c.seq) {
				kept = append(kept, c)
			}
		}
		clear(scratch.overlayClears[len(kept):])
		scratch.overlayClears = kept
	}
	clear(scratch.discardedBefore)
}

func (s *StateDB) collectJournalEntryTouch(scratch *domainChangeCollectScratch, entry journalChange) {
	switch e := entry.(type) {
	case accountChange:
		s.collectAccountJournalTouch(scratch, e.address, e.prevLatest, e.prevDeleted, e.prevSyntheticCandidate)
	case *accountChange:
		if e == nil {
			return
		}
		s.collectAccountJournalTouch(scratch, e.address, e.prevLatest, e.prevDeleted, e.prevSyntheticCandidate)
	case codeChange:
		s.collectAccountJournalTouch(scratch, e.address, e.prevLatest, false, e.prevSyntheticCandidate)
	case kvChange:
		s.collectKVJournalTouch(scratch, &e)
	case *kvChange:
		if e == nil {
			return
		}
		s.collectKVJournalTouch(scratch, e)
	case contractMetadataKVChange:
		s.collectKVJournalTouch(scratch, &e.kvChange)
		markScratchLayoutChanged(scratch, e.address)
	case contractMetaChange:
		markScratchLayoutChanged(scratch, e.address)
	case storageOverlayClearChange:
		s.collectStorageOverlayClearTouch(scratch, e)
	case *storageChange:
		id := storageDomainTouchKey{addr: e.address, slot: e.key}
		if existing, ok := lookupScratchStorage(scratch, id); ok {
			if !isScratchTouchDiscarded(scratch, e.address, existing.seq) {
				return
			}
		}
		prevExist := e.prevExists && e.prev != (tcommon.Hash{})
		prevHash := e.prev
		var (
			prevRaw            []byte
			usePrevRaw         bool
			needDurablePrevRaw bool
		)
		if e.needDurablePrev {
			usePrevRaw = true
			needDurablePrevRaw = true
		} else if e.hasPrevRaw {
			usePrevRaw = true
			prevExist = e.prevRawExists
			prevRaw = e.prevRaw
		}
		// If an earlier physical ContractStorage write in this same transaction
		// touched the same 32-byte legacy row before this fresh logical write,
		// inherit that exact raw transaction-start before-image (preserving
		// non-32B and present encoded-zero rows without lossy Hash coercion).
		// Prior-dirty slots (e.prevDirty) retain their own tx-entry logical value.
		if !e.prevDirty && (len(scratch.kvList) > 0 || len(scratch.kvs) > 0) {
			if obj := s.stateObjects[e.address]; obj != nil {
				rowKey := e.rowKey
				okKey := e.hasRowKey
				if !okKey {
					rowKey, okKey = s.resolveStorageRowKeyForObject(obj, e.key)
				}
				if okKey {
					if kvTouch, hadKV := findKVDomainTouchByHash(scratch, e.address, kvdomains.ContractStorage, rowKey); hadKV {
						usePrevRaw = true
						needDurablePrevRaw = false
						if kvTouch.prevLoaded {
							prevExist = kvTouch.prevExist
							prevRaw = kvTouch.prev
						} else {
							needDurablePrevRaw = true
						}
					}
				}
			}
		}
		hadKey := setScratchStorage(scratch, id, storageDomainJournalTouch{
			addr:               e.address,
			slot:               e.key,
			prev:               prevHash,
			prevRaw:            prevRaw,
			prevExist:          prevExist,
			prevDirty:          e.prevDirty,
			usePrevRaw:         usePrevRaw,
			needDurablePrevRaw: needDurablePrevRaw,
			rowKey:             e.rowKey,
			hasRowKey:          e.hasRowKey,
			seq:                nextScratchTouchSeq(scratch),
		})
		if !hadKey {
			scratch.storageKeys = append(scratch.storageKeys, id)
		}
	case kvResetChange:
		// ResetAccountKV bumps e.address to a fresh generation and discards all
		// pending writes in e.prevGeneration. Discard superseded same-tx pre-reset
		// touches so post-reset writes emit cleanly against the fresh generation,
		// and record e.prevGeneration so any uncommitted writes already flushed
		// by an earlier tx in this block emit inverse restorations back to disk.
		discardScratchAddrGenTouches(scratch, e.address)
		addScratchResetPrevGen(scratch, flushedAddrGenKey{addr: e.address, gen: e.prevGeneration})
		if e.hasHistoryPrevGen {
			s.collectGenerationJournalTouch(scratch, e.address, e.historyPrevGen, e.historyPrevGenExists)
		} else {
			s.collectGenerationJournalTouch(scratch, e.address, e.prevGeneration, e.prevGenerationExists)
		}
	case kvGenerationHistoryChange:
		s.collectGenerationJournalTouch(scratch, e.address, e.previous, e.prevExists)
	}
}

func (s *StateDB) recordPendingFlushedKVChange(change *rawdb.StateDomainChange) {
	if change == nil || change.FlatDomain != rawdb.StateFlatDomainKVLatest {
		return
	}
	s.changeSet.pendingFlushedPhysicalKV = append(s.changeSet.pendingFlushedPhysicalKV, pendingFlushedPhysicalKV{
		key: flushedPhysicalKVKey{
			addr:   change.Owner,
			gen:    change.Generation,
			domain: change.Domain,
			key:    s.changeSet.copyFlushedKey(change.Key),
		},
		prevExists: change.PrevExists,
		prevVal:    change.Prev,
		nextExists: change.NextExists,
		nextVal:    change.Next,
	})
}

func (s *StateDB) emitSyntheticOwnerDisappearances(dst []*rawdb.StateDomainChange, ov *domainChangeCollectedOverlay, candidates map[tcommon.Address]struct{}, explicitlyHandled map[tcommon.Address]struct{}) ([]*rawdb.StateDomainChange, error) {
	if !s.hasEffectiveFlushedSyntheticOwners(ov) || len(candidates) == 0 {
		return dst, nil
	}
	var disappeared []tcommon.Address
	for addr := range candidates {
		if _, isFlushed := s.effectiveFlushedSyntheticOwner(ov, addr); !isFlushed {
			continue
		}
		if explicitlyHandled != nil {
			if _, handled := explicitlyHandled[addr]; handled {
				continue
			}
		}
		s.changeSet.synthDisappearChecks++
		obj := s.stateObjects[addr]
		if obj != nil && (obj.deleted || obj.selfDestructed) {
			continue
		}
		willPersist := obj != nil && (obj.accountDirty || obj.created || obj.codeDirty || obj.accountKVGenerationDirty || needsDurableOwnerEnvelope(obj))
		if !willPersist {
			disappeared = append(disappeared, addr)
		}
	}
	if len(disappeared) == 0 {
		return dst, nil
	}
	if len(disappeared) > 1 {
		slices.SortFunc(disappeared, func(a, b tcommon.Address) int {
			return bytes.Compare(a[:], b[:])
		})
	}
	arena := s.changeSet.ensureArena()
	for _, addr := range disappeared {
		st, _ := s.effectiveFlushedSyntheticOwner(ov, addr)
		accChange := arena.allocChange()
		*accChange = rawdb.StateDomainChange{
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      addr,
			PrevExists: true,
			Prev:       arena.copyBytes(st.envelope),
			NextExists: false,
			Next:       nil,
		}
		if s.domainCaptureSinglePassActive && !s.changeSet.inPreview {
			s.changeSet.pendingSinglePassAccountHashes = append(s.changeSet.pendingSinglePassAccountHashes, pendingSinglePassAccountHash{
				addr:  addr,
				state: singlePassAccountHashState{},
			})
		}
		dst = append(dst, s.prepareJournalDomainChange(accChange))
		if st.hasGen {
			curExists, curGen := true, st.gen
			if fg, ok := s.effectiveFlushedKVGeneration(ov, addr); ok {
				curExists = fg.curExists
				curGen = fg.curGen
			}
			if curExists != st.prevGenExists || (curExists && curGen != st.prevGen) {
				var prevBytes, nextBytes []byte
				if curExists {
					prevBytes = arena.encodeUint64(curGen)
				}
				if st.prevGenExists {
					nextBytes = arena.encodeUint64(st.prevGen)
				}
				genChange := arena.allocChange()
				*genChange = rawdb.StateDomainChange{
					FlatDomain: rawdb.StateFlatDomainKVGeneration,
					Owner:      addr,
					PrevExists: curExists,
					Prev:       prevBytes,
					NextExists: st.prevGenExists,
					Next:       nextBytes,
				}
				dst = append(dst, s.prepareJournalDomainChange(genChange))
				s.recordPendingFlushedGen(pendingFlushedKVGen{
					addr:       addr,
					prevExists: curExists,
					prevGen:    curGen,
					nextExists: st.prevGenExists,
					nextGen:    st.prevGen,
				})
			}
		}
		// If the durable-absent wrapper was evicted (e.g. unbind after deleting
		// its last live KV entry), kvJournalDomainChange could not emit the
		// KV disappearance because stateObjects[addr] is nil. Revert any
		// flushed KV rows in st.gen back to their block-start origin here using
		// the per-(addr, gen) secondary index in O(K_addr) time.
		if s.stateObjects[addr] == nil {
			ag := flushedAddrGenKey{addr: addr, gen: st.gen}
			type synthKVRevert struct {
				key flushedPhysicalKVKey
				st  flushedPhysicalKVState
			}
			var reverts []synthKVRevert
			s.forEachEffectiveFlushedKVInAddrGen(ov, ag, func(fk flushedPhysicalKVKey, kvSt flushedPhysicalKVState) {
				if kvSt.curExists == kvSt.origExists && (!kvSt.curExists || bytes.Equal(kvSt.curVal, kvSt.origVal)) {
					return
				}
				reverts = append(reverts, synthKVRevert{key: fk, st: kvSt})
			})
			if len(reverts) > 1 {
				slices.SortFunc(reverts, func(a, b synthKVRevert) int {
					if c := cmp.Compare(a.key.domain, b.key.domain); c != 0 {
						return c
					}
					return cmp.Compare(a.key.key, b.key.key)
				})
			}
			for _, item := range reverts {
				var prev, next []byte
				if item.st.curExists {
					prev = arena.copyBytes(item.st.curVal)
				}
				if item.st.origExists {
					next = arena.copyBytes(item.st.origVal)
				}
				kvChange := arena.allocChange()
				*kvChange = rawdb.StateDomainChange{
					FlatDomain: rawdb.StateFlatDomainKVLatest,
					Owner:      item.key.addr,
					Generation: item.key.gen,
					Domain:     item.key.domain,
					Key:        arena.copyStringBytes(item.key.key),
					PrevExists: item.st.curExists,
					Prev:       prev,
					NextExists: item.st.origExists,
					Next:       next,
				}
				dst = append(dst, s.prepareJournalDomainChange(kvChange))
			}
			if len(reverts) > 0 {
				s.changeSet.pendingResetClears = append(s.changeSet.pendingResetClears, pendingFlushedGenClear{addr: addr, gen: st.gen})
			}
		}
		s.recordPendingSyntheticOwner(pendingSyntheticOwnerUpdate{
			addr:               addr,
			remove:             true,
			evictIfNonMaterial: true,
			evictGen:           st.gen,
			hasEvictGen:        true,
		})
		s.recordPendingLiveOwner(pendingLiveOwnerUpdate{
			addr:  addr,
			state: flushedLiveOwnerState{live: false},
		})
	}
	return dst, nil
}

var (
	emitDomainChangeScratchEntryHook atomic.Pointer[func(*StateDB)]
	emitDomainChangeScratchExitHook  atomic.Pointer[func(*StateDB)]
)

func (s *StateDB) emitDomainChangeScratch(dst []*rawdb.StateDomainChange, scratch *domainChangeCollectScratch, extraDirtySynth map[tcommon.Address]uint64) (_ []*rawdb.StateDomainChange, retErr error) {
	defer func() {
		if retErr != nil {
			s.clearPendingDomainChangeFlushState()
		}
	}()
	if hook := emitDomainChangeScratchEntryHook.Load(); hook != nil && *hook != nil {
		(*hook)(s)
	}
	s.filterDiscardedScratchTouches(scratch)
	ov := scratch.overlay

	// R7-P2-04 / R8-P1-01 / R8-P1-04 / R8-P2-02 / R8-P3-01: When an unbound or
	// restored durable-absent object carries live KV/storage/metadata writes
	// without an accountChange, Commit persists an owning account envelope (and
	// implicit bumped generation if a durable counter existed). Deduplicate
	// candidates BEFORE running linear material-state checks, restrict
	// synthetic generation touches to implicit needsDurableOwnerGeneration only,
	// and track exact published synthetic owner state for later rebinds or
	// disappearances.
	type syntheticGenMeta struct {
		prev      uint64
		prevExist bool
	}
	var (
		checkedSynthetic       map[tcommon.Address]struct{}
		syntheticAccountAddrs  map[tcommon.Address]struct{}
		syntheticGenPrev       map[tcommon.Address]syntheticGenMeta
		explicitlyHandledAddrs map[tcommon.Address]struct{}
		synthDisappearCands    map[tcommon.Address]struct{}
	)
	hasFlushedSynth := s.hasEffectiveFlushedSyntheticOwners(ov)
	recordSynthCandidate := func(addr tcommon.Address) {
		if !hasFlushedSynth {
			return
		}
		if _, isFlushed := s.effectiveFlushedSyntheticOwner(ov, addr); !isFlushed {
			return
		}
		if synthDisappearCands == nil {
			synthDisappearCands = make(map[tcommon.Address]struct{}, 2)
		}
		synthDisappearCands[addr] = struct{}{}
	}
	ensureSyntheticOwnerTouchObj := func(addr tcommon.Address, obj *stateObject) error {
		if hasFlushedSynth {
			recordSynthCandidate(addr)
		}
		if obj == nil || obj.deleted || obj.selfDestructed || !obj.blockStartLatestLoaded || obj.blockStartLatestExists {
			return nil
		}
		if checkedSynthetic != nil {
			if _, seen := checkedSynthetic[addr]; seen {
				return nil
			}
		} else {
			checkedSynthetic = make(map[tcommon.Address]struct{}, 2)
		}
		checkedSynthetic[addr] = struct{}{}
		if _, flushed := s.effectiveFlushedSyntheticOwner(ov, addr); flushed {
			return nil
		}
		needOwner := needsDurableOwnerEnvelope(obj)
		needGen := needsDurableOwnerGeneration(obj)
		if needGen {
			if _, hasGen := scratch.generations[addr]; hasGen {
				needGen = false
			} else if fg, hasFG := s.effectiveFlushedKVGeneration(ov, addr); hasFG && fg.curExists && fg.curGen == obj.accountKVGeneration {
				needGen = false
			}
		}
		if !needOwner && !needGen {
			return nil
		}
		if needOwner {
			s.collectAccountJournalTouch(scratch, addr, nil, false, false)
			if syntheticAccountAddrs == nil {
				syntheticAccountAddrs = make(map[tcommon.Address]struct{}, 2)
			}
			syntheticAccountAddrs[addr] = struct{}{}
		}
		if needGen {
			prevGen, prevExists, err := s.readDurableStateKVGeneration(addr)
			if err != nil {
				return err
			}
			if fg, hasFG := s.effectiveFlushedKVGeneration(ov, addr); hasFG {
				prevGen = fg.curGen
				prevExists = fg.curExists
			}
			s.collectGenerationJournalTouch(scratch, addr, prevGen, prevExists)
			if needOwner {
				if syntheticGenPrev == nil {
					syntheticGenPrev = make(map[tcommon.Address]syntheticGenMeta, 2)
				}
				syntheticGenPrev[addr] = syntheticGenMeta{prev: prevGen, prevExist: prevExists}
			}
		}
		return nil
	}
	ensureSyntheticOwnerTouch := func(addr tcommon.Address) error {
		return ensureSyntheticOwnerTouchObj(addr, s.stateObjects[addr])
	}
	for i := range scratch.accountList {
		obj := scratch.accountList[i].obj
		if obj == nil {
			obj = s.stateObjects[scratch.accountList[i].addr]
		}
		if !hasFlushedSynth && obj != nil && (!obj.blockStartLatestLoaded || obj.blockStartLatestExists) {
			continue
		}
		if err := ensureSyntheticOwnerTouchObj(scratch.accountList[i].addr, obj); err != nil {
			return nil, err
		}
	}
	for _, addr := range scratch.accountKeys {
		if err := ensureSyntheticOwnerTouch(addr); err != nil {
			return nil, err
		}
	}
	for i := range scratch.kvList {
		obj := scratch.kvList[i].obj
		if obj == nil {
			obj = s.stateObjects[scratch.kvList[i].addr]
		}
		if !hasFlushedSynth && obj != nil && (!obj.blockStartLatestLoaded || obj.blockStartLatestExists) {
			continue
		}
		if err := ensureSyntheticOwnerTouchObj(scratch.kvList[i].addr, obj); err != nil {
			return nil, err
		}
	}
	for _, id := range scratch.kvKeys {
		if err := ensureSyntheticOwnerTouch(id.addr); err != nil {
			return nil, err
		}
	}
	for _, id := range scratch.storageKeys {
		if err := ensureSyntheticOwnerTouch(id.addr); err != nil {
			return nil, err
		}
	}
	for _, pk := range scratch.extraStorageRows {
		if err := ensureSyntheticOwnerTouch(pk.addr); err != nil {
			return nil, err
		}
	}
	for _, rec := range scratch.overlayClears {
		if err := ensureSyntheticOwnerTouch(rec.addr); err != nil {
			return nil, err
		}
	}
	for addr := range scratch.layoutChangedAddrs {
		if err := ensureSyntheticOwnerTouch(addr); err != nil {
			return nil, err
		}
	}
	for _, cs := range scratch.clearedStorageSlots {
		recordSynthCandidate(cs.addr)
	}
	for _, addr := range scratch.generationKeys {
		recordSynthCandidate(addr)
	}
	for _, addr := range scratch.nilObjSynthCandidates {
		recordSynthCandidate(addr)
	}
	for addr, rev := range s.changeSet.dirtySyntheticOwners {
		s.changeSet.dirtySynthCandidateVisits++
		recordSynthCandidate(addr)
		if pRev, inExtra := extraDirtySynth[addr]; inExtra && pRev > rev {
			rev = pRev
		}
		s.changeSet.pendingProcessedDirtySynth = append(s.changeSet.pendingProcessedDirtySynth, dirtySynthEntry{addr: addr, rev: rev})
	}
	for addr, rev := range extraDirtySynth {
		if _, inLive := s.changeSet.dirtySyntheticOwners[addr]; inLive {
			continue
		}
		s.changeSet.dirtySynthCandidateVisits++
		recordSynthCandidate(addr)
		s.changeSet.pendingProcessedDirtySynth = append(s.changeSet.pendingProcessedDirtySynth, dirtySynthEntry{addr: addr, rev: rev})
	}

	var (
		deletedGenClears []pendingFlushedGenClear
		deletedGenSeen   map[flushedAddrGenKey]struct{}
	)
	recordDeletedAccountGen := func(addr tcommon.Address, obj *stateObject) {
		if obj == nil || (!obj.deleted && !obj.selfDestructed) {
			return
		}
		ag := flushedAddrGenKey{addr: addr, gen: obj.accountKVGeneration}
		if !s.effectiveHasFlushedGenState(ov, ag) {
			return
		}
		s.changeSet.deletedGenDedupChecks++
		if _, inReset := scratch.resetPrevGenSet[ag]; inReset {
			return
		}
		if deletedGenSeen != nil {
			if _, seen := deletedGenSeen[ag]; seen {
				return
			}
		} else {
			deletedGenSeen = make(map[flushedAddrGenKey]struct{}, 4)
		}
		deletedGenSeen[ag] = struct{}{}
		keepRuntimeState := false
		if e, ok := obj.kvDirty[contractStateCompositeKey]; ok && persistsDirtyKVOnAccountDelete(kvdomains.ContractRuntimeState, string(contractStateKVKey), e) {
			keepRuntimeState = true
		}
		deletedGenClears = append(deletedGenClears, pendingFlushedGenClear{
			addr:                         ag.addr,
			gen:                          ag.gen,
			preserveContractRuntimeState: keepRuntimeState,
		})
	}

	recordEmittedAccountSyntheticState := func(addr tcommon.Address, obj *stateObject, change *rawdb.StateDomainChange, liveGen uint64, hasLiveGen bool) {
		if change != nil && change.FlatDomain == rawdb.StateFlatDomainAccountLatest {
			if change.NextExists {
				if !hasLiveGen {
					if fields, err := splitStateAccountV3(change.Next); err == nil {
						liveGen = fields.accountKVGeneration
					} else if obj != nil {
						liveGen = obj.accountKVGeneration
					}
				}
				s.recordPendingLiveOwner(pendingLiveOwnerUpdate{
					addr:  addr,
					state: flushedLiveOwnerState{live: true, gen: liveGen},
				})
			} else {
				s.recordPendingLiveOwner(pendingLiveOwnerUpdate{
					addr:  addr,
					state: flushedLiveOwnerState{live: false},
				})
			}
		}
		if len(syntheticAccountAddrs) > 0 {
			if _, isSynth := syntheticAccountAddrs[addr]; isSynth {
				if change != nil && change.NextExists {
					st := flushedSyntheticOwnerState{
						envelope: bytes.Clone(change.Next),
					}
					if obj != nil {
						st.gen = obj.accountKVGeneration
					}
					if gp, ok := syntheticGenPrev[addr]; ok {
						st.hasGen = true
						st.prevGen = gp.prev
						st.prevGenExists = gp.prevExist
					}
					s.recordPendingSyntheticOwner(pendingSyntheticOwnerUpdate{
						addr:  addr,
						state: st,
					})
				}
				return
			}
		}
		if hasFlushedSynth {
			if prevSynth, wasFlushedSynth := s.effectiveFlushedSyntheticOwner(ov, addr); wasFlushedSynth {
				if explicitlyHandledAddrs == nil {
					explicitlyHandledAddrs = make(map[tcommon.Address]struct{}, 2)
				}
				explicitlyHandledAddrs[addr] = struct{}{}
				// R13-P1-04: If an explicit replacement accountChange superseded a
				// published synthetic owner at an earlier generation (for instance,
				// after non-material wrapper eviction removed the wrapper before
				// CreateAccount without recording hiddenObjectDisplaceChange or
				// kvResetChange), schedule the displaced synthetic generation for
				// deduplicated physical KV inverse emission and secondary-index cleanup.
				if obj == nil || obj.accountKVGeneration != prevSynth.gen {
					addScratchResetPrevGen(scratch, flushedAddrGenKey{addr: addr, gen: prevSynth.gen})
				}
				s.recordPendingSyntheticOwner(pendingSyntheticOwnerUpdate{
					addr:   addr,
					remove: true,
				})
			}
		}
	}

	if len(scratch.accountList) > 0 {
		if len(scratch.accountList) > 1 {
			slices.SortFunc(scratch.accountList, func(a, b accountDomainJournalTouch) int { return bytes.Compare(a.addr[:], b.addr[:]) })
		}
		for i := range scratch.accountList {
			addr := scratch.accountList[i].addr
			liveObj := scratch.accountList[i].obj
			if liveObj == nil {
				liveObj = s.stateObjects[addr]
			}
			recordDeletedAccountGen(addr, liveObj)
			change, liveGen, hasLiveGen, err := s.accountJournalDomainChange(scratch.accountList[i])
			if err != nil {
				return nil, err
			}
			recordEmittedAccountSyntheticState(addr, liveObj, change, liveGen, hasLiveGen)
			if change != nil {
				dst = append(dst, s.prepareJournalDomainChange(change))
			}
		}
		clear(scratch.accountList)
		scratch.accountList = scratch.accountList[:0]
	} else if len(scratch.accountKeys) > 0 {
		if len(scratch.accountKeys) > 1 {
			slices.SortFunc(scratch.accountKeys, func(a, b tcommon.Address) int { return bytes.Compare(a[:], b[:]) })
		}
		for _, addr := range scratch.accountKeys {
			liveObj := s.stateObjects[addr]
			recordDeletedAccountGen(addr, liveObj)
			change, liveGen, hasLiveGen, err := s.accountJournalDomainChange(scratch.accounts[addr])
			if err != nil {
				return nil, err
			}
			recordEmittedAccountSyntheticState(addr, liveObj, change, liveGen, hasLiveGen)
			if change != nil {
				dst = append(dst, s.prepareJournalDomainChange(change))
			}
		}
	}
	if len(scratch.generationKeys) > 1 {
		slices.SortFunc(scratch.generationKeys, func(a, b tcommon.Address) int { return bytes.Compare(a[:], b[:]) })
	}
	for _, addr := range scratch.generationKeys {
		recordDeletedAccountGen(addr, s.stateObjects[addr])
		change, err := s.generationJournalDomainChange(ov, scratch.generations[addr])
		if err != nil {
			return nil, err
		}
		if change != nil {
			dst = append(dst, s.prepareJournalDomainChange(change))
		}
	}
	var err error
	if len(synthDisappearCands) > 0 {
		dst, err = s.emitSyntheticOwnerDisappearances(dst, ov, synthDisappearCands, explicitlyHandledAddrs)
		if err != nil {
			return nil, err
		}
	}

	// R5-P1-01 / R9-P1-01 / R9-P3-01 / R11-P2-04: Emit inverse restorations for
	// any uncommitted writes already flushed (or independently collected) by an
	// earlier tx in this block that were discarded by ResetAccountKV or terminal
	// DeleteAccount/SelfDestruct (preserving the ContractRuntimeState exception
	// on account deletion). Uses per-(addr, gen) secondary indexes in O(K_addr).
	if len(scratch.resetPrevGens) > 0 || len(deletedGenClears) > 0 {
		clearStart := len(s.changeSet.pendingResetClears)
		for _, rg := range scratch.resetPrevGens {
			s.changeSet.pendingResetClears = append(s.changeSet.pendingResetClears, pendingFlushedGenClear{
				addr: rg.addr,
				gen:  rg.gen,
			})
		}
		for _, dc := range deletedGenClears {
			s.changeSet.pendingResetClears = append(s.changeSet.pendingResetClears, dc)
		}
		if s.hasAnyEffectiveFlushedKV(ov) {
			type resetRevertItem struct {
				key flushedPhysicalKVKey
				st  flushedPhysicalKVState
			}
			var reverts []resetRevertItem
			for _, item := range s.changeSet.pendingResetClears[clearStart:] {
				ag := flushedAddrGenKey{addr: item.addr, gen: item.gen}
				preserveRT := item.preserveContractRuntimeState
				s.forEachEffectiveFlushedKVInAddrGen(ov, ag, func(fk flushedPhysicalKVKey, st flushedPhysicalKVState) {
					if preserveRT && fk.domain == kvdomains.ContractRuntimeState && fk.key == string(contractStateKVKey) {
						return
					}
					if st.curExists == st.origExists && (!st.curExists || bytes.Equal(st.curVal, st.origVal)) {
						return
					}
					reverts = append(reverts, resetRevertItem{key: fk, st: st})
				})
			}
			if len(reverts) > 1 {
				slices.SortFunc(reverts, func(a, b resetRevertItem) int {
					if c := bytes.Compare(a.key.addr[:], b.key.addr[:]); c != 0 {
						return c
					}
					if c := cmp.Compare(a.key.gen, b.key.gen); c != 0 {
						return c
					}
					if c := cmp.Compare(a.key.domain, b.key.domain); c != 0 {
						return c
					}
					return cmp.Compare(a.key.key, b.key.key)
				})
			}
			if len(reverts) > 0 {
				arena := s.changeSet.ensureArena()
				for _, item := range reverts {
					change := arena.allocChange()
					var prev, next []byte
					if item.st.curExists {
						prev = arena.copyBytes(item.st.curVal)
					}
					if item.st.origExists {
						next = arena.copyBytes(item.st.origVal)
					}
					*change = rawdb.StateDomainChange{
						FlatDomain: rawdb.StateFlatDomainKVLatest,
						Owner:      item.key.addr,
						Generation: item.key.gen,
						Domain:     item.key.domain,
						Key:        arena.copyStringBytes(item.key.key),
						PrevExists: item.st.curExists,
						Prev:       prev,
						NextExists: item.st.origExists,
						Next:       next,
					}
					dst = append(dst, s.prepareJournalDomainChange(change))
				}
			}
		}
	}

	// R5-P3-02, R5-P1-02, R8-P1-02, R8-P2-06, R8-P2-07, R8-P3-01, R18-P3-03:
	// Reuse the incrementally maintained obj.dirtyStoragePhysIdx.legacyByRow
	// reverse index (built at most once per layout on obj and updated in O(1)
	// by recordDirtyStorageOrigin/deleteDirtyStorageOrigin) instead of
	// rescanning obj.dirtyStorage on every individual clear flush.
	var (
		entryWinners   map[storagePhysicalKey]storagePhysicalEntryWinner
		relocatedSlots map[storageDomainTouchKey]struct{}
	)
	resolveExitLayout := func(addr tcommon.Address, obj *stateObject) (storageLayoutSnapshot, error) {
		if len(scratch.exitLayouts) > 0 {
			if layout, ok := scratch.exitLayouts[addr]; ok {
				return layout, nil
			}
		}
		_, prefix, hashSlot, okLayout := s.resolveStorageLayoutForObject(obj)
		if !okLayout {
			if err := s.Error(); err != nil {
				return storageLayoutSnapshot{}, err
			}
			err := fmt.Errorf("resolve storage layout for %s during domain change capture failed", addr.Hex())
			s.recordStateError("resolve storage layout", err)
			return storageLayoutSnapshot{}, err
		}
		layout := storageLayoutSnapshot{prefix: prefix, hashSlot: hashSlot}
		if scratch.exitLayouts == nil {
			scratch.exitLayouts = make(map[tcommon.Address]storageLayoutSnapshot, 4)
		}
		scratch.exitLayouts[addr] = layout
		return layout, nil
	}
	ensureLegacyIndex := func(addr tcommon.Address) (map[tcommon.Hash]map[tcommon.Hash]struct{}, error) {
		if len(scratch.legacyIndexes) > 0 {
			if idxMap, done := scratch.legacyIndexes[addr]; done {
				return idxMap, nil
			}
		}
		obj := s.stateObjects[addr]
		if obj == nil || obj.deleted || obj.selfDestructed || len(obj.dirtyStorage) == 0 {
			return nil, nil
		}
		layout, err := resolveExitLayout(addr, obj)
		if err != nil {
			return nil, err
		}
		idx := obj.dirtyStoragePhysIdx
		if idx == nil || idx.prefix != layout.prefix || idx.hashSlot != layout.hashSlot || idx.legacyByRow == nil {
			addrHash, _, _, _ := s.resolveStorageLayoutForObject(obj)
			if idx == nil || idx.addrHash != addrHash || idx.prefix != layout.prefix || idx.hashSlot != layout.hashSlot {
				idx = &dirtyStoragePhysicalIndex{
					addrHash: addrHash,
					prefix:   layout.prefix,
					hashSlot: layout.hashSlot,
				}
				obj.dirtyStoragePhysIdx = idx
			}
			idx.legacyByRow = make(map[tcommon.Hash]map[tcommon.Hash]struct{}, len(obj.dirtyStorage))
			idx.legacyByRowCap = make(map[tcommon.Hash]int, len(obj.dirtyStorage))
			idx.legacySingleton = nil
			idx.legacyMaxHeap = nil
			for slot := range obj.dirtyStorage {
				s.changeSet.dirtyStorageScanVisits++
				resolved := storageRowKeyWithLayout(slot, layout.prefix, layout.hashSlot)
				bucket := idx.legacyByRow[resolved]
				if bucket == nil {
					bucket = make(map[tcommon.Hash]struct{}, 1)
					idx.legacyByRow[resolved] = bucket
				}
				bucket[slot] = struct{}{}
			}
			for resolved, bucket := range idx.legacyByRow {
				idx.legacyByRowCap[resolved] = len(bucket)
				if len(bucket) == 1 {
					if idx.legacySingleton == nil {
						idx.legacySingleton = make(map[tcommon.Hash]tcommon.Hash, len(idx.legacyByRow))
					}
					for sl := range bucket {
						idx.legacySingleton[resolved] = sl
					}
				}
			}
		}
		if scratch.legacyIndexes == nil {
			scratch.legacyIndexes = make(map[tcommon.Address]map[tcommon.Hash]map[tcommon.Hash]struct{}, 4)
		}
		if scratch.legacyObjIdx == nil {
			scratch.legacyObjIdx = make(map[tcommon.Address]*dirtyStoragePhysicalIndex, 4)
		}
		scratch.legacyIndexes[addr] = idx.legacyByRow
		scratch.legacyObjIdx[addr] = idx
		return idx.legacyByRow, nil
	}
	for _, id := range scratch.storageKeys {
		if _, err := ensureLegacyIndex(id.addr); err != nil {
			return nil, err
		}
	}
	for _, pk := range scratch.extraStorageRows {
		if _, err := ensureLegacyIndex(pk.addr); err != nil {
			return nil, err
		}
	}
	for addr := range scratch.layoutChangedAddrs {
		if _, err := ensureLegacyIndex(addr); err != nil {
			return nil, err
		}
	}
	for _, rec := range scratch.overlayClears {
		if _, err := ensureLegacyIndex(rec.addr); err != nil {
			return nil, err
		}
	}
	if len(scratch.kvList) > 0 {
		for i := range scratch.kvList {
			if scratch.kvList[i].domain == kvdomains.ContractStorage && len(scratch.kvList[i].keyStr) == tcommon.HashLength {
				if _, err := ensureLegacyIndex(scratch.kvList[i].addr); err != nil {
					return nil, err
				}
			}
		}
	} else {
		for _, id := range scratch.kvKeys {
			touch := scratch.kvs[id]
			if touch.domain == kvdomains.ContractStorage && len(touch.keyStr) == tcommon.HashLength {
				if _, err := ensureLegacyIndex(touch.addr); err != nil {
					return nil, err
				}
			}
		}
	}

	// R8-P1-02 / R8-P2-07 / R8-P3-01: For addresses with overlay clears or
	// contract-metadata layout changes in this collection range, resolve
	// exact tx-entry physical row winners once across BOTH surviving
	// entry-dirty slots and prior-dirty cleared slots, and detect unflushed
	// layout relocations without relying on flushedStorageSlots.
	if len(scratch.overlayClears) > 0 || len(scratch.layoutChangedAddrs) > 0 {
		entryLayouts := make(map[tcommon.Address]storageLayoutSnapshot, len(scratch.layoutChangedAddrs))
		resolveTxEntryLayout := func(addr tcommon.Address, obj *stateObject, exitLayout storageLayoutSnapshot) (storageLayoutSnapshot, error) {
			if cached, ok := entryLayouts[addr]; ok {
				return cached, nil
			}
			metaTouch, hasMeta := findKVDomainTouch(scratch, addr, contractMetaCompositeKey)
			if !hasMeta {
				entryLayouts[addr] = exitLayout
				return exitLayout, nil
			}
			var (
				prevBytes []byte
				prevExist bool
			)
			if flushed, hasFlushed := s.effectiveFlushedPhysicalKV(ov, flushedPhysicalKVKey{
				addr:   addr,
				gen:    obj.accountKVGeneration,
				domain: kvdomains.ContractMetadata,
				key:    string(contractMetaKVKey),
			}); hasFlushed {
				prevExist = flushed.curExists
				prevBytes = flushed.curVal
			} else if metaTouch.prevLoaded {
				prevExist = metaTouch.prevExist
				prevBytes = metaTouch.prev
			} else if !hasFreshAccountKVGeneration(obj) {
				var err error
				prevBytes, prevExist, err = s.readAccountKVLatest(addr, obj.accountKVGeneration, kvdomains.ContractMetadata, contractMetaKVKey)
				if err != nil {
					s.recordStateError(fmt.Sprintf("read entry contract metadata %s", addr.Hex()), err)
					return storageLayoutSnapshot{}, err
				}
			}
			var layout storageLayoutSnapshot
			if !prevExist || len(prevBytes) == 0 {
				addrHash := javaStorageAddressHash(addr, nil)
				copy(layout.prefix[:], addrHash[:storageKeyPrefixBytes])
			} else {
				var sc contractpb.SmartContract
				if err := statecodec.Unmarshal(prevBytes, &sc); err != nil {
					s.recordStateError(fmt.Sprintf("decode entry contract metadata %s", addr.Hex()), err)
					return storageLayoutSnapshot{}, err
				}
				if info, okInfo := contractStorageLayoutFromProto(addr, &sc); okInfo {
					layout = storageLayoutSnapshot{prefix: info.prefix, hashSlot: info.hashSlot}
				} else {
					addrHash := javaStorageAddressHash(addr, nil)
					copy(layout.prefix[:], addrHash[:storageKeyPrefixBytes])
				}
			}
			entryLayouts[addr] = layout
			return layout, nil
		}
		updateEntryWinner := func(pk storagePhysicalKey, cand storagePhysicalEntryWinner) {
			if entryWinners == nil {
				entryWinners = make(map[storagePhysicalKey]storagePhysicalEntryWinner, 4)
			}
			if existing, ok := entryWinners[pk]; !ok || bytes.Compare(cand.slot[:], existing.slot[:]) > 0 {
				entryWinners[pk] = cand
			}
		}
		evaluateSurvivingSlotEntry := func(addr tcommon.Address, obj *stateObject, exitLayout, entryLayout storageLayoutSnapshot, sl tcommon.Hash) {
			exitRow := storageRowKeyWithLayout(sl, exitLayout.prefix, exitLayout.hashSlot)
			st, touched := lookupScratchStorage(scratch, storageDomainTouchKey{addr: addr, slot: sl})
			if touched && !st.prevDirty {
				return
			}
			var entryRow tcommon.Hash
			if flushedRow, ok := s.effectiveFlushedStorageSlot(ov, flushedStorageSlotKey{addr: addr, gen: obj.accountKVGeneration, slot: sl}); ok {
				entryRow = flushedRow
			} else {
				// R9-P2-08 / R10-P2-07: Without an authoritative flushed or
				// independently collected slot mapping, derive the tx-entry
				// row from the actual tx-entry layout rather than a stale
				// first-write row.
				entryRow = storageRowKeyWithLayout(sl, entryLayout.prefix, entryLayout.hashSlot)
			}
			var cand storagePhysicalEntryWinner
			if !touched {
				v := obj.storage[sl].value
				cand = storagePhysicalEntryWinner{
					slot:      sl,
					prevExist: v != (tcommon.Hash{}),
					prevHash:  v,
				}
			} else {
				cand = storagePhysicalEntryWinner{
					slot:         sl,
					prevExist:    st.prevExist,
					prevHash:     st.prev,
					prevRaw:      st.prevRaw,
					usePrevRaw:   st.usePrevRaw,
					needDiskPrev: st.usePrevRaw && st.needDurablePrevRaw,
				}
			}
			entryPK := storagePhysicalKey{addr: addr, rowKey: entryRow}
			updateEntryWinner(entryPK, cand)
			if entryRow != exitRow {
				if relocatedSlots == nil {
					relocatedSlots = make(map[storageDomainTouchKey]struct{}, 4)
				}
				relocatedSlots[storageDomainTouchKey{addr: addr, slot: sl}] = struct{}{}
				scratch.extraStorageRows = append(scratch.extraStorageRows,
					entryPK,
					storagePhysicalKey{addr: addr, rowKey: exitRow},
				)
			}
		}
		for addr := range scratch.layoutChangedAddrs {
			obj := s.stateObjects[addr]
			if obj == nil || obj.deleted || obj.selfDestructed || len(obj.dirtyStorage) == 0 {
				continue
			}
			exitLayout, err := resolveExitLayout(addr, obj)
			if err != nil {
				return nil, err
			}
			entryLayout, err := resolveTxEntryLayout(addr, obj, exitLayout)
			if err != nil {
				return nil, err
			}
			for sl := range obj.dirtyStorage {
				s.changeSet.dirtyStorageScanVisits++
				evaluateSurvivingSlotEntry(addr, obj, exitLayout, entryLayout, sl)
			}
		}
		if len(scratch.overlayClears) > 0 {
			seenCleared := make(map[storageDomainTouchKey]struct{}, len(scratch.overlayClears))
			var seenUnchangedRows map[storagePhysicalKey]struct{}
			inspectUnchangedSurvivingRow := func(addr tcommon.Address, obj *stateObject, exitLayout storageLayoutSnapshot, rowKey tcommon.Hash) {
				if len(obj.dirtyStorage) == 0 {
					return
				}
				pk := storagePhysicalKey{addr: addr, rowKey: rowKey}
				if seenUnchangedRows == nil {
					seenUnchangedRows = make(map[storagePhysicalKey]struct{}, len(scratch.overlayClears))
				}
				if _, done := seenUnchangedRows[pk]; done {
					return
				}
				seenUnchangedRows[pk] = struct{}{}
				// R19-P3-04: When an authoritative flushed/overlay entry already
				// exists for this physical row, storageRowJournalDomainChange and
				// kvJournalDomainChange consume it directly and ignore entryWinners;
				// skip scanning colliding V0 alias buckets on every individual clear.
				if _, hasFlushed := s.effectiveFlushedPhysicalKV(ov, flushedPhysicalKVKey{
					addr:   addr,
					gen:    obj.accountKVGeneration,
					domain: kvdomains.ContractStorage,
					key:    borrowedBytesString(rowKey[:]),
				}); hasFlushed {
					return
				}
				for sl := range scratch.legacyIndexes[addr][rowKey] {
					s.changeSet.v0AliasVisits++
					evaluateSurvivingSlotEntry(addr, obj, exitLayout, exitLayout, sl)
				}
			}
			for _, rec := range scratch.overlayClears {
				sk := storageDomainTouchKey{addr: rec.addr, slot: rec.slot}
				if _, dup := seenCleared[sk]; dup {
					continue
				}
				seenCleared[sk] = struct{}{}
				obj := s.stateObjects[rec.addr]
				if obj == nil || obj.deleted || obj.selfDestructed {
					continue
				}
				if len(obj.dirtyStorage) > 0 {
					scratch.extraStorageRows = append(scratch.extraStorageRows, storagePhysicalKey{addr: rec.addr, rowKey: rec.rowKey})
				}
				exitLayout, err := resolveExitLayout(rec.addr, obj)
				if err != nil {
					return nil, err
				}
				_, layoutChanged := scratch.layoutChangedAddrs[rec.addr]
				if !layoutChanged {
					// R18-P3-03: When the layout is unchanged, only surviving
					// aliases on the cleared physical row(s) can compete for
					// entryWinners, avoiding an O(N) dirtyStorage scan per flush.
					inspectUnchangedSurvivingRow(rec.addr, obj, exitLayout, rec.rowKey)
				}
				priorAtTxStart := !rec.sameTxBeforeClear || rec.prevTouch.prevDirty
				if !priorAtTxStart {
					continue
				}
				var entryRow tcommon.Hash
				if flushedRow, ok := s.effectiveFlushedStorageSlot(ov, flushedStorageSlotKey{addr: rec.addr, gen: obj.accountKVGeneration, slot: rec.slot}); ok {
					entryRow = flushedRow
				} else if layoutChanged {
					entryLayout, err := resolveTxEntryLayout(rec.addr, obj, exitLayout)
					if err != nil {
						return nil, err
					}
					entryRow = storageRowKeyWithLayout(rec.slot, entryLayout.prefix, entryLayout.hashSlot)
				} else {
					// R9-P2-08 / R10-P2-07: Layout did not change within this
					// collected range; derive the tx-entry row from the active
					// exitLayout rather than a stale pre-relocation mapping.
					entryRow = storageRowKeyWithLayout(rec.slot, exitLayout.prefix, exitLayout.hashSlot)
				}
				if !layoutChanged && entryRow != rec.rowKey {
					inspectUnchangedSurvivingRow(rec.addr, obj, exitLayout, entryRow)
				}
				var cand storagePhysicalEntryWinner
				if rec.sameTxBeforeClear {
					st := rec.prevTouch
					cand = storagePhysicalEntryWinner{
						slot:         rec.slot,
						prevExist:    st.prevExist,
						prevHash:     st.prev,
						prevRaw:      st.prevRaw,
						usePrevRaw:   st.usePrevRaw,
						needDiskPrev: st.usePrevRaw && st.needDurablePrevRaw,
					}
				} else {
					cand = storagePhysicalEntryWinner{
						slot:      rec.slot,
						prevExist: rec.hadLogical && rec.prevLogical != (tcommon.Hash{}),
						prevHash:  rec.prevLogical,
					}
				}
				entryPK := storagePhysicalKey{addr: rec.addr, rowKey: entryRow}
				updateEntryWinner(entryPK, cand)
				scratch.extraStorageRows = append(scratch.extraStorageRows, entryPK)
			}
		}
	}

	// R5-P1-02 / R11-P2-04 / R18-P3-03: Scan all effective flushed storage slots
	// ONLY for addresses whose contract-metadata layout changed. For individual
	// cleared slots on unchanged-layout addresses, resolve each cleared slot in
	// O(1) via effectiveFlushedStorageSlot so N individual clear flushes stay O(N).
	if s.hasAnyEffectiveFlushedStorageSlots(ov) && (len(scratch.layoutChangedAddrs) > 0 || len(scratch.clearedStorageSlots) > 0) {
		for addr := range scratch.layoutChangedAddrs {
			obj := s.stateObjects[addr]
			if obj == nil || obj.deleted || obj.selfDestructed {
				continue
			}
			ag := flushedAddrGenKey{addr: addr, gen: obj.accountKVGeneration}
			if err := s.forEachEffectiveFlushedStorageSlotInAddrGen(ov, ag, func(sk flushedStorageSlotKey, oldRow tcommon.Hash) error {
				if _, stillDirty := obj.dirtyStorage[sk.slot]; !stillDirty {
					scratch.extraStorageRows = append(scratch.extraStorageRows, storagePhysicalKey{addr: sk.addr, rowKey: oldRow})
					return nil
				}
				exitLayout, err := resolveExitLayout(sk.addr, obj)
				if err != nil {
					return err
				}
				newRow := storageRowKeyWithLayout(sk.slot, exitLayout.prefix, exitLayout.hashSlot)
				if newRow != oldRow {
					scratch.extraStorageRows = append(scratch.extraStorageRows,
						storagePhysicalKey{addr: sk.addr, rowKey: oldRow},
						storagePhysicalKey{addr: sk.addr, rowKey: newRow},
					)
					if relocatedSlots == nil {
						relocatedSlots = make(map[storageDomainTouchKey]struct{}, 4)
					}
					relocatedSlots[storageDomainTouchKey{addr: sk.addr, slot: sk.slot}] = struct{}{}
				}
				return nil
			}); err != nil {
				return nil, err
			}
		}
		for _, cs := range scratch.clearedStorageSlots {
			if _, layoutChanged := scratch.layoutChangedAddrs[cs.addr]; layoutChanged {
				continue
			}
			obj := s.stateObjects[cs.addr]
			if obj == nil || obj.deleted || obj.selfDestructed {
				continue
			}
			if _, stillDirty := obj.dirtyStorage[cs.slot]; stillDirty {
				continue
			}
			sk := flushedStorageSlotKey{addr: cs.addr, gen: obj.accountKVGeneration, slot: cs.slot}
			if oldRow, ok := s.effectiveFlushedStorageSlot(ov, sk); ok {
				scratch.extraStorageRows = append(scratch.extraStorageRows, storagePhysicalKey{addr: cs.addr, rowKey: oldRow})
			}
		}
	}

	if len(scratch.kvList) > 0 {
		if len(scratch.kvList) > 1 {
			slices.SortFunc(scratch.kvList, func(a, b kvDomainJournalTouch) int {
				if c := bytes.Compare(a.addr[:], b.addr[:]); c != 0 {
					return c
				}
				return cmp.Compare(a.mapKey, b.mapKey)
			})
		}
		for i := range scratch.kvList {
			change, err := s.kvJournalDomainChange(scratch, scratch.kvList[i], scratch.legacyIndexes, entryWinners)
			if err != nil {
				return nil, err
			}
			if change != nil {
				s.recordPendingFlushedKVChange(change)
				dst = append(dst, s.prepareJournalDomainChange(change))
			}
		}
		// Keep scratch.kvList intact until emitStorageDomainChanges finishes
		// consulting findKVDomainTouch (R5-P2-01); resetDomainChangeCollectScratch
		// clears it on return.
	} else if len(scratch.kvKeys) > 0 {
		if len(scratch.kvKeys) > 1 {
			slices.SortFunc(scratch.kvKeys, func(a, b kvDomainTouchKey) int {
				if c := bytes.Compare(a.addr[:], b.addr[:]); c != 0 {
					return c
				}
				return cmp.Compare(a.mapKey, b.mapKey)
			})
		}
		for _, id := range scratch.kvKeys {
			change, err := s.kvJournalDomainChange(scratch, scratch.kvs[id], scratch.legacyIndexes, entryWinners)
			if err != nil {
				return nil, err
			}
			if change != nil {
				s.recordPendingFlushedKVChange(change)
				dst = append(dst, s.prepareJournalDomainChange(change))
			}
		}
	}

	// Track cleared slots removed from obj.dirtyStorage so finishDomainChangeFlush
	// drops them from flushedStorageSlots.
	for _, cs := range scratch.clearedStorageSlots {
		obj := s.stateObjects[cs.addr]
		if obj == nil || obj.deleted || obj.selfDestructed {
			continue
		}
		if _, stillDirty := obj.dirtyStorage[cs.slot]; !stillDirty {
			s.changeSet.pendingFlushedSlots = append(s.changeSet.pendingFlushedSlots, pendingFlushedStorageSlot{
				key:    flushedStorageSlotKey{addr: cs.addr, gen: obj.accountKVGeneration, slot: cs.slot},
				remove: true,
			})
		}
	}

	if len(scratch.storageKeys) == 0 && len(scratch.extraStorageRows) == 0 {
		if hook := emitDomainChangeScratchExitHook.Load(); hook != nil && *hook != nil {
			(*hook)(s)
		}
		return dst, nil
	}
	if len(scratch.storageKeys) > 1 {
		slices.SortFunc(scratch.storageKeys, func(a, b storageDomainTouchKey) int {
			if c := bytes.Compare(a.addr[:], b.addr[:]); c != 0 {
				return c
			}
			return bytes.Compare(a.slot[:], b.slot[:])
		})
	}
	if len(scratch.extraStorageRows) > 1 {
		slices.SortFunc(scratch.extraStorageRows, func(a, b storagePhysicalKey) int {
			if c := bytes.Compare(a.addr[:], b.addr[:]); c != 0 {
				return c
			}
			return bytes.Compare(a.rowKey[:], b.rowKey[:])
		})
	}

	var (
		singleTouchedPK    storagePhysicalKey
		singleTouchedSlot  tcommon.Hash
		hasSingleTouchedPK bool
		touchedMulti       map[storagePhysicalKey][]tcommon.Hash
	)
	if len(scratch.storageKeys) == 1 {
		id := scratch.storageKeys[0]
		if obj := s.stateObjects[id.addr]; obj != nil && !obj.deleted && !obj.selfDestructed {
			if _, dirty := obj.dirtyStorage[id.slot]; dirty {
				exitLayout, err := resolveExitLayout(id.addr, obj)
				if err != nil {
					return nil, err
				}
				singleTouchedPK = storagePhysicalKey{
					addr:   id.addr,
					rowKey: storageRowKeyWithLayout(id.slot, exitLayout.prefix, exitLayout.hashSlot),
				}
				singleTouchedSlot = id.slot
				hasSingleTouchedPK = true
			}
		}
	} else if len(scratch.storageKeys) > 1 {
		if scratch.touchedSingle == nil {
			scratch.touchedSingle = make(map[storagePhysicalKey]tcommon.Hash, len(scratch.storageKeys))
		}
		if cap(scratch.storageExitRows) < len(scratch.storageKeys) {
			scratch.storageExitRows = make([]cachedStorageExitRow, len(scratch.storageKeys))
		} else {
			scratch.storageExitRows = scratch.storageExitRows[:len(scratch.storageKeys)]
			clear(scratch.storageExitRows)
		}
		for i, id := range scratch.storageKeys {
			obj := s.stateObjects[id.addr]
			if obj == nil || obj.deleted || obj.selfDestructed {
				continue
			}
			if _, dirty := obj.dirtyStorage[id.slot]; !dirty {
				continue
			}
			exitLayout, err := resolveExitLayout(id.addr, obj)
			if err != nil {
				return nil, err
			}
			rowHash := storageRowKeyWithLayout(id.slot, exitLayout.prefix, exitLayout.hashSlot)
			scratch.storageExitRows[i] = cachedStorageExitRow{rowHash: rowHash, valid: true}
			pk := storagePhysicalKey{addr: id.addr, rowKey: rowHash}
			if touchedMulti != nil {
				if existing, isMulti := touchedMulti[pk]; isMulti {
					touchedMulti[pk] = append(existing, id.slot)
					continue
				}
			}
			if prevSlot, dup := scratch.touchedSingle[pk]; dup {
				if touchedMulti == nil {
					touchedMulti = make(map[storagePhysicalKey][]tcommon.Hash, 2)
				}
				touchedMulti[pk] = []tcommon.Hash{prevSlot, id.slot}
			} else {
				scratch.touchedSingle[pk] = id.slot
			}
		}
	}

	totalStorageCandidates := len(scratch.storageKeys) + len(scratch.extraStorageRows)
	useSeenPhysical := totalStorageCandidates > 1
	if useSeenPhysical && scratch.seenPhysical == nil {
		scratch.seenPhysical = make(map[storagePhysicalKey]struct{}, totalStorageCandidates)
	}
	var singleSlotBuf [1]tcommon.Hash
	emitPhysicalRow := func(addr tcommon.Address, rowHash tcommon.Hash, firstTouch *storageDomainJournalTouch) error {
		obj := s.stateObjects[addr]
		if obj == nil || obj.deleted || obj.selfDestructed {
			return nil
		}
		pk := storagePhysicalKey{addr: addr, rowKey: rowHash}
		if useSeenPhysical {
			if _, dup := scratch.seenPhysical[pk]; dup {
				return nil
			}
			scratch.seenPhysical[pk] = struct{}{}
		}
		idx := scratch.legacyObjIdx[addr]
		var bucket map[tcommon.Hash]struct{}
		if idx != nil && idx.legacyByRow != nil {
			bucket = idx.legacyByRow[rowHash]
		}
		_, layoutChanged := scratch.layoutChangedAddrs[addr]
		var touchedSlots []tcommon.Hash
		if hasSingleTouchedPK {
			if pk == singleTouchedPK {
				singleSlotBuf[0] = singleTouchedSlot
				touchedSlots = singleSlotBuf[:]
			}
		} else if len(touchedMulti) > 0 {
			if multi, ok := touchedMulti[pk]; ok {
				touchedSlots = multi
			} else if single, ok := scratch.touchedSingle[pk]; ok {
				singleSlotBuf[0] = single
				touchedSlots = singleSlotBuf[:]
			}
		} else if len(scratch.touchedSingle) > 0 {
			if single, ok := scratch.touchedSingle[pk]; ok {
				singleSlotBuf[0] = single
				touchedSlots = singleSlotBuf[:]
			}
		}
		change, err := s.storageRowJournalDomainChange(scratch, obj, addr, rowHash, idx, bucket, layoutChanged, touchedSlots, firstTouch, relocatedSlots, entryWinners)
		if err != nil {
			return err
		}
		if change != nil {
			s.recordPendingFlushedKVChange(change)
			dst = append(dst, s.prepareJournalDomainChange(change))
		}
		return nil
	}
	if len(scratch.storageKeys) == 1 {
		if hasSingleTouchedPK {
			touch, _ := lookupScratchStorage(scratch, scratch.storageKeys[0])
			if err := emitPhysicalRow(singleTouchedPK.addr, singleTouchedPK.rowKey, &touch); err != nil {
				return nil, err
			}
		}
	} else {
		for i, id := range scratch.storageKeys {
			cached := scratch.storageExitRows[i]
			if !cached.valid {
				continue
			}
			touch, _ := lookupScratchStorage(scratch, id)
			if err := emitPhysicalRow(id.addr, cached.rowHash, &touch); err != nil {
				return nil, err
			}
		}
	}
	for _, pk := range scratch.extraStorageRows {
		if err := emitPhysicalRow(pk.addr, pk.rowKey, nil); err != nil {
			return nil, err
		}
	}
	if hook := emitDomainChangeScratchExitHook.Load(); hook != nil && *hook != nil {
		(*hook)(s)
	}
	return dst, nil
}

func (s *StateDB) accountJournalDomainChange(touch accountDomainJournalTouch) (*rawdb.StateDomainChange, uint64, bool, error) {
	obj := touch.obj
	if obj == nil {
		obj = s.stateObjects[touch.addr]
	}
	arena := s.changeSet.ensureArena()
	next, nextExist, rewindStart, rewindable, err := arena.appendAccountLatest(obj, true)
	if err != nil {
		return nil, 0, false, err
	}
	if s.domainCaptureSinglePassActive && !s.changeSet.inPreview {
		s.changeSet.pendingSinglePassAccountHashes = append(s.changeSet.pendingSinglePassAccountHashes, pendingSinglePassAccountHash{
			addr:  touch.addr,
			state: singlePassAccountLatestHash(nextExist, next),
		})
	}
	if touch.prevExist == nextExist && (!nextExist || bytes.Equal(touch.prev, next)) {
		arena.rewindByteSlab(rewindStart, rewindable)
		return nil, 0, false, nil
	}
	prev := arena.copyBytes(touch.prev)
	change := arena.allocChange()
	*change = rawdb.StateDomainChange{
		FlatDomain: rawdb.StateFlatDomainAccountLatest,
		Owner:      touch.addr,
		PrevExists: touch.prevExist,
		Prev:       prev,
		NextExists: nextExist,
		Next:       next,
	}
	if nextExist && obj != nil {
		return change, obj.accountKVGeneration, true, nil
	}
	return change, 0, false, nil
}

func (s *StateDB) generationJournalDomainChange(ov *domainChangeCollectedOverlay, touch generationDomainJournalTouch) (*rawdb.StateDomainChange, error) {
	obj := s.stateObjects[touch.addr]
	if obj == nil {
		return nil, nil
	}
	prevExist := touch.prevExist
	prevGen := touch.prev
	if flushed, hasFlushed := s.effectiveFlushedKVGeneration(ov, touch.addr); hasFlushed {
		prevExist = flushed.curExists
		prevGen = flushed.curGen
	}
	if prevExist && prevGen == obj.accountKVGeneration {
		return nil, nil
	}
	arena := s.changeSet.ensureArena()
	next := arena.encodeUint64(obj.accountKVGeneration)
	var prev []byte
	if prevExist {
		prev = arena.encodeUint64(prevGen)
	}
	change := arena.allocChange()
	*change = rawdb.StateDomainChange{
		FlatDomain: rawdb.StateFlatDomainKVGeneration,
		Owner:      touch.addr,
		PrevExists: prevExist,
		Prev:       prev,
		NextExists: true,
		Next:       next,
	}
	s.recordPendingFlushedGen(pendingFlushedKVGen{
		addr:       touch.addr,
		prevExists: prevExist,
		prevGen:    prevGen,
		nextExists: true,
		nextGen:    obj.accountKVGeneration,
	})
	return change, nil
}

func (s *StateDB) kvJournalDomainChange(scratch *domainChangeCollectScratch, touch kvDomainJournalTouch, legacyIndexes map[tcommon.Address]map[tcommon.Hash]map[tcommon.Hash]struct{}, entryWinners map[storagePhysicalKey]storagePhysicalEntryWinner) (*rawdb.StateDomainChange, error) {
	obj := touch.obj
	if obj == nil {
		obj = s.stateObjects[touch.addr]
	}
	if obj == nil {
		return nil, nil
	}
	var (
		storagePK    storagePhysicalKey
		hasStoragePK bool
	)
	// If a logical dirtyStorage entry currently maps to this 32-byte legacy row,
	// storageRowJournalDomainChange owns the authoritative post-image for the tx.
	if touch.domain == kvdomains.ContractStorage && len(touch.keyStr) == tcommon.HashLength {
		var rowHash tcommon.Hash
		copy(rowHash[:], touch.keyStr)
		storagePK = storagePhysicalKey{addr: touch.addr, rowKey: rowHash}
		hasStoragePK = true
		if len(obj.dirtyStorage) > 0 && len(legacyIndexes[touch.addr][rowHash]) > 0 {
			return nil, nil
		}
	}
	entry, ok := obj.kvDirty[touch.mapKey]
	var (
		nextExist bool
		next      []byte
	)
	if !ok {
		if !touch.allowMissingDirty {
			return nil, nil
		}
		if obj.deleted || obj.selfDestructed {
			return nil, nil
		}
		if !hasFreshAccountKVGeneration(obj) {
			var err error
			next, nextExist, err = s.readAccountKVLatest(touch.addr, obj.accountKVGeneration, touch.domain, ownedStringBytes(touch.keyStr))
			if err != nil {
				return nil, err
			}
		}
	} else {
		if (obj.deleted || obj.selfDestructed) && !persistsDirtyKVOnAccountDelete(touch.domain, touch.keyStr, entry) {
			return nil, nil
		}
		nextExist = !entry.deleted
		next = entry.val
	}
	prev := touch.prev
	prevExist := touch.prevExist
	prevOwned := false
	if flushed, hasFlushed := s.effectiveFlushedPhysicalKV(scratch.overlay, flushedPhysicalKVKey{
		addr:   touch.addr,
		gen:    obj.accountKVGeneration,
		domain: touch.domain,
		key:    touch.keyStr,
	}); hasFlushed {
		prevExist = flushed.curExists
		prev = flushed.curVal
	} else if hasStoragePK && entryWinners != nil {
		if winner, hasWinner := entryWinners[storagePK]; hasWinner {
			if winner.needDiskPrev {
				if hasFreshAccountKVGeneration(obj) {
					recordFreshAccountKVPreimageReadAvoided()
					prev = nil
					prevExist = false
				} else {
					var err error
					prev, prevExist, err = s.readAccountKVLatest(touch.addr, obj.accountKVGeneration, touch.domain, ownedStringBytes(touch.keyStr))
					if err != nil {
						return nil, err
					}
					prevOwned = true
				}
			} else if winner.usePrevRaw {
				prevExist = winner.prevExist
				prev = winner.prevRaw
			} else {
				prevExist = winner.prevExist
				if prevExist {
					prevCopy := winner.prevHash
					prev = prevCopy[:]
				} else {
					prev = nil
				}
			}
		} else if !touch.prevLoaded {
			if hasFreshAccountKVGeneration(obj) {
				recordFreshAccountKVPreimageReadAvoided()
				prev = nil
				prevExist = false
			} else {
				var err error
				prev, prevExist, err = s.readAccountKVLatest(touch.addr, obj.accountKVGeneration, touch.domain, ownedStringBytes(touch.keyStr))
				if err != nil {
					return nil, err
				}
				prevOwned = true
			}
		}
	} else if !touch.prevLoaded {
		if hasFreshAccountKVGeneration(obj) {
			recordFreshAccountKVPreimageReadAvoided()
			prev = nil
			prevExist = false
		} else {
			var err error
			prev, prevExist, err = s.readAccountKVLatest(touch.addr, obj.accountKVGeneration, touch.domain, ownedStringBytes(touch.keyStr))
			if err != nil {
				return nil, err
			}
			prevOwned = true
		}
	}
	if prevExist == nextExist && (!nextExist || bytes.Equal(prev, next)) {
		return nil, nil
	}
	arena := s.changeSet.ensureArena()
	key := arena.copyStringBytes(touch.keyStr)
	if !prevOwned && len(prev) > 0 {
		prev = arena.copyBytes(prev)
	}
	var nextCopy []byte
	if nextExist {
		nextCopy = arena.copyBytes(next)
	}
	change := arena.allocChange()
	*change = rawdb.StateDomainChange{
		FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner:      touch.addr,
		Generation: obj.accountKVGeneration,
		Domain:     touch.domain,
		Key:        key,
		PrevExists: prevExist,
		Prev:       prev,
		NextExists: nextExist,
		Next:       nextCopy,
	}
	return change, nil
}

func (s *StateDB) storageRowJournalDomainChange(
	scratch *domainChangeCollectScratch,
	obj *stateObject,
	addr tcommon.Address,
	rowHash tcommon.Hash,
	idx *dirtyStoragePhysicalIndex,
	bucket map[tcommon.Hash]struct{},
	layoutChanged bool,
	touchedRowSlots []tcommon.Hash,
	firstTouch *storageDomainJournalTouch,
	relocatedSlots map[storageDomainTouchKey]struct{},
	entryWinners map[storagePhysicalKey]storagePhysicalEntryWinner,
) (*rawdb.StateDomainChange, error) {
	loadDurableFromDisk := func() (bool, []byte, bool, error) {
		if hasFreshAccountKVGeneration(obj) {
			recordFreshAccountKVPreimageReadAvoided()
			return false, nil, false, nil
		}
		raw, exists, err := s.readAccountKVLatest(addr, obj.accountKVGeneration, kvdomains.ContractStorage, rowHash[:])
		if err != nil {
			return false, nil, false, err
		}
		return exists, raw, true, nil
	}
	loadUnderlyingKVOrDisk := func() (bool, []byte, bool, error) {
		if len(obj.kvDirty) > 0 {
			if entry, ok := lookupKVEntry(obj.kvDirty, kvdomains.ContractStorage, rowHash[:]); ok {
				if entry.deleted {
					return false, nil, false, nil
				}
				return true, entry.val, false, nil
			}
		}
		return loadDurableFromDisk()
	}
	var prevHashBuf tcommon.Hash
	resolveTouchPrev := func(touch storageDomainJournalTouch) (bool, []byte, bool, error) {
		if touch.usePrevRaw {
			if touch.needDurablePrevRaw {
				return loadUnderlyingKVOrDisk()
			}
			if touch.prevExist {
				return true, touch.prevRaw, false, nil
			}
			return false, nil, false, nil
		}
		if touch.prevExist {
			prevHashBuf = touch.prev
			return true, prevHashBuf[:], false, nil
		}
		return false, nil, false, nil
	}
	resolveWinnerPrev := func(winner storagePhysicalEntryWinner) (bool, []byte, bool, error) {
		if winner.needDiskPrev {
			return loadUnderlyingKVOrDisk()
		}
		if winner.usePrevRaw {
			if winner.prevExist {
				return true, winner.prevRaw, false, nil
			}
			return false, nil, false, nil
		}
		if winner.prevExist {
			prevHashBuf = winner.prevHash
			return true, prevHashBuf[:], false, nil
		}
		return false, nil, false, nil
	}

	fk := flushedPhysicalKVKey{
		addr:   addr,
		gen:    obj.accountKVGeneration,
		domain: kvdomains.ContractStorage,
		key:    borrowedBytesString(rowHash[:]),
	}
	flushed, hasFlushed := s.effectiveFlushedPhysicalKV(scratch.overlay, fk)
	kvTouch, hadKV := findKVDomainTouchByHash(scratch, addr, kvdomains.ContractStorage, rowHash)
	pk := storagePhysicalKey{addr: addr, rowKey: rowHash}
	winner, hasEntryWinner := entryWinners[pk]

	var (
		nextExist bool
		nextBytes []byte
		prevExist bool
		prevBytes []byte
		prevOwned bool
		err       error
	)

	if len(bucket) == 0 {
		// Vacated physical row (e.g., cross-tx layout transition moved all
		// dirtyStorage slots off rowHash, or overlay-clear vacated it).
		// If kvJournalDomainChange already processed this row (hadKV), skip.
		if hadKV {
			return nil, nil
		}
		if hasFlushed {
			prevExist = flushed.curExists
			prevBytes = flushed.curVal
		} else if hasEntryWinner {
			prevExist, prevBytes, prevOwned, err = resolveWinnerPrev(winner)
			if err != nil {
				return nil, err
			}
		} else {
			return nil, nil
		}
		nextExist, nextBytes, _, err = loadUnderlyingKVOrDisk()
		if err != nil {
			return nil, err
		}
	} else {
		// Under V0 storage, Commit stages dirtyStorage slots in ascending
		// logical slot order, so the lexicographically largest logical slot
		// in bucket determines the physical row at transaction exit. Using
		// idx.maxLegacySlot avoids O(B log B) copying/sorting and O(B)
		// unchanged pendingFlushedSlots restaging on every clear flush (R19-P3-04).
		exitSlot, _ := idx.maxLegacySlot(rowHash, &s.changeSet.v0AliasVisits)
		if layoutChanged || !hasFlushed {
			for sl := range bucket {
				s.changeSet.v0AliasVisits++
				s.changeSet.pendingSlotRestages++
				s.changeSet.pendingFlushedSlots = append(s.changeSet.pendingFlushedSlots, pendingFlushedStorageSlot{
					key:    flushedStorageSlotKey{addr: addr, gen: obj.accountKVGeneration, slot: sl},
					rowKey: rowHash,
				})
			}
		} else {
			exitStaged := false
			for _, sl := range touchedRowSlots {
				if _, alive := bucket[sl]; !alive {
					continue
				}
				if sl == exitSlot {
					exitStaged = true
				}
				s.changeSet.pendingSlotRestages++
				s.changeSet.pendingFlushedSlots = append(s.changeSet.pendingFlushedSlots, pendingFlushedStorageSlot{
					key:    flushedStorageSlotKey{addr: addr, gen: obj.accountKVGeneration, slot: sl},
					rowKey: rowHash,
				})
			}
			if !exitStaged {
				if oldRow, ok := s.effectiveFlushedStorageSlot(scratch.overlay, flushedStorageSlotKey{addr: addr, gen: obj.accountKVGeneration, slot: exitSlot}); !ok || oldRow != rowHash {
					s.changeSet.pendingSlotRestages++
					s.changeSet.pendingFlushedSlots = append(s.changeSet.pendingFlushedSlots, pendingFlushedStorageSlot{
						key:    flushedStorageSlotKey{addr: addr, gen: obj.accountKVGeneration, slot: exitSlot},
						rowKey: rowHash,
					})
				}
			}
		}
		value := obj.storage[exitSlot].value
		nextExist = value != (tcommon.Hash{})
		if nextExist {
			nextBytes = value[:]
		}

		if hasFlushed {
			// Authoritative tx-entry state from the most recent flushed tx in
			// this block (covers cross-tx SetState, V0 aliases, SetAccountKV,
			// opt(K2) clear, and layout transitions uniformly).
			prevExist = flushed.curExists
			prevBytes = flushed.curVal
		} else if hasEntryWinner {
			prevExist, prevBytes, prevOwned, err = resolveWinnerPrev(winner)
		} else if hadKV {
			if kvTouch.prevLoaded {
				prevExist = kvTouch.prevExist
				prevBytes = kvTouch.prev
			} else {
				prevExist, prevBytes, prevOwned, err = loadDurableFromDisk()
			}
		} else {
			var aliasStack [4]tcommon.Hash
			var aliases []tcommon.Hash
			if len(bucket) <= len(aliasStack) {
				aliases = aliasStack[:0]
			} else {
				aliases = make([]tcommon.Hash, 0, len(bucket))
			}
			for sl := range bucket {
				s.changeSet.v0AliasVisits++
				aliases = append(aliases, sl)
			}
			if len(aliases) > 1 {
				slices.SortFunc(aliases, func(a, b tcommon.Hash) int {
					return bytes.Compare(a[:], b[:])
				})
			}
			isRelocated := func(sl tcommon.Hash) bool {
				if relocatedSlots == nil {
					return false
				}
				_, ok := relocatedSlots[storageDomainTouchKey{addr: addr, slot: sl}]
				return ok
			}
			// Check for an un-flushed prior dirty alias (synthetic callers that
			// collect multiple txs without calling FlushDomainChangesSince).
			foundEntry := false
			for i := len(aliases) - 1; i >= 0; i-- {
				sl := aliases[i]
				if isRelocated(sl) {
					continue
				}
				st, touched := lookupScratchStorage(scratch, storageDomainTouchKey{addr: addr, slot: sl})
				if !touched {
					entryVal := obj.storage[sl].value
					prevExist = entryVal != (tcommon.Hash{})
					if prevExist {
						prevHashBuf = entryVal
						prevBytes = prevHashBuf[:]
					}
					foundEntry = true
					break
				}
				if st.prevDirty {
					if st.hasRowKey && st.rowKey != rowHash {
						prevExist, prevBytes, prevOwned, err = loadUnderlyingKVOrDisk()
					} else {
						prevExist, prevBytes, prevOwned, err = resolveTouchPrev(st)
					}
					foundEntry = true
					break
				}
			}
			if !foundEntry {
				resolvedFromTouch := false
				if firstTouch != nil && !isRelocated(firstTouch.slot) && (!firstTouch.hasRowKey || firstTouch.rowKey == rowHash) {
					prevExist, prevBytes, prevOwned, err = resolveTouchPrev(*firstTouch)
					resolvedFromTouch = true
				} else {
					for _, sl := range aliases {
						if isRelocated(sl) {
							continue
						}
						st, touched := lookupScratchStorage(scratch, storageDomainTouchKey{addr: addr, slot: sl})
						if touched && (!st.hasRowKey || st.rowKey == rowHash) {
							prevExist, prevBytes, prevOwned, err = resolveTouchPrev(st)
							resolvedFromTouch = true
							break
						}
					}
				}
				if !resolvedFromTouch {
					prevExist, prevBytes, prevOwned, err = loadUnderlyingKVOrDisk()
				}
			}
		}
		if err != nil {
			return nil, err
		}
	}
	if prevExist == nextExist && (!nextExist || bytes.Equal(prevBytes, nextBytes)) {
		if len(bucket) > 0 {
			// R6-P1-01: Track net-zero flushed storage rows in flushedPhysicalKV
			// whenever dirtyStorage aliases map to rowHash, so a subsequent tx
			// clearing a losing alias still sees the authoritative physical
			// before-image instead of falling back to the cleared logical value.
			var valCopy []byte
			if nextExist && len(nextBytes) > 0 {
				valCopy = bytes.Clone(nextBytes)
			}
			ownedFK := flushedPhysicalKVKey{
				addr:   fk.addr,
				gen:    fk.gen,
				domain: fk.domain,
				key:    s.changeSet.copyFlushedKey(rowHash[:]),
			}
			s.changeSet.pendingFlushedPhysicalKV = append(s.changeSet.pendingFlushedPhysicalKV, pendingFlushedPhysicalKV{
				key:        ownedFK,
				prevExists: prevExist,
				prevVal:    valCopy,
				nextExists: nextExist,
				nextVal:    valCopy,
			})
		}
		return nil, nil
	}
	arena := s.changeSet.ensureArena()
	var prev []byte
	if prevExist {
		if prevOwned {
			prev = prevBytes
		} else if len(prevBytes) > 0 {
			prev = arena.copyBytes(prevBytes)
		}
	}
	var next []byte
	if nextExist && len(nextBytes) > 0 {
		next = arena.copyBytes(nextBytes)
	}
	rowKey := arena.copyBytes(rowHash[:])
	change := arena.allocChange()
	*change = rawdb.StateDomainChange{
		FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner:      addr,
		Generation: obj.accountKVGeneration,
		Domain:     kvdomains.ContractStorage,
		Key:        rowKey,
		PrevExists: prevExist,
		Prev:       prev,
		NextExists: nextExist,
		Next:       next,
	}
	return change, nil
}

func (s *StateDB) prepareJournalDomainChange(change *rawdb.StateDomainChange) *rawdb.StateDomainChange {
	return s.changeSet.prepareDomainChange(change)
}

func (c *domainChangeSetCapture) publishCommitDomainChange(change *rawdb.StateDomainChange) error {
	if c == nil || !c.enabled || !c.captureAtCommit || change == nil {
		return nil
	}
	if c.implicitInitErr != nil {
		return c.implicitInitErr
	}
	if c.invalidTxNumErr != nil {
		return c.invalidTxNumErr
	}
	prepared := c.prepareDomainChange(change)
	attemptedWrite, err := defaultStateDomainChangeRunner(c.writer).publishChanges([]*rawdb.StateDomainChange{prepared})
	if attemptedWrite {
		c.attemptedCommitWrite = true
	}
	return err
}

func (c *domainChangeSetCapture) prepareDomainChange(change *rawdb.StateDomainChange) *rawdb.StateDomainChange {
	if c == nil || change == nil {
		return nil
	}
	c.seq++
	// All callers construct a fresh, publication-owned change. Stamp it in
	// place; cloning Key/Prev/Next here would duplicate large account envelopes
	// retained by the block stage until its final packed write.
	change.BlockNum = c.blockNum
	change.BlockHash = c.blockHash
	change.TxNum = c.txNum
	change.Seq = c.seq
	return change
}
