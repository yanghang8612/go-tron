package state

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"slices"
	"sync"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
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
	keptBytes := 0
	for i := range a.byteSlabs {
		if cap(a.byteSlabs[i]) <= domainChangeArenaMaxSlabBytes && keptBytes < domainChangeArenaRetainMaxSlabs {
			a.byteSlabs[keptBytes] = a.byteSlabs[i][:0]
			keptBytes++
		}
	}
	clear(a.byteSlabs[keptBytes:])
	a.byteSlabs = a.byteSlabs[:keptBytes]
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
		buf = appendStateAccountV2Fields(buf, StateAccountVersion, accBytes, accountKVRoot, obj.accountKVGeneration, obj.codeHash)
		return buf[:len(buf):len(buf)], true, 0, false, nil
	}
	a.ensureByteSpace(size)
	start := len(a.byteSlab)
	a.byteSlab = appendStateAccountV2Fields(a.byteSlab, StateAccountVersion, accBytes, accountKVRoot, obj.accountKVGeneration, obj.codeHash)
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

const smallDomainChangeTouchThreshold = 8

type domainChangeCollectScratch struct {
	accounts       map[tcommon.Address]accountDomainJournalTouch
	kvs            map[kvDomainTouchKey]kvDomainJournalTouch
	storages       map[storageDomainTouchKey]storageDomainJournalTouch
	generations    map[tcommon.Address]generationDomainJournalTouch
	accountList    []accountDomainJournalTouch
	kvList         []kvDomainJournalTouch
	accountKeys    []tcommon.Address
	generationKeys []tcommon.Address
	kvKeys         []kvDomainTouchKey
	storageKeys    []storageDomainTouchKey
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
	fromOverlayClear  bool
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
	if obj == nil || !s.changeSet.enabled || s.changeSet.captureAtCommit {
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

func (s *StateDB) collectAccountJournalTouch(scratch *domainChangeCollectScratch, addr tcommon.Address, prevLatest []byte, prevDeleted bool) {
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

func (s *StateDB) collectKVJournalTouch(scratch *domainChangeCollectScratch, e *kvChange) {
	if e == nil {
		return
	}
	if len(scratch.kvs) == 0 {
		for i := range scratch.kvList {
			if scratch.kvList[i].addr == e.address && scratch.kvList[i].mapKey == e.mapKey {
				return
			}
		}
	} else {
		id := kvDomainTouchKey{addr: e.address, mapKey: e.mapKey}
		if _, ok := scratch.kvs[id]; ok {
			return
		}
	}
	obj := s.stateObjects[e.address]
	if obj == nil {
		return
	}
	domain, keyStr, ok := splitKVCompositeKeyString(e.mapKey)
	if !ok {
		return
	}
	touch := kvDomainJournalTouch{
		addr:   e.address,
		obj:    obj,
		mapKey: e.mapKey,
		domain: domain,
		keyStr: keyStr,
	}
	if e.hadEntry {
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
			k := kvDomainTouchKey{addr: existing.addr, mapKey: existing.mapKey}
			scratch.kvs[k] = existing
			scratch.kvKeys = append(scratch.kvKeys, k)
		}
		clear(scratch.kvList)
		scratch.kvList = scratch.kvList[:0]
	}
	id := kvDomainTouchKey{addr: e.address, mapKey: e.mapKey}
	scratch.kvs[id] = touch
	scratch.kvKeys = append(scratch.kvKeys, id)
}

func (s *StateDB) FlushDomainChangesSince(mark int, txNum uint64) error {
	if s == nil || !s.changeSet.enabled || s.changeSet.captureAtCommit {
		return nil
	}
	return s.publishDomainChangesSince(defaultStateDomainChangeRunner(s.changeSet.writer), mark, txNum)
}

func (s *StateDB) publishDomainChangesSince(publisher StateDomainChangePublisher, mark int, txNum uint64) error {
	changes, err := s.collectDomainChangesSince(mark, txNum)
	if err != nil {
		return err
	}
	if len(changes) == 0 {
		s.finishDomainChangeFlush()
		return nil
	}
	if publisher == nil {
		return fmt.Errorf("state domain change stage: nil publisher")
	}
	if err := publisher.PublishStateDomainChanges(changes); err != nil {
		return err
	}
	s.finishDomainChangeFlush()
	return nil
}

func (s *StateDB) collectDomainChangesSince(mark int, txNum uint64) ([]*rawdb.StateDomainChange, error) {
	return s.appendDomainChangesSince(nil, mark, txNum)
}

type accountFinalDomainTouch struct {
	journalPos  int
	address     tcommon.Address
	prevLatest  []byte
	prevDeleted bool
}

type kvFinalDomainTouch struct {
	journalPos int
	change     kvChange
}

func (s *StateDB) appendDomainChangesSince(dst []*rawdb.StateDomainChange, mark int, txNum uint64) ([]*rawdb.StateDomainChange, error) {
	if s == nil || !s.changeSet.enabled || s.changeSet.captureAtCommit {
		return dst, nil
	}
	if txNum == s.changeSet.endTxNum {
		if err := s.stageFinalContractABIHistory(); err != nil {
			return nil, err
		}
	}
	if mark < 0 {
		mark = 0
	}
	if mark > s.journal.length() {
		mark = s.journal.length()
	}
	s.SetDomainChangeTxNum(txNum)
	hasJournal := mark < s.journal.length()
	hasNoJournal := len(s.domainChangeNoJournalAccounts) > 0 || len(s.domainChangeNoJournalKVs) > 0
	switch {
	case hasJournal && hasNoJournal:
		return s.appendCombinedDomainChanges(dst, mark, s.journal.entries[mark:], s.domainChangeNoJournalAccounts, s.domainChangeNoJournalKVs)
	case hasJournal:
		return s.appendJournalDomainChanges(dst, s.journal.entries[mark:])
	case hasNoJournal:
		return s.appendNoJournalDomainChanges(dst, s.domainChangeNoJournalAccounts, s.domainChangeNoJournalKVs)
	default:
		return dst, nil
	}
}

func (s *StateDB) finishDomainChangeFlush() {
	if s == nil || !s.changeSet.enabled || s.changeSet.captureAtCommit {
		return
	}
	if len(s.domainChangeNoJournalAccounts) > 0 {
		clear(s.domainChangeNoJournalAccounts)
		s.domainChangeNoJournalAccounts = s.domainChangeNoJournalAccounts[:0]
	}
	if len(s.domainChangeNoJournalKVs) > 0 {
		clear(s.domainChangeNoJournalKVs)
		s.domainChangeNoJournalKVs = s.domainChangeNoJournalKVs[:0]
	}
	s.changeSet.journalMark = s.journal.length()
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
	if n := len(scratch.storageKeys); n > 0 {
		if n > maxRetainedTouchScratch {
			scratch.storages = nil
			scratch.storageKeys = nil
		} else {
			if n <= perKeyDeleteScratchMaxCount {
				for _, k := range scratch.storageKeys {
					delete(scratch.storages, k)
				}
			} else {
				clear(scratch.storages)
			}
			scratch.storageKeys = scratch.storageKeys[:0]
		}
	}
}

func (s *StateDB) appendNoJournalDomainChanges(dst []*rawdb.StateDomainChange, accounts []accountFinalDomainTouch, kvs []kvFinalDomainTouch) ([]*rawdb.StateDomainChange, error) {
	if len(accounts) == 0 && len(kvs) == 0 {
		return dst, nil
	}
	scratch := s.ensureDomainChangeCollectScratch()
	defer resetDomainChangeCollectScratch(scratch)
	for i := range accounts {
		a := &accounts[i]
		s.collectAccountJournalTouch(scratch, a.address, a.prevLatest, a.prevDeleted)
	}
	for i := range kvs {
		s.collectKVJournalTouch(scratch, &kvs[i].change)
	}
	return s.emitDomainChangeScratch(dst, scratch)
}

func (s *StateDB) appendCombinedDomainChanges(dst []*rawdb.StateDomainChange, mark int, entries []journalChange, accounts []accountFinalDomainTouch, kvs []kvFinalDomainTouch) ([]*rawdb.StateDomainChange, error) {
	scratch := s.ensureDomainChangeCollectScratch()
	defer resetDomainChangeCollectScratch(scratch)
	ai, ki := 0, 0
	for i, entry := range entries {
		pos := mark + i
		for ai < len(accounts) && accounts[ai].journalPos <= pos {
			a := &accounts[ai]
			s.collectAccountJournalTouch(scratch, a.address, a.prevLatest, a.prevDeleted)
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
		s.collectAccountJournalTouch(scratch, a.address, a.prevLatest, a.prevDeleted)
	}
	for ; ki < len(kvs); ki++ {
		s.collectKVJournalTouch(scratch, &kvs[ki].change)
	}
	return s.emitDomainChangeScratch(dst, scratch)
}

func (s *StateDB) appendJournalDomainChanges(dst []*rawdb.StateDomainChange, entries []journalChange) ([]*rawdb.StateDomainChange, error) {
	if len(entries) == 0 {
		return dst, nil
	}
	scratch := s.ensureDomainChangeCollectScratch()
	defer resetDomainChangeCollectScratch(scratch)

	// Copy journal-owned slices into block-stage ownership only when a domain
	// change actually emits. The values must remain stable across later
	// transactions until the complete block changeset is encoded by FlushFinal.
	for _, entry := range entries {
		s.collectJournalEntryTouch(scratch, entry)
	}

	return s.emitDomainChangeScratch(dst, scratch)
}

func (s *StateDB) addKVDomainTouch(scratch *domainChangeCollectScratch, touch kvDomainJournalTouch, overwriteOverlayClear bool) {
	if len(scratch.kvs) == 0 {
		for i := range scratch.kvList {
			if scratch.kvList[i].addr == touch.addr && scratch.kvList[i].mapKey == touch.mapKey {
				if overwriteOverlayClear && scratch.kvList[i].fromOverlayClear {
					scratch.kvList[i] = touch
				}
				return
			}
		}
		if len(scratch.kvList) < smallDomainChangeTouchThreshold {
			scratch.kvList = append(scratch.kvList, touch)
			return
		}
		if scratch.kvs == nil {
			scratch.kvs = make(map[kvDomainTouchKey]kvDomainJournalTouch, smallDomainChangeTouchThreshold*2)
		}
		for i := range scratch.kvList {
			existing := scratch.kvList[i]
			k := kvDomainTouchKey{addr: existing.addr, mapKey: existing.mapKey}
			scratch.kvs[k] = existing
			scratch.kvKeys = append(scratch.kvKeys, k)
		}
		clear(scratch.kvList)
		scratch.kvList = scratch.kvList[:0]
	}
	id := kvDomainTouchKey{addr: touch.addr, mapKey: touch.mapKey}
	if existing, ok := scratch.kvs[id]; ok {
		if overwriteOverlayClear && existing.fromOverlayClear {
			scratch.kvs[id] = touch
		}
		return
	}
	scratch.kvs[id] = touch
	scratch.kvKeys = append(scratch.kvKeys, id)
}

func findKVDomainTouch(scratch *domainChangeCollectScratch, addr tcommon.Address, mapKey string) (kvDomainJournalTouch, bool) {
	if len(scratch.kvs) == 0 {
		for i := range scratch.kvList {
			if scratch.kvList[i].addr == addr && scratch.kvList[i].mapKey == mapKey {
				return scratch.kvList[i], true
			}
		}
		return kvDomainJournalTouch{}, false
	}
	touch, ok := scratch.kvs[kvDomainTouchKey{addr: addr, mapKey: mapKey}]
	return touch, ok
}

func (s *StateDB) collectStorageOverlayClearTouch(scratch *domainChangeCollectScratch, e storageOverlayClearChange) {
	obj := s.stateObjects[e.address]
	if obj == nil {
		return
	}
	mk := kvCompositeHashKeyString(kvdomains.ContractStorage, e.rowKey)
	var (
		prevExist  bool
		prev       []byte
		prevLoaded = true
	)
	st, sameTx := scratch.storages[storageDomainTouchKey{addr: e.address, slot: e.key}]
	priorAtTxStart := !sameTx || st.prevDirty
	if existing, exists := findKVDomainTouch(scratch, e.address, mk); exists {
		if !existing.fromOverlayClear || !priorAtTxStart {
			return
		}
	}
	if sameTx {
		if st.hasRowKey && st.rowKey != e.rowKey {
			prevLoaded = false
		} else if st.usePrevRaw {
			if st.needDurablePrevRaw {
				prevLoaded = false
			} else {
				prevExist = st.prevExist
				prev = st.prevRaw
			}
		} else {
			prevExist = st.prevExist
			if prevExist {
				prevCopy := st.prev
				prev = prevCopy[:]
			}
		}
	} else {
		prevExist = e.hadLogical
		if prevExist {
			prevCopy := e.prevLogical
			prev = prevCopy[:]
		}
	}
	s.addKVDomainTouch(scratch, kvDomainJournalTouch{
		addr:              e.address,
		obj:               obj,
		mapKey:            mk,
		domain:            kvdomains.ContractStorage,
		keyStr:            mk[2:],
		prev:              prev,
		prevExist:         prevExist,
		prevLoaded:        prevLoaded,
		allowMissingDirty: true,
		fromOverlayClear:  true,
	}, priorAtTxStart)
}

func (s *StateDB) collectJournalEntryTouch(scratch *domainChangeCollectScratch, entry journalChange) {
	switch e := entry.(type) {
	case accountChange:
		s.collectAccountJournalTouch(scratch, e.address, e.prevLatest, e.prevDeleted)
	case *accountChange:
		if e == nil {
			return
		}
		s.collectAccountJournalTouch(scratch, e.address, e.prevLatest, e.prevDeleted)
	case codeChange:
		s.collectAccountJournalTouch(scratch, e.address, e.prevLatest, false)
	case kvChange:
		s.collectKVJournalTouch(scratch, &e)
	case *kvChange:
		s.collectKVJournalTouch(scratch, e)
	case contractMetadataKVChange:
		s.collectKVJournalTouch(scratch, &e.kvChange)
	case storageOverlayClearChange:
		s.collectStorageOverlayClearTouch(scratch, e)
	case *storageChange:
		id := storageDomainTouchKey{addr: e.address, slot: e.key}
		if scratch.storages == nil {
			scratch.storages = make(map[storageDomainTouchKey]storageDomainJournalTouch)
		} else if _, ok := scratch.storages[id]; ok {
			return
		}
		prevExist := e.prevExists && e.prev != (tcommon.Hash{})
		prevHash := e.prev
		var (
			prevRaw            []byte
			usePrevRaw         bool
			needDurablePrevRaw bool
		)
		if e.hasPrevRaw {
			usePrevRaw = true
			prevExist = e.prevRawExists
			prevRaw = e.prevRaw
		}
		// If an earlier physical ContractStorage write or storageOverlayClearChange
		// in this same transaction touched the same 32-byte legacy row, inherit
		// that exact raw transaction-start before-image (preserving non-32B and
		// present encoded-zero rows without lossy Hash coercion).
		if obj := s.stateObjects[e.address]; obj != nil {
			rowKey := e.rowKey
			okKey := e.hasRowKey
			if !okKey {
				rowKey, okKey = s.resolveStorageRowKeyForObject(obj, e.key)
			}
			if okKey {
				mk := kvCompositeHashKeyString(kvdomains.ContractStorage, rowKey)
				if kvTouch, hadKV := findKVDomainTouch(scratch, e.address, mk); hadKV {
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
		scratch.storages[id] = storageDomainJournalTouch{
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
		}
		scratch.storageKeys = append(scratch.storageKeys, id)
	case kvResetChange:
		if scratch.generations == nil {
			scratch.generations = make(map[tcommon.Address]generationDomainJournalTouch)
		} else if _, ok := scratch.generations[e.address]; ok {
			return
		}
		scratch.generations[e.address] = generationDomainJournalTouch{
			addr:      e.address,
			prev:      e.prevGeneration,
			prevExist: e.prevGenerationExists,
		}
		scratch.generationKeys = append(scratch.generationKeys, e.address)
	case kvGenerationHistoryChange:
		if scratch.generations == nil {
			scratch.generations = make(map[tcommon.Address]generationDomainJournalTouch)
		} else if _, ok := scratch.generations[e.address]; ok {
			return
		}
		scratch.generations[e.address] = generationDomainJournalTouch{
			addr:      e.address,
			prev:      e.previous,
			prevExist: e.prevExists,
		}
		scratch.generationKeys = append(scratch.generationKeys, e.address)
	}
}

func (s *StateDB) emitDomainChangeScratch(dst []*rawdb.StateDomainChange, scratch *domainChangeCollectScratch) ([]*rawdb.StateDomainChange, error) {
	if len(scratch.accountList) > 0 {
		if len(scratch.accountList) > 1 {
			slices.SortFunc(scratch.accountList, func(a, b accountDomainJournalTouch) int { return bytes.Compare(a.addr[:], b.addr[:]) })
		}
		for i := range scratch.accountList {
			change, err := s.accountJournalDomainChange(scratch.accountList[i])
			if err != nil {
				return nil, err
			}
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
			change, err := s.accountJournalDomainChange(scratch.accounts[addr])
			if err != nil {
				return nil, err
			}
			if change != nil {
				dst = append(dst, s.prepareJournalDomainChange(change))
			}
		}
	}
	if len(scratch.generationKeys) > 1 {
		slices.SortFunc(scratch.generationKeys, func(a, b tcommon.Address) int { return bytes.Compare(a[:], b[:]) })
	}
	for _, addr := range scratch.generationKeys {
		change, err := s.generationJournalDomainChange(scratch.generations[addr])
		if err != nil {
			return nil, err
		}
		if change != nil {
			dst = append(dst, s.prepareJournalDomainChange(change))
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
			change, err := s.kvJournalDomainChange(scratch.kvList[i])
			if err != nil {
				return nil, err
			}
			if change != nil {
				dst = append(dst, s.prepareJournalDomainChange(change))
			}
		}
		clear(scratch.kvList)
		scratch.kvList = scratch.kvList[:0]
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
			change, err := s.kvJournalDomainChange(scratch.kvs[id])
			if err != nil {
				return nil, err
			}
			if change != nil {
				dst = append(dst, s.prepareJournalDomainChange(change))
			}
		}
	}
	if len(scratch.storageKeys) > 1 {
		slices.SortFunc(scratch.storageKeys, func(a, b storageDomainTouchKey) int {
			if c := bytes.Compare(a.addr[:], b.addr[:]); c != 0 {
				return c
			}
			return bytes.Compare(a.slot[:], b.slot[:])
		})
	}
	type storagePhysicalKey struct {
		addr   tcommon.Address
		rowKey tcommon.Hash
	}
	var seenPhysical map[storagePhysicalKey]struct{}
	if len(scratch.storageKeys) > 1 {
		seenPhysical = make(map[storagePhysicalKey]struct{}, len(scratch.storageKeys))
	}
	for _, id := range scratch.storageKeys {
		obj := s.stateObjects[id.addr]
		if obj == nil || obj.deleted || obj.selfDestructed {
			continue
		}
		if _, dirty := obj.dirtyStorage[id.slot]; !dirty {
			// Superseded in the same transaction by a physical ContractStorage row
			// write (kvDirty); kvJournalDomainChange emits the authoritative change.
			continue
		}
		rowHash := s.storageRowKey(id.addr, id.slot)
		if seenPhysical != nil {
			pk := storagePhysicalKey{addr: id.addr, rowKey: rowHash}
			if _, dup := seenPhysical[pk]; dup {
				continue
			}
			seenPhysical[pk] = struct{}{}
		}
		change, err := s.storageRowJournalDomainChange(scratch, obj, id.addr, rowHash, scratch.storages[id])
		if err != nil {
			return nil, err
		}
		if change != nil {
			dst = append(dst, s.prepareJournalDomainChange(change))
		}
	}
	return dst, nil
}

func (s *StateDB) accountJournalDomainChange(touch accountDomainJournalTouch) (*rawdb.StateDomainChange, error) {
	obj := touch.obj
	if obj == nil {
		obj = s.stateObjects[touch.addr]
	}
	arena := s.changeSet.ensureArena()
	next, nextExist, rewindStart, rewindable, err := arena.appendAccountLatest(obj, true)
	if err != nil {
		return nil, err
	}
	if touch.prevExist == nextExist && (!nextExist || bytes.Equal(touch.prev, next)) {
		arena.rewindByteSlab(rewindStart, rewindable)
		return nil, nil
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
	return change, nil
}

func (s *StateDB) generationJournalDomainChange(touch generationDomainJournalTouch) (*rawdb.StateDomainChange, error) {
	obj := s.stateObjects[touch.addr]
	if obj == nil {
		return nil, nil
	}
	if touch.prevExist && touch.prev == obj.accountKVGeneration {
		return nil, nil
	}
	arena := s.changeSet.ensureArena()
	next := arena.encodeUint64(obj.accountKVGeneration)
	var prev []byte
	if touch.prevExist {
		prev = arena.encodeUint64(touch.prev)
	}
	change := arena.allocChange()
	*change = rawdb.StateDomainChange{
		FlatDomain: rawdb.StateFlatDomainKVGeneration,
		Owner:      touch.addr,
		PrevExists: touch.prevExist,
		Prev:       prev,
		NextExists: true,
		Next:       next,
	}
	return change, nil
}

func (s *StateDB) kvJournalDomainChange(touch kvDomainJournalTouch) (*rawdb.StateDomainChange, error) {
	obj := touch.obj
	if obj == nil {
		obj = s.stateObjects[touch.addr]
	}
	if obj == nil {
		return nil, nil
	}
	// If a logical dirtyStorage entry currently maps to this 32-byte legacy row,
	// storageJournalDomainChange owns the authoritative post-image for the tx.
	if touch.domain == kvdomains.ContractStorage && len(obj.dirtyStorage) > 0 && len(touch.keyStr) == tcommon.HashLength {
		var rowHash tcommon.Hash
		copy(rowHash[:], touch.keyStr)
		for slot := range obj.dirtyStorage {
			if resolved, okKey := s.resolveStorageRowKeyForObject(obj, slot); okKey && resolved == rowHash {
				return nil, nil
			}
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
	if !touch.prevLoaded {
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

func (s *StateDB) storageRowJournalDomainChange(scratch *domainChangeCollectScratch, obj *stateObject, addr tcommon.Address, rowHash tcommon.Hash, firstTouch storageDomainJournalTouch) (*rawdb.StateDomainChange, error) {
	loadDurablePrev := func() (bool, []byte, bool, error) {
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
	resolveTouchPrev := func(touch storageDomainJournalTouch) (bool, []byte, bool, error) {
		if touch.usePrevRaw {
			if touch.needDurablePrevRaw {
				return loadDurablePrev()
			}
			if touch.prevExist {
				return true, touch.prevRaw, false, nil
			}
			return false, nil, false, nil
		}
		if touch.prevExist {
			prevCopy := touch.prev
			return true, prevCopy[:], false, nil
		}
		return false, nil, false, nil
	}

	_, prefix, hashSlot, okLayout := s.resolveStorageLayoutForObject(obj)
	var aliases []tcommon.Hash
	if (!okLayout || !hashSlot) && len(obj.dirtyStorage) > 1 {
		for slot := range obj.dirtyStorage {
			var resolved tcommon.Hash
			if okLayout {
				resolved = storageRowKeyWithLayout(slot, prefix, hashSlot)
			} else {
				resolved = s.storageRowKey(addr, slot)
			}
			if resolved == rowHash {
				aliases = append(aliases, slot)
			}
		}
		if len(aliases) > 1 {
			slices.SortFunc(aliases, func(a, b tcommon.Hash) int {
				return bytes.Compare(a[:], b[:])
			})
		}
	}

	var (
		value     tcommon.Hash
		nextExist bool
		prevExist bool
		prevBytes []byte
		prevOwned bool
		err       error
	)
	mk := kvCompositeHashKeyString(kvdomains.ContractStorage, rowHash)
	kvTouch, hadKV := findKVDomainTouch(scratch, addr, mk)

	if len(aliases) > 1 {
		// Under V0 storage, Commit stages dirtyStorage slots in ascending
		// logical slot order, so the highest-sorted alias determines the
		// physical row at both transaction entry and transaction exit.
		exitSlot := aliases[len(aliases)-1]
		value = obj.storage[exitSlot].value
		nextExist = value != (tcommon.Hash{})
		if hadKV {
			if kvTouch.prevLoaded {
				prevExist = kvTouch.prevExist
				prevBytes = kvTouch.prev
			} else {
				prevExist, prevBytes, prevOwned, err = loadDurablePrev()
			}
		} else {
			foundEntry := false
			for i := len(aliases) - 1; i >= 0; i-- {
				sl := aliases[i]
				st, touched := scratch.storages[storageDomainTouchKey{addr: addr, slot: sl}]
				if !touched {
					if orig := obj.dirtyStorage[sl]; orig.hasRowKey && orig.rowKey != rowHash {
						prevExist, prevBytes, prevOwned, err = loadDurablePrev()
					} else {
						entryVal := obj.storage[sl].value
						prevExist = entryVal != (tcommon.Hash{})
						if prevExist {
							prevBytes = entryVal[:]
						}
					}
					foundEntry = true
					break
				}
				if st.prevDirty {
					if st.hasRowKey && st.rowKey != rowHash {
						prevExist, prevBytes, prevOwned, err = loadDurablePrev()
					} else {
						prevExist, prevBytes, prevOwned, err = resolveTouchPrev(st)
					}
					foundEntry = true
					break
				}
			}
			if !foundEntry {
				resolvedFromTouch := false
				for _, sl := range aliases {
					st, touched := scratch.storages[storageDomainTouchKey{addr: addr, slot: sl}]
					if touched && (!st.hasRowKey || st.rowKey == rowHash) {
						prevExist, prevBytes, prevOwned, err = resolveTouchPrev(st)
						resolvedFromTouch = true
						break
					}
				}
				if !resolvedFromTouch {
					prevExist, prevBytes, prevOwned, err = loadDurablePrev()
				}
			}
		}
	} else {
		value = obj.storage[firstTouch.slot].value
		nextExist = value != (tcommon.Hash{})
		if hadKV {
			if kvTouch.prevLoaded {
				prevExist = kvTouch.prevExist
				prevBytes = kvTouch.prev
			} else {
				prevExist, prevBytes, prevOwned, err = loadDurablePrev()
			}
		} else if firstTouch.hasRowKey && firstTouch.rowKey != rowHash {
			// Contract metadata layout changed during this transaction after
			// firstTouch captured its pre-image under an earlier physical rowKey.
			prevExist, prevBytes, prevOwned, err = loadDurablePrev()
		} else {
			prevExist, prevBytes, prevOwned, err = resolveTouchPrev(firstTouch)
		}
	}
	if err != nil {
		return nil, err
	}
	if prevExist == nextExist && (!nextExist || bytes.Equal(prevBytes, value[:])) {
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
	if nextExist {
		next = arena.copyBytes(value[:])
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
	prepared := c.prepareDomainChange(change)
	return defaultStateDomainChangeRunner(c.writer).PublishStateDomainChanges([]*rawdb.StateDomainChange{prepared})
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
