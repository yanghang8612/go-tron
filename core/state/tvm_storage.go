package state

import (
	"bytes"
	"fmt"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
)

// TVMStorage tracks a transaction's ownership and existence of storage rows.
// Its mutations use the StateDB journal so a failed child restores its parent view.
type TVMStorage struct {
	Optimize           bool
	ProtectLegacyReads bool
	owners             map[storageOwnerKey]tcommon.Hash
	slots              map[tvmStorageSlotKey]tvmStorageSlot
	txWritten          map[tvmTxWrittenKey]struct{}
	lastEpoch          uint64
	validEpoch         uint64
}

type tvmTxWrittenKey struct {
	address    tcommon.Address
	generation uint64
	addrHash   tcommon.Hash
	slot       tcommon.Hash
	txEpoch    uint64
}

type storageOwnerKey struct {
	address    tcommon.Address
	generation uint64
	txEpoch    uint64
	row        tcommon.Hash
}

type tvmStorageSlotKey struct {
	address    tcommon.Address
	generation uint64
	addrHash   tcommon.Hash
	slot       tcommon.Hash
	hashSlot   bool
}

type tvmStorageSlot struct {
	value          tcommon.Hash
	newKey         [OptimizedStorageRowKeyLength]byte
	legacy         tcommon.Hash
	validEpoch     uint64
	txEpoch        uint64
	exists         bool
	txWritten      bool
	preserveLegacy bool
	legacyFound    bool
}

type tvmStorageOwnerChange struct {
	storage *TVMStorage
	key     storageOwnerKey
}

func (c tvmStorageOwnerChange) revert(_ map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	delete(c.storage.owners, c.key)
}

type tvmStorageSlotChange struct {
	storage *TVMStorage
	key     tvmStorageSlotKey
	prev    tvmStorageSlot
	hadPrev bool
}

func (c tvmStorageSlotChange) revert(_ map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	if c.hadPrev {
		c.storage.slots[c.key] = c.prev
	} else {
		delete(c.storage.slots, c.key)
	}
}

type tvmStorageTxWrittenChange struct {
	storage *TVMStorage
	key     tvmTxWrittenKey
}

func (c tvmStorageTxWrittenChange) revert(_ map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	delete(c.storage.txWritten, c.key)
}

func (v *TVMStorage) markTxWritten(s *StateDB, key tvmTxWrittenKey) {
	if _, ok := v.txWritten[key]; ok {
		return
	}
	if v.txWritten == nil {
		v.txWritten = make(map[tvmTxWrittenKey]struct{})
	}
	v.txWritten[key] = struct{}{}
	s.journal.append(tvmStorageTxWrittenChange{storage: v, key: key})
}

func (v *TVMStorage) own(s *StateDB, key storageOwnerKey, slot tcommon.Hash) {
	if _, ok := v.owners[key]; ok {
		return
	}
	if v.owners == nil {
		v.owners = make(map[storageOwnerKey]tcommon.Hash)
	}
	v.owners[key] = slot
	s.journal.append(tvmStorageOwnerChange{storage: v, key: key})
}

func (v *TVMStorage) cache(s *StateDB, key tvmStorageSlotKey, slot tvmStorageSlot) {
	if v.slots == nil {
		v.slots = make(map[tvmStorageSlotKey]tvmStorageSlot)
	}
	prev, hadPrev := v.slots[key]
	v.slots[key] = slot
	s.journal.append(tvmStorageSlotChange{storage: v, key: key, prev: prev, hadPrev: hadPrev})
}

func (v *TVMStorage) syncOverlayEpoch(s *StateDB) {
	if v.validEpoch == 0 {
		v.validEpoch = 1
		v.lastEpoch = s.storageOverlayEpoch
		return
	}
	if v.lastEpoch != s.storageOverlayEpoch {
		v.validEpoch++
		v.lastEpoch = s.storageOverlayEpoch
	}
}

// Read returns the slot, whether a storage row contributes to SSTORE energy,
// and whether java-tron's storage alias guard requires OUT_OF_TIME.
func (v *TVMStorage) Read(s *StateDB, addr tcommon.Address, slot tcommon.Hash) (tcommon.Hash, bool, bool, error) {
	s.recordObservedStorageSlot(addr, slot)
	obj := s.getStateObject(addr)
	var gen uint64
	if obj != nil && !obj.deleted {
		gen = obj.accountKVGeneration
	}
	if !v.Optimize {
		legacy := s.storageRowKey(addr, slot)
		ownerKey := storageOwnerKey{address: addr, generation: gen, txEpoch: s.storageTxEpoch, row: legacy}
		owner, owned := v.owners[ownerKey]
		if owned && owner != slot {
			return tcommon.Hash{}, false, true, nil
		}
		v.own(s, ownerKey, slot)
		value, exists := s.GetStateWithExist(addr, slot)
		return value, exists, false, nil
	}

	v.syncOverlayEpoch(s)
	addrHash, prefix, hashSlot := s.resolveStorageLayout(addr)
	slotKey := tvmStorageSlotKey{address: addr, generation: gen, addrHash: addrHash, slot: slot, hashSlot: hashSlot}
	prevCached, hadPrevCached := v.slots[slotKey]
	if hadPrevCached && prevCached.validEpoch == v.validEpoch {
		return prevCached.value, prevCached.exists, false, nil
	}
	prevTxAligned := hadPrevCached && prevCached.txEpoch == s.storageTxEpoch
	prevLegacyFound := prevTxAligned && prevCached.legacyFound
	txWrittenKey := tvmTxWrittenKey{
		address:    addr,
		generation: gen,
		addrHash:   addrHash,
		slot:       slot,
		txEpoch:    s.storageTxEpoch,
	}
	_, prevTxWritten := v.txWritten[txWrittenKey]
	if !prevTxWritten && prevTxAligned {
		prevTxWritten = prevCached.txWritten
	}
	legacy := storageRowKeyWithLayout(slot, prefix, hashSlot)
	ownerKey := storageOwnerKey{address: addr, generation: gen, txEpoch: s.storageTxEpoch, row: legacy}
	owner, owned := v.owners[ownerKey]
	taken := owned && owner != slot

	var newKey [OptimizedStorageRowKeyLength]byte
	appendOptimizedStorageRowKeyWithAddrHash(newKey[:0], addrHash, slot)
	// Resolve an authoritative local logical write (SetState / obj.dirtyStorage)
	// BEFORE checking durable rows or running Proposal 99 migration so a read
	// can never destroy a newer logical write or expose stale durable bytes.
	if obj != nil && !obj.deleted {
		if _, dirty := obj.dirtyStorage[slot]; dirty {
			cur := obj.storage[slot]
			if cur.exists {
				v.own(s, ownerKey, slot)
			}
			v.cache(s, slotKey, tvmStorageSlot{
				value:       cur.value,
				newKey:      newKey,
				legacy:      legacy,
				validEpoch:  v.validEpoch,
				txEpoch:     s.storageTxEpoch,
				exists:      cur.exists,
				legacyFound: cur.exists || prevLegacyFound,
			})
			return cur.value, cur.exists, false, nil
		}
	}
	if obj != nil && !obj.deleted && obj.overrideClearedStorage {
		if entry, ok := lookupKVEntry(obj.kvDirty, kvdomains.ContractStorage, newKey[:]); ok && !entry.deleted {
			value, err := decodeStorageValueHash("read optimized contract storage", entry.val)
			if err != nil {
				return tcommon.Hash{}, false, false, s.recordStateError("read optimized contract storage", err)
			}
			exists := value != (tcommon.Hash{}) || prevTxWritten
			if exists {
				v.own(s, ownerKey, slot)
			}
			v.cache(s, slotKey, tvmStorageSlot{
				value:          value,
				newKey:         newKey,
				legacy:         legacy,
				validEpoch:     v.validEpoch,
				txEpoch:        s.storageTxEpoch,
				exists:         exists,
				txWritten:      prevTxWritten,
				preserveLegacy: true,
				legacyFound:    prevLegacyFound,
			})
			return value, exists, false, nil
		}
		if entry, ok := lookupKVEntry(obj.kvDirty, kvdomains.ContractStorage, legacy[:]); ok && !entry.deleted {
			value, err := decodeStorageValueHash("read legacy contract storage", entry.val)
			if err != nil {
				return tcommon.Hash{}, false, false, s.recordStateError("read legacy contract storage", err)
			}
			exists := value != (tcommon.Hash{}) || prevTxWritten
			if exists {
				v.own(s, ownerKey, slot)
			}
			v.cache(s, slotKey, tvmStorageSlot{
				value:          value,
				newKey:         newKey,
				legacy:         legacy,
				validEpoch:     v.validEpoch,
				txEpoch:        s.storageTxEpoch,
				exists:         exists,
				txWritten:      prevTxWritten,
				preserveLegacy: false,
				legacyFound:    exists || prevLegacyFound,
			})
			return value, exists, false, nil
		}
		v.cache(s, slotKey, tvmStorageSlot{
			newKey:         newKey,
			legacy:         legacy,
			validEpoch:     v.validEpoch,
			txEpoch:        s.storageTxEpoch,
			preserveLegacy: true,
			legacyFound:    prevLegacyFound,
		})
		return tcommon.Hash{}, false, false, nil
	}
	var (
		raw   []byte
		found bool
		err   error
	)
	if !s.definitelyAbsentSolidifiedContractStorage(obj, addr, newKey[:]) {
		raw, found, err = s.getAccountKVForDecodingFromObject(obj, addr, kvdomains.ContractStorage, newKey[:])
		if err != nil {
			return tcommon.Hash{}, false, false, err
		}
	}
	if found {
		value, err := decodeStorageValueHash("read optimized contract storage", raw)
		if err != nil {
			return tcommon.Hash{}, false, false, s.recordStateError("read optimized contract storage", err)
		}
		exists := value != (tcommon.Hash{}) || prevTxWritten
		if exists {
			v.own(s, ownerKey, slot)
		}
		v.cache(s, slotKey, tvmStorageSlot{
			value:          value,
			newKey:         newKey,
			legacy:         legacy,
			validEpoch:     v.validEpoch,
			txEpoch:        s.storageTxEpoch,
			exists:         exists,
			txWritten:      prevTxWritten,
			preserveLegacy: true,
			legacyFound:    prevLegacyFound,
		})
		return value, exists, false, nil
	}
	if taken {
		if !v.ProtectLegacyReads {
			return tcommon.Hash{}, false, false, nil
		}
		// Java leaves the underlying legacy row intact until root repository
		// commit. Preserve that evidence after a journaled migration staged
		// earlier in this execution removed the row from our dirty overlay.
		ownerSlot := v.slots[tvmStorageSlotKey{address: addr, generation: gen, addrHash: addrHash, slot: owner, hashSlot: hashSlot}]
		if ownerSlot.legacyFound && ownerSlot.txEpoch == s.storageTxEpoch {
			return tcommon.Hash{}, false, true, nil
		}
	}
	s.storageRowKeyScratch = legacy
	found = false
	raw = nil
	if !s.definitelyAbsentSolidifiedContractStorage(obj, addr, s.storageRowKeyScratch[:]) {
		raw, found, err = s.getAccountKVForDecodingFromObject(obj, addr, kvdomains.ContractStorage, s.storageRowKeyScratch[:])
		if err != nil {
			return tcommon.Hash{}, false, false, err
		}
	}
	if taken {
		return tcommon.Hash{}, false, found, nil
	}
	if !found {
		v.cache(s, slotKey, tvmStorageSlot{
			newKey:         newKey,
			legacy:         legacy,
			validEpoch:     v.validEpoch,
			txEpoch:        s.storageTxEpoch,
			preserveLegacy: true,
			legacyFound:    prevLegacyFound,
		})
		return tcommon.Hash{}, false, false, nil
	}
	value, err := decodeStorageValueHash("read legacy contract storage", raw)
	if err != nil {
		return tcommon.Hash{}, false, false, s.recordStateError("read legacy contract storage", err)
	}
	v.own(s, ownerKey, slot)
	if !v.ProtectLegacyReads {
		if obj := s.stateObjects[addr]; obj != nil && !obj.deleted {
			// Clone borrowed raw bytes before writeOptimizedStorageWithPrev reuses
			// StateDB scratch buffers. We already established optimized-key absence
			// and loaded the exact legacy row before-image above.
			legacyPrev := bytes.Clone(raw)
			if err := writeOptimizedStorageWithPrev(s, obj, addr, slot, newKey[:], legacy, value, false, nil, false, true, legacyPrev, true, true); err != nil {
				return tcommon.Hash{}, false, false, err
			}
		} else if err := writeOptimizedStorage(s, addr, slot, newKey[:], legacy, value, false); err != nil {
			return tcommon.Hash{}, false, false, err
		}
		v.lastEpoch = s.storageOverlayEpoch
		v.markTxWritten(s, txWrittenKey)
	}
	v.cache(s, slotKey, tvmStorageSlot{
		value:       value,
		newKey:      newKey,
		legacy:      legacy,
		validEpoch:  v.validEpoch,
		txEpoch:     s.storageTxEpoch,
		exists:      true,
		legacyFound: true,
	})
	return value, true, false, nil
}

// Write is called after the corresponding Read used to price SSTORE.
func (v *TVMStorage) Write(s *StateDB, addr tcommon.Address, slot, value tcommon.Hash) error {
	if !v.Optimize {
		s.SetState(addr, slot, value)
		return nil
	}
	v.syncOverlayEpoch(s)
	obj := s.getStateObject(addr)
	var gen uint64
	if obj != nil && !obj.deleted {
		gen = obj.accountKVGeneration
	}
	addrHash, prefix, hashSlot := s.resolveStorageLayout(addr)
	slotKey := tvmStorageSlotKey{address: addr, generation: gen, addrHash: addrHash, slot: slot, hashSlot: hashSlot}
	cached, ok := v.slots[slotKey]
	cachedValid := ok && cached.validEpoch == v.validEpoch
	legacyFound := ok && cached.txEpoch == s.storageTxEpoch && cached.legacyFound
	var (
		newKey [OptimizedStorageRowKeyLength]byte
		legacy tcommon.Hash
	)
	if ok {
		newKey = cached.newKey
		legacy = cached.legacy
	} else {
		legacy = storageRowKeyWithLayout(slot, prefix, hashSlot)
		appendOptimizedStorageRowKeyWithAddrHash(newKey[:0], addrHash, slot)
	}
	var preserveLegacy bool
	if cachedValid {
		preserveLegacy = cached.preserveLegacy
	} else {
		hasDirtyLogical := false
		if obj != nil && !obj.deleted {
			_, hasDirtyLogical = obj.dirtyStorage[slot]
		}
		if hasDirtyLogical {
			preserveLegacy = false
			if cur := obj.storage[slot]; cur.exists {
				legacyFound = true
			}
		} else if obj != nil && !obj.deleted && obj.overrideClearedStorage {
			if optEntry, optOK := lookupKVEntry(obj.kvDirty, kvdomains.ContractStorage, newKey[:]); optOK && !optEntry.deleted {
				preserveLegacy = true
			} else if legEntry, legOK := lookupKVEntry(obj.kvDirty, kvdomains.ContractStorage, legacy[:]); legOK && !legEntry.deleted {
				preserveLegacy = false
				legacyFound = true
			} else {
				preserveLegacy = true
			}
		} else {
			// Revalidate preserveLegacy when the overlay epoch changed since
			// Read (e.g. an unrelated reverted ResetAccountKV bumped
			// storageOverlayEpoch): preserveLegacy is true whenever an
			// optimized row already exists or no legacy row exists
			// (Storage.java:228-249).
			var optFound bool
			if !s.definitelyAbsentSolidifiedContractStorage(obj, addr, newKey[:]) {
				var err error
				_, optFound, err = s.getAccountKVForDecodingFromObject(obj, addr, kvdomains.ContractStorage, newKey[:])
				if err != nil {
					return err
				}
			}
			if optFound {
				preserveLegacy = true
			} else {
				s.storageRowKeyScratch = legacy
				var legFound bool
				if !s.definitelyAbsentSolidifiedContractStorage(obj, addr, s.storageRowKeyScratch[:]) {
					var err error
					_, legFound, err = s.getAccountKVForDecodingFromObject(obj, addr, kvdomains.ContractStorage, s.storageRowKeyScratch[:])
					if err != nil {
						return err
					}
				}
				if legFound {
					legacyFound = true
				}
				preserveLegacy = !legFound
			}
		}
	}
	v.own(s, storageOwnerKey{address: addr, generation: gen, txEpoch: s.storageTxEpoch, row: legacy}, slot)
	if err := writeOptimizedStorage(s, addr, slot, newKey[:], legacy, value, preserveLegacy); err != nil {
		return err
	}
	v.lastEpoch = s.storageOverlayEpoch
	v.markTxWritten(s, tvmTxWrittenKey{
		address:    addr,
		generation: gen,
		addrHash:   addrHash,
		slot:       slot,
		txEpoch:    s.storageTxEpoch,
	})
	v.cache(s, slotKey, tvmStorageSlot{
		value:          value,
		newKey:         newKey,
		legacy:         legacy,
		validEpoch:     v.validEpoch,
		txEpoch:        s.storageTxEpoch,
		exists:         true,
		txWritten:      true,
		preserveLegacy: preserveLegacy,
		legacyFound:    legacyFound,
	})
	return nil
}

func writeOptimizedStorage(s *StateDB, addr tcommon.Address, slot tcommon.Hash, key []byte, legacy, value tcommon.Hash, preserveLegacy bool) error {
	s.storageRowValScratch = value
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, key, s.storageRowValScratch[:]); err != nil {
		return err
	}
	if !preserveLegacy {
		s.storageRowKeyScratch = legacy
		if err := s.DeleteAccountKV(addr, kvdomains.ContractStorage, s.storageRowKeyScratch[:]); err != nil {
			return err
		}
	}
	if obj := s.stateObjects[addr]; obj != nil && s.shouldCaptureStoragePreimages() {
		s.recordStoragePreimage(addr, obj.accountKVGeneration, key, slot)
		if !preserveLegacy {
			s.recordStoragePreimage(addr, obj.accountKVGeneration, legacy[:], slot)
		}
	}
	return nil
}

func writeOptimizedStorageWithPrev(s *StateDB, obj *stateObject, addr tcommon.Address, slot tcommon.Hash, key []byte, legacy, value tcommon.Hash, preserveLegacy bool, newPrev []byte, newPrevExists, newPrevLoaded bool, legacyPrev []byte, legacyPrevExists, legacyPrevLoaded bool) error {
	s.storageRowValScratch = value
	if err := s.setAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, key, s.storageRowValScratch[:], true, newPrev, newPrevExists, newPrevLoaded); err != nil {
		return err
	}
	if !preserveLegacy {
		s.storageRowKeyScratch = legacy
		if err := s.deleteAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], legacyPrev, legacyPrevExists, legacyPrevLoaded); err != nil {
			return err
		}
	}
	if s.shouldCaptureStoragePreimages() {
		s.recordStoragePreimage(addr, obj.accountKVGeneration, key, slot)
		if !preserveLegacy {
			s.recordStoragePreimage(addr, obj.accountKVGeneration, legacy[:], slot)
		}
	}
	return nil
}

// LegacyTVMStorageRowKey resolves a logical slot against current contract metadata.
func (s *StateDB) LegacyTVMStorageRowKey(addr tcommon.Address, slot tcommon.Hash) tcommon.Hash {
	return s.storageRowKey(addr, slot)
}

// ReadLegacyTVMStorageSlot resolves the physical row key and reads the backing
// row in a single stateObject lookup for callers that do not need the physical
// key beforehand (when StorageAliasCheck is inactive).
func (s *StateDB) ReadLegacyTVMStorageSlot(addr tcommon.Address, slot tcommon.Hash) (key, value tcommon.Hash, beforeNon32 []byte, hasBefore, before32, exists bool, err error) {
	s.recordObservedStorageSlot(addr, slot)
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return javaStorageRowKey(addr, slot, nil), tcommon.Hash{}, nil, false, false, false, nil
	}
	key, okKey := s.resolveStorageRowKeyForObject(obj, slot)
	if !okKey {
		return tcommon.Hash{}, tcommon.Hash{}, nil, false, false, false, s.Error()
	}
	value, beforeNon32, hasBefore, before32, exists, err = s.readLegacyTVMStorageRowForObject(obj, addr, slot, key)
	return key, value, beforeNon32, hasBefore, before32, exists, err
}

// ReadLegacyTVMStorageRow reads the backing row before the current TVM frame's
// slot cache is published. Present zero values remain distinguishable from misses.
// Standard 32-byte rows return beforeNon32 == nil with hasBefore == true so callers
// can reconstruct the exact pre-image from value[:] without a per-read clone.
func (s *StateDB) ReadLegacyTVMStorageRow(addr tcommon.Address, slot, key tcommon.Hash) (value tcommon.Hash, beforeNon32 []byte, hasBefore, before32, exists bool, err error) {
	s.recordObservedStorageSlot(addr, slot)
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return tcommon.Hash{}, nil, false, false, false, nil
	}
	return s.readLegacyTVMStorageRowForObject(obj, addr, slot, key)
}

func (s *StateDB) readLegacyTVMStorageRowForObject(obj *stateObject, addr tcommon.Address, slot, key tcommon.Hash) (value tcommon.Hash, beforeNon32 []byte, hasBefore, before32, exists bool, err error) {
	if _, dirty := obj.dirtyStorage[slot]; dirty {
		row := obj.storage[slot]
		// Authoritative local logical writes (including same-tx present-zero
		// slots prior to FinalizeTransaction) supersede earlier physical rows,
		// and are not the physical before-image.
		return row.value, nil, false, false, row.exists, nil
	}
	s.storageRowKeyScratch = key
	if entry, physical := lookupKVEntry(obj.kvDirty, kvdomains.ContractStorage, s.storageRowKeyScratch[:]); physical {
		if entry.deleted {
			return tcommon.Hash{}, nil, false, false, false, nil
		}
		value, err = decodeStorageValueHash("read legacy TVM row", entry.val)
		if err != nil {
			return tcommon.Hash{}, nil, false, false, false, s.recordStateError("read legacy TVM row", err)
		}
		if len(entry.val) == tcommon.HashLength {
			return value, nil, true, true, true, nil
		}
		return value, bytes.Clone(entry.val), true, false, true, nil
	}
	if obj.overrideClearedStorage {
		return tcommon.Hash{}, nil, false, false, false, nil
	}
	if hasFreshAccountKVGeneration(obj) {
		recordFreshAccountKVPointReadsAvoided(1)
		return tcommon.Hash{}, nil, false, false, false, nil
	}
	if cached, ok := obj.legacyStorageRows[key]; ok {
		if !cached.hot {
			cached.hot = true
			obj.legacyStorageRows[key] = cached
		}
		if !cached.exists {
			return tcommon.Hash{}, nil, false, false, false, nil
		}
		if cached.before32 {
			return cached.value, nil, true, true, true, nil
		}
		return cached.value, bytes.Clone(cached.beforeNon32), true, false, true, nil
	}
	// Never cache a filter-derived negative answer onto stateObject: always
	// re-evaluate overlays (or fall through to durable lookup) on future reads.
	if s.definitelyAbsentSolidifiedContractStorage(obj, addr, s.storageRowKeyScratch[:]) {
		return tcommon.Hash{}, nil, false, false, false, nil
	}
	raw, exists, err := s.readAccountKVLatestBorrowed(addr, obj.accountKVGeneration, kvdomains.ContractStorage, s.storageRowKeyScratch[:], true)
	if err != nil {
		return tcommon.Hash{}, nil, false, false, false, s.recordStateError(fmt.Sprintf("read rooted account kv %s domain=%d key=%x", addr.Hex(), kvdomains.ContractStorage, s.storageRowKeyScratch[:]), err)
	}
	if !exists {
		obj.cacheLegacyStorageRow(key, legacyPhysicalRow{})
		return tcommon.Hash{}, nil, false, false, false, nil
	}
	value, err = decodeStorageValueHash("read legacy TVM row", raw)
	if err != nil {
		return tcommon.Hash{}, nil, false, false, false, s.recordStateError("read legacy TVM row", err)
	}
	if len(raw) == tcommon.HashLength {
		obj.cacheLegacyStorageRow(key, legacyPhysicalRow{value: value, exists: true, before32: true})
		return value, nil, true, true, true, nil
	}
	owned := bytes.Clone(raw)
	obj.cacheLegacyStorageRow(key, legacyPhysicalRow{value: value, beforeNon32: owned, exists: true, before32: false})
	return value, bytes.Clone(owned), true, false, true, nil
}

// updateCommittedLegacyStorageRows advances obj.legacyStorageRows with the
// 32-byte ContractStorage mutations that just committed to durable latest state.
// All committed items are applied before enforcing maxStateObjectCachedStorageSlots
// via second-chance trimming so surviving hot entries are never left stale.
func updateCommittedLegacyStorageRows(obj *stateObject, items []kvCommitItem) {
	for _, item := range items {
		if item.domain != kvdomains.ContractStorage || len(item.logicalKey) != tcommon.HashLength {
			continue
		}
		var rowKey tcommon.Hash
		copy(rowKey[:], item.logicalKey)
		_, existed := obj.legacyStorageRows[rowKey]
		if item.entry.deleted {
			obj.cacheLegacyStorageRow(rowKey, legacyPhysicalRow{hot: existed})
		} else if len(item.entry.val) == tcommon.HashLength {
			var val tcommon.Hash
			copy(val[:], item.entry.val)
			obj.cacheLegacyStorageRow(rowKey, legacyPhysicalRow{value: val, exists: true, before32: true, hot: existed})
		} else if val, err := decodeStorageValueHash("cache committed legacy TVM row", item.entry.val); err == nil {
			obj.cacheLegacyStorageRow(rowKey, legacyPhysicalRow{value: val, beforeNon32: bytes.Clone(item.entry.val), exists: true, before32: false, hot: existed})
		} else {
			delete(obj.legacyStorageRows, rowKey)
		}
	}
	if len(obj.legacyStorageRows) > maxStateObjectCachedStorageSlots {
		obj.trimLegacyStorageRows(maxStateObjectCachedStorageSlots)
	}
}

// LegacyTVMStorageCommitter batches root-frame legacy physical storage commits
// for a single contract address, resolving the target stateObject once instead
// of once per dirty slot and skipping provably unchanged 32-byte writebacks
// (e.g. ReentrancyGuard lock 1->2->1).
type LegacyTVMStorageCommitter struct {
	s        *StateDB
	addr     tcommon.Address
	obj      *stateObject
	fastNoOp bool
}

// BeginLegacyTVMStorageCommit prepares a single-contract root commit handle.
func (s *StateDB) BeginLegacyTVMStorageCommit(addr tcommon.Address, allowNoOpSkip bool) LegacyTVMStorageCommitter {
	c := LegacyTVMStorageCommitter{
		s:    s,
		addr: addr,
	}
	if s.Error() == nil {
		c.obj = s.getStateObject(addr)
	}
	c.fastNoOp = allowNoOpSkip && c.obj != nil && !c.obj.deleted
	return c
}

// WriteRow publishes one legacy physical storage row through the batched
// contract handle, preserving exact WriteLegacyTVMStorageRow semantics.
func (c *LegacyTVMStorageCommitter) WriteRow(key, value, initialValue tcommon.Hash, hasBefore, before32 bool, beforeNon32 []byte) error {
	return c.writeRow(tcommon.Hash{}, false, key, value, initialValue, hasBefore, before32, beforeNon32)
}

// WriteRowWithSlot publishes one legacy physical storage row through the batched
// contract handle and, when storage-preimage recording is enabled, appends the
// journaled reverse mapping from key back to slot.
func (c *LegacyTVMStorageCommitter) WriteRowWithSlot(slot, key, value, initialValue tcommon.Hash, hasBefore, before32 bool, beforeNon32 []byte) error {
	return c.writeRow(slot, true, key, value, initialValue, hasBefore, before32, beforeNon32)
}

func (c *LegacyTVMStorageCommitter) writeRow(slot tcommon.Hash, recordSlot bool, key, value, initialValue tcommon.Hash, hasBefore, before32 bool, beforeNon32 []byte) error {
	s := c.s
	if err := s.Error(); err != nil {
		return err
	}
	if c.fastNoOp && len(c.obj.dirtyStorage) == 0 && hasBefore && before32 && value != (tcommon.Hash{}) && value == initialValue {
		if recordSlot && s.shouldCaptureStoragePreimages() && c.obj != nil {
			s.recordStoragePreimage(c.addr, c.obj.accountKVGeneration, key[:], slot)
		}
		return nil
	}
	s.storageRowKeyScratch = key
	if value == (tcommon.Hash{}) {
		obj := c.obj
		if obj == nil {
			return s.Error()
		}
		var err error
		if hasBefore {
			if before32 {
				prev := initialValue
				err = s.deleteAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], prev[:], true, true)
			} else {
				err = s.deleteAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], beforeNon32, true, true)
			}
		} else if !hasFreshAccountKVGeneration(obj) {
			if obj.overrideClearedStorage {
				err = s.deleteAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], nil, false, true)
			} else if cached, ok := obj.legacyStorageRows[key]; ok {
				if !cached.hot {
					cached.hot = true
					obj.legacyStorageRows[key] = cached
				}
				if !cached.exists {
					err = s.deleteAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], nil, false, true)
				} else if cached.before32 {
					prev := cached.value
					err = s.deleteAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], prev[:], true, true)
				} else {
					err = s.deleteAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], cached.beforeNon32, true, true)
				}
			} else {
				err = s.deleteAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], nil, false, false)
			}
		} else {
			err = s.deleteAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], nil, false, false)
		}
		if err != nil {
			return err
		}
		if recordSlot && s.shouldCaptureStoragePreimages() {
			s.recordStoragePreimage(c.addr, obj.accountKVGeneration, key[:], slot)
		}
		return nil
	}
	obj := c.obj
	var err error
	if obj == nil || obj.deleted {
		obj = s.getOrCreateAccount(c.addr)
		if obj == nil {
			if err := s.Error(); err != nil {
				return err
			}
			return fmt.Errorf("write legacy storage %s: create account failed", c.addr.Hex())
		}
		c.obj = obj
		s.storageRowValScratch = value
		err = s.setAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], s.storageRowValScratch[:], true, nil, false, true)
	} else {
		s.storageRowValScratch = value
		if hasBefore {
			if before32 {
				prev := initialValue
				err = s.setAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], s.storageRowValScratch[:], true, prev[:], true, true)
			} else {
				err = s.setAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], s.storageRowValScratch[:], true, beforeNon32, true, true)
			}
		} else if !hasFreshAccountKVGeneration(obj) {
			if obj.overrideClearedStorage {
				err = s.setAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], s.storageRowValScratch[:], true, nil, false, true)
			} else if cached, ok := obj.legacyStorageRows[key]; ok {
				if !cached.hot {
					cached.hot = true
					obj.legacyStorageRows[key] = cached
				}
				if !cached.exists {
					err = s.setAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], s.storageRowValScratch[:], true, nil, false, true)
				} else if cached.before32 {
					prev := cached.value
					err = s.setAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], s.storageRowValScratch[:], true, prev[:], true, true)
				} else {
					err = s.setAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], s.storageRowValScratch[:], true, cached.beforeNon32, true, true)
				}
			} else {
				err = s.setAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], s.storageRowValScratch[:], true, nil, false, false)
			}
		} else {
			err = s.setAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], s.storageRowValScratch[:], true, nil, false, false)
		}
	}
	if err != nil {
		return err
	}
	if recordSlot && s.shouldCaptureStoragePreimages() {
		s.recordStoragePreimage(c.addr, obj.accountKVGeneration, key[:], slot)
	}
	return nil
}

// WriteLegacyTVMStorageRow publishes a physical row at the root VM commit.
// The optional before-image carries exact bytes captured by the normal SLOAD.
func (s *StateDB) WriteLegacyTVMStorageRow(addr tcommon.Address, key, value tcommon.Hash, before []byte) error {
	if err := s.Error(); err != nil {
		return err
	}
	s.storageRowKeyScratch = key
	if value == (tcommon.Hash{}) {
		obj := s.getStateObject(addr)
		if obj == nil {
			return s.Error()
		}
		var err error
		if before != nil {
			err = s.deleteAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], before, true, true)
		} else if !hasFreshAccountKVGeneration(obj) {
			if obj.overrideClearedStorage {
				err = s.deleteAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], nil, false, true)
			} else if cached, ok := obj.legacyStorageRows[key]; ok {
				if !cached.hot {
					cached.hot = true
					obj.legacyStorageRows[key] = cached
				}
				if !cached.exists {
					err = s.deleteAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], nil, false, true)
				} else if cached.before32 {
					prev := cached.value
					err = s.deleteAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], prev[:], true, true)
				} else {
					err = s.deleteAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], cached.beforeNon32, true, true)
				}
			} else {
				err = s.deleteAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], nil, false, false)
			}
		} else {
			err = s.deleteAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], nil, false, false)
		}
		if err != nil {
			return err
		}
		return nil
	}
	s.storageRowValScratch = value
	obj := s.getOrCreateAccount(addr)
	if obj == nil {
		if err := s.Error(); err != nil {
			return err
		}
		return fmt.Errorf("write legacy storage %s: create account failed", addr.Hex())
	}
	if before != nil {
		return s.setAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], s.storageRowValScratch[:], true, before, true, true)
	}
	if !hasFreshAccountKVGeneration(obj) {
		if obj.overrideClearedStorage {
			return s.setAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], s.storageRowValScratch[:], true, nil, false, true)
		}
		if cached, ok := obj.legacyStorageRows[key]; ok {
			if !cached.hot {
				cached.hot = true
				obj.legacyStorageRows[key] = cached
			}
			if !cached.exists {
				return s.setAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], s.storageRowValScratch[:], true, nil, false, true)
			}
			if cached.before32 {
				prev := cached.value
				return s.setAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], s.storageRowValScratch[:], true, prev[:], true, true)
			}
			return s.setAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], s.storageRowValScratch[:], true, cached.beforeNon32, true, true)
		}
		return s.setAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], s.storageRowValScratch[:], true, nil, false, false)
	}
	return s.setAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, s.storageRowKeyScratch[:], s.storageRowValScratch[:], true, nil, false, false)
}

// definitelyAbsentSolidifiedContractStorage consults an attached solidified
// negative-SLOAD filter ONLY after proving that no uncommitted StateDB overlay,
// CommitScope pending batch, or unsolidified blockbuffer layer holds a mutation
// for (addr, obj.accountKVGeneration, logicalKey). Any uncertainty returns false
// and falls through to normal durable lookup (0.000% false negatives).
func (s *StateDB) definitelyAbsentSolidifiedContractStorage(obj *stateObject, addr tcommon.Address, logicalKey []byte) bool {
	if s == nil || obj == nil || obj.deleted || obj.created || obj.overrideClearedStorage || hasFreshAccountKVGeneration(obj) {
		return false
	}
	if len(obj.kvDirty) > 0 {
		if _, ok := lookupKVEntry(obj.kvDirty, kvdomains.ContractStorage, logicalKey); ok {
			return false
		}
	}
	if s.storageReadScope != nil {
		reader, ok := s.accountKVLatestReader.(*commitScopeLatestReader)
		if !ok || reader == nil || reader != s.storageReadScopeReader || reader.state != s {
			return false
		}
	}
	if s.accountKVLatestReader != nil {
		reader, ok := s.accountKVLatestReader.(*commitScopeLatestReader)
		if !ok || reader == nil || reader.writer == nil || reader.atomicScope != nil {
			return false
		}
		if buf, ok := reader.writer.index.(*blockbuffer.Buffer); ok {
			if s.accountKVIndex() != buf {
				return false
			}
		} else if !sameLatestStore(reader.writer.index, s.accountKVIndex()) {
			return false
		}
		if reader.writer.mayHavePendingKV(addr, kvdomains.ContractStorage) {
			if _, ok := reader.writer.pending[accountKVLatestPendingLookupKey(addr, obj.accountKVGeneration, kvdomains.ContractStorage, logicalKey)]; ok {
				return false
			}
		}
	}
	var scopeProber any
	if s.storageReadScope != nil {
		scopeProber = s.storageReadScope
	}
	return rawdb.DefinitelyAbsentSolidifiedContractStorage(s.accountKVIndex(), scopeProber, addr, obj.accountKVGeneration, logicalKey)
}
