package state

import (
	"bytes"
	"fmt"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func (s *StateDB) readSystemDelegation(key []byte) ([]byte, bool) {
	raw, ok, err := s.readSystemDelegationWithError(key)
	if err != nil {
		s.recordStateError(fmt.Sprintf("read system delegation key=%x", key), err)
		return nil, false
	}
	if !ok {
		return nil, false
	}
	return raw, true
}

func (s *StateDB) readSystemDelegationWithError(key []byte) ([]byte, bool, error) {
	return s.GetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDelegation, key)
}

// readSystemDelegationForDecoding borrows durable bytes from active read scopes
// when available. Callers must decode/copy immediately before returning or
// performing another KV read.
func (s *StateDB) readSystemDelegationForDecoding(key []byte) ([]byte, bool) {
	raw, ok, err := s.readSystemDelegationForDecodingWithError(key)
	if err != nil {
		s.recordStateError(fmt.Sprintf("read system delegation key=%x", key), err)
		return nil, false
	}
	if !ok {
		return nil, false
	}
	return raw, true
}

func (s *StateDB) readSystemDelegationForDecodingWithError(key []byte) ([]byte, bool, error) {
	return s.getAccountKVForDecoding(tcommon.SystemAccountAddress, kvdomains.SystemDelegation, key)
}

func (s *StateDB) writeSystemDelegation(key, value []byte) error {
	return s.SetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDelegation, key, value)
}

func (s *StateDB) writeSystemDelegationWithPrev(key, value, prevValue []byte, prevExists, prevLoaded bool) error {
	if !prevLoaded || s.transactionVersionedReader != nil {
		return s.SetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDelegation, key, value)
	}
	if err := s.Error(); err != nil {
		return err
	}
	obj := s.getOrCreateAccountForField(tcommon.SystemAccountAddress, TransactionAccountFieldExistence)
	if obj == nil {
		if err := s.Error(); err != nil {
			return err
		}
		return fmt.Errorf("account kv: create account %s failed", tcommon.SystemAccountAddress.Hex())
	}
	return s.setAccountKVForObjectWithPrev(obj, kvdomains.SystemDelegation, key, value, true, prevValue, prevExists, true)
}

func (s *StateDB) deleteSystemDelegation(key []byte) error {
	return s.DeleteAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDelegation, key)
}

func (s *StateDB) deleteSystemDelegationWithPrev(key, prevValue []byte, prevExists, prevLoaded bool) error {
	if !prevLoaded || s.transactionVersionedReader != nil {
		return s.DeleteAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDelegation, key)
	}
	if err := s.Error(); err != nil {
		return err
	}
	obj := s.getStateObject(tcommon.SystemAccountAddress)
	if obj == nil || stateObjectIsCleanCommittedTombstone(obj) {
		return nil
	}
	return s.deleteAccountKVForObjectWithPrev(obj, kvdomains.SystemDelegation, key, prevValue, prevExists, true)
}

func (s *StateDB) ReadDelegatedResource(from, to tcommon.Address) *rawdb.DelegatedResource {
	var out *rawdb.DelegatedResource
	merge := func(dr *rawdb.DelegatedResource) {
		if dr == nil {
			return
		}
		if out == nil {
			out = &rawdb.DelegatedResource{From: from, To: to}
		}
		out.FrozenBalanceForBandwidth += dr.FrozenBalanceForBandwidth
		out.FrozenBalanceForEnergy += dr.FrozenBalanceForEnergy
		if dr.ExpireTimeForBandwidth > out.ExpireTimeForBandwidth {
			out.ExpireTimeForBandwidth = dr.ExpireTimeForBandwidth
		}
		if dr.ExpireTimeForEnergy > out.ExpireTimeForEnergy {
			out.ExpireTimeForEnergy = dr.ExpireTimeForEnergy
		}
	}
	merge(s.ReadDelegatedResourceLegacy(from, to))
	merge(s.ReadDelegatedResourceV2(from, to, false))
	merge(s.ReadDelegatedResourceV2(from, to, true))
	return out
}

func (s *StateDB) ReadDelegatedResourceStrict(from, to tcommon.Address) (*rawdb.DelegatedResource, bool, error) {
	var out *rawdb.DelegatedResource
	seen := false
	merge := func(dr *rawdb.DelegatedResource, ok bool, err error) (bool, error) {
		if err != nil {
			return ok, err
		}
		if !ok || dr == nil {
			return false, nil
		}
		seen = true
		if out == nil {
			out = &rawdb.DelegatedResource{From: from, To: to}
		}
		out.FrozenBalanceForBandwidth += dr.FrozenBalanceForBandwidth
		out.FrozenBalanceForEnergy += dr.FrozenBalanceForEnergy
		if dr.ExpireTimeForBandwidth > out.ExpireTimeForBandwidth {
			out.ExpireTimeForBandwidth = dr.ExpireTimeForBandwidth
		}
		if dr.ExpireTimeForEnergy > out.ExpireTimeForEnergy {
			out.ExpireTimeForEnergy = dr.ExpireTimeForEnergy
		}
		return true, nil
	}
	if rowOK, err := merge(s.ReadDelegatedResourceLegacyStrict(from, to)); err != nil {
		return nil, seen || rowOK, err
	}
	if rowOK, err := merge(s.ReadDelegatedResourceV2Strict(from, to, false)); err != nil {
		return nil, seen || rowOK, err
	}
	if rowOK, err := merge(s.ReadDelegatedResourceV2Strict(from, to, true)); err != nil {
		return nil, seen || rowOK, err
	}
	return out, seen, nil
}

func (s *StateDB) ReadDelegatedResourceLegacy(from, to tcommon.Address) *rawdb.DelegatedResource {
	return s.readDelegatedResourceByKey(rawdb.DelegatedResourceStateKey(from, to))
}

func (s *StateDB) ReadDelegatedResourceLegacyStrict(from, to tcommon.Address) (*rawdb.DelegatedResource, bool, error) {
	return s.readDelegatedResourceByKeyStrict(rawdb.DelegatedResourceStateKey(from, to), "delegated resource legacy")
}

func (s *StateDB) ReadDelegatedResourceV2(from, to tcommon.Address, locked bool) *rawdb.DelegatedResource {
	return s.readDelegatedResourceByKey(rawdb.AppendDelegatedResourceV2StateKey(s.delegKeyScratch[:0], from, to, locked))
}

// ReadDelegatedResourceV2WithPrev decodes a V2 delegation row and also returns
// an owned copy of its exact stored bytes when present so the same transaction
// can pass the pre-image directly to WriteDelegatedResourceV2WithPrev or
// DeleteDelegatedResourceV2WithPrev without a second KV lookup.
func (s *StateDB) ReadDelegatedResourceV2WithPrev(from, to tcommon.Address, locked bool) (dr *rawdb.DelegatedResource, prev []byte, prevExists, prevLoaded bool) {
	key := rawdb.AppendDelegatedResourceV2StateKey(s.delegKeyScratch[:0], from, to, locked)
	data, ok, err := s.readSystemDelegationForDecodingWithError(key)
	if err != nil {
		s.recordStateError(fmt.Sprintf("read system delegation key=%x", key), err)
		return nil, nil, false, false
	}
	if !ok {
		return nil, nil, false, s.transactionVersionedReader == nil
	}
	if len(data) == 0 {
		s.recordStateError(fmt.Sprintf("decode delegated resource key=%x", key), fmt.Errorf("empty value"))
		return nil, nil, false, false
	}
	dr, err = decodeDelegatedResource(data)
	if err != nil {
		s.recordStateError(fmt.Sprintf("decode delegated resource key=%x", key), err)
		return nil, nil, false, false
	}
	if s.transactionVersionedReader == nil {
		prev = bytes.Clone(data)
		prevExists = true
		prevLoaded = true
	}
	return dr, prev, prevExists, prevLoaded
}

func (s *StateDB) ReadDelegatedResourceV2Strict(from, to tcommon.Address, locked bool) (*rawdb.DelegatedResource, bool, error) {
	return s.readDelegatedResourceByKeyStrict(rawdb.AppendDelegatedResourceV2StateKey(s.delegKeyScratch[:0], from, to, locked), fmt.Sprintf("delegated resource v2 locked=%v", locked))
}

func (s *StateDB) readDelegatedResourceByKey(key []byte) *rawdb.DelegatedResource {
	data, ok := s.readSystemDelegationForDecoding(key)
	if !ok {
		return nil
	}
	if len(data) == 0 {
		s.recordStateError(fmt.Sprintf("decode delegated resource key=%x", key), fmt.Errorf("empty value"))
		return nil
	}
	dr, err := decodeDelegatedResource(data)
	if err != nil {
		s.recordStateError(fmt.Sprintf("decode delegated resource key=%x", key), err)
		return nil
	}
	return dr
}

func (s *StateDB) readDelegatedResourceByKeyStrict(key []byte, context string) (*rawdb.DelegatedResource, bool, error) {
	data, ok, err := s.readSystemDelegationForDecodingWithError(key)
	if err != nil || !ok {
		return nil, ok, err
	}
	dr, err := decodeDelegatedResource(data)
	if err != nil {
		return nil, true, fmt.Errorf("decode %s: %w", context, err)
	}
	return dr, true, nil
}

func (s *StateDB) WriteDelegatedResourceLegacy(from, to tcommon.Address, dr *rawdb.DelegatedResource) error {
	return s.writeDelegatedResourceByKey(rawdb.DelegatedResourceStateKey(from, to), dr)
}

func (s *StateDB) WriteDelegatedResourceV2(from, to tcommon.Address, locked bool, dr *rawdb.DelegatedResource) error {
	return s.writeDelegatedResourceByKey(rawdb.AppendDelegatedResourceV2StateKey(s.delegKeyScratch[:0], from, to, locked), dr)
}

func (s *StateDB) WriteDelegatedResourceV2WithPrev(from, to tcommon.Address, locked bool, dr *rawdb.DelegatedResource, prev []byte, prevExists, prevLoaded bool) error {
	val := appendCanonicalDelegatedResource(s.delegValScratch[:0], dr)
	return s.writeSystemDelegationWithPrev(rawdb.AppendDelegatedResourceV2StateKey(s.delegKeyScratch[:0], from, to, locked), val, prev, prevExists, prevLoaded)
}

func (s *StateDB) writeDelegatedResourceByKey(key []byte, dr *rawdb.DelegatedResource) error {
	return s.writeSystemDelegation(key, appendCanonicalDelegatedResource(s.delegValScratch[:0], dr))
}

func (s *StateDB) DeleteDelegatedResourceLegacy(from, to tcommon.Address) error {
	return s.deleteSystemDelegation(rawdb.DelegatedResourceStateKey(from, to))
}

func (s *StateDB) DeleteDelegatedResourceV2(from, to tcommon.Address, locked bool) error {
	return s.deleteSystemDelegation(rawdb.AppendDelegatedResourceV2StateKey(s.delegKeyScratch[:0], from, to, locked))
}

func (s *StateDB) DeleteDelegatedResourceV2WithPrev(from, to tcommon.Address, locked bool, prev []byte, prevExists, prevLoaded bool) error {
	return s.deleteSystemDelegationWithPrev(rawdb.AppendDelegatedResourceV2StateKey(s.delegKeyScratch[:0], from, to, locked), prev, prevExists, prevLoaded)
}

func (s *StateDB) UnlockExpiredDelegatedResource(from, to tcommon.Address, now int64) error {
	_, _, _, err := s.UnlockExpiredDelegatedResourceResult(from, to, now)
	return err
}

// UnlockExpiredDelegatedResourceResult reconciles expired locked delegations into
// the unlocked row and returns the resulting rows (along with whether unlocked was
// already loaded) so callers do not issue duplicate V2 reads.
func (s *StateDB) UnlockExpiredDelegatedResourceResult(from, to tcommon.Address, now int64) (unlocked, locked *rawdb.DelegatedResource, unlockedLoaded bool, err error) {
	unlocked, _, _, _, locked, unlockedLoaded, err = s.UnlockExpiredDelegatedResourceWithPreloaded(from, to, now, nil, nil, false, false, false, nil, nil, false, false, false)
	return unlocked, locked, unlockedLoaded, err
}

// UnlockExpiredDelegatedResourceWithPreloaded behaves identically to
// UnlockExpiredDelegatedResourceResult while optionally reusing preloaded
// unlocked/locked rows from the same transaction's Validate step. It also
// returns the unlocked row's pre-image metadata when known so the caller can
// write or delete the unlocked row without a redundant KV read.
func (s *StateDB) UnlockExpiredDelegatedResourceWithPreloaded(
	from, to tcommon.Address,
	now int64,
	preUnlocked *rawdb.DelegatedResource,
	preUnlockedPrev []byte,
	preUnlockedPrevExists, preUnlockedPrevLoaded, preUnlockedLoaded bool,
	preLocked *rawdb.DelegatedResource,
	preLockedPrev []byte,
	preLockedPrevExists, preLockedPrevLoaded, preLockedLoaded bool,
) (unlocked *rawdb.DelegatedResource, unlockedPrev []byte, unlockedPrevExists, unlockedPrevLoaded bool, locked *rawdb.DelegatedResource, unlockedLoaded bool, err error) {
	var (
		lockResource   *rawdb.DelegatedResource
		lockPrev       []byte
		lockPrevExists bool
		lockPrevLoaded bool
	)
	if preLockedLoaded && s.transactionVersionedReader == nil {
		if s.transactionAccess != nil {
			s.recordAccountKVRead(tcommon.SystemAccountAddress, kvdomains.SystemDelegation, rawdb.AppendDelegatedResourceV2StateKey(s.delegKeyScratch[:0], from, to, true))
		}
		lockResource = preLocked
		lockPrev = preLockedPrev
		lockPrevExists = preLockedPrevExists
		lockPrevLoaded = preLockedPrevLoaded
	} else {
		lockResource, lockPrev, lockPrevExists, lockPrevLoaded = s.ReadDelegatedResourceV2WithPrev(from, to, true)
	}
	if lockResource == nil {
		if preUnlockedLoaded && s.transactionVersionedReader == nil {
			return preUnlocked, preUnlockedPrev, preUnlockedPrevExists, preUnlockedPrevLoaded, nil, true, nil
		}
		return nil, nil, false, false, nil, false, nil
	}
	if lockResource.ExpireTimeForEnergy >= now && lockResource.ExpireTimeForBandwidth >= now {
		if preUnlockedLoaded && s.transactionVersionedReader == nil {
			return preUnlocked, preUnlockedPrev, preUnlockedPrevExists, preUnlockedPrevLoaded, lockResource, true, nil
		}
		return nil, nil, false, false, lockResource, false, nil
	}

	var (
		unlockResource   *rawdb.DelegatedResource
		unlockPrev       []byte
		unlockPrevExists bool
		unlockPrevLoaded bool
	)
	if preUnlockedLoaded && s.transactionVersionedReader == nil {
		if s.transactionAccess != nil {
			s.recordAccountKVRead(tcommon.SystemAccountAddress, kvdomains.SystemDelegation, rawdb.AppendDelegatedResourceV2StateKey(s.delegKeyScratch[:0], from, to, false))
		}
		unlockResource = preUnlocked
		unlockPrev = preUnlockedPrev
		unlockPrevExists = preUnlockedPrevExists
		unlockPrevLoaded = preUnlockedPrevLoaded
	} else {
		unlockResource, unlockPrev, unlockPrevExists, unlockPrevLoaded = s.ReadDelegatedResourceV2WithPrev(from, to, false)
	}
	if unlockResource == nil {
		unlockResource = &rawdb.DelegatedResource{From: from, To: to}
	}
	if lockResource.ExpireTimeForEnergy < now {
		unlockResource.FrozenBalanceForEnergy += lockResource.FrozenBalanceForEnergy
		lockResource.FrozenBalanceForEnergy = 0
		lockResource.ExpireTimeForEnergy = 0
	}
	if lockResource.ExpireTimeForBandwidth < now {
		unlockResource.FrozenBalanceForBandwidth += lockResource.FrozenBalanceForBandwidth
		lockResource.FrozenBalanceForBandwidth = 0
		lockResource.ExpireTimeForBandwidth = 0
	}
	if lockResource.FrozenBalanceForBandwidth == 0 && lockResource.FrozenBalanceForEnergy == 0 {
		if err := s.DeleteDelegatedResourceV2WithPrev(from, to, true, lockPrev, lockPrevExists, lockPrevLoaded); err != nil {
			return nil, nil, false, false, nil, true, err
		}
		locked = nil
	} else {
		if err := s.WriteDelegatedResourceV2WithPrev(from, to, true, lockResource, lockPrev, lockPrevExists, lockPrevLoaded); err != nil {
			return nil, nil, false, false, nil, true, err
		}
		locked = lockResource
	}
	if err := s.WriteDelegatedResourceV2WithPrev(from, to, false, unlockResource, unlockPrev, unlockPrevExists, unlockPrevLoaded); err != nil {
		return nil, nil, false, false, locked, true, err
	}
	// unlocked row is now dirty in obj.kvDirty; subsequent writes/deletes in the
	// same tx inherit prev from kvDirty without re-reading storage.
	return unlockResource, nil, false, false, locked, true, nil
}

func (s *StateDB) WriteDelegationIndex(from tcommon.Address, receivers []tcommon.Address) error {
	buf := make([]byte, tcommon.AddressLength*len(receivers))
	for i, r := range receivers {
		copy(buf[i*tcommon.AddressLength:], r[:])
	}
	return s.writeSystemDelegation(rawdb.DelegationIndexStateKey(from), buf)
}

func (s *StateDB) ReadDelegationIndex(from tcommon.Address) []tcommon.Address {
	data, ok := s.readSystemDelegationForDecoding(rawdb.DelegationIndexStateKey(from))
	if !ok {
		return nil
	}
	if len(data) == 0 {
		return nil
	}
	if len(data)%tcommon.AddressLength != 0 {
		s.recordStateError(fmt.Sprintf("decode delegation index %s", from.Hex()), fmt.Errorf("length %d, want multiple of %d", len(data), tcommon.AddressLength))
		return nil
	}
	count := len(data) / tcommon.AddressLength
	addrs := make([]tcommon.Address, count)
	for i := range addrs {
		copy(addrs[i][:], data[i*tcommon.AddressLength:])
	}
	return addrs
}

func (s *StateDB) ReadDelegationIndexStrict(from tcommon.Address) ([]tcommon.Address, error) {
	data, ok, err := s.readSystemDelegationForDecodingWithError(rawdb.DelegationIndexStateKey(from))
	if err != nil || !ok || len(data) == 0 {
		return nil, err
	}
	if len(data)%tcommon.AddressLength != 0 {
		return nil, fmt.Errorf("delegation index for %x has malformed length %d, want multiple of %d", from, len(data), tcommon.AddressLength)
	}
	count := len(data) / tcommon.AddressLength
	addrs := make([]tcommon.Address, count)
	for i := range addrs {
		copy(addrs[i][:], data[i*tcommon.AddressLength:])
	}
	return addrs, nil
}

func (s *StateDB) ReadDrAccountIndexLegacy(account []byte) *corepb.DelegatedResourceAccountIndex {
	record, _, err := s.ReadDrAccountIndexLegacyStrict(account)
	if err != nil {
		s.recordStateError(fmt.Sprintf("decode dr account index legacy %x", account), err)
		return nil
	}
	return record
}

func (s *StateDB) ReadDrAccountIndexLegacyStrict(account []byte) (*corepb.DelegatedResourceAccountIndex, bool, error) {
	return ReadPagedDelegationIndex(account, s.readSystemDelegationForDecodingWithError)
}

func (s *StateDB) WriteDrAccountIndexLegacyDelegate(from, to []byte) error {
	if len(from) == 0 || len(to) == 0 {
		return fmt.Errorf("dr account index: empty address (from=%d to=%d)", len(from), len(to))
	}
	if err := s.Error(); err != nil {
		return err
	}
	// The legacy implementation reads both records before either write. For
	// self-edges, the second independent image overwrites the first; retain that
	// exact behavior instead of aliasing a single cached message.
	if bytes.Equal(from, to) {
		legacyDelegationBypasses.Inc(1)
		entry, exists, err := s.loadLegacyDelegation(from)
		if err != nil {
			return err
		}
		contains := legacyDelegationPagesContains(entry.pages.from, entry.fromSet, from)
		if !exists || !contains {
			return s.changeLegacyDelegation(entry, from, true, false)
		}
		return nil
	}

	fromEntry, fromExists, err := s.loadLegacyDelegation(from)
	if err != nil {
		return err
	}
	toEntry, toExists, err := s.loadLegacyDelegation(to)
	if err != nil {
		return err
	}
	if !fromExists || !legacyDelegationPagesContains(fromEntry.pages.to, fromEntry.toSet, to) {
		if err := s.changeLegacyDelegation(fromEntry, to, false, false); err != nil {
			return err
		}
	} else {
		legacyDelegationNoops.Inc(1)
	}
	if !toExists || !legacyDelegationPagesContains(toEntry.pages.from, toEntry.fromSet, from) {
		return s.changeLegacyDelegation(toEntry, from, true, false)
	}
	legacyDelegationNoops.Inc(1)
	return s.Error()
}

func (s *StateDB) WriteDrAccountIndexLegacyUnDelegate(from, to []byte) error {
	if len(from) == 0 || len(to) == 0 {
		return fmt.Errorf("dr account index: empty address")
	}
	if err := s.Error(); err != nil {
		return err
	}
	if bytes.Equal(from, to) {
		legacyDelegationBypasses.Inc(1)
		entry, exists, err := s.loadLegacyDelegation(from)
		if err != nil {
			return err
		}
		contains := legacyDelegationPagesContains(entry.pages.from, entry.fromSet, from)
		if exists && contains {
			return s.changeLegacyDelegation(entry, from, true, true)
		}
		return nil
	}

	fromEntry, fromExists, err := s.loadLegacyDelegation(from)
	if err != nil {
		return err
	}
	toEntry, toExists, err := s.loadLegacyDelegation(to)
	if err != nil {
		return err
	}
	if fromExists && legacyDelegationPagesContains(fromEntry.pages.to, fromEntry.toSet, to) {
		if err := s.changeLegacyDelegation(fromEntry, to, false, true); err != nil {
			return err
		}
	} else {
		legacyDelegationNoops.Inc(1)
	}
	if toExists && legacyDelegationPagesContains(toEntry.pages.from, toEntry.fromSet, from) {
		return s.changeLegacyDelegation(toEntry, from, true, true)
	}
	legacyDelegationNoops.Inc(1)
	return s.Error()
}

func (s *StateDB) ConvertDrAccountIndexLegacy(account []byte) error {
	rec, _, err := s.ReadDrAccountIndexLegacyStrict(account)
	if err != nil {
		return err
	}
	if rec == nil {
		return nil
	}
	for i, to := range rec.ToAccounts {
		if err := s.WriteDrAccountIndexDelegate(false, account, to, int64(i+1)); err != nil {
			return err
		}
	}
	for i, from := range rec.FromAccounts {
		if err := s.WriteDrAccountIndexDelegate(false, from, account, int64(i+1)); err != nil {
			return err
		}
	}
	return s.deleteDrAccountIndexLegacy(account)
}

func (s *StateDB) WriteDrAccountIndexDelegate(v2 bool, from, to []byte, timestamp int64) error {
	if len(from) == 0 || len(to) == 0 {
		return fmt.Errorf("dr account index: empty address (from=%d to=%d)", len(from), len(to))
	}
	fromDir, toDir := rawdb.DrAccIdxV1From, rawdb.DrAccIdxV1To
	if v2 {
		fromDir, toDir = rawdb.DrAccIdxV2From, rawdb.DrAccIdxV2To
	}

	fromPayload := statecodec.AppendDelegationIndexEntry(s.accountRowMarshalScratch[:0], to, timestamp)
	if err := s.writeSystemDelegation(rawdb.AppendDrAccountIndexStateKey(s.delegKeyScratch[:0], fromDir, from, to), fromPayload); err != nil {
		return err
	}

	toPayload := statecodec.AppendDelegationIndexEntry(s.accountRowMarshalScratch[:0], from, timestamp)
	return s.writeSystemDelegation(rawdb.AppendDrAccountIndexStateKey(s.delegKeyScratch[:0], toDir, to, from), toPayload)
}

func (s *StateDB) WriteDrAccountIndexUnDelegate(v2 bool, from, to []byte) error {
	if len(from) == 0 || len(to) == 0 {
		return fmt.Errorf("dr account index: empty address")
	}
	fromDir, toDir := rawdb.DrAccIdxV1From, rawdb.DrAccIdxV1To
	if v2 {
		fromDir, toDir = rawdb.DrAccIdxV2From, rawdb.DrAccIdxV2To
	}
	if err := s.deleteSystemDelegation(rawdb.AppendDrAccountIndexStateKey(s.delegKeyScratch[:0], fromDir, from, to)); err != nil {
		return err
	}
	return s.deleteSystemDelegation(rawdb.AppendDrAccountIndexStateKey(s.delegKeyScratch[:0], toDir, to, from))
}

func (s *StateDB) ReadDrAccountIndexEntry(dir rawdb.DrAccIdxDirection, anchor, counterparty []byte) *corepb.DelegatedResourceAccountIndex {
	data, ok := s.readSystemDelegationForDecoding(rawdb.AppendDrAccountIndexStateKey(s.delegKeyScratch[:0], dir, anchor, counterparty))
	if !ok {
		return nil
	}
	if len(data) == 0 {
		s.recordStateError(fmt.Sprintf("decode dr account index entry dir=%d anchor=%x counterparty=%x", dir, anchor, counterparty), fmt.Errorf("empty value"))
		return nil
	}
	rec, err := statecodec.UnmarshalDelegationIndex(data)
	if err != nil {
		s.recordStateError(fmt.Sprintf("decode dr account index entry dir=%d anchor=%x counterparty=%x", dir, anchor, counterparty), err)
		return nil
	}
	return rec
}

func (s *StateDB) ReadDrAccountIndexEntryStrict(dir rawdb.DrAccIdxDirection, anchor, counterparty []byte) (*corepb.DelegatedResourceAccountIndex, bool, error) {
	return s.readDrAccountIndexByKeyStrict(rawdb.AppendDrAccountIndexStateKey(s.delegKeyScratch[:0], dir, anchor, counterparty), fmt.Sprintf("dr account index entry dir=%d", dir))
}

func (s *StateDB) readDrAccountIndexByKeyStrict(key []byte, context string) (*corepb.DelegatedResourceAccountIndex, bool, error) {
	data, ok, err := s.readSystemDelegationForDecodingWithError(key)
	if err != nil || !ok {
		return nil, ok, err
	}
	rec, err := statecodec.UnmarshalDelegationIndex(data)
	if err != nil {
		return nil, true, fmt.Errorf("decode %s: %w", context, err)
	}
	return rec, true, nil
}

func (s *StateDB) IterateDrAccountIndex(dir rawdb.DrAccIdxDirection, anchor []byte, fn func(counterparty []byte, rec *corepb.DelegatedResourceAccountIndex) error) error {
	prefix := rawdb.DrAccountIndexAnchorStatePrefix(dir, anchor)
	return s.IterateAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDelegation, prefix, func(key, value []byte) (bool, error) {
		counterparty := append([]byte(nil), key[len(prefix):]...)
		rec, err := statecodec.UnmarshalDelegationIndex(value)
		if err != nil {
			return false, fmt.Errorf("dr account index: decode %x: %w", key, err)
		}
		if err := fn(counterparty, rec); err != nil {
			return false, err
		}
		return true, nil
	})
}

func appendUniqueDelegationAccount(list [][]byte, account []byte) [][]byte {
	for _, existing := range list {
		if string(existing) == string(account) {
			return list
		}
	}
	return append(list, append([]byte(nil), account...))
}

func removeDelegationAccount(list [][]byte, account []byte) [][]byte {
	out := list[:0]
	for _, existing := range list {
		if string(existing) != string(account) {
			out = append(out, existing)
		}
	}
	return out
}
