package state

import (
	"encoding/binary"
	"fmt"
	"sort"

	common "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

var (
	accountOwnerPermissionKey   = []byte{0x00}
	accountWitnessPermissionKey = []byte{0x01}
	accountActivePermissionRoot = []byte{0x02}
	accountActivePermission2Key = []byte{0x02, 0x00, 0x00, 0x00, 0x02}
)

func accountActivePermissionKey(id int32) []byte {
	if id == 2 {
		return accountActivePermission2Key
	}
	var key [5]byte
	key[0] = accountActivePermissionRoot[0]
	binary.BigEndian.PutUint32(key[1:], uint32(id))
	return key[:]
}

func decodeAccountPermissionRow(key, value []byte) (*corepb.Permission, byte, error) {
	if len(key) != 1 && !(len(key) == 5 && key[0] == accountActivePermissionRoot[0]) {
		return nil, 0, fmt.Errorf("account permission key %x has invalid length/type", key)
	}
	permission, err := decodeAccountPermissionValue(value)
	if err != nil {
		return nil, 0, fmt.Errorf("decode account permission %x: %w", key, err)
	}
	return permission, key[0], nil
}

func clearAccountPermissionProto(pb *corepb.Account) {
	if pb == nil {
		return
	}
	pb.OwnerPermission = nil
	pb.WitnessPermission = nil
	pb.ActivePermission = nil
}

func clearAccountPermissionCaches(obj *stateObject) {
	if obj == nil {
		return
	}
	obj.accountPermissionPoint = nil
	obj.accountPermissionPointID = 0
	obj.accountPermissionPointLoaded = false
	obj.witnessPermissionSigner = common.Address{}
	obj.witnessPermissionSignerLoaded = false
}

// WitnessPermissionAddress returns the address authorized to sign blocks for
// addr. It mirrors java-tron AccountCapsule.getWitnessPermissionAddress while
// point-reading only permission id 1 instead of materializing every split
// account domain. The result is cached on the state object until a permission
// write, reset, or journal revert invalidates it.
func (s *StateDB) WitnessPermissionAddress(addr common.Address) common.Address {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return addr
	}
	if s.transactionVersionedReader == nil {
		if obj.accountPermissionsLoaded {
			return obj.account.WitnessPermissionAddress()
		}
		if obj.witnessPermissionSignerLoaded {
			return obj.witnessPermissionSigner
		}
	}
	permission, err := s.AccountPermissionByID(addr, 1)
	if err != nil {
		return addr
	}
	signer := addr
	if permission != nil && len(permission.GetKeys()) != 0 {
		signer = common.BytesToAddress(permission.GetKeys()[0].GetAddress())
	}
	if s.transactionVersionedReader == nil {
		obj.witnessPermissionSigner = signer
		obj.witnessPermissionSignerLoaded = true
	}
	return signer
}

// AccountPermissionByID returns one permission row without materializing the
// account's other split fields. Transaction envelope validation calls this for
// every transaction, so routing it through GetAccount would also load every
// asset, vote, stake, frozen-supply, and resource row owned by the account.
//
// The returned permission is read-only. Pending writes and deletes are visible
// because the decoding read merges the StateDB dirty overlay with the latest
// store while retaining the public GetAccountKV ownership boundary.
func accountPermissionRowKey(id int32) ([]byte, bool) {
	switch id {
	case 0:
		return accountOwnerPermissionKey, true
	case 1:
		return accountWitnessPermissionKey, true
	default:
		if id < 2 {
			return nil, false
		}
		return accountActivePermissionKey(id), true
	}
}

func (s *StateDB) AccountPermissionByID(addr common.Address, id int32) (_ *corepb.Permission, err error) {
	defer func() {
		if err != nil {
			err = s.recordStateError(fmt.Sprintf("read account permission %s id=%d", addr.Hex(), id), err)
		}
	}()
	key, valid := accountPermissionRowKey(id)
	if !valid {
		return nil, nil
	}
	obj := s.getStateObjectForField(addr, TransactionAccountFieldExistence)
	if obj == nil || obj.deleted {
		return nil, nil
	}
	return s.accountPermissionByKeyFromObject(obj, addr, id, key)
}

// AccountPermissionOrMissing checks account existence and resolves permission
// id in a single stateObject lookup for transaction envelope validation.
// The returned permission is read-only and must never be mutated by callers.
func (s *StateDB) AccountPermissionOrMissing(addr common.Address, id int32) (_ *corepb.Permission, exists bool, err error) {
	defer func() {
		if err != nil {
			err = s.recordStateError(fmt.Sprintf("read account permission %s id=%d", addr.Hex(), id), err)
		}
	}()
	obj := s.getStateObjectForField(addr, TransactionAccountFieldExistence)
	if obj == nil || obj.deleted {
		return nil, false, nil
	}
	key, valid := accountPermissionRowKey(id)
	if !valid {
		return nil, true, nil
	}
	perm, err := s.accountPermissionByKeyFromObject(obj, addr, id, key)
	if err != nil {
		return nil, true, err
	}
	return perm, true, nil
}

func (s *StateDB) accountPermissionByKeyFromObject(obj *stateObject, addr common.Address, id int32, key []byte) (*corepb.Permission, error) {
	// Cached permission materialization may outlive a transaction boundary.
	// Record the exact row before consulting it so a preceding permission update
	// still invalidates a worker result that hits the object cache.
	s.recordAccountKVRead(addr, kvdomains.AccountPermissionAux, key)

	// Reuse an already-materialized permission set. This preserves the existing
	// live-object semantics for callers that obtained and retained GetAccount's
	// account pointer earlier in the same StateDB lifecycle.
	if s.transactionVersionedReader == nil {
		if obj.accountPermissionsLoaded {
			switch id {
			case 0:
				return obj.account.OwnerPermission(), nil
			case 1:
				return obj.account.WitnessPermission(), nil
			default:
				for _, permission := range obj.account.ActivePermission() {
					if permission.GetId() == id {
						return permission, nil
					}
				}
				return nil, nil
			}
		}
		if obj.accountPermissionPointLoaded && obj.accountPermissionPointID == id {
			return obj.accountPermissionPoint, nil
		}
	}

	canUsePermCache := (id == 0 || id == 2) &&
		!obj.deleted &&
		s.supportsExecutionReadCaches() &&
		!hasFreshAccountKVGeneration(obj)
	var permDirty bool
	cacheKey := accountPermissionMissKey{addr: addr, id: id}
	if canUsePermCache {
		if len(obj.kvDirty) > 0 {
			_, permDirty = lookupKVEntry(obj.kvDirty, kvdomains.AccountPermissionAux, key)
		}
		if !permDirty {
			if entry, ok := s.lookupPermissionCache(cacheKey, obj.accountKVGeneration); ok {
				obj.accountPermissionPoint = entry.perm
				obj.accountPermissionPointID = id
				obj.accountPermissionPointLoaded = true
				return entry.perm, nil
			}
		}
	}

	value, exists, err := s.getAccountKVForDecodingFromObjectRecorded(obj, addr, kvdomains.AccountPermissionAux, key)
	if err != nil {
		return nil, err
	}
	if !exists {
		if canUsePermCache && !permDirty {
			s.storePermissionCache(cacheKey, accountPermissionCacheEntry{
				generation: obj.accountKVGeneration,
				perm:       nil,
			})
		}
		if s.transactionVersionedReader == nil {
			obj.accountPermissionPoint = nil
			obj.accountPermissionPointID = id
			obj.accountPermissionPointLoaded = true
		}
		return nil, nil
	}
	permission, _, err := decodeAccountPermissionRow(key, value)
	if err != nil {
		return nil, err
	}
	// Every writer stores an active row under its protobuf id. Treat a mismatch
	// as corrupted state instead of silently authorizing the wrong permission.
	if id >= 2 && permission.GetId() != id {
		return nil, fmt.Errorf("account active permission row %d contains id %d", id, permission.GetId())
	}
	if canUsePermCache && !permDirty &&
		len(value) <= maxCachedPermissionValueBytes &&
		len(permission.ProtoReflect().GetUnknown()) == 0 {
		s.storePermissionCache(cacheKey, accountPermissionCacheEntry{
			generation: obj.accountKVGeneration,
			perm:       permission,
		})
	}
	if s.transactionVersionedReader == nil {
		obj.accountPermissionPoint = permission
		obj.accountPermissionPointID = id
		obj.accountPermissionPointLoaded = true
	}
	return permission, nil
}

func (s *StateDB) lookupPermissionCache(key accountPermissionMissKey, generation uint64) (accountPermissionCacheEntry, bool) {
	if len(s.defaultPermissionMissCache) > 0 {
		if entry, ok := s.defaultPermissionMissCache[key]; ok {
			if entry.generation == generation {
				return entry, true
			}
			return accountPermissionCacheEntry{}, false
		}
	}
	if len(s.defaultPermissionMissCachePrev) > 0 {
		if entry, ok := s.defaultPermissionMissCachePrev[key]; ok && entry.generation == generation {
			s.storePermissionCache(key, entry)
			return entry, true
		}
	}
	return accountPermissionCacheEntry{}, false
}

func (s *StateDB) storePermissionCache(key accountPermissionMissKey, entry accountPermissionCacheEntry) {
	if s.defaultPermissionMissCache == nil {
		s.defaultPermissionMissCache = make(map[accountPermissionMissKey]accountPermissionCacheEntry)
	} else if len(s.defaultPermissionMissCache) >= maxDefaultPermissionMissCacheEntries {
		// Rotate hot -> warm bank and reuse the evicted warm map's backing
		// buckets via clear() so steady-state sync avoids repeated table growth.
		evicted := s.defaultPermissionMissCachePrev
		s.defaultPermissionMissCachePrev = s.defaultPermissionMissCache
		if evicted != nil {
			clear(evicted)
			s.defaultPermissionMissCache = evicted
		} else {
			s.defaultPermissionMissCache = make(map[accountPermissionMissKey]accountPermissionCacheEntry, 256)
		}
	}
	s.defaultPermissionMissCache[key] = entry
}

func (s *StateDB) materializeAccountPermissions(obj *stateObject) (err error) {
	if obj == nil || obj.account == nil || (obj.accountPermissionsLoaded && s.transactionVersionedReader == nil) {
		return nil
	}
	defer func() {
		if err != nil {
			err = s.recordStateError(fmt.Sprintf("materialize account permissions %s", obj.address.Hex()), err)
		}
	}()
	pb := obj.account.Proto()
	clearAccountPermissionProto(pb)
	if err := s.IterateAccountKV(obj.address, kvdomains.AccountPermissionAux, nil, func(key, value []byte) (bool, error) {
		permission, kind, err := decodeAccountPermissionRow(key, value)
		if err != nil {
			return false, err
		}
		switch kind {
		case accountOwnerPermissionKey[0]:
			pb.OwnerPermission = permission
		case accountWitnessPermissionKey[0]:
			pb.WitnessPermission = permission
		case accountActivePermissionRoot[0]:
			pb.ActivePermission = append(pb.ActivePermission, permission)
		default:
			return false, fmt.Errorf("unknown account permission key %x", key)
		}
		return true, nil
	}); err != nil {
		clearAccountPermissionProto(pb)
		return err
	}
	sort.Slice(pb.ActivePermission, func(i, j int) bool {
		return pb.ActivePermission[i].GetId() < pb.ActivePermission[j].GetId()
	})
	if s.transactionVersionedReader == nil {
		obj.accountPermissionsLoaded = true
	}
	obj.accountPermissionPoint = nil
	obj.accountPermissionPointID = 0
	obj.accountPermissionPointLoaded = false
	return nil
}

func (s *StateDB) writeAccountPermissionRow(obj *stateObject, key []byte, permission *corepb.Permission) error {
	if permission == nil {
		return s.DeleteAccountKV(obj.address, kvdomains.AccountPermissionAux, key)
	}
	value, err := appendAccountPermission(s.accountRowMarshalScratch[:0], permission)
	if err != nil {
		return err
	}
	return s.SetAccountKV(obj.address, kvdomains.AccountPermissionAux, key, value)
}

func (s *StateDB) writeAccountPermissions(obj *stateObject, owner, witness *corepb.Permission, actives []*corepb.Permission) error {
	if obj == nil || obj.account == nil {
		return nil
	}
	if err := s.writeAccountPermissionRow(obj, accountOwnerPermissionKey, owner); err != nil {
		return err
	}
	if err := s.writeAccountPermissionRow(obj, accountWitnessPermissionKey, witness); err != nil {
		return err
	}
	if err := s.DeleteAccountKVPrefix(obj.address, kvdomains.AccountPermissionAux, accountActivePermissionRoot); err != nil {
		return err
	}
	for _, permission := range actives {
		if permission == nil {
			continue
		}
		if err := s.writeAccountPermissionRow(obj, accountActivePermissionKey(permission.GetId()), permission); err != nil {
			return err
		}
	}
	clearAccountPermissionProto(obj.account.Proto())
	obj.accountPermissionsLoaded = false
	clearAccountPermissionCaches(obj)
	return nil
}
