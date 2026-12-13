package state

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

type transactionVersionedStorageKey struct {
	address tcommon.Address
	key     tcommon.Hash
}

// SetTransactionVersionedValueReader binds a speculative StateDB to one
// immutable transaction boundary. Local writes made after binding still win:
// account objects and account-KV dirty rows are consulted before this reader.
func (s *StateDB) SetTransactionVersionedValueReader(reader TransactionVersionedValueReader, txIndex int) {
	if s == nil {
		return
	}
	s.clearLegacyDelegationCache()
	s.clearLegacyStorageRowCache()
	if reader != nil || s.transactionVersionedReader != nil {
		for addr, obj := range s.stateObjects {
			if obj == nil {
				continue
			}
			// Evict clean, unmutated objects that were hydrated from a
			// speculative versioned reader so speculative account fields /
			// KV generation cannot survive unbinding or rebinding. If a
			// hydrated object has surviving local KV/storage mutations while
			// its base account scalars were NOT locally modified, reload the
			// durable base account envelope while keeping those local writes.
			if s.transactionVersionedHydrated != nil {
				if _, hydrated := s.transactionVersionedHydrated[addr]; hydrated {
					hasLocalOverlay := len(obj.kvDirty) > 0 || len(obj.dirtyStorage) > 0 || obj.contractMetaDirty
					if !obj.dirty && !obj.accountDirty && !hasLocalOverlay && !obj.created && !obj.deleted {
						delete(s.stateObjects, addr)
						continue
					}
					if !obj.accountDirty && !obj.created && !obj.deleted {
						s.reloadDurableAccountFieldsForUnbind(addr, obj)
					}
				}
			}
			// Drop clean (non-dirty) storage cache entries that may hold
			// speculative versioned values or stale pre-binding values.
			if len(obj.storage) > 0 {
				if len(obj.dirtyStorage) == 0 {
					clear(obj.storage)
				} else {
					for slot := range obj.storage {
						if _, dirty := obj.dirtyStorage[slot]; !dirty {
							delete(obj.storage, slot)
						}
					}
				}
			}
			clearCleanSplitDomainCaches(obj)
			if !obj.contractMetaDirty {
				if _, dirty := obj.kvDirty[contractMetaCompositeKey]; !dirty {
					invalidateAccountKVMaterialization(obj, kvdomains.ContractMetadata)
				}
			}
		}
	}
	s.transactionVersionedReader = reader
	s.transactionVersionedTxIndex = txIndex
	s.lastStateObject = nil
	if reader == nil {
		s.transactionVersionedHydrated = nil
		s.transactionVersionedMissing = nil
		s.transactionVersionedStorageChecked = nil
		return
	}
	s.transactionVersionedHydrated = make(map[tcommon.Address]struct{}, 16)
	s.transactionVersionedMissing = make(map[tcommon.Address]struct{}, 4)
	s.transactionVersionedStorageChecked = make(map[transactionVersionedStorageKey]struct{}, 16)
}

func (s *StateDB) reloadDurableAccountFieldsForUnbind(addr tcommon.Address, obj *stateObject) {
	if s == nil || obj == nil {
		return
	}
	raw, exists, err := s.readStateAccountLatestForHydration(addr)
	if err != nil {
		s.setError(fmt.Errorf("reload durable account %s on versioned reader unbind: %w", addr.Hex(), err))
		return
	}
	if !exists || len(raw) == 0 {
		obj.account = types.NewAccount(addr, corepb.AccountType_Normal)
		obj.accountProto = nil
		obj.accountProtoLoaded = false
		obj.blockStartLatest = nil
		obj.blockStartLatestExists = false
		obj.blockStartLatestLoaded = true
		obj.blockStartLatestAliased = false
		if !obj.accountKVGenerationDirty {
			obj.accountKVGeneration = 0
		}
		if !obj.codeDirty {
			obj.codeHash = tcommon.Hash{}
		}
		obj.accountKVRoot = EmptyKVRoot
		return
	}
	ownedData := bytes.Clone(raw)
	fields, decodeErr := splitStateAccountV3(ownedData)
	if decodeErr != nil {
		s.setError(fmt.Errorf("decode durable account %s on versioned reader unbind: %w", addr.Hex(), decodeErr))
		return
	}
	acc, decodeErr := types.UnmarshalAccountStorageCoreV4(fields.accountProto, addr)
	if decodeErr != nil {
		s.setError(fmt.Errorf("decode durable account core %s on versioned reader unbind: %w", addr.Hex(), decodeErr))
		return
	}
	var kvRoot, codeHash tcommon.Hash
	copy(kvRoot[:], fields.accountKVRoot)
	copy(codeHash[:], fields.codeHash)
	obj.account = acc
	obj.accountProto = fields.accountProto[:len(fields.accountProto):len(fields.accountProto)]
	obj.accountProtoLoaded = true
	obj.blockStartLatest = ownedData
	obj.blockStartLatestExists = true
	obj.blockStartLatestLoaded = true
	obj.blockStartLatestAliased = false
	obj.accountKVRoot = kvRoot
	if !obj.accountKVGenerationDirty {
		obj.accountKVGeneration = fields.accountKVGeneration
	}
	if !obj.codeDirty {
		obj.codeHash = codeHash
	}
}

func (s *StateDB) readTransactionVersionedValue(key TransactionAccessKey) (TransactionWriteValue, int, bool) {
	if s == nil || s.transactionVersionedReader == nil {
		return TransactionWriteValue{}, 0, false
	}
	return s.transactionVersionedReader.ReadTransactionVersionedValue(key, s.transactionVersionedTxIndex)
}

// hydrateTransactionVersionedAccount overlays exact typed post-images on a
// block-start object. The returned object is execution-local and can therefore
// be journaled and mutated normally by the speculative task.
func (s *StateDB) hydrateTransactionVersionedAccount(addr tcommon.Address, obj *stateObject) *stateObject {
	if s == nil || s.transactionVersionedReader == nil {
		return obj
	}
	fullWriter := -1
	if value, writer, ok := s.readTransactionVersionedValue(TransactionAccessKey{
		Kind: TransactionAccessAccount, Address: addr,
	}); ok {
		fullWriter = writer
		if !value.Exists {
			return nil
		}
		var envelope StateAccountV3
		if err := decodeStateAccountV3Into(value.Value, &envelope); err != nil {
			s.setError(fmt.Errorf("decode transaction-versioned account envelope %s from writer %d: %w", addr.Hex(), writer, err))
			return nil
		}
		account, err := types.UnmarshalAccountStorageCoreV4(envelope.AccountProto, addr)
		if err != nil {
			s.setError(fmt.Errorf("decode transaction-versioned account core %s from writer %d: %w", addr.Hex(), writer, err))
			return nil
		}
		if account.Address() != addr {
			s.setError(fmt.Errorf("transaction-versioned account address mismatch: key %s, value %s, writer %d", addr.Hex(), account.Address().Hex(), writer))
			return nil
		}
		if obj != nil && (obj.dirty || len(obj.kvDirty) > 0 || len(obj.dirtyStorage) > 0 || obj.contractMetaDirty) {
			if !obj.accountDirty {
				obj.account = account
				obj.accountProto = envelope.AccountProto
				obj.accountProtoLoaded = true
			}
			obj.accountKVRoot = envelope.AccountKVRoot
			if !obj.accountKVGenerationDirty {
				obj.accountKVGeneration = envelope.AccountKVGeneration
			}
			if !obj.codeDirty {
				obj.codeHash = envelope.CodeHash
			}
		} else {
			obj = s.newStateObject(addr, account)
			obj.accountProto = envelope.AccountProto
			obj.accountProtoLoaded = true
			obj.accountKVRoot = envelope.AccountKVRoot
			obj.accountKVGeneration = envelope.AccountKVGeneration
			obj.codeHash = envelope.CodeHash
			obj.dirtySet = s.dirtyObjects
		}
	}

	// A later existence tombstone dominates both the durable base and a prior
	// full-account version. Creation itself is represented by the full Account
	// post-image, so a bare existence=true never fabricates an incomplete object.
	if value, writer, ok := s.readTransactionVersionedValue(TransactionAccessKey{
		Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldExistence,
	}); ok && writer > fullWriter && !value.Exists {
		return nil
	}
	if obj == nil || obj.account == nil {
		return obj
	}
	if !obj.contractMetaDirty {
		if _, dirty := lookupKVEntry(obj.kvDirty, kvdomains.ContractMetadata, contractMetaKVKey); !dirty {
			// Clean materializations may come from a prewarmed older boundary.
			// Local dirty metadata keeps precedence over the versioned prefix.
			invalidateAccountKVMaterialization(obj, kvdomains.ContractMetadata)
		}
	}
	clearCleanSplitDomainCaches(obj)

	overlaid := false
	if !obj.accountDirty {
		for _, field := range [...]TransactionAccountField{
			TransactionAccountFieldAccountType,
			TransactionAccountFieldBalance,
			TransactionAccountFieldAllowance,
			TransactionAccountFieldLatestWithdrawTime,
			TransactionAccountFieldNetUsage,
			TransactionAccountFieldLatestOperationTime,
			TransactionAccountFieldLatestConsumeTime,
			TransactionAccountFieldFreeNetUsage,
			TransactionAccountFieldLatestConsumeFreeTime,
			TransactionAccountFieldNetWindow,
		} {
			value, writer, ok := s.readTransactionVersionedValue(TransactionAccessKey{
				Kind: TransactionAccessAccountField, Address: addr, AccountField: field,
			})
			if !ok || writer <= fullWriter || !value.Exists || len(value.Value) < 8 {
				continue
			}
			amount := int64(binary.BigEndian.Uint64(value.Value[:8]))
			switch field {
			case TransactionAccountFieldAccountType:
				obj.account.SetAccountType(corepb.AccountType(amount))
			case TransactionAccountFieldBalance:
				obj.account.SetBalance(amount)
			case TransactionAccountFieldAllowance:
				obj.account.SetAllowance(amount)
			case TransactionAccountFieldLatestWithdrawTime:
				obj.account.SetLatestWithdrawTime(amount)
			case TransactionAccountFieldNetUsage:
				obj.account.SetNetUsage(amount)
			case TransactionAccountFieldLatestOperationTime:
				obj.account.SetLatestOperationTime(amount)
			case TransactionAccountFieldLatestConsumeTime:
				obj.account.SetLatestConsumeTime(amount)
			case TransactionAccountFieldFreeNetUsage:
				obj.account.SetFreeNetUsage(amount)
			case TransactionAccountFieldLatestConsumeFreeTime:
				obj.account.SetLatestConsumeFreeTime(amount)
			case TransactionAccountFieldNetWindow:
				if len(value.Value) != 9 {
					continue
				}
				obj.account.SetNetWindow(amount, value.Value[8] == 1)
			}
			overlaid = true
		}
	}
	if !obj.accountKVGenerationDirty {
		if value, writer, ok := s.readTransactionVersionedValue(TransactionAccessKey{
			Kind: TransactionAccessAccountKVGeneration, Address: addr,
		}); ok && writer > fullWriter && value.Exists && len(value.Value) == 8 {
			obj.accountKVGeneration = binary.BigEndian.Uint64(value.Value)
			overlaid = true
		}
	}
	if overlaid {
		obj.invalidateAccountProto()
		obj.blockStartLatest = nil
		obj.blockStartLatestExists = false
		obj.blockStartLatestLoaded = false
		obj.blockStartLatestAliased = false
	}
	return obj
}

func (s *StateDB) readTransactionVersionedAccountKV(owner tcommon.Address, domain kvdomains.KVDomain, key []byte) ([]byte, bool, bool) {
	// Constructing an owned logical key is only necessary for an active retry
	// reader. Canonical reads otherwise allocated a string before the lower
	// helper could reject the absent reader.
	if s == nil || s.transactionVersionedReader == nil {
		return nil, false, false
	}
	value, writer, ok := s.readTransactionVersionedValue(TransactionAccessKey{
		Kind: TransactionAccessAccountKV, Address: owner, KVDomain: domain, LogicalKey: string(key),
	})
	if domain == kvdomains.ContractMetadata && bytes.Equal(key, contractMetaKVKey) {
		// Both aliases affect the selected value, including an absent typed
		// version. Direct rooted-KV callers must carry that OCC dependency too.
		s.recordContractMetadataRead(owner)
		// Speculative metadata is published under its typed cell as protobuf,
		// while rooted KV/cache/history consumers require native state bytes.
		typed, typedWriter, typedOK := s.readTransactionVersionedValue(TransactionAccessKey{Kind: TransactionAccessContractMetadata, Address: owner})
		if typedOK && ok && typedWriter == writer {
			s.setError(fmt.Errorf("conflicting transaction-versioned contract metadata aliases %s from writer %d", owner.Hex(), writer))
			return nil, false, true
		}
		if typedOK && (!ok || typedWriter > writer) {
			if !typed.Exists {
				return nil, false, true
			}
			var metadata contractpb.SmartContract
			if err := proto.Unmarshal(typed.Value, &metadata); err != nil {
				s.setError(fmt.Errorf("decode transaction-versioned contract metadata %s: %w", owner.Hex(), err))
				return nil, false, true
			}
			encoded, err := statecodec.Marshal(&metadata)
			if err != nil {
				s.setError(fmt.Errorf("encode transaction-versioned contract metadata %s: %w", owner.Hex(), err))
				return nil, false, true
			}
			return encoded, true, true
		}
	}
	if !ok {
		return nil, false, false
	}
	return value.Value, value.Exists, true
}

func (s *StateDB) readTransactionVersionedKVGeneration(owner tcommon.Address) (uint64, bool, bool) {
	value, _, ok := s.readTransactionVersionedValue(TransactionAccessKey{
		Kind: TransactionAccessAccountKVGeneration, Address: owner,
	})
	if !ok {
		return 0, false, false
	}
	if !value.Exists || len(value.Value) != 8 {
		return 0, false, true
	}
	return binary.BigEndian.Uint64(value.Value), true, true
}

func (s *StateDB) readTransactionVersionedStorage(owner tcommon.Address, key tcommon.Hash) (tcommon.Hash, bool, bool) {
	value, _, ok := s.readTransactionVersionedValue(TransactionAccessKey{
		Kind: TransactionAccessStorage, Address: owner, StorageKey: key,
	})
	if !ok {
		return tcommon.Hash{}, false, false
	}
	if !value.Exists {
		return tcommon.Hash{}, false, true
	}
	return tcommon.BytesToHash(value.Value), true, true
}

// overlayTransactionVersionedAccountKVEntries applies point values and
// tombstones from an active transactionVersionedReader onto durable/pending
// prefix-iteration entries before local obj.kvDirty is overlaid. For small
// dense-index / fixed-key split domains it also probes index keys so newly
// created versioned entries become visible without changing the
// TransactionVersionedValueReader interface.
func (s *StateDB) overlayTransactionVersionedAccountKVEntries(owner tcommon.Address, domain kvdomains.KVDomain, prefix []byte, entries map[string]kvIterEntry) {
	if s == nil || s.transactionVersionedReader == nil {
		return
	}
	var (
		maxExisting32 uint32
		hasExisting32 bool
		maxExisting64 uint64
		hasExisting64 bool
	)
	if len(entries) > 0 {
		existing := make([]string, 0, len(entries))
		for k := range entries {
			existing = append(existing, k)
			if len(k) == 4 {
				idx := binary.BigEndian.Uint32([]byte(k))
				if !hasExisting32 || idx > maxExisting32 {
					maxExisting32 = idx
					hasExisting32 = true
				}
			} else if len(k) == 8 {
				seq := binary.BigEndian.Uint64([]byte(k))
				if !hasExisting64 || seq > maxExisting64 {
					maxExisting64 = seq
					hasExisting64 = true
				}
			}
		}
		for _, k := range existing {
			val, exists, ok := s.readTransactionVersionedAccountKV(owner, domain, []byte(k))
			if !ok {
				continue
			}
			if !exists {
				delete(entries, k)
				continue
			}
			entries[k] = kvIterEntry{value: val, owned: false}
		}
	}
	switch domain {
	case kvdomains.AccountFrozenSupplyAux,
		kvdomains.AccountVotesAux,
		kvdomains.AccountFrozenBandwidthAux:
		if len(prefix) != 0 {
			return
		}
		var keyBuf [4]byte
		for idx := uint32(0); idx < 256; idx++ {
			binary.BigEndian.PutUint32(keyBuf[:], idx)
			kStr := string(keyBuf[:])
			if _, already := entries[kStr]; already {
				continue
			}
			val, exists, ok := s.readTransactionVersionedAccountKV(owner, domain, keyBuf[:])
			if ok {
				if exists {
					entries[kStr] = kvIterEntry{value: val, owned: false}
				}
				continue
			}
			if !hasExisting32 || idx > maxExisting32 {
				break
			}
		}
	case kvdomains.AccountUnfrozenV2Aux:
		if len(prefix) != 0 {
			return
		}
		// Compute the highest surviving 8-byte sequence AFTER versioned
		// tombstones so sparse delete+append (e.g. {5, 9} -> delete 9 ->
		// append 6) is discovered alongside 0-based and previous-max+1 appends.
		var (
			maxSurviving64 uint64
			hasSurviving64 bool
		)
		for k := range entries {
			if len(k) == 8 {
				seq := binary.BigEndian.Uint64([]byte(k))
				if !hasSurviving64 || seq > maxSurviving64 {
					maxSurviving64 = seq
					hasSurviving64 = true
				}
			}
		}
		// UnfrozenV2 entries use 8-byte big-endian uint64 sequences starting at 0,
		// maxSurviving64+1, or maxExisting64+1.
		probeRange := func(start uint64) {
			for step := uint64(0); step < 64; step++ {
				if step > math.MaxUint64-start {
					break
				}
				seq := start + step
				key := accountUnfrozenV2Key(seq)
				kStr := string(key)
				if _, already := entries[kStr]; already {
					continue
				}
				val, exists, ok := s.readTransactionVersionedAccountKV(owner, domain, key)
				if ok {
					if exists {
						entries[kStr] = kvIterEntry{value: val, owned: false}
					}
					continue
				}
				break
			}
		}
		probeRange(0)
		if hasSurviving64 && maxSurviving64 < math.MaxUint64 {
			probeRange(maxSurviving64 + 1)
		}
		if hasExisting64 && maxExisting64 < math.MaxUint64 && (!hasSurviving64 || maxExisting64 != maxSurviving64) {
			probeRange(maxExisting64 + 1)
		}
	case kvdomains.AccountFrozenV2Aux:
		if len(prefix) != 0 {
			return
		}
		for _, code := range []corepb.ResourceCode{
			corepb.ResourceCode_BANDWIDTH,
			corepb.ResourceCode_ENERGY,
			corepb.ResourceCode_TRON_POWER,
		} {
			key := accountFrozenV2Key(code)
			if val, exists, ok := s.readTransactionVersionedAccountKV(owner, domain, key); ok {
				if exists {
					entries[string(key)] = kvIterEntry{value: val, owned: false}
				} else {
					delete(entries, string(key))
				}
			}
		}
	case kvdomains.AccountPermissionAux:
		if len(prefix) == 0 {
			for _, key := range [][]byte{accountOwnerPermissionKey, accountWitnessPermissionKey} {
				if val, exists, ok := s.readTransactionVersionedAccountKV(owner, domain, key); ok {
					if exists {
						entries[string(key)] = kvIterEntry{value: val, owned: false}
					} else {
						delete(entries, string(key))
					}
				}
			}
		}
		if len(prefix) == 0 || bytes.Equal(prefix, accountActivePermissionRoot) {
			for id := int32(2); id <= 9; id++ {
				key := accountActivePermissionKey(id)
				if val, exists, ok := s.readTransactionVersionedAccountKV(owner, domain, key); ok {
					if exists {
						entries[string(key)] = kvIterEntry{value: val, owned: false}
					} else {
						delete(entries, string(key))
					}
				}
			}
		}
	}
}
