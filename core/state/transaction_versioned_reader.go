package state

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"slices"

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
		leavingVersioned := s.transactionVersionedReader != nil
		for addr, obj := range s.stateObjects {
			if obj == nil {
				continue
			}
			// Evict unmutated objects that were hydrated from a speculative
			// versioned reader so speculative account fields / KV generation
			// cannot survive unbinding or rebinding (ignoring stale obj.dirty
			// left behind after reverting a KV or storage write).
			if s.transactionVersionedHydrated != nil {
				if _, hydrated := s.transactionVersionedHydrated[addr]; hydrated {
					hasLocalState := obj.accountDirty || obj.created || obj.deleted ||
						len(obj.kvDirty) > 0 || len(obj.dirtyStorage) > 0 ||
						obj.contractMetaDirty || obj.codeDirty ||
						obj.accountKVGenerationDirty || obj.selfDestructed
					if !hasLocalState {
						delete(s.stateObjects, addr)
						delete(s.dirtyObjects, addr)
						continue
					}
					if !obj.created && !obj.deleted && (!hasFullLocalAccount(obj) || !obj.codeDirty || !obj.accountKVGenerationDirty) {
						if s.reloadDurableAccountFieldsForUnbind(addr, obj) {
							delete(s.stateObjects, addr)
							delete(s.dirtyObjects, addr)
							continue
						}
					}
				}
			}
			// Any surviving local dirtyStorage/kvDirty writes staged while bound
			// to a versioned reader may carry speculative pre-images or
			// reconciledOpt markers from that reader. Reset them on unbind/rebind
			// so a subsequent direct Commit() reloads exact durable pre-images.
			if leavingVersioned {
				for slot, origin := range obj.dirtyStorage {
					origin.loaded = false
					origin.physical = nil
					origin.reconciledOpt = false
					origin.reconciledAddrHash = tcommon.Hash{}
					obj.dirtyStorage[slot] = origin
				}
				for mk, entry := range obj.kvDirty {
					if entry.prevLoaded {
						entry.prevLoaded = false
						entry.prev = nil
						entry.prevExists = false
						obj.kvDirty[mk] = entry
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
		// Scrub journal-owned speculative before-images captured while bound to
		// a versioned reader so subsequent Snapshot/Revert or temporal history
		// collection never resurrects speculative pre-images after unbind.
		if leavingVersioned && s.journal != nil {
			for i, entry := range s.journal.entries {
				switch e := entry.(type) {
				case *storageChange:
					if e != nil {
						e.needDurablePrev = true
						e.prevRaw = nil
						e.prevRawExists = false
						e.hasPrevRaw = false
					}
				case storageOverlayClearChange:
					e.prevOrigin.loaded = false
					e.prevOrigin.physical = nil
					e.prevOrigin.reconciledOpt = false
					e.prevOrigin.reconciledAddrHash = tcommon.Hash{}
					s.journal.entries[i] = e
				case kvChange:
					if e.hadEntry && e.prevEntry.prevLoaded {
						e.prevEntry.prevLoaded = false
						e.prevEntry.prev = nil
						e.prevEntry.prevExists = false
						s.journal.entries[i] = e
					}
				case *kvChange:
					if e != nil && e.hadEntry && e.prevEntry.prevLoaded {
						e.prevEntry.prevLoaded = false
						e.prevEntry.prev = nil
						e.prevEntry.prevExists = false
					}
				case contractMetadataKVChange:
					if e.hadEntry && e.prevEntry.prevLoaded {
						e.prevEntry.prevLoaded = false
						e.prevEntry.prev = nil
						e.prevEntry.prevExists = false
						s.journal.entries[i] = e
					}
				case kvResetChange:
					for slot, origin := range e.prevDirtyStorage {
						origin.loaded = false
						origin.physical = nil
						origin.reconciledOpt = false
						origin.reconciledAddrHash = tcommon.Hash{}
						e.prevDirtyStorage[slot] = origin
					}
					for mk, kv := range e.prevDirty {
						if kv.prevLoaded {
							kv.prevLoaded = false
							kv.prev = nil
							kv.prevExists = false
							e.prevDirty[mk] = kv
						}
					}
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

func hasFullLocalAccount(obj *stateObject) bool {
	if obj == nil {
		return false
	}
	return obj.accountDirty && (obj.localAccountFields == 0 || obj.localAccountFields&localAccFieldFull != 0)
}

func localAccountFieldBit(field TransactionAccountField) uint32 {
	switch field {
	case TransactionAccountFieldAccountType:
		return localAccFieldAccountType
	case TransactionAccountFieldBalance:
		return localAccFieldBalance
	case TransactionAccountFieldAllowance:
		return localAccFieldAllowance
	case TransactionAccountFieldLatestWithdrawTime:
		return localAccFieldLatestWithdrawTime
	case TransactionAccountFieldNetUsage:
		return localAccFieldNetUsage
	case TransactionAccountFieldLatestOperationTime:
		return localAccFieldLatestOperationTime
	case TransactionAccountFieldLatestConsumeTime:
		return localAccFieldLatestConsumeTime
	case TransactionAccountFieldFreeNetUsage:
		return localAccFieldFreeNetUsage
	case TransactionAccountFieldLatestConsumeFreeTime:
		return localAccFieldLatestConsumeFreeTime
	case TransactionAccountFieldNetWindow:
		return localAccFieldNetWindow
	default:
		return 0
	}
}

func mergeLocalAccountFields(dst, local *types.Account, mask uint32) {
	if dst == nil || local == nil || mask == 0 {
		return
	}
	if mask&localAccFieldAccountType != 0 {
		dst.SetAccountType(local.Proto().GetType())
	}
	if mask&localAccFieldBalance != 0 {
		dst.SetBalance(local.Balance())
	}
	if mask&localAccFieldAllowance != 0 {
		dst.SetAllowance(local.Allowance())
	}
	if mask&localAccFieldLatestWithdrawTime != 0 {
		dst.SetLatestWithdrawTime(local.LatestWithdrawTime())
	}
	if mask&localAccFieldNetUsage != 0 {
		dst.SetNetUsage(local.NetUsage())
	}
	if mask&localAccFieldLatestOperationTime != 0 {
		dst.SetLatestOperationTime(local.LatestOperationTime())
	}
	if mask&localAccFieldLatestConsumeTime != 0 {
		dst.SetLatestConsumeTime(local.LatestConsumeTime())
	}
	if mask&localAccFieldFreeNetUsage != 0 {
		dst.SetFreeNetUsage(local.FreeNetUsage())
	}
	if mask&localAccFieldLatestConsumeFreeTime != 0 {
		dst.SetLatestConsumeFreeTime(local.LatestConsumeFreeTime())
	}
	if mask&localAccFieldNetWindow != 0 {
		dst.SetNetWindow(local.RawNetWindowSize(), local.NetWindowOptimized())
	}
	if mask&localAccFieldIsWitness != 0 {
		dst.SetIsWitness(local.IsWitness())
	}
	if mask&localAccFieldOldTronPower != 0 {
		dst.SetOldTronPower(local.Proto().GetOldTronPower())
	}
	if mask&localAccFieldAccountName != 0 {
		dst.SetAccountName(local.AccountName())
	}
	if mask&localAccFieldAccountId != 0 {
		dst.SetAccountId(local.AccountId())
	}
	if mask&localAccFieldCreateTime != 0 {
		dst.SetCreateTime(local.Proto().GetCreateTime())
	}
	if mask&localAccFieldAssetIssued != 0 {
		dstPB := dst.Proto()
		srcPB := local.Proto()
		dstPB.AssetIssuedName = bytes.Clone(srcPB.GetAssetIssuedName())
		dstPB.AssetIssued_ID = bytes.Clone(srcPB.GetAssetIssued_ID())
	}
	if mask&localAccFieldDelegatedV1Bandwidth != 0 {
		dst.SetDelegatedFrozenBandwidth(local.DelegatedFrozenBandwidth())
	}
	if mask&localAccFieldAcquiredDelegatedV1Bandwidth != 0 {
		dst.SetAcquiredDelegatedFrozenBandwidth(local.AcquiredDelegatedFrozenBandwidth())
	}
	if mask&localAccFieldDelegatedV2Bandwidth != 0 {
		dst.SetDelegatedFrozenV2BalanceForBandwidth(local.DelegatedFrozenV2BalanceForBandwidth())
	}
	if mask&localAccFieldAcquiredDelegatedV2Bandwidth != 0 {
		dst.SetAcquiredDelegatedFrozenV2BalanceForBandwidth(local.AcquiredDelegatedFrozenV2BalanceForBandwidth())
	}
}

func hasLiveKVDirtyEntry(kv map[string]kvEntry) bool {
	for _, entry := range kv {
		if !entry.deleted {
			return true
		}
	}
	return false
}

func hasLiveDirtyStorage(obj *stateObject) bool {
	if obj == nil {
		return false
	}
	for slot := range obj.dirtyStorage {
		if obj.storage[slot].value != (tcommon.Hash{}) {
			return true
		}
	}
	return false
}

func clearCleanCodeCacheIfHashChanged(obj *stateObject, newCodeHash tcommon.Hash) {
	if obj == nil || obj.codeDirty {
		return
	}
	if obj.codeHash != newCodeHash {
		obj.code = nil
		obj.codeReadOnly = nil
		obj.codeReadOnlyHash = tcommon.Hash{}
	}
	obj.codeHash = newCodeHash
}

// reloadDurableAccountFieldsForUnbind reloads durable base account fields onto
// a hydrated stateObject when unbinding or rebinding a versioned reader. It
// returns true when the durable account is absent and no material local writes
// remain, signaling the caller to evict the object instead of fabricating an
// empty live account.
func (s *StateDB) reloadDurableAccountFieldsForUnbind(addr tcommon.Address, obj *stateObject) bool {
	if s == nil || obj == nil {
		return false
	}
	raw, exists, err := s.readStateAccountLatestForHydration(addr)
	if err != nil {
		s.setError(fmt.Errorf("reload durable account %s on versioned reader unbind: %w", addr.Hex(), err))
		return false
	}
	fullLocal := hasFullLocalAccount(obj)
	if !exists || len(raw) == 0 {
		// Tombstone-only kvDirty or zero-only dirtyStorage on an absent durable
		// account are physical no-ops: evict the speculatively hydrated object
		// rather than fabricating an empty live Account.
		hasMaterialLocal := obj.accountDirty || obj.codeDirty || obj.contractMetaDirty ||
			obj.accountKVGenerationDirty || obj.selfDestructed ||
			hasLiveKVDirtyEntry(obj.kvDirty) || hasLiveDirtyStorage(obj)
		if !hasMaterialLocal {
			return true
		}
		if !fullLocal {
			baseAcc := types.NewAccount(addr, corepb.AccountType_Normal)
			if obj.accountDirty && obj.localAccountFields != 0 {
				mergeLocalAccountFields(baseAcc, obj.account, obj.localAccountFields)
			}
			obj.account = baseAcc
			obj.accountProto = nil
			obj.accountProtoLoaded = false
		}
		obj.blockStartLatest = nil
		obj.blockStartLatestExists = false
		obj.blockStartLatestLoaded = true
		obj.blockStartLatestAliased = false
		if !obj.accountKVGenerationDirty {
			obj.accountKVGeneration = 0
		}
		clearCleanCodeCacheIfHashChanged(obj, tcommon.Hash{})
		obj.accountKVRoot = EmptyKVRoot
		return false
	}
	ownedData := bytes.Clone(raw)
	fields, decodeErr := splitStateAccountV3(ownedData)
	if decodeErr != nil {
		s.setError(fmt.Errorf("decode durable account %s on versioned reader unbind: %w", addr.Hex(), decodeErr))
		return false
	}
	var kvRoot, codeHash tcommon.Hash
	copy(kvRoot[:], fields.accountKVRoot)
	copy(codeHash[:], fields.codeHash)
	if !fullLocal {
		acc, decodeErr := types.UnmarshalAccountStorageCoreV4(fields.accountProto, addr)
		if decodeErr != nil {
			s.setError(fmt.Errorf("decode durable account core %s on versioned reader unbind: %w", addr.Hex(), decodeErr))
			return false
		}
		if obj.accountDirty && obj.localAccountFields != 0 {
			mergeLocalAccountFields(acc, obj.account, obj.localAccountFields)
			obj.account = acc
			obj.accountProto = nil
			obj.accountProtoLoaded = false
		} else {
			obj.account = acc
			obj.accountProto = fields.accountProto[:len(fields.accountProto):len(fields.accountProto)]
			obj.accountProtoLoaded = true
		}
	}
	obj.blockStartLatest = ownedData
	obj.blockStartLatestExists = true
	obj.blockStartLatestLoaded = true
	obj.blockStartLatestAliased = false
	obj.accountKVRoot = kvRoot
	if !obj.accountKVGenerationDirty {
		obj.accountKVGeneration = fields.accountKVGeneration
	}
	clearCleanCodeCacheIfHashChanged(obj, codeHash)
	return false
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
		if obj != nil && (obj.dirty || obj.accountDirty || obj.created || obj.deleted || len(obj.kvDirty) > 0 || len(obj.dirtyStorage) > 0 || obj.contractMetaDirty || obj.codeDirty || obj.accountKVGenerationDirty) {
			if !hasFullLocalAccount(obj) {
				if obj.accountDirty && obj.localAccountFields != 0 {
					mergeLocalAccountFields(account, obj.account, obj.localAccountFields)
					obj.account = account
					obj.invalidateAccountProto()
				} else {
					obj.account = account
					obj.accountProto = envelope.AccountProto
					obj.accountProtoLoaded = true
				}
			}
			obj.accountKVRoot = envelope.AccountKVRoot
			if !obj.accountKVGenerationDirty {
				obj.accountKVGeneration = envelope.AccountKVGeneration
			}
			clearCleanCodeCacheIfHashChanged(obj, envelope.CodeHash)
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
	if !hasFullLocalAccount(obj) {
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
			if obj.accountDirty && obj.localAccountFields&localAccountFieldBit(field) != 0 {
				continue
			}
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
		existingSeqs  []uint64
	)
	if len(entries) > 0 {
		existing := make([]string, 0, len(entries))
		collectSeqs := domain == kvdomains.AccountUnfrozenV2Aux && len(prefix) == 0
		if collectSeqs {
			existingSeqs = make([]uint64, 0, len(entries))
		}
		for k := range entries {
			existing = append(existing, k)
			if len(k) == 4 {
				idx := binary.BigEndian.Uint32([]byte(k))
				if !hasExisting32 || idx > maxExisting32 {
					maxExisting32 = idx
					hasExisting32 = true
				}
			} else if collectSeqs && len(k) == 8 {
				existingSeqs = append(existingSeqs, binary.BigEndian.Uint64([]byte(k)))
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
		// Multi-stage sparse delete+append sequences (e.g. durable {5,9,13} ->
		// del 13 -> append 10 -> del 9) can append at seq+1 of any durable
		// entry that was highest at an intermediate step, or at 0 when empty.
		// Probe from 0 and every durable seq+1 (bounded by TRON's 32-entry
		// UnfrozenV2 cap), deduplicating starts and skipping already-covered runs.
		starts := make([]uint64, 0, len(existingSeqs)+1)
		starts = append(starts, 0)
		for _, seq := range existingSeqs {
			if seq < math.MaxUint64 {
				starts = append(starts, seq+1)
			}
		}
		slices.Sort(starts)
		starts = slices.Compact(starts)
		var (
			coveredValid bool
			coveredUntil uint64
			coveredBroke bool
		)
		const maxUnfrozenV2VersionedProbeSteps = 1 << 16
		for _, start := range starts {
			if coveredValid && start <= coveredUntil {
				if coveredBroke {
					continue
				}
				if coveredUntil == math.MaxUint64 {
					continue
				}
				start = coveredUntil + 1
			}
			broke := false
			lastSeq := start
			for step := uint64(0); step < maxUnfrozenV2VersionedProbeSteps; step++ {
				if step > math.MaxUint64-start {
					break
				}
				seq := start + step
				lastSeq = seq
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
				broke = true
				break
			}
			coveredValid = true
			coveredUntil = lastSeq
			coveredBroke = broke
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
