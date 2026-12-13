package state

import (
	"errors"
	"fmt"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protowire"
)

var errContractLayoutDecode = errors.New("decode contract storage layout")

// contractStorageLayoutInfo holds the immutable creation-time SmartContract
// fields (TrxHash -> addrHash/prefix, Version -> hashSlot/version) within a
// single AccountKVGeneration. Mutable fields (ConsumeUserResourcePercent,
// OriginEnergyLimit, Abi, cached CodeHash) are deliberately excluded so
// historical reads can safely short-circuit from head when the generation
// matches.
type contractStorageLayoutInfo struct {
	addrHash tcommon.Hash
	prefix   [storageKeyPrefixBytes]byte
	hashSlot bool
	version  int32
}

func contractStorageLayoutFromProto(addr tcommon.Address, meta *contractpb.SmartContract) (contractStorageLayoutInfo, bool) {
	if meta == nil {
		return contractStorageLayoutInfo{}, false
	}
	addrHash := javaStorageAddressHash(addr, meta.GetTrxHash())
	var prefix [storageKeyPrefixBytes]byte
	copy(prefix[:], addrHash[:storageKeyPrefixBytes])
	return contractStorageLayoutInfo{
		addrHash: addrHash,
		prefix:   prefix,
		hashSlot: meta.GetVersion() == 1,
		version:  meta.GetVersion(),
	}, true
}

func decodeContractStorageLayoutInfo(addr tcommon.Address, data []byte) (contractStorageLayoutInfo, error) {
	if statecodec.IsNative(data) {
		fields, err := statecodec.ReadContractRuntime(data)
		if err != nil {
			return contractStorageLayoutInfo{}, fmt.Errorf("%w: %w", errContractLayoutDecode, err)
		}
		addrHash := javaStorageAddressHash(addr, fields.TrxHash)
		var prefix [storageKeyPrefixBytes]byte
		copy(prefix[:], addrHash[:storageKeyPrefixBytes])
		return contractStorageLayoutInfo{
			addrHash: addrHash,
			prefix:   prefix,
			hashSlot: fields.Version == 1,
			version:  fields.Version,
		}, nil
	}
	var (
		trxHash []byte
		version int32
	)
	for len(data) > 0 {
		number, wireType, tagSize := protowire.ConsumeTag(data)
		if tagSize < 0 {
			return contractStorageLayoutInfo{}, fmt.Errorf("%w: %w", errContractLayoutDecode, protowire.ParseError(tagSize))
		}
		data = data[tagSize:]
		switch number {
		case 10: // trx_hash
			if wireType != protowire.BytesType {
				return contractStorageLayoutInfo{}, fmt.Errorf("%w: contract metadata field %d has wire type %d, want bytes", errContractLayoutDecode, number, wireType)
			}
			value, size := protowire.ConsumeBytes(data)
			if size < 0 {
				return contractStorageLayoutInfo{}, fmt.Errorf("%w: %w", errContractLayoutDecode, protowire.ParseError(size))
			}
			trxHash = value
			data = data[size:]
		case 11: // version
			if wireType != protowire.VarintType {
				return contractStorageLayoutInfo{}, fmt.Errorf("%w: contract metadata field %d has wire type %d, want varint", errContractLayoutDecode, number, wireType)
			}
			value, size := protowire.ConsumeVarint(data)
			if size < 0 {
				return contractStorageLayoutInfo{}, fmt.Errorf("%w: %w", errContractLayoutDecode, protowire.ParseError(size))
			}
			version = int32(value)
			data = data[size:]
		default:
			size := protowire.ConsumeFieldValue(number, wireType, data)
			if size < 0 {
				return contractStorageLayoutInfo{}, fmt.Errorf("%w: %w", errContractLayoutDecode, protowire.ParseError(size))
			}
			data = data[size:]
		}
	}
	addrHash := javaStorageAddressHash(addr, trxHash)
	var prefix [storageKeyPrefixBytes]byte
	copy(prefix[:], addrHash[:storageKeyPrefixBytes])
	return contractStorageLayoutInfo{
		addrHash: addrHash,
		prefix:   prefix,
		hashSlot: version == 1,
		version:  version,
	}, nil
}

// ContractRuntimeMetadata is the immutable subset of SmartContract needed by
// transaction validation, energy accounting and TVM call setup. The full
// generated message API (including ABI entries) remains available through
// GetContract; durable rows use the native state codec.
type ContractRuntimeMetadata struct {
	OriginAddress              tcommon.Address
	ConsumeUserResourcePercent int64
	OriginEnergyLimit          int64
	Version                    int32
	CodeHash                   tcommon.Hash
	HasCodeHash                bool

	storageAddrHash    tcommon.Hash
	storageKeyPrefix   [storageKeyPrefixBytes]byte
	storageKeyHashSlot bool
}

func contractRuntimeMetadataFromProto(addr tcommon.Address, meta *contractpb.SmartContract) (ContractRuntimeMetadata, bool) {
	if meta == nil {
		return ContractRuntimeMetadata{}, false
	}
	addrHash := javaStorageAddressHash(addr, meta.GetTrxHash())
	var prefix [storageKeyPrefixBytes]byte
	copy(prefix[:], addrHash[:storageKeyPrefixBytes])
	var codeHash tcommon.Hash
	hasCodeHash := false
	if cached := meta.GetCodeHash(); len(cached) > 0 {
		codeHash = tcommon.BytesToHash(cached)
		hasCodeHash = true
	}
	return ContractRuntimeMetadata{
		OriginAddress:              tcommon.BytesToAddress(meta.GetOriginAddress()),
		ConsumeUserResourcePercent: meta.GetConsumeUserResourcePercent(),
		OriginEnergyLimit:          meta.GetOriginEnergyLimit(),
		Version:                    meta.GetVersion(),
		CodeHash:                   codeHash,
		HasCodeHash:                hasCodeHash,
		storageAddrHash:            addrHash,
		storageKeyPrefix:           prefix,
		storageKeyHashSlot:         meta.GetVersion() == 1,
	}, true
}

// decodeContractRuntimeMetadata scans only the scalar runtime fields and the
// transaction hash used by java-tron's storage-key layout. ABI, bytecode and
// other unused fields are not materialized. Native rows still validate every
// field, including the complete ABI graph, without allocating on valid input.
func decodeContractRuntimeMetadata(addr tcommon.Address, data []byte) (ContractRuntimeMetadata, error) {
	if statecodec.IsNative(data) {
		fields, err := statecodec.ReadContractRuntime(data)
		if err != nil {
			return ContractRuntimeMetadata{}, err
		}
		meta := ContractRuntimeMetadata{
			OriginAddress:              tcommon.BytesToAddress(fields.OriginAddress),
			ConsumeUserResourcePercent: fields.ConsumeUserResourcePercent,
			OriginEnergyLimit:          fields.OriginEnergyLimit,
			Version:                    fields.Version,
		}
		if len(fields.CodeHash) > 0 {
			meta.CodeHash = tcommon.BytesToHash(fields.CodeHash)
			meta.HasCodeHash = true
		}
		addrHash := javaStorageAddressHash(addr, fields.TrxHash)
		meta.storageAddrHash = addrHash
		copy(meta.storageKeyPrefix[:], addrHash[:storageKeyPrefixBytes])
		meta.storageKeyHashSlot = fields.Version == 1
		return meta, nil
	}
	var (
		meta    ContractRuntimeMetadata
		trxHash []byte
	)
	for len(data) > 0 {
		number, wireType, tagSize := protowire.ConsumeTag(data)
		if tagSize < 0 {
			return ContractRuntimeMetadata{}, protowire.ParseError(tagSize)
		}
		data = data[tagSize:]
		switch number {
		case 1: // origin_address
			if wireType != protowire.BytesType {
				return ContractRuntimeMetadata{}, fmt.Errorf("contract metadata field %d has wire type %d, want bytes", number, wireType)
			}
			value, size := protowire.ConsumeBytes(data)
			if size < 0 {
				return ContractRuntimeMetadata{}, protowire.ParseError(size)
			}
			meta.OriginAddress = tcommon.BytesToAddress(value)
			data = data[size:]
		case 6, 8, 11: // resource percent, origin limit, version
			if wireType != protowire.VarintType {
				return ContractRuntimeMetadata{}, fmt.Errorf("contract metadata field %d has wire type %d, want varint", number, wireType)
			}
			value, size := protowire.ConsumeVarint(data)
			if size < 0 {
				return ContractRuntimeMetadata{}, protowire.ParseError(size)
			}
			switch number {
			case 6:
				meta.ConsumeUserResourcePercent = int64(value)
			case 8:
				meta.OriginEnergyLimit = int64(value)
			case 11:
				meta.Version = int32(value)
			}
			data = data[size:]
		case 9: // code_hash
			if wireType != protowire.BytesType {
				return ContractRuntimeMetadata{}, fmt.Errorf("contract metadata field %d has wire type %d, want bytes", number, wireType)
			}
			value, size := protowire.ConsumeBytes(data)
			if size < 0 {
				return ContractRuntimeMetadata{}, protowire.ParseError(size)
			}
			if len(value) > 0 {
				meta.CodeHash = tcommon.BytesToHash(value)
				meta.HasCodeHash = true
			} else {
				meta.CodeHash = tcommon.Hash{}
				meta.HasCodeHash = false
			}
			data = data[size:]
		case 10: // trx_hash
			if wireType != protowire.BytesType {
				return ContractRuntimeMetadata{}, fmt.Errorf("contract metadata field %d has wire type %d, want bytes", number, wireType)
			}
			value, size := protowire.ConsumeBytes(data)
			if size < 0 {
				return ContractRuntimeMetadata{}, protowire.ParseError(size)
			}
			trxHash = value
			data = data[size:]
		default:
			size := protowire.ConsumeFieldValue(number, wireType, data)
			if size < 0 {
				return ContractRuntimeMetadata{}, protowire.ParseError(size)
			}
			data = data[size:]
		}
	}
	addrHash := javaStorageAddressHash(addr, trxHash)
	meta.storageAddrHash = addrHash
	copy(meta.storageKeyPrefix[:], addrHash[:storageKeyPrefixBytes])
	meta.storageKeyHashSlot = meta.Version == 1
	return meta, nil
}

// ContractRuntime returns the lightweight metadata used by hot execution
// paths. It never materializes SmartContract's ABI graph for clean state.
func (s *StateDB) ContractRuntime(addr tcommon.Address) (ContractRuntimeMetadata, bool) {
	s.recordContractMetadataRead(addr)
	obj := s.getStateObjectForField(addr, TransactionAccountFieldExistence)
	if obj == nil || obj.deleted {
		return ContractRuntimeMetadata{}, false
	}
	return s.contractRuntime(obj)
}

func (s *StateDB) lookupContractRuntimeCache(obj *stateObject) (ContractRuntimeMetadata, bool, bool) {
	if s == nil || len(s.contractRuntimeCache) == 0 || obj == nil || obj.deleted ||
		!s.supportsExecutionReadCaches() || hasFreshAccountKVGeneration(obj) {
		return ContractRuntimeMetadata{}, false, false
	}
	if len(obj.kvDirty) > 0 {
		if _, dirty := lookupKVEntry(obj.kvDirty, kvdomains.ContractMetadata, contractMetaKVKey); dirty {
			return ContractRuntimeMetadata{}, false, false
		}
	}
	entry, ok := s.contractRuntimeCache[obj.address]
	if !ok || entry.generation != obj.accountKVGeneration {
		return ContractRuntimeMetadata{}, false, false
	}
	return entry.meta, entry.exists, true
}

func (s *StateDB) storeContractRuntimeCache(obj *stateObject, meta ContractRuntimeMetadata, exists bool) {
	if s == nil || obj == nil || obj.deleted || !s.supportsExecutionReadCaches() || hasFreshAccountKVGeneration(obj) {
		return
	}
	if len(obj.kvDirty) > 0 {
		if _, dirty := lookupKVEntry(obj.kvDirty, kvdomains.ContractMetadata, contractMetaKVKey); dirty {
			return
		}
	}
	if s.contractRuntimeCache == nil {
		s.contractRuntimeCache = make(map[tcommon.Address]cachedContractRuntime, 64)
	} else if len(s.contractRuntimeCache) >= maxContractRuntimeCacheEntries {
		clear(s.contractRuntimeCache)
	}
	s.contractRuntimeCache[obj.address] = cachedContractRuntime{
		generation: obj.accountKVGeneration,
		meta:       meta,
		exists:     exists,
	}
}

func (s *StateDB) contractRuntime(obj *stateObject) (ContractRuntimeMetadata, bool) {
	meta, ok, _ := s.contractRuntimeWithErr(obj)
	return meta, ok
}

func (s *StateDB) contractRuntimeWithErr(obj *stateObject) (ContractRuntimeMetadata, bool, error) {
	if obj == nil || obj.deleted {
		return ContractRuntimeMetadata{}, false, nil
	}
	s.recordContractMetadataRead(obj.address)
	// A materialized or dirty protobuf may be mutated in place before
	// SetContract is called. Derive from the live object instead of caching it.
	if obj.contractMeta != nil || obj.contractMetaDirty {
		meta, ok := contractRuntimeMetadataFromProto(obj.address, obj.contractMeta)
		return meta, ok, nil
	}
	if obj.contractRuntimeLoaded {
		s.recordAccountKVRead(obj.address, kvdomains.ContractMetadata, contractMetaKVKey)
		return obj.contractRuntime, obj.contractRuntimeExists, nil
	}
	if meta, exists, hit := s.lookupContractRuntimeCache(obj); hit {
		s.recordAccountKVRead(obj.address, kvdomains.ContractMetadata, contractMetaKVKey)
		obj.contractRuntime = meta
		obj.contractRuntimeLoaded = true
		obj.contractRuntimeExists = exists
		return meta, exists, nil
	}
	data, ok, err := s.getAccountKVForDecodingFromObject(obj, obj.address, kvdomains.ContractMetadata, contractMetaKVKey)
	if err != nil {
		return ContractRuntimeMetadata{}, false, err
	}
	if !ok {
		obj.contractRuntime = ContractRuntimeMetadata{}
		obj.contractRuntimeLoaded = true
		obj.contractRuntimeExists = false
		s.storeContractRuntimeCache(obj, ContractRuntimeMetadata{}, false)
		return ContractRuntimeMetadata{}, false, nil
	}
	if len(data) == 0 {
		recorded := s.recordStateError(fmt.Sprintf("decode contract metadata %s", obj.address.Hex()), errors.New("empty value"))
		return ContractRuntimeMetadata{}, false, recorded
	}
	meta, err := decodeContractRuntimeMetadata(obj.address, data)
	if err != nil {
		recorded := s.recordStateError(fmt.Sprintf("decode contract metadata %s", obj.address.Hex()), err)
		return ContractRuntimeMetadata{}, false, recorded
	}
	obj.contractRuntime = meta
	obj.contractRuntimeLoaded = true
	obj.contractRuntimeExists = true
	s.storeContractRuntimeCache(obj, meta, true)
	return meta, true, nil
}

// GetContractVersion returns the contract's immutable creation Version without
// materializing ABI or scanning cold ContractMetadata history when a historical
// StateDB view observes matching head generation and metadata.
func (s *StateDB) GetContractVersion(addr tcommon.Address) (int32, bool) {
	obj := s.getStateObjectForField(addr, TransactionAccountFieldExistence)
	if obj == nil || obj.deleted {
		return 0, false
	}
	if obj.contractMeta != nil || obj.contractMetaDirty {
		s.recordContractMetadataRead(obj.address)
		if obj.contractMeta == nil {
			return 0, false
		}
		return obj.contractMeta.GetVersion(), true
	}
	if obj.contractRuntimeLoaded {
		s.recordContractMetadataRead(obj.address)
		return obj.contractRuntime.Version, obj.contractRuntimeExists
	}
	if meta, exists, hit := s.lookupContractRuntimeCache(obj); hit {
		s.recordContractMetadataRead(obj.address)
		s.recordAccountKVRead(obj.address, kvdomains.ContractMetadata, contractMetaKVKey)
		obj.contractRuntime = meta
		obj.contractRuntimeLoaded = true
		obj.contractRuntimeExists = exists
		return meta.Version, exists
	}
	if info, ok := s.contractStorageLayout(obj); ok {
		return info.version, true
	}
	return 0, false
}

// contractStorageLayoutHistorical resolves only the immutable storage-key
// layout fields from a PersistentHistoryReader view. When the account is a
// Contract at view.blockNum and its AccountKVGeneration still matches head with
// present head metadata, storageLayoutInfoAt serves the immutable fields from
// head with zero cold ContractMetadata scans. Mutable fields on
// obj.contractRuntime are intentionally NOT populated so ContractRuntime(addr)
// still performs an exact historical read for ConsumeUserResourcePercent and
// OriginEnergyLimit.
func (s *StateDB) contractStorageLayoutHistorical(obj *stateObject, view historicalLatestView) (contractStorageLayoutInfo, bool, bool, error) {
	if obj == nil || obj.deleted || view.reader == nil || s.transactionVersionedReader != nil {
		return contractStorageLayoutInfo{}, false, false, nil
	}
	if _, dirty := lookupKVEntry(obj.kvDirty, kvdomains.ContractMetadata, contractMetaKVKey); dirty {
		return contractStorageLayoutInfo{}, false, false, nil
	}
	if hasFreshAccountKVGeneration(obj) {
		s.recordContractMetadataRead(obj.address)
		s.recordAccountKVRead(obj.address, kvdomains.ContractMetadata, contractMetaKVKey)
		recordFreshAccountKVPointReadsAvoided(1)
		return contractStorageLayoutInfo{}, false, true, nil
	}
	// Guard against pre-funded EOAs that later receive a CREATE2 contract in the
	// same generation: only accounts that were already AccountType_Contract at
	// view.blockNum can share head's immutable creation metadata.
	if obj.account == nil || obj.account.Type() != corepb.AccountType_Contract {
		return contractStorageLayoutInfo{}, false, false, nil
	}
	s.recordContractMetadataRead(obj.address)
	s.recordAccountKVRead(obj.address, kvdomains.ContractMetadata, contractMetaKVKey)
	var (
		info   contractStorageLayoutInfo
		exists bool
		err    error
	)
	if view.useTxNum {
		ctxDesc := fmt.Sprintf("storage layout at txNum %d", view.targetTxNum)
		info, exists, err = view.reader.storageLayoutInfoAtTxNum(obj.address, obj.accountKVGeneration, view.blockNum, view.targetTxNum, true, ctxDesc)
	} else {
		ctxDesc := fmt.Sprintf("storage layout at block %d", view.blockNum)
		info, exists, err = view.reader.storageLayoutInfoAt(obj.address, obj.accountKVGeneration, view.blockNum, true, ctxDesc)
	}
	if err != nil {
		recorded := s.recordStateError(fmt.Sprintf("read contract metadata %s", obj.address.Hex()), err)
		return contractStorageLayoutInfo{}, false, true, recorded
	}
	return info, exists, true, nil
}

// contractStorageLayout resolves the immutable storage-key layout fields
// (addrHash, prefix, hashSlot, version) for obj without materializing ABI.
func (s *StateDB) contractStorageLayout(obj *stateObject) (contractStorageLayoutInfo, bool) {
	if obj == nil || obj.deleted {
		return contractStorageLayoutInfo{}, false
	}
	if obj.contractMeta != nil || obj.contractMetaDirty {
		s.recordContractMetadataRead(obj.address)
		return contractStorageLayoutFromProto(obj.address, obj.contractMeta)
	}
	if obj.contractRuntimeLoaded {
		s.recordContractMetadataRead(obj.address)
		s.recordAccountKVRead(obj.address, kvdomains.ContractMetadata, contractMetaKVKey)
		if !obj.contractRuntimeExists {
			return contractStorageLayoutInfo{}, false
		}
		return contractStorageLayoutInfo{
			addrHash: obj.contractRuntime.storageAddrHash,
			prefix:   obj.contractRuntime.storageKeyPrefix,
			hashSlot: obj.contractRuntime.storageKeyHashSlot,
			version:  obj.contractRuntime.Version,
		}, true
	}
	if view, ok := s.accountKVLatestReader.(historicalLatestView); ok && view.reader != nil {
		if info, exists, handled, err := s.contractStorageLayoutHistorical(obj, view); handled {
			if err != nil {
				return contractStorageLayoutInfo{}, false
			}
			return info, exists
		}
	}
	if meta, exists, hit := s.lookupContractRuntimeCache(obj); hit {
		s.recordContractMetadataRead(obj.address)
		s.recordAccountKVRead(obj.address, kvdomains.ContractMetadata, contractMetaKVKey)
		obj.contractRuntime = meta
		obj.contractRuntimeLoaded = true
		obj.contractRuntimeExists = exists
		if !exists {
			return contractStorageLayoutInfo{}, false
		}
		return contractStorageLayoutInfo{
			addrHash: meta.storageAddrHash,
			prefix:   meta.storageKeyPrefix,
			hashSlot: meta.storageKeyHashSlot,
			version:  meta.Version,
		}, true
	}
	s.recordContractMetadataRead(obj.address)
	data, ok, err := s.getAccountKVForDecodingFromObject(obj, obj.address, kvdomains.ContractMetadata, contractMetaKVKey)
	if err != nil || !ok {
		return contractStorageLayoutInfo{}, false
	}
	if len(data) == 0 {
		s.recordStateError(fmt.Sprintf("decode contract metadata %s", obj.address.Hex()), errors.New("empty value"))
		return contractStorageLayoutInfo{}, false
	}
	info, err := decodeContractStorageLayoutInfo(obj.address, data)
	if err != nil {
		s.recordStateError(fmt.Sprintf("decode contract metadata %s", obj.address.Hex()), err)
		return contractStorageLayoutInfo{}, false
	}
	return info, true
}
