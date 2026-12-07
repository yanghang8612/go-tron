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

	storageKeyPrefix   [storageKeyPrefixBytes]byte
	storageKeyHashSlot bool
}

func contractRuntimeMetadataFromProto(addr tcommon.Address, meta *contractpb.SmartContract) (ContractRuntimeMetadata, bool) {
	if meta == nil {
		return ContractRuntimeMetadata{}, false
	}
	prefix, hashSlot := javaStorageKeyLayout(addr, meta)
	return ContractRuntimeMetadata{
		OriginAddress:              tcommon.BytesToAddress(meta.GetOriginAddress()),
		ConsumeUserResourcePercent: meta.GetConsumeUserResourcePercent(),
		OriginEnergyLimit:          meta.GetOriginEnergyLimit(),
		Version:                    meta.GetVersion(),
		storageKeyPrefix:           prefix,
		storageKeyHashSlot:         hashSlot,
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
		meta.storageKeyPrefix, meta.storageKeyHashSlot = javaStorageKeyLayoutFields(addr, fields.TrxHash, fields.Version)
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
	meta.storageKeyPrefix, meta.storageKeyHashSlot = javaStorageKeyLayoutFields(addr, trxHash, meta.Version)
	return meta, nil
}

// ContractRuntime returns the lightweight metadata used by hot execution
// paths. It never materializes SmartContract's ABI graph for clean state.
func (s *StateDB) ContractRuntime(addr tcommon.Address) (ContractRuntimeMetadata, bool) {
	obj := s.getStateObjectForField(addr, TransactionAccountFieldExistence)
	if obj == nil || obj.deleted {
		return ContractRuntimeMetadata{}, false
	}
	return s.contractRuntime(obj)
}

func (s *StateDB) contractRuntime(obj *stateObject) (ContractRuntimeMetadata, bool) {
	if obj == nil || obj.deleted {
		return ContractRuntimeMetadata{}, false
	}
	s.recordContractMetadataRead(obj.address)
	// A materialized or dirty protobuf may be mutated in place before
	// SetContract is called. Derive from the live object instead of caching it.
	if obj.contractMeta != nil || obj.contractMetaDirty {
		return contractRuntimeMetadataFromProto(obj.address, obj.contractMeta)
	}
	if obj.contractRuntimeLoaded {
		return obj.contractRuntime, obj.contractRuntimeExists
	}
	data, ok, err := s.getAccountKVForDecoding(obj.address, kvdomains.ContractMetadata, contractMetaKVKey)
	if err != nil {
		return ContractRuntimeMetadata{}, false
	}
	if !ok || len(data) == 0 {
		obj.contractRuntime = ContractRuntimeMetadata{}
		obj.contractRuntimeLoaded = true
		obj.contractRuntimeExists = false
		return ContractRuntimeMetadata{}, false
	}
	meta, err := decodeContractRuntimeMetadata(obj.address, data)
	if err != nil {
		obj.contractRuntime = ContractRuntimeMetadata{}
		obj.contractRuntimeLoaded = true
		obj.contractRuntimeExists = false
		return ContractRuntimeMetadata{}, false
	}
	obj.contractRuntime = meta
	obj.contractRuntimeLoaded = true
	obj.contractRuntimeExists = true
	return meta, true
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
func (s *StateDB) contractStorageLayoutHistorical(obj *stateObject, view historicalLatestView) (contractStorageLayoutInfo, bool, bool) {
	if obj == nil || obj.deleted || view.reader == nil || s.transactionVersionedReader != nil {
		return contractStorageLayoutInfo{}, false, false
	}
	if _, dirty := lookupKVEntry(obj.kvDirty, kvdomains.ContractMetadata, contractMetaKVKey); dirty {
		return contractStorageLayoutInfo{}, false, false
	}
	if hasFreshAccountKVGeneration(obj) {
		s.recordContractMetadataRead(obj.address)
		s.recordAccountKVRead(obj.address, kvdomains.ContractMetadata, contractMetaKVKey)
		recordFreshAccountKVPointReadsAvoided(1)
		return contractStorageLayoutInfo{}, false, true
	}
	// Guard against pre-funded EOAs that later receive a CREATE2 contract in the
	// same generation: only accounts that were already AccountType_Contract at
	// view.blockNum can share head's immutable creation metadata.
	if obj.account == nil || obj.account.Type() != corepb.AccountType_Contract {
		return contractStorageLayoutInfo{}, false, false
	}
	s.recordContractMetadataRead(obj.address)
	s.recordAccountKVRead(obj.address, kvdomains.ContractMetadata, contractMetaKVKey)
	ctxDesc := fmt.Sprintf("storage layout at block %d", view.blockNum)
	info, exists, err := view.reader.storageLayoutInfoAt(obj.address, obj.accountKVGeneration, view.blockNum, ctxDesc)
	if err != nil {
		if !errors.Is(err, errContractLayoutDecode) {
			s.recordStateError(fmt.Sprintf("read contract metadata %s", obj.address.Hex()), err)
		}
		return contractStorageLayoutInfo{}, false, true
	}
	return info, exists, true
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
	if view, ok := s.accountKVLatestReader.(historicalLatestView); ok && view.reader != nil {
		if info, exists, handled := s.contractStorageLayoutHistorical(obj, view); handled {
			return info, exists
		}
	}
	s.recordContractMetadataRead(obj.address)
	data, ok, err := s.getAccountKVForDecodingFromObject(obj, obj.address, kvdomains.ContractMetadata, contractMetaKVKey)
	if err != nil || !ok || len(data) == 0 {
		return contractStorageLayoutInfo{}, false
	}
	info, err := decodeContractStorageLayoutInfo(obj.address, data)
	if err != nil {
		return contractStorageLayoutInfo{}, false
	}
	return info, true
}
