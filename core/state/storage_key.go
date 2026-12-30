package state

import (
	"fmt"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

const storageKeyPrefixBytes = 16

func javaStorageRowKey(addr tcommon.Address, key tcommon.Hash, meta *contractpb.SmartContract) tcommon.Hash {
	prefix, hashSlot := javaStorageKeyLayout(addr, meta)
	return storageRowKeyWithLayout(key, prefix, hashSlot)
}

// LegacyStorageRowKey returns the historical 32-byte java-tron row key.
func LegacyStorageRowKey(addr tcommon.Address, key tcommon.Hash, meta *contractpb.SmartContract) tcommon.Hash {
	return javaStorageRowKey(addr, key, meta)
}

const OptimizedStorageRowKeyLength = storageKeyPrefixBytes + tcommon.HashLength

// OptimizedStorageRowKey returns the java-tron 48-byte storage migration key.
func OptimizedStorageRowKey(addr tcommon.Address, key tcommon.Hash, meta *contractpb.SmartContract) []byte {
	addrHash := javaStorageAddressHash(addr, meta.GetTrxHash())
	var row [OptimizedStorageRowKeyLength]byte
	return appendOptimizedStorageRowKeyWithAddrHash(row[:0], addrHash, key)
}

func appendOptimizedStorageRowKeyWithAddrHash(dst []byte, addrHash, key tcommon.Hash) []byte {
	var seed [2 * tcommon.HashLength]byte
	copy(seed[:], addrHash[:])
	copy(seed[tcommon.HashLength:], key[:])
	slotHash := tcommon.Keccak256(seed[:])
	dst = append(dst, addrHash[:storageKeyPrefixBytes]...)
	return append(dst, slotHash[:]...)
}

func javaStorageKeyLayout(addr tcommon.Address, meta *contractpb.SmartContract) ([storageKeyPrefixBytes]byte, bool) {
	if meta == nil {
		return javaStorageKeyLayoutFields(addr, nil, 0)
	}
	return javaStorageKeyLayoutFields(addr, meta.GetTrxHash(), meta.GetVersion())
}

func javaStorageKeyLayoutFields(addr tcommon.Address, trxHash []byte, version int32) ([storageKeyPrefixBytes]byte, bool) {
	addrHash := javaStorageAddressHash(addr, trxHash)
	var prefix [storageKeyPrefixBytes]byte
	copy(prefix[:], addrHash[:storageKeyPrefixBytes])
	return prefix, version == 1
}

func javaStorageAddressHash(addr tcommon.Address, trxHash []byte) tcommon.Hash {
	var seed [tcommon.AddressLength + tcommon.HashLength]byte
	copy(seed[:], addr[:])
	seedLen := len(addr)
	// Java treats any nonempty trx_hash as an address salt.
	hasTrxHash := len(trxHash) != 0
	var addrSeed []byte
	if hasTrxHash && len(trxHash) > tcommon.HashLength {
		// Protocol hashes are 32 bytes, but preserve the historical behavior for
		// malformed/imported metadata instead of silently truncating its seed.
		addrSeed = make([]byte, len(addr)+len(trxHash))
		copy(addrSeed, addr[:])
		copy(addrSeed[len(addr):], trxHash)
	} else {
		if hasTrxHash {
			seedLen += copy(seed[seedLen:], trxHash)
		}
		addrSeed = seed[:seedLen]
	}
	return tcommon.Keccak256(addrSeed)
}

func storageRowKeyWithLayout(key tcommon.Hash, prefix [storageKeyPrefixBytes]byte, hashSlot bool) tcommon.Hash {
	src := key
	if hashSlot {
		src = tcommon.Keccak256(key[:])
	}

	var rowKey tcommon.Hash
	copy(rowKey[:storageKeyPrefixBytes], prefix[:])
	copy(rowKey[storageKeyPrefixBytes:], src[storageKeyPrefixBytes:])
	return rowKey
}

func (s *stateObject) setCachedStorageLayout(addrHash tcommon.Hash, prefix [storageKeyPrefixBytes]byte, hashSlot bool, meta *contractpb.SmartContract) {
	s.storageAddrHash = addrHash
	s.storageKeyPrefix = prefix
	s.storageKeyHashSlot = hashSlot
	if meta != nil {
		trxHash := meta.GetTrxHash()
		if len(trxHash) <= tcommon.HashLength {
			s.storageLayoutFromMeta = true
			s.storageLayoutVersion = meta.GetVersion()
			s.storageLayoutTrxHashLen = uint8(len(trxHash))
			s.storageLayoutTrxHash = tcommon.Hash{}
			copy(s.storageLayoutTrxHash[:], trxHash)
			s.storageKeyLayoutCached = true
			return
		}
		// Oversized non-standard trxHash (>32B): keep layout cached unless
		// meta is mutated (rare; recompute via contractMeta check when needed).
		s.storageLayoutFromMeta = false
		s.storageLayoutTrxHashLen = 0xff
		s.storageKeyLayoutCached = true
		return
	}
	s.storageLayoutFromMeta = false
	s.storageLayoutVersion = 0
	s.storageLayoutTrxHashLen = 0
	s.storageLayoutTrxHash = tcommon.Hash{}
	s.storageKeyLayoutCached = true
}

func (s *stateObject) storageLayoutMatchesMeta() bool {
	if !s.storageKeyLayoutCached {
		return false
	}
	if s.contractMeta == nil {
		return !s.storageLayoutFromMeta && s.storageLayoutTrxHashLen != 0xff
	}
	if !s.storageLayoutFromMeta {
		return false
	}
	trxHash := s.contractMeta.GetTrxHash()
	if s.contractMeta.GetVersion() != s.storageLayoutVersion || len(trxHash) != int(s.storageLayoutTrxHashLen) {
		return false
	}
	for i := 0; i < len(trxHash); i++ {
		if trxHash[i] != s.storageLayoutTrxHash[i] {
			return false
		}
	}
	return true
}

func (s *stateObject) storageRowKey(key tcommon.Hash, meta *contractpb.SmartContract) tcommon.Hash {
	if !s.storageKeyLayoutCached {
		addrHash := javaStorageAddressHash(s.address, meta.GetTrxHash())
		var prefix [storageKeyPrefixBytes]byte
		copy(prefix[:], addrHash[:storageKeyPrefixBytes])
		s.setCachedStorageLayout(addrHash, prefix, meta != nil && meta.GetVersion() == 1, meta)
	}
	return storageRowKeyWithLayout(key, s.storageKeyPrefix, s.storageKeyHashSlot)
}

func (s *stateObject) invalidateStorageKeyLayout() {
	s.storageKeyLayoutCached = false
	s.storageLayoutFromMeta = false
	s.storageLayoutTrxHashLen = 0
	// Clean logical storage observations depend on the active contract metadata
	// layout (TrxHash / Version). Drop non-dirty slots so a temporary layout
	// transition or rollback cannot leak stale observations across layouts.
	if len(s.storage) > 0 {
		if len(s.dirtyStorage) == 0 {
			clear(s.storage)
		} else {
			for slot := range s.storage {
				if _, dirty := s.dirtyStorage[slot]; !dirty {
					delete(s.storage, slot)
				}
			}
		}
	}
}

func storageRowKeyFromFlatLatest(latest accountKVLatestGenerationReader, addr tcommon.Address, generation uint64, key tcommon.Hash) (tcommon.Hash, error) {
	var meta *contractpb.SmartContract
	if latest == nil {
		return javaStorageRowKey(addr, key, nil), nil
	}
	if data, ok, err := latest.KVLatest(addr, generation, kvdomains.ContractMetadata, contractMetaKVKey); err != nil {
		return tcommon.Hash{}, err
	} else if ok {
		if len(data) == 0 {
			return tcommon.Hash{}, fmt.Errorf("decode contract metadata for storage key %s generation %d: empty value", addr.Hex(), generation)
		}
		var sc contractpb.SmartContract
		if err := statecodec.Unmarshal(data, &sc); err != nil {
			return tcommon.Hash{}, fmt.Errorf("decode contract metadata for storage key %s generation %d: %w", addr.Hex(), generation, err)
		}
		meta = &sc
	}
	return javaStorageRowKey(addr, key, meta), nil
}

func decodeStorageValueHash(context string, raw []byte) (tcommon.Hash, error) {
	if len(raw) > tcommon.HashLength {
		return tcommon.Hash{}, fmt.Errorf("%s: storage value length %d, want <= %d", context, len(raw), tcommon.HashLength)
	}
	var h tcommon.Hash
	copy(h[tcommon.HashLength-len(raw):], raw)
	return h, nil
}
