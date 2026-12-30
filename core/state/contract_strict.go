package state

import (
	"bytes"
	"fmt"

	"github.com/ethereum/go-ethereum/metrics"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

var emptyCodeHash = tcommon.Keccak256(nil)

var (
	stateCodeStrictObjectHitCounter      = metrics.NewRegisteredCounter("state/code_strict/source/object", nil)
	stateCodeStrictObjectPromoteCounter  = metrics.NewRegisteredCounter("state/code_strict/object_promotions", nil)
	stateCodeStrictObjectVerifiedCounter = metrics.NewRegisteredCounter("state/code_strict/object_verified_matches", nil)
	stateCodeStrictObjectHashCounter     = metrics.NewRegisteredCounter("state/code_strict/object_hash_checks", nil)
	stateCodeStrictSharedCacheHitCounter = metrics.NewRegisteredCounter("state/code_strict/source/shared_cache", nil)
	stateCodeStrictHotHitCounter         = metrics.NewRegisteredCounter("state/code_strict/source/hot", nil)
	stateCodeStrictHotMissCounter        = metrics.NewRegisteredCounter("state/code_strict/hot_misses", nil)
	stateCodeStrictColdHitCounter        = metrics.NewRegisteredCounter("state/code_strict/source/cold", nil)
	stateCodeStrictFinalMissCounter      = metrics.NewRegisteredCounter("state/code_strict/final_misses", nil)
	stateCodeStrictErrorCounter          = metrics.NewRegisteredCounter("state/code_strict/errors", nil)
)

// GetStateStrict is the archive/query counterpart of GetState. It preserves
// live overlay semantics while surfacing malformed contract metadata, corrupt
// storage values, and backend errors instead of degrading them to a zero slot.
func (s *StateDB) GetStateStrict(addr tcommon.Address, key tcommon.Hash) (tcommon.Hash, error) {
	obj := s.getStateObject(addr)
	if err := s.Error(); err != nil {
		return tcommon.Hash{}, err
	}
	if obj == nil || obj.deleted {
		return tcommon.Hash{}, nil
	}
	context := fmt.Sprintf("live storage value generation %d", obj.accountKVGeneration)
	read := func(domain kvdomains.KVDomain, row []byte) ([]byte, bool, error) {
		if domain == kvdomains.ContractStorage {
			if len(row) == tcommon.HashLength {
				if _, dirty := obj.dirtyStorage[key]; dirty {
					slot := obj.storage[key]
					return bytes.Clone(slot.value[:]), true, nil
				}
				if _, current := lookupKVEntry(obj.kvDirty, domain, row); current {
					return s.getAccountKVForDecoding(addr, domain, row)
				}
				if slot, ok := obj.storage[key]; ok {
					return bytes.Clone(slot.value[:]), true, nil
				}
			} else if _, current := lookupKVEntry(obj.kvDirty, domain, row); current {
				return s.getAccountKVForDecoding(addr, domain, row)
			} else if _, dirty := obj.dirtyStorage[key]; dirty {
				// Direct logical SetState already tombstoned any 48-byte row;
				// fall through to the 32-byte legacy branch where dirtyStorage wins.
				return nil, false, nil
			}
			if obj.overrideClearedStorage {
				return nil, false, nil
			}
		}
		return s.getAccountKVForDecoding(addr, domain, row)
	}
	if obj.contractMeta != nil || obj.contractMetaDirty {
		return readStorageRowsWithMetadata(addr, key, context, obj.contractMeta, read)
	}
	return readStorageRows(addr, key, context, read)
}

// GetCodeStrict returns verified live bytecode. A database-owned positive cache
// may satisfy the immutable content hash directly; on a cache miss, durable and
// cold-history storage errors are preserved.
func (s *StateDB) GetCodeStrict(addr tcommon.Address) ([]byte, error) {
	obj := s.getStateObject(addr)
	return s.getCodeStrictLoaded(addr, obj)
}

func (s *StateDB) getCodeStrictLoaded(addr tcommon.Address, obj *stateObject) ([]byte, error) {
	if err := s.Error(); err != nil {
		return nil, err
	}
	if obj == nil || obj.deleted {
		return nil, nil
	}
	if obj.code != nil {
		if s.matchesCachedStateCode(obj.codeHash, obj.code) {
			stateCodeStrictObjectVerifiedCounter.Inc(1)
			stateCodeStrictObjectHitCounter.Inc(1)
			return obj.code, nil
		}
		if obj.codeHash != (tcommon.Hash{}) {
			stateCodeStrictObjectHashCounter.Inc(1)
			if actual := tcommon.Keccak256(obj.code); actual != obj.codeHash {
				stateCodeCacheRejectCounter.Inc(1)
				stateCodeStrictErrorCounter.Inc(1)
				stateCodeDiagnosticContext{state: s, address: addr, addressKnown: true, source: "strict_object"}.report(obj.codeHash, actual, len(obj.code))
				return nil, &StateCodeCorruptError{Hash: obj.codeHash, Actual: actual, detail: fmt.Sprintf("cached contract runtime code hash mismatch contract=%s codeHash=%s", addr.Hex(), obj.codeHash.Hex())}
			}
		}
		stateCodeStrictObjectHitCounter.Inc(1)
		if store := s.getStateCodeStore(); store != nil && s.admitVerifiedStateCode(obj.codeHash, obj.code, store) {
			stateCodeStrictObjectPromoteCounter.Inc(1)
		}
		return obj.code, nil
	}
	if obj.codeDirty || obj.codeHash == (tcommon.Hash{}) || obj.codeHash == emptyCodeHash {
		return nil, nil
	}
	if len(obj.codeReadOnly) > 0 && obj.codeReadOnlyHash == obj.codeHash {
		obj.code = append([]byte(nil), obj.codeReadOnly...)
		stateCodeStrictObjectVerifiedCounter.Inc(1)
		stateCodeStrictObjectHitCounter.Inc(1)
		if store := s.getStateCodeStore(); store != nil && s.admitVerifiedStateCode(obj.codeHash, obj.code, store) {
			stateCodeStrictObjectPromoteCounter.Inc(1)
		}
		return obj.code, nil
	}
	code, ok, err := s.readStateCodeStrictWithContext(obj.codeHash, stateCodeDiagnosticContext{state: s, address: addr, addressKnown: true, source: "strict_hot"})
	if err != nil {
		stateCodeStrictErrorCounter.Inc(1)
		return nil, err
	}
	if ok {
		obj.code = code
		return code, nil
	}
	if s.codeColdHistory != nil {
		if code, ok, err := s.codeColdHistory.GetCodeAtOrBefore(obj.codeHash, s.codeColdTxNum); err != nil {
			stateCodeStrictErrorCounter.Inc(1)
			return nil, err
		} else if ok && len(code) > 0 {
			if actual := tcommon.Keccak256(code); actual != obj.codeHash {
				stateCodeCacheRejectCounter.Inc(1)
				stateCodeStrictErrorCounter.Inc(1)
				stateCodeDiagnosticContext{state: s, address: addr, addressKnown: true, source: "strict_cold"}.report(obj.codeHash, actual, len(code))
				return nil, &StateCodeCorruptError{Hash: obj.codeHash, Actual: actual, detail: fmt.Sprintf("cold contract runtime code hash mismatch contract=%s codeHash=%s", addr.Hex(), obj.codeHash.Hex())}
			}
			stateCodeStrictColdHitCounter.Inc(1)
			obj.code = append([]byte(nil), code...)
			if store := s.getStateCodeStore(); store != nil {
				s.admitVerifiedStateCode(obj.codeHash, obj.code, store)
			}
			return obj.code, nil
		}
	}
	stateCodeStrictFinalMissCounter.Inc(1)
	return nil, &StateCodeMissingError{Address: addr, Hash: obj.codeHash}
}

// GetCodeReadOnlyStrict returns verified live bytecode and its hash for
// read-only execution and validation paths (e.g. VMActuator trigger checks).
// When the database code cache already holds the hash-verified canonical bytes
// for an unmodified contract, this avoids both defensive bytecode cloning and
// per-transaction full-bytecode bytes.Equal comparisons against obj.code.
// Callers MUST treat the returned slice as immutable.
func (s *StateDB) GetCodeReadOnlyStrict(addr tcommon.Address) ([]byte, tcommon.Hash, error) {
	obj := s.getStateObject(addr)
	if err := s.Error(); err != nil {
		return nil, tcommon.Hash{}, err
	}
	if obj == nil || obj.deleted {
		return nil, tcommon.Hash{}, nil
	}
	codeHash := obj.codeHash
	if codeHash == emptyCodeHash && len(obj.code) == 0 {
		return nil, codeHash, nil
	}
	if !obj.codeDirty && codeHash != (tcommon.Hash{}) {
		if len(obj.codeReadOnly) > 0 && obj.codeReadOnlyHash == codeHash {
			stateCodeStrictObjectVerifiedCounter.Inc(1)
			stateCodeStrictObjectHitCounter.Inc(1)
			return obj.codeReadOnly, codeHash, nil
		}
		if code, ok := s.cachedStateCodeReadOnly(codeHash, s.getStateCodeStore()); ok {
			obj.codeReadOnly = code
			obj.codeReadOnlyHash = codeHash
			stateCodeStrictSharedCacheHitCounter.Inc(1)
			return code, codeHash, nil
		}
	}
	if codeHash == (tcommon.Hash{}) && len(obj.code) == 0 {
		return nil, emptyCodeHash, nil
	}
	// Reuse the already-loaded object so a cache miss preserves identical
	// narrow OCC read dependencies ({TransactionAccessCode, Existence}) without
	// escalating to a coarse TransactionAccessAccount read barrier.
	code, err := s.getCodeStrictLoaded(addr, obj)
	if err != nil {
		return nil, obj.codeHash, err
	}
	if obj.codeHash == (tcommon.Hash{}) {
		if len(code) > 0 {
			obj.codeHash = tcommon.Keccak256(code)
		} else {
			return nil, emptyCodeHash, nil
		}
	}
	codeHash = obj.codeHash
	if len(code) > 0 && !obj.codeDirty && codeHash != (tcommon.Hash{}) {
		if ro, ok := s.cachedStateCodeReadOnly(codeHash, s.getStateCodeStore()); ok {
			obj.codeReadOnly = ro
			obj.codeReadOnlyHash = codeHash
			return ro, codeHash, nil
		}
	}
	return code, codeHash, nil
}

func (s *StateDB) ReadContractStateStrict(addr tcommon.Address) (*types.ContractState, bool, error) {
	obj := s.getStateObject(addr)
	if obj == nil {
		if err := s.Error(); err != nil {
			return nil, false, err
		}
		return nil, false, nil
	}
	if obj.deleted {
		return nil, false, nil
	}
	data, ok, err := s.GetAccountKV(addr, kvdomains.ContractRuntimeState, contractStateKVKey)
	if err != nil {
		return nil, false, err
	}
	if !ok && obj.accountKVGeneration > 0 {
		for gen := obj.accountKVGeneration; gen > 0; gen-- {
			prevData, prevOK, prevErr := s.readAccountKVLatest(addr, gen-1, kvdomains.ContractRuntimeState, contractStateKVKey)
			if prevErr != nil {
				return nil, false, prevErr
			}
			if prevOK {
				data = prevData
				ok = true
				break
			}
		}
	}
	if !ok {
		return nil, false, nil
	}
	if len(data) == 0 {
		return nil, true, fmt.Errorf("decode contract state %s: empty value", addr.Hex())
	}
	pb, err := statecodec.UnmarshalContractState(data)
	if err != nil {
		return nil, true, fmt.Errorf("decode contract state %s: %w", addr.Hex(), err)
	}
	return types.NewContractStateFromPB(pb), true, nil
}

func (s *StateDB) ReadContractABIStrict(addr tcommon.Address) (*contractpb.SmartContract_ABI, bool, error) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return nil, false, s.Error()
	}
	data, ok, err := s.GetAccountKV(addr, kvdomains.ContractABI, contractABIKVKey)
	if err != nil || !ok {
		return nil, ok, err
	}
	var abi contractpb.SmartContract_ABI
	if err := statecodec.Unmarshal(data, &abi); err != nil {
		return nil, true, fmt.Errorf("decode contract abi %s: %w", addr.Hex(), err)
	}
	if err := s.Error(); err != nil {
		return nil, true, err
	}
	return &abi, true, nil
}
