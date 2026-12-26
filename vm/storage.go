package vm

import (
	"encoding/hex"
	"fmt"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

func (tvm *TVM) readStorage(addr tcommon.Address, key tcommon.Hash) (tcommon.Hash, bool, error) {
	if tvm.legacyStorage != nil {
		return tvm.readLegacyStorage(addr, key)
	}
	if !tvm.cfg.StorageAliasCheck && !tvm.cfg.OptimizeStorage {
		value, exists := tvm.StateDB.GetStateWithExist(addr, key)
		return value, exists, nil
	}
	if tvm.storage == nil {
		tvm.storage = &state.TVMStorage{
			Optimize:           tvm.cfg.OptimizeStorage,
			ProtectLegacyReads: tvm.cfg.ProtectLegacyStorageReads,
		}
	}
	value, exists, alias, err := tvm.storage.Read(tvm.StateDB, addr, key)
	if alias {
		return tcommon.Hash{}, false, storageAliasTimeout
	}
	return value, exists, err
}

func (tvm *TVM) writeStorage(addr tcommon.Address, key, value tcommon.Hash) error {
	if tvm.legacyStorage != nil {
		tvm.writeLegacyStorage(addr, key, value)
		return nil
	}
	if tvm.storage == nil {
		tvm.StateDB.SetState(addr, key, value)
		return nil
	}
	return tvm.storage.Write(tvm.StateDB, addr, key, value)
}

var emptyCodeHash = tcommon.Keccak256(nil)

// extCodeHash returns the persisted contract hash or computes it from code.
// Proposal 102 skips caching the result for an empty code byte array.
// Reading ContractRuntime first avoids materializing the full SmartContract
// protobuf (and pinning obj.contractMeta != nil across blocks) on the steady-
// state path where CodeHash is already persisted.
func (tvm *TVM) extCodeHash(addr tcommon.Address) tcommon.Hash {
	h, _ := tvm.extCodeHashChecked(addr)
	return h
}

func (tvm *TVM) extCodeHashChecked(addr tcommon.Address) (tcommon.Hash, error) {
	runtimeMeta, exists := tvm.StateDB.ContractRuntime(addr)
	if !exists {
		return emptyCodeHash, nil
	}
	if runtimeMeta.HasCodeHash {
		return runtimeMeta.CodeHash, nil
	}
	meta := tvm.StateDB.GetContract(addr)
	if meta == nil {
		return emptyCodeHash, nil
	}
	if cached := meta.GetCodeHash(); len(cached) > 0 {
		if len(cached) > tcommon.HashLength {
			return tcommon.Hash{}, fmt.Errorf("Data word can't exceed 32 bytes: 0x%s", hex.EncodeToString(cached))
		}
		return tcommon.BytesToHash(cached), nil
	}
	code := tvm.StateDB.GetCode(addr)
	hash := tcommon.Keccak256(code)
	if tvm.cfg.ProtectLegacyStorageReads && len(code) == 0 {
		return hash, nil
	}
	tvm.cacheContractCodeHash(addr, meta, hash)
	return hash, nil
}

func (tvm *TVM) cacheContractCodeHash(addr tcommon.Address, meta *contractpb.SmartContract, hash tcommon.Hash) {
	updated := proto.Clone(meta).(*contractpb.SmartContract)
	updated.CodeHash = hash.Bytes()
	tvm.StateDB.SetContract(addr, updated)
}
