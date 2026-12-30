package state

import (
	"bytes"
	"fmt"
	"math"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

const (
	journalSlabChunkSize   = 128
	journalSlabMaxRetained = 16
)

// journalSlab bump-allocates stable pointers to journal entries inside a
// single-goroutine StateDB without touching global sync.Pool queues. Chunks
// never move once allocated, and reset() clears used elements in bulk while
// capping retained slabs so pathological blocks cannot pin memory.
type journalSlab[T any] struct {
	chunks    [][]T
	chunkIdx  int
	usedChunk int
	elemIdx   int
}

func (s *journalSlab[T]) alloc() *T {
	if s.usedChunk == 0 {
		if len(s.chunks) == 0 {
			s.chunks = append(s.chunks, make([]T, journalSlabChunkSize))
		}
		s.chunkIdx = 0
		s.usedChunk = 1
		s.elemIdx = 0
	} else if s.elemIdx >= len(s.chunks[s.chunkIdx]) {
		next := s.chunkIdx + 1
		if next < len(s.chunks) {
			s.chunkIdx = next
			if next+1 > s.usedChunk {
				s.usedChunk = next + 1
			}
			s.elemIdx = 0
		} else {
			s.chunks = append(s.chunks, make([]T, journalSlabChunkSize))
			s.chunkIdx = next
			s.usedChunk = len(s.chunks)
			s.elemIdx = 0
		}
	}
	p := &s.chunks[s.chunkIdx][s.elemIdx]
	s.elemIdx++
	return p
}

func (s *journalSlab[T]) reset() {
	if s.usedChunk == 0 {
		return
	}
	for i := 0; i < s.usedChunk && i < len(s.chunks); i++ {
		used := len(s.chunks[i])
		if i == s.chunkIdx && s.elemIdx < used {
			used = s.elemIdx
		}
		clear(s.chunks[i][:used])
	}
	if len(s.chunks) > journalSlabMaxRetained {
		clear(s.chunks[journalSlabMaxRetained:])
		s.chunks = s.chunks[:journalSlabMaxRetained]
	}
	if cap(s.chunks) > journalSlabMaxRetained*4 {
		compact := make([][]T, len(s.chunks))
		copy(compact, s.chunks)
		s.chunks = compact
	}
	s.chunkIdx = 0
	s.usedChunk = 0
	s.elemIdx = 0
}

// journalChange represents a single undoable state change.
type journalChange interface {
	revert(stateObjects map[tcommon.Address]*stateObject, witnesses map[tcommon.Address]*types.Witness)
}

// javaAccountPutChange records that java-tron unconditionally invoked
// AccountStore.put(address) (e.g. via MUtil.transferAllToken,
// Program.transferDelegatedResourceToInheritor / transferFrozenV2BalanceToInheritor,
// or TransactionTrace's zero-energy resource-optimization path) without
// mutating any flat-state Account field. Recording it on the journal ensures
// JavaAccountStateRoot refreshes the address's accountTrie leaf on commit while
// automatically discarding it when a reverting sub-call or tx unwinds the
// journal past this entry.
type javaAccountPutChange struct {
	address tcommon.Address
}

func (javaAccountPutChange) revert(map[tcommon.Address]*stateObject, map[tcommon.Address]*types.Witness) {
}

type recyclableJournalChange interface {
	journalChange
	release()
}

// accountChange records the previous account state for revert.
type accountChange struct {
	deleteOnly             bool
	address                tcommon.Address
	prev                   []byte // serialized Account protobuf before mutation, nil if account didn't exist
	prevLatest             []byte // encoded flat account-latest envelope before mutation
	prevProtoLoaded        bool   // prev came directly from this block's durable envelope load
	prevArena              bool   // prev points into StateDB.journalLatestArena (do not retain past resetJournal)
	prevDeleted            bool
	prevCreated            bool
	prevSelfDestruct       bool
	hasPrevDirty           bool
	prevDirty              bool
	prevAccountDirty       bool
	prevCodeDirty          bool
	prevGenDirty           bool
	prevLocalAccountFields uint32
	newLocalAccountFields  uint32
	prevSyntheticCandidate bool
}

func (e *accountChange) release() {
	*e = accountChange{}
}

// accountScalarChange is the compact history-disabled pre-image for the hot
// Account fields changed by balance and resource accounting. These fields are
// deliberately captured as one group: the first scalar write in a snapshot
// interval records one cheap undo entry and subsequent scalar writes coalesce
// into it. Any non-scalar Account mutation still appends accountChange, so
// map/repeated/message fields retain the full deterministic protobuf rollback
// path.
type accountScalarChange struct {
	address   tcommon.Address
	prevProto []byte
	// prevProtoLoaded restores the one-block retention marker when a mutation
	// reverts back to the original durable envelope bytes.
	prevProtoLoaded bool

	accountType        corepb.AccountType
	balance            int64
	allowance          int64
	latestWithdrawTime int64

	netUsage               int64
	latestOperationTime    int64
	latestConsumeTime      int64
	freeNetUsage           int64
	latestConsumeFreeTime  int64
	netWindowSize          int64
	netWindowOptimized     bool
	hasPrevDirty           bool
	prevDirty              bool
	prevAccountDirty       bool
	prevLocalAccountFields uint32
	newLocalAccountFields  uint32
}

func (e *accountScalarChange) release() {
	*e = accountScalarChange{}
}

func (e *accountScalarChange) revert(stateObjects map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	obj := stateObjects[e.address]
	if obj == nil || obj.account == nil {
		return
	}
	pb := obj.account.Proto()
	pb.Type = e.accountType
	pb.Balance = e.balance
	pb.Allowance = e.allowance
	pb.LatestWithdrawTime = e.latestWithdrawTime
	pb.NetUsage = e.netUsage
	pb.LatestOprationTime = e.latestOperationTime
	pb.LatestConsumeTime = e.latestConsumeTime
	pb.FreeNetUsage = e.freeNetUsage
	pb.LatestConsumeFreeTime = e.latestConsumeFreeTime
	pb.NetWindowSize = e.netWindowSize
	pb.NetWindowOptimized = e.netWindowOptimized
	obj.accountProto = e.prevProto
	obj.accountProtoLoaded = e.prevProtoLoaded
	obj.accountResourceLoaded = false
	clearAccountFrozenBandwidthCache(obj)
	obj.accountTronPowerLoaded = false
	if e.hasPrevDirty {
		obj.dirty = e.prevDirty
		obj.accountDirty = e.prevAccountDirty
		obj.localAccountFields = e.prevLocalAccountFields
	} else {
		obj.dirty = true
		obj.accountDirty = true
		obj.localAccountFields = localAccFieldFull
	}
}

func (e accountChange) revert(stateObjects map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	if e.prev == nil {
		clearAccountFrozenBandwidthCache(stateObjects[e.address])
		delete(stateObjects, e.address)
	} else {
		acc, err := types.UnmarshalAccount(e.prev, e.address)
		if err != nil {
			return
		}
		obj := stateObjects[e.address]
		if obj == nil {
			obj = newStateObject(e.address, acc)
			stateObjects[e.address] = obj
		} else {
			clearAccountFrozenBandwidthCache(obj)
			obj.account = acc
		}
		// accountChange pre-images are produced by deterministicAccountProto,
		// so the restored object can reuse the exact bytes until its next
		// mutation. The journal owns the backing slice for as long as the object
		// can reference it, including after the entry is removed on revert.
		if e.prevArena {
			obj.accountProto = nil
			obj.accountProtoLoaded = false
		} else {
			obj.accountProto = e.prev
			obj.accountProtoLoaded = e.prevProtoLoaded
		}
		obj.accountMapsLoaded = false
		obj.accountPermissionsLoaded = false
		clearAccountPermissionCaches(obj)
		obj.accountVotesLoaded = false
		obj.accountStakeV2Loaded = false
		clearAccountFrozenV2PointCache(obj)
		obj.accountFrozenSupplyLoaded = false
		obj.accountResourceLoaded = false
		clearAccountResourceRawCache(obj)
		obj.accountTronPowerLoaded = false
		if e.hasPrevDirty {
			obj.dirty = e.prevDirty
			obj.accountDirty = e.prevAccountDirty
			obj.codeDirty = e.prevCodeDirty
			obj.localAccountFields = e.prevLocalAccountFields
		} else {
			obj.dirty = true
			obj.accountDirty = true
			obj.localAccountFields = localAccFieldFull
		}
		obj.deleted = e.prevDeleted
		obj.created = e.prevCreated
		obj.selfDestructed = e.prevSelfDestruct
	}
}

// witnessChange records the previous witness state for revert.
type witnessChange struct {
	wasDirty bool
	address  tcommon.Address
	prev     *types.Witness // nil means witness didn't exist before
}

func (e witnessChange) revert(_ map[tcommon.Address]*stateObject, witnesses map[tcommon.Address]*types.Witness) {
	if e.prev == nil {
		delete(witnesses, e.address)
	} else {
		witnesses[e.address] = e.prev
	}
}

type witnessDirtyClearChange struct {
	prev []tcommon.Address
}

func (e witnessDirtyClearChange) revert(_ map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
}

type shieldedBestChange struct {
	prev shieldedBestCache
}

func (e shieldedBestChange) revert(_ map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
}

// Masking an optimized row may cache its legacy fallback even on a no-op write.
type optimizedSlotMaskChange struct {
	address tcommon.Address
	key     tcommon.Hash
}

func (e optimizedSlotMaskChange) revert(objects map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	if obj := objects[e.address]; obj != nil {
		delete(obj.storage, e.key)
	}
}

type storageOverrideChange struct {
	address           tcommon.Address
	storage           map[tcommon.Hash]storageSlot
	dirtyStorage      map[tcommon.Hash]storageOrigin
	kvDirty           map[string]kvEntry
	live              int
	cleared, wasDirty bool
}

func (e storageOverrideChange) revert(objects map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	if obj := objects[e.address]; obj != nil {
		obj.releaseStorage()
		obj.releaseDirtyStorage()
		obj.releaseLegacyStorageRows()
		obj.releaseKVDirty()
		obj.storage, obj.storageHighWater = e.storage, len(e.storage)
		obj.dirtyStorage, obj.dirtyStorageHighWater = e.dirtyStorage, len(e.dirtyStorage)
		obj.dirtyStoragePhysIdx = nil
		obj.kvDirty, obj.kvDirtyHighWater, obj.kvDirtyLiveCount = e.kvDirty, len(e.kvDirty), e.live
		obj.overrideClearedStorage, obj.dirty = e.cleared, e.wasDirty
	}
}

// storageChange records a single storage slot change for revert.
type storageChange struct {
	wasDirty               bool
	address                tcommon.Address
	key                    tcommon.Hash
	prev                   tcommon.Hash
	prevExists             bool
	prevDirty              bool
	prevFromKV             bool
	prevPhysicalZero       uint8
	prevPhysicalNonZeroLen uint8
	prevRaw                []byte
	prevRawExists          bool
	hasPrevRaw             bool
	rowKey                 tcommon.Hash
	hasRowKey              bool
	needDurablePrev        bool
	txFinalizeEpoch        uint64
}

func (e *storageChange) release() {
	*e = storageChange{}
}

func (e *storageChange) revert(stateObjects map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	obj := stateObjects[e.address]
	if obj == nil {
		if !e.prevDirty || e.prev == (tcommon.Hash{}) {
			return
		}
		obj = newRestoredLocalStateObject(e.address)
		stateObjects[e.address] = obj
	}
	// A zero/non-existent value from an earlier successful transaction in
	// the same block is a pending delete that must continue to shadow the
	// durable pre-block row. Dropping it from the cache here would make the
	// next SLOAD fall through to disk and resurrect the old non-zero value.
	// Conversely, a clean absent pre-image OR a value sourced from a dirty
	// physical kvDirty row (which may itself be undone next in this revert)
	// must be evicted from clean obj.storage so stale physical overlay bytes
	// never poison future reads or MuHash before-images.
	if !e.prevDirty && (e.prevFromKV || e.needDurablePrev || (e.prev == (tcommon.Hash{}) && !e.prevExists && e.prevPhysicalZero == 0)) {
		delete(obj.storage, e.key)
	} else {
		obj.cacheStorageSlot(e.key, storageSlot{
			value:              e.prev,
			exists:             e.prevExists,
			physicalZero:       e.prevPhysicalZero,
			physicalNonZeroLen: e.prevPhysicalNonZeroLen,
		})
	}
	if e.prevDirty {
		if _, ok := obj.dirtyStorage[e.key]; !ok {
			// A valid production path always retains the first-write origin.
			// Preserve fallback behavior if a synthetic stateObject omitted it.
			obj.recordDirtyStorageOrigin(e.key, storageOrigin{})
		}
	} else {
		obj.deleteDirtyStorageOrigin(e.key)
	}
	obj.dirty = e.wasDirty
}

// storageOriginReconcileChange reverts layout-reconciliation metadata updates
// on an existing dirtyStorage entry when a nested contract metadata change
// rolls back.
type storageOriginReconcileChange struct {
	address            tcommon.Address
	key                tcommon.Hash
	prevReconciledOpt  bool
	prevReconciledHash tcommon.Hash
}

func (e storageOriginReconcileChange) revert(stateObjects map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	obj := stateObjects[e.address]
	if obj == nil {
		return
	}
	origin, ok := obj.dirtyStorage[e.key]
	if !ok {
		return
	}
	origin.reconciledOpt = e.prevReconciledOpt
	origin.reconciledAddrHash = e.prevReconciledHash
	obj.dirtyStorage[e.key] = origin
}

// storageOverlayClearChange restores a logical dirtyStorage/storage slot that
// was cleared when a physical ContractStorage row write superseded it in the
// same block. It also carries the tx-boundary logical value (prevLogical /
// hadLogical) and its 32-byte legacy rowKey so domain-change history emits the
// exact transition even if the superseding physical write is a durable no-op.
type storageOverlayClearChange struct {
	address                tcommon.Address
	key                    tcommon.Hash
	rowKey                 tcommon.Hash
	prevOrigin             storageOrigin
	prevSlot               storageSlot
	hadSlot                bool
	prevLogical            tcommon.Hash
	hadLogical             bool
	clearedAtFinalizeEpoch uint64
}

func (e storageOverlayClearChange) revert(stateObjects map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	obj := stateObjects[e.address]
	if obj == nil {
		if !e.hadSlot || e.prevSlot.value == (tcommon.Hash{}) {
			return
		}
		obj = newRestoredLocalStateObject(e.address)
		stateObjects[e.address] = obj
	}
	obj.recordDirtyStorageOrigin(e.key, e.prevOrigin)
	if e.hadSlot {
		obj.cacheStorageSlot(e.key, e.prevSlot)
	} else {
		delete(obj.storage, e.key)
	}
	obj.markDirty()
}

// codeChange records a code change for revert.
type codeChange struct {
	address                  tcommon.Address
	prevCode                 []byte
	prevHash                 tcommon.Hash
	prevLatest               []byte
	hasPrevDirty             bool
	prevDirty                bool
	prevCodeDirty            bool
	prevAccountDirty         bool
	prevCreated              bool
	prevGenDirty             bool
	prevLocalAccountFields   uint32
	prevSyntheticCandidate   bool
	fromDelete               bool
	promoteRollbackPreimages []int
}

func (e codeChange) revert(stateObjects map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	obj := stateObjects[e.address]
	if obj == nil {
		if len(e.prevCode) == 0 {
			return
		}
		obj = newRestoredLocalStateObject(e.address)
		stateObjects[e.address] = obj
	}
	obj.code = e.prevCode
	obj.codeHash = e.prevHash
	if e.hasPrevDirty {
		obj.dirty = e.prevDirty
		obj.codeDirty = e.prevCodeDirty
	} else {
		obj.codeDirty = true
	}
	obj.codeReadOnly = nil
	obj.codeReadOnlyHash = tcommon.Hash{}
}

// contractMetaChange records a contract metadata change for revert.
type contractMetaChange struct {
	address       tcommon.Address
	prevMeta      *contractpb.SmartContract
	prevMetaBytes []byte
	prevDirty     bool
}

func (e contractMetaChange) revert(stateObjects map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	obj := stateObjects[e.address]
	if obj == nil {
		if e.prevMeta == nil && len(e.prevMetaBytes) == 0 {
			return
		}
		obj = newRestoredLocalStateObject(e.address)
		stateObjects[e.address] = obj
	}
	obj.contractMetaDirty = e.prevDirty
	if e.prevDirty {
		if len(e.prevMetaBytes) > 0 {
			var sc contractpb.SmartContract
			if err := statecodec.Unmarshal(e.prevMetaBytes, &sc); err == nil {
				obj.contractMeta = &sc
				obj.contractMetaEncoded = bytes.Clone(e.prevMetaBytes)
			} else if e.prevMeta != nil {
				obj.contractMeta = proto.Clone(e.prevMeta).(*contractpb.SmartContract)
				obj.contractMetaEncoded = nil
			} else {
				obj.contractMeta = nil
				obj.contractMetaEncoded = nil
				obj.contractMetaDirty = false
			}
		} else if e.prevMeta != nil {
			obj.contractMeta = proto.Clone(e.prevMeta).(*contractpb.SmartContract)
			obj.contractMetaEncoded = nil
		} else {
			obj.contractMeta = nil
			obj.contractMetaEncoded = nil
		}
	} else {
		// Drop cached clean metadata so a caller-mutated GetContract pointer
		// cannot survive rollback into later reads; next loadContract re-reads
		// from authoritative kvDirty or durable state.
		obj.contractMeta = nil
		obj.contractMetaEncoded = nil
	}
	obj.contractRuntime = ContractRuntimeMetadata{}
	obj.contractRuntimeLoaded = false
	obj.contractRuntimeExists = false
	obj.invalidateStorageKeyLayout()
}

// selfDestructChange records a self-destruct for revert.
type selfDestructChange struct {
	address                  tcommon.Address
	prev                     bool
	promoteRollbackPreimages []int
}

func (e selfDestructChange) revert(stateObjects map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	obj := stateObjects[e.address]
	if obj != nil {
		obj.selfDestructed = e.prev
	}
}

// kvChange records a single generic-KV overlay change for revert.
type kvChange struct {
	wasDirty  bool
	address   tcommon.Address
	mapKey    string
	hadEntry  bool
	prevEntry kvEntry
	// R25-P2-02 / R26-P2-02: Optional history-only before-image override used
	// when restaging an inherited dirty ABI tombstone or snapshotting an
	// unpublished KV touch across Copy() so history emits the exact prior state
	// while revert still restores prevEntry.
	hasHistoryPrev    bool
	historyPrevExists bool
	historyPrevVal    []byte
}

// contractMetadataKVChange keeps SetContract's physical undo/history bytes
// under the same typed speculative write cell as its materialized protobuf,
// and carries the pre-mutation typed contractMetaDirty flag so reverting
// SetContract never clobbers or synthesizes deferred ABI deletion semantics.
type contractMetadataKVChange struct {
	kvChange
	prevMetaDirty    bool
	fromTypedSetter  bool
	prevMetaBytes    []byte
	prevMetaFallback *contractpb.SmartContract
}

func (e contractMetadataKVChange) revert(stateObjects map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	obj := stateObjects[e.address]
	if obj == nil {
		hasLivePrev := (e.hadEntry && !e.prevEntry.deleted) ||
			(e.prevMetaDirty && (len(e.prevMetaBytes) > 0 || e.prevMetaFallback != nil))
		if !hasLivePrev {
			return
		}
		obj = newRestoredLocalStateObject(e.address)
		stateObjects[e.address] = obj
	}
	if e.hadEntry {
		obj.setKVDirty(e.mapKey, e.prevEntry)
	} else {
		obj.deleteKVDirty(e.mapKey)
	}
	// Physical KV undo owns the authoritative before-image (a caller may have
	// mutated GetContract's returned protobuf pointer in place before calling
	// SetContract). Drop the cached protobuf so the next reader reloads from
	// the restored kvDirty/durable state, while preserving the exact prior
	// typed contractMetaDirty flag independently of generic KV tombstones.
	// When reverting back to a live dirty SetContract — either with a dirty
	// kvDirty row (prevEntry) or after an identical-bytes no-op SetContract(M)
	// that left kvDirty absent (prevMetaBytes / prevMetaFallback) — rehydrate
	// obj.contractMeta so loadContract/Commit do not misinterpret
	// (contractMeta==nil && contractMetaDirty) as an explicit SetContract(nil).
	invalidateAccountKVMaterialization(obj, kvdomains.ContractMetadata)
	obj.contractMetaDirty = e.prevMetaDirty
	if e.prevMetaDirty {
		if e.hadEntry && !e.prevEntry.deleted && len(e.prevEntry.val) > 0 {
			var sc contractpb.SmartContract
			if err := statecodec.Unmarshal(e.prevEntry.val, &sc); err == nil {
				obj.contractMeta = &sc
				obj.contractMetaEncoded = bytes.Clone(e.prevEntry.val)
			} else if e.prevMetaFallback != nil {
				obj.contractMeta = proto.Clone(e.prevMetaFallback).(*contractpb.SmartContract)
				if enc, mErr := statecodec.Marshal(obj.contractMeta); mErr == nil {
					obj.contractMetaEncoded = enc
				}
			} else {
				// Leave dirty=false so subsequent loadContract surfaces the
				// decode error instead of treating (nil, dirty=true) as SetContract(nil).
				obj.contractMetaDirty = false
			}
		} else if !e.hadEntry && len(e.prevMetaBytes) > 0 {
			var sc contractpb.SmartContract
			if err := statecodec.Unmarshal(e.prevMetaBytes, &sc); err == nil {
				obj.contractMeta = &sc
				obj.contractMetaEncoded = bytes.Clone(e.prevMetaBytes)
			} else if e.prevMetaFallback != nil {
				obj.contractMeta = proto.Clone(e.prevMetaFallback).(*contractpb.SmartContract)
				if enc, mErr := statecodec.Marshal(obj.contractMeta); mErr == nil {
					obj.contractMetaEncoded = enc
				}
			} else {
				obj.contractMetaDirty = false
			}
		} else if !e.hadEntry && e.prevMetaFallback != nil {
			obj.contractMeta = proto.Clone(e.prevMetaFallback).(*contractpb.SmartContract)
			if enc, mErr := statecodec.Marshal(obj.contractMeta); mErr == nil {
				obj.contractMetaEncoded = enc
			}
		}
	}
}

func (e *kvChange) release() {
	*e = kvChange{}
}

func (e kvChange) revert(stateObjects map[tcommon.Address]*stateObject, witnesses map[tcommon.Address]*types.Witness) {
	obj := stateObjects[e.address]
	if obj == nil {
		if !e.hadEntry || e.prevEntry.deleted {
			if domain, key, ok := splitKVCompositeKeyView([]byte(e.mapKey)); ok && domain == kvdomains.WitnessCapsule && bytes.Equal(key, rawdb.WitnessCapsuleStateKey(e.address)) {
				delete(witnesses, e.address)
			}
			return
		}
		obj = newRestoredLocalStateObject(e.address)
		stateObjects[e.address] = obj
	}
	obj.dirty = e.wasDirty
	if e.hadEntry {
		obj.setKVDirty(e.mapKey, e.prevEntry)
	} else {
		obj.invalidateLegacyDelegation(e.mapKey)
		obj.deleteKVDirty(e.mapKey)
	}
	if domain, key, ok := splitKVCompositeKeyView([]byte(e.mapKey)); ok {
		if domain == kvdomains.WitnessCapsule && bytes.Equal(key, rawdb.WitnessCapsuleStateKey(e.address)) {
			delete(witnesses, e.address)
		}
		invalidateAccountKVMaterializationForKey(obj, domain, key)
		clearSplitDomainProtoOnRevert(obj, domain)
	}
}

func clearSplitDomainProtoOnRevert(obj *stateObject, domain kvdomains.KVDomain) {
	if obj == nil || obj.account == nil {
		return
	}
	pb := obj.account.Proto()
	switch domain {
	case kvdomains.AccountPermissionAux:
		clearAccountPermissionProto(pb)
	case kvdomains.AccountVotesAux:
		clearAccountVotesProto(pb)
	case kvdomains.AccountFrozenV2Aux, kvdomains.AccountUnfrozenV2Aux:
		clearAccountStakeV2Proto(pb)
	case kvdomains.AccountFrozenSupplyAux:
		clearAccountFrozenSupplyProto(pb)
	case kvdomains.AccountResourceAux:
		clearAccountResourceProto(pb)
	case kvdomains.AccountFrozenBandwidthAux:
		pb.Frozen = nil
	case kvdomains.AccountTronPowerAux:
		pb.TronPower = nil
	case kvdomains.AccountAsset, kvdomains.AccountAssetV2,
		kvdomains.AccountFreeAssetNetUsage, kvdomains.AccountFreeAssetNetUsageV2,
		kvdomains.AccountAssetOperationTime, kvdomains.AccountAssetOperationTimeV2:
		clearAccountAuxProto(pb)
	}
}

// kvResetChange records a generic-KV reset (generation bump) for revert. It
// snapshots the prior root, generation, AND the dirty overlay, because the
// reset clears the overlay and the post-reset overlay belongs to a new generation.
type kvResetChange struct {
	address                   tcommon.Address
	prevRoot                  tcommon.Hash
	prevGeneration            uint64
	prevGenerationExists      bool
	prevGenerationDirty       bool
	historyPrevGen            uint64
	historyPrevGenExists      bool
	hasHistoryPrevGen         bool
	fromAccountCreate         bool
	prevDirty                 map[string]kvEntry
	prevKVDirtyLiveCount      int
	prevContractMeta          *contractpb.SmartContract
	prevContractMetaEncoded   []byte
	prevContractMetaDirty     bool
	prevStorage               map[tcommon.Hash]storageSlot
	prevStorageHighWater      int
	prevDirtyStorage          map[tcommon.Hash]storageOrigin
	prevDirtyStorageHighWater int
	resetAtFinalizeEpoch      uint64
}

func (e kvResetChange) revert(stateObjects map[tcommon.Address]*stateObject, witnesses map[tcommon.Address]*types.Witness) {
	delete(witnesses, e.address)
	obj := stateObjects[e.address]
	if obj == nil {
		if e.prevKVDirtyLiveCount <= 0 && !hasLiveKVDirtyEntry(e.prevDirty) && !(e.prevContractMetaDirty && (e.prevContractMeta != nil || len(e.prevContractMetaEncoded) > 0)) && !e.prevGenerationDirty && len(e.prevDirtyStorage) == 0 {
			return
		}
		obj = newRestoredLocalStateObject(e.address)
		stateObjects[e.address] = obj
	}
	obj.accountKVRoot = e.prevRoot
	obj.legacyDelegation = nil
	obj.accountKVGeneration = e.prevGeneration
	obj.accountKVGenerationDirty = e.prevGenerationDirty
	obj.releaseKVDirty()
	obj.kvDirty = e.prevDirty
	obj.kvDirtyHighWater = len(e.prevDirty)
	obj.kvDirtyLiveCount = e.prevKVDirtyLiveCount
	obj.contractMetaDirty = e.prevContractMetaDirty
	if e.prevContractMetaDirty {
		if len(e.prevContractMetaEncoded) > 0 {
			var sc contractpb.SmartContract
			if err := statecodec.Unmarshal(e.prevContractMetaEncoded, &sc); err == nil {
				obj.contractMeta = &sc
				obj.contractMetaEncoded = bytes.Clone(e.prevContractMetaEncoded)
			} else if e.prevContractMeta != nil {
				obj.contractMeta = proto.Clone(e.prevContractMeta).(*contractpb.SmartContract)
				obj.contractMetaEncoded = nil
			} else {
				obj.contractMeta = nil
				obj.contractMetaEncoded = nil
				obj.contractMetaDirty = false
			}
		} else if e.prevContractMeta != nil {
			obj.contractMeta = proto.Clone(e.prevContractMeta).(*contractpb.SmartContract)
			obj.contractMetaEncoded = nil
		} else {
			obj.contractMeta = nil
			obj.contractMetaEncoded = nil
		}
	} else {
		// R11-P2-01: Discard cached clean metadata on reset rollback so next
		// read reloads the authoritative row from kvDirty or durable state.
		obj.contractMeta = nil
		obj.contractMetaEncoded = nil
	}
	obj.contractRuntime = ContractRuntimeMetadata{}
	obj.contractRuntimeLoaded = false
	obj.contractRuntimeExists = false
	obj.invalidateStorageKeyLayout()
	// Release only the replaced generation's maps. The saved maps were detached
	// at reset and belong to this object again after restoration.
	obj.releaseStorage()
	obj.releaseLegacyStorageRows()
	obj.releaseDirtyStorage()
	obj.storage = e.prevStorage
	obj.storageHighWater = e.prevStorageHighWater
	obj.dirtyStorage = e.prevDirtyStorage
	obj.dirtyStorageHighWater = e.prevDirtyStorageHighWater
	obj.dirtyStoragePhysIdx = nil
	obj.accountMapsLoaded = false
	obj.accountPermissionsLoaded = false
	clearAccountPermissionCaches(obj)
	obj.accountVotesLoaded = false
	obj.accountStakeV2Loaded = false
	clearAccountFrozenV2PointCache(obj)
	obj.accountFrozenSupplyLoaded = false
	obj.accountResourceLoaded = false
	clearAccountResourceRawCache(obj)
	clearAccountFrozenBandwidthCache(obj)
	obj.accountTronPowerLoaded = false
}

// kvGenerationHistoryChange retains the physical before-image of the counter
// that account deletion writes at commit, even for generation zero. The
// account journal restores deletion itself; truncating this entry on revert
// drops its history intent without mutating a counter that is not written yet.
type kvGenerationHistoryChange struct {
	address    tcommon.Address
	previous   uint64
	prevExists bool
}

func (kvGenerationHistoryChange) revert(map[tcommon.Address]*stateObject, map[tcommon.Address]*types.Witness) {
}

type tvmSelfDestructMarkChange struct {
	marks   map[tcommon.Address]struct{}
	address tcommon.Address
}

func (e tvmSelfDestructMarkChange) revert(_ map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	delete(e.marks, e.address)
}

type tvmNewContractMarkChange struct {
	marks   map[tcommon.Address]struct{}
	address tcommon.Address
}

func (e tvmNewContractMarkChange) revert(_ map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	delete(e.marks, e.address)
}

// transientStorageChange records a single EIP-1153 transient storage write for
// revert. It captures the StateDB.transientStorage map by reference (maps are
// reference types) rather than the *StateDB, because the journal revert
// signature only exposes stateObjects/witnesses. Restoring prev (which may be
// the zero hash for a slot that was previously unset) is sufficient: a reader
// cannot distinguish an absent slot from one holding the zero hash.
type transientStorageChange struct {
	storage map[transientStorageKey]tcommon.Hash
	tk      transientStorageKey
	prev    tcommon.Hash
}

func (e transientStorageChange) revert(_ map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	e.storage[e.tk] = e.prev
}

// resourceWeightChange records a total_*_weight delta applied to the dynamic
// properties inside a snapshot-scoped frame — a TVM resource-staking opcode
// (FREEZE/UNFREEZE) or the selfdestruct release. java applies these to a
// discardable Repository whose total_*_weight delta is dropped on revert; gtron
// mutates the shared DynamicProperties directly and DynamicProperties.Set is not
// journaled, so without this a freeze-opcode-then-revert would leak the weight
// and over-count total_energy_weight. Like transientStorageChange it captures
// the *DynamicProperties target by reference (the revert signature only exposes
// stateObjects/witnesses) and applies the inverse through the non-journaled
// applyResourceWeight, so reverting does not itself re-journal.
func resourceWeightDPKey(resource corepb.ResourceCode) (string, bool) {
	switch resource {
	case corepb.ResourceCode_BANDWIDTH:
		return "total_net_weight", true
	case corepb.ResourceCode_ENERGY:
		return "total_energy_weight", true
	case corepb.ResourceCode_TRON_POWER:
		return "total_tron_power_weight", true
	default:
		return "", false
	}
}

type resourceWeightChange struct {
	dp        *DynamicProperties
	key       string
	prevValue int64
	existed   bool
	dirty     bool
}

func (e resourceWeightChange) revert(_ map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	if e.dp == nil || e.key == "" {
		return
	}
	if e.existed {
		if e.dp.props == nil {
			e.dp.props = make(map[string]int64)
		}
		e.dp.props[e.key] = e.prevValue
		e.dp.syncIntSlot(e.key, e.prevValue)
	} else {
		delete(e.dp.props, e.key)
		e.dp.syncIntSlot(e.key, 0)
	}
	if e.dirty {
		if e.dp.dirty == nil {
			e.dp.dirty = make(map[string]struct{})
		}
		e.dp.dirty[e.key] = struct{}{}
	} else {
		delete(e.dp.dirty, e.key)
	}
}

// journal tracks state changes for snapshot/revert.
type journal struct {
	entries                []journalChange
	accountChanges         journalSlab[accountChange]
	accountScalarChanges   journalSlab[accountScalarChange]
	kvChanges              journalSlab[kvChange]
	storageChanges         journalSlab[storageChange]
	storagePreimageChanges journalSlab[storagePreimageChange]
}

func newJournal() *journal {
	return &journal{}
}

func (j *journal) allocAccountChange(addr tcommon.Address, prev, prevLatest []byte, prevProtoLoaded, prevDeleted, prevCreated, prevSelfDestruct bool) *accountChange {
	e := j.accountChanges.alloc()
	*e = accountChange{
		address:          addr,
		prev:             prev,
		prevLatest:       prevLatest,
		prevProtoLoaded:  prevProtoLoaded,
		prevDeleted:      prevDeleted,
		prevCreated:      prevCreated,
		prevSelfDestruct: prevSelfDestruct,
	}
	return e
}

func (j *journal) allocAccountScalarChange() *accountScalarChange {
	e := j.accountScalarChanges.alloc()
	*e = accountScalarChange{}
	return e
}

func (j *journal) allocKVChange(address tcommon.Address, mapKey string, hadEntry bool, prevEntry kvEntry) *kvChange {
	e := j.kvChanges.alloc()
	*e = kvChange{
		address:   address,
		mapKey:    mapKey,
		hadEntry:  hadEntry,
		prevEntry: prevEntry,
	}
	return e
}

func (j *journal) allocStorageChange(address tcommon.Address, key, prev tcommon.Hash, prevExists, prevDirty bool) *storageChange {
	e := j.storageChanges.alloc()
	*e = storageChange{
		address:    address,
		key:        key,
		prev:       prev,
		prevExists: prevExists,
		prevDirty:  prevDirty,
	}
	return e
}

func (j *journal) allocStoragePreimageChange(state *StateDB, prevLen, count int) *storagePreimageChange {
	e := j.storagePreimageChanges.alloc()
	*e = storagePreimageChange{
		state:   state,
		prevLen: prevLen,
		count:   count,
	}
	return e
}

func (j *journal) append(entry journalChange) {
	j.entries = append(j.entries, entry)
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

func (s *StateDB) recomputeDurableAbsentGeneration(addr tcommon.Address) (uint64, bool) {
	if st, ok := s.effectiveCurrentSyntheticOwner(addr); ok {
		return st.gen, true
	}
	if liveGen, isLive := s.effectiveLivePublishedOwner(addr); isLive {
		if obj := s.stateObjects[addr]; obj == nil || (!obj.deleted && !obj.selfDestructed) {
			return liveGen, true
		}
	}
	durableGen, genExists, genErr := s.readDurableStateKVGeneration(addr)
	if genErr != nil {
		s.setError(fmt.Errorf("reload durable kv generation %s: %w", addr.Hex(), genErr))
		return 0, false
	}
	if fg, okFG := s.effectiveCurrentKVGeneration(addr); okFG && fg.curExists {
		if !genExists || fg.curGen > durableGen {
			durableGen = fg.curGen
			genExists = true
		}
	}
	if genExists {
		if durableGen == math.MaxUint64 {
			s.setError(fmt.Errorf("recompute generation for %s: KV generation overflow", addr.Hex()))
			return 0, false
		}
		return durableGen + 1, true
	}
	return 0, true
}

func (j *journal) length() int {
	return len(j.entries)
}

func kvMapKeyIsShielded(mapKey string) bool {
	return len(mapKey) >= 2 && kvdomains.KVDomain(uint16(mapKey[0])<<8|uint16(mapKey[1])) == kvdomains.SystemShielded
}

func journalEntryTouchesShielded(entry journalChange) bool {
	switch e := entry.(type) {
	case kvChange:
		return e.address == tcommon.SystemAccountAddress && kvMapKeyIsShielded(e.mapKey)
	case *kvChange:
		return e != nil && e.address == tcommon.SystemAccountAddress && kvMapKeyIsShielded(e.mapKey)
	case contractMetadataKVChange:
		return e.address == tcommon.SystemAccountAddress && kvMapKeyIsShielded(e.mapKey)
	case kvResetChange:
		return e.address == tcommon.SystemAccountAddress
	case accountChange:
		return e.address == tcommon.SystemAccountAddress
	case *accountChange:
		return e != nil && e.address == tcommon.SystemAccountAddress
	case selfDestructChange:
		return e.address == tcommon.SystemAccountAddress
	}
	return false
}

// stateObjectIsCleanCommittedTombstone reports whether obj is an unmutated,
// already-committed deletion tombstone retained by finalizeAccountCommitPlan as
// a negative cache and accountKVGeneration floor (no current-block dirty flags
// and confirmed absent at block start).
func stateObjectIsCleanCommittedTombstone(obj *stateObject) bool {
	return obj != nil && obj.deleted &&
		!obj.accountDirty && !obj.created && !obj.selfDestructed &&
		!obj.codeDirty && !obj.contractMetaDirty && !obj.accountKVGenerationDirty &&
		len(obj.kvDirty) == 0 && len(obj.dirtyStorage) == 0 &&
		obj.blockStartLatestLoaded && !obj.blockStartLatestExists
}

func stateObjectHasLocalState(obj *stateObject) bool {
	if obj == nil {
		return false
	}
	return obj.accountDirty || obj.created || obj.deleted ||
		len(obj.kvDirty) > 0 || len(obj.dirtyStorage) > 0 ||
		obj.contractMetaDirty || obj.codeDirty ||
		obj.accountKVGenerationDirty || obj.selfDestructed
}

func stateObjectHasMaterialLocalState(obj *stateObject) bool {
	if obj == nil {
		return false
	}
	return obj.accountDirty || obj.created || obj.deleted ||
		(obj.contractMetaDirty && obj.contractMeta != nil) || obj.codeDirty ||
		obj.accountKVGenerationDirty || obj.selfDestructed ||
		obj.hasLiveKVDirty() || hasLiveDirtyStorage(obj)
}

func needsDurableOwnerEnvelope(obj *stateObject) bool {
	if obj == nil || obj.deleted || obj.selfDestructed || obj.created || obj.accountDirty || obj.codeDirty {
		return false
	}
	if !obj.blockStartLatestLoaded || obj.blockStartLatestExists {
		return false
	}
	return (obj.contractMetaDirty && obj.contractMeta != nil) ||
		obj.accountKVGenerationDirty ||
		obj.hasLiveKVDirty() ||
		hasLiveDirtyStorage(obj)
}

func needsDurableOwnerGeneration(obj *stateObject) bool {
	return obj != nil && !obj.deleted && !obj.selfDestructed && !obj.accountKVGenerationDirty &&
		obj.blockStartLatestLoaded && !obj.blockStartLatestExists &&
		stateObjectHasMaterialLocalState(obj) && obj.accountKVGeneration > 0
}

func kvMapKeyAffectsContractStorage(mapKey string) bool {
	domain, _, ok := splitKVCompositeKeyString(mapKey)
	return ok && (domain == kvdomains.ContractStorage || domain == kvdomains.ContractMetadata)
}

func journalEntryAddress(entry journalChange) (tcommon.Address, bool) {
	switch e := entry.(type) {
	case accountChange:
		return e.address, true
	case *accountChange:
		if e != nil {
			return e.address, true
		}
	case *accountScalarChange:
		if e != nil {
			return e.address, true
		}
	case *storageChange:
		if e != nil {
			return e.address, true
		}
	case storageOverrideChange:
		return e.address, true
	case storageOverlayClearChange:
		return e.address, true
	case storageOriginReconcileChange:
		return e.address, true
	case codeChange:
		return e.address, true
	case contractMetaChange:
		return e.address, true
	case selfDestructChange:
		return e.address, true
	case kvChange:
		return e.address, true
	case *kvChange:
		if e != nil {
			return e.address, true
		}
	case contractMetadataKVChange:
		return e.address, true
	case kvResetChange:
		return e.address, true
	}
	return tcommon.Address{}, false
}

func (j *journal) revertForState(s *StateDB, to int) bool {
	revertedShielded := false
	checkShielded := s.shieldedBest.valid || s.shieldedBest.currentMatches
	type noJournalKVKey struct {
		addr   tcommon.Address
		mapKey string
	}
	trackNoJournalAcc := (len(s.domainChangeNoJournalAccounts) > 0 && s.domainChangeNoJournalAccounts[len(s.domainChangeNoJournalAccounts)-1].journalPos > to) ||
		(len(s.domainStageRetainedNoJournalAccounts) > 0 && s.domainStageRetainedNoJournalAccounts[len(s.domainStageRetainedNoJournalAccounts)-1].journalPos > to)
	trackNoJournalKV := (len(s.domainChangeNoJournalKVs) > 0 && s.domainChangeNoJournalKVs[len(s.domainChangeNoJournalKVs)-1].journalPos > to) ||
		(len(s.domainStageRetainedNoJournalKVs) > 0 && s.domainStageRetainedNoJournalKVs[len(s.domainStageRetainedNoJournalKVs)-1].journalPos > to)
	type envUndoInfo struct {
		idx                    int
		fromCode               bool
		prevSyntheticCandidate bool
	}
	var (
		revertedDurableAbsentAddrs map[tcommon.Address]struct{}
		revertedMetaAddrs          map[tcommon.Address]struct{}
		minAccUndoIdx              map[tcommon.Address]int
		minEnvUndo                 map[tcommon.Address]envUndoInfo
		minKVUndoIdx               map[noJournalKVKey]int
		minKVResetUndoIdx          map[tcommon.Address]int
	)
	for i := len(j.entries) - 1; i >= to; i-- {
		entry := j.entries[i]
		if checkShielded && !revertedShielded && journalEntryTouchesShielded(entry) {
			revertedShielded = true
		}
		addr, hasAddr := journalEntryAddress(entry)
		// R7-P2-01: Schedule deferred optimized-row reconciliation whenever
		// rollback can restore any unreconciled dirtyStorage origin (reset,
		// overlay-clear, reconciliation-marker revert, displaced hidden overlay,
		// or recreated storage).
		switch e := entry.(type) {
		case *storageChange:
			if e != nil && e.prevDirty {
				if e.txFinalizeEpoch != s.txFinalizeEpoch && e.prev == (tcommon.Hash{}) && e.prevExists {
					// R12-P2-01: Convert saved dirty present-zero slot to absent
					// pending delete when reverting across a FinalizeTransaction boundary.
					e.prevExists = false
				}
				if curObj := s.stateObjects[e.address]; curObj == nil {
					s.needStorageOptReconcile = true
				} else if origin, ok := curObj.dirtyStorage[e.key]; !ok || !origin.reconciledOpt {
					s.needStorageOptReconcile = true
				}
			}
		case storageOriginReconcileChange:
			if !e.prevReconciledOpt {
				s.needStorageOptReconcile = true
			}
		case storageOverlayClearChange:
			if e.clearedAtFinalizeEpoch != s.txFinalizeEpoch && e.hadSlot && e.prevSlot.value == (tcommon.Hash{}) && e.prevSlot.exists {
				e.prevSlot.exists = false
				entry = e
			}
			if !e.prevOrigin.reconciledOpt {
				s.needStorageOptReconcile = true
			}
		case kvResetChange:
			if e.resetAtFinalizeEpoch != s.txFinalizeEpoch && len(e.prevStorage) > 0 {
				for slotKey := range e.prevDirtyStorage {
					if slot, ok := e.prevStorage[slotKey]; ok && slot.value == (tcommon.Hash{}) && slot.exists {
						slot.exists = false
						e.prevStorage[slotKey] = slot
					}
				}
			}
			for _, origin := range e.prevDirtyStorage {
				if !origin.reconciledOpt {
					s.needStorageOptReconcile = true
					break
				}
			}
		}
		// R18-P2-03 / R18-P3-04: Track the earliest undone journal index per
		// account / KV key ONLY when at least one no-journal touch lies past
		// the rollback target `to` (strict O(1) fast path otherwise).
		if trackNoJournalAcc || trackNoJournalKV {
			switch e := entry.(type) {
			case accountChange:
				if trackNoJournalAcc {
					if minAccUndoIdx == nil {
						minAccUndoIdx = make(map[tcommon.Address]int, 2)
					}
					minAccUndoIdx[e.address] = i
				}
				if trackNoJournalKV && e.prev == nil {
					if minKVResetUndoIdx == nil {
						minKVResetUndoIdx = make(map[tcommon.Address]int, 2)
					}
					minKVResetUndoIdx[e.address] = i
				}
			case *accountChange:
				if e != nil {
					if trackNoJournalAcc {
						if minAccUndoIdx == nil {
							minAccUndoIdx = make(map[tcommon.Address]int, 2)
						}
						minAccUndoIdx[e.address] = i
					}
					if trackNoJournalKV && e.prev == nil {
						if minKVResetUndoIdx == nil {
							minKVResetUndoIdx = make(map[tcommon.Address]int, 2)
						}
						minKVResetUndoIdx[e.address] = i
					}
				}
			case *accountScalarChange:
				if e != nil && trackNoJournalAcc {
					if minAccUndoIdx == nil {
						minAccUndoIdx = make(map[tcommon.Address]int, 2)
					}
					minAccUndoIdx[e.address] = i
				}
			case kvChange:
				if trackNoJournalKV {
					if minKVUndoIdx == nil {
						minKVUndoIdx = make(map[noJournalKVKey]int, 2)
					}
					minKVUndoIdx[noJournalKVKey{addr: e.address, mapKey: e.mapKey}] = i
				}
			case *kvChange:
				if e != nil && trackNoJournalKV {
					if minKVUndoIdx == nil {
						minKVUndoIdx = make(map[noJournalKVKey]int, 2)
					}
					minKVUndoIdx[noJournalKVKey{addr: e.address, mapKey: e.mapKey}] = i
				}
			case contractMetadataKVChange:
				if trackNoJournalKV {
					if minKVUndoIdx == nil {
						minKVUndoIdx = make(map[noJournalKVKey]int, 2)
					}
					minKVUndoIdx[noJournalKVKey{addr: e.address, mapKey: e.mapKey}] = i
				}
			case codeChange:
				if trackNoJournalAcc {
					if minEnvUndo == nil {
						minEnvUndo = make(map[tcommon.Address]envUndoInfo, 2)
					}
					minEnvUndo[e.address] = envUndoInfo{
						idx:                    i,
						fromCode:               true,
						prevSyntheticCandidate: e.prevSyntheticCandidate,
					}
				}
			case kvResetChange:
				if trackNoJournalAcc {
					if minEnvUndo == nil {
						minEnvUndo = make(map[tcommon.Address]envUndoInfo, 2)
					}
					minEnvUndo[e.address] = envUndoInfo{idx: i}
				}
				if trackNoJournalKV {
					if minKVResetUndoIdx == nil {
						minKVResetUndoIdx = make(map[tcommon.Address]int, 2)
					}
					minKVResetUndoIdx[e.address] = i
				}
			}
		}
		entry.revert(s.stateObjects, s.witnesses)
		switch e := entry.(type) {
		case codeChange:
			for _, idx := range e.promoteRollbackPreimages {
				if idx >= 0 && idx < len(s.storagePreimages) {
					s.storagePreimages[idx].terminalDeleteRollbackOnly = false
				}
			}
		case witnessChange:
			if e.wasDirty {
				s.dirtyWitnesses[e.address] = struct{}{}
			} else {
				delete(s.dirtyWitnesses, e.address)
			}
		case witnessDirtyClearChange:
			for _, wAddr := range e.prev {
				s.dirtyWitnesses[wAddr] = struct{}{}
			}
		case shieldedBestChange:
			s.shieldedBest = e.prev
		case selfDestructChange:
			for _, idx := range e.promoteRollbackPreimages {
				if idx >= 0 && idx < len(s.storagePreimages) {
					s.storagePreimages[idx].terminalDeleteRollbackOnly = false
				}
			}
		}
		if hasAddr {
			s.markFlushedSyntheticOwnerDirty(addr)
			if obj := s.stateObjects[addr]; obj == nil {
				delete(s.dirtyObjects, addr)
				delete(s.dirtyContractMeta, addr)
			} else {
				if obj.dirtySet == nil {
					obj.dirtySet = s.dirtyObjects
				}
				if stateObjectIsCleanCommittedTombstone(obj) {
					obj.dirty = false
					delete(s.dirtyObjects, addr)
					delete(s.dirtyContractMeta, addr)
				} else if stateObjectHasLocalState(obj) || obj.dirty {
					// R19-P2-03(A): Ensure obj.dirty stays true whenever any
					// surviving local mutation (e.g. SetAccountKVFinal) remains
					// after an account entry restores obj.dirty=false so
					// dirtyAccountCommitPlans and CopyBlockExecutionBase see it.
					obj.dirty = true
					s.dirtyObjects[addr] = struct{}{}
				} else {
					delete(s.dirtyObjects, addr)
				}
				if obj.selfDestructed && !obj.deleted {
					if s.txFinalizeDirty == nil {
						s.txFinalizeDirty = make(map[tcommon.Address]struct{}, 2)
					}
					s.txFinalizeDirty[addr] = struct{}{}
				}
				if obj.contractMetaDirty && !obj.deleted && !obj.selfDestructed {
					if revertedMetaAddrs == nil {
						revertedMetaAddrs = make(map[tcommon.Address]struct{}, 2)
					}
					revertedMetaAddrs[addr] = struct{}{}
				}
				if obj.blockStartLatestLoaded && !obj.blockStartLatestExists {
					if revertedDurableAbsentAddrs == nil {
						revertedDurableAbsentAddrs = make(map[tcommon.Address]struct{}, 2)
					}
					revertedDurableAbsentAddrs[addr] = struct{}{}
				}
			}
		}
		if recyclable, ok := entry.(recyclableJournalChange); ok {
			recyclable.release()
		}
		j.entries[i] = nil
	}
	j.entries = j.entries[:to]
	if trackNoJournalAcc {
		compactAcc := func(src []accountFinalDomainTouch) []accountFinalDomainTouch {
			n := len(src)
			if n == 0 || src[n-1].journalPos <= to {
				return src
			}
			start := n
			for start > 0 && src[start-1].journalPos > to {
				s.noJournalRevertVisits++
				start--
			}
			dst := start
			for i := start; i < n; i++ {
				item := src[i]
				if minIdx, undone := minAccUndoIdx[item.address]; undone && minIdx < item.journalPos {
					continue
				}
				// R19-P2-03(B) / R20-P2-03: When an earlier codeChange or
				// kvResetChange reverted codeHash / accountKVGeneration while
				// leaving the no-journal reward alive, restore synthetic-owner
				// candidate classification if SetCode had transitioned a
				// durably absent synthetic account, or otherwise rebase the
				// serialized V5 outer envelope with the restored gen & codeHash.
				if envInfo, envUndone := minEnvUndo[item.address]; envUndone && envInfo.idx < item.journalPos {
					if envInfo.fromCode && envInfo.prevSyntheticCandidate {
						item.prevSyntheticCandidate = true
						if st, ok := s.effectiveCurrentSyntheticOwner(item.address); ok && len(st.envelope) > 0 {
							item.prevLatest = bytes.Clone(st.envelope)
						} else {
							item.prevLatest = nil
						}
					} else if len(item.prevLatest) > 0 {
						if obj := s.stateObjects[item.address]; obj != nil && !obj.deleted && !obj.selfDestructed {
							if fields, err := splitStateAccountV3(item.prevLatest); err == nil {
								size := stateAccountV5EncodedSize(fields.accountProto, EmptyKVRoot, obj.accountKVGeneration, obj.codeHash)
								buf := s.journalLatestArena.alloc(size)
								out := appendStateAccountV3Fields(buf[:0], StateAccountVersion, fields.accountProto, EmptyKVRoot, obj.accountKVGeneration, obj.codeHash)
								item.prevLatest = out[:len(out):len(out)]
							}
						}
					}
				}
				item.journalPos = to
				src[dst] = item
				dst++
			}
			if dst < n {
				clear(src[dst:n])
			}
			return src[:dst]
		}
		s.domainChangeNoJournalAccounts = compactAcc(s.domainChangeNoJournalAccounts)
		s.domainStageRetainedNoJournalAccounts = compactAcc(s.domainStageRetainedNoJournalAccounts)
	}
	if trackNoJournalKV {
		compactKV := func(src []kvFinalDomainTouch) []kvFinalDomainTouch {
			n := len(src)
			if n == 0 || src[n-1].journalPos <= to {
				return src
			}
			start := n
			for start > 0 && src[start-1].journalPos > to {
				s.noJournalRevertVisits++
				start--
			}
			dst := start
			for i := start; i < n; i++ {
				item := src[i]
				if minIdx, undone := minKVResetUndoIdx[item.change.address]; undone && minIdx < item.journalPos {
					continue
				}
				if minIdx, undone := minKVUndoIdx[noJournalKVKey{addr: item.change.address, mapKey: item.change.mapKey}]; undone && minIdx < item.journalPos {
					continue
				}
				item.journalPos = to
				src[dst] = item
				dst++
			}
			if dst < n {
				clear(src[dst:n])
			}
			return src[:dst]
		}
		s.domainChangeNoJournalKVs = compactKV(s.domainChangeNoJournalKVs)
		s.domainStageRetainedNoJournalKVs = compactKV(s.domainStageRetainedNoJournalKVs)
	}
	// R8-P3-01 / R8-P2-01 / R7-P2-04 / R7-P2-05: Evaluate durable-absent
	// eviction and implicit generation repair ONCE per unique reverted address
	// after journal replay so rolling back N entries on one wrapper stays O(N).
	for addr := range revertedDurableAbsentAddrs {
		obj := s.stateObjects[addr]
		if obj == nil || !obj.blockStartLatestLoaded || obj.blockStartLatestExists {
			continue
		}
		if !stateObjectHasMaterialLocalState(obj) {
			delete(s.stateObjects, addr)
			delete(s.dirtyObjects, addr)
			delete(s.dirtyContractMeta, addr)
			continue
		}
		if s.Error() == nil && !obj.deleted && !obj.selfDestructed && !obj.accountKVGenerationDirty && stateObjectHasMaterialLocalState(obj) {
			if wantGen, ok := s.recomputeDurableAbsentGeneration(addr); ok {
				if to == 0 || (!s.domainCaptureRevertedPastAccepted && !s.changeSet.revertedPastAccepted) || wantGen > obj.accountKVGeneration {
					obj.accountKVGeneration = wantGen
				}
			}
		}
	}
	// R9-P1-04: Restore dirtyContractMeta membership and schedule physical
	// ContractMetadata reconciliation for every surviving reverted object that
	// retains typed SetContract intent without a staged physical KV entry.
	for addr := range revertedMetaAddrs {
		obj := s.stateObjects[addr]
		if obj == nil || !obj.contractMetaDirty || obj.deleted || obj.selfDestructed {
			continue
		}
		s.markContractMetaDirty(addr)
		if _, dirty := obj.kvDirty[contractMetaCompositeKey]; !dirty {
			s.needContractMetaReconcile = true
		}
	}
	return revertedShielded
}

func (j *journal) revert(stateObjects map[tcommon.Address]*stateObject, witnesses map[tcommon.Address]*types.Witness, to int, checkShielded bool) bool {
	revertedShielded := false
	for i := len(j.entries) - 1; i >= to; i-- {
		entry := j.entries[i]
		if checkShielded && !revertedShielded && journalEntryTouchesShielded(entry) {
			revertedShielded = true
		}
		entry.revert(stateObjects, witnesses)
		if recyclable, ok := entry.(recyclableJournalChange); ok {
			recyclable.release()
		}
		j.entries[i] = nil
	}
	j.entries = j.entries[:to]
	return revertedShielded
}

func (j *journal) reset() {
	if len(j.entries) > 0 {
		clear(j.entries)
		j.entries = j.entries[:0]
	}
	j.accountChanges.reset()
	j.accountScalarChanges.reset()
	j.kvChanges.reset()
	j.storageChanges.reset()
	j.storagePreimageChanges.reset()
}
