package state

import (
	"bytes"
	"reflect"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

// TestStateObjectCopyFieldPolicy is deliberately exhaustive. stateObject is a
// private execution snapshot, so adding a field without deciding whether it is
// copied, independently cloned, recomputed, rebound, or reset can silently
// weaken the canonical-boundary serial oracle.
func TestStateObjectCopyFieldPolicy(t *testing.T) {
	policies := map[string]string{
		"address": "copy", "account": "deep-copy",
		"wrapperEscaped": "reset-private-wrapper", "cacheTouched": "reset-working-set",
		"cacheGeneration": "reset-working-set", "accountProto": "deep-copy-or-reencode",
		"accountProtoLoaded": "reset-owned-by-copy", "dirty": "copy", "accountDirty": "copy", "localAccountFields": "copy",
		"blockStartLatest": "deep-copy", "blockStartLatestExists": "copy", "blockStartLatestLoaded": "copy", "blockStartLatestAliased": "reset-owned-clone",
		"accountMapsLoaded": "copy", "accountPermissionsLoaded": "copy",
		"overrideClearedStorage": "copy",
		"accountPermissionPoint": "deep-copy", "accountPermissionPointID": "copy",
		"accountPermissionPointLoaded": "copy", "witnessPermissionSigner": "copy",
		"witnessPermissionSignerLoaded": "copy", "accountVotesLoaded": "copy",
		"accountStakeV2Loaded": "copy", "accountFrozenSupplyLoaded": "copy",
		"accountResourceLoaded": "copy", "accountResourceRaw": "deep-copy",
		"accountResourceRawExists": "copy", "accountResourceRawLoaded": "copy",
		"accountFrozenBandwidthLoaded": "copy",
		"accountFrozenBandwidthMode":   "copy", "accountFrozenBandwidthMissMask": "copy",
		"accountFrozenBandwidthPoints": "clone-immutable-values",
		"accountTronPowerLoaded":       "copy", "trc10PointDomain": "copy",
		"trc10PointKey": "copy-immutable", "trc10PointValue": "copy",
		"trc10PointExists": "copy", "trc10PointLoaded": "copy",
		"accountFrozenBandwidthCanonicalPooled": "reset-deep-copy-not-pooled",
		"accountFrozenV2PointLoaded":            "copy", "accountFrozenV2PointExists": "copy",
		"accountFrozenV2PointAmounts": "copy", "deleted": "copy", "created": "copy",
		"code": "deep-copy", "codeHash": "copy", "codeDirty": "copy",
		"codeReadOnly": "copy-immutable", "codeReadOnlyHash": "copy-immutable",
		"contractMeta": "deep-copy", "contractMetaEncoded": "deep-copy", "contractMetaDirty": "copy",
		"contractRuntime": "copy", "contractRuntimeLoaded": "copy",
		"contractRuntimeExists": "copy", "storageAddrHash": "copy", "storageKeyPrefix": "copy",
		"storageKeyLayoutCached": "copy", "storageKeyHashSlot": "copy",
		"storageLayoutFromMeta": "copy", "storageLayoutVersion": "copy",
		"storageLayoutTrxHash": "copy", "storageLayoutTrxHashLen": "copy",
		"storage": "deep-copy", "storageHighWater": "recompute",
		"legacyStorageRows": "reset-private-derived-cache", "legacyStorageRowsHighWater": "reset-private-derived-cache",
		"legacyStorageNon32": "reset-private-derived-cache",
		"storageCacheHits":   "reset-private-derived-cache", "storageCacheTier": "reset-private-derived-cache",
		"demotedSlots": "reset-private-derived-cache", "demotedSeq": "reset-private-derived-cache",
		"dirtyStorage": "deep-copy", "dirtyStorageHighWater": "recompute",
		"dirtyStoragePhysIdx": "reset-private-derived-cache",
		"selfDestructed":      "copy", "accountKVRoot": "copy",
		"accountKVGeneration": "copy", "accountKVGenerationDirty": "copy",
		"kvDirty": "deep-copy", "kvDirtyHighWater": "recompute", "kvDirtyLiveCount": "recompute", "dirtySet": "rebind",
		"legacyDelegation": "reset-private-derived-cache",
	}
	typ := reflect.TypeOf(stateObject{})
	if len(policies) != typ.NumField() {
		t.Fatalf("stateObject copy policy covers %d fields, struct has %d", len(policies), typ.NumField())
	}
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i).Name
		if policies[field] == "" {
			t.Fatalf("stateObject field %q has no copy policy", field)
		}
	}
}

// TestStateDBCopyTopLevelFieldPolicy complements the stateObject policy above.
// Execution-local journals, metrics and mutable external sinks intentionally
// restart; every value that changes consensus reads must be copied or shared
// only under an immutable-reader contract.
func TestStateDBCopyTopLevelFieldPolicy(t *testing.T) {
	policies := map[string]string{
		"db": "share-database", "dbErr": "copy-fail-closed",
		"stateObjects": "deep-copy", "witnesses": "deep-copy",
		"optConflictSlotVisits":                        "reset-metrics",
		"copiedPublished":                              "deep-copy",
		"copiedPublishedSnapshotWork":                  "reset-temporal-capture",
		"captureEpoch":                                 "reset-temporal-capture",
		"domainCaptureRevertedPastAccepted":            "reset-temporal-capture",
		"domainCaptureRevertedAcceptedMark":            "reset-temporal-capture",
		"domainCaptureRevertedToMark":                  "reset-temporal-capture",
		"domainCaptureReconstructPending":              "reset-temporal-capture",
		"domainCaptureReconstructStartMark":            "reset-temporal-capture",
		"domainCaptureHasUnpublishedStage":             "reset-temporal-capture",
		"domainCaptureUnpublishedStageStartMark":       "reset-temporal-capture",
		"domainCaptureUnpublishedStageEpoch":           "reset-temporal-capture",
		"domainCaptureActiveStage":                     "reset-temporal-capture",
		"domainCaptureActiveStageRev":                  "reset-temporal-capture",
		"domainCaptureSinglePassActive":                "reset-temporal-capture",
		"domainCapturePendingPackedTransfer":           "reset-temporal-capture",
		"domainPublishCheckpoint":                      "reset-temporal-capture",
		"domainCaptureStaleFast":                       "deep-copy",
		"domainCaptureStaleFallback":                   "deep-copy",
		"domainCaptureStaleWorkVisits":                 "reset-metrics",
		"domainCapturePublishedNoJournal":              "reset-temporal-capture",
		"domainCaptureAdoptedCopiedPrefix":             "reset-temporal-capture",
		"hasDisabledCaptureUnreplayableMark":           "reset-temporal-capture",
		"disabledCaptureUnreplayableMark":              "reset-temporal-capture",
		"disabledCaptureUnreplayableNoJournal":         "copy",
		"copiedUnpublishedJournal":                     "deep-copy",
		"copiedUnpublishedNoJournalAccounts":           "deep-copy",
		"copiedUnpublishedNoJournalKVs":                "deep-copy",
		"copiedUnpublishedUnreplayable":                "copy",
		"copiedFromTemporalCapture":                    "copy",
		"copiedHasUnpublishedStage":                    "copy",
		"domainStageRetainedCopiedUnpublishedJournal":  "reset-temporal-capture",
		"domainStageRetainedCopiedUnpublishedAccounts": "reset-temporal-capture",
		"domainStageRetainedCopiedUnpublishedKVs":      "reset-temporal-capture",
		"noJournalRevertVisits":                        "reset-metrics",
		"trc10TokenKeyScratch":                         "reset-scratch", "assetIDKeyScratch": "reset-scratch",
		"assetBytesKeyScratch": "reset-scratch", "assetBandwidthKeyScratch": "reset-scratch",
		"accountUint32KeyScratch": "reset-scratch", "votesKeyScratch": "reset-scratch", "votesCountScratch": "reset-scratch", "witnessCapsuleKeys": "reset-cache",
		"accountRowMarshalScratch": "reset-scratch", "delegRewardKeyScratch": "reset-scratch",
		"storageRowKeyScratch": "reset-scratch", "storageOptRowKeyScratch": "reset-scratch", "storageRowValScratch": "reset-scratch",
		"kvDecodeScratch": "reset-scratch",
		"delegKeyScratch": "reset-scratch",
		"delegValScratch": "reset-scratch",
		"lastStateObject": "reset-cache", "touchedStateObjects": "reset-working-set",
		"touchedStateObjectPtrs": "reset-working-set",
		"retainedStateObjects":   "reset-working-set", "olderRetainedStateObjects": "reset-working-set",
		"oldestRetainedStateObjects": "reset-working-set", "ancientRetainedStateObjects": "reset-working-set",
		"stateObjectWorkingGeneration": "reset-working-set",
		"storageObservability":         "reset-metrics", "oversizedStorageSamples": "reset-metrics",
		"loadedAccountProtoObjects": "reset-owned-copy-protos",
		"dirtyWitnesses":            "deep-copy", "standbyWitnessVersion": "copy",
		"txFinalizeDirty": "deep-copy", "txZeroStorageSlots": "deep-copy", "storageOverlayEpoch": "reset-cache", "storageTxEpoch": "reset-cache", "txFinalizeEpoch": "reset-cache", "needStorageOptReconcile": "copy", "needContractMetaReconcile": "copy", "dirtyObjects": "rebuild",
		"dirtyContractMeta": "rebuild", "systemRewardCycleDataDirty": "copy",
		"accountCommitPlans": "reset-workspace", "kvEntryArena": "reset-owned-copy-values",
		"journalLatestArena": "reset-owned-copy-values",
		"journal":            "fresh", "snapshots": "reset", "balanceTrace": "fresh",
		"balanceTraceSnapshots": "reset", "accountJournalPos": "reset",
		"transientStorage": "deep-copy", "selfDestructMarks": "deep-copy", "newContractMarks": "deep-copy",
		"explicitBlackholeAddr": "copy", "hasExplicitBlackholeAddr": "copy",
		"domainChangeNoJournalAccounts":        "reset-temporal-capture",
		"domainChangeNoJournalKVs":             "reset-temporal-capture",
		"domainStageRetainedNoJournalAccounts": "reset-temporal-capture",
		"domainStageRetainedNoJournalKVs":      "reset-temporal-capture",
		"storagePreimages":                     "reset-journal-buffer",
		"storagePreimagesPoolPtr":              "reset-journal-buffer",
		"storagePreimagesPreferPool":           "reset-journal-buffer",
		"dynProps":                             "share-requires-explicit-copy-before-execution",
		"originRoot":                           "copy",
		"deferFold":                            "reset-commit-control", "capturedFold": "reset-commit-control", "activeAtomicScope": "reset-commit-control", "borrowedAtomicBuffer": "copy", "borrowedAtomicCommits": "copy", "copiedFromUnflushedAtomicScope": "copy",
		"accountKVIndexStore": "share-reader-writer", "accountKVLatestReader": "share-immutable-reader",
		"accountKVLatestIterator": "share-immutable-reader", "flatLatestReader": "share-immutable-reader",
		"changeSet": "reset-temporal-capture", "codeStore": "share-code-store",
		"codeColdHistory": "share-immutable-reader", "codeColdTxNum": "copy",
		"cycleRewardSink":                "reset-external-mutable-sink",
		"oldRewardVICache":               "reset-execution-cache",
		"storageReadScope":               "reset-execution-scope",
		"storageReadScopeReader":         "reset-execution-scope-reader",
		"shieldedBest":                   "reset-cache",
		"contractRuntimeCache":           "reset-cache",
		"defaultPermissionMissCache":     "reset-cache",
		"defaultPermissionMissCachePrev": "reset-cache",
		"cleanAccountCache":              "reset-cache",
		"cleanAccountCachePrev":          "reset-cache",
		"promotedStorageObjects":         "reset-cache",
		"promotedTier1Count":             "reset-cache",
		"promotedTier2Count":             "reset-cache",
		"cleanStorageQueue":              "reset-cache",
		"cleanStorageHead":               "reset-cache",
		"demotedStorageSlots":            "reset-cache",
		"demotedStorageContracts":        "reset-cache",
		"demotedAttachSeq":               "reset-cache",
		"assetStaticCache":               "reset-cache",
		"assetBandwidthCache":            "reset-cache",
		"blackholeAddr":                  "reset-cache",
		"blackholeAddrCached":            "reset-cache",
		"shortLivedReadView":             "copy",
		"genesisWitnessDB":               "reset-cache",
		"genesisWitnesses":               "reset-cache",
		"storageReadObserverActive":      "reset-execution-observer",
		"storageReadObserverContract":    "reset-execution-observer",
		"storageReadObserverSlots":       "reset-execution-observer",
		"storageReadObserverCount":       "reset-execution-observer",
	}
	typ := reflect.TypeOf(StateDB{})
	if len(policies) != typ.NumField() {
		t.Fatalf("StateDB copy policy covers %d fields, struct has %d", len(policies), typ.NumField())
	}
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i).Name
		if policies[field] == "" {
			t.Fatalf("StateDB field %q has no copy policy", field)
		}
	}
}

func TestStateDBCopiesPreservePrivateTVMSelfDestructMarks(t *testing.T) {
	source := newTestStateDB(t)
	first, second := testAddr(0x41), testAddr(0x42)
	source.MarkTVMSelfDestruct(first)
	for _, copyState := range []struct {
		name string
		copy func() (*StateDB, error)
	}{
		{"Copy", source.Copy},
		{"CopyBlockExecutionBase", source.CopyBlockExecutionBase},
	} {
		t.Run(copyState.name, func(t *testing.T) {
			copied, err := copyState.copy()
			if err != nil {
				t.Fatal(err)
			}
			if !copied.HasTVMSelfDestructMark(first) {
				t.Fatal("copy lost the existing transaction marker")
			}
			frame := copied.Snapshot()
			copied.MarkTVMSelfDestruct(first)
			copied.MarkTVMSelfDestruct(second)
			if source.HasTVMSelfDestructMark(second) {
				t.Fatal("copy marker leaked into source")
			}
			copied.RevertToSnapshot(frame)
			if !copied.HasTVMSelfDestructMark(first) || copied.HasTVMSelfDestructMark(second) {
				t.Fatal("revert must retain the earlier mark and discard the new mark")
			}
			copied.FinalizeTransaction()
			if copied.HasTVMSelfDestructMark(first) || !source.HasTVMSelfDestructMark(first) {
				t.Fatal("finalization must clear only the copy's transaction markers")
			}
		})
	}
	source.FinalizeTransaction()
	if source.HasTVMSelfDestructMark(first) {
		t.Fatal("marker crossed into the next transaction")
	}
}

func TestStateDBCopiesPreservePrivateTVMNewContractMarks(t *testing.T) {
	source := newTestStateDB(t)
	first, second := testAddr(0x41), testAddr(0x42)
	source.MarkTVMNewContract(first)
	for _, copyState := range []struct {
		name string
		copy func() (*StateDB, error)
	}{
		{"Copy", source.Copy},
		{"CopyBlockExecutionBase", source.CopyBlockExecutionBase},
	} {
		t.Run(copyState.name, func(t *testing.T) {
			copied, err := copyState.copy()
			if err != nil {
				t.Fatal(err)
			}
			if !copied.HasTVMNewContractMark(first) {
				t.Fatal("copy lost the existing transaction marker")
			}
			frame := copied.Snapshot()
			copied.MarkTVMNewContract(first)
			copied.MarkTVMNewContract(second)
			if source.HasTVMNewContractMark(second) {
				t.Fatal("copy marker leaked into source")
			}
			copied.RevertToSnapshot(frame)
			if !copied.HasTVMNewContractMark(first) || copied.HasTVMNewContractMark(second) {
				t.Fatal("revert must retain the earlier mark and discard the new mark")
			}
			copied.FinalizeTransaction()
			if copied.HasTVMNewContractMark(first) || !source.HasTVMNewContractMark(first) {
				t.Fatal("finalization must clear only the copy's transaction markers")
			}
		})
	}
	source.SetBlackholeAddress(second)
	source.PrepareForNextBlock()
	if source.HasTVMNewContractMark(first) || source.BlackholeAddress() != second {
		t.Fatal("incorrect next block state")
	}
	source.MarkTVMNewContract(first)
	if err := source.Reset(); err != nil || source.HasTVMNewContractMark(first) || source.BlackholeAddress() != second {
		t.Fatal("incorrect reset", err)
	}
	source.MarkTVMNewContract(first)
	source.FinalizeTransaction()
	if source.HasTVMNewContractMark(first) {
		t.Fatal("marker crossed into the next transaction")
	}
}

func TestStateDBCopiesPreserveMaterializedSnapshotCaches(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x35)
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	obj := sdb.getStateObject(addr)
	// If a copy loses a loaded marker, these deliberately empty shared rows
	// replace the source's exact in-memory snapshot on the first accessor call.
	// Install the reader before populating durable permission/TRC10 point caches
	// since changing the backing latest view intentionally invalidates them.
	sdb.setAccountKVLatestView(&countingAccountKVLatestReader{}, nil)
	obj.account.Proto().AccountResource = &corepb.Account_AccountResource{EnergyUsage: 77}
	obj.accountMapsLoaded = true
	obj.accountPermissionsLoaded = true
	obj.accountPermissionPoint = &corepb.Permission{Id: 3, PermissionName: "point", Keys: []*corepb.Key{{Address: []byte{0x41, 0x99}, Weight: 2}}}
	obj.accountPermissionPointID = 3
	obj.accountPermissionPointLoaded = true
	obj.witnessPermissionSigner = testAddr(0x36)
	obj.witnessPermissionSignerLoaded = true
	obj.accountVotesLoaded = true
	obj.accountStakeV2Loaded = true
	obj.accountFrozenSupplyLoaded = true
	obj.accountResourceLoaded = true
	obj.accountFrozenBandwidthLoaded = true
	obj.accountTronPowerLoaded = true
	obj.accountFrozenV2PointLoaded = 0b111
	obj.accountFrozenV2PointExists = 0b101
	obj.accountFrozenV2PointAmounts = [3]int64{11, 22, 33}
	obj.contractRuntime = ContractRuntimeMetadata{
		OriginAddress: testAddr(0x37), ConsumeUserResourcePercent: 41,
		OriginEnergyLimit: 42, Version: 43,
		storageKeyPrefix: [storageKeyPrefixBytes]byte{0x51}, storageKeyHashSlot: true,
	}
	obj.contractRuntimeLoaded = true
	obj.contractRuntimeExists = true
	// A newly-created object carries a metadata deletion intent. Clear it to
	// model a clean lightweight runtime cache without materializing the full
	// SmartContract protobuf.
	obj.contractMetaDirty = false
	obj.storageKeyPrefix = [storageKeyPrefixBytes]byte{0x61}
	obj.storageKeyLayoutCached = true
	obj.storageKeyHashSlot = true
	obj.trc10PointDomain = kvdomains.AccountAssetV2
	obj.trc10PointKey = "1000001"
	obj.trc10PointValue = 123
	obj.trc10PointExists = true
	obj.trc10PointLoaded = true

	for name, copyFn := range map[string]func() (*StateDB, error){
		"full":            sdb.Copy,
		"block_execution": sdb.CopyBlockExecutionBase,
	} {
		t.Run(name, func(t *testing.T) {
			cp, err := copyFn()
			if err != nil {
				t.Fatal(err)
			}
			copied := cp.stateObjects[addr]
			if copied == nil {
				t.Fatal("materialized source object was omitted")
			}
			if got := cp.GetEnergyUsage(addr); got != 77 {
				t.Fatalf("copied materialized resource = %d, want 77", got)
			}
			if got, ok := cp.ContractRuntime(addr); !ok || got != obj.contractRuntime {
				t.Fatalf("copied contract runtime = %+v ok=%v, want %+v", got, ok, obj.contractRuntime)
			}
			if !copied.accountMapsLoaded || !copied.accountPermissionsLoaded ||
				!copied.accountPermissionPointLoaded || copied.accountPermissionPointID != 3 ||
				!copied.witnessPermissionSignerLoaded || copied.witnessPermissionSigner != obj.witnessPermissionSigner ||
				!copied.accountVotesLoaded || !copied.accountStakeV2Loaded ||
				!copied.accountFrozenSupplyLoaded || !copied.accountResourceLoaded ||
				!copied.accountFrozenBandwidthLoaded || !copied.accountTronPowerLoaded {
				t.Fatalf("copied materialization markers are incomplete: %+v", copied)
			}
			if copied.trc10PointDomain != obj.trc10PointDomain || copied.trc10PointKey != obj.trc10PointKey ||
				copied.trc10PointValue != obj.trc10PointValue || !copied.trc10PointExists || !copied.trc10PointLoaded {
				t.Fatalf("copied TRC10 point cache = domain:%d key:%q value:%d exists:%v loaded:%v",
					copied.trc10PointDomain, copied.trc10PointKey, copied.trc10PointValue,
					copied.trc10PointExists, copied.trc10PointLoaded)
			}
			if copied.accountFrozenV2PointLoaded != obj.accountFrozenV2PointLoaded ||
				copied.accountFrozenV2PointExists != obj.accountFrozenV2PointExists ||
				copied.accountFrozenV2PointAmounts != obj.accountFrozenV2PointAmounts {
				t.Fatalf("copied frozen-v2 point cache = %#v/%#v/%v, want %#v/%#v/%v",
					copied.accountFrozenV2PointLoaded, copied.accountFrozenV2PointExists, copied.accountFrozenV2PointAmounts,
					obj.accountFrozenV2PointLoaded, obj.accountFrozenV2PointExists, obj.accountFrozenV2PointAmounts)
			}
			if !copied.storageKeyLayoutCached || copied.storageKeyPrefix != obj.storageKeyPrefix || !copied.storageKeyHashSlot {
				t.Fatalf("copied storage-key layout = cached:%v prefix:%x hash:%v",
					copied.storageKeyLayoutCached, copied.storageKeyPrefix, copied.storageKeyHashSlot)
			}
			if copied.accountPermissionPoint == nil || copied.accountPermissionPoint == obj.accountPermissionPoint {
				t.Fatal("permission point cache was omitted or shallow-copied")
			}
			copied.accountPermissionPoint.Keys[0].Address[1] = 0x44
			if obj.accountPermissionPoint.Keys[0].Address[1] != 0x99 {
				t.Fatal("copy mutation changed source permission point cache")
			}
		})
	}
}

func TestStateDBCopiesPreservePendingTransactionFinalization(t *testing.T) {
	sdb := newTestStateDB(t)
	storageAddr := testAddr(0x38)
	destructAddr := testAddr(0x39)
	slot := tcommon.Hash{0x01}
	sdb.CreateAccount(storageAddr, corepb.AccountType_Contract)
	sdb.SetState(storageAddr, slot, tcommon.Hash{0x02})
	sdb.CreateAccount(destructAddr, corepb.AccountType_Contract)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	sdb.SetState(storageAddr, slot, tcommon.Hash{})
	sdb.SelfDestruct(destructAddr)
	if len(sdb.txFinalizeDirty) != 2 {
		t.Fatalf("source finalization set = %d, want 2", len(sdb.txFinalizeDirty))
	}

	for name, copyFn := range map[string]func() (*StateDB, error){
		"full":            sdb.Copy,
		"block_execution": sdb.CopyBlockExecutionBase,
	} {
		t.Run(name, func(t *testing.T) {
			cp, err := copyFn()
			if err != nil {
				t.Fatal(err)
			}
			if len(cp.txFinalizeDirty) != 2 {
				t.Fatalf("copied finalization set = %d, want 2", len(cp.txFinalizeDirty))
			}
			cp.FinalizeTransaction()
			if got := cp.stateObjects[storageAddr].storage[slot]; got.exists || got.value != (tcommon.Hash{}) {
				t.Fatalf("copied zero storage after finalize = %+v, want absent zero", got)
			}
			if obj := cp.stateObjects[destructAddr]; obj == nil || !obj.deleted {
				t.Fatalf("copied selfdestruct after finalize = %+v, want deleted", obj)
			}
		})
	}

	if got := sdb.stateObjects[storageAddr].storage[slot]; !got.exists || got.value != (tcommon.Hash{}) {
		t.Fatalf("copy finalization changed source storage = %+v", got)
	}
	if obj := sdb.stateObjects[destructAddr]; obj == nil || obj.deleted || !obj.selfDestructed {
		t.Fatalf("copy finalization changed source selfdestruct = %+v", obj)
	}
}

func TestStateDBCopiesPreserveTransientState(t *testing.T) {
	sdb := newTestStateDB(t)
	account := testAddr(0x3a)
	contract := testAddr(0x3b)
	slot := tcommon.Hash{0x01}
	transient := tcommon.Hash{0x77}
	sdb.CreateAccount(account, corepb.AccountType_Normal)
	sdb.AddBalance(account, 10)
	sdb.CreateAccount(contract, corepb.AccountType_Contract)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	sdb.SetTransientState(contract, slot, transient)

	for name, copyFn := range map[string]func() (*StateDB, error){
		"full":            sdb.Copy,
		"block_execution": sdb.CopyBlockExecutionBase,
	} {
		t.Run(name, func(t *testing.T) {
			cp, err := copyFn()
			if err != nil {
				t.Fatal(err)
			}
			if got := cp.GetTransientState(contract, slot); got != transient {
				t.Fatalf("copied transient state = %x, want %x", got, transient)
			}
			cp.SetTransientState(contract, slot, tcommon.Hash{0x88})
			if got := sdb.GetTransientState(contract, slot); got != transient {
				t.Fatalf("copy transient mutation changed source to %x", got)
			}
		})
	}
}

func TestStateDBCopyBlockExecutionBaseOmitsCleanObjects(t *testing.T) {
	sdb := newTestStateDB(t)
	cleanAddr := testAddr(0x31)
	dirtyAddr := testAddr(0x32)
	storageKey := tcommon.Hash{0x01}
	cleanStorageKey := tcommon.Hash{0x02}
	originalStorage := tcommon.Hash{0x10}
	cleanStorage := tcommon.Hash{0x11}
	pendingStorage := tcommon.Hash{0x20}

	sdb.CreateAccount(cleanAddr, corepb.AccountType_Normal)
	sdb.AddBalance(cleanAddr, 100)
	sdb.CreateAccount(dirtyAddr, corepb.AccountType_Contract)
	sdb.AddBalance(dirtyAddr, 200)
	sdb.SetState(dirtyAddr, storageKey, originalStorage)
	sdb.SetState(dirtyAddr, cleanStorageKey, cleanStorage)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	// Keep both committed accounts in the source's cross-block cache, then make
	// only one of them part of the next block's uncommitted working set.
	if got := sdb.GetBalance(cleanAddr); got != 100 {
		t.Fatalf("clean source balance = %d, want 100", got)
	}
	if got := sdb.GetBalance(dirtyAddr); got != 200 {
		t.Fatalf("dirty source balance = %d, want 200", got)
	}
	if got := sdb.GetState(dirtyAddr, cleanStorageKey); got != cleanStorage {
		t.Fatalf("clean cached source storage = %x, want %x", got, cleanStorage)
	}
	sdb.AddBalance(dirtyAddr, 7)
	sdb.SetState(dirtyAddr, storageKey, pendingStorage)

	cp, err := sdb.CopyBlockExecutionBase()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := cp.stateObjects[cleanAddr]; ok {
		t.Fatal("clean cached account was eagerly copied")
	}
	if _, ok := cp.stateObjects[dirtyAddr]; !ok {
		t.Fatal("dirty account was omitted from execution copy")
	}
	if len(cp.stateObjects) != 1 {
		t.Fatalf("initial execution-copy object count = %d, want 1", len(cp.stateObjects))
	}
	if _, copied := cp.stateObjects[dirtyAddr].storage[cleanStorageKey]; copied {
		t.Fatal("clean cached storage slot was eagerly copied")
	}

	// The omitted account rehydrates from the stable latest view. The dirty
	// account must instead expose the source's not-yet-published block writes.
	if got := cp.GetBalance(cleanAddr); got != 100 {
		t.Fatalf("lazy clean balance = %d, want 100", got)
	}
	if got := cp.GetBalance(dirtyAddr); got != 207 {
		t.Fatalf("copied dirty balance = %d, want 207", got)
	}
	if got := cp.GetState(dirtyAddr, storageKey); got != pendingStorage {
		t.Fatalf("copied dirty storage = %x, want %x", got, pendingStorage)
	}
	if got := cp.GetState(dirtyAddr, cleanStorageKey); got != cleanStorage {
		t.Fatalf("lazy clean storage = %x, want %x", got, cleanStorage)
	}
	if len(cp.stateObjects) != 2 {
		t.Fatalf("post-hydration execution-copy object count = %d, want 2", len(cp.stateObjects))
	}

	cp.AddBalance(cleanAddr, 11)
	cp.AddBalance(dirtyAddr, 13)
	cp.SetState(dirtyAddr, storageKey, tcommon.Hash{0x30})
	if got := sdb.GetBalance(cleanAddr); got != 100 {
		t.Fatalf("copy mutation changed clean source balance to %d", got)
	}
	if got := sdb.GetBalance(dirtyAddr); got != 207 {
		t.Fatalf("copy mutation changed dirty source balance to %d", got)
	}
	if got := sdb.GetState(dirtyAddr, storageKey); got != pendingStorage {
		t.Fatalf("copy mutation changed dirty source storage to %x", got)
	}
}

func TestStateDBCopyBlockExecutionBaseRetainsCachedContractCode(t *testing.T) {
	sdb := newTestStateDB(t)
	contract := testAddr(0x33)
	code := []byte{0x60, 0x01, 0x60, 0x02, 0x01, 0x50, 0x00}

	sdb.CreateAccount(contract, corepb.AccountType_Contract)
	sdb.SetCode(contract, code)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := sdb.GetCode(contract); !bytes.Equal(got, code) {
		t.Fatalf("cached source code = %x, want %x", got, code)
	}

	// Model the live failure shape: the canonical StateDB still owns immutable
	// cached code while the durable hot row has already moved out of the reader
	// visible to a speculative execution copy. Dropping the clean state object
	// must not silently turn a contract call into a successful empty-code call.
	codeHash := tcommon.Keccak256(code)
	if err := rawdb.DeleteStateCode(sdb.db.DiskDB(), codeHash); err != nil {
		t.Fatal(err)
	}
	if got := rawdb.ReadStateCode(sdb.db.DiskDB(), codeHash); len(got) != 0 {
		t.Fatalf("hot code still present: %x", got)
	}

	cp, err := sdb.CopyBlockExecutionBase()
	if err != nil {
		t.Fatal(err)
	}
	got := cp.GetCode(contract)
	if !bytes.Equal(got, code) {
		t.Fatalf("execution-copy code = %x, want cached %x", got, code)
	}
	got[0] ^= 0xff
	if source := sdb.GetCode(contract); !bytes.Equal(source, code) {
		t.Fatalf("execution-copy mutation changed source code: %x", source)
	}
}

func TestStateDBCopiesRetainUnflushedWitnessView(t *testing.T) {
	sdb := newTestStateDB(t)
	witnessAddr := testAddr(0x34)
	sdb.CreateAccount(witnessAddr, corepb.AccountType_Normal)
	if err := sdb.SetWitnessCapsule(types.NewWitness(witnessAddr, "https://old.example")); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	// Witness mutations live in the separate in-memory witness cache until the
	// block-level FlushWitnesses call. Rehydrating a copy from the durable row at
	// this boundary would silently recover the old URL.
	sdb.SetWitnessURL(witnessAddr, "https://new.example")
	if got := sdb.GetWitness(witnessAddr).URL(); got != "https://new.example" {
		t.Fatalf("source witness URL = %q, want updated value", got)
	}

	for name, copyFn := range map[string]func() (*StateDB, error){
		"full":            sdb.Copy,
		"block_execution": sdb.CopyBlockExecutionBase,
	} {
		t.Run(name, func(t *testing.T) {
			cp, err := copyFn()
			if err != nil {
				t.Fatal(err)
			}
			if got := cp.GetWitness(witnessAddr); got == nil || got.URL() != "https://new.example" {
				t.Fatalf("copied witness = %v, want updated URL", got)
			}
			cp.SetWitnessURL(witnessAddr, "https://copy.example")
			if got := sdb.GetWitness(witnessAddr).URL(); got != "https://new.example" {
				t.Fatalf("copy mutation changed source witness URL to %q", got)
			}
		})
	}
}

func TestStateDBCopiesContractMetadataEncodedIndependence(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x8b)
	metaA := &contractpb.SmartContract{
		ContractAddress: addr.Bytes(),
		Name:            "MetaA",
		TrxHash:         bytes.Repeat([]byte{0x11}, 32),
		Version:         1,
	}
	metaB := &contractpb.SmartContract{
		ContractAddress: addr.Bytes(),
		Name:            "MetaB",
		TrxHash:         bytes.Repeat([]byte{0x22}, 32),
		Version:         1,
	}
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	sdb.SetContract(addr, metaA)
	origEnc := bytes.Clone(sdb.stateObjects[addr].contractMetaEncoded)
	if len(origEnc) == 0 {
		t.Fatal("expected populated contractMetaEncoded on source")
	}

	for name, copyFn := range map[string]func() (*StateDB, error){
		"Copy":                   sdb.Copy,
		"CopyBlockExecutionBase": sdb.CopyBlockExecutionBase,
	} {
		t.Run(name, func(t *testing.T) {
			cp, err := copyFn()
			if err != nil {
				t.Fatal(err)
			}
			// Mutating the copied encoded byte slice in place must not alias source.
			cp.stateObjects[addr].contractMetaEncoded[0] ^= 0xff
			if !bytes.Equal(sdb.stateObjects[addr].contractMetaEncoded, origEnc) {
				t.Fatal("mutating copy contractMetaEncoded aliased source backing array")
			}
			// Re-setting contract metadata on copy must not affect source bytes/layout/GetContract.
			cp.SetContract(addr, metaB)
			if got := sdb.GetContract(addr); got == nil || got.Name != "MetaA" || !bytes.Equal(got.TrxHash, metaA.TrxHash) {
				t.Fatalf("source GetContract mutated by copy SetContract: %+v", got)
			}
			srcRaw, srcOK, err := sdb.GetContractMetadataBytes(addr)
			if err != nil || !srcOK {
				t.Fatalf("source GetContractMetadataBytes=(%v,%v)", srcOK, err)
			}
			var srcDecoded contractpb.SmartContract
			if err := proto.Unmarshal(srcRaw, &srcDecoded); err != nil {
				t.Fatal(err)
			}
			if srcDecoded.Name != "MetaA" || !bytes.Equal(srcDecoded.TrxHash, metaA.TrxHash) {
				t.Fatalf("source metadata bytes=%+v, want MetaA", &srcDecoded)
			}
			if got := cp.GetContract(addr); got == nil || got.Name != "MetaB" || !bytes.Equal(got.TrxHash, metaB.TrxHash) {
				t.Fatalf("copy GetContract=%+v, want MetaB", got)
			}
		})
	}
}

var stateDBExecutionCopyBenchmarkSink *StateDB

func BenchmarkStateDBBlockExecutionCopy(b *testing.B) {
	sdb := newTestStateDB(b)
	const accounts = 256
	for i := 0; i < accounts; i++ {
		var addr tcommon.Address
		addr[0] = 0x41
		addr[19] = byte(i >> 8)
		addr[20] = byte(i)
		sdb.CreateAccount(addr, corepb.AccountType_Normal)
		sdb.AddBalance(addr, int64(i+1))
	}
	if _, err := sdb.Commit(); err != nil {
		b.Fatal(err)
	}
	// Model writeHistoryBlockHash: one object is dirty at block-copy time while
	// the rest are clean entries in the bounded cross-block account cache.
	sdb.AddBalance(testAddr(0), 1)

	b.Run("full", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			stateDBExecutionCopyBenchmarkSink, err = sdb.Copy()
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("block_execution", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			stateDBExecutionCopyBenchmarkSink, err = sdb.CopyBlockExecutionBase()
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
