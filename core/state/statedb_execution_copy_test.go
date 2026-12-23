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
		"dirtyStorage": "deep-copy", "dirtyStorageHighWater": "recompute",
		"dirtyStoragePhysIdx": "reset-private-derived-cache",
		"selfDestructed":      "copy", "accountKVRoot": "copy",
		"accountKVGeneration": "copy", "accountKVGenerationDirty": "copy", "speculativeGenOrigin": "copy-provenance",
		"speculativeFirstGen": "copy-provenance", "hasSpeculativeFirstGen": "copy-provenance",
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
		"transactionVersionedReader":                   "share-immutable-reader",
		"transactionVersionedTxIndex":                  "copy",
		"transactionVersionedHydrated":                 "deep-copy",
		"transactionVersionedMissing":                  "deep-copy",
		"transactionVersionedHidden":                   "deep-copy",
		"transactionVersionedStorageChecked":           "deep-copy",
		"versionedStorageCheckedFullScans":             "reset-metrics",
		"versionedStorageCheckedVisits":                "reset-metrics",
		"optConflictSlotVisits":                        "reset-metrics",
		"versionedUnbindJournalScans":                  "reset-metrics",
		"versionedUnbindPreimageVisits":                "reset-metrics",
		"versionedBindJournalMark":                     "reset-journal-buffer",
		"versionedBindPreimageMark":                    "reset-journal-buffer",
		"versionedSessionJournalMark":                  "reset-journal-buffer",
		"versionedSessionPreimageMark":                 "reset-journal-buffer",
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
		"copiedUnpublishedFromVersioned":               "copy",
		"localNoJournalFromVersioned":                  "reset-temporal-capture",
		"copiedFromTemporalCapture":                    "copy",
		"copiedHasUnpublishedStage":                    "copy",
		"domainStageRetainedCopiedUnpublishedJournal":  "reset-temporal-capture",
		"domainStageRetainedCopiedUnpublishedAccounts": "reset-temporal-capture",
		"domainStageRetainedCopiedUnpublishedKVs":      "reset-temporal-capture",
		"noJournalRevertVisits":                        "reset-metrics",
		"trc10TokenKeyScratch":                         "reset-scratch", "assetIDKeyScratch": "reset-scratch",
		"assetBytesKeyScratch": "reset-scratch", "assetBandwidthKeyScratch": "reset-scratch",
		"accountUint32KeyScratch": "reset-scratch", "witnessCapsuleKeys": "reset-cache",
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
		"transientStorage": "deep-copy", "selfDestructMarks": "deep-copy",
		"domainChangeNoJournalAccounts":        "reset-temporal-capture",
		"domainChangeNoJournalKVs":             "reset-temporal-capture",
		"domainStageRetainedNoJournalAccounts": "reset-temporal-capture",
		"domainStageRetainedNoJournalKVs":      "reset-temporal-capture",
		"storagePreimages":                     "reset-journal-buffer",
		"dynProps":                             "share-requires-explicit-copy-before-execution",
		"transactionAccess":                    "reset-recorder", "originRoot": "copy",
		"deferFold": "reset-commit-control", "capturedFold": "reset-commit-control", "activeAtomicScope": "reset-commit-control", "borrowedAtomicBuffer": "copy", "borrowedAtomicCommits": "copy", "copiedFromUnflushedAtomicScope": "copy",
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

func TestStateDBCopiesPreserveTransientAndVersionedViews(t *testing.T) {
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
	reader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccountField, Address: account, AccountField: TransactionAccountFieldBalance}: {
			{txIndex: 1, value: testVersionedInt64(99)},
		},
	}
	sdb.SetTransactionVersionedValueReader(reader, 2)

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
			if cp.transactionVersionedReader == nil || cp.transactionVersionedTxIndex != 2 {
				t.Fatalf("copied version reader = %T tx=%d", cp.transactionVersionedReader, cp.transactionVersionedTxIndex)
			}
			if got := cp.GetBalance(account); got != 99 {
				t.Fatalf("copied versioned balance = %d, want 99", got)
			}
			if len(cp.transactionVersionedHydrated) != 1 {
				t.Fatalf("copied hydration set = %d, want 1", len(cp.transactionVersionedHydrated))
			}
			if len(sdb.transactionVersionedHydrated) != 0 {
				t.Fatalf("copy hydration changed source set = %d", len(sdb.transactionVersionedHydrated))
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

func TestStateDBCopiesIsolateHiddenOverlaysAndBlockStartLatest(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x88)
	key := []byte("hidden-copy-key")
	val := []byte("durable-val")
	slot := tcommon.Hash{0x11}
	slotVal := tcommon.Hash{0x22}

	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	sdb.AddBalance(addr, 500)
	if err := sdb.SetAccountKV(addr, kvdomains.AccountAsset, key, val); err != nil {
		t.Fatal(err)
	}
	sdb.SetState(addr, slot, slotVal)
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	source := reopenStateDB(t, root, sdb.db)
	// Hydrate blockStartLatest and stage local KV deletion + present-zero storage.
	liveReader := testTransactionVersionedReader{}
	source.SetTransactionVersionedValueReader(liveReader, 1)
	if err := source.DeleteAccountKV(addr, kvdomains.AccountAsset, key); err != nil {
		t.Fatal(err)
	}
	source.SetState(addr, slot, tcommon.Hash{})
	// Ensure blockStartLatest is populated on a durable-present dirty object as well.
	other := testAddr(0x89)
	source.SetTransactionVersionedValueReader(nil, 0)
	source.AddBalance(other, 10)
	sourceObj := source.stateObjects[addr]
	if sourceObj == nil || !sourceObj.blockStartLatestLoaded || !sourceObj.blockStartLatestExists || len(sourceObj.blockStartLatest) == 0 {
		t.Fatalf("expected loaded durable blockStartLatest on %x", addr)
	}
	origBlockStart := bytes.Clone(sourceObj.blockStartLatest)

	// Rebind to a tombstone reader and trigger hiding of addr into transactionVersionedHidden.
	tombstone := testTransactionVersionedReader{
		{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldExistence}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: false}},
		},
	}
	source.SetTransactionVersionedValueReader(tombstone, 2)
	if source.AccountExists(addr) {
		t.Fatal("expected tombstone reader to report absence")
	}
	if source.transactionVersionedHidden[addr] == nil {
		t.Fatal("expected addr to be preserved in transactionVersionedHidden")
	}

	for name, copyFn := range map[string]func() (*StateDB, error){
		"Copy":                   source.Copy,
		"CopyBlockExecutionBase": source.CopyBlockExecutionBase,
	} {
		t.Run(name, func(t *testing.T) {
			cp, err := copyFn()
			if err != nil {
				t.Fatal(err)
			}
			// Verify hidden overlay was cloned independently.
			cpHidden := cp.transactionVersionedHidden[addr]
			srcHidden := source.transactionVersionedHidden[addr]
			if cpHidden == nil || cpHidden == srcHidden {
				t.Fatalf("expected distinct cloned hidden overlay, got cp=%p src=%p", cpHidden, srcHidden)
			}
			if !cpHidden.blockStartLatestLoaded || !cpHidden.blockStartLatestExists || cpHidden.blockStartLatestAliased {
				t.Fatalf("unexpected copied blockStartLatest metadata: loaded=%v exists=%v aliased=%v",
					cpHidden.blockStartLatestLoaded, cpHidden.blockStartLatestExists, cpHidden.blockStartLatestAliased)
			}
			if !bytes.Equal(cpHidden.blockStartLatest, origBlockStart) {
				t.Fatalf("copied blockStartLatest mismatch")
			}
			// Mutating copy's blockStartLatest backing slice must not affect source.
			cpHidden.blockStartLatest[0] ^= 0xff
			if !bytes.Equal(srcHidden.blockStartLatest, origBlockStart) {
				t.Fatalf("mutating copy blockStartLatest mutated source slice")
			}
			// Finalizing and unbinding copy must not affect source's hidden overlay.
			cp.FinalizeTransaction()
			cp.SetTransactionVersionedValueReader(nil, 0)
			if v, exists := cp.GetStateWithExist(addr, slot); v != (tcommon.Hash{}) || exists {
				t.Fatalf("copy finalized hidden zero slot = (%x, %v), want (0, false)", v, exists)
			}
			if _, exists, err := cp.GetAccountKV(addr, kvdomains.AccountAsset, key); err != nil || exists {
				t.Fatalf("copy hidden KV deletion lost: exists=%v err=%v", exists, err)
			}
			// Source's hidden overlay must remain untouched (still present-zero before source FinalizeTransaction).
			if sl, ok := srcHidden.storage[slot]; !ok || sl.value != (tcommon.Hash{}) || !sl.exists {
				t.Fatalf("copy FinalizeTransaction mutated source hidden storage slot: %+v ok=%v", sl, ok)
			}
			if source.transactionVersionedHidden[addr] == nil {
				t.Fatalf("copy unbind cleared source transactionVersionedHidden")
			}
		})
	}
}

func TestStateDBCopiesPreservePendingSpeculativeResetProvenance(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x8a)
	slotP := tcommon.Hash{31: 0x05}
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}

	// Durable generation 1 contains Q0 and P=A.
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	if err := sdb.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	if err := sdb.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q0"), []byte("durable-gen1")); err != nil {
		t.Fatal(err)
	}
	sdb.SetState(addr, slotP, vA)
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	// Speculative reader reports lower generation 0.
	acc := types.NewAccount(addr, corepb.AccountType_Contract)
	coreBytes, _ := acc.MarshalStorageCoreV4(addr)
	envGen0 := appendStateAccountV3Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
	reader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen0}},
		},
	}

	source := reopenStateDB(t, root, sdb.db)
	source.SetTransactionVersionedValueReader(reader, 2)
	if err := source.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	source.SetState(addr, slotP, vB)

	for name, copyFn := range map[string]func() (*StateDB, error){
		"Copy":                   source.Copy,
		"CopyBlockExecutionBase": source.CopyBlockExecutionBase,
	} {
		t.Run(name, func(t *testing.T) {
			cp, err := copyFn()
			if err != nil {
				t.Fatal(err)
			}
			if cp.stateObjects[addr].speculativeGenOrigin != speculativeGenOriginCopied {
				t.Fatalf("copied speculativeGenOrigin=%d, want %d", cp.stateObjects[addr].speculativeGenOrigin, speculativeGenOriginCopied)
			}
			cp.SetTransactionVersionedValueReader(nil, 0)
			if got := cp.stateObjects[addr].accountKVGeneration; got != 2 {
				t.Fatalf("after detach copied generation=%d, want 2", got)
			}
			if got, ok, err := cp.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q0")); err != nil || ok {
				t.Fatalf("detached copy leaked durable gen-1 Q0=(%q,%v,%v)", got, ok, err)
			}
			if got := cp.GetState(addr, slotP); got != vB {
				t.Fatalf("detached copy slotP=%x, want %x", got, vB)
			}
			// Source must remain unaffected (still bound at speculative gen 1).
			if source.stateObjects[addr].accountKVGeneration != 1 {
				t.Fatalf("detaching copy mutated source generation to %d", source.stateObjects[addr].accountKVGeneration)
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

func TestStateDBCopiesPreserveProvenanceAcrossNestedRecreation(t *testing.T) {
	for _, revertRecreation := range []bool{false, true} {
		mode := "surviving_recreation"
		if revertRecreation {
			mode = "reverted_recreation"
		}
		for _, copyKind := range []string{"Copy", "CopyBlockExecutionBase"} {
			t.Run(mode+"_"+copyKind, func(t *testing.T) {
				sdb := newTestStateDB(t)
				addr := testAddr(0x8c)

				// Seed durable generation 5 with Q0=durable-gen5.
				sdb.CreateAccount(addr, corepb.AccountType_Contract)
				for i := 0; i < 5; i++ {
					if err := sdb.ResetAccountKV(addr); err != nil {
						t.Fatal(err)
					}
				}
				if err := sdb.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q0"), []byte("durable-gen5")); err != nil {
					t.Fatal(err)
				}
				root, err := sdb.Commit()
				if err != nil {
					t.Fatal(err)
				}

				// Speculative reader reports lower generation 1.
				acc := types.NewAccount(addr, corepb.AccountType_Contract)
				coreBytes, _ := acc.MarshalStorageCoreV4(addr)
				envGen1 := appendStateAccountV3Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 1, tcommon.Hash{})
				reader := testTransactionVersionedReader{
					{Kind: TransactionAccessAccount, Address: addr}: {
						{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen1}},
					},
				}

				source := reopenStateDB(t, root, sdb.db)
				source.SetTransactionVersionedValueReader(reader, 2)
				// Inherited reset bumps speculative gen 1 -> 2.
				if err := source.ResetAccountKV(addr); err != nil {
					t.Fatal(err)
				}
				if err := source.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q1"), []byte("inherited-reset")); err != nil {
					t.Fatal(err)
				}

				var cp *StateDB
				if copyKind == "Copy" {
					cp, err = source.Copy()
				} else {
					cp, err = source.CopyBlockExecutionBase()
				}
				if err != nil {
					t.Fatal(err)
				}
				snap := cp.Snapshot()
				cp.DeleteAccount(addr)
				cp.CreateAccount(addr, corepb.AccountType_Contract)
				if err := cp.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q2"), []byte("nested-recreate")); err != nil {
					t.Fatal(err)
				}
				// Detach rebases inherited gen 2 -> 6 and nested recreation gen 3 -> 7.
				cp.SetTransactionVersionedValueReader(nil, 0)
				if got := cp.stateObjects[addr].accountKVGeneration; got != 7 {
					t.Fatalf("after detach surviving nested recreation gen=%d, want 7", got)
				}
				if revertRecreation {
					cp.RevertToSnapshot(snap)
					if got := cp.stateObjects[addr].accountKVGeneration; got != 6 {
						t.Fatalf("after revert nested recreation gen=%d, want 6", got)
					}
					if got, ok, err := cp.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q1")); err != nil || !ok || !bytes.Equal(got, []byte("inherited-reset")) {
						t.Fatalf("after revert Q1=(%q,%v,%v), want inherited-reset", got, ok, err)
					}
				}
				if got, ok, err := cp.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q0")); err != nil || ok {
					t.Fatalf("detached copy leaked durable gen-5 Q0=(%q,%v,%v)", got, ok, err)
				}
				r2, err := cp.Commit()
				if err != nil {
					t.Fatal(err)
				}
				fwd := reopenStateDB(t, r2, sdb.db)
				wantGen := uint64(7)
				if revertRecreation {
					wantGen = 6
				}
				if gotGen, ok, err := rawdb.ReadStateKVGeneration(sdb.db.DiskDB(), addr); err != nil || !ok || gotGen != wantGen {
					t.Fatalf("committed KVGeneration=(%d,%v,%v), want %d", gotGen, ok, err, wantGen)
				}
				if got, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q0")); err != nil || ok {
					t.Fatalf("reopened copy leaked durable gen-5 Q0=(%q,%v,%v)", got, ok, err)
				}
				// Source remains completely unaffected at speculative gen 2.
				if source.stateObjects[addr].accountKVGeneration != 2 {
					t.Fatalf("source generation mutated to %d, want 2", source.stateObjects[addr].accountKVGeneration)
				}
			})
		}
	}
}

// TestStateDBCopiesPreserveMultiplePreCopySpeculativeTransitions verifies
// R12-P1-03: when an account undergoes multiple speculative generation
// transitions before Copy / CopyBlockExecutionBase (and nested copies or direct
// reader rebinds), every copy reconciles to the exact same generation as the
// original without collapsing delta or double-shifting.
func TestStateDBCopiesPreserveMultiplePreCopySpeculativeTransitions(t *testing.T) {
	newSeededEnv := func(t *testing.T, seedByte byte) (*StateDB, tcommon.Address, tcommon.Hash, testTransactionVersionedReader) {
		t.Helper()
		sdb := newTestStateDB(t)
		addr := testAddr(seedByte)
		sdb.CreateAccount(addr, corepb.AccountType_Contract)
		for i := 0; i < 5; i++ {
			if err := sdb.ResetAccountKV(addr); err != nil {
				t.Fatal(err)
			}
		}
		if err := sdb.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q0"), []byte("durable-gen5")); err != nil {
			t.Fatal(err)
		}
		root, err := sdb.Commit()
		if err != nil {
			t.Fatal(err)
		}
		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		envGen1 := appendStateAccountV3Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 1, tcommon.Hash{})
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen1}},
			},
		}
		return sdb, addr, root, reader
	}

	makeTwoResetSource := func(t *testing.T, db *Database, root tcommon.Hash, addr tcommon.Address, reader testTransactionVersionedReader) *StateDB {
		t.Helper()
		source := reopenStateDB(t, root, db)
		source.SetTransactionVersionedValueReader(reader, 2)
		if err := source.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		if err := source.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q1"), []byte("reset1")); err != nil {
			t.Fatal(err)
		}
		if err := source.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		if err := source.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q2"), []byte("reset2")); err != nil {
			t.Fatal(err)
		}
		if got := source.stateObjects[addr].accountKVGeneration; got != 3 {
			t.Fatalf("pre-detach source gen=%d, want 3", got)
		}
		if !source.stateObjects[addr].hasSpeculativeFirstGen || source.stateObjects[addr].speculativeFirstGen != 2 {
			t.Fatalf("pre-detach source firstGen=(%d,%v), want (2,true)", source.stateObjects[addr].speculativeFirstGen, source.stateObjects[addr].hasSpeculativeFirstGen)
		}
		return source
	}

	for _, copyKind := range []string{"Original", "Copy", "CopyBlockExecutionBase", "NestedCopy"} {
		t.Run("detach_"+copyKind, func(t *testing.T) {
			sdb, addr, root, reader := newSeededEnv(t, 0x8d)
			source := makeTwoResetSource(t, sdb.db, root, addr, reader)
			var target *StateDB
			var err error
			switch copyKind {
			case "Original":
				target = source
			case "Copy":
				target, err = source.Copy()
			case "CopyBlockExecutionBase":
				target, err = source.CopyBlockExecutionBase()
			case "NestedCopy":
				mid, errMid := source.Copy()
				if errMid != nil {
					t.Fatal(errMid)
				}
				target, err = mid.CopyBlockExecutionBase()
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := target.stateObjects[addr].accountKVGeneration; got != 3 {
				t.Fatalf("pre-detach %s gen=%d, want 3", copyKind, got)
			}
			target.SetTransactionVersionedValueReader(nil, 0)
			if got := target.stateObjects[addr].accountKVGeneration; got != 7 {
				t.Fatalf("post-detach %s gen=%d, want 7 (matches original two-reset delta +4)", copyKind, got)
			}
			if target.stateObjects[addr].hasSpeculativeFirstGen || target.stateObjects[addr].speculativeFirstGen != 0 {
				t.Fatalf("post-detach %s failed to clear speculativeFirstGen=(%d,%v)", copyKind, target.stateObjects[addr].speculativeFirstGen, target.stateObjects[addr].hasSpeculativeFirstGen)
			}
			if got, ok, err := target.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q0")); err != nil || ok {
				t.Fatalf("post-detach %s leaked durable Q0=(%q,%v,%v)", copyKind, got, ok, err)
			}
			if got, ok, err := target.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q2")); err != nil || !ok || !bytes.Equal(got, []byte("reset2")) {
				t.Fatalf("post-detach %s Q2=(%q,%v,%v), want reset2", copyKind, got, ok, err)
			}
			r2, err := target.Commit()
			if err != nil {
				t.Fatal(err)
			}
			if gotGen, ok, err := rawdb.ReadStateKVGeneration(sdb.db.DiskDB(), addr); err != nil || !ok || gotGen != 7 {
				t.Fatalf("committed KVGeneration=(%d,%v,%v), want 7", gotGen, ok, err)
			}
			reopened := reopenStateDB(t, r2, sdb.db)
			if got, ok, err := reopened.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q0")); err != nil || ok {
				t.Fatalf("reopened %s leaked durable Q0=(%q,%v,%v)", copyKind, got, ok, err)
			}
			if got, ok, err := reopened.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q2")); err != nil || !ok || !bytes.Equal(got, []byte("reset2")) {
				t.Fatalf("reopened %s Q2=(%q,%v,%v), want reset2", copyKind, got, ok, err)
			}
		})
	}

	for _, revertRecreation := range []bool{false, true} {
		name := "post_copy_recreate_surviving"
		if revertRecreation {
			name = "post_copy_recreate_reverted"
		}
		t.Run(name, func(t *testing.T) {
			sdb, addr, root, reader := newSeededEnv(t, 0x8e)
			source := makeTwoResetSource(t, sdb.db, root, addr, reader)
			cp, err := source.Copy()
			if err != nil {
				t.Fatal(err)
			}
			snap := cp.Snapshot()
			cp.DeleteAccount(addr)
			cp.CreateAccount(addr, corepb.AccountType_Contract)
			if err := cp.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q3"), []byte("recreated")); err != nil {
				t.Fatal(err)
			}
			if got := cp.stateObjects[addr].accountKVGeneration; got != 4 {
				t.Fatalf("pre-detach recreated copy gen=%d, want 4", got)
			}
			cp.SetTransactionVersionedValueReader(nil, 0)
			if got := cp.stateObjects[addr].accountKVGeneration; got != 8 {
				t.Fatalf("post-detach recreated copy gen=%d, want 8", got)
			}
			wantGen := uint64(8)
			if revertRecreation {
				cp.RevertToSnapshot(snap)
				wantGen = 7
				if got := cp.stateObjects[addr].accountKVGeneration; got != 7 {
					t.Fatalf("post-revert copy gen=%d, want 7", got)
				}
				if got, ok, err := cp.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q2")); err != nil || !ok || !bytes.Equal(got, []byte("reset2")) {
					t.Fatalf("post-revert copy Q2=(%q,%v,%v), want reset2", got, ok, err)
				}
			}
			if _, err := cp.Commit(); err != nil {
				t.Fatal(err)
			}
			if gotGen, ok, err := rawdb.ReadStateKVGeneration(sdb.db.DiskDB(), addr); err != nil || !ok || gotGen != wantGen {
				t.Fatalf("committed KVGeneration=(%d,%v,%v), want %d", gotGen, ok, err, wantGen)
			}
		})
	}

	t.Run("direct_rebind_no_double_shift", func(t *testing.T) {
		sdb, addr, root, reader := newSeededEnv(t, 0x8f)
		source := makeTwoResetSource(t, sdb.db, root, addr, reader)
		cp, err := source.Copy()
		if err != nil {
			t.Fatal(err)
		}
		// Direct rebind R1 -> R2 rebases once (delta +4: firstGen 2->6, cur 3->7).
		cp.SetTransactionVersionedValueReader(reader, 3)
		if got := cp.stateObjects[addr].accountKVGeneration; got != 7 {
			t.Fatalf("after direct rebind gen=%d, want 7", got)
		}
		if !cp.stateObjects[addr].hasSpeculativeFirstGen || cp.stateObjects[addr].speculativeFirstGen != 6 {
			t.Fatalf("after direct rebind firstGen=(%d,%v), want (6,true)", cp.stateObjects[addr].speculativeFirstGen, cp.stateObjects[addr].hasSpeculativeFirstGen)
		}
		// Nested copy after direct rebind and final detach must NOT double-shift.
		nested, err := cp.Copy()
		if err != nil {
			t.Fatal(err)
		}
		nested.SetTransactionVersionedValueReader(nil, 0)
		if got := nested.stateObjects[addr].accountKVGeneration; got != 7 {
			t.Fatalf("after nested detach gen=%d, want 7 (no double-shift)", got)
		}
		if _, err := nested.Commit(); err != nil {
			t.Fatal(err)
		}
		if gotGen, ok, err := rawdb.ReadStateKVGeneration(sdb.db.DiskDB(), addr); err != nil || !ok || gotGen != 7 {
			t.Fatalf("committed KVGeneration=(%d,%v,%v), want 7", gotGen, ok, err)
		}
	})

	t.Run("final_detach_clears_copied_reset_checkpoint_provenance", func(t *testing.T) {
		sdb, addr, root, reader := newSeededEnv(t, 0x90)
		source := reopenStateDB(t, root, sdb.db)
		source.SetTransactionVersionedValueReader(reader, 2)
		if err := source.ResetAccountKV(addr); err != nil { // 1 -> 2
			t.Fatal(err)
		}
		cp, err := source.Copy()
		if err != nil {
			t.Fatal(err)
		}
		cp.BeginDomainChangeJournalCapture(sdb.db.DiskDB(), 2, tcommon.Hash{31: 2}, 2, 3)
		snapS := cp.Snapshot()
		if err := cp.ResetAccountKV(addr); err != nil { // 2 -> 3
			t.Fatal(err)
		}
		// Direct rebind R1 -> empty R2 shifts current 3->7 and checkpoint 2->6.
		cp.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 3)
		// Untouched final detach must clear saved checkpoint speculative provenance.
		cp.SetTransactionVersionedValueReader(nil, 0)
		cp.RevertToSnapshot(snapS)
		if obj := cp.stateObjects[addr]; obj == nil || obj.accountKVGeneration != 6 || obj.speculativeGenOrigin != speculativeGenOriginNone || obj.hasSpeculativeFirstGen {
			t.Fatalf("reverted checkpoint leaked speculative provenance: %+v", obj)
		}
		m := cp.DomainChangeJournalMark()
		if err := cp.ResetAccountKV(addr); err != nil { // 6 -> 7
			t.Fatal(err)
		}
		if err := cp.FlushDomainChangesSince(m, 2); err != nil {
			t.Fatal(err)
		}
		cp.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 4)
		cp.SetTransactionVersionedValueReader(nil, 0)
		if got := cp.stateObjects[addr].accountKVGeneration; got != 7 {
			t.Fatalf("empty bind/detach mutated flushed gen 7 to %d", got)
		}
	})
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
