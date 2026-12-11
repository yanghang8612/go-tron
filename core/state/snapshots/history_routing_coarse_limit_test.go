package snapshots

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestHistoryRoutingMaxAccessorBytesUnblocksAllFourFamilies(t *testing.T) {
	if systemHistoryRoutingMaxAccessorBytes < 4<<30 {
		t.Fatalf("systemHistoryRoutingMaxAccessorBytes = %d, want >= 4 GiB for coarse Stage-2 accessors", systemHistoryRoutingMaxAccessorBytes)
	}
	if historyRoutingMaxAccessorBytes != systemHistoryRoutingMaxAccessorBytes {
		t.Fatalf("default historyRoutingMaxAccessorBytes = %d, want %d", historyRoutingMaxAccessorBytes, systemHistoryRoutingMaxAccessorBytes)
	}

	dir := t.TempDir()
	ctx := context.Background()
	acct := p5TestAccountAddr(9001)
	contract := p5TestAccountAddr(9002)
	slotKey := common.Hash{0xab, 0xcd}.Bytes()

	refs := p5TestWriteHistorySegment(t, dir, 1,
		&rawdb.StateDomainChange{
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      common.SystemAccountAddress,
			Domain:     kvdomains.SystemDynamicProperty,
			Key:        []byte("dp-test"),
			PrevExists: true,
			Prev:       []byte{1, 2, 3},
		},
		&rawdb.StateDomainChange{
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      contract,
			Domain:     kvdomains.ContractMetadata,
			PrevExists: true,
			Prev:       []byte("meta-v1"),
		},
		&rawdb.StateDomainChange{
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      acct,
			PrevExists: true,
			Prev:       []byte("acct-v1"),
		},
		&rawdb.StateDomainChange{
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      contract,
			Domain:     kvdomains.ContractStorage,
			Key:        slotKey,
			PrevExists: true,
			Prev:       []byte{0x42},
		},
	)
	m := NewManifest(1, 1, refs)
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}

	var accSize uint64
	for _, r := range refs {
		if r.Kind == SegmentAccessor {
			accSize = r.Size
		}
	}
	if accSize < 2 {
		t.Fatalf("unexpected accessor size %d", accSize)
	}

	// Simulate an accessor larger than the configured ceiling: all four routing
	// families must skip it cleanly with errSystemHistoryRoutingBudget / built=false.
	origMax := historyRoutingMaxAccessorBytes
	historyRoutingMaxAccessorBytes = accSize - 1
	t.Cleanup(func() { historyRoutingMaxAccessorBytes = origMax })

	if _, built, err := BuildSmallSystemHistoryRoutingContext(ctx, dir, m, 64); err != nil || built {
		t.Fatalf("small-system below-cap: built=%v err=%v, want false, nil", built, err)
	}
	if _, built, err := BuildMetadataHistoryRoutingContext(ctx, dir, m, 64); err != nil || built {
		t.Fatalf("metadata below-cap: built=%v err=%v, want false, nil", built, err)
	}
	if _, built, err := buildAccountHistoryRoutingWithPolicy(ctx, dir, m, 64,
		accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys},
		defaultAccountRoutingShardPolicy(), true); err != nil || built {
		t.Fatalf("account below-cap: built=%v err=%v, want false, nil", built, err)
	}
	if _, built, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, m, 64,
		storageRoutingIdleDictionaryKeys, defaultStorageRoutingShardPolicy(), true); err != nil || built {
		t.Fatalf("storage below-cap: built=%v err=%v, want false, nil", built, err)
	}

	// Restoring the ceiling unblocks all four routing families and verifies cleanly.
	historyRoutingMaxAccessorBytes = origMax

	smallRef, built, err := BuildSmallSystemHistoryRoutingContext(ctx, dir, m, 64)
	if err != nil || !built {
		t.Fatalf("small-system build: built=%v err=%v", built, err)
	}
	metaRef, built, err := BuildMetadataHistoryRoutingContext(ctx, dir, m, 64)
	if err != nil || !built {
		t.Fatalf("metadata build: built=%v err=%v", built, err)
	}
	acctRef, built, err := buildAccountHistoryRoutingWithPolicy(ctx, dir, m, 64,
		accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys},
		defaultAccountRoutingShardPolicy(), true)
	if err != nil || !built {
		t.Fatalf("account build: built=%v err=%v", built, err)
	}
	storRef, built, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, m, 64,
		storageRoutingIdleDictionaryKeys, defaultStorageRoutingShardPolicy(), true)
	if err != nil || !built {
		t.Fatalf("storage build: built=%v err=%v", built, err)
	}

	if _, err := NewAggregator(dir).Integrate(1, 1, []SegmentRef{smallRef, metaRef, acctRef, storRef}); err != nil {
		t.Fatal(err)
	}
	if err := CheckSmallSystemHistoryRouting(dir, smallRef); err != nil {
		t.Fatalf("check small-system: %v", err)
	}
	if err := CheckMetadataHistoryRouting(dir, metaRef); err != nil {
		t.Fatalf("check metadata: %v", err)
	}
	if err := CheckAccountHistoryRouting(dir, acctRef); err != nil {
		t.Fatalf("check account: %v", err)
	}
	if err := CheckStorageHistoryRouting(dir, storRef); err != nil {
		t.Fatalf("check storage: %v", err)
	}
}

func TestAccountRoutingV1UpgradeNotStarvedBySealedV2CompactionChurn(t *testing.T) {
	clearVerifiedAccountRoutingV2Cache()
	dir := t.TempDir()
	ctx := context.Background()

	var refs []SegmentRef
	for tx := uint64(1); tx <= 8; tx++ {
		refs = append(refs, p5TestWriteHistorySegment(t, dir, tx, &rawdb.StateDomainChange{
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      p5TestAccountAddr(5000 + tx),
			PrevExists: true,
			Prev:       []byte(fmt.Sprintf("v-%d", tx)),
		})...)
	}
	m := NewManifest(1, 8, refs)
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	sources, err := collectAccountRoutingSources(ctx, manifestLookupView(m))
	if err != nil {
		t.Fatal(err)
	}

	// Shard #0 [1..4]: already-v2 sealed shard (policy maxSources=4 seals it).
	v2Shard0, built, err := buildAccountHistoryRoutingShard(
		ctx, dir, sources, 1, 4, 4, nil,
		accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys}, 1,
	)
	if err != nil || !built {
		t.Fatalf("build v2 shard0: built=%v err=%v", built, err)
	}
	// Shard #1 [5..8]: legacy v1 shard (already covers [5..8]).
	v1Shard1 := buildTestAccountRoutingV1Shard(t, dir, sources, 5, 8)
	m, err = NewAggregator(dir).Integrate(1, 8, []SegmentRef{v2Shard0, v1Shard1})
	if err != nil {
		t.Fatal(err)
	}

	// Simulate Stage-2 compaction churning ONLY shard #0 [1..4] by replacing
	// [1..2] with a merged segment [1..2] so shard #0 has uncovered sources while
	// shard #1 [5..8] has 0 uncovered sources and is still legacy v1.
	mergedRes, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{
		MaxSteps:       2,
		MaxSources:     2,
		DeleteObsolete: false,
	})
	if err != nil || !mergedRes.Merged {
		t.Fatalf("compact [1..2]: merged=%v err=%v", mergedRes.Merged, err)
	}

	// Policy seals shards with >= 2 rows (both shards are sealed).
	policy := accountRoutingShardPolicy{maxSources: 16, targetRows: 2, targetBytes: accountRoutingShardTargetBytes}

	// Idle turn 1 MUST upgrade legacy v1 shard #1 [5..8] BEFORE rewriting
	// already-v2 sealed shard #0 [1..4].
	built, err = refreshAccountHistoryRoutingWithPolicyContext(ctx, dir, false, nil, defaultAccountRoutingRefreshLimits(), policy)
	if err != nil || !built {
		t.Fatalf("turn 1 refresh: built=%v err=%v", built, err)
	}
	m1, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	shards1 := accountRoutingShards(m1)
	if len(shards1) != 2 {
		t.Fatalf("turn 1 shard count = %d, want 2", len(shards1))
	}
	if shards1[0].Path != v2Shard0.Path {
		t.Fatalf("turn 1 unexpectedly rewrote already-v2 shard0 before upgrading v1 shard1")
	}
	ver1, err := accountRoutingShardVersion(ctx, dir, shards1[1])
	if err != nil || ver1 != accountRoutingVersionV2 {
		t.Fatalf("turn 1 shard1 version = %d err=%v, want v2", ver1, err)
	}

	// Idle turn 2 (now all shards are v2) MUST refresh shard #0 [1..4] to pick
	// up the compacted [1..2] source.
	built, err = refreshAccountHistoryRoutingWithPolicyContext(ctx, dir, false, nil, defaultAccountRoutingRefreshLimits(), policy)
	if err != nil || !built {
		t.Fatalf("turn 2 refresh: built=%v err=%v", built, err)
	}
	m2, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	shards2 := accountRoutingShards(m2)
	if shards2[0].Path == v2Shard0.Path {
		t.Fatalf("turn 2 did not refresh compacted shard0 after v1 upgrade finished")
	}

	// Idle turn 3 MUST be a zero-work no-op.
	built, err = refreshAccountHistoryRoutingWithPolicyContext(ctx, dir, false, nil, defaultAccountRoutingRefreshLimits(), policy)
	if err != nil || built {
		t.Fatalf("turn 3 refresh: built=%v err=%v, want false, nil", built, err)
	}
}

func TestHasPotentialIdleHistoryRoutingDetectsGapsAndV1Shards(t *testing.T) {
	clearVerifiedAccountRoutingV2Cache()
	now := time.Unix(1_700_000_000, 0)
	sysFuture := now.Add(time.Hour)

	// 1. Metadata leading gap (e.g. 0.000B..0.482B missing while tail is covered).
	mMetaGap := &Manifest{
		Segments: []SegmentRef{
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 100},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 101, ToTxNum: 200},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentSmallSystemHistoryRouting, FromTxNum: 1, ToTxNum: 200},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentMetadataHistoryRouting, FromTxNum: 101, ToTxNum: 200, Rows: metadataRoutingMaxShardSources},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccountHistoryRouting, FromTxNum: 1, ToTxNum: 200},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting, FromTxNum: 1, ToTxNum: 200},
		},
	}
	if !hasPotentialIdleHistoryRouting(mMetaGap, now, sysFuture) {
		t.Fatal("expected hasPotentialIdleHistoryRouting to detect metadata leading gap")
	}

	// 2. Account interior gap (e.g. 16.533B..16.555B missing between two shards).
	mAccGap := &Manifest{
		Segments: []SegmentRef{
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 100},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 101, ToTxNum: 200},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 201, ToTxNum: 300},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentSmallSystemHistoryRouting, FromTxNum: 1, ToTxNum: 300},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentMetadataHistoryRouting, FromTxNum: 1, ToTxNum: 300, Rows: metadataRoutingMaxShardSources},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccountHistoryRouting, FromTxNum: 1, ToTxNum: 100},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccountHistoryRouting, FromTxNum: 201, ToTxNum: 300},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting, FromTxNum: 1, ToTxNum: 300},
		},
	}
	if !hasPotentialIdleHistoryRouting(mAccGap, now, sysFuture) {
		t.Fatal("expected hasPotentialIdleHistoryRouting to detect account interior gap")
	}

	// 3. Fully covered legacy v1 shard triggers hasPotentialIdleHistoryRoutingWithDir,
	//    then stops triggering once upgraded to v2.
	dir := t.TempDir()
	ctx := context.Background()
	var refs []SegmentRef
	for tx := uint64(1); tx <= 4; tx++ {
		refs = append(refs, p5TestWriteHistorySegment(t, dir, tx, &rawdb.StateDomainChange{
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      p5TestAccountAddr(6000 + tx),
			PrevExists: true,
			Prev:       []byte("v"),
		})...)
	}
	m := NewManifest(1, 4, refs)
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	sources, err := collectAccountRoutingSources(ctx, manifestLookupView(m))
	if err != nil {
		t.Fatal(err)
	}
	v1Shard := buildTestAccountRoutingV1Shard(t, dir, sources, 1, 4)
	fullWithV1 := &Manifest{
		Segments: append(append([]SegmentRef(nil), refs...),
			SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentSmallSystemHistoryRouting, FromTxNum: 1, ToTxNum: 4},
			SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentMetadataHistoryRouting, FromTxNum: 1, ToTxNum: 4, Rows: metadataRoutingMaxShardSources},
			v1Shard,
			SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting, FromTxNum: 1, ToTxNum: 4},
		),
	}
	if hasPotentialIdleHistoryRouting(fullWithV1, now, sysFuture) {
		t.Fatal("manifest-only check should be false when ranges are fully covered")
	}
	if !hasPotentialIdleHistoryRoutingWithDir(dir, fullWithV1, now, sysFuture) {
		t.Fatal("expected hasPotentialIdleHistoryRoutingWithDir to detect upgradeable v1 shard")
	}

	// Degenerate v1 shard with NO contained active history source must NOT trigger
	// an idle wakeup spin loop.
	noContained := &Manifest{
		Segments: []SegmentRef{
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 10},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentSmallSystemHistoryRouting, FromTxNum: 1, ToTxNum: 10},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentMetadataHistoryRouting, FromTxNum: 1, ToTxNum: 10, Rows: metadataRoutingMaxShardSources},
			v1Shard, // [1..4] does not contain [1..10]
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccountHistoryRouting, FromTxNum: 1, ToTxNum: 10, LookupRoot: "sha256:0000000000000000000000000000000000000000000000000000000000000001"},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting, FromTxNum: 1, ToTxNum: 10},
		},
	}
	markVerifiedAccountRoutingV2("sha256:0000000000000000000000000000000000000000000000000000000000000001")
	if manifestHasUpgradeableAccountRoutingV1Shard(dir, noContained) {
		t.Fatal("v1 shard with zero contained active sources must not trigger idle wakeup")
	}

	// After upgrading [1..4] to v2, hasPotentialIdleHistoryRoutingWithDir returns false.
	v2Shard, built, err := buildAccountHistoryRoutingShard(ctx, dir, sources, 1, 4, 4, nil,
		accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys}, 1)
	if err != nil || !built {
		t.Fatalf("build v2 shard: built=%v err=%v", built, err)
	}
	fullWithV2 := &Manifest{
		Segments: append(append([]SegmentRef(nil), refs...),
			SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentSmallSystemHistoryRouting, FromTxNum: 1, ToTxNum: 4},
			SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentMetadataHistoryRouting, FromTxNum: 1, ToTxNum: 4, Rows: metadataRoutingMaxShardSources},
			v2Shard,
			SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting, FromTxNum: 1, ToTxNum: 4},
		),
	}
	if hasPotentialIdleHistoryRoutingWithDir(dir, fullWithV2, now, sysFuture) {
		t.Fatal("expected hasPotentialIdleHistoryRoutingWithDir to return false once all shards are v2")
	}
}

func TestStorageRoutingSealedRebuildRefusesTruncationAndWidensIdleBudget(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	contract := p5TestAccountAddr(7001)

	var refs []SegmentRef
	for tx := uint64(1); tx <= 6; tx++ {
		var slot common.Hash
		slot[31] = byte(tx)
		refs = append(refs, p5TestWriteHistorySegment(t, dir, tx, &rawdb.StateDomainChange{
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      contract,
			Domain:     kvdomains.ContractStorage,
			Key:        slot.Bytes(),
			PrevExists: true,
			Prev:       []byte{byte(tx)},
		})...)
	}
	m := NewManifest(1, 6, refs)
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	sources, err := collectAccountRoutingSources(ctx, manifestLookupView(m))
	if err != nil {
		t.Fatal(err)
	}
	oldShard, built, err := buildStorageHistoryRoutingShard(ctx, dir, sources, 1, 6, 6, nil, storageRoutingIdleDictionaryKeys, 1)
	if err != nil || !built {
		t.Fatalf("build initial storage shard: built=%v err=%v", built, err)
	}
	if _, err := NewAggregator(dir).Integrate(1, 6, []SegmentRef{oldShard}); err != nil {
		t.Fatal(err)
	}

	// Compact [1..2] so the existing shard [1..6] has an interior replacement
	// and requires a full non-append-only rebuild across 5 active sources.
	res, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{
		MaxSteps:       2,
		MaxSources:     2,
		DeleteObsolete: false,
	})
	if err != nil || !res.Merged {
		t.Fatalf("compact [1..2]: merged=%v err=%v", res.Merged, err)
	}
	mComp, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	sourcesComp, err := collectAccountRoutingSources(ctx, manifestLookupView(mComp))
	if err != nil {
		t.Fatal(err)
	}
	oldReader, err := openStorageHistoryRouting(ctx, dir, oldShard)
	if err != nil {
		t.Fatal(err)
	}
	defer oldReader.Close()

	// 1. maxNew smaller than windowSources (5) MUST refuse truncated rebuild.
	if _, built, err := buildStorageHistoryRoutingShard(ctx, dir, sourcesComp, 1, 6, 2, oldReader, storageRoutingIdleDictionaryKeys, 2); err != nil || built {
		t.Fatalf("undersized maxNew rebuild: built=%v err=%v, want false, nil", built, err)
	}
	// 2. Tight dictBudget that cannot cover all 5 sources MUST refuse truncated rebuild.
	if _, built, err := buildStorageHistoryRoutingShard(ctx, dir, sourcesComp, 1, 6, 5, oldReader, 2, 2); err != nil || built {
		t.Fatalf("tight dictBudget rebuild: built=%v err=%v, want false, nil", built, err)
	}
	// 3. Full idle rebuild via buildStorageHistoryRoutingWithPolicy MUST succeed
	//    atomically across all 5 sources [1..6].
	policy := storageRoutingShardPolicy{maxSources: 16, targetRows: 1, targetBytes: storageRoutingShardTargetBytes}
	newShard, built, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, mComp, 16, storageRoutingIdleDictionaryKeys, policy, true)
	if err != nil || !built {
		t.Fatalf("idle sealed storage rebuild: built=%v err=%v", built, err)
	}
	if newShard.FromTxNum != 1 || newShard.ToTxNum != 6 {
		t.Fatalf("rebuilt storage shard range = [%d..%d], want [1..6]", newShard.FromTxNum, newShard.ToTxNum)
	}
	if _, err := NewAggregator(dir).Integrate(1, 6, []SegmentRef{newShard}); err != nil {
		t.Fatal(err)
	}
	if err := CheckStorageHistoryRouting(dir, newShard); err != nil {
		t.Fatalf("CheckStorageHistoryRouting: %v", err)
	}
}
