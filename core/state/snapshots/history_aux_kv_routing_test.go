package snapshots

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestAuxKVRoutingPredicatePartitionAndBijection(t *testing.T) {
	allDomains := kvdomains.All()
	if len(allDomains) == 0 {
		t.Fatal("expected registered KVDomains")
	}

	userAddr := common.Address{0x41, 0x11, 0x22, 0x33}
	altPrefixSys := common.SystemAccountID.Address(0x00)
	zeroAddr := common.Address{}
	owners := []common.Address{common.SystemAccountAddress, altPrefixSys, userAddr, zeroAddr}

	for _, domain := range allDomains {
		for _, owner := range owners {
			q := StateHistoryQuery{
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Generation: 7,
				Domain:     domain,
				Key:        []byte("sample-subkey"),
			}
			lookup := stateDomainChangeBinaryAccessorLookupKey(q.FlatDomain, q.Owner, q.Generation, q.Domain, q.Key)

			// 1. Exact 1-to-1 bijection between query predicate and raw lookup key predicate.
			if gotQ, gotK := auxKVRoutingQuery(q), auxKVRoutingKey(lookup); gotQ != gotK {
				t.Fatalf("domain=%#04x owner=%x: auxKVRoutingQuery=%v != auxKVRoutingKey=%v", uint16(domain), owner, gotQ, gotK)
			}

			// 2. Complete disjoint partition of all 38 KVDomains across
			// {small-system, metadata, storage, aux-kv}.
			inSmall := smallSystemHistoryRoutingKey(lookup)
			inMeta := metadataRoutingKey(lookup)
			inStor := storageRoutingKey(lookup)
			inAux := auxKVRoutingKey(lookup)

			hits := 0
			for _, b := range []bool{inSmall, inMeta, inStor, inAux} {
				if b {
					hits++
				}
			}
			if hits != 1 {
				t.Fatalf("domain=%#04x owner=%x: expected exactly 1 routing family, got %d (small=%v meta=%v stor=%v aux=%v)",
					uint16(domain), owner, hits, inSmall, inMeta, inStor, inAux)
			}
		}
	}

	// Non-KVLatest flat domains must never match auxKVRouting.
	for _, fd := range []rawdb.StateFlatDomain{rawdb.StateFlatDomainAccountLatest, rawdb.StateFlatDomainKVGeneration} {
		q := StateHistoryQuery{FlatDomain: fd, Owner: userAddr}
		lookup := stateDomainChangeBinaryAccessorLookupKey(fd, userAddr, 0, 0, nil)
		if auxKVRoutingQuery(q) || auxKVRoutingKey(lookup) {
			t.Fatalf("flat domain %d must not match aux-kv routing", fd)
		}
	}
}

func TestAuxKVRoutingFenceSkippingAndV10CompactOwnerCompleteness(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()

	if err := rawdb.WriteStateTxRange(db, 1, common.Hash{1}, 1, 1); err != nil {
		t.Fatal(err)
	}
	seq := uint64(0)
	writeChange := func(fd rawdb.StateFlatDomain, owner common.Address, gen uint64, domain kvdomains.KVDomain, key, prev []byte) {
		seq++
		if err := rawdb.WriteStateDomainChange(db, &rawdb.StateDomainChange{
			BlockNum:   1,
			BlockHash:  common.Hash{1},
			TxNum:      1,
			Seq:        seq,
			FlatDomain: fd,
			Owner:      owner,
			Generation: gen,
			Domain:     domain,
			Key:        key,
			PrevExists: true,
			Prev:       prev,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Pack 300 accounts (0x01) & generations (0x03) — should be range-skipped.
	for i := 1; i <= 300; i++ {
		var addr common.Address
		addr[0] = 0x41
		binary.BigEndian.PutUint32(addr[17:], uint32(i))
		writeChange(rawdb.StateFlatDomainAccountLatest, addr, 0, 0, nil, []byte{byte(i)})
		writeChange(rawdb.StateFlatDomainKVGeneration, addr, 0, 0, nil, make([]byte, 8))
	}

	// 2. Pack 2 contracts with 600 ContractStorage slots each (many pure 0x0100
	// blocks that must be fence-skipped) + ContractMetadata + ContractRuntimeState.
	for c := 1; c <= 2; c++ {
		contract := common.Address{0x41, 0xaa, byte(c)}
		for s := 0; s < 600; s++ {
			slot := make([]byte, 32)
			binary.BigEndian.PutUint32(slot[28:], uint32(s))
			writeChange(rawdb.StateFlatDomainKVLatest, contract, 0, kvdomains.ContractStorage, slot, []byte{byte(s)})
		}
		writeChange(rawdb.StateFlatDomainKVLatest, contract, 0, kvdomains.ContractMetadata, []byte("code"), []byte{0x60, 0x00})
		writeChange(rawdb.StateFlatDomainKVLatest, contract, 0, kvdomains.ContractRuntimeState, []byte("state"), []byte{1, 2, 3})
	}

	// 3. Pack diverse aux-KV domains including SystemDelegation (all key shapes),
	// Account*Aux, SystemReward, WitnessVoteState, WitnessCapsule, SystemAsset,
	// plus excluded SystemDynamicProperty & SystemForkVote under SystemAccountAddress.
	for i := 1; i <= 25; i++ {
		from := common.Address{0x41, 0x20, byte(i)}
		to := common.Address{0x41, 0x30, byte(i)}
		writeChange(rawdb.StateFlatDomainKVLatest, common.SystemAccountAddress, 0, kvdomains.SystemDelegation,
			rawdb.DelegatedResourceV2StateKey(from, to, false), []byte{byte(i)})
		writeChange(rawdb.StateFlatDomainKVLatest, common.SystemAccountAddress, 0, kvdomains.SystemDelegation,
			rawdb.DelegatedResourceV2StateKey(from, to, true), []byte{byte(i)})
		writeChange(rawdb.StateFlatDomainKVLatest, common.SystemAccountAddress, 0, kvdomains.SystemDelegation,
			rawdb.DrAccountIndexLegacyStateKey(from[:]), []byte{byte(i)})
		writeChange(rawdb.StateFlatDomainKVLatest, from, 0, kvdomains.AccountResourceAux, []byte{0x00}, []byte{byte(i)})
		var code [4]byte
		binary.BigEndian.PutUint32(code[:], 1)
		writeChange(rawdb.StateFlatDomainKVLatest, from, 0, kvdomains.AccountFrozenV2Aux, code[:], []byte{byte(i)})
		writeChange(rawdb.StateFlatDomainKVLatest, from, 0, kvdomains.AccountFrozenBandwidthAux, make([]byte, 4), []byte{byte(i)})
		writeChange(rawdb.StateFlatDomainKVLatest, from, 0, kvdomains.AccountAssetV2, []byte("1000001"), []byte{byte(i)})
		writeChange(rawdb.StateFlatDomainKVLatest, common.SystemAccountAddress, 0, kvdomains.SystemReward, append([]byte("dl-b"), from[:]...), []byte{byte(i)})
		writeChange(rawdb.StateFlatDomainKVLatest, common.SystemAccountAddress, 0, kvdomains.WitnessVoteState, append([]byte{'v'}, from[:]...), []byte{byte(i)})
		writeChange(rawdb.StateFlatDomainKVLatest, from, 0, kvdomains.WitnessCapsule, append([]byte("w-"), from[:]...), []byte{byte(i)})
	}
	// Excluded small-system keys under SystemAccountAddress:
	for i := 0; i < 150; i++ {
		writeChange(rawdb.StateFlatDomainKVLatest, common.SystemAccountAddress, 0, kvdomains.SystemDynamicProperty, []byte(fmt.Sprintf("dp-%04d", i)), []byte{1})
		writeChange(rawdb.StateFlatDomainKVLatest, common.SystemAccountAddress, 0, kvdomains.SystemForkVote, []byte(fmt.Sprintf("fv-%04d", i)), []byte{2})
	}
	// Included SystemAsset under SystemAccountAddress (sorts right after SystemForkVote!):
	writeChange(rawdb.StateFlatDomainKVLatest, common.SystemAccountAddress, 0, kvdomains.SystemAsset, []byte{0x01, 0, 0, 0, 0, 0, 0, 0, 1}, []byte("trx-asset"))

	built, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, 1, 1, "history/state-domain-change-aux-fence-1.seg")
	if err != nil {
		t.Fatal(err)
	}
	m := NewManifest(1, 1, built)
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	var histRef, accRef SegmentRef
	for _, ref := range built {
		switch ref.Kind {
		case SegmentHistory:
			histRef = ref
		case SegmentAccessor:
			accRef = ref
		}
	}

	// Independent full dictionary walk oracle (zero fence skipping / zero V10 pre-filtering).
	var want []string
	if err := iterateHistoryRoutingSourceKeys(context.Background(), dir, histRef, accRef, func(key []byte) error {
		if auxKVRoutingKey(key) {
			want = append(want, string(key))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	sort.Strings(want)

	// Selective fence-skipping + V10 compact-owner pre-filtering scan.
	var stats historyRoutingKVScanStats
	var got []string
	if err := iterateAuxKVRoutingSourceKeysWithStats(context.Background(), dir, histRef, accRef, &stats, func(key []byte) error {
		got = append(got, string(key))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	sort.Strings(got)

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("selective aux-kv scan mismatch: got %d keys, want %d keys", len(got), len(want))
	}
	if len(got) == 0 {
		t.Fatal("expected non-empty aux-kv keys")
	}
	if stats.TotalBlocks == 0 || stats.SkippedBlocks == 0 {
		t.Fatalf("expected fence/range skipping on pure ContractStorage/Account blocks, got stats=%+v", stats)
	}
	t.Logf("aux-kv selective scan: keys=%d totalBlocks=%d decoded=%d skipped=%d (%.1f%% skipped)",
		len(got), stats.TotalBlocks, stats.DecodedBlocks, stats.SkippedBlocks,
		100*float64(stats.SkippedBlocks)/float64(stats.TotalBlocks))

	// Build and strictly verify an aux-kv shard over this multi-domain segment.
	ref, ok, err := BuildAuxKVHistoryRoutingContext(context.Background(), dir, m, 64)
	if err != nil || !ok {
		t.Fatalf("BuildAuxKVHistoryRoutingContext: ok=%v err=%v", ok, err)
	}
	if ref.Kind != SegmentAuxiliaryKVHistoryRouting || ref.Rows != uint64(len(want)) {
		t.Fatalf("unexpected aux-kv ref: %+v want rows=%d", ref, len(want))
	}
	mWithAux := NewManifest(1, 1, append(append([]SegmentRef(nil), built...), ref))
	mWithAux.Generation = 2
	if err := PublishManifest(dir, mWithAux); err != nil {
		t.Fatal(err)
	}
	if err := CheckAuxKVHistoryRouting(dir, ref); err != nil {
		t.Fatalf("CheckAuxKVHistoryRouting failed: %v", err)
	}
}

func TestAuxKVHistoryRoutingEndToEndQuerySkippingCompactionAndVerification(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()

	// Build 70 single-tx history segments (> 2 buckets of 32 sources) to test
	// sharded newest-first gap-fill, tail append, BucketMask precision, and
	// interior compaction rebuild.
	const totalSegs = 70
	senderA := common.Address{0x41, 0x01}
	recvA := common.Address{0x41, 0x02}
	senderB := common.Address{0x41, 0x03}
	recvB := common.Address{0x41, 0x04}
	absentSender := common.Address{0x41, 0x77}
	absentRecv := common.Address{0x41, 0x88}

	delKeyA := rawdb.DelegatedResourceV2StateKey(senderA, recvA, false)
	delKeyB := rawdb.DelegatedResourceV2StateKey(senderB, recvB, true)
	delKeyAbsent := rawdb.DelegatedResourceV2StateKey(absentSender, absentRecv, false)
	acctResA := []byte{0x00}
	var energyCode [4]byte
	binary.BigEndian.PutUint32(energyCode[:], 1)

	var refs []SegmentRef
	for tx := uint64(1); tx <= totalSegs; tx++ {
		if err := rawdb.WriteStateTxRange(db, tx, common.Hash{byte(tx)}, tx, tx); err != nil {
			t.Fatal(err)
		}
		seq := uint64(0)
		writeRow := func(fd rawdb.StateFlatDomain, owner common.Address, domain kvdomains.KVDomain, key, prev []byte) {
			seq++
			if err := rawdb.WriteStateDomainChange(db, &rawdb.StateDomainChange{
				BlockNum:   tx,
				BlockHash:  common.Hash{byte(tx)},
				TxNum:      tx,
				Seq:        seq,
				FlatDomain: fd,
				Owner:      owner,
				Generation: 0,
				Domain:     domain,
				Key:        key,
				PrevExists: true,
				Prev:       prev,
			}); err != nil {
				t.Fatal(err)
			}
		}
		// Always emit an AccountResourceAux for a rotating dummy account so every
		// segment has aux-KV rows.
		dummy := common.Address{0x41, 0x99, byte(tx)}
		writeRow(rawdb.StateFlatDomainKVLatest, dummy, kvdomains.AccountResourceAux, acctResA, []byte{byte(tx)})

		// Sparse keys in distinct buckets:
		//   delKeyA in tx=5 (bucket 0) and tx=45 (bucket 1)
		//   delKeyB only in tx=68 (last shard)
		//   senderA AccountFrozenV2Aux in tx=12
		if tx == 5 || tx == 45 {
			writeRow(rawdb.StateFlatDomainKVLatest, common.SystemAccountAddress, kvdomains.SystemDelegation, delKeyA, append([]byte("delA"), byte(tx)))
		}
		if tx == 68 {
			writeRow(rawdb.StateFlatDomainKVLatest, common.SystemAccountAddress, kvdomains.SystemDelegation, delKeyB, []byte("delB68"))
		}
		if tx == 12 {
			writeRow(rawdb.StateFlatDomainKVLatest, senderA, kvdomains.AccountFrozenV2Aux, energyCode[:], []byte("fzv2-12"))
		}
		built, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, tx, tx, fmt.Sprintf("history/state-domain-change-aux-e2e-%03d.seg", tx))
		if err != nil {
			t.Fatal(err)
		}
		refs = append(refs, built...)
	}

	baseManifest := NewManifest(1, totalSegs, refs)
	if err := PublishManifest(dir, baseManifest); err != nil {
		t.Fatal(err)
	}
	oracle, err := OpenPinnedManager(dir, baseManifest)
	if err != nil {
		t.Fatal(err)
	}

	// Build sharded aux-kv-history-routing with a tight shard cap (maxSources=35)
	// so we exercise multiple shards + newest-first backfill.
	policy := auxKVRoutingShardPolicy{
		maxSources:  35,
		targetRows:  hashedRoutingShardTargetRows,
		targetBytes: hashedRoutingShardTargetBytes,
	}
	for round := 0; round < 6; round++ {
		cur, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		ref, built, err := buildAuxKVHistoryRoutingWithPolicy(ctx, dir, cur, 35, hashedRoutingIdleDictionaryKeys, policy, true)
		if err != nil {
			t.Fatalf("round %d build failed: %v", round, err)
		}
		if !built {
			break
		}
		if _, err := NewAggregator(dir).Integrate(cur.VisibleTxStart, cur.VisibleTxEnd, []SegmentRef{ref}); err != nil {
			t.Fatalf("round %d integrate failed: %v", round, err)
		}
	}

	mRouted, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	shards := auxKVRoutingShards(mRouted)
	if len(shards) < 2 {
		t.Fatalf("expected >= 2 aux-kv shards, got %d", len(shards))
	}
	if shards[0].FromTxNum != 1 || shards[len(shards)-1].ToTxNum != totalSegs {
		t.Fatalf("expected full [1..%d] coverage, got [%d..%d]", totalSegs, shards[0].FromTxNum, shards[len(shards)-1].ToTxNum)
	}

	// Full manifest verification (including CheckAuxKVHistoryRouting via VerifyManifestFiles).
	if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{RequireChecksums: true}); err != nil {
		t.Fatalf("VerifyManifestFiles failed: %v", err)
	}

	// Query with ImmutableReadCache enabled and assert:
	// 1) Exact parity against unrouted oracle for all present & absent aux-KV queries.
	// 2) Absent aux-KV query opens ZERO .kv accessors (100% filtered by aux-kv-history-routing!).
	queries := []StateHistoryQuery{
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: common.SystemAccountAddress, Generation: 0, Domain: kvdomains.SystemDelegation, Key: delKeyA},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: common.SystemAccountAddress, Generation: 0, Domain: kvdomains.SystemDelegation, Key: delKeyB},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: common.SystemAccountAddress, Generation: 0, Domain: kvdomains.SystemDelegation, Key: delKeyAbsent},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: senderA, Generation: 0, Domain: kvdomains.AccountFrozenV2Aux, Key: energyCode[:]},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: absentSender, Generation: 0, Domain: kvdomains.AccountResourceAux, Key: acctResA},
	}

	routedMgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer routedMgr.Close()
	immCache := routedMgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())

	// First check strictly absent keys: AccessorMisses must remain 0!
	absentQueries := []StateHistoryQuery{queries[2], queries[4]}
	gotAbsent, err := routedMgr.FirstStateDomainChangesContext(ctx, 1, totalSegs, absentQueries)
	if err != nil {
		t.Fatal(err)
	}
	for i, c := range gotAbsent {
		if c != nil {
			t.Fatalf("absent query %d unexpectedly matched %+v", i, c)
		}
	}
	statsAfterAbsent := immCache.Stats()
	if statsAfterAbsent.AccessorMisses != 0 {
		t.Fatalf("expected 0 .kv accessor opens for absent aux-kv keys, got %d", statsAfterAbsent.AccessorMisses)
	}
	if statsAfterAbsent.AuxKVOpenFDs == 0 || statsAfterAbsent.AuxKVMisses == 0 {
		t.Fatalf("expected aux-kv routing cache usage, got stats=%+v", statsAfterAbsent)
	}

	// Second call hits cached aux-kv FDs and leaf pages!
	if _, err := routedMgr.FirstStateDomainChangesContext(ctx, 1, totalSegs, absentQueries); err != nil {
		t.Fatal(err)
	}
	statsAfterSecond := immCache.Stats()
	if statsAfterSecond.AuxKVHits == 0 || statsAfterSecond.AuxKVPageHits == 0 {
		t.Fatalf("expected aux-kv cache hits on repeat query, got stats=%+v", statsAfterSecond)
	}

	// Full oracle parity across multiple starting heights.
	for _, from := range []uint64{1, 6, 13, 46, 69} {
		want, err := oracle.FirstStateDomainChangesContext(ctx, from, totalSegs, queries)
		if err != nil {
			t.Fatal(err)
		}
		got, err := routedMgr.FirstStateDomainChangesContext(ctx, from, totalSegs, queries)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("from=%d parity mismatch:\ngot =%+v\nwant=%+v", from, got, want)
		}
	}

	// Compact an interior slice [1..4] -> verify interior shard rebuild + retired
	// verification + retired routing file cleanup work end-to-end.
	compRes, err := CompactHistoryDomain(dir, SegmentDatasetStateDomainChange, CompactionConfig{
		MaxSteps:       4,
		DeleteObsolete: false,
	})
	if err != nil || !compRes.Merged {
		t.Fatalf("CompactHistoryDomain: res=%+v err=%v", compRes, err)
	}
	curAfterCompact, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	rebuiltRef, rebuilt, err := buildAuxKVHistoryRoutingWithPolicy(ctx, dir, curAfterCompact, 35, hashedRoutingIdleDictionaryKeys, policy, true)
	if err != nil || !rebuilt {
		t.Fatalf("interior rebuild after compaction: built=%v err=%v", rebuilt, err)
	}
	if _, err := NewAggregator(dir).Integrate(curAfterCompact.VisibleTxStart, curAfterCompact.VisibleTxEnd, []SegmentRef{rebuiltRef}); err != nil {
		t.Fatal(err)
	}
	mAfterRebuild, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	var retiredAux []SegmentRef
	for _, r := range mAfterRebuild.Retired {
		if r.Kind == SegmentAuxiliaryKVHistoryRouting {
			retiredAux = append(retiredAux, r)
		}
	}
	if len(retiredAux) == 0 {
		t.Fatal("expected retired aux-kv shard after interior rebuild")
	}
	if err := VerifyActiveHistoryRoutingForRetiredContext(ctx, dir, mAfterRebuild, retiredAux); err != nil {
		t.Fatalf("VerifyActiveHistoryRoutingForRetiredContext failed: %v", err)
	}
	immCache.PruneToManifest(mAfterRebuild)

	// Verify tamper detection: flipping a byte in a data page must fail lookup.
	tamperRef := auxKVRoutingShards(mAfterRebuild)[0]
	tamperPath := filepath.Join(dir, tamperRef.Path)
	rawBytes, err := os.ReadFile(tamperPath)
	if err != nil {
		t.Fatal(err)
	}
	rawBytes[len(rawBytes)-1] ^= 0xff
	if err := os.WriteFile(tamperPath, rawBytes, 0600); err != nil {
		t.Fatal(err)
	}
	if err := CheckAuxKVHistoryRouting(dir, tamperRef); err == nil {
		t.Fatal("expected tampered aux-kv routing file to fail CheckAuxKVHistoryRouting")
	}
}

func TestAuxKVRoutingHeapBudgetAndIdleSchedulerDetection(t *testing.T) {
	t.Cleanup(func() {
		ApplySnapshotHeapCacheBudgetForHeapLimit(0)
	})

	ApplySnapshotHeapCacheBudgetForHeapLimit(0)
	def := DefaultSnapshotHeapCacheBudget()
	if def.AuxKVRoutingMetadataBytes != auxKVRoutingSharedMetadataMaxBytes ||
		def.ImmutableReadCache.AuxKVRoutingPageBytes != DefaultImmutableAuxKVRoutingPageBytes {
		t.Fatalf("unexpected default aux-kv cache budget: %+v", def)
	}
	// 8 GiB limit must still preserve full production defaults unchanged.
	if got := ImmutableReadCacheConfigForHeapLimit(8 << 30); got != DefaultImmutableReadCacheConfig() {
		t.Fatalf("8 GiB limit unexpectedly scaled ImmutableReadCacheConfig: got=%+v", got)
	}

	for i := byte(1); i <= 3; i++ {
		var d [32]byte
		d[0] = i
		putSharedAuxKVRoutingMetadata(d, &auxKVRoutingMetadata{}, 6<<20)
	}
	if occ := CurrentSnapshotHeapCacheOccupancy(); occ.AuxKVRoutingBytes < 18<<20 {
		t.Fatalf("expected >= 18 MiB aux-kv routing resident, got %d", occ.AuxKVRoutingBytes)
	}
	// Shrinking to 1 GiB lowers aux-kv metadata budget to 8 MiB -> trims resident cache.
	ApplySnapshotHeapCacheBudgetForHeapLimit(1 << 30)
	if occ := CurrentSnapshotHeapCacheOccupancy(); occ.AuxKVRoutingBytes > 8<<20 {
		t.Fatalf("after 1 GiB shrink, aux-kv routing resident = %d, want <= 8 MiB", occ.AuxKVRoutingBytes)
	}

	// Idle routing detector must recognize aux-kv trailing/leading/interior gaps.
	fakeHash := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	now := time.Now()
	sysFuture := now.Add(time.Hour)
	mAuxGap := NewManifest(1, 10, []SegmentRef{
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 5, Size: 1, Checksum: fakeHash, Path: "history/h1.seg"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 6, ToTxNum: 10, Size: 1, Checksum: fakeHash, Path: "history/h2.seg"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentSmallSystemHistoryRouting, FromTxNum: 1, ToTxNum: 10, Size: 1, Checksum: fakeHash, Path: "history/small.route"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentMetadataHistoryRouting, FromTxNum: 1, ToTxNum: 10, Size: 1, Rows: metadataRoutingMaxShardSources, Checksum: fakeHash, Path: "history/meta.route"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccountHistoryRouting, FromTxNum: 1, ToTxNum: 10, Size: 1, Checksum: fakeHash, LookupRoot: fakeHash, Path: "history/acct.route"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting, FromTxNum: 1, ToTxNum: 10, Size: 1, Checksum: fakeHash, LookupRoot: fakeHash, Path: "history/stor.route"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAuxiliaryKVHistoryRouting, FromTxNum: 6, ToTxNum: 10, Size: 1, Checksum: fakeHash, LookupRoot: fakeHash, Path: "history/aux.route"},
	})
	if !hasPotentialIdleHistoryRouting(mAuxGap, now, sysFuture) {
		t.Fatal("expected hasPotentialIdleHistoryRouting to detect aux-kv leading gap")
	}
	// Closing the leading gap clears pending idle routing.
	for i := range mAuxGap.Segments {
		if mAuxGap.Segments[i].Kind == SegmentAuxiliaryKVHistoryRouting {
			mAuxGap.Segments[i].FromTxNum = 1
		}
	}
	if hasPotentialIdleHistoryRouting(mAuxGap, now, sysFuture) {
		t.Fatal("expected hasPotentialIdleHistoryRouting == false once all families cover [1..10]")
	}

	// Verify retired object helper & filename parser recognize aux-kv-routing.
	auxRef := SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentAuxiliaryKVHistoryRouting,
		FromTxNum: 1,
		ToTxNum:   10,
		Checksum:  fakeHash,
		Path:      "history/aux-kv-routing-1-10-0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef.route",
	}
	if !historyRoutingRetiredObject(auxRef) {
		t.Fatal("historyRoutingRetiredObject rejected valid aux-kv-routing ref")
	}
	if kind, ok := parseHistoryRoutingFilename(filepath.Base(auxRef.Path)); !ok || kind != SegmentAuxiliaryKVHistoryRouting {
		t.Fatalf("parseHistoryRoutingFilename = (%q, %v), want (%q, true)", kind, ok, SegmentAuxiliaryKVHistoryRouting)
	}
	if !historyRoutingMagicMatches(SegmentAuxiliaryKVHistoryRouting, auxKVRoutingMagicV2[:]) {
		t.Fatal("historyRoutingMagicMatches rejected valid GTAUXR02 magic")
	}
	if bytes.Equal(auxKVRoutingMagicV2[:], storageRoutingMagicV2[:]) {
		t.Fatal("aux-kv magic must differ from storage routing magic")
	}
}
