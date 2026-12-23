package snapshots

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func p5TestAccountAddr(id uint64) common.Address {
	var acct common.AccountID
	binary.BigEndian.PutUint64(acct[12:], id)
	return acct.Address(common.AddressPrefixMainnet)
}

func p5TestWriteHistorySegment(t *testing.T, dir string, tx uint64, changes ...*rawdb.StateDomainChange) []SegmentRef {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	blockHash := common.Hash{byte(tx >> 8), byte(tx)}
	if err := rawdb.WriteStateTxRange(db, tx, blockHash, tx, tx); err != nil {
		t.Fatal(err)
	}
	for i, c := range changes {
		row := *c
		row.BlockNum = tx
		row.BlockHash = blockHash
		row.TxNum = tx
		if row.Seq == 0 {
			row.Seq = uint64(i + 1)
		}
		if err := rawdb.WriteStateDomainChange(db, &row); err != nil {
			t.Fatal(err)
		}
	}
	refs, err := BuildStateDomainChangeHistorySegmentsFromDB(
		db,
		dir,
		tx,
		tx,
		fmt.Sprintf("history/state-domain-change-p5-%d.seg", tx),
	)
	if err != nil {
		t.Fatalf("build history segment tx=%d: %v", tx, err)
	}
	return refs
}

func TestP5AccountRoutingBucketMaskSkipsPrecedingBuckets(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	const numSources = 128 // 4 buckets of 32 sources (buckets 0, 1, 2, 3)

	bgAcct := p5TestAccountAddr(1)
	targetAcct := p5TestAccountAddr(9001)  // modified ONLY at source #120 (tx=121, bucket 3)
	targetGen := p5TestAccountAddr(9002)   // modified at source #65 (tx=66, bucket 2) and #120 (tx=121, bucket 3)
	absentAcct := p5TestAccountAddr(99999) // never modified

	var refs []SegmentRef
	for idx := 0; idx < numSources; idx++ {
		tx := uint64(idx + 1)
		changes := []*rawdb.StateDomainChange{
			{
				FlatDomain: rawdb.StateFlatDomainAccountLatest,
				Owner:      bgAcct,
				PrevExists: true,
				Prev:       []byte(fmt.Sprintf("bg-%d", tx)),
			},
		}
		if idx == 65 {
			changes = append(changes, &rawdb.StateDomainChange{
				FlatDomain: rawdb.StateFlatDomainKVGeneration,
				Owner:      targetGen,
				PrevExists: true,
				Prev:       binary.BigEndian.AppendUint64(nil, tx),
			})
		}
		if idx == 120 {
			changes = append(changes,
				&rawdb.StateDomainChange{
					FlatDomain: rawdb.StateFlatDomainAccountLatest,
					Owner:      targetAcct,
					PrevExists: true,
					Prev:       []byte("target-at-121"),
				},
				&rawdb.StateDomainChange{
					FlatDomain: rawdb.StateFlatDomainKVGeneration,
					Owner:      targetGen,
					PrevExists: true,
					Prev:       binary.BigEndian.AppendUint64(nil, tx),
				},
			)
		}
		refs = append(refs, p5TestWriteHistorySegment(t, dir, tx, changes...)...)
	}
	original := NewManifest(1, numSources, refs)
	if err := PublishManifest(dir, original); err != nil {
		t.Fatal(err)
	}
	sources, err := collectAccountRoutingSources(ctx, manifestLookupView(original))
	if err != nil {
		t.Fatal(err)
	}

	// Sequential and 4-worker parallel compact V3 builds must be bit-identical.
	budget := accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys}
	seqRef, seqBuilt, err := buildAccountHistoryRoutingShard(ctx, dir, sources, 0, ^uint64(0), numSources, nil, budget, 1)
	if err != nil || !seqBuilt {
		t.Fatalf("seq build: built=%v err=%v", seqBuilt, err)
	}
	parRef, parBuilt, err := buildAccountHistoryRoutingShard(ctx, dir, sources, 0, ^uint64(0), numSources, nil, budget, accountRoutingIdleWorkers)
	if err != nil || !parBuilt {
		t.Fatalf("par build: built=%v err=%v", parBuilt, err)
	}
	if seqRef != parRef {
		t.Fatalf("v3 parallel vs sequential mismatch:\nseq=%+v\npar=%+v", seqRef, parRef)
	}

	routedManifest, err := NewAggregator(dir).Integrate(1, numSources, []SegmentRef{parRef})
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckAccountHistoryRouting(dir, parRef); err != nil {
		t.Fatalf("CheckAccountHistoryRouting v3: %v", err)
	}

	// Verify compact v3 header and exact (bound, bucketMask) values via direct reader and ImmutableReadCache.
	direct, err := openAccountHistoryRouting(ctx, dir, parRef)
	if err != nil {
		t.Fatal(err)
	}
	defer direct.Close()
	if direct.metadata.header.version != accountRoutingVersionV3 || direct.metadata.compact == nil || direct.metadata.header.sources != numSources {
		t.Fatalf("header=%+v compact=%v, want v3 with %d sources", direct.metadata.header, direct.metadata.compact != nil, numSources)
	}

	targetKey := stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainAccountLatest, targetAcct, 0, 0, nil)
	genKey := stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVGeneration, targetGen, 0, 0, nil)
	absentKey := stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainAccountLatest, absentAcct, 0, 0, nil)

	bound, mask, found, err := direct.lookup(ctx, targetKey)
	if err != nil || !found || bound != 121 || mask != (uint64(1)<<3) {
		t.Fatalf("direct target lookup = (%d, %#x, %v, %v), want (121, 0x8, true, nil)", bound, mask, found, err)
	}
	bound, mask, found, err = direct.lookup(ctx, genKey)
	if err != nil || !found || bound != 121 || mask != ((uint64(1)<<2)|(uint64(1)<<3)) {
		t.Fatalf("direct gen lookup = (%d, %#x, %v, %v), want (121, 0xc, true, nil)", bound, mask, found, err)
	}
	bound, mask, found, err = direct.lookup(ctx, absentKey)
	if err != nil || found || bound != 0 || mask != 0 {
		t.Fatalf("direct absent lookup = (%d, %#x, %v, %v), want (0, 0, false, nil)", bound, mask, found, err)
	}

	// Verify both accountHistoryRoutingSet.canSkip and accountShardScanCursor.canSkip
	// skip ALL 96 preceding sources in buckets 0, 1, 2 (indices 0..95) AND all 7
	// trailing sources past bound=121 (indices 121..127), probing ONLY bucket 3
	// up to tx=121 (indices 96..120 = 25 sources).
	set, err := openAccountHistoryRoutingSet(ctx, dir, routedManifest, 1, numSources, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer set.Close()
	cursor := set.newScanCursor(targetKey, true)
	skippedBeforeBucket3 := 0
	probedInBucket3 := 0
	skippedAfterBound := 0
	for idx, s := range sources {
		skipSet, err := set.canSkip(ctx, s.history, s.pairID, 1, targetKey)
		if err != nil {
			t.Fatalf("set.canSkip idx=%d: %v", idx, err)
		}
		skipCur, err := cursor.canSkip(ctx, s.history, s.pairID, 1)
		if err != nil {
			t.Fatalf("cursor.canSkip idx=%d: %v", idx, err)
		}
		if skipSet != skipCur {
			t.Fatalf("idx=%d set.canSkip=%v != cursor.canSkip=%v", idx, skipSet, skipCur)
		}
		switch {
		case idx < 96:
			if !skipSet {
				t.Fatalf("source #%d (bucket %d) was NOT skipped by bucketMask", idx, idx/accountRoutingBucketSources)
			}
			skippedBeforeBucket3++
		case idx <= 120:
			if skipSet {
				t.Fatalf("source #%d (bucket 3, tx=%d) was falsely skipped", idx, s.history.ToTxNum)
			}
			probedInBucket3++
		default:
			if !skipSet {
				t.Fatalf("source #%d (tx=%d > bound=121) was NOT skipped", idx, s.history.FromTxNum)
			}
			skippedAfterBound++
		}
	}
	if skippedBeforeBucket3 != 96 || probedInBucket3 != 25 || skippedAfterBound != 7 {
		t.Fatalf("skip counts = (%d, %d, %d), want (96, 25, 7)", skippedBeforeBucket3, probedInBucket3, skippedAfterBound)
	}

	// Verify oracle parity across many start txNums via both uncached and ImmutableReadCache.
	oracle, err := OpenPinnedManager(dir, original)
	if err != nil {
		t.Fatal(err)
	}
	uncached, err := OpenPinnedManager(dir, routedManifest)
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	cache := mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())

	queries := []StateHistoryQuery{
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: targetAcct},
		{FlatDomain: rawdb.StateFlatDomainKVGeneration, Owner: targetGen},
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: bgAcct},
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: absentAcct},
	}
	for _, from := range []uint64{1, 32, 33, 64, 66, 67, 96, 97, 120, 121, 122, 128} {
		want, err := oracle.FirstStateDomainChangesContext(ctx, from, numSources, queries)
		if err != nil {
			t.Fatalf("oracle from=%d: %v", from, err)
		}
		gotUncached, err := uncached.FirstStateDomainChangesContext(ctx, from, numSources, queries)
		if err != nil || !reflect.DeepEqual(gotUncached, want) {
			t.Fatalf("uncached mismatch from=%d err=%v", from, err)
		}
		gotCached, err := mgr.FirstStateDomainChangesContext(ctx, from, numSources, queries)
		if err != nil || !reflect.DeepEqual(gotCached, want) {
			t.Fatalf("cached mismatch from=%d err=%v", from, err)
		}
	}

	// Prove physically that buckets 0..2 (.kv and .seg files for sources 0..95)
	// are NEVER touched when querying targetAcct from tx=1!
	for idx := 0; idx < 96; idx++ {
		s := sources[idx]
		for _, rel := range []string{s.history.Path, s.accessor.Path} {
			if err := os.Rename(filepath.Join(dir, rel), filepath.Join(dir, rel+".hidden")); err != nil {
				t.Fatal(err)
			}
			cache.EvictPath(rel)
		}
	}
	t.Cleanup(func() {
		for idx := 0; idx < 96; idx++ {
			s := sources[idx]
			for _, rel := range []string{s.history.Path, s.accessor.Path} {
				_ = os.Rename(filepath.Join(dir, rel+".hidden"), filepath.Join(dir, rel))
			}
		}
	})
	gotSkipped, err := mgr.FirstStateDomainChangesContext(ctx, 1, numSources, []StateHistoryQuery{
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: targetAcct},
	})
	if err != nil || len(gotSkipped) != 1 || gotSkipped[0] == nil || gotSkipped[0].TxNum != 121 || string(gotSkipped[0].Prev) != "target-at-121" {
		t.Fatalf("query with buckets 0..2 hidden failed: got=%+v err=%v", gotSkipped, err)
	}
}

func TestP5AccountRoutingIncrementalAppendAndCompactionRebuild(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	const numSources = 96 // 3 buckets of 32

	acctA := p5TestAccountAddr(501) // only source #5 (tx=6, bucket 0)
	acctB := p5TestAccountAddr(502) // source #40 (tx=41, bucket 1) and source #80 (tx=81, bucket 2)
	acctC := p5TestAccountAddr(503) // only source #75 (tx=76, bucket 2)

	var refs []SegmentRef
	for idx := 0; idx < numSources; idx++ {
		tx := uint64(idx + 1)
		changes := []*rawdb.StateDomainChange{
			{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: p5TestAccountAddr(2000 + tx), PrevExists: true, Prev: []byte("bg")},
		}
		if idx == 5 {
			changes = append(changes, &rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctA, PrevExists: true, Prev: []byte("a-6")})
		}
		if idx == 40 || idx == 80 {
			changes = append(changes, &rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctB, PrevExists: true, Prev: []byte(fmt.Sprintf("b-%d", tx))})
		}
		if idx == 75 {
			changes = append(changes, &rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctC, PrevExists: true, Prev: []byte("c-76")})
		}
		refs = append(refs, p5TestWriteHistorySegment(t, dir, tx, changes...)...)
	}
	original := NewManifest(1, numSources, refs)
	if err := PublishManifest(dir, original); err != nil {
		t.Fatal(err)
	}
	sources, err := collectAccountRoutingSources(ctx, manifestLookupView(original))
	if err != nil {
		t.Fatal(err)
	}
	budget := accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys}

	// Phase 1: build compact v3 shard covering sources 0..63 (buckets 0 & 1).
	ref64, built, err := buildAccountHistoryRoutingShard(ctx, dir, sources, 1, 64, 64, nil, budget, accountRoutingIdleWorkers)
	if err != nil || !built {
		t.Fatalf("phase1 build: built=%v err=%v", built, err)
	}
	r64, err := openAccountHistoryRouting(ctx, dir, ref64)
	if err != nil {
		t.Fatal(err)
	}
	keyA := stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainAccountLatest, acctA, 0, 0, nil)
	keyB := stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainAccountLatest, acctB, 0, 0, nil)
	keyC := stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainAccountLatest, acctC, 0, 0, nil)

	if b, m, ok, err := r64.lookup(ctx, keyA); err != nil || !ok || b != 6 || m != (1<<0) {
		t.Fatalf("phase1 A = (%d, %#x, %v, %v)", b, m, ok, err)
	}
	if b, m, ok, err := r64.lookup(ctx, keyB); err != nil || !ok || b != 41 || m != (1<<1) {
		t.Fatalf("phase1 B = (%d, %#x, %v, %v)", b, m, ok, err)
	}
	if _, _, ok, err := r64.lookup(ctx, keyC); err != nil || ok {
		t.Fatalf("phase1 C expected absent, got ok=%v err=%v", ok, err)
	}

	// Phase 2: incrementally append sources 64..95 (bucket 2) to compact v3 reader r64.
	ref96, built, err := buildAccountHistoryRoutingShard(ctx, dir, sources, 1, 96, 32, r64, budget, accountRoutingIdleWorkers)
	_ = r64.Close()
	if err != nil || !built {
		t.Fatalf("phase2 incremental append: built=%v err=%v", built, err)
	}
	// Must be bit-identical to a fresh from-scratch build over 1..96!
	fresh96, built, err := buildAccountHistoryRoutingShard(ctx, dir, sources, 1, 96, 96, nil, budget, accountRoutingIdleWorkers)
	if err != nil || !built {
		t.Fatalf("fresh96 build: built=%v err=%v", built, err)
	}
	if ref96 != fresh96 {
		t.Fatalf("incremental v3 append differs from fresh build:\nappend=%+v\nfresh =%+v", ref96, fresh96)
	}

	m, err := NewAggregator(dir).Integrate(1, numSources, []SegmentRef{ref96})
	if err != nil {
		t.Fatal(err)
	}
	r96, err := openAccountHistoryRouting(ctx, dir, ref96)
	if err != nil {
		t.Fatal(err)
	}
	if b, mask, ok, err := r96.lookup(ctx, keyA); err != nil || !ok || b != 6 || mask != (1<<0) {
		t.Fatalf("phase2 A = (%d, %#x, %v, %v)", b, mask, ok, err)
	}
	if b, mask, ok, err := r96.lookup(ctx, keyB); err != nil || !ok || b != 81 || mask != ((1<<1)|(1<<2)) {
		t.Fatalf("phase2 B = (%d, %#x, %v, %v)", b, mask, ok, err)
	}
	if b, mask, ok, err := r96.lookup(ctx, keyC); err != nil || !ok || b != 76 || mask != (1<<2) {
		t.Fatalf("phase2 C = (%d, %#x, %v, %v)", b, mask, ok, err)
	}
	_ = r96.Close()
	if err := CheckAccountHistoryRouting(dir, ref96); err != nil {
		t.Fatalf("CheckAccountHistoryRouting phase2: %v", err)
	}

	// Phase 3: Stage-2 compaction merges segments inside [1..96], shifting source
	// indices. Rebuilding must detect prefix break and rebuild cleanly as v3 with
	// exact updated bucket masks.
	compactRes, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{
		MinSteps: 2,
		MaxSteps: 2,
	})
	if err != nil || !compactRes.Merged {
		t.Fatalf("Stage-2 compact inside shard: merged=%v err=%v", compactRes.Merged, err)
	}
	mCompacted, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	rebuiltRef, built, err := buildAccountHistoryRoutingWithPolicy(ctx, dir, mCompacted, accountRoutingIdleMaxNewSources, budget, defaultAccountRoutingShardPolicy(), true)
	if err != nil || !built {
		t.Fatalf("post-compaction v3 rebuild: built=%v err=%v", built, err)
	}
	mRebuilt, err := NewAggregator(dir).Integrate(1, numSources, []SegmentRef{rebuiltRef})
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckAccountHistoryRouting(dir, rebuiltRef); err != nil {
		t.Fatalf("CheckAccountHistoryRouting after compaction rebuild: %v", err)
	}
	rRebuilt, err := openAccountHistoryRouting(ctx, dir, rebuiltRef)
	if err != nil {
		t.Fatal(err)
	}
	if rRebuilt.metadata.header.version != accountRoutingVersionV3 || rRebuilt.metadata.compact == nil || rRebuilt.metadata.header.sources >= numSources {
		t.Fatalf("expected compacted v3 shard with < %d sources, got %+v", numSources, rRebuilt.metadata.header)
	}
	_ = rRebuilt.Close()

	// Verify query parity after compaction rebuild against original oracle.
	oracle, err := OpenPinnedManager(dir, original)
	if err != nil {
		t.Fatal(err)
	}
	routed, err := OpenPinnedManager(dir, mRebuilt)
	if err != nil {
		t.Fatal(err)
	}
	queries := []StateHistoryQuery{
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctA},
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctB},
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctC},
	}
	for _, from := range []uint64{1, 6, 7, 41, 42, 76, 81, 82} {
		want, err := oracle.FirstStateDomainChangesContext(ctx, from, numSources, queries)
		if err != nil {
			t.Fatal(err)
		}
		got, err := routed.FirstStateDomainChangesContext(ctx, from, numSources, queries)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("post-compaction parity mismatch from=%d err=%v", from, err)
		}
	}
	_ = m
}

func TestLegacyUncompressedRoutingFailsClosed(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
		t.Fatal(err)
	}
	writeStub := func(name string, magic [8]byte) SegmentRef {
		buf := make([]byte, 64)
		copy(buf[:8], magic[:])
		rel := filepath.Join("history", name)
		if err := os.WriteFile(filepath.Join(dir, rel), buf, 0o600); err != nil {
			t.Fatal(err)
		}
		return SegmentRef{
			Dataset:    SegmentDatasetStateDomainChange,
			FromTxNum:  1,
			ToTxNum:    1,
			Size:       64,
			Path:       rel,
			Checksum:   checksumBytes(buf),
			LookupRoot: checksumBytes(buf),
		}
	}
	for _, tc := range []struct {
		name  string
		magic [8]byte
		open  func(SegmentRef) error
	}{
		{"account-v1", accountRoutingMagic, func(r SegmentRef) error {
			r.Kind = SegmentAccountHistoryRouting
			rd, err := openAccountHistoryRouting(ctx, dir, r)
			if rd != nil {
				_ = rd.Close()
			}
			return err
		}},
		{"account-v2", accountRoutingMagicV2, func(r SegmentRef) error {
			r.Kind = SegmentAccountHistoryRouting
			rd, err := openAccountHistoryRouting(ctx, dir, r)
			if rd != nil {
				_ = rd.Close()
			}
			return err
		}},
		{"storage-v1", storageRoutingMagic, func(r SegmentRef) error {
			r.Kind = SegmentStorageHistoryRouting
			rd, err := storageHistoryRoutingFamily.open(ctx, dir, r)
			if rd != nil {
				_ = rd.Close()
			}
			return err
		}},
		{"aux-kv-v1", auxKVRoutingMagic, func(r SegmentRef) error {
			r.Kind = SegmentAuxiliaryKVHistoryRouting
			rd, err := auxKVHistoryRoutingFamily.open(ctx, dir, r)
			if rd != nil {
				_ = rd.Close()
			}
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ref := writeStub(tc.name+".route", tc.magic)
			err := tc.open(ref)
			if err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
				t.Fatalf("%s: err=%v, want fail-closed error mentioning archive/pre-v1-legacy-cleanup", tc.name, err)
			}
		})
	}
}
