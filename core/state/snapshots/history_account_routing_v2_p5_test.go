package snapshots

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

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

// buildTestAccountRoutingV1Shard builds a cryptographically valid legacy v1
// (GTACRT01, 29B records) account-history-routing shard covering window
// [windowMin, windowMax] for backward-compatibility and upgrade tests.
func buildTestAccountRoutingV1Shard(
	t *testing.T,
	dir string,
	sources []accountRoutingHistorySource,
	windowMin, windowMax uint64,
) SegmentRef {
	t.Helper()
	ctx := context.Background()
	bounds := make(map[[accountRoutingKeyBytes]byte]uint64)
	var ids [][32]byte
	from, to := ^uint64(0), uint64(0)
	for _, s := range sources {
		if s.history.FromTxNum < windowMin || s.history.ToTxNum > windowMax {
			continue
		}
		if err := iterateHistoryRoutingSourceKeysForRanges(ctx, dir, s, accountHistoryRoutingKeyRanges, func(key []byte) error {
			if !accountRoutingKey(key) {
				return nil
			}
			var k [accountRoutingKeyBytes]byte
			copy(k[:], key)
			if prev, ok := bounds[k]; !ok || s.history.ToTxNum > prev {
				bounds[k] = s.history.ToTxNum
			}
			return nil
		}); err != nil {
			t.Fatalf("v1 scan source [%d..%d]: %v", s.history.FromTxNum, s.history.ToTxNum, err)
		}
		ids = append(ids, s.pairID)
		from = min(from, s.history.FromTxNum)
		to = max(to, s.history.ToTxNum)
	}
	if len(ids) == 0 {
		t.Fatalf("v1 fixture has no sources in [%d..%d]", windowMin, windowMax)
	}
	keys := make([][accountRoutingKeyBytes]byte, 0, len(bounds))
	for k := range bounds {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i][:], keys[j][:]) < 0 })

	var dataBuf, dirBuf bytes.Buffer
	dataW := bufio.NewWriter(&dataBuf)
	dirW := bufio.NewWriter(&dirBuf)
	var page, dirPage [accountRoutingPageBytes]byte
	var rows, pages, dirPages uint64
	dirEntries := 0
	var roots []byte

	flushDir := func() {
		if _, err := dirW.Write(dirPage[:]); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(dirPage[:])
		roots = append(roots, dirPage[:21]...)
		roots = append(roots, sum[:]...)
		dirPages++
		dirEntries = 0
		clear(dirPage[:])
	}
	flushPage := func() {
		if _, err := dataW.Write(page[:]); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(page[:])
		off := dirEntries * accountRoutingDirectoryEntryBytes
		copy(dirPage[off:off+21], page[:21])
		copy(dirPage[off+21:off+53], sum[:])
		dirEntries++
		pages++
		clear(page[:])
		if dirEntries == accountRoutingDirectoryEntries {
			flushDir()
		}
	}
	for _, k := range keys {
		pos := (rows % accountRoutingPageRecords) * accountRoutingRecordBytes
		copy(page[pos:pos+21], k[:])
		binary.BigEndian.PutUint64(page[pos+21:pos+29], bounds[k])
		rows++
		if rows%accountRoutingPageRecords == 0 {
			flushPage()
		}
	}
	if rows%accountRoutingPageRecords != 0 {
		flushPage()
	}
	if dirEntries > 0 {
		flushDir()
	}
	if err := dataW.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := dirW.Flush(); err != nil {
		t.Fatal(err)
	}

	h := accountRoutingHeader{
		version:     accountRoutingVersionV1,
		sources:     uint32(len(ids)),
		rows:        rows,
		pages:       pages,
		directories: dirPages,
		from:        from,
		to:          to,
	}
	metadata := make([]byte, accountRoutingHeaderBytes)
	copy(metadata, accountRoutingMagic[:])
	binary.BigEndian.PutUint32(metadata[8:], 1)
	binary.BigEndian.PutUint32(metadata[12:], h.sources)
	binary.BigEndian.PutUint64(metadata[16:], h.rows)
	binary.BigEndian.PutUint64(metadata[24:], h.pages)
	binary.BigEndian.PutUint64(metadata[32:], h.directories)
	binary.BigEndian.PutUint64(metadata[40:], h.from)
	binary.BigEndian.PutUint64(metadata[48:], h.to)
	for _, id := range ids {
		metadata = append(metadata, id[:]...)
	}
	metadata = append(metadata, roots...)
	root := sha256.Sum256(metadata)

	fileBytes := append(metadata, dirBuf.Bytes()...)
	fileBytes = append(fileBytes, dataBuf.Bytes()...)
	sum := sha256.Sum256(fileBytes)
	ref := SegmentRef{
		Dataset:    SegmentDatasetStateDomainChange,
		Kind:       SegmentAccountHistoryRouting,
		Rows:       h.rows,
		FromTxNum:  from,
		ToTxNum:    to,
		Size:       uint64(len(fileBytes)),
		Checksum:   fmt.Sprintf("sha256:%x", sum),
		LookupRoot: fmt.Sprintf("sha256:%x", root),
		Path:       fmt.Sprintf("history/account-routing-%d-%d-%x.route", from, to, sum),
	}
	if err := os.MkdirAll(filepath.Join(dir, "history"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ref.Path), fileBytes, 0600); err != nil {
		t.Fatal(err)
	}
	return ref
}

func TestP5AccountRoutingV2BucketMaskSkipsPrecedingBuckets(t *testing.T) {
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

	// Sequential and 4-worker parallel v2 builds must be bit-identical.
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
		t.Fatalf("v2 parallel vs sequential mismatch:\nseq=%+v\npar=%+v", seqRef, parRef)
	}

	routedManifest, err := NewAggregator(dir).Integrate(1, numSources, []SegmentRef{parRef})
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckAccountHistoryRouting(dir, parRef); err != nil {
		t.Fatalf("CheckAccountHistoryRouting v2: %v", err)
	}

	// Verify v2 header and exact (bound, bucketMask) values via direct reader and ImmutableReadCache.
	direct, err := openAccountHistoryRouting(ctx, dir, parRef)
	if err != nil {
		t.Fatal(err)
	}
	defer direct.Close()
	if direct.metadata.header.version != accountRoutingVersionV2 || direct.metadata.header.sources != numSources {
		t.Fatalf("header=%+v, want v2 with %d sources", direct.metadata.header, numSources)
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

func TestP5AccountRoutingV1BackwardCompatibility(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	const numSources = 40

	acctA := p5TestAccountAddr(10)
	acctB := p5TestAccountAddr(20)
	absent := p5TestAccountAddr(30)

	var refs []SegmentRef
	for tx := uint64(1); tx <= numSources; tx++ {
		changes := []*rawdb.StateDomainChange{
			{
				FlatDomain: rawdb.StateFlatDomainAccountLatest,
				Owner:      acctA,
				PrevExists: true,
				Prev:       []byte(fmt.Sprintf("a-%d", tx)),
			},
		}
		if tx == 37 {
			changes = append(changes, &rawdb.StateDomainChange{
				FlatDomain: rawdb.StateFlatDomainAccountLatest,
				Owner:      acctB,
				PrevExists: true,
				Prev:       []byte("b-37"),
			})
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

	v1Ref := buildTestAccountRoutingV1Shard(t, dir, sources, 1, numSources)
	v1Manifest, err := NewAggregator(dir).Integrate(1, numSources, []SegmentRef{v1Ref})
	if err != nil {
		t.Fatal(err)
	}

	// Verify direct v1 reader, ImmutableReadCache v1 reader, and strict verification.
	r, err := openAccountHistoryRouting(ctx, dir, v1Ref)
	if err != nil {
		t.Fatalf("open v1 shard: %v", err)
	}
	defer r.Close()
	if r.metadata.header.version != accountRoutingVersionV1 ||
		r.metadata.header.recordBytes() != accountRoutingRecordBytes ||
		r.metadata.header.pageRecords() != accountRoutingPageRecords {
		t.Fatalf("unexpected v1 header: %+v", r.metadata.header)
	}
	keyB := stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainAccountLatest, acctB, 0, 0, nil)
	keyAbsent := stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainAccountLatest, absent, 0, 0, nil)
	bound, mask, found, err := r.lookup(ctx, keyB)
	if err != nil || !found || bound != 37 || mask != ^uint64(0) {
		t.Fatalf("v1 direct lookup = (%d, %#x, %v, %v), want (37, ^0, true, nil)", bound, mask, found, err)
	}
	if _, _, found, err := r.lookup(ctx, keyAbsent); err != nil || found {
		t.Fatalf("v1 direct absent lookup = (found=%v, err=%v)", found, err)
	}

	cache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
	defer cache.Close()
	borrowed, err := cache.acquireAccountRouting(ctx, dir, v1Ref)
	if err != nil {
		t.Fatalf("cache acquire v1: %v", err)
	}
	cBound, cMask, cFound, err := borrowed.lookup(ctx, keyB)
	_ = borrowed.Close()
	if err != nil || !cFound || cBound != 37 || cMask != ^uint64(0) {
		t.Fatalf("v1 cached lookup = (%d, %#x, %v, %v), want (37, ^0, true, nil)", cBound, cMask, cFound, err)
	}

	if err := CheckAccountHistoryRouting(dir, v1Ref); err != nil {
		t.Fatalf("CheckAccountHistoryRouting v1: %v", err)
	}

	// Build a v2 shard in a separate comparison manifest and assert 100% query parity
	// between oracle, v1, and v2 across uncached and cached managers.
	oracle, err := OpenPinnedManager(dir, original)
	if err != nil {
		t.Fatal(err)
	}
	v1Mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer v1Mgr.Close()
	v1Mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())

	v2Ref, built, err := buildAccountHistoryRoutingShard(ctx, dir, sources, 1, numSources, numSources, nil, accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys}, 1)
	if err != nil || !built {
		t.Fatalf("build v2 comparison shard: built=%v err=%v", built, err)
	}
	v2Manifest := cloneManifest(original)
	v2Manifest.Segments = append(v2Manifest.Segments, v2Ref)
	v2Pinned, err := OpenPinnedManager(dir, v2Manifest)
	if err != nil {
		t.Fatal(err)
	}

	queries := []StateHistoryQuery{
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctA},
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctB},
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: absent},
	}
	for _, from := range []uint64{1, 10, 36, 37, 38, 40} {
		want, err := oracle.FirstStateDomainChangesContext(ctx, from, numSources, queries)
		if err != nil {
			t.Fatal(err)
		}
		gotV1, err := v1Mgr.FirstStateDomainChangesContext(ctx, from, numSources, queries)
		if err != nil || !reflect.DeepEqual(gotV1, want) {
			t.Fatalf("v1 parity mismatch at from=%d: err=%v", from, err)
		}
		gotV2, err := v2Pinned.FirstStateDomainChangesContext(ctx, from, numSources, queries)
		if err != nil || !reflect.DeepEqual(gotV2, want) {
			t.Fatalf("v2 parity mismatch at from=%d: err=%v", from, err)
		}
	}

	// Legacy v1 metadata with > 2048 sources (e.g. 2100) must decode cleanly without
	// uint16 overflow and never false-skip via bucketMask.
	const legacySources = 2100
	legacyHeader := accountRoutingHeader{version: accountRoutingVersionV1, sources: legacySources, rows: 0, pages: 0, directories: 0, from: 1, to: legacySources}
	legacyMetaRaw := make([]byte, legacyHeader.metadataBytes())
	copy(legacyMetaRaw, accountRoutingMagic[:])
	binary.BigEndian.PutUint32(legacyMetaRaw[8:], 1)
	binary.BigEndian.PutUint32(legacyMetaRaw[12:], legacySources)
	binary.BigEndian.PutUint64(legacyMetaRaw[40:], 1)
	binary.BigEndian.PutUint64(legacyMetaRaw[48:], legacySources)
	var lastLegacyID [32]byte
	for i := uint32(0); i < legacySources; i++ {
		var id [32]byte
		binary.BigEndian.PutUint32(id[28:], i+1)
		copy(legacyMetaRaw[accountRoutingHeaderBytes+int(i)*32:], id[:])
		lastLegacyID = id
	}
	legacyMeta, err := decodeAccountRoutingMetadata(legacyMetaRaw, legacyHeader)
	if err != nil {
		t.Fatalf("decode legacy v1 >2048 sources metadata: %v", err)
	}
	if idx, ok := legacyMeta.covered[lastLegacyID]; !ok || idx != legacySources-1 {
		t.Fatalf("legacy source index = (%d, %v), want (%d, true)", idx, ok, legacySources-1)
	}
	_ = v1Manifest
}

func TestP5AccountRoutingMixedV1AndV2ManifestParity(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	const numSources = 160 // 4 shards of 40 sources each: v1, v2, v1, v2

	acctS0 := p5TestAccountAddr(100)  // hit in shard 0 (v1) at tx=15
	acctS1 := p5TestAccountAddr(101)  // hit in shard 1 (v2, bucket 1!) at tx=78
	acctS2 := p5TestAccountAddr(102)  // hit in shard 2 (v1) at tx=115
	acctS3 := p5TestAccountAddr(103)  // hit in shard 3 (v2, bucket 1!) at tx=158
	acctAll := p5TestAccountAddr(104) // hit across multiple shards
	acctAbsent := p5TestAccountAddr(199)

	var refs []SegmentRef
	for tx := uint64(1); tx <= numSources; tx++ {
		changes := []*rawdb.StateDomainChange{
			{
				FlatDomain: rawdb.StateFlatDomainAccountLatest,
				Owner:      p5TestAccountAddr(1000 + tx),
				PrevExists: true,
				Prev:       []byte("bg"),
			},
		}
		if tx == 15 {
			changes = append(changes, &rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctS0, PrevExists: true, Prev: []byte("s0")})
		}
		if tx == 78 {
			changes = append(changes, &rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctS1, PrevExists: true, Prev: []byte("s1")})
		}
		if tx == 115 {
			changes = append(changes, &rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctS2, PrevExists: true, Prev: []byte("s2")})
		}
		if tx == 158 {
			changes = append(changes, &rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctS3, PrevExists: true, Prev: []byte("s3")})
		}
		if tx == 20 || tx == 75 || tx == 110 || tx == 155 {
			changes = append(changes, &rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctAll, PrevExists: true, Prev: []byte(fmt.Sprintf("all-%d", tx))})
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
	s0 := buildTestAccountRoutingV1Shard(t, dir, sources, 1, 40)
	s1, built1, err := buildAccountHistoryRoutingShard(ctx, dir, sources, 41, 80, 40, nil, budget, accountRoutingIdleWorkers)
	if err != nil || !built1 {
		t.Fatalf("build shard 1 v2: %v %v", built1, err)
	}
	s2 := buildTestAccountRoutingV1Shard(t, dir, sources, 81, 120)
	s3, built3, err := buildAccountHistoryRoutingShard(ctx, dir, sources, 121, 160, 40, nil, budget, accountRoutingIdleWorkers)
	if err != nil || !built3 {
		t.Fatalf("build shard 3 v2: %v %v", built3, err)
	}

	mixedManifest, err := NewAggregator(dir).Integrate(1, numSources, []SegmentRef{s0, s1, s2, s3})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyLoadedManifestFiles(dir, mixedManifest, VerifyManifestOptions{RequireChecksums: true, RequireRegistered: true}); err != nil {
		t.Fatalf("VerifyLoadedManifestFiles mixed v1+v2: %v", err)
	}

	oracle, err := OpenPinnedManager(dir, original)
	if err != nil {
		t.Fatal(err)
	}
	uncached, err := OpenPinnedManager(dir, mixedManifest)
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())

	queries := []StateHistoryQuery{
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctS0},
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctS1},
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctS2},
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctS3},
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctAll},
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctAbsent},
	}
	for _, from := range []uint64{1, 16, 41, 70, 79, 81, 116, 121, 150, 159} {
		want, err := oracle.FirstStateDomainChangesContext(ctx, from, numSources, queries)
		if err != nil {
			t.Fatal(err)
		}
		gotUncached, err := uncached.FirstStateDomainChangesContext(ctx, from, numSources, queries)
		if err != nil || !reflect.DeepEqual(gotUncached, want) {
			t.Fatalf("mixed uncached mismatch from=%d err=%v", from, err)
		}
		gotCached, err := mgr.FirstStateDomainChangesContext(ctx, from, numSources, queries)
		if err != nil || !reflect.DeepEqual(gotCached, want) {
			t.Fatalf("mixed cached mismatch from=%d err=%v", from, err)
		}
	}
}

func TestP5AccountRoutingV2IncrementalAppendAndCompactionRebuild(t *testing.T) {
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

	// Phase 1: build v2 shard covering sources 0..63 (buckets 0 & 1).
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

	// Phase 2: incrementally append sources 64..95 (bucket 2) to v2 reader r64.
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
		t.Fatalf("incremental v2 append differs from fresh build:\nappend=%+v\nfresh =%+v", ref96, fresh96)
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
	// indices. Rebuilding must detect prefix break and rebuild cleanly as v2 with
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
		t.Fatalf("post-compaction v2 rebuild: built=%v err=%v", built, err)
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
	if rRebuilt.metadata.header.version != accountRoutingVersionV2 || rRebuilt.metadata.header.sources >= numSources {
		t.Fatalf("expected compacted v2 shard with < %d sources, got %+v", numSources, rRebuilt.metadata.header)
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

func TestP5AccountRoutingNewestFirstV1ToV2Upgrade(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	clearVerifiedAccountRoutingV2Cache()
	t.Cleanup(clearVerifiedAccountRoutingV2Cache)

	const initialSources = 96 // 3 legacy v1 shards: [1..32], [33..64], [65..96]
	var refs []SegmentRef
	for tx := uint64(1); tx <= initialSources; tx++ {
		refs = append(refs, p5TestWriteHistorySegment(t, dir, tx, &rawdb.StateDomainChange{
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      p5TestAccountAddr(3000 + tx),
			PrevExists: true,
			Prev:       []byte(fmt.Sprintf("v-%d", tx)),
		})...)
	}
	m := NewManifest(1, initialSources, refs)
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	sources, err := collectAccountRoutingSources(ctx, manifestLookupView(m))
	if err != nil {
		t.Fatal(err)
	}
	v1Shard0 := buildTestAccountRoutingV1Shard(t, dir, sources, 1, 32)
	v1Shard1 := buildTestAccountRoutingV1Shard(t, dir, sources, 33, 64)
	v1Shard2 := buildTestAccountRoutingV1Shard(t, dir, sources, 65, 96)
	m, err = NewAggregator(dir).Integrate(1, initialSources, []SegmentRef{v1Shard0, v1Shard1, v1Shard2})
	if err != nil {
		t.Fatal(err)
	}

	assertVersions := func(want ...uint8) []SegmentRef {
		t.Helper()
		cur, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		shards := accountRoutingShards(cur)
		if len(shards) != len(want) {
			t.Fatalf("shard count = %d, want %d", len(shards), len(want))
		}
		for i, shard := range shards {
			ver, err := accountRoutingShardVersion(ctx, dir, shard)
			if err != nil {
				t.Fatalf("shard %d version: %v", i, err)
			}
			if ver != want[i] {
				t.Fatalf("shard %d [%d..%d] version = %d, want %d", i, shard.FromTxNum, shard.ToTxNum, ver, want[i])
			}
		}
		return shards
	}

	assertVersions(1, 1, 1)

	// 1. Busy sync MUST NOT upgrade v1 -> v2.
	if built, err := refreshAccountHistoryRoutingWithExpansionContext(ctx, dir, true, nil, defaultAccountRoutingRefreshLimits()); err != nil || built {
		t.Fatalf("busy refresh unexpectedly upgraded v1 shard: built=%v err=%v", built, err)
	}
	assertVersions(1, 1, 1)

	// 2. Non-idle small custom limits (< accountRoutingNewDictionaryKeys) MUST NOT upgrade.
	smallLimits := defaultAccountRoutingRefreshLimits()
	smallLimits.baseKeys = 100
	if built, err := refreshAccountHistoryRoutingWithExpansionContext(ctx, dir, false, nil, smallLimits); err != nil || built {
		t.Fatalf("small-budget refresh unexpectedly upgraded v1 shard: built=%v err=%v", built, err)
	}
	assertVersions(1, 1, 1)

	// 3. Priority 1 (new uncovered tail) MUST run before Priority 2 (v1->v2 upgrade)
	//    and MUST start a fresh v2 tail shard instead of rewriting v1 shard #2.
	tailRefs := p5TestWriteHistorySegment(t, dir, 97, &rawdb.StateDomainChange{
		FlatDomain: rawdb.StateFlatDomainAccountLatest,
		Owner:      p5TestAccountAddr(3097),
		PrevExists: true,
		Prev:       []byte("v-97"),
	})
	if _, err := NewAggregator(dir).Integrate(1, 97, tailRefs); err != nil {
		t.Fatal(err)
	}
	if built, err := refreshAccountHistoryRoutingWithExpansionContext(ctx, dir, false, nil, defaultAccountRoutingRefreshLimits()); err != nil || !built {
		t.Fatalf("idle Priority 1 tail build failed: built=%v err=%v", built, err)
	}
	shards := assertVersions(1, 1, 1, 2)
	if shards[3].FromTxNum != 97 || shards[3].ToTxNum != 97 {
		t.Fatalf("tail shard range = [%d..%d], want [97..97]", shards[3].FromTxNum, shards[3].ToTxNum)
	}

	// 4. Subsequent idle turns MUST upgrade remaining v1 shards strictly newest-first:
	//    turn 1 -> shard #2 [65..96], turn 2 -> shard #1 [33..64], turn 3 -> shard #0 [1..32].
	expectedOrder := [][4]uint8{
		{1, 1, 2, 2},
		{1, 2, 2, 2},
		{2, 2, 2, 2},
	}
	retiredWant := []SegmentRef{v1Shard2, v1Shard1, v1Shard0}
	for turn, want := range expectedOrder {
		built, err := refreshAccountHistoryRoutingWithExpansionContext(ctx, dir, false, nil, defaultAccountRoutingRefreshLimits())
		if err != nil || !built {
			t.Fatalf("idle upgrade turn %d: built=%v err=%v", turn, built, err)
		}
		assertVersions(want[0], want[1], want[2], want[3])
		cur, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		foundRetired := false
		for _, r := range cur.Retired {
			if r.Path == retiredWant[turn].Path {
				foundRetired = true
				break
			}
		}
		if !foundRetired {
			t.Fatalf("turn %d did not retire old v1 shard %s", turn, retiredWant[turn].Path)
		}
	}

	// 5. Once all shards are v2, idle refresh is a zero-work no-op.
	if built, err := refreshAccountHistoryRoutingWithExpansionContext(ctx, dir, false, nil, defaultAccountRoutingRefreshLimits()); err != nil || built {
		t.Fatalf("expected zero-work no-op after all shards upgraded to v2, got built=%v err=%v", built, err)
	}

	// 6. All v2 shards are cached in memory -> checking version requires ZERO filesystem syscalls.
	finalManifest, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	finalShards := accountRoutingShards(finalManifest)
	for _, shard := range finalShards {
		if err := CheckAccountHistoryRouting(dir, shard); err != nil {
			t.Fatalf("CheckAccountHistoryRouting upgraded shard [%d..%d]: %v", shard.FromTxNum, shard.ToTxNum, err)
		}
		if !isVerifiedAccountRoutingV2(shard.LookupRoot) {
			t.Fatalf("upgraded v2 shard %s not in v2 LookupRoot cache", shard.Path)
		}
		// Proves 0 syscalls: even with a bogus dir, cached v2 returns v2 without opening disk.
		ver, err := accountRoutingShardVersion(ctx, filepath.Join(dir, "does-not-exist"), shard)
		if err != nil || ver != accountRoutingVersionV2 {
			t.Fatalf("cached version check hit disk or failed: ver=%d err=%v", ver, err)
		}
	}

	// 7. Retired v1 shards and orphan v2 files are cleanly pruned by history_routing_retired.go.
	pruned, err := pruneRetiredHistoryRoutingContext(ctx, dir, retiredMetadataSweepCursor{})
	if err != nil || pruned.FilesDeleted != 3 {
		t.Fatalf("pruneRetiredHistoryRoutingContext retired v1 shards: %+v err=%v", pruned, err)
	}
	orphanV2Payload := append(append([]byte(nil), accountRoutingMagicV2[:]...), []byte("orphan-v2-route")...)
	orphanSum := sha256.Sum256(orphanV2Payload)
	orphanPath := filepath.Join(dir, "history", fmt.Sprintf("account-routing-1-32-%x.route", orphanSum))
	if err := os.WriteFile(orphanPath, orphanV2Payload, 0600); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(orphanPath, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	orphanRes, err := CleanupOrphanRoutingFiles(ctx, dir, 24*time.Hour)
	if err != nil || orphanRes.Files != 1 {
		t.Fatalf("CleanupOrphanRoutingFiles v2 orphan: %+v err=%v", orphanRes, err)
	}
	if _, err := os.Stat(orphanPath); !os.IsNotExist(err) {
		t.Fatalf("orphan v2 file still exists: err=%v", err)
	}
}

func TestP5AccountRoutingV2CorruptionDetection(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	const numSources = 40 // 2 buckets: bucket 0 (0..31), bucket 1 (32..39) -> validMask = 0x3

	targetAcct := p5TestAccountAddr(7001)
	var refs []SegmentRef
	for tx := uint64(1); tx <= numSources; tx++ {
		changes := []*rawdb.StateDomainChange{
			{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: p5TestAccountAddr(7100 + tx), PrevExists: true, Prev: []byte("bg")},
		}
		if tx == 1 || tx == 35 {
			changes = append(changes, &rawdb.StateDomainChange{
				FlatDomain: rawdb.StateFlatDomainAccountLatest,
				Owner:      targetAcct,
				PrevExists: true,
				Prev:       []byte(fmt.Sprintf("t-%d", tx)),
			})
		}
		refs = append(refs, p5TestWriteHistorySegment(t, dir, tx, changes...)...)
	}
	m := NewManifest(1, numSources, refs)
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	sources, err := collectAccountRoutingSources(ctx, manifestLookupView(m))
	if err != nil {
		t.Fatal(err)
	}
	baseRef, built, err := buildAccountHistoryRoutingShard(ctx, dir, sources, 1, numSources, numSources, nil, accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys}, 1)
	if err != nil || !built {
		t.Fatalf("build base v2 shard: %v %v", built, err)
	}
	baseBytes, err := os.ReadFile(filepath.Join(dir, baseRef.Path))
	if err != nil {
		t.Fatal(err)
	}
	h, err := decodeAccountRoutingHeader(baseBytes[:accountRoutingHeaderBytes], baseRef)
	if err != nil {
		t.Fatal(err)
	}
	keyTarget := stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainAccountLatest, targetAcct, 0, 0, nil)

	// Helper to re-seal page/dir/metadata SHA-256 hashes after mutating record #0
	// (targetAcct is the smallest account ID 7001 < 7101 so it is record 0 on page 0).
	writeMutated := func(name string, mutateRecord func(rec []byte)) SegmentRef {
		t.Helper()
		buf := append([]byte(nil), baseBytes...)
		dataOff := h.metadataBytes() + h.directories*accountRoutingPageBytes
		rec := buf[dataOff : dataOff+accountRoutingRecordBytesV2]
		if !bytes.Equal(rec[:21], keyTarget) {
			t.Fatalf("expected targetAcct at record 0")
		}
		mutateRecord(rec)
		pageSum := sha256.Sum256(buf[dataOff : dataOff+accountRoutingPageBytes])
		copy(buf[h.metadataBytes()+21:h.metadataBytes()+53], pageSum[:])
		dirSum := sha256.Sum256(buf[h.metadataBytes() : h.metadataBytes()+accountRoutingPageBytes])
		rootEntry := accountRoutingHeaderBytes + uint64(h.sources)*32
		copy(buf[rootEntry+21:rootEntry+53], dirSum[:])
		rootSum := sha256.Sum256(buf[:h.metadataBytes()])
		fileSum := sha256.Sum256(buf)
		ref := baseRef
		ref.LookupRoot = fmt.Sprintf("sha256:%x", rootSum)
		ref.Checksum = fmt.Sprintf("sha256:%x", fileSum)
		ref.Path = fmt.Sprintf("history/account-routing-%s-%x.route", name, fileSum[:8])
		if err := os.WriteFile(filepath.Join(dir, ref.Path), buf, 0600); err != nil {
			t.Fatal(err)
		}
		return ref
	}

	// Case 1: v2 record with bucketMask == 0 must be rejected with errAccountRoutingCorrupt
	// via BOTH direct reader and ImmutableReadCache.
	zeroMaskRef := writeMutated("zero-mask", func(rec []byte) {
		binary.BigEndian.PutUint64(rec[29:37], 0)
	})
	rZero, err := openAccountHistoryRouting(ctx, dir, zeroMaskRef)
	if err != nil {
		t.Fatalf("open zero-mask metadata failed unexpectedly: %v", err)
	}
	if _, _, _, err := rZero.lookup(ctx, keyTarget); !errors.Is(err, errAccountRoutingCorrupt) {
		t.Fatalf("direct lookup accepted bucketMask==0: err=%v", err)
	}
	_ = rZero.Close()

	cache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
	defer cache.Close()
	bZero, err := cache.acquireAccountRouting(ctx, dir, zeroMaskRef)
	if err != nil {
		t.Fatalf("cache acquire zero-mask failed: %v", err)
	}
	if _, _, _, err := bZero.lookup(ctx, keyTarget); !errors.Is(err, errAccountRoutingCorrupt) {
		t.Fatalf("cached lookup accepted bucketMask==0: err=%v", err)
	}
	_ = bZero.Close()

	// Case 2: v2 record with out-of-range upper bucket bit (bit 63 set when only 2 buckets exist)
	// must be rejected with errAccountRoutingCorrupt.
	badBitRef := writeMutated("oob-mask", func(rec []byte) {
		binary.BigEndian.PutUint64(rec[29:37], uint64(1)<<63)
	})
	rBadBit, err := openAccountHistoryRouting(ctx, dir, badBitRef)
	if err != nil {
		t.Fatalf("open oob-mask metadata failed: %v", err)
	}
	if _, _, _, err := rBadBit.lookup(ctx, keyTarget); !errors.Is(err, errAccountRoutingCorrupt) {
		t.Fatalf("direct lookup accepted out-of-range bucket bit: err=%v", err)
	}
	_ = rBadBit.Close()

	// Case 3: physically valid v2 shard that drops a covered bucket bit (keeps bit 0, clears bit 1)
	// must be rejected by strict checkAccountHistoryRoutingContext.
	missingBitRef := writeMutated("missing-bucket-bit", func(rec []byte) {
		binary.BigEndian.PutUint64(rec[29:37], uint64(1)<<0)
	})
	if err := checkAccountHistoryRoutingContext(ctx, dir, m, missingBitRef); err == nil {
		t.Fatalf("strict checker accepted v2 record with missing covered bucket bit")
	}

	// Case 4: v2 header with sources > accountRoutingShardMaxSources (2049) must be rejected.
	badSourcesHdr := append([]byte(nil), baseBytes[:accountRoutingHeaderBytes]...)
	binary.BigEndian.PutUint32(badSourcesHdr[12:16], accountRoutingShardMaxSources+1)
	if _, err := decodeAccountRoutingHeader(badSourcesHdr, baseRef); !errors.Is(err, errAccountRoutingCorrupt) {
		t.Fatalf("v2 header accepted sources=%d: err=%v", accountRoutingShardMaxSources+1, err)
	}

	// Case 5: truncated v2 file must be rejected with errAccountRoutingCorrupt.
	truncPath := "history/account-routing-truncated.route"
	if err := os.WriteFile(filepath.Join(dir, truncPath), baseBytes[:len(baseBytes)-17], 0600); err != nil {
		t.Fatal(err)
	}
	truncRef := baseRef
	truncRef.Path = truncPath
	if _, err := openAccountHistoryRouting(ctx, dir, truncRef); !errors.Is(err, errAccountRoutingCorrupt) {
		t.Fatalf("truncated v2 file accepted: err=%v", err)
	}

	// Case 6: bad LookupRoot must be rejected with errAccountRoutingCorrupt.
	badRootRef := baseRef
	badRootRef.LookupRoot = fmt.Sprintf("sha256:%064x", 1)
	if _, err := openAccountHistoryRouting(ctx, dir, badRootRef); !errors.Is(err, errAccountRoutingCorrupt) {
		t.Fatalf("bad LookupRoot accepted: err=%v", err)
	}
}
