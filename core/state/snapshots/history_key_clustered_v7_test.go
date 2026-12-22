package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func makeV7TestAddress(seed uint64) common.Address {
	sum := sha256.Sum256([]byte(fmt.Sprintf("v7-addr-%d", seed)))
	var addr common.Address
	addr[0] = common.AddressPrefixMainnet
	copy(addr[1:], sum[:20])
	return addr
}

func makeV7TestDataset(startBlock, startTx uint64, keyCount int, hotVersions int) ([]*rawdb.StateDomainChange, []*rawdb.StateTxRange, uint64, uint64) {
	var changes []*rawdb.StateDomainChange
	var ranges []*rawdb.StateTxRange

	blk := startBlock
	tx := startTx
	// Emit a zero-change block at the start to exercise sparse StateTxRange tables.
	var emptyHash common.Hash
	binary.BigEndian.PutUint64(emptyHash[24:], blk)
	ranges = append(ranges, &rawdb.StateTxRange{
		BlockNum:   blk,
		BlockHash:  emptyHash,
		BeginTxNum: tx,
		EndTxNum:   tx,
	})
	blk++
	tx++

	// Emit distinct keys across Account, ContractStorage, ContractMetadata,
	// DynamicProperty (small system), and DelegatedResource (aux-kv) so all
	// domains and >2 V13 blocks (512 keys/block) are exercised.
	for i := 0; i < keyCount; i++ {
		var bhash common.Hash
		binary.BigEndian.PutUint64(bhash[24:], blk)
		beginTx := tx
		owner := makeV7TestAddress(uint64(i))

		var c *rawdb.StateDomainChange
		switch i % 5 {
		case 0:
			c = &rawdb.StateDomainChange{
				BlockNum:   blk,
				BlockHash:  bhash,
				TxNum:      tx,
				Seq:        1,
				FlatDomain: rawdb.StateFlatDomainAccountLatest,
				Owner:      owner,
				PrevExists: i%10 == 0,
				Prev:       []byte(fmt.Sprintf("acct-prev-%06d-payload-value-0123456789", i)),
			}
		case 1:
			var slot [32]byte
			binary.BigEndian.PutUint64(slot[24:], uint64(i))
			c = &rawdb.StateDomainChange{
				BlockNum:   blk,
				BlockHash:  bhash,
				TxNum:      tx,
				Seq:        1,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Generation: 1,
				Domain:     kvdomains.ContractStorage,
				Key:        slot[:],
				PrevExists: true,
				Prev:       bytes.Repeat([]byte{byte(i)}, 32),
			}
		case 2:
			c = &rawdb.StateDomainChange{
				BlockNum:   blk,
				BlockHash:  bhash,
				TxNum:      tx,
				Seq:        1,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Domain:     kvdomains.ContractMetadata,
				Key:        []byte{0x01},
				PrevExists: true,
				Prev:       []byte(fmt.Sprintf("meta-%06d", i)),
			}
		case 3:
			var propKey [8]byte
			binary.BigEndian.PutUint64(propKey[:], uint64(i%64+1))
			c = &rawdb.StateDomainChange{
				BlockNum:   blk,
				BlockHash:  bhash,
				TxNum:      tx,
				Seq:        1,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      common.SystemAccountAddress,
				Domain:     kvdomains.SystemDynamicProperty,
				Key:        propKey[:],
				PrevExists: true,
				Prev:       binary.BigEndian.AppendUint64(nil, uint64(1000+i)),
			}
		default:
			c = &rawdb.StateDomainChange{
				BlockNum:   blk,
				BlockHash:  bhash,
				TxNum:      tx,
				Seq:        1,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Domain:     kvdomains.SystemDelegation,
				Key:        makeV7TestAddress(uint64(i + 100000)).Bytes(),
				PrevExists: true,
				Prev:       []byte{0x01, byte(i), byte(i >> 8), 0x7f},
			}
		}
		changes = append(changes, c)

		// Also add a second change in the SAME txNum (txSubSeq=1) every 17th key.
		if i%17 == 0 {
			c2 := cloneStateDomainChangeForSegment(c)
			c2.Seq = 2
			c2.PrevExists = true
			c2.Prev = append([]byte("second-in-tx-"), c.Prev...)
			changes = append(changes, c2)
		}

		ranges = append(ranges, &rawdb.StateTxRange{
			BlockNum:   blk,
			BlockHash:  bhash,
			BeginTxNum: beginTx,
			EndTxNum:   tx,
		})
		blk++
		tx++
	}

	// Emit a multi-version hot storage key across hotVersions transactions.
	hotOwner := makeV7TestAddress(999999)
	var hotSlot [32]byte
	hotSlot[31] = 0x42
	for v := 0; v < hotVersions; v++ {
		var bhash common.Hash
		binary.BigEndian.PutUint64(bhash[24:], blk)
		beginTx := tx
		prev := make([]byte, 32)
		binary.BigEndian.PutUint64(prev[24:], uint64(v))
		changes = append(changes, &rawdb.StateDomainChange{
			BlockNum:   blk,
			BlockHash:  bhash,
			TxNum:      tx,
			Seq:        1,
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      hotOwner,
			Generation: 1,
			Domain:     kvdomains.ContractStorage,
			Key:        hotSlot[:],
			PrevExists: v > 0,
			Prev:       prev,
		})
		// Every 50th hot version also has a second mutation in the exact same txNum.
		if v%50 == 0 {
			prev2 := make([]byte, 32)
			binary.BigEndian.PutUint64(prev2[24:], uint64(v+1000000))
			changes = append(changes, &rawdb.StateDomainChange{
				BlockNum:   blk,
				BlockHash:  bhash,
				TxNum:      tx,
				Seq:        2,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      hotOwner,
				Generation: 1,
				Domain:     kvdomains.ContractStorage,
				Key:        hotSlot[:],
				PrevExists: true,
				Prev:       prev2,
			})
		}
		ranges = append(ranges, &rawdb.StateTxRange{
			BlockNum:   blk,
			BlockHash:  bhash,
			BeginTxNum: beginTx,
			EndTxNum:   tx,
		})
		blk++
		tx++
	}

	return changes, ranges, startTx, tx - 1
}

func assertStateDomainChangesSemanticEqual(t *testing.T, got, want []*rawdb.StateDomainChange) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("change count mismatch: got=%d want=%d", len(got), len(want))
	}
	for i := range want {
		g, w := got[i], want[i]
		if g.BlockNum != w.BlockNum || g.BlockHash != w.BlockHash || g.TxNum != w.TxNum ||
			g.FlatDomain != w.FlatDomain || g.Owner != w.Owner || g.Generation != w.Generation ||
			g.Domain != w.Domain || !bytes.Equal(g.Key, w.Key) ||
			g.PrevExists != w.PrevExists || !bytes.Equal(g.Prev, w.Prev) {
			t.Fatalf("record %d mismatch:\n got=%+v\nwant=%+v", i, g, w)
		}
	}
}

func TestHistoryKeyClusteredV7_RoundTripAllReadPathsAndLazyOpen(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		t.Fatal("missing state-domain-change dataset config")
	}

	// 1,250 keys -> 3 V13 blocks (512 + 512 + 226) + hot key with 120 versions.
	wantChanges, wantRanges, fromTx, toTx := makeV7TestDataset(100, 1000, 1250, 120)
	baseRef := SegmentRef{
		Dataset:          SegmentDatasetStateDomainChange,
		Kind:             SegmentHistory,
		FromTxNum:        fromTx,
		ToTxNum:          toTx,
		AggregationSteps: 1,
		Path:             cfg.HistoryPath(fromTx, toTx),
	}
	segRef, accRef, err := writeHistoryKeyClusteredFiles(dir, baseRef, wantChanges, wantRanges)
	if err != nil {
		t.Fatalf("writeHistoryKeyClusteredFiles: %v", err)
	}
	if !accRef.SelfIndexed {
		t.Fatal("expected SelfIndexed=true on V13 accessor")
	}
	if _, err := NewAggregator(dir).Integrate(fromTx, toTx, []SegmentRef{segRef, accRef}); err != nil {
		t.Fatalf("Integrate V7+V13: %v", err)
	}

	// 1. Structural & companion verification (no .idx).
	if err := checkStateDomainChangeBinarySegment(dir, segRef); err != nil {
		t.Fatalf("checkStateDomainChangeBinarySegment: %v", err)
	}
	if err := checkStateDomainChangeBinaryAccessorContext(ctx, dir, accRef); err != nil {
		t.Fatalf("checkStateDomainChangeBinaryAccessorContext: %v", err)
	}
	if err := verifyStateDomainChangeBinaryCompanionsAgainstSegmentContext(ctx, dir, segRef, SegmentRef{}, accRef); err != nil {
		t.Fatalf("verifyStateDomainChangeBinaryCompanionsAgainstSegmentContext: %v", err)
	}
	if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{}); err != nil {
		t.Fatalf("VerifyManifestFiles: %v", err)
	}

	// 2. Full chronological read-back parity.
	gotChanges, gotRanges, err := readStateDomainChangeBinarySegmentAndTxRanges(dir, segRef)
	if err != nil {
		t.Fatalf("readStateDomainChangeBinarySegmentAndTxRanges: %v", err)
	}
	assertStateDomainChangesSemanticEqual(t, gotChanges, wantChanges)
	if len(gotRanges) != len(wantRanges) {
		t.Fatalf("txRanges count=%d, want %d", len(gotRanges), len(wantRanges))
	}

	// 3. Batch & point lookups with ImmutableReadCache + shared decoded block cache.
	cache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
	defer cache.Close()

	sampleKeys := [][]byte{
		stateDomainChangeBinaryAccessorKey(wantChanges[0]),
		stateDomainChangeBinaryAccessorKey(wantChanges[len(wantChanges)/2]),
		stateDomainChangeBinaryAccessorKey(wantChanges[len(wantChanges)-1]),
		[]byte{byte(rawdb.StateFlatDomainAccountLatest), 0xff, 0xff, 0xff}, // absent key
	}
	wantByKey := make(map[string][]*rawdb.StateDomainChange)
	for _, c := range wantChanges {
		k := string(stateDomainChangeBinaryAccessorKey(c))
		wantByKey[k] = append(wantByKey[k], c)
	}

	gotByKey := make(map[string][]*rawdb.StateDomainChange)
	if err := iterateStateDomainChangeBinarySegmentByAccessorKeysFileWithCache(ctx, dir, cache, segRef, accRef, sampleKeys, fromTx, toTx, func(k []byte, c *rawdb.StateDomainChange) (bool, error) {
		gotByKey[string(k)] = append(gotByKey[string(k)], c)
		return true, nil
	}); err != nil {
		t.Fatalf("iterateStateDomainChangeBinarySegmentByAccessorKeysFileWithCache: %v", err)
	}
	for _, k := range sampleKeys[:3] {
		assertStateDomainChangesSemanticEqual(t, gotByKey[string(k)], wantByKey[string(k)])
	}
	if len(gotByKey[string(sampleKeys[3])]) != 0 {
		t.Fatalf("expected 0 hits for absent key, got %d", len(gotByKey[string(sampleKeys[3])]))
	}

	// Verify WithColdHydrateMinTxNum skips hydration cleanly when toTx < minTx.
	var unhydrated []*rawdb.StateDomainChange
	if err := iterateStateDomainChangeBinarySegmentByAccessorKeysFileWithCache(WithColdHydrateMinTxNum(ctx, toTx+1), dir, cache, segRef, accRef, sampleKeys[:1], fromTx, toTx, func(_ []byte, c *rawdb.StateDomainChange) (bool, error) {
		unhydrated = append(unhydrated, c)
		return true, nil
	}); err != nil {
		t.Fatalf("iterate with unhydrated ctx: %v", err)
	}
	if len(unhydrated) != len(wantByKey[string(sampleKeys[0])]) || unhydrated[0].BlockNum != 0 {
		t.Fatalf("expected unhydrated BlockNum=0, got %+v", unhydrated)
	}

	// 4. Prefix scan parity.
	acctPrefix := []byte{byte(rawdb.StateFlatDomainAccountLatest)}
	var gotPrefix []*rawdb.StateDomainChange
	if err := iterateStateDomainChangeBinarySegmentByAccessorPrefixFile(dir, segRef, accRef, acctPrefix, fromTx, toTx, func(c *rawdb.StateDomainChange) (bool, error) {
		gotPrefix = append(gotPrefix, c)
		return true, nil
	}); err != nil {
		t.Fatalf("iterateStateDomainChangeBinarySegmentByAccessorPrefixFile: %v", err)
	}
	wantAcctCount := 0
	for _, c := range wantChanges {
		if c.FlatDomain == rawdb.StateFlatDomainAccountLatest {
			wantAcctCount++
		}
	}
	if len(gotPrefix) != wantAcctCount {
		t.Fatalf("prefix account count=%d, want %d", len(gotPrefix), wantAcctCount)
	}

	// 5. Sub-range chronological iteration via self-indexed accessor.
	subFrom, subTo := fromTx+200, toTx-200
	var gotSub []*rawdb.StateDomainChange
	if err := iterateStateDomainChangeBinarySegmentTxRangeByAccessorFile(dir, segRef, accRef, subFrom, subTo, func(c *rawdb.StateDomainChange) (bool, error) {
		gotSub = append(gotSub, c)
		return true, nil
	}); err != nil {
		t.Fatalf("iterateStateDomainChangeBinarySegmentTxRangeByAccessorFile: %v", err)
	}
	var wantSub []*rawdb.StateDomainChange
	for _, c := range wantChanges {
		if c.TxNum >= subFrom && c.TxNum <= subTo {
			wantSub = append(wantSub, c)
		}
	}
	assertStateDomainChangesSemanticEqual(t, gotSub, wantSub)

	// 6. High-level Manager: StateTxRangeForBlock, RestoreStateDomainHistory.
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	tr, found, err := mgr.StateTxRangeForBlock(wantRanges[0].BlockNum)
	if err != nil || !found || tr.BlockHash != wantRanges[0].BlockHash {
		t.Fatalf("StateTxRangeForBlock(empty block): found=%v tr=%+v err=%v", found, tr, err)
	}
	restoreDB := rawdb.NewMemoryDatabase()
	defer restoreDB.Close()
	restoreRes, err := mgr.RestoreStateDomainHistory(restoreDB, fromTx, toTx)
	if err != nil {
		t.Fatalf("RestoreStateDomainHistory: %v", err)
	}
	if restoreRes.ChangesRestored != uint64(len(wantChanges)) {
		t.Fatalf("RestoreStateDomainHistory changes=%d, want %d", restoreRes.ChangesRestored, len(wantChanges))
	}

	// 7. Lazy .seg open proof: removing .seg must still allow absent-key and
	// out-of-range [minTx, maxTx] lookups to succeed with 0 hits via V13 .kv alone!
	lazyDir := t.TempDir()
	segRef2, accRef2, err := writeHistoryKeyClusteredFiles(lazyDir, baseRef, wantChanges[:50], wantRanges[:51])
	if err != nil {
		t.Fatalf("writeHistoryKeyClusteredFiles(lazy): %v", err)
	}
	if err := os.Remove(filepath.Join(lazyDir, segRef2.Path)); err != nil {
		t.Fatalf("remove seg for lazy proof: %v", err)
	}
	firstKey := stateDomainChangeBinaryAccessorKey(wantChanges[0])
	firstTx := wantChanges[0].TxNum
	var lazyHits int
	if err := iterateStateDomainChangeBinarySegmentByAccessorKeysFileWithCache(ctx, lazyDir, nil, segRef2, accRef2, [][]byte{
		firstKey,
		{byte(rawdb.StateFlatDomainAccountLatest), 0xee, 0xee, 0xee},
	}, firstTx+10, toTx, func(_ []byte, _ *rawdb.StateDomainChange) (bool, error) {
		lazyHits++
		return true, nil
	}); err != nil {
		t.Fatalf("expected lazy .seg skip on absent & out-of-range keys, got err: %v", err)
	}
	if lazyHits != 0 {
		t.Fatalf("expected 0 lazy hits, got %d", lazyHits)
	}
}

func TestHistoryKeyClusteredV7_MultiPageSuperHotKey(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	// 20,000 versions on one hot key forces >= 3 pages (max 8,192 recs/page),
	// exercising firstPage + pure-hot middle pages + lastPage binary search.
	wantChanges, wantRanges, fromTx, toTx := makeV7TestDataset(1, 100, 40, 20000)
	baseRef := SegmentRef{
		Dataset:          SegmentDatasetStateDomainChange,
		Kind:             SegmentHistory,
		FromTxNum:        fromTx,
		ToTxNum:          toTx,
		AggregationSteps: 1,
		Path:             cfg.HistoryPath(fromTx, toTx),
	}
	segRef, accRef, err := writeHistoryKeyClusteredFiles(dir, baseRef, wantChanges, wantRanges)
	if err != nil {
		t.Fatalf("writeHistoryKeyClusteredFiles(super-hot): %v", err)
	}
	if err := verifyStateDomainChangeBinaryCompanionsAgainstSegmentContext(ctx, dir, segRef, SegmentRef{}, accRef); err != nil {
		t.Fatalf("verify companion super-hot: %v", err)
	}

	hotKey := stateDomainChangeBinaryAccessorKey(wantChanges[len(wantChanges)-1])
	var hotWant []*rawdb.StateDomainChange
	for _, c := range wantChanges {
		if bytes.Equal(stateDomainChangeBinaryAccessorKey(c), hotKey) {
			hotWant = append(hotWant, c)
		}
	}

	// Verify V13 metadata confirms pageSpan >= 3 for the super-hot key.
	accFile, _, accSize, err := openStateDomainChangeBinaryAccessorReader(dir, accRef)
	if err != nil {
		t.Fatalf("open accessor: %v", err)
	}
	defer accFile.Close()
	v13H, err := decodeStateDomainChangeBinaryAccessorV13Header(accFile, accSize)
	if err != nil {
		t.Fatalf("decode v13 header: %v", err)
	}
	blk, bi, ok, err := findHistoryAccessorKeyBlock(accFile, v13H, hotKey)
	if err != nil || !ok {
		t.Fatalf("find hot key block: ok=%v err=%v", ok, err)
	}
	recs, err := stateDomainChangeBinaryAccessorV6ReadBlock(accFile, accSize, v13H, blk, uint32(bi*uint64(v13H.effectiveBlockKeys())))
	if err != nil {
		t.Fatalf("read hot key block: %v", err)
	}
	var hotMeta stateDomainChangeBinaryAccessorV6Record
	for _, r := range recs {
		if bytes.Equal(r.key, hotKey) {
			hotMeta = r
			break
		}
	}
	if hotMeta.segPageSpan < 3 {
		t.Fatalf("expected super-hot key segPageSpan >= 3, got %d", hotMeta.segPageSpan)
	}

	// Open segment to inspect exact page boundaries so we test boundary equality!
	segFile, _, _, err := openHistorySegmentForRead(dir, segRef)
	if err != nil {
		t.Fatalf("open segment: %v", err)
	}
	kc := unwrapHistoryKeyClusteredSegmentReader(segFile)
	firstMidMinTx := kc.pages[hotMeta.firstSegPage+1].minTx
	lastMidMaxTx := kc.pages[hotMeta.firstSegPage+hotMeta.segPageSpan-2].maxTx
	_ = segFile.Close()

	// Probe every boundary window: start, firstPage/firstMid seam, middle,
	// lastMid/lastPage seam, single-tx exact equality, and full range.
	windows := [][2]uint64{
		{hotWant[0].TxNum, hotWant[0].TxNum + 5},
		{firstMidMinTx - 2, firstMidMinTx + 2},
		{firstMidMinTx, firstMidMinTx},
		{firstMidMinTx + 1, lastMidMaxTx - 1},
		{lastMidMaxTx, lastMidMaxTx},
		{lastMidMaxTx - 2, lastMidMaxTx + 5},
		{hotWant[len(hotWant)-1].TxNum - 5, hotWant[len(hotWant)-1].TxNum},
		{fromTx, toTx},
	}
	for _, w := range windows {
		var got []*rawdb.StateDomainChange
		if err := iterateStateDomainChangeBinarySegmentByAccessorKeysFileWithCache(ctx, dir, nil, segRef, accRef, [][]byte{hotKey}, w[0], w[1], func(_ []byte, c *rawdb.StateDomainChange) (bool, error) {
			got = append(got, c)
			return true, nil
		}); err != nil {
			t.Fatalf("lookup hot window [%d,%d]: %v", w[0], w[1], err)
		}
		var want []*rawdb.StateDomainChange
		for _, c := range hotWant {
			if c.TxNum >= w[0] && c.TxNum <= w[1] {
				want = append(want, c)
			}
		}
		assertStateDomainChangesSemanticEqual(t, got, want)
	}

	// Early-stop (first match only) across multi-page hot key.
	var firstOnly []*rawdb.StateDomainChange
	if err := iterateStateDomainChangeBinarySegmentByAccessorKeysFileWithCache(ctx, dir, nil, segRef, accRef, [][]byte{hotKey}, firstMidMinTx, toTx, func(_ []byte, c *rawdb.StateDomainChange) (bool, error) {
		firstOnly = append(firstOnly, c)
		return false, nil
	}); err != nil {
		t.Fatalf("first-only hot lookup: %v", err)
	}
	if len(firstOnly) != 1 || firstOnly[0].TxNum != firstMidMinTx {
		t.Fatalf("first-only hot lookup got %d records (tx=%v), want 1 at tx=%d", len(firstOnly), firstOnly, firstMidMinTx)
	}
}

func TestHistoryKeyClusteredV7_AllSixRoutingFamilies(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	numSegs := max(4, systemHistoryRoutingMaxNewSources)
	var allChanges []*rawdb.StateDomainChange
	startBlk, startTx := uint64(1), uint64(100)
	var firstFromTx, lastToTx uint64
	for s := 0; s < numSegs; s++ {
		changes, ranges, f, to := makeV7TestDataset(startBlk, startTx, 160, 5)
		if s == 0 {
			firstFromTx = f
		}
		lastToTx = to
		segRef, accRef, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
			Dataset:          SegmentDatasetStateDomainChange,
			Kind:             SegmentHistory,
			FromTxNum:        f,
			ToTxNum:          to,
			AggregationSteps: 1,
			Path:             cfg.HistoryPath(f, to),
		}, changes, ranges)
		if err != nil {
			t.Fatalf("writeHistoryKeyClusteredFiles seg %d: %v", s, err)
		}
		if _, err := NewAggregator(dir).Integrate(f, to, []SegmentRef{segRef, accRef}); err != nil {
			t.Fatalf("Integrate seg %d: %v", s, err)
		}
		allChanges = append(allChanges, changes...)
		startBlk = ranges[len(ranges)-1].BlockNum + 1
		startTx = to + 1
	}

	// Refresh all 6 routing families over the V7+V13 segments!
	if built, err := refreshSmallSystemHistoryRoutingWithMinTipContext(ctx, dir, false, 0); err != nil || !built {
		t.Fatalf("refreshSmallSystemHistoryRouting: built=%v err=%v", built, err)
	}
	if built, err := refreshMetadataHistoryRoutingContext(ctx, dir, false); err != nil || !built {
		t.Fatalf("refreshMetadataHistoryRouting: built=%v err=%v", built, err)
	}
	if built, err := refreshAccountHistoryRoutingWithExpansionContext(ctx, dir, false, nil, defaultAccountRoutingRefreshLimits()); err != nil || !built {
		t.Fatalf("refreshAccountHistoryRouting: built=%v err=%v", built, err)
	}
	if built, err := refreshStorageHistoryRoutingContext(ctx, dir, false); err != nil || !built {
		t.Fatalf("refreshStorageHistoryRouting: built=%v err=%v", built, err)
	}
	if built, err := refreshAuxKVHistoryRoutingContext(ctx, dir, false); err != nil || !built {
		t.Fatalf("refreshAuxKVHistoryRouting: built=%v err=%v", built, err)
	}
	var sysState systemRoutingRefreshState
	if built, err := refreshSystemHistoryRoutingWithStateContext(ctx, dir, false, &sysState, time.Unix(1700000000, 0)); err != nil || !built {
		t.Fatalf("refreshSystemHistoryRouting: built=%v err=%v", built, err)
	}
	if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{}); err != nil {
		t.Fatalf("VerifyManifestFiles after all 6 routing builds: %v", err)
	}

	// Verify Manager.FirstStateDomainChangesContext hits positive & misses negative through routing!
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	posQueries := make([]StateHistoryQuery, 0, 5)
	for i := 0; i < 5; i++ {
		c := allChanges[i]
		posQueries = append(posQueries, StateHistoryQuery{
			FlatDomain: c.FlatDomain,
			Owner:      c.Owner,
			Generation: c.Generation,
			Domain:     c.Domain,
			Key:        c.Key,
		})
	}
	got, err := mgr.FirstStateDomainChangesContext(ctx, firstFromTx, lastToTx, posQueries)
	if err != nil {
		t.Fatalf("FirstStateDomainChangesContext: %v", err)
	}
	for i := range posQueries {
		if got[i] == nil {
			t.Fatalf("expected routing hit for query %d (%+v)", i, posQueries[i])
		}
	}
	absentQueries := []StateHistoryQuery{{
		FlatDomain: rawdb.StateFlatDomainAccountLatest,
		Owner:      makeV7TestAddress(7777777),
	}}
	gotAbsent, err := mgr.FirstStateDomainChangesContext(ctx, firstFromTx, lastToTx, absentQueries)
	if err != nil || len(gotAbsent) != 1 || gotAbsent[0] != nil {
		t.Fatalf("expected nil hit for absent key, got %+v err=%v", gotAbsent, err)
	}
}

func TestHistoryKeyClusteredV7_StagingColdProverAndRepairDigestBitExactParity(t *testing.T) {
	ctx := context.Background()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()

	fromTx, toTx, wantRows := seedSelfIndexedTestHistory(t, db, 1, 10, 40)
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	// Build canonical V6+V12 self-indexed pair in dirV6.
	dirV6 := t.TempDir()
	SetOmitV12HistoryIndex(true)
	defer SetOmitV12HistoryIndex(false)
	refsV6, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dirV6, fromTx, toTx, cfg.HistoryPath(fromTx, toTx))
	if err != nil {
		t.Fatalf("build V6+V12: %v", err)
	}
	if _, err := NewAggregator(dirV6).Integrate(fromTx, toTx, refsV6); err != nil {
		t.Fatalf("integrate V6+V12: %v", err)
	}
	mV6, err := LoadProductionManifest(dirV6)
	if err != nil {
		t.Fatalf("load V6 manifest: %v", err)
	}

	// Build identical dataset as V7+V13 in dirV7.
	var txRanges []*rawdb.StateTxRange
	for blk := uint64(1); blk <= 40; blk++ {
		row, ok, err := rawdb.ReadStateTxRange(db, blk)
		if err != nil || !ok {
			t.Fatalf("read tx range %d: ok=%v err=%v", blk, ok, err)
		}
		txRanges = append(txRanges, row)
	}
	dirV7 := t.TempDir()
	segV7, accV7, err := writeHistoryKeyClusteredFiles(dirV7, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: fromTx, ToTxNum: toTx, AggregationSteps: 1,
		Path: cfg.HistoryPath(fromTx, toTx),
	}, wantRows, txRanges)
	if err != nil {
		t.Fatalf("build V7+V13: %v", err)
	}
	if _, err := NewAggregator(dirV7).Integrate(fromTx, toTx, []SegmentRef{segV7, accV7}); err != nil {
		t.Fatalf("integrate V7+V13: %v", err)
	}
	mV7, err := LoadProductionManifest(dirV7)
	if err != nil {
		t.Fatalf("load V7 manifest: %v", err)
	}

	// Compare HistoryStagingColdProver SemanticHash bit-for-bit!
	blocks := make([]rawdb.HistoryStagingBlockProof, len(txRanges))
	for i, r := range txRanges {
		blocks[i] = rawdb.HistoryStagingBlockProof{
			Number:     r.BlockNum,
			Hash:       r.BlockHash,
			BeginTxNum: r.BeginTxNum,
			EndTxNum:   r.EndTxNum,
		}
	}
	proverV6, err := NewHistoryStagingColdProver(dirV6, mV6)
	if err != nil {
		t.Fatalf("proverV6: %v", err)
	}
	defer proverV6.Close()
	proverV7, err := NewHistoryStagingColdProver(dirV7, mV7)
	if err != nil {
		t.Fatalf("proverV7: %v", err)
	}
	defer proverV7.Close()

	var hV6, aV6 SegmentRef
	for _, r := range refsV6 {
		if r.Kind == SegmentHistory {
			hV6 = r
		} else if r.Kind == SegmentAccessor {
			aV6 = r
		}
	}
	trioV6 := [3]SegmentRef{hV6, {}, aV6}
	idV6, _ := historyStagingTrioID(trioV6)
	if err := proverV6.authenticate(ctx, trioV6, idV6); err != nil {
		t.Fatalf("authenticate V6: %v", err)
	}
	recsV6, err := proverV6.collectSpanRecords(ctx, hV6, idV6, blocks)
	if err != nil {
		t.Fatalf("collectSpanRecords V6: %v", err)
	}
	semV6, _ := historyStagingSemanticDigest(blocks, recsV6)

	trioV7 := [3]SegmentRef{segV7, {}, accV7}
	idV7, _ := historyStagingTrioID(trioV7)
	if err := proverV7.authenticate(ctx, trioV7, idV7); err != nil {
		t.Fatalf("authenticate V7: %v", err)
	}
	recsV7, err := proverV7.collectSpanRecords(ctx, segV7, idV7, blocks)
	if err != nil {
		t.Fatalf("collectSpanRecords V7: %v", err)
	}
	semV7, _ := historyStagingSemanticDigest(blocks, recsV7)

	if semV6 != semV7 {
		t.Fatalf("HistoryStagingColdProver SemanticHash mismatch: V6=%x V7=%x", semV6, semV7)
	}

	// Compare offlineHistoryRepairRangeDigest bit-for-bit!
	srcV6, err := validateAndReadStateDomainChangeBinaryCompactionSource(ctx, dirV6, hV6, SegmentRef{}, aV6)
	if err != nil {
		t.Fatalf("source V6: %v", err)
	}
	srcV7, err := validateAndReadStateDomainChangeBinaryCompactionSource(ctx, dirV7, segV7, SegmentRef{}, accV7)
	if err != nil {
		t.Fatalf("source V7: %v", err)
	}
	digV6, err := offlineHistoryRepairRangeDigest(ctx, dirV6, []stateDomainChangeBinaryCompactionSource{srcV6}, fromTx, toTx)
	if err != nil {
		t.Fatalf("repair digest V6: %v", err)
	}
	digV7, err := offlineHistoryRepairRangeDigest(ctx, dirV7, []stateDomainChangeBinaryCompactionSource{srcV7}, fromTx, toTx)
	if err != nil {
		t.Fatalf("repair digest V7: %v", err)
	}
	if digV6 != digV7 {
		t.Fatalf("offlineHistoryRepairRangeDigest mismatch: V6=%x V7=%x", digV6, digV7)
	}
}

func TestHistoryKeyClusteredV7_CompactionPureV7AndMixedV6V7(t *testing.T) {
	ctx := context.Background()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	// Part A: Pure V7+V7 zero-ETL compaction of 4 contiguous segments.
	t.Run("PureV7", func(t *testing.T) {
		dir := t.TempDir()
		var allChanges []*rawdb.StateDomainChange
		startBlk, startTx := uint64(1), uint64(10)
		for s := 0; s < 4; s++ {
			changes, ranges, f, to := makeV7TestDataset(startBlk, startTx, 120, 15)
			segRef, accRef, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
				Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
				FromTxNum: f, ToTxNum: to, AggregationSteps: 1,
				Path: cfg.HistoryPath(f, to),
			}, changes, ranges)
			if err != nil {
				t.Fatalf("write seg %d: %v", s, err)
			}
			if _, err := NewAggregator(dir).Integrate(f, to, []SegmentRef{segRef, accRef}); err != nil {
				t.Fatalf("integrate seg %d: %v", s, err)
			}
			allChanges = append(allChanges, changes...)
			startBlk = ranges[len(ranges)-1].BlockNum + 1
			startTx = to + 1
		}

		res, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{
			MaxSteps:       4,
			DeleteObsolete: true,
		})
		if err != nil || !res.Merged || res.SegmentsMerged != 4 {
			t.Fatalf("CompactHistoryDomainContext(pure V7): merged=%v count=%d err=%v", res.Merged, res.SegmentsMerged, err)
		}
		if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{}); err != nil {
			t.Fatalf("VerifyManifestFiles(pure V7): %v", err)
		}
		m, _ := LoadProductionManifest(dir)
		var mergedH SegmentRef
		for _, r := range m.Segments {
			if r.Kind == SegmentHistory {
				mergedH = r
			}
		}
		got, _, err := readStateDomainChangeBinarySegmentAndTxRanges(dir, mergedH)
		if err != nil {
			t.Fatalf("read merged V7: %v", err)
		}
		assertStateDomainChangesSemanticEqual(t, got, allChanges)
	})

	// Part B: Mixed V6+V12 + V7+V13 compaction -> produces V7+V13.
	t.Run("MixedV6AndV7", func(t *testing.T) {
		dir := t.TempDir()
		db := rawdb.NewMemoryDatabase()
		defer db.Close()

		f1, t1, rows1 := seedSelfIndexedTestHistory(t, db, 1, 10, 25)
		SetOmitV12HistoryIndex(true)
		defer SetOmitV12HistoryIndex(false)
		refs1, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, f1, t1, cfg.HistoryPath(f1, t1))
		if err != nil {
			t.Fatalf("build V6 seg1: %v", err)
		}
		if _, err := NewAggregator(dir).Integrate(f1, t1, refs1); err != nil {
			t.Fatalf("integrate V6 seg1: %v", err)
		}

		rows2, ranges2, f2, t2 := makeV7TestDataset(26, t1+1, 80, 10)
		seg2, acc2, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: f2, ToTxNum: t2, AggregationSteps: 1,
			Path: cfg.HistoryPath(f2, t2),
		}, rows2, ranges2)
		if err != nil {
			t.Fatalf("build V7 seg2: %v", err)
		}
		if _, err := NewAggregator(dir).Integrate(f2, t2, []SegmentRef{seg2, acc2}); err != nil {
			t.Fatalf("integrate V7 seg2: %v", err)
		}

		res, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{
			MaxSteps:       4,
			DeleteObsolete: true,
		})
		if err != nil || !res.Merged || res.SegmentsMerged != 2 {
			t.Fatalf("CompactHistoryDomainContext(mixed): merged=%v count=%d err=%v", res.Merged, res.SegmentsMerged, err)
		}
		if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{}); err != nil {
			t.Fatalf("VerifyManifestFiles(mixed): %v", err)
		}
		m, _ := LoadProductionManifest(dir)
		var mergedH, mergedA SegmentRef
		for _, r := range m.Segments {
			if r.Kind == SegmentHistory {
				mergedH = r
			} else if r.Kind == SegmentAccessor {
				mergedA = r
			}
		}
		magic, _, err := probeHistorySegmentMagic(dir, mergedH)
		if err != nil || magic != historyKeyClusteredSegmentMagic {
			t.Fatalf("expected mixed compaction output to be V7 gtkcseg1, got %q err=%v", magic[:], err)
		}
		ver, _, err := probeHistoryAccessorV12Version(dir, mergedA)
		if err != nil || ver != stateDomainChangeBinaryAccessorVersionV13 || !mergedA.SelfIndexed {
			t.Fatalf("expected V13 self-indexed accessor, got v%d selfIndexed=%v err=%v", ver, mergedA.SelfIndexed, err)
		}
		got, _, err := readStateDomainChangeBinarySegmentAndTxRanges(dir, mergedH)
		if err != nil {
			t.Fatalf("read merged mixed V7: %v", err)
		}
		want := append(append([]*rawdb.StateDomainChange(nil), rows1...), rows2...)
		assertStateDomainChangesSemanticEqual(t, got, want)
	})
}

func TestHistoryKeyClusteredV7_TamperAndCorruptionFailClosed(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	changes, ranges, fromTx, toTx := makeV7TestDataset(1, 100, 100, 20)
	segRef, accRef, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: fromTx, ToTxNum: toTx, AggregationSteps: 1,
		Path: cfg.HistoryPath(fromTx, toTx),
	}, changes, ranges)
	if err != nil {
		t.Fatalf("writeHistoryKeyClusteredFiles: %v", err)
	}

	origSeg, err := os.ReadFile(filepath.Join(dir, segRef.Path))
	if err != nil {
		t.Fatal(err)
	}
	origAcc, err := os.ReadFile(filepath.Join(dir, accRef.Path))
	if err != nil {
		t.Fatal(err)
	}

	// Corrupt V7 header, footer, page directory, and compressed page payload.
	segOffsets := []struct {
		name string
		off  int
	}{
		{"header-magic", 2},
		{"header-dictDigest", 55},
		{"payload-page", int(historyKeyClusteredHeaderSize) + 8 + len(ranges)*int(stateDomainChangeBinaryTxRangeSize) + 10},
		{"page-dir", len(origSeg) - int(historyKeyClusteredFooterSize) - 10},
		{"footer-crc", len(origSeg) - 2},
	}
	for _, tc := range segOffsets {
		t.Run("seg-"+tc.name, func(t *testing.T) {
			subDir := t.TempDir()
			corrupt := append([]byte(nil), origSeg...)
			corrupt[tc.off] ^= 0x5a
			if err := os.MkdirAll(filepath.Dir(filepath.Join(subDir, segRef.Path)), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(subDir, segRef.Path), corrupt, 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(subDir, accRef.Path), origAcc, 0o644); err != nil {
				t.Fatal(err)
			}
			sRef := segRef
			sRef.Checksum = ""
			if err := checkStateDomainChangeBinarySegment(subDir, sRef); err == nil {
				t.Fatalf("expected failure for tampered seg at %s", tc.name)
			}
		})
	}

	// Corrupt V13 header, block directory, and key block payload.
	accOffsets := []struct {
		name string
		off  int
	}{
		{"acc-header-crc", 113},
		{"acc-dict-digest", 80},
		{"acc-key-payload", len(origAcc) - 10},
	}
	for _, tc := range accOffsets {
		t.Run("acc-"+tc.name, func(t *testing.T) {
			subDir := t.TempDir()
			corrupt := append([]byte(nil), origAcc...)
			corrupt[tc.off] ^= 0xa5
			if err := os.MkdirAll(filepath.Dir(filepath.Join(subDir, accRef.Path)), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(subDir, segRef.Path), origSeg, 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(subDir, accRef.Path), corrupt, 0o644); err != nil {
				t.Fatal(err)
			}
			aRef := accRef
			aRef.Checksum = ""
			if err := checkStateDomainChangeBinaryAccessorLayoutContext(ctx, subDir, aRef); err == nil {
				t.Fatalf("expected failure for tampered acc at %s", tc.name)
			}
		})
	}
}
