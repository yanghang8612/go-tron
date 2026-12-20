package snapshots

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func seedCompactRoutingTestSegments(t *testing.T, dir string, numSegs, keysPerSeg int) (*Manifest, []common.Address, [][]byte, [][]byte) {
	t.Helper()
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		t.Fatal("missing state-domain-change dataset config")
	}

	var (
		allRefs      []SegmentRef
		acctOwners   []common.Address
		storageKeys  [][]byte
		auxKeys      [][]byte
		hotOwner     common.Address
		hotSlot      [32]byte
		hotAuxAsset  = []byte("1002000")
		blk          = uint64(1)
		tx           = uint64(1)
	)
	hotOwner[0] = common.AddressPrefixMainnet
	hotOwner[20] = 0xfe
	hotSlot[31] = 0x77
	acctOwners = append(acctOwners, hotOwner)
	storageKeys = append(storageKeys, stateDomainChangeBinaryAccessorKey(&rawdb.StateDomainChange{
		FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: hotOwner, Generation: 1, Domain: kvdomains.ContractStorage, Key: hotSlot[:],
	}))
	auxKeys = append(auxKeys, stateDomainChangeBinaryAccessorKey(&rawdb.StateDomainChange{
		FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: hotOwner, Generation: 1, Domain: kvdomains.AccountAssetV2, Key: hotAuxAsset,
	}))

	for seg := 0; seg < numSegs; seg++ {
		db := rawdb.NewMemoryDatabase()
		segFromTx := tx
		for k := 0; k < keysPerSeg; k++ {
			var bhash common.Hash
			binary.BigEndian.PutUint64(bhash[24:], blk)
			sum := sha256.Sum256([]byte(fmt.Sprintf("crv2/%d/%d", seg, k)))
			var owner common.Address
			owner[0] = common.AddressPrefixMainnet
			copy(owner[1:], sum[:20])
			var slot [32]byte
			copy(slot[:], sum[:])

			rows := []*rawdb.StateDomainChange{
				{
					BlockNum: blk, BlockHash: bhash, TxNum: tx, Seq: 1,
					FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: owner,
					PrevExists: true, Prev: []byte{byte(seg), byte(k)},
				},
				{
					BlockNum: blk, BlockHash: bhash, TxNum: tx, Seq: 2,
					FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1,
					Domain: kvdomains.ContractStorage, Key: slot[:],
					PrevExists: true, Prev: slot[:8],
				},
				{
					BlockNum: blk, BlockHash: bhash, TxNum: tx, Seq: 3,
					FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1,
					Domain: kvdomains.AccountAssetV2, Key: []byte(fmt.Sprintf("%d", 1000000+k)),
					PrevExists: true, Prev: []byte{byte(seg), 0x01},
				},
			}
			// Touch hot multi-bucket keys in seg 0 and last seg (across bucket 0 and bucket 1!).
			if k == 0 && (seg == 0 || seg == numSegs-1) {
				rows = append(rows,
					&rawdb.StateDomainChange{
						BlockNum: blk, BlockHash: bhash, TxNum: tx, Seq: 4,
						FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: hotOwner,
						PrevExists: true, Prev: []byte{0xff, byte(seg)},
					},
					&rawdb.StateDomainChange{
						BlockNum: blk, BlockHash: bhash, TxNum: tx, Seq: 5,
						FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: hotOwner, Generation: 1,
						Domain: kvdomains.ContractStorage, Key: hotSlot[:],
						PrevExists: true, Prev: []byte{0xee, byte(seg)},
					},
					&rawdb.StateDomainChange{
						BlockNum: blk, BlockHash: bhash, TxNum: tx, Seq: 6,
						FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: hotOwner, Generation: 1,
						Domain: kvdomains.AccountAssetV2, Key: hotAuxAsset,
						PrevExists: true, Prev: []byte{0xdd, byte(seg)},
					},
				)
			}
			if k < 2 && seg%10 == 0 {
				acctOwners = append(acctOwners, owner)
				storageKeys = append(storageKeys, stateDomainChangeBinaryAccessorKey(rows[1]))
				auxKeys = append(auxKeys, stateDomainChangeBinaryAccessorKey(rows[2]))
			}
			if err := rawdb.WriteStateTxRange(db, blk, bhash, tx, tx); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStateDomainChangeBlockRows(db, rows); err != nil {
				t.Fatal(err)
			}
			blk++
			tx++
		}
		segToTx := tx - 1
		refs, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, segFromTx, segToTx, cfg.HistoryPath(segFromTx, segToTx))
		_ = db.Close()
		if err != nil {
			t.Fatalf("build history seg %d: %v", seg, err)
		}
		allRefs = append(allRefs, refs...)
	}
	m := NewManifest(1, tx-1, allRefs)
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	return loaded, acctOwners, storageKeys, auxKeys
}

func TestCompactRoutingV2_AllThreeFamiliesBuildCheckCacheUpgradeAndSavings(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	// 36 segments (> 32 so bucket 0 + bucket 1 are both populated) × 40 keys/seg = 1,440+ unique rows/family (> 1,024 rows -> multi-page!).
	manifest, acctOwners, storageKeys, auxKeys := seedCompactRoutingTestSegments(t, dir, 36, 40)

	// Step 1: Build legacy V1/V2 shards first (CompactRoutingV2Enabled=false).
	SetCompactRoutingV2Enabled(false)
	defer SetCompactRoutingV2Enabled(false)

	storPolicy := storageRoutingShardPolicy{maxSources: 128, targetRows: 1_000_000, targetBytes: 64 << 20}
	storV1, ok, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, manifest, 128, storageRoutingIdleDictionaryKeys, storPolicy, true)
	if err != nil || !ok {
		t.Fatalf("build legacy storage routing: ok=%v err=%v", ok, err)
	}
	auxV1, ok, err := buildAuxKVHistoryRoutingWithPolicy(ctx, dir, manifest, 128, hashedRoutingIdleDictionaryKeys, storPolicy, true)
	if err != nil || !ok {
		t.Fatalf("build legacy aux-kv routing: ok=%v err=%v", ok, err)
	}
	acctPolicy := accountRoutingShardPolicy{maxSources: 128, targetRows: 1_000_000, targetBytes: 64 << 20}
	acctV2, ok, err := buildAccountHistoryRoutingWithPolicy(ctx, dir, manifest, 128, accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys}, acctPolicy, true)
	if err != nil || !ok {
		t.Fatalf("build legacy account routing: ok=%v err=%v", ok, err)
	}
	if _, err := NewAggregator(dir).Integrate(manifest.VisibleTxStart, manifest.VisibleTxEnd, []SegmentRef{storV1, auxV1, acctV2}); err != nil {
		t.Fatalf("integrate legacy shards: %v", err)
	}

	// Capture legacy lookup oracle across present + missing keys.
	type lookupResult struct {
		bound uint64
		mask  uint64
		found bool
	}
	var absentOwner common.Address
	absentOwner[0] = common.AddressPrefixMainnet
	absentOwner[19] = 0x99
	acctQueryKeys := make([][]byte, 0, len(acctOwners)+1)
	for _, o := range acctOwners {
		acctQueryKeys = append(acctQueryKeys, stateDomainChangeBinaryAccessorKey(&rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: o}))
	}
	acctQueryKeys = append(acctQueryKeys, stateDomainChangeBinaryAccessorKey(&rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: absentOwner}))
	absentStorKey := stateDomainChangeBinaryAccessorKey(&rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: absentOwner, Generation: 1, Domain: kvdomains.ContractStorage, Key: bytes.Repeat([]byte{0x42}, 32)})
	storQueryKeys := append(append([][]byte(nil), storageKeys...), absentStorKey)
	absentAuxKey := stateDomainChangeBinaryAccessorKey(&rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: absentOwner, Generation: 1, Domain: kvdomains.AccountAssetV2, Key: []byte("9999999")})
	auxQueryKeys := append(append([][]byte(nil), auxKeys...), absentAuxKey)

	queryAll := func(storRef, auxRef, acctRef SegmentRef, cache *ImmutableReadCache) (storRes, auxRes, acctRes []lookupResult) {
		var sr hashedRoutingLookup
		var err error
		if cache != nil {
			sr, err = cache.acquireStorageRouting(ctx, dir, storRef)
		} else {
			sr, err = storageHistoryRoutingFamily.open(ctx, dir, storRef)
		}
		if err != nil {
			t.Fatalf("open storage %s: %v", storRef.Path, err)
		}
		defer sr.Close()
		for _, k := range storQueryKeys {
			b, m, f, err := sr.lookup(ctx, storageHistoryRoutingFamily.keyHash(k))
			if err != nil {
				t.Fatalf("storage lookup: %v", err)
			}
			storRes = append(storRes, lookupResult{b, m, f})
		}

		var ar hashedRoutingLookup
		if cache != nil {
			ar, err = cache.acquireAuxKVRouting(ctx, dir, auxRef)
		} else {
			ar, err = auxKVHistoryRoutingFamily.open(ctx, dir, auxRef)
		}
		if err != nil {
			t.Fatalf("open aux-kv %s: %v", auxRef.Path, err)
		}
		defer ar.Close()
		for _, k := range auxQueryKeys {
			b, m, f, err := ar.lookup(ctx, auxKVHistoryRoutingFamily.keyHash(k))
			if err != nil {
				t.Fatalf("aux-kv lookup: %v", err)
			}
			auxRes = append(auxRes, lookupResult{b, m, f})
		}

		var accR accountHistoryRoutingLookup
		if cache != nil {
			accR, err = cache.acquireAccountRouting(ctx, dir, acctRef)
		} else {
			accR, err = openAccountHistoryRouting(ctx, dir, acctRef)
		}
		if err != nil {
			t.Fatalf("open account %s: %v", acctRef.Path, err)
		}
		defer accR.Close()
		for _, k := range acctQueryKeys {
			b, m, f, err := accR.lookup(ctx, k)
			if err != nil {
				t.Fatalf("account lookup: %v", err)
			}
			acctRes = append(acctRes, lookupResult{b, m, f})
		}
		return storRes, auxRes, acctRes
	}
	wantStor, wantAux, wantAcct := queryAll(storV1, auxV1, acctV2, nil)
	// Confirm hot multi-bucket key has bits 0 and 1 set (mask == 0x3).
	if !wantStor[0].found || wantStor[0].mask != 0x3 || !wantAux[0].found || wantAux[0].mask != 0x3 || !wantAcct[0].found || wantAcct[0].mask != 0x3 {
		t.Fatalf("expected hot multi-bucket mask 0x3, got stor=%+v aux=%+v acct=%+v", wantStor[0], wantAux[0], wantAcct[0])
	}

	// Step 2: Dry-run streaming UpgradeRoutingV2Context.
	dry, err := UpgradeRoutingV2Context(ctx, dir, RoutingV2UpgradeOptions{DryRun: true})
	if err != nil {
		t.Fatalf("UpgradeRoutingV2Context(dry-run): %v", err)
	}
	if dry.TotalShards != 3 || dry.EligibleShards != 3 || dry.AlreadyCompact != 0 || dry.BytesBefore != storV1.Size+auxV1.Size+acctV2.Size {
		t.Fatalf("unexpected dry-run result: %+v", dry)
	}

	// Step 3: Real streaming upgrade (zero .kv rescans!).
	up, err := UpgradeRoutingV2Context(ctx, dir, RoutingV2UpgradeOptions{})
	if err != nil {
		t.Fatalf("UpgradeRoutingV2Context: %v", err)
	}
	if up.Upgraded != 3 || up.RemainingEligible != 0 || up.BytesAfter >= up.BytesBefore {
		t.Fatalf("unexpected upgrade result: %+v", up)
	}
	t.Logf("Compact Routing V2/V3 streaming upgrade: %d -> %d B (%.1f%% smaller)",
		up.BytesBefore, up.BytesAfter, 100*(1-float64(up.BytesAfter)/float64(up.BytesBefore)))
	if float64(up.BytesAfter) > float64(up.BytesBefore)*0.5 {
		t.Fatalf("expected >50%% routing byte savings, got %d -> %d B", up.BytesBefore, up.BytesAfter)
	}

	// Idempotent second run.
	again, err := UpgradeRoutingV2Context(ctx, dir, RoutingV2UpgradeOptions{})
	if err != nil {
		t.Fatalf("UpgradeRoutingV2Context(second): %v", err)
	}
	if again.EligibleShards != 0 || again.AlreadyCompact != 3 || again.Upgraded != 0 {
		t.Fatalf("unexpected second upgrade run: %+v", again)
	}

	mUp, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	var storV2, auxV2, acctV3 SegmentRef
	for _, r := range mUp.Segments {
		switch r.Kind {
		case SegmentStorageHistoryRouting:
			storV2 = r
		case SegmentAuxiliaryKVHistoryRouting:
			auxV2 = r
		case SegmentAccountHistoryRouting:
			acctV3 = r
		}
	}
	// Verify upgraded magics on disk.
	for _, tc := range []struct {
		ref   SegmentRef
		magic [8]byte
	}{
		{storV2, storageRoutingMagicV2},
		{auxV2, auxKVRoutingMagicV2},
		{acctV3, accountRoutingMagicV3},
	} {
		raw, err := os.ReadFile(filepath.Join(dir, tc.ref.Path))
		if err != nil || !bytes.Equal(raw[:8], tc.magic[:]) {
			t.Fatalf("magic check for %s failed: got %q err=%v", tc.ref.Path, string(raw[:min(8, len(raw))]), err)
		}
	}

	// Verify strict Check*HistoryRouting on all 3 upgraded compact shards!
	if err := CheckStorageHistoryRouting(dir, storV2); err != nil {
		t.Fatalf("CheckStorageHistoryRouting(V2): %v", err)
	}
	if err := CheckAuxKVHistoryRouting(dir, auxV2); err != nil {
		t.Fatalf("CheckAuxKVHistoryRouting(V2): %v", err)
	}
	if err := CheckAccountHistoryRouting(dir, acctV3); err != nil {
		t.Fatalf("CheckAccountHistoryRouting(V3): %v", err)
	}

	// Verify exact lookup parity via BOTH direct open AND ImmutableReadCache!
	immCache := newImmutableReadCache(dir, ImmutableReadCacheConfig{
		AccountRoutingPageBytes: 4 << 20,
		StorageRoutingPageBytes: 4 << 20,
		AuxKVRoutingPageBytes:   4 << 20,
	})
	defer immCache.Close()

	for _, cache := range []*ImmutableReadCache{nil, immCache, immCache} {
		gotStor, gotAux, gotAcct := queryAll(storV2, auxV2, acctV3, cache)
		for i := range wantStor {
			if gotStor[i] != wantStor[i] {
				t.Fatalf("storage lookup[%d] (cache=%v) mismatch: got %+v want %+v", i, cache != nil, gotStor[i], wantStor[i])
			}
		}
		for i := range wantAux {
			if gotAux[i] != wantAux[i] {
				t.Fatalf("aux-kv lookup[%d] (cache=%v) mismatch: got %+v want %+v", i, cache != nil, gotAux[i], wantAux[i])
			}
		}
		for i := range wantAcct {
			if gotAcct[i] != wantAcct[i] {
				t.Fatalf("account lookup[%d] (cache=%v) mismatch: got %+v want %+v", i, cache != nil, gotAcct[i], wantAcct[i])
			}
		}
	}

	// Step 4: Verify direct build with CompactRoutingV2Enabled=true + append-only extension.
	SetCompactRoutingV2Enabled(true)
	dirDirect := t.TempDir()
	mDirect, _, _, _ := seedCompactRoutingTestSegments(t, dirDirect, 6, 30)
	// First build covering sources [1..3], then append-only extend to [1..6].
	sources, err := collectAccountRoutingSources(ctx, mDirect)
	if err != nil {
		t.Fatal(err)
	}
	sFirst, ok, err := storageHistoryRoutingFamily.buildShard(ctx, dirDirect, sources, 1, sources[2].history.ToTxNum, 3, nil, storageRoutingIdleDictionaryKeys, 2, hashedRoutingShardMaxSources)
	if err != nil || !ok {
		t.Fatalf("direct compact storage first build: ok=%v err=%v", ok, err)
	}
	sOld, err := storageHistoryRoutingFamily.open(ctx, dirDirect, sFirst)
	if err != nil || sOld.metadata.compact == nil {
		t.Fatalf("open direct compact storage: compact=%v err=%v", sOld != nil && sOld.metadata.compact != nil, err)
	}
	sExt, ok, err := storageHistoryRoutingFamily.buildShard(ctx, dirDirect, sources, 1, sources[5].history.ToTxNum, 3, sOld, storageRoutingIdleDictionaryKeys, 2, hashedRoutingShardMaxSources)
	_ = sOld.Close()
	if err != nil || !ok {
		t.Fatalf("direct compact storage append-only extend: ok=%v err=%v", ok, err)
	}
	if _, err := NewAggregator(dirDirect).Integrate(mDirect.VisibleTxStart, mDirect.VisibleTxEnd, []SegmentRef{sExt}); err != nil {
		t.Fatal(err)
	}
	if err := CheckStorageHistoryRouting(dirDirect, sExt); err != nil {
		t.Fatalf("CheckStorageHistoryRouting(extended compact V2): %v", err)
	}

	aFirst, ok, err := buildAccountHistoryRoutingShard(ctx, dirDirect, sources, 1, sources[2].history.ToTxNum, 3, nil, accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys}, 2)
	if err != nil || !ok {
		t.Fatalf("direct compact account first build: ok=%v err=%v", ok, err)
	}
	aOld, err := openAccountHistoryRouting(ctx, dirDirect, aFirst)
	if err != nil || aOld.metadata.compact == nil {
		t.Fatalf("open direct compact account: compact=%v err=%v", aOld != nil && aOld.metadata.compact != nil, err)
	}
	aExt, ok, err := buildAccountHistoryRoutingShard(ctx, dirDirect, sources, 1, sources[5].history.ToTxNum, 3, aOld, accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys}, 2)
	_ = aOld.Close()
	if err != nil || !ok {
		t.Fatalf("direct compact account append-only extend: ok=%v err=%v", ok, err)
	}
	if _, err := NewAggregator(dirDirect).Integrate(mDirect.VisibleTxStart, mDirect.VisibleTxEnd, []SegmentRef{aExt}); err != nil {
		t.Fatal(err)
	}
	if err := CheckAccountHistoryRouting(dirDirect, aExt); err != nil {
		t.Fatalf("CheckAccountHistoryRouting(extended compact V3): %v", err)
	}
}

func TestCompactRoutingV2_CollisionMergeTamperFailClosedAndOvershootGuard(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
		t.Fatal(err)
	}

	// 1. Test 64-bit hash collision merging via compactRoutingCollapsingWriter:
	// two entries with identical keyHash64 must merge via max(bound) + OR(mask).
	ids := make([][32]byte, 40)
	sourceToTx := make([]uint64, 40)
	for i := range ids {
		ids[i][0] = byte(i + 1)
		sourceToTx[i] = uint64((i + 1) * 100)
	}
	dataFile, err := os.CreateTemp(filepath.Join(dir, "history"), ".cr-data-*.tmp")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dataFile.Close(); _ = os.Remove(dataFile.Name()) }()
	dirFile, err := os.CreateTemp(filepath.Join(dir, "history"), ".cr-dir-*.tmp")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dirFile.Close(); _ = os.Remove(dirFile.Name()) }()

	pw := newCompactRoutingPageWriter(40, bufio.NewWriter(dataFile), bufio.NewWriter(dirFile), errStorageRoutingCorrupt)
	cw := &compactRoutingCollapsingWriter{pw: pw, resolver: newCompactRoutingBoundResolver(sourceToTx)}
	// Colliding hash 0x1000: (bound=200, mask=0x1) + (bound=3500, mask=0x2) -> (bound=3500, mask=0x3).
	if err := cw.put(0x1000, 200, 0x1); err != nil {
		t.Fatal(err)
	}
	if err := cw.put(0x1000, 3500, 0x2); err != nil {
		t.Fatal(err)
	}
	if err := cw.put(0x2000, 500, 0x1); err != nil {
		t.Fatal(err)
	}
	if err := cw.finish(); err != nil {
		t.Fatal(err)
	}
	ref, err := finalizeCompactRoutingFile(ctx, dir, SegmentStorageHistoryRouting, "storage-routing", storageRoutingMagicV2, ids, sourceToTx, 1, 4000, pw, dirFile, dataFile, errStorageRoutingCorrupt)
	if err != nil {
		t.Fatal(err)
	}
	if ref.Rows != 2 {
		t.Fatalf("expected 2 collapsed rows, got %d", ref.Rows)
	}

	r, err := storageHistoryRoutingFamily.open(ctx, dir, ref)
	if err != nil {
		t.Fatal(err)
	}
	var kh1, kh2 [hashedRoutingKeyHashBytes]byte
	binary.BigEndian.PutUint64(kh1[:8], 0x1000)
	binary.BigEndian.PutUint64(kh2[:8], 0x2000)
	b1, m1, f1, err := r.lookup(ctx, kh1)
	if err != nil || !f1 || b1 != 3500 || m1 != 0x3 {
		t.Fatalf("collided lookup = (%d, 0x%x, %v, %v), want (3500, 0x3, true, nil)", b1, m1, f1, err)
	}
	b2, m2, f2, err := r.lookup(ctx, kh2)
	if err != nil || !f2 || b2 != 500 || m2 != 0x1 {
		t.Fatalf("second lookup = (%d, 0x%x, %v, %v), want (500, 0x1, true, nil)", b2, m2, f2, err)
	}
	_ = r.Close()

	// 2. Tamper fail-closed: flip a byte in metadata, directory page, and data page.
	orig, err := os.ReadFile(filepath.Join(dir, ref.Path))
	if err != nil {
		t.Fatal(err)
	}
	cm, err := decodeCompactRoutingHeader(orig[:compactRoutingHeaderBytes], storageRoutingMagicV2, ref, errStorageRoutingCorrupt)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		off  uint64
		at   string
	}{
		{"metadata_source", compactRoutingHeaderBytes + 5, "open"},
		{"directory_page", cm.dirOffset() + 10, "lookup"},
		{"data_page", cm.dataOffset(), "lookup"},
	} {
		t.Run("tamper_"+tc.name, func(t *testing.T) {
			corrupted := append([]byte(nil), orig...)
			corrupted[tc.off] ^= 0xff
			badPath := filepath.Join("history", "tamper-"+tc.name+".route")
			if err := os.WriteFile(filepath.Join(dir, badPath), corrupted, 0o644); err != nil {
				t.Fatal(err)
			}
			badRef := ref
			badRef.Path = badPath
			rd, openErr := storageHistoryRoutingFamily.open(ctx, dir, badRef)
			if tc.at == "open" {
				if openErr == nil {
					_ = rd.Close()
					t.Fatalf("expected open failure for %s tamper", tc.name)
				}
				return
			}
			if openErr != nil {
				t.Fatalf("unexpected open error for %s: %v", tc.name, openErr)
			}
			defer rd.Close()
			if _, _, _, lookupErr := rd.lookup(ctx, kh1); lookupErr == nil {
				t.Fatalf("expected lookup failure for %s tamper", tc.name)
			}
		})
	}

	// 3. Overshoot guard caps idle 128M dictionary-key admission at 2 * targetRows.
	defPolicy := defaultHashedRoutingShardPolicy()
	capped := hashedRoutingBuildAdmissionBudget(hashedRoutingIdleDictionaryKeys, defPolicy)
	if capped != defPolicy.targetRows*2 {
		t.Fatalf("hashedRoutingBuildAdmissionBudget = %d, want %d", capped, defPolicy.targetRows*2)
	}
	appCapped := hashedRoutingAppendAdmissionBudget(capped, 15_000_000)
	if appCapped != capped-15_000_000 {
		t.Fatalf("hashedRoutingAppendAdmissionBudget = %d, want %d", appCapped, capped-15_000_000)
	}

	// 4. Byte-budgeted routing leaf LRU strictly enforces maxBytes using cap(raw)
	// across variable-size compact pages, evictPath, retainShards, and reset.
	lru := newAccountRoutingPageLRUBytes(16 << 10) // 16 KiB budget
	shardA := immutableAccountRoutingKey{path: "history/a.route"}
	shardB := immutableAccountRoutingKey{path: "history/b.route"}
	for i := uint64(0); i < 6; i++ {
		page := make([]byte, 7300) // ~7.3 KiB compact decoded page
		lru.put(immutableAccountPageKey{shard: shardA, index: i}, "/phys/a", page)
		if lru.usedBytes > lru.maxBytes {
			t.Fatalf("byte-budgeted leaf LRU exceeded budget: used=%d > max=%d", lru.usedBytes, lru.maxBytes)
		}
	}
	if lru.order.Len() > 2 {
		t.Fatalf("expected <= 2 compact 7.3 KiB pages inside 16 KiB budget, got %d (used=%d)", lru.order.Len(), lru.usedBytes)
	}
	lru.put(immutableAccountPageKey{shard: shardB, index: 0}, "/phys/b", make([]byte, 4096))
	lru.evictPath("history/a.route", "/phys/a")
	if lru.usedBytes != 4096 || lru.order.Len() != 1 {
		t.Fatalf("after evictPath: len=%d used=%d, want 1 / 4096", lru.order.Len(), lru.usedBytes)
	}
	lru.retainShards(map[immutableAccountRoutingKey]struct{}{})
	if lru.usedBytes != 0 || lru.order.Len() != 0 {
		t.Fatalf("after retainShards(empty): len=%d used=%d, want 0 / 0", lru.order.Len(), lru.usedBytes)
	}

	// 5. withCompactRoutingV2 overrides global flag cleanly per context.
	SetCompactRoutingV2Enabled(false)
	if !compactRoutingV2EnabledForContext(withCompactRoutingV2(ctx, true)) {
		t.Fatal("expected withCompactRoutingV2(true) to override global false")
	}
	SetCompactRoutingV2Enabled(true)
	defer SetCompactRoutingV2Enabled(false)
	if compactRoutingV2EnabledForContext(withCompactRoutingV2(ctx, false)) {
		t.Fatal("expected withCompactRoutingV2(false) to override global true")
	}

	// 6. hasPotentialRoutingV2Upgrade is manifest-only (does not open files pre-admission).
	probeRunner := &Runner{
		cfg: Config{
			Dir:              filepath.Join(t.TempDir(), "nonexistent-dir"),
			HistoryDataset:   SegmentDatasetStateDomainChange,
			CompactRoutingV2: true,
		},
	}
	probeManifest := &Manifest{
		Generation: 5,
		Segments: []SegmentRef{{
			Dataset:   SegmentDatasetStateDomainChange,
			Kind:      SegmentStorageHistoryRouting,
			FromTxNum: 1,
			ToTxNum:   100,
			Path:      "history/missing-shard.route",
		}},
	}
	if !probeRunner.hasPotentialRoutingV2Upgrade(probeManifest, false) {
		t.Fatal("expected manifest-only hasPotentialRoutingV2Upgrade=true without opening files")
	}

	// 7. Targeted retired routing cleanup deletes newly retired ref even when >2048
	// earlier retired entries precede it in manifest.Retired.
	retDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(retDir, "history"), 0o755); err != nil {
		t.Fatal(err)
	}
	targetBytes := append(append([]byte(nil), storageRoutingMagicV2[:]...), []byte("-retired-compact-routing-payload")...)
	targetSum := checksumBytes(targetBytes)
	targetDigest, _ := snapshotChecksumDigest(targetSum)
	targetRel := fmt.Sprintf("history/storage-routing-1-100-%s.route", targetDigest)
	targetAbs := filepath.Join(retDir, targetRel)
	if err := os.WriteFile(targetAbs, targetBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	targetRef := SegmentRef{
		Dataset:      SegmentDatasetStateDomainChange,
		Kind:         SegmentStorageHistoryRouting,
		FromTxNum:    1,
		ToTxNum:      100,
		Path:         targetRel,
		Size:         uint64(len(targetBytes)),
		Checksum:     targetSum,
		LookupRoot: targetSum,
		Rows:         1,
	}
	retManifest := NewManifest(1, 100, nil)
	for i := 0; i < historyRoutingRetiredScanLimit+16; i++ {
		retManifest.Retired = append(retManifest.Retired, SegmentRef{
			Dataset:   SegmentDatasetStateDomainChange,
			Kind:      SegmentHistory,
			FromTxNum: uint64(i + 1),
			ToTxNum:   uint64(i + 1),
			Path:      fmt.Sprintf("history/000000-%06d.seg", i),
			Size:      1,
			Checksum:  targetSum,
		})
	}
	retManifest.Retired = append(retManifest.Retired, targetRef)
	if err := PublishManifest(retDir, retManifest); err != nil {
		t.Fatal(err)
	}
	cleanRes, err := pruneSpecificRetiredHistoryRoutingContext(ctx, retDir, targetRef)
	if err != nil {
		t.Fatalf("pruneSpecificRetiredHistoryRoutingContext: %v", err)
	}
	if cleanRes.FilesDeleted != 1 || cleanRes.Deferred {
		t.Fatalf("expected targeted cleanup to delete 1 file beyond 2048 cursor window, got %+v", cleanRes)
	}
	if _, statErr := os.Stat(targetAbs); !os.IsNotExist(statErr) {
		t.Fatalf("expected retired routing file %q deleted, statErr=%v", targetAbs, statErr)
	}
}
