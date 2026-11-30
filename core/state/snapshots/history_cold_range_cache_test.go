package snapshots

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func TestHistoryColdRangeCacheHitsAbsenceExtensionAndEpochReset(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()

	ownerHit := common.Address{0x41, 0x01}
	ownerAbsent := common.Address{0x41, 0x02}
	ownerOther := common.Address{0x41, 0x03}
	// Identical 20-byte AccountID as ownerHit, distinct 21-byte prefix.
	ownerHitAliased := common.Address{0xa0, 0x01}

	writeBlock := func(tx uint64, rows ...*rawdb.StateDomainChange) []SegmentRef {
		if err := rawdb.WriteStateTxRange(db, tx, common.Hash{byte(tx)}, tx, tx); err != nil {
			t.Fatal(err)
		}
		for i, r := range rows {
			r.BlockNum = tx
			r.BlockHash = common.Hash{byte(tx)}
			r.TxNum = tx
			r.Seq = uint64(i)
			if err := rawdb.WriteStateDomainChange(db, r); err != nil {
				t.Fatal(err)
			}
		}
		built, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, tx, tx, fmt.Sprintf("history/state-domain-change-cold-cache-%d.seg", tx))
		if err != nil {
			t.Fatal(err)
		}
		return built
	}

	var refs []SegmentRef
	refs = append(refs, writeBlock(1, &rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: ownerHit, PrevExists: true, Prev: []byte("t1")})...)
	refs = append(refs, writeBlock(2, &rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: ownerOther, PrevExists: true, Prev: []byte("other-t2")})...)
	refs = append(refs, writeBlock(3, &rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: ownerHit, PrevExists: true, Prev: []byte("t3")})...)

	m1 := NewManifest(1, 3, refs)
	m1.HistoryStagingResetEpoch = 7
	if err := PublishManifest(dir, m1); err != nil {
		t.Fatal(err)
	}

	cache := NewHistoryColdRangeCache()
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetColdRangeCache(cache)

	// Query [2..3] via pinned view: ownerHit hits at tx=3, ownerAbsent is absent in [2..3].
	p1, rel1, err := mgr.PinHistoryReadView()
	if err != nil {
		t.Fatal(err)
	}
	// Keep an older pinned view open across cold publication to ensure it does not wipe the cache.
	pOld, relOld, err := mgr.PinHistoryReadView()
	if err != nil {
		rel1()
		t.Fatal(err)
	}
	defer relOld()
	queries := []StateHistoryQuery{
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: ownerHit},
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: ownerAbsent},
	}
	got1, err := p1.FirstStateDomainChangesContext(context.Background(), 2, 10, queries)
	rel1()
	if err != nil {
		t.Fatal(err)
	}
	if got1[0] == nil || !bytes.Equal(got1[0].Prev, []byte("t3")) || got1[1] != nil {
		t.Fatalf("initial cold lookup mismatch: got0=%+v got1=%+v", got1[0], got1[1])
	}

	// Publish new cold segment tx=4 with change for ownerAbsent, while temporarily chmod 0 on segment 2..3
	// so any cold scan back into tx 2 or tx 3 would immediately fail with EACCES!
	refs = append(refs, writeBlock(4, &rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: ownerAbsent, PrevExists: true, Prev: []byte("absent-hit-t4")})...)
	m2 := NewManifest(1, 4, refs)
	m2.HistoryStagingResetEpoch = 7
	if err := PublishManifest(dir, m2); err != nil {
		t.Fatal(err)
	}

	var lockedPaths []string
	for _, r := range m1.Segments {
		if r.FromTxNum >= 2 && r.ToTxNum <= 3 {
			p := filepath.Join(dir, r.Path)
			if err := os.Chmod(p, 0); err != nil {
				t.Fatal(err)
			}
			lockedPaths = append(lockedPaths, p)
		}
	}
	defer func() {
		for _, p := range lockedPaths {
			_ = os.Chmod(p, 0o600)
		}
	}()

	p2, rel2, err := mgr.PinHistoryReadView()
	if err != nil {
		t.Fatal(err)
	}
	// ownerHit reuses hit at tx=3; ownerAbsent extends from 4..4 only (never reopens locked tx 2..3!).
	got2, err := p2.FirstStateDomainChangesContext(context.Background(), 2, 10, queries)
	if err != nil {
		rel2()
		t.Fatalf("expected cold range cache to skip already-proved tx 2..3, got err: %v", err)
	}
	if got2[0] == nil || !bytes.Equal(got2[0].Prev, []byte("t3")) || got2[1] == nil || !bytes.Equal(got2[1].Prev, []byte("absent-hit-t4")) {
		rel2()
		t.Fatalf("extended cold lookup mismatch: %+v", got2)
	}

	// Querying the older pinned view (coldMaxTx=3) after p2 must NOT wipe the cache; p2 must still hit cache without reopening locked segments 2..3.
	gotOld, err := pOld.FirstStateDomainChangesContext(context.Background(), 2, 10, queries)
	if err != nil {
		rel2()
		t.Fatalf("older pinned view lookup failed: %v", err)
	}
	if gotOld[0] == nil || !bytes.Equal(gotOld[0].Prev, []byte("t3")) || gotOld[1] != nil {
		rel2()
		t.Fatalf("older pinned view lookup mismatch: %+v", gotOld)
	}
	got2Again, err := p2.FirstStateDomainChangesContext(context.Background(), 2, 10, queries)
	if err != nil {
		rel2()
		t.Fatalf("post-old-pin lookup failed (cache wiped?): %v", err)
	}
	if got2Again[0] == nil || !bytes.Equal(got2Again[0].Prev, []byte("t3")) || got2Again[1] == nil || !bytes.Equal(got2Again[1].Prev, []byte("absent-hit-t4")) {
		rel2()
		t.Fatalf("post-old-pin lookup mismatch: %+v", got2Again)
	}

	// Restore file modes before testing aliased-owner isolation and epoch invalidation.
	for _, p := range lockedPaths {
		if err := os.Chmod(p, 0o600); err != nil {
			rel2()
			t.Fatal(err)
		}
	}
	lockedPaths = nil

	// While ownerHit is hot in cache, querying ownerHitAliased (same 20-byte AccountID, distinct 0xa0 prefix)
	// must NOT hit ownerHit's cached entry and must return nil.
	gotAlias, err := p2.FirstStateDomainChangesContext(context.Background(), 2, 10, []StateHistoryQuery{{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: ownerHitAliased}})
	rel2()
	if err != nil || gotAlias[0] != nil {
		t.Fatalf("21-byte owner prefix isolation violated: gotAlias=%+v err=%v", gotAlias, err)
	}

	// Epoch bump clears cache cleanly.
	m3 := NewManifest(1, 4, refs)
	m3.HistoryStagingResetEpoch = 8
	if err := PublishManifest(dir, m3); err != nil {
		t.Fatal(err)
	}
	p3, rel3, err := mgr.PinHistoryReadView()
	if err != nil {
		t.Fatal(err)
	}
	got3, err := p3.FirstStateDomainChangesContext(context.Background(), 2, 4, []StateHistoryQuery{
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: ownerOther},
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: ownerHit},
	})
	rel3()
	if err != nil || got3[0] == nil || !bytes.Equal(got3[0].Prev, []byte("other-t2")) || got3[1] == nil || !bytes.Equal(got3[1].Prev, []byte("t3")) {
		t.Fatalf("post-epoch-reset lookup failed: %+v err=%v", got3, err)
	}
}
