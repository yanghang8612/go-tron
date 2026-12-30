package snapshots

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestManifestSyncWaitsForRenameAndRetriesFailure(t *testing.T) {
	dir := t.TempDir()
	entered := make(chan struct{})
	unblock := make(chan struct{})
	previousRename, previousSync := testBeforeManifestRenameHook, testWriteManifestPostRenameSyncHook
	defer func() {
		testBeforeManifestRenameHook = previousRename
		testWriteManifestPostRenameSyncHook = previousSync
	}()
	testBeforeManifestRenameHook = func(string, string) { close(entered); <-unblock }
	calls := 0
	failure := errors.New("post-rename sync failure")
	testWriteManifestPostRenameSyncHook = func(string) error {
		calls++
		if calls == 1 {
			return failure
		}
		return nil
	}
	published := make(chan error, 1)
	go func() { published <- PublishManifest(dir, NewManifest(0, 0, nil)) }()
	<-entered
	synced := make(chan error, 1)
	go func() { synced <- EnsureManifestDirSynced(dir) }()
	select {
	case err := <-synced:
		close(unblock)
		<-published
		t.Fatalf("sync passed pending rename: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(unblock)
	if err := <-published; !errors.Is(err, failure) {
		t.Fatalf("publish failure: %v", err)
	}
	if err := <-synced; err != nil || calls != 2 {
		t.Fatalf("sync retry: %d %v", calls, err)
	}
}

func TestAggregatorChainIdentityAtFirstPublication(t *testing.T) {
	id := chainFreezerTestIdentity()
	for _, latest := range []bool{true, false} {
		dir := t.TempDir()
		a := NewAggregator(dir)
		if latest {
			db := rawdb.NewMemoryDatabase()
			defer db.Close()
			hash := common.Hash{1}
			if err := rawdb.WriteStateTxRange(db, 1, hash, 1, 1); err != nil {
				t.Fatal(err)
			}
			seedTestMuHashHead(t, db, 1, 1, hash)
			if _, err := a.BuildLatest(db, AggregatorBuildOptions{ExpectedChain: &id, FromTxNum: 1, ToTxNum: 1}); err != nil {
				t.Fatal(err)
			}
		} else {
			src := openChainFreezerTestStore(t, t.TempDir())
			defer src.Close()
			appendChainFreezerRawRows(t, src, []chainFreezerRawTestRow{{block: canonicalBoundaryTestBlock(t, 0)}})
			if _, err := a.BuildChainFreezerWithOptions(src, 0, 0, AggregatorBuildChainFreezerOptions{ExpectedChain: &id}); err != nil {
				t.Fatal(err)
			}
		}
		m, err := LoadProductionManifest(dir)
		if err != nil || m.Chain == nil || *m.Chain != id {
			t.Fatalf("first publication: %+v %v", m, err)
		}
	}
}

func TestCatalogExcludesRetiredAndAllowsMetadataSweep(t *testing.T) {
	dir, id, _ := writeVerifiableHistoryManifest(t)
	m, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "latest"), 0755); err != nil {
		t.Fatal(err)
	}
	m.Retired = []SegmentRef{retiredMetadataTestRef("latest/gone.json", 1)}
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PublishSignedSnapshotCatalog(dir, priv); err != nil {
		t.Fatal(err)
	}
	_, generation, _, err := VerifySignedSnapshotCatalogManifest(dir, id, []ed25519.PublicKey{pub})
	if err != nil || len(generation.Retired) != 0 {
		t.Fatalf("published retired refs: %+v %v", generation, err)
	}
	got := retiredMetadataPrepareTest(t, dir, m, retiredMetadataSweepCursor{}, 32, retiredMetadataOS)
	if got.Removed != 1 || len(got.Manifest.Retired) != 0 {
		t.Fatalf("metadata sweep: %+v", got)
	}
}

func TestHistoryNoOpPublicationReclaimsOnlyNewOutputs(t *testing.T) {
	dir := t.TempDir()
	refs, _ := buildManyBinaryTxRangeSegments(t, dir, 0, 1, 1)
	published := NewManifest(1, 2, refs)
	if err := PublishManifest(dir, published); err != nil {
		t.Fatal(err)
	}
	scope := newPendingOutputScope(dir)
	ctx := withExistingPendingOutputScope(t.Context(), scope)
	seg, _, bt, err := writeLatestBinarySegmentWithCompanionsContext(ctx, dir, SegmentRef{Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest, FromTxNum: 1, ToTxNum: 2, Path: "latest/orphan.seg"}, func(func(LatestEntry) error) error { return nil }, false)
	if err != nil {
		t.Fatal(err)
	}
	finishHistoryPublication(t.Context(), dir, scope, published, []SegmentRef{seg, bt})
	for _, ref := range []SegmentRef{seg, bt} {
		if _, err := os.Stat(filepath.Join(dir, ref.Path)); !os.IsNotExist(err) {
			t.Fatalf("orphan retained %s: %v", ref.Path, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, refs[0].Path)); err != nil {
		t.Fatal(err)
	}
}

func TestHistoryCompactionDefaultSourceLimit(t *testing.T) {
	dir := t.TempDir()
	refs, _ := buildManyBinaryTxRangeSegments(t, dir, 0, 65, 1)
	if err := PublishManifest(dir, NewManifest(1, 130, refs)); err != nil {
		t.Fatal(err)
	}
	res, err := CompactHistoryDomain(dir, SegmentDatasetStateDomainChange, CompactionConfig{MaxSteps: 128})
	if err != nil || !res.Merged || res.InputSources == 0 || res.InputSources > 64 {
		t.Fatalf("default merge sources: %d %v", res.InputSources, err)
	}
}

func TestMaintenanceRoutingRepairsCrossShardCompaction(t *testing.T) {
	if DefaultMaintRoutingMaxNewSource != 2048 || hashedRoutingIdleMaxNewSources != 2048 || accountRoutingIdleMaxNewSources != 2048 || systemHistoryRoutingMaxNewSources != 64 {
		t.Fatal("incorrect routing source budgets")
	}
	dir := t.TempDir()
	owner := p5TestAccountAddr(123)
	changes := func(tx uint64) []*rawdb.StateDomainChange {
		var rows []*rawdb.StateDomainChange
		for _, domain := range []kvdomains.KVDomain{0, kvdomains.ContractStorage, kvdomains.ContractMetadata} {
			row := &rawdb.StateDomainChange{Owner: owner, FlatDomain: rawdb.StateFlatDomainAccountLatest, BlockNum: tx, BlockHash: common.Hash{byte(tx)}, TxNum: tx, Seq: uint64(len(rows) + 1)}
			if domain != 0 {
				row.FlatDomain = rawdb.StateFlatDomainKVLatest
				row.Domain = domain
				row.Key = common.Hash{byte(tx)}.Bytes()
			}
			rows = append(rows, row)
		}
		return rows
	}
	first := writeFastV6TestSegment(t, dir, 1, 1, changes(1)...)
	merged := writeFastV6TestSegment(t, dir, 1, 2, append(changes(1), changes(2)...)...)
	for _, build := range []func(context.Context, string, *Manifest, int) (SegmentRef, bool, error){BuildAccountHistoryRoutingContext, BuildStorageHistoryRoutingContext, BuildAuxKVHistoryRoutingContext} {
		old, ok, err := build(t.Context(), dir, NewManifest(1, 1, first), 2048)
		if err != nil || !ok {
			t.Fatalf("old shard: %+v %v", old, err)
		}
		m := NewManifest(1, 2, append(merged, old))
		ref, ok, err := build(t.Context(), dir, m, 2048)
		if err != nil || !ok || ref.FromTxNum != 1 || ref.ToTxNum != 2 {
			t.Fatalf("crossing %s shard: %+v %v", old.Kind, ref, err)
		}
		if err := applyHistoryRoutingUpdate(m, ref); err != nil {
			t.Fatal(err)
		}
		if err := m.Validate(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMaintenanceMetadataRepairSplitsOverlappingPages(t *testing.T) {
	dir := t.TempDir()
	const edge = 1025
	const last = 2050
	// Only the crossing pair needs a dictionary. The surviving source IDs
	// must be carried forward from the verified pages without reopening files.
	refs := writeFastV6TestSegment(t, dir, edge, edge+1, binaryStateDomainChange(edge, edge, 1, "k"))
	pages := [2]map[[32]byte]metadataSourceFilter{{}, {}}
	for tx := uint64(1); tx <= last; tx++ {
		if tx == edge || tx == edge+1 {
			continue
		}
		h, a := refs[0], refs[1]
		h.FromTxNum, h.ToTxNum, a.FromTxNum, a.ToTxNum = tx, tx, tx, tx
		h.Path = fmt.Sprintf("history/h-%d.seg", tx)
		a.Path = fmt.Sprintf("history/h-%d.kv", tx)
		refs = append(refs, h, a)
		pages[(tx-1)/edge][systemHistoryRoutingPairID(h, a)] = metadataSourceFilter{}
	}
	for i, rows := range pages {
		page, ok, err := writeMetadataHistoryRoutingPage(t.Context(), dir, uint64(i*edge+1), uint64((i+1)*edge), rows)
		if err != nil || !ok {
			t.Fatalf("page %d: %v", i, err)
		}
		refs = append(refs, page)
	}
	m := NewManifest(1, last, refs)
	repaired, err := buildMaintenanceMetadataPages(t.Context(), dir, m, 2048)
	if err != nil || len(repaired) != 2 || repaired[0].Rows+repaired[1].Rows != last-1 {
		t.Fatalf("metadata split: %+v %v", repaired, err)
	}
	for _, page := range repaired {
		if _, err := readMetadataHistoryRouting(t.Context(), dir, page); err != nil {
			t.Fatal(err)
		}
		if err := applyHistoryRoutingUpdate(m, page); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
}
