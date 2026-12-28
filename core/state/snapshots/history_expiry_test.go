package snapshots

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func buildTestV7SegmentRange(t *testing.T, dir string, fromBlock, toBlock, startTx uint64) ([]SegmentRef, uint64) {
	t.Helper()
	j, err := archivejournal.Open(archivejournal.Config{
		Dir:          filepath.Join(t.TempDir(), "j"),
		StateEnabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	owner := testJournalAddr(common.AddressPrefixMainnet, byte(fromBlock%251+1))
	tx := startTx
	frames := make([]archivejournal.FlushedBlockFrames, 0, toBlock-fromBlock+1)
	for blk := fromBlock; blk <= toBlock; blk++ {
		h := common.Hash{byte(blk >> 8), byte(blk)}
		beginTx := tx
		rows := []*rawdb.StateDomainChange{
			{
				BlockNum:   blk,
				BlockHash:  h,
				TxNum:      tx,
				Seq:        1,
				FlatDomain: rawdb.StateFlatDomainAccountLatest,
				Owner:      owner,
				PrevExists: true,
				Prev:       []byte("acc-prev"),
			},
			{
				BlockNum:   blk,
				BlockHash:  h,
				TxNum:      tx + 1,
				Seq:        2,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Generation: 0,
				Domain:     kvdomains.ContractStorage,
				Key:        []byte{byte(blk >> 8), byte(blk)},
				PrevExists: true,
				Prev:       []byte("slot-prev"),
			},
		}
		endTx := tx + 1
		tx += 2
		f, err := archivejournal.EncodeStateBlockFrame(&rawdb.StateTxRange{
			BlockNum:   blk,
			BlockHash:  h,
			BeginTxNum: beginTx,
			EndTxNum:   endTx,
		}, rows)
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, archivejournal.FlushedBlockFrames{BlockNum: blk, StateFrame: f})
	}
	if err := j.AppendBlockFrames(frames); err != nil {
		t.Fatal(err)
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatal(err)
	}
	h, sealed, err := j.SealActiveStateIfNonEmpty()
	if err != nil || !sealed {
		t.Fatalf("SealActiveStateIfNonEmpty: sealed=%v err=%v", sealed, err)
	}
	defer h.Release()

	refs, err := BuildV7HistoryFromJournalExtent(context.Background(), h, dir, 2)
	if err != nil {
		t.Fatalf("BuildV7HistoryFromJournalExtent [%d..%d]: %v", fromBlock, toBlock, err)
	}
	return refs, tx
}

func TestHistoryExpiry_RollingPrefixRoutingAndPhysicalUnlink(t *testing.T) {
	dir := t.TempDir()
	pub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:            dir,
		CoalesceWindow: -1,
	})
	if err := pub.Start(); err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	// Build & publish 4 contiguous V7+V13 segments: [1..10], [11..20], [21..30], [31..40].
	var (
		allSegs  [][]SegmentRef
		txCursor = uint64(1)
	)
	for i := 0; i < 4; i++ {
		fromBlk := uint64(i*10 + 1)
		toBlk := fromBlk + 9
		refs, nextTx := buildTestV7SegmentRange(t, dir, fromBlk, toBlk, txCursor)
		allSegs = append(allSegs, refs)
		txCursor = nextTx

		_, err := pub.Publish(context.Background(), ManifestMutation{
			Lane:         maintenance.LaneStateHistory,
			Kind:         MutationAddHistory,
			Priority:     PublishImmediate,
			NewSegments:  refs,
			VisibleTxEnd: refs[0].ToTxNum,
		})
		if err != nil {
			t.Fatalf("publish seg %d: %v", i, err)
		}
	}

	// Build an account history routing shard spanning [seg0..seg3] so we verify
	// rolling expiry also retires stale routing shards with FromTxNum < VisibleTxStart.
	mBefore, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	routeRef, routeBuilt, err := BuildAccountHistoryRoutingContext(context.Background(), dir, mBefore, 64)
	if err != nil || !routeBuilt {
		t.Fatalf("BuildAccountHistoryRoutingContext: built=%v err=%v", routeBuilt, err)
	}
	mBefore, err = pub.Publish(context.Background(), ManifestMutation{
		Lane:            maintenance.LaneColdCompaction,
		Kind:            MutationUpdateRouting,
		Priority:        PublishImmediate,
		NewSegments:     []SegmentRef{routeRef},
		RequireExisting: true,
		Apply: func(next *Manifest) error {
			return applyHistoryRoutingUpdate(next, routeRef)
		},
	})
	if err != nil {
		t.Fatalf("publish routing: %v", err)
	}
	genBefore := mBefore.Generation

	// 1. Cutoff=21 expires seg0 [1..10] and seg1 [11..20], keeps seg2 [21..30] and seg3 [31..40].
	exp1, err := ExpireHistoryBeforeBlock(context.Background(), dir, pub, 21, PublishImmediate)
	if err != nil {
		t.Fatalf("ExpireHistoryBeforeBlock(21): %v", err)
	}
	if exp1.ExpiredHistorySegments != 2 {
		t.Fatalf("ExpiredHistorySegments = %d, want 2", exp1.ExpiredHistorySegments)
	}
	if exp1.RetiredRoutingSegments != 1 {
		t.Fatalf("RetiredRoutingSegments = %d, want 1", exp1.RetiredRoutingSegments)
	}
	if !exp1.HasExpiredThroughBlock || exp1.ExpiredThroughBlock != 20 {
		t.Fatalf("ExpiredThroughBlock = %d (has=%v), want 20", exp1.ExpiredThroughBlock, exp1.HasExpiredThroughBlock)
	}
	if exp1.NewVisibleTxStart != allSegs[2][0].FromTxNum {
		t.Fatalf("NewVisibleTxStart = %d, want seg2.FromTxNum=%d", exp1.NewVisibleTxStart, allSegs[2][0].FromTxNum)
	}
	if exp1.Manifest.Generation != genBefore+1 {
		t.Fatalf("generation = %d, want %d", exp1.Manifest.Generation, genBefore+1)
	}
	if err := exp1.Manifest.Validate(); err != nil {
		t.Fatalf("expired manifest Validate: %v", err)
	}
	if err := exp1.Manifest.ValidateProduction(); err != nil {
		t.Fatalf("expired manifest ValidateProduction: %v", err)
	}

	// Verify retired expired files are safely unlinked by PruneRetiredSegmentFiles
	// while surviving segments [21..40] remain fully readable.
	pruneRes, err := PruneRetiredSegmentFiles(dir)
	if err != nil {
		t.Fatalf("PruneRetiredSegmentFiles: %v", err)
	}
	if pruneRes.FilesDeleted != 5 { // 2 seg + 2 kv + 1 routing
		t.Fatalf("FilesDeleted = %d, want 5", pruneRes.FilesDeleted)
	}
	for _, expiredRef := range append(allSegs[0], allSegs[1]...) {
		if _, err := os.Stat(filepath.Join(dir, expiredRef.Path)); !os.IsNotExist(err) {
			t.Fatalf("expected expired file %q unlinked, err=%v", expiredRef.Path, err)
		}
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager after expiry: %v", err)
	}
	defer mgr.Close()
	if tr, found, err := mgr.StateTxRangeForBlock(25); err != nil || !found || tr.BlockNum != 25 {
		t.Fatalf("surviving block 25 lookup failed: tr=%+v found=%v err=%v", tr, found, err)
	}

	// 2. Re-running with same cutoff=21 is an idempotent no-op (no manifest rewrite).
	expNoop, err := ExpireHistoryBeforeBlock(context.Background(), dir, pub, 21, PublishImmediate)
	if err != nil {
		t.Fatalf("idempotent ExpireHistoryBeforeBlock(21): %v", err)
	}
	if expNoop.ExpiredHistorySegments != 0 {
		t.Fatalf("expected 0 expired on idempotent re-run, got %d", expNoop.ExpiredHistorySegments)
	}
	mCheck, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if mCheck.Generation != exp1.Manifest.Generation {
		t.Fatalf("expected no manifest rewrite on no-op expiry: gen %d -> %d", exp1.Manifest.Generation, mCheck.Generation)
	}

	// 3. Cutoff=100 expires ALL remaining segments [21..40] cleanly and allows
	// subsequent publication of [41..50] at VisibleTxStart.
	expAll, err := ExpireHistoryBeforeBlock(context.Background(), dir, pub, 100, PublishImmediate)
	if err != nil {
		t.Fatalf("ExpireHistoryBeforeBlock(100): %v", err)
	}
	if expAll.ExpiredHistorySegments != 2 {
		t.Fatalf("ExpiredHistorySegments(all) = %d, want 2", expAll.ExpiredHistorySegments)
	}
	wantNextStart := allSegs[3][0].ToTxNum + 1
	if expAll.NewVisibleTxStart != wantNextStart || expAll.NewVisibleTxEnd != wantNextStart {
		t.Fatalf("full expiry visible range = [%d,%d], want [%d,%d]",
			expAll.NewVisibleTxStart, expAll.NewVisibleTxEnd, wantNextStart, wantNextStart)
	}

	seg4Refs, _ := buildTestV7SegmentRange(t, dir, 41, 50, txCursor)
	pubAfter, err := pub.Publish(context.Background(), ManifestMutation{
		Lane:         maintenance.LaneStateHistory,
		Kind:         MutationAddHistory,
		Priority:     PublishImmediate,
		NewSegments:  seg4Refs,
		VisibleTxEnd: seg4Refs[0].ToTxNum,
	})
	if err != nil {
		t.Fatalf("publish after full expiry: %v", err)
	}
	if pubAfter.VisibleTxStart != wantNextStart || pubAfter.VisibleTxEnd != seg4Refs[0].ToTxNum {
		t.Fatalf("post-expiry visible range = [%d,%d], want [%d,%d]",
			pubAfter.VisibleTxStart, pubAfter.VisibleTxEnd, wantNextStart, seg4Refs[0].ToTxNum)
	}
}

func TestHistoryExpiry_EmptyTxRangeAndProbeBoundaryError(t *testing.T) {
	// 1. ApplyRollingHistoryExpiry treats empty tx-range segments (count==0 -> !hasBlocks)
	// as nothing-to-retain and continues expiring subsequent qualifying prefix segments.
	dir := t.TempDir()
	pub := NewManifestPublisher(ManifestPublisherConfig{Dir: dir, CoalesceWindow: -1})
	if err := pub.Start(); err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	seg0, tx1 := buildTestV7SegmentRange(t, dir, 1, 5, 1)
	seg1, tx2 := buildTestV7SegmentRange(t, dir, 6, 10, tx1)
	seg2, _ := buildTestV7SegmentRange(t, dir, 11, 15, tx2)
	all := append(append(append([]SegmentRef(nil), seg0...), seg1...), seg2...)
	m, err := pub.Publish(context.Background(), ManifestMutation{
		Lane:         maintenance.LaneStateHistory,
		Kind:         MutationAddHistory,
		Priority:     PublishImmediate,
		NewSegments:  all,
		VisibleTxEnd: seg2[0].ToTxNum,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Simulate seg0 having empty StateTxRange (hasBlocks=false), seg1 [6..10], seg2 [11..15].
	bounds := map[string]stateTxRangeSegmentBounds{
		seg0[0].Path: {hasBlocks: false},
		seg1[0].Path: {firstBlock: 6, lastBlock: 10, hasBlocks: true},
		seg2[0].Path: {firstBlock: 11, lastBlock: 15, hasBlocks: true},
	}
	candidate := cloneManifest(m)
	res, err := ApplyRollingHistoryExpiry("", candidate, 11, bounds)
	if err != nil {
		t.Fatalf("ApplyRollingHistoryExpiry with empty tx-range seg0: %v", err)
	}
	if res.ExpiredHistorySegments != 2 || !res.HasExpiredThroughBlock || res.ExpiredThroughBlock != 10 {
		t.Fatalf("expected seg0 (empty) + seg1 [6..10] expired, got %+v", res)
	}
	if res.NewVisibleTxStart != seg2[0].FromTxNum {
		t.Fatalf("NewVisibleTxStart = %d, want %d", res.NewVisibleTxStart, seg2[0].FromTxNum)
	}

	// 2. Boundary probe error on seg1 AFTER seg0 was already proven expired MUST stop
	// prefix and still expire seg0 cleanly instead of aborting!
	if err := os.Remove(filepath.Join(dir, filepath.FromSlash(seg1[0].Path))); err != nil {
		t.Fatal(err)
	}
	expPartial, err := ExpireHistoryBeforeBlock(context.Background(), dir, pub, 15, PublishImmediate)
	if err != nil {
		t.Fatalf("ExpireHistoryBeforeBlock should commit already-proven seg0 despite seg1 probe error: %v", err)
	}
	if expPartial.ExpiredHistorySegments != 1 || expPartial.ExpiredThroughBlock != 5 {
		t.Fatalf("expected 1 expired segment through block 5, got %+v", expPartial)
	}
}
