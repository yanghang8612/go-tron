package snapshots

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func TestNextSectionBloomCatchupRangeCoalescesContiguousSections(t *testing.T) {
	bps := uint64(rawdb.SectionBloomBlockPerSection)

	t.Run("partial first section skipped", func(t *testing.T) {
		m := NewManifest(0, 1, nil)
		if _, ok, err := nextSectionBloomCatchupRange(m, bps-2); err != nil || ok {
			t.Fatalf("got ok=%v err=%v, want false/nil", ok, err)
		}
	})

	t.Run("single complete section", func(t *testing.T) {
		m := NewManifest(0, 1, nil)
		got, ok, err := nextSectionBloomCatchupRange(m, bps-1)
		if err != nil || !ok {
			t.Fatalf("got ok=%v err=%v, want true/nil", ok, err)
		}
		if got.from != 0 || got.to != bps-1 {
			t.Fatalf("range = [%d,%d], want [0,%d]", got.from, got.to, bps-1)
		}
	})

	t.Run("coalesces contiguous sections and excludes partial tail", func(t *testing.T) {
		m := NewManifest(0, 1, nil)
		got, ok, err := nextSectionBloomCatchupRange(m, 5*bps+500)
		if err != nil || !ok {
			t.Fatalf("got ok=%v err=%v, want true/nil", ok, err)
		}
		if got.from != 0 || got.to != 5*bps-1 {
			t.Fatalf("range = [%d,%d], want [0,%d]", got.from, got.to, 5*bps-1)
		}
	})

	t.Run("caps run at sectionBloomCatchupMaxSections", func(t *testing.T) {
		m := NewManifest(0, 1, nil)
		total := sectionBloomCatchupMaxSections + 50
		got, ok, err := nextSectionBloomCatchupRange(m, total*bps-1)
		if err != nil || !ok {
			t.Fatalf("got ok=%v err=%v, want true/nil", ok, err)
		}
		wantTo := sectionBloomCatchupMaxSections*bps - 1
		if got.from != 0 || got.to != wantTo {
			t.Fatalf("range = [%d,%d], want [0,%d]", got.from, got.to, wantTo)
		}
	})

	t.Run("stops at already covered section and resumes after gap", func(t *testing.T) {
		m := NewManifest(0, 1, []SegmentRef{
			{
				Dataset:   SegmentDatasetSectionBloom,
				Kind:      SegmentSectionBloom,
				FromTxNum: 2 * bps,
				ToTxNum:   3*bps - 1,
				Path:      SectionBloomSegmentPath(2*bps, 3*bps-1),
			},
		})
		first, ok, err := nextSectionBloomCatchupRange(m, 5*bps-1)
		if err != nil || !ok {
			t.Fatalf("first got ok=%v err=%v", ok, err)
		}
		if first.from != 0 || first.to != 2*bps-1 {
			t.Fatalf("first range = [%d,%d], want [0,%d]", first.from, first.to, 2*bps-1)
		}
		m.Segments = append(m.Segments, SegmentRef{
			Dataset:   SegmentDatasetSectionBloom,
			Kind:      SegmentSectionBloom,
			FromTxNum: first.from,
			ToTxNum:   first.to,
			Path:      SectionBloomSegmentPath(first.from, first.to),
		})
		second, ok, err := nextSectionBloomCatchupRange(m, 5*bps-1)
		if err != nil || !ok {
			t.Fatalf("second got ok=%v err=%v", ok, err)
		}
		if second.from != 3*bps || second.to != 5*bps-1 {
			t.Fatalf("second range = [%d,%d], want [%d,%d]", second.from, second.to, 3*bps, 5*bps-1)
		}
	})
}

func TestSelectSectionBloomCompactionRunOverlapSafety(t *testing.T) {
	bps := uint64(rawdb.SectionBloomBlockPerSection)
	makeRef := func(fromSec, toSec uint64) SegmentRef {
		from := fromSec * bps
		to := (toSec+1)*bps - 1
		return SegmentRef{
			Dataset:   SegmentDatasetSectionBloom,
			Kind:      SegmentSectionBloom,
			FromTxNum: from,
			ToTxNum:   to,
			Size:      48,
			Path:      SectionBloomSegmentPath(from, to),
		}
	}

	// Earlier wider segment [0..2] overlaps both [1..1] and [2..2], so
	// neither [1..1] nor [2..2] may be selected for compaction; only the
	// non-overlapping contiguous pair [3..3]+[4..4] is eligible.
	m := NewManifest(0, 1, []SegmentRef{
		makeRef(0, 2),
		makeRef(1, 1),
		makeRef(2, 2),
		makeRef(3, 3),
		makeRef(4, 4),
	})
	sel, ok := selectSectionBloomCompactionRun(m, SectionBloomCompactionConfig{
		TargetSections:    8,
		MinSourceSegments: 2,
	})
	if !ok {
		t.Fatal("expected non-overlapping run [3..4] to be selected")
	}
	if sel.fromBlock != 3*bps || sel.toBlock != 5*bps-1 || len(sel.sources) != 2 {
		t.Fatalf("selection = [%d,%d] sources=%d, want [%d,%d] sources=2",
			sel.fromBlock, sel.toBlock, len(sel.sources), 3*bps, 5*bps-1)
	}
}

func TestCompactSectionBloomsContextMergesParityAndCleansRetired(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	bps := uint64(rawdb.SectionBloomBlockPerSection)

	rowSec0 := sectionBloomTestEncodedBit(t, 5)
	rowSec3A := sectionBloomTestEncodedBit(t, 11)
	rowSec3B := sectionBloomTestEncodedBit(t, 29)
	rowSec5 := sectionBloomTestEncodedBit(t, 3)
	if err := rawdb.WriteSectionBloom(db, 0, 12, rowSec0); err != nil {
		t.Fatalf("WriteSectionBloom 0/12: %v", err)
	}
	if err := rawdb.WriteSectionBloom(db, 3, 7, rowSec3A); err != nil {
		t.Fatalf("WriteSectionBloom 3/7: %v", err)
	}
	if err := rawdb.WriteSectionBloom(db, 3, 99, rowSec3B); err != nil {
		t.Fatalf("WriteSectionBloom 3/99: %v", err)
	}
	if err := rawdb.WriteSectionBloom(db, 5, 200, rowSec5); err != nil {
		t.Fatalf("WriteSectionBloom 5/200: %v", err)
	}

	agg := NewAggregator(dir)
	var sourcePaths []string
	for sec := uint64(0); sec < 6; sec++ {
		from := sec * bps
		to := (sec+1)*bps - 1
		res, err := agg.BuildSectionBlooms(db, from, to)
		if err != nil {
			t.Fatalf("BuildSectionBlooms sec %d: %v", sec, err)
		}
		if len(res.Segments) != 1 {
			t.Fatalf("sec %d built %d segments, want 1", sec, len(res.Segments))
		}
		sourcePaths = append(sourcePaths, res.Segments[0].Path)
	}

	dryRes, err := CompactSectionBloomsContext(context.Background(), dir, SectionBloomCompactionConfig{
		MinSourceSegments: 2,
		DryRun:            true,
	})
	if err != nil {
		t.Fatalf("DryRun CompactSectionBloomsContext: %v", err)
	}
	if dryRes.Compacted || !dryRes.DryRun || dryRes.SourceSegments != 6 {
		t.Fatalf("dryRun result = %+v, want DryRun=true SourceSegments=6", dryRes)
	}

	res, err := CompactSectionBloomsContext(context.Background(), dir, SectionBloomCompactionConfig{
		MinSourceSegments: 2,
	})
	if err != nil {
		t.Fatalf("CompactSectionBloomsContext: %v", err)
	}
	if !res.Compacted || res.SourceSegments != 6 || res.Rows != 4 || res.DeletedFiles != 6 || res.RetiredTrimmed != 6 {
		t.Fatalf("compaction result = %+v, want Compacted=true SourceSegments=6 Rows=4 DeletedFiles=6 RetiredTrimmed=6", res)
	}
	if res.FromBlock != 0 || res.ToBlock != 6*bps-1 {
		t.Fatalf("compaction range = [%d,%d], want [0,%d]", res.FromBlock, res.ToBlock, 6*bps-1)
	}

	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	activeSB := sectionBloomRefsByFromAsc(manifest)
	if len(activeSB) != 1 || activeSB[0].FromTxNum != 0 || activeSB[0].ToTxNum != 6*bps-1 {
		t.Fatalf("active section-bloom refs = %+v, want 1 merged ref [0,%d]", activeSB, 6*bps-1)
	}
	if len(manifest.Retired) != 0 {
		t.Fatalf("manifest.Retired = %d, want 0 after trim", len(manifest.Retired))
	}
	for _, rel := range sourcePaths {
		if _, err := os.Stat(filepath.Join(dir, rel)); !os.IsNotExist(err) {
			t.Fatalf("source file %s still exists (err=%v)", rel, err)
		}
	}
	if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true}); err != nil {
		t.Fatalf("VerifyManifestFiles: %v", err)
	}

	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	checks := []struct {
		sec  uint64
		bit  uint64
		want []byte
	}{
		{0, 12, rowSec0},
		{3, 7, rowSec3A},
		{3, 99, rowSec3B},
		{5, 200, rowSec5},
	}
	for _, tc := range checks {
		got, ok, err := mgr.SectionBloom(tc.sec, tc.bit)
		if err != nil || !ok || !bytes.Equal(got, tc.want) {
			t.Fatalf("SectionBloom(%d,%d) = %x/%v/%v, want %x", tc.sec, tc.bit, got, ok, err, tc.want)
		}
	}
	for _, emptySec := range []uint64{1, 2, 4} {
		if got, ok, err := mgr.SectionBloom(emptySec, 12); err != nil || ok || got != nil {
			t.Fatalf("empty section %d lookup = %x/%v/%v, want nil/false/nil", emptySec, got, ok, err)
		}
	}

	// Second pass must be a clean no-op.
	second, err := CompactSectionBloomsContext(context.Background(), dir, SectionBloomCompactionConfig{
		MinSourceSegments: 2,
	})
	if err != nil {
		t.Fatalf("second CompactSectionBloomsContext: %v", err)
	}
	if second.Compacted {
		t.Fatalf("second compaction = %+v, want Compacted=false", second)
	}
}

func TestCompactSectionBloomsContextConcurrentManifestChangeFailsClosed(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	bps := uint64(rawdb.SectionBloomBlockPerSection)
	agg := NewAggregator(dir)

	for sec := uint64(0); sec < 3; sec++ {
		if _, err := agg.BuildSectionBlooms(db, sec*bps, (sec+1)*bps-1); err != nil {
			t.Fatalf("BuildSectionBlooms sec %d: %v", sec, err)
		}
	}
	before, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	sel, ok := selectSectionBloomCompactionRun(before, SectionBloomCompactionConfig{MinSourceSegments: 2})
	if !ok || len(sel.sources) != 3 {
		t.Fatalf("selection = %+v ok=%v, want 3 sources", sel, ok)
	}

	// Mutate one segment inside the range concurrently before publish.
	if err := rawdb.WriteSectionBloom(db, 1, 7, sectionBloomTestEncodedBit(t, 4)); err != nil {
		t.Fatalf("WriteSectionBloom: %v", err)
	}
	if _, err := agg.BuildSectionBlooms(db, bps, 2*bps-1); err != nil {
		t.Fatalf("concurrent BuildSectionBlooms: %v", err)
	}

	mergedRef, _, err := buildMergedSectionBloomSegmentWithScope(context.Background(), dir, sel, RestoreETLOptions{}, nil)
	if err != nil {
		t.Fatalf("buildMergedSectionBloomSegmentWithScope: %v", err)
	}
	if _, err := publishSectionBloomCompactionManifest(dir, sel, mergedRef); err == nil {
		t.Fatal("expected publishSectionBloomCompactionManifest to fail on concurrent manifest change")
	}
}

func TestIdleRunnerCompactsFragmentedSectionBlooms(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	bps := uint64(rawdb.SectionBloomBlockPerSection)
	totalSections := uint64(idleSectionBloomCompactionMinSources + 2)
	maxBlock := totalSections*bps - 1

	owner := coldBuilderOwner(0x61)
	writeColdBuilderChange(t, db, owner, 1, 1, "v1")
	if err := rawdb.WriteStateTxRange(db, maxBlock, common.Hash{0xaa}, maxBlock, maxBlock); err != nil {
		t.Fatalf("WriteStateTxRange: %v", err)
	}
	writeColdBuilderCanonicalBlock(t, db, maxBlock)
	wantRow := sectionBloomTestEncodedBit(t, 9)
	if err := rawdb.WriteSectionBloom(db, totalSections-1, 33, wantRow); err != nil {
		t.Fatalf("WriteSectionBloom: %v", err)
	}

	// Seed cold history coverage up to maxBlock plus 18 fragmented 1-section
	// section-bloom files directly so Runner enters idle compaction.
	runner := NewRunner(&coldBuilderChain{db: db, solidified: int64(maxBlock + 1)}, Config{
		Dir:                dir,
		Enabled:            true,
		HistoryWindow:      1,
		BatchBlocks:        maxBlock,
		BuildSectionBlooms: false,
	})
	if res, err := runner.OnePass(); err != nil || !res.Built {
		t.Fatalf("seed cold history pass = %+v err=%v", res, err)
	}

	agg := NewAggregator(dir)
	for sec := uint64(0); sec < totalSections; sec++ {
		if _, err := agg.BuildSectionBlooms(db, sec*bps, (sec+1)*bps-1); err != nil {
			t.Fatalf("BuildSectionBlooms sec %d: %v", sec, err)
		}
	}

	idleRunner := NewRunner(&coldBuilderChain{db: db, solidified: int64(maxBlock + 1)}, Config{
		Dir:                dir,
		Enabled:            true,
		HistoryWindow:      1,
		BatchBlocks:        maxBlock,
		BuildSectionBlooms: true,
	})
	pass1, err := idleRunner.OnePass()
	if err != nil {
		t.Fatalf("idle OnePass 1: %v", err)
	}
	if !pass1.Compaction.SectionBloomsCompacted || pass1.Compaction.SectionBloomCompaction.SourceSegments != int(totalSections) {
		t.Fatalf("pass1 compaction = %+v, want SectionBloomsCompacted=true SourceSegments=%d", pass1.Compaction, totalSections)
	}

	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	if got := len(sectionBloomRefsByFromAsc(manifest)); got != 1 {
		t.Fatalf("section-bloom segment count after idle compaction = %d, want 1", got)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	gotRow, ok, err := mgr.SectionBloom(totalSections-1, 33)
	if err != nil || !ok || !bytes.Equal(gotRow, wantRow) {
		t.Fatalf("SectionBloom after idle compaction = %x/%v/%v, want row", gotRow, ok, err)
	}

	// Subsequent pass must recognize sectionBloomCompactIdleGen and stay idle.
	pass2, err := idleRunner.OnePass()
	if err != nil {
		t.Fatalf("idle OnePass 2: %v", err)
	}
	if pass2.Compaction.SectionBloomsCompacted {
		t.Fatalf("pass2 unexpectedly re-compacted section blooms: %+v", pass2.Compaction)
	}
}
