package snapshots

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestTxRangesCoverAllAndFilterOverlapping(t *testing.T) {
	active := []SegmentRef{
		{FromTxNum: 10, ToTxNum: 19, Path: "a"},
		{FromTxNum: 20, ToTxNum: 29, Path: "b"},
		{FromTxNum: 50, ToTxNum: 59, Path: "c"},
	}
	if !TxRangesCoverAll([]SegmentRef{{FromTxNum: 10, ToTxNum: 29}}, active) {
		t.Fatal("expected contiguous [10,19]+[20,29] to cover [10,29]")
	}
	if TxRangesCoverAll([]SegmentRef{{FromTxNum: 10, ToTxNum: 35}}, active) {
		t.Fatal("expected gap [30,35] not to be covered")
	}
	if TxRangesCoverAll([]SegmentRef{{FromTxNum: 1, ToTxNum: 3}}, active) {
		t.Fatal("expected disjoint [1,3] not to be covered")
	}

	got := FilterOverlappingRefs(active, []SegmentRef{{FromTxNum: 15, ToTxNum: 25}})
	if len(got) != 2 || got[0].Path != "a" || got[1].Path != "b" {
		t.Fatalf("FilterOverlappingRefs = %+v, want [a, b]", got)
	}
}

func TestVerifyActiveEventLogsForRetiredScopedCacheAndTamper(t *testing.T) {
	dir := t.TempDir()
	addr := common.BytesToAddress(eventLogTestAddress(0x81))
	makeRows := func(from, to uint64) []EventLog {
		var rows []EventLog
		for b := from; b <= to; b++ {
			var txHash, blkHash, topic common.Hash
			binary.BigEndian.PutUint64(txHash[24:], b*10)
			binary.BigEndian.PutUint64(blkHash[24:], b)
			binary.BigEndian.PutUint64(topic[24:], b)
			rows = append(rows, EventLog{
				BlockNum: b, TxIndex: 0, LogIndex: 0,
				TxHash: txHash, BlockHash: blkHash, Address: addr,
				Log: &corepb.TransactionInfo_Log{
					Address: eventLogV3PayloadAddress(addr),
					Topics:  [][]byte{topic[:]},
					Data:    []byte("event-payload"),
				},
			})
		}
		return rows
	}

	// Build replacement active [10,13] and retired [10,11] + [12,13].
	activeEv, activeIdx := buildV4TestPairForCompactor(t, dir, 10, 13, common.Hash{0x13}, makeRows(10, 13))
	retEv1, retIdx1 := buildV4TestPairForCompactor(t, dir, 10, 11, common.Hash{0x11}, makeRows(10, 11))
	retEv2, retIdx2 := buildV4TestPairForCompactor(t, dir, 12, 13, common.Hash{0x12}, makeRows(12, 13))

	// Include an unrelated active historical range [1,2] whose files do NOT exist
	// on disk; scoped verification must not scan unrelated historical ranges.
	unrelatedEv := SegmentRef{
		Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog,
		FromTxNum: 1, ToTxNum: 2, Path: "event-log/missing-unrelated-1-2.seg", Size: 128,
		Checksum: activeEv.Checksum,
	}
	unrelatedIdx := SegmentRef{
		Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex,
		FromTxNum: 1, ToTxNum: 2, Path: "event-log/missing-unrelated-1-2.idx", Size: 64,
		Checksum: activeIdx.Checksum,
	}
	manifest := NewManifest(1, 13, []SegmentRef{unrelatedEv, unrelatedIdx, activeEv, activeIdx})
	retired := []SegmentRef{retEv1, retIdx1, retEv2, retIdx2}
	manifest.Retired = retired

	firstCache := NewChainFreezerVerificationCache(dir)
	if err := firstCache.recordTrustedEventLogs(dir, activeIdx, []SegmentRef{activeEv}); err != nil {
		t.Fatalf("recordTrustedEventLogs: %v", err)
	}
	if err := firstCache.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Restarted cache hits persistent proof via SHA-256 without decoding rows
	// or touching unrelated [1,2].
	restarted := NewChainFreezerVerificationCache(dir)
	if err := VerifyActiveEventLogsForRetiredContext(context.Background(), dir, manifest, retired, restarted); err != nil {
		t.Fatalf("VerifyActiveEventLogsForRetiredContext persistent hit: %v", err)
	}
	stats := restarted.Stats()
	if stats.EventPersistentHits != 1 || stats.EventFullVerified != 0 {
		t.Fatalf("restarted cache stats = %+v, want EventPersistentHits=1 EventFullVerified=0", stats)
	}

	// Same-size + same-mtime tamper of the in-memory verified replacement must
	// still be caught before retired files may be deleted.
	evPath := filepath.Join(dir, activeEv.Path)
	st, err := os.Stat(evPath)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(evPath)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(evPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(evPath, st.ModTime(), st.ModTime()); err != nil {
		t.Fatal(err)
	}

	err = VerifyActiveEventLogsForRetiredContext(context.Background(), dir, manifest, retired, restarted)
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("tampered active replacement err = %v, want checksum mismatch", err)
	}
}

func TestVerifyActiveHistoryRoutingForRetiredAuthenticatesAndCatchesTamper(t *testing.T) {
	dir, base, _ := routingFixture(t)
	m1 := addSmallRoutingFixture(t, dir, base, 1)
	oldRef := mustSmallRoutingRef(t, m1)
	m2 := addSmallRoutingFixture(t, dir, m1, 2)
	activeRef := mustSmallRoutingRef(t, m2)

	// Remove an unrelated history accessor to prove retired routing verification
	// authenticates the active routing object itself instead of re-reading every
	// history accessor on disk.
	for _, ref := range m2.Segments {
		if ref.Kind == SegmentAccessor {
			if err := os.Remove(filepath.Join(dir, ref.Path)); err != nil {
				t.Fatal(err)
			}
			break
		}
	}

	if err := VerifyActiveHistoryRoutingForRetiredContext(context.Background(), dir, m2, []SegmentRef{oldRef}); err != nil {
		t.Fatalf("VerifyActiveHistoryRoutingForRetiredContext intact: %v", err)
	}

	activePath := filepath.Join(dir, activeRef.Path)
	raw, err := os.ReadFile(activePath)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(activePath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := VerifyActiveHistoryRoutingForRetiredContext(context.Background(), dir, m2, []SegmentRef{oldRef}); err == nil {
		t.Fatal("VerifyActiveHistoryRoutingForRetiredContext accepted tampered active routing file")
	}
}

func TestCheckMetadataHistoryRoutingIndexedFastPath(t *testing.T) {
	dir, base, _ := routingFixture(t)
	page, built, err := BuildMetadataHistoryRoutingContext(context.Background(), dir, base, 64)
	if err != nil || !built {
		t.Fatalf("BuildMetadataHistoryRoutingContext: built=%v err=%v", built, err)
	}
	m, err := NewAggregator(dir).Integrate(base.VisibleTxStart, base.VisibleTxEnd, []SegmentRef{page})
	if err != nil {
		t.Fatal(err)
	}
	indexed := manifestLookupView(m)
	if manifestHistorySources(indexed) == nil {
		t.Fatal("expected manifestHistorySources index on fixture manifest")
	}
	if err := checkMetadataHistoryRoutingContext(context.Background(), dir, indexed, page); err != nil {
		t.Fatalf("indexed checkMetadataHistoryRoutingContext(%q): %v", page.Path, err)
	}
	// Tampering the metadata routing file must still be rejected.
	pagePath := filepath.Join(dir, page.Path)
	raw, err := os.ReadFile(pagePath)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(pagePath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := checkMetadataHistoryRoutingContext(context.Background(), dir, indexed, page); err == nil {
		t.Fatal("indexed checkMetadataHistoryRoutingContext accepted tampered page")
	}
}

func TestVerifyActiveHistoryRoutingMetadataPartialCoverageScopesToOverlapping(t *testing.T) {
	dir, base, _ := routingFixture(t)
	// Build a real metadata routing page covering the fixture's history segments.
	activePage, built, err := BuildMetadataHistoryRoutingContext(context.Background(), dir, base, 64)
	if err != nil || !built {
		t.Fatalf("BuildMetadataHistoryRoutingContext: built=%v err=%v", built, err)
	}
	// Simulate a retired metadata page that spanned beyond activePage (so
	// uncovered neighbors fell back to canonical history and TxRangesCoverAll
	// is false), plus an unrelated active metadata page whose file does NOT
	// exist on disk. Scoped verification must authenticate activePage without
	// scanning unrelated pages.
	retiredPage := SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentMetadataHistoryRouting,
		FromTxNum: activePage.FromTxNum,
		ToTxNum:   activePage.ToTxNum + 100,
		Rows:      activePage.Rows + 1,
		Size:      activePage.Size,
		Checksum:  activePage.Checksum,
		Path:      "history/metadata-routing-retired-wider.route",
	}
	unrelatedMissing := SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentMetadataHistoryRouting,
		FromTxNum: activePage.ToTxNum + 1000,
		ToTxNum:   activePage.ToTxNum + 2000,
		Rows:      1,
		Size:      64,
		Checksum:  activePage.Checksum,
		Path:      "history/metadata-routing-unrelated-missing.route",
	}
	manifest := NewManifest(base.VisibleTxStart, activePage.ToTxNum+2000, append(append([]SegmentRef(nil), base.Segments...), activePage, unrelatedMissing))
	manifest.Retired = []SegmentRef{retiredPage}
	if TxRangesCoverAll([]SegmentRef{retiredPage}, []SegmentRef{activePage, unrelatedMissing}) {
		t.Fatal("fixture expected partial metadata coverage (TxRangesCoverAll == false)")
	}

	if err := VerifyActiveHistoryRoutingForRetiredContext(context.Background(), dir, manifest, []SegmentRef{retiredPage}); err != nil {
		t.Fatalf("VerifyActiveHistoryRoutingForRetiredContext partial coverage: %v", err)
	}

	// Tampering with the overlapping active replacement must still be caught.
	activePath := filepath.Join(dir, activePage.Path)
	raw, err := os.ReadFile(activePath)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(activePath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := VerifyActiveHistoryRoutingForRetiredContext(context.Background(), dir, manifest, []SegmentRef{retiredPage}); err == nil {
		t.Fatal("VerifyActiveHistoryRoutingForRetiredContext accepted tampered overlapping metadata page")
	}
}
