package snapshots

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

// TestColdAudit20261229_ScopedCachedActiveManifestVerifierHitsCache verifies [P2-01]:
// scopedVerifiedIdentity compares lstat file fingerprints via snapshotFileIdentityMatches
// rather than os.FileInfo interface pointer equality, so repeated retired-prune
// verification passes hit the cache instead of re-hashing unchanged active segments.
func TestColdAudit20261229_ScopedCachedActiveManifestVerifierHitsCache(t *testing.T) {
	dir := t.TempDir()
	relPath := filepath.ToSlash(filepath.Join("call-traces", "probe.txt"))
	absPath := filepath.Join(dir, filepath.FromSlash(relPath))
	if err := os.MkdirAll(filepath.Dir(absPath), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(absPath, []byte("immutable-segment-bytes"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	st1, err := os.Lstat(absPath)
	if err != nil {
		t.Fatalf("Lstat 1: %v", err)
	}
	st2, err := os.Lstat(absPath)
	if err != nil {
		t.Fatalf("Lstat 2: %v", err)
	}
	if !snapshotFileIdentityMatches(snapshotFileFingerprint(st1), snapshotFileFingerprint(st2)) {
		t.Fatal("expected two separate os.Lstat calls on unchanged file to match via snapshotFileIdentityMatches")
	}
	_ = os.Remove(absPath)

	pub := NewManifestPublisher(ManifestPublisherConfig{Dir: dir})
	defer pub.Close()

	addr := testCTAddr(0x77)
	makeCTI := func(fromBlk, toBlk, startTx uint64) SegmentRef {
		n := toBlk - fromBlk + 1
		recs := make([]*rawdb.CallTraceBlockRecord, n)
		begins := make([]uint64, n)
		tx := startTx
		for i := uint64(0); i < n; i++ {
			begins[i] = tx
			recs[i] = &rawdb.CallTraceBlockRecord{
				BlockNum: fromBlk + i,
				TxCount:  1,
				Entries:  []rawdb.CallTraceBlockEntry{{Addr: addr, TxIndex: 0, Role: rawdb.CallTraceRoleFrom}},
			}
			tx += 2
		}
		ref, err := BuildCallTraceSegmentFromRecords(dir, fromBlk, toBlk, common.Hash{byte(toBlk)}, recs, begins)
		if err != nil {
			t.Fatal(err)
		}
		return ref
	}
	cti1 := makeCTI(1, 5, 1)
	cti2 := makeCTI(6, 10, 11)
	if _, err := pub.Publish(context.Background(), ManifestMutation{
		Lane:        maintenance.LaneCallTraces,
		Kind:        MutationAddCallTrace,
		Priority:    PublishImmediate,
		NewSegments: []SegmentRef{cti1, cti2},
		Apply: func(next *Manifest) error {
			return applyCallTraceManifestUpdate(next, []SegmentRef{cti1, cti2}, nil)
		},
	}); err != nil {
		t.Fatal(err)
	}
	mergedCTI, err := MergeCallTraceSegmentsWithWorkers(context.Background(), dir, []SegmentRef{cti1, cti2}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pub.Publish(context.Background(), ManifestMutation{
		Lane:            maintenance.LaneColdCompaction,
		Kind:            MutationCompactCallTrace,
		Priority:        PublishImmediate,
		NewSegments:     []SegmentRef{mergedCTI},
		RequireExisting: true,
		Apply: func(next *Manifest) error {
			return applyCallTraceManifestUpdate(next, []SegmentRef{mergedCTI}, nil)
		},
	}); err != nil {
		t.Fatal(err)
	}
	m, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}

	var hashCalls int
	prevHook := testDuringImmutableFileHashHook
	testDuringImmutableFileHashHook = func(string) { hashCalls++ }
	defer func() { testDuringImmutableFileHashHook = prevHook }()

	verifier := NewScopedCachedActiveManifestVerifier()
	if err := verifier(context.Background(), dir, m); err != nil {
		t.Fatalf("first verifier pass: %v", err)
	}
	if hashCalls == 0 {
		t.Fatal("expected positive hashCalls on uncached first verifier pass")
	}

	hashCalls = 0
	if err := verifier(context.Background(), dir, m); err != nil {
		t.Fatalf("second verifier pass: %v", err)
	}
	if hashCalls != 0 {
		t.Fatalf("expected 0 re-hashes on cached second verifier pass, got %d", hashCalls)
	}
}
