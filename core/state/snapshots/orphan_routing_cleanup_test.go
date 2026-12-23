package snapshots

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCleanupStaleTempFilesReclaimsLegacyRoutingScratchAndPreservesOperatorFiles(t *testing.T) {
	dir := t.TempDir()
	histDir := filepath.Join(dir, "history")
	if err := os.MkdirAll(histDir, 0755); err != nil {
		t.Fatal(err)
	}

	oldTime := time.Now().Add(-48 * time.Hour)
	legacyTmp := filepath.Join(histDir, "account-routing-data-12345.tmp")
	dotTmp := filepath.Join(histDir, ".storage-routing-output-999.tmp")
	freshLegacyTmp := filepath.Join(histDir, "account-routing-output-fresh.tmp")
	operatorTmp := filepath.Join(histDir, "operator-export.tmp")
	rootLegacyLike := filepath.Join(dir, "account-routing-data-outside-history.tmp")

	for _, p := range []string{legacyTmp, dotTmp, freshLegacyTmp, operatorTmp, rootLegacyLike} {
		if err := os.WriteFile(p, []byte("scratch-bytes"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range []string{legacyTmp, dotTmp, operatorTmp, rootLegacyLike} {
		if err := os.Chtimes(p, oldTime, oldTime); err != nil {
			t.Fatal(err)
		}
	}

	res, err := CleanupStaleTempFiles(dir, 24*time.Hour)
	if err != nil {
		t.Fatalf("CleanupStaleTempFiles: %v", err)
	}
	if res.Files != 2 {
		t.Fatalf("cleaned files = %d, want 2", res.Files)
	}
	for _, gone := range []string{legacyTmp, dotTmp} {
		if _, err := os.Stat(gone); !os.IsNotExist(err) {
			t.Fatalf("expected %s removed, stat err=%v", gone, err)
		}
	}
	for _, kept := range []string{freshLegacyTmp, operatorTmp, rootLegacyLike} {
		if _, err := os.Stat(kept); err != nil {
			t.Fatalf("expected %s preserved, stat err=%v", kept, err)
		}
	}
}

func TestCleanupOrphanRoutingFilesProtectsActiveRetiredPublishedFreshAndBadMagic(t *testing.T) {
	dir, m, retiredOld := retiredRoutingFixture(t)
	histDir := filepath.Join(dir, "history")
	oldTime := time.Now().Add(-48 * time.Hour)

	writeRoute := func(prefix string, magic [8]byte, payload string, ageOld bool) string {
		data := append(append([]byte(nil), magic[:]...), []byte(payload)...)
		sum := sha256.Sum256(data)
		name := fmt.Sprintf("%s-1-3-%x.route", prefix, sum)
		full := filepath.Join(histDir, name)
		if err := os.WriteFile(full, data, 0600); err != nil {
			t.Fatal(err)
		}
		if ageOld {
			if err := os.Chtimes(full, oldTime, oldTime); err != nil {
				t.Fatal(err)
			}
		}
		return full
	}

	orphanAccount := writeRoute("account-routing", accountRoutingMagicV3, "orphan-acc", true)
	orphanStorage := writeRoute("storage-routing", storageRoutingMagicV2, "orphan-stor", true)
	freshOrphan := writeRoute("system-routing", systemHistoryRoutingMagic, "fresh-sys", false)
	badMagicOrphan := writeRoute("account-routing", [8]byte{'B', 'A', 'D', 'M', 'A', 'G', 'I', 'C'}, "wrong-magic", true)

	// Also pin a separate orphan inside a published immutable manifest generation -> must be preserved!
	publishedPinned := writeRoute("account-routing", accountRoutingMagicV3, "published-pinned", true)
	publishedRel := "history/" + filepath.Base(publishedPinned)
	pubManifest := cloneManifest(m)
	pinnedRef := SegmentRef{
		Dataset:    SegmentDatasetStateDomainChange,
		Kind:       SegmentAccountHistoryRouting,
		FromTxNum:  1,
		ToTxNum:    3,
		Path:       publishedRel,
		Size:       uint64(len(accountRoutingMagicV3) + len("published-pinned")),
		Checksum:   fmt.Sprintf("sha256:%x", sha256.Sum256(append(append([]byte(nil), accountRoutingMagicV3[:]...), []byte("published-pinned")...))),
		LookupRoot: fmt.Sprintf("sha256:%x", sha256.Sum256([]byte("root"))),
	}
	for i, ref := range pubManifest.Segments {
		if ref.Kind == SegmentAccountHistoryRouting {
			pubManifest.Segments[i] = pinnedRef
		}
	}
	pubBytes, err := json.Marshal(pubManifest)
	if err != nil {
		t.Fatal(err)
	}
	pubName, err := publishedSnapshotManifestPath(pubManifest.Generation, checksumBytes(pubBytes))
	if err != nil {
		t.Fatal(err)
	}
	if err := publishImmutableSnapshotManifest(dir, pubName, pubBytes); err != nil {
		t.Fatal(err)
	}

	res, err := CleanupOrphanRoutingFiles(context.Background(), dir, 24*time.Hour)
	if err != nil {
		t.Fatalf("CleanupOrphanRoutingFiles: %v", err)
	}
	if res.Files != 2 {
		t.Fatalf("cleaned orphans = %d, want 2", res.Files)
	}
	for _, gone := range []string{orphanAccount, orphanStorage} {
		if _, err := os.Stat(gone); !os.IsNotExist(err) {
			t.Fatalf("expected orphan %s deleted, err=%v", gone, err)
		}
	}
	for _, kept := range []string{
		filepath.Join(dir, mustAccountRoutingRef(t, m).Path),
		filepath.Join(dir, retiredOld.Path),
		freshOrphan,
		badMagicOrphan,
		publishedPinned,
	} {
		if _, err := os.Stat(kept); err != nil {
			t.Fatalf("expected protected file %s preserved, err=%v", kept, err)
		}
	}
}
