package snapshots

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const (
	// Published snapshots are intentionally retained beyond the latest catalog
	// switch so a downloader holding the previous signed generation can finish
	// or resume its immutable segment requests.
	DefaultPublishedSnapshotRetain = 3
	DefaultPublishedSnapshotGrace  = 24 * time.Hour
)

type PublishedSnapshotManifest struct {
	Path     string
	Manifest *Manifest
}

type PrunePublishedSnapshotManifestsResult struct {
	Inspected int
	Retained  int
	Deleted   int
	Paths     []string
}

// LoadPublishedSnapshotManifests loads every complete immutable manifest
// generation. Temporary and unrelated files are ignored; a generation whose
// path does not match its exact contents is rejected rather than trusted as a
// segment-retention lease.
func LoadPublishedSnapshotManifests(dir string) ([]PublishedSnapshotManifest, error) {
	root := filepath.Join(dir, SnapshotPublishedDir)
	entries, err := os.ReadDir(root)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	out := make([]PublishedSnapshotManifest, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), "manifest-") || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		rel := filepath.ToSlash(filepath.Join(SnapshotPublishedDir, entry.Name()))
		if err := validateSnapshotCatalogManifestPath(rel); err != nil {
			return nil, err
		}
		data, err := os.ReadFile(filepath.Join(dir, rel))
		if err != nil {
			return nil, err
		}
		manifest, err := decodeProductionManifest(data)
		if err != nil {
			return nil, fmt.Errorf("snapshots: decode published manifest %q: %w", rel, err)
		}
		want, err := publishedSnapshotManifestPath(manifest.Generation, checksumBytes(data))
		if err != nil {
			return nil, err
		}
		if rel != want {
			return nil, fmt.Errorf("snapshots: published manifest path %q does not match contents, want %q", rel, want)
		}
		out = append(out, PublishedSnapshotManifest{Path: rel, Manifest: manifest})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Manifest.Generation == out[j].Manifest.Generation {
			return out[i].Path < out[j].Path
		}
		return out[i].Manifest.Generation < out[j].Manifest.Generation
	})
	return out, nil
}

// syncPublishedSnapshotManifestsDir durably synchronizes
// <dir>/published/manifests (and its ancestors up to dir) whenever the
// published manifests directory exists so prior manifest deletions or
// installations are crash-durable before trusting its visible listing for
// zero-delete expiration retries or dependent segment reclamation.
func syncPublishedSnapshotManifestsDir(dir string) error {
	if dir == "" {
		return nil
	}
	manifestsDir := filepath.Join(dir, SnapshotPublishedDir)
	if _, err := os.Stat(manifestsDir); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	return syncSnapshotOutputDirWithSync(dir, filepath.Join(manifestsDir, ".sync"), nil)
}

var (
	testBeforePrunePublishedManifestsLockHook func(dir string)
	testAfterPrunePublishedManifestsLockHook  func(dir string)
)

// PrunePublishedSnapshotManifests expires old download leases. The catalog's
// current immutable manifest, the newest retain generations, and every
// generation within grace are always preserved. Segment reclamation happens in
// the subsequent retired-segment pass after the remaining leases are loaded.
func PrunePublishedSnapshotManifests(dir string, retain int, grace time.Duration) (*PrunePublishedSnapshotManifestsResult, error) {
	if retain <= 0 {
		retain = DefaultPublishedSnapshotRetain
	}
	if grace <= 0 {
		grace = DefaultPublishedSnapshotGrace
	}
	if hook := testBeforePrunePublishedManifestsLockHook; hook != nil {
		hook(dir)
	}
	// Coordinate expiration with PublishSignedSnapshotCatalog and
	// FetchRemoteSnapshot under manifestPublicationMu so an immutable published
	// manifest can never be removed before snapshot-catalog.json points to it.
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()
	if hook := testAfterPrunePublishedManifestsLockHook; hook != nil {
		hook(dir)
	}
	published, err := LoadPublishedSnapshotManifests(dir)
	if err != nil {
		return nil, err
	}
	result := &PrunePublishedSnapshotManifestsResult{Inspected: len(published)}
	if len(published) == 0 {
		// Even when zero manifests remain, re-sync published/manifests if the
		// directory exists so a retry following an earlier post-delete sync
		// failure still establishes crash durability before returning nil.
		if syncErr := syncPublishedSnapshotManifestsDir(dir); syncErr != nil {
			return result, fmt.Errorf("snapshots: sync published manifest directory: %w", syncErr)
		}
		return result, nil
	}
	// Establish root directory durability before trusting snapshot-catalog.json's
	// current manifest pointer to expire older immutable manifests, so a crash
	// cannot roll snapshot-catalog.json back to an already-deleted manifest.
	if err := syncSnapshotOutputDirWithSync(dir, filepath.Join(dir, SnapshotCatalogFile), nil); err != nil {
		return nil, fmt.Errorf("snapshots: sync catalog root directory before expiring published manifests: %w", err)
	}
	currentPath := ""
	if catalog, err := LoadSnapshotCatalog(dir); err == nil {
		currentPath = catalog.ManifestPath
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	cutoff := time.Now().Add(-grace)
	newestStart := len(published) - retain
	if newestStart < 0 {
		newestStart = 0
	}
	var removeErr error
	for i, entry := range published {
		publishedAt := time.Unix(entry.Manifest.PublishedUnix, 0)
		keep := entry.Path == currentPath || i >= newestStart || publishedAt.After(cutoff)
		if keep {
			result.Retained++
			continue
		}
		if err := os.Remove(filepath.Join(dir, entry.Path)); err != nil {
			removeErr = fmt.Errorf("snapshots: remove published manifest %q: %w", entry.Path, err)
			break
		}
		invalidatePublishedManifestPathCache()
		result.Deleted++
		result.Paths = append(result.Paths, entry.Path)
	}
	// Always sync published/manifests (and ancestors) whenever the directory
	// exists — including zero-delete retries following an earlier post-delete
	// sync failure — before dependent retired-segment reclamation can trust it.
	if syncErr := syncPublishedSnapshotManifestsDir(dir); syncErr != nil {
		if removeErr != nil {
			return result, fmt.Errorf("%w (also failed to sync published manifest directory: %v)", removeErr, syncErr)
		}
		return result, fmt.Errorf("snapshots: sync published manifest directory after expiration: %w", syncErr)
	}
	if removeErr != nil {
		return result, removeErr
	}
	return result, nil
}
