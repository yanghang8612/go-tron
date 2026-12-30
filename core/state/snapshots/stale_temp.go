package snapshots

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// DefaultStaleTempFileAge leaves a full day for an independently running
// snapshot fetch/build command before startup considers its hidden scratch
// files abandoned.
const DefaultStaleTempFileAge = 24 * time.Hour

// StaleTempCleanupResult summarizes abandoned atomic-write scratch reclaimed
// before the in-process snapshot manager and builders start.
type StaleTempCleanupResult struct {
	Files uint64
	Bytes uint64
}

// legacyRoutingScratchPrefixes matches pre-dot-prefix auxiliary routing
// CreateTemp names directly inside <snapshotDir>/history/. Matching only these
// exact prefixes preserves unrelated visible *.tmp files (such as operator
// exports).
var legacyRoutingScratchPrefixes = []string{
	"account-routing-data-",
	"account-routing-directory-",
	"account-routing-output-",
	"storage-routing-data-",
	"storage-routing-directory-",
	"storage-routing-output-",
	"system-routing-",
	"metadata-routing-",
	"small-system-routing-",
}

func isSnapshotScratchTempFile(historyDir, path, name string) bool {
	if !strings.HasSuffix(name, ".tmp") {
		return false
	}
	if strings.HasPrefix(name, ".") {
		return true
	}
	if filepath.Dir(path) != historyDir {
		return false
	}
	for _, prefix := range legacyRoutingScratchPrefixes {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

// CleanupStaleTempFiles removes old hidden *.tmp files below dir, plus legacy
// non-dot auxiliary routing scratch files directly under dir/history. Snapshot
// writers create these files beside their final output and atomically rename
// them only after validation. Follow validated external tier roots only.
// Nested symlinks and visible resumable files are ignored.
func CleanupStaleTempFiles(dir string, olderThan time.Duration) (StaleTempCleanupResult, error) {
	var result StaleTempCleanupResult
	if dir == "" {
		return result, nil
	}
	historyDir := filepath.Clean(filepath.Join(dir, "history"))
	cutoff := time.Now().Add(-olderThan)
	walk := func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if os.IsNotExist(walkErr) && path == dir {
				return nil
			}
			return walkErr
		}
		if entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
			return nil
		}
		name := entry.Name()
		if !isSnapshotScratchTempFile(historyDir, filepath.Clean(path), name) {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if !info.Mode().IsRegular() || (olderThan > 0 && info.ModTime().After(cutoff)) {
			return nil
		}
		if err := os.Remove(path); err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		result.Files++
		if info.Size() > 0 {
			result.Bytes += uint64(info.Size())
		}
		return nil
	}
	if err := filepath.WalkDir(dir, walk); err != nil {
		return result, err
	}
	root := canonicalSnapshotPath(dir)
	for _, tier := range []string{"history", "latest", "log", "chain", "traces", "accessor", "index", "routing", "etl"} {
		info, err := os.Lstat(filepath.Join(root, tier))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return result, err
		}
		if info.Mode()&os.ModeSymlink == 0 {
			continue
		}
		target, external, err := resolveValidatedSnapshotDir(root, tier)
		if err != nil || !external {
			continue
		}
		if tier == "history" {
			historyDir = target
		}
		if err := filepath.WalkDir(target, walk); err != nil {
			return result, err
		}
	}
	return result, nil
}
