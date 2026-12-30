//go:build !windows

package snapshots

import (
	"errors"
	"os"
	"sync"
	"syscall"
)

func syncSnapshotDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		// Only a filesystem explicitly rejecting directory fsync gets the
		// best-effort fallback. Never swallow descriptor or I/O failures.
		if errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOTSUP) {
			unsupportedDirSync.Do(func() {
				coldSnapshotLog.Warn("Directory fsync unsupported, snapshot renames may not survive power loss", "dir", path, "err", err)
			})
			return nil
		}
		return err
	}
	return nil
}

var unsupportedDirSync sync.Once
