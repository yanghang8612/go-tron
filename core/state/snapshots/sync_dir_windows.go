//go:build windows

package snapshots

import (
	"errors"
	"os"
	"sync"

	"golang.org/x/sys/windows"
)

var unsupportedDirSync sync.Once

// Windows does not guarantee FlushFileBuffers for directory handles. Keep
// file flushes and atomic rename, and warn once on unsupported volumes.
func syncSnapshotDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	err = windows.FlushFileBuffers(windows.Handle(dir.Fd()))
	if errors.Is(err, windows.ERROR_ACCESS_DENIED) || errors.Is(err, windows.ERROR_INVALID_FUNCTION) || errors.Is(err, windows.ERROR_NOT_SUPPORTED) || errors.Is(err, windows.ERROR_INVALID_HANDLE) {
		unsupportedDirSync.Do(func() {
			coldSnapshotLog.Warn("Directory flush unsupported, snapshot renames may not survive power loss", "dir", path, "err", err)
		})
		return nil
	}
	return err
}
