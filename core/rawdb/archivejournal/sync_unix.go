//go:build !linux && !windows

package archivejournal

import (
	"errors"
	"os"
	"syscall"
)

func syncExtentData(f *os.File) error {
	if f == nil {
		return nil
	}
	return f.Sync()
}

func syncDirPath(path string) error {
	if path == "" {
		return nil
	}
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		if errors.Is(err, os.ErrInvalid) {
			return nil
		}
		if pathErr, ok := err.(*os.PathError); ok && errors.Is(pathErr.Err, syscall.EINVAL) {
			return nil
		}
		return err
	}
	return nil
}
