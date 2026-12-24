// Copyright 2022 The go-ethereum Authors
// Copyright 2026 The go-tron Authors
//
// SPDX-License-Identifier: LGPL-3.0-or-later

package freezer

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

var atomicRenameSyncDir = syncDir

func atomicRename(src, dest string) error {
	if err := os.Rename(src, dest); err != nil {
		return err
	}
	return atomicRenameSyncDir(filepath.Dir(src))
}

// reset atomically replaces the file at the given path with the provided content.
func reset(path string, content []byte) error {
	_, err := resetWithRenamed(path, content)
	return err
}

// resetWithRenamed atomically replaces path with content and additionally
// reports whether os.Rename succeeded before any subsequent directory-sync
// error, so callers can distinguish pre-rename failures (disk untouched) from
// post-rename durability uncertainty.
func resetWithRenamed(path string, content []byte) (bool, error) {
	// Create a temp file in the same dir where we want it to wind up
	f, err := os.CreateTemp(filepath.Dir(path), "*")
	if err != nil {
		return false, err
	}
	fname := f.Name()

	// Clean up the leftover file
	defer func() {
		if f != nil {
			f.Close()
		}
		os.Remove(fname)
	}()

	// Write the content into the temp file
	_, err = f.Write(content)
	if err != nil {
		return false, err
	}
	// Permanently persist the content into disk
	if err := f.Sync(); err != nil {
		return false, err
	}
	if err := f.Close(); err != nil {
		return false, err
	}
	f = nil

	if err := os.Rename(fname, path); err != nil {
		return false, err
	}
	return true, atomicRenameSyncDir(filepath.Dir(fname))
}

func lstatRegularFile(path string) (os.FileInfo, bool, error) {
	st, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
		return nil, false, fmt.Errorf("freezer file %s must be a regular file (mode %v)", filepath.Base(path), st.Mode())
	}
	return st, true, nil
}

func rejectNonRegularPath(path string) error {
	_, _, err := lstatRegularFile(path)
	return err
}
