//go:build windows

package archivejournal

import "os"

func syncExtentData(f *os.File) error {
	if f == nil {
		return nil
	}
	return f.Sync()
}

func syncDirPath(string) error { return nil }
