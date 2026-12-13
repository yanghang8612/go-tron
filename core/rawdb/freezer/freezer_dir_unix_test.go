//go:build !windows

package freezer

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestRound17_SyncExistingAncestorsSkipsParentEROFSFailsTargetEROFS(t *testing.T) {
	parent := t.TempDir()
	ancient := filepath.Join(parent, "ancient")
	if err := os.MkdirAll(ancient, 0755); err != nil {
		t.Fatal(err)
	}

	origSync := atomicRenameSyncDir
	defer func() { atomicRenameSyncDir = origSync }()

	// EROFS on immediate parent (i == 1, e.g. writable bind-mount under read-only "/")
	// must be skipped cleanly while ancient (i == 0) still syncs.
	ancientSynced := false
	atomicRenameSyncDir = func(name string) error {
		switch filepath.Clean(name) {
		case filepath.Clean(parent):
			return &os.PathError{Op: "sync", Path: name, Err: syscall.EROFS}
		case filepath.Clean(ancient):
			ancientSynced = true
		}
		return origSync(name)
	}
	if err := syncExistingAncestors(ancient); err != nil {
		t.Fatalf("syncExistingAncestors with EROFS on parent: %v", err)
	}
	if !ancientSynced {
		t.Fatal("expected target ancient dir to sync when parent returns EROFS")
	}

	// EROFS on the target datadir itself (i == 0) MUST fail closed!
	atomicRenameSyncDir = func(name string) error {
		if filepath.Clean(name) == filepath.Clean(ancient) {
			return &os.PathError{Op: "sync", Path: name, Err: syscall.EROFS}
		}
		return origSync(name)
	}
	if err := syncExistingAncestors(ancient); !errors.Is(err, syscall.EROFS) {
		t.Fatalf("syncExistingAncestors with EROFS on target ancient err=%v, want EROFS", err)
	}
}
