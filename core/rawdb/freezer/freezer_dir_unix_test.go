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
	parentVisited := false
	ancientSynced := false
	atomicRenameSyncDir = func(name string) error {
		switch filepath.Clean(name) {
		case filepath.Clean(parent):
			parentVisited = true
			return &os.PathError{Op: "sync", Path: name, Err: syscall.EROFS}
		case filepath.Clean(ancient):
			ancientSynced = true
		}
		return origSync(name)
	}
	if err := syncExistingAncestors(ancient); err != nil {
		t.Fatalf("syncExistingAncestors with EROFS on parent: %v", err)
	}
	if !parentVisited || !ancientSynced {
		t.Fatalf("expected parent visited (%v) and target ancient synced (%v) when parent returns EROFS", parentVisited, ancientSynced)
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

	// P2-6: permission failure on a higher ancestor (i >= 2, grandparent of ancient)
	// MUST fail closed rather than silently accepting an unverified directory chain.
	grandparent := filepath.Dir(filepath.Clean(parent))
	if grandparent != filepath.Clean(parent) {
		grandparentVisited := false
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == grandparent {
				grandparentVisited = true
				return &os.PathError{Op: "open", Path: name, Err: os.ErrPermission}
			}
			return origSync(name)
		}
		if err := syncExistingAncestors(ancient); !errors.Is(err, os.ErrPermission) {
			t.Fatalf("syncExistingAncestors with EACCES on ancestor depth>=2 err=%v, want ErrPermission", err)
		}
		if !grandparentVisited {
			t.Fatalf("expected grandparent %s to be visited during ancestor sync", grandparent)
		}
	}
}
