package snapshots

import (
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

type restoreDecorator struct{ ethdb.KeyValueStore }

func (d restoreDecorator) Unwrap() ethdb.KeyValueStore { return d.KeyValueStore }

type restoreSyncCounter struct {
	ethdb.KeyValueStore
	syncs int
}

func (c *restoreSyncCounter) SyncKeyValue() error { c.syncs++; return nil }

type restoreFailBatch struct{ ethdb.Batch }

func (restoreFailBatch) Write() error { return errors.New("injected write failure") }

func TestUnpublishedAnchorBatchIsolation(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	s, err := newUnpublishedRestore(db)
	if err != nil {
		t.Fatal(err)
	}
	key := rawdb.CycleRewardPendingKey()
	b := s.NewBatch().(*unpublishedBatch)
	b.Batch = restoreFailBatch{b.Batch}
	if err := b.WriteSnapshotTxRange(rawdb.StateTxRange{BlockNum: 5, BeginTxNum: 1, EndTxNum: 7}); err != nil {
		t.Fatal(err)
	}
	if err := b.Put(key, []byte("pending")); err != nil {
		t.Fatal(err)
	}
	if b.Write() == nil {
		t.Fatal("expected error")
	}
	if _, ok, err := rawdb.ReadStateTxRange(s, 5); err != nil || ok {
		t.Fatalf("failed range write visible: %v %v", ok, err)
	}
	if ok, err := s.Has(key); err != nil || ok {
		t.Fatalf("failed write visible: %v %v", ok, err)
	}
	if err := s.Put(key, []byte("initial")); err != nil {
		t.Fatal(err)
	}
	b = s.NewBatch().(*unpublishedBatch)
	if err := b.Delete(key); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Get(key); err != nil || string(got) != "initial" {
		t.Fatal("uncommitted delete visible")
	}
	if err := b.Write(); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Get(key); err == nil || got != nil {
		t.Fatalf("missing key: %x %v", got, err)
	}
}

func TestVerifiedProfileCutAndPinnedPublication(t *testing.T) {
	for _, profile := range []FetchProfile{FetchProfileFull, FetchProfileBlocks, FetchProfileMinimal, FetchProfileLatest} {
		t.Run(string(profile), func(t *testing.T) {
			dir := t.TempDir()
			identity, pub, _, head := seedMultiDomainLatestAndHistoryFixture(t, dir)
			keys := []ed25519.PublicKey{pub}
			check := func(db ethdb.KeyValueReader) {
				row, ok, err := rawdb.ReadStateTxRange(db, head.BlockNum)
				if err != nil || !ok || row.BeginTxNum != 1 || row.EndTxNum != head.TxNum || row.BlockHash != head.BlockHash {
					t.Fatalf("lost verified cut: %+v %v", row, err)
				}
			}
			mem := &restoreSyncCounter{KeyValueStore: rawdb.NewMemoryDatabase()}
			defer mem.Close()
			if _, err := RestoreSnapshotFromVerifiedCatalogWithOptions(restoreDecorator{mem}, dir, identity, keys, RestoreVerifiedSnapshotOptions{Profile: profile}); err != nil {
				t.Fatal(err)
			}
			check(mem)
			if mem.syncs < 2 {
				t.Fatalf("only %d syncs", mem.syncs)
			}
			unlock, err := AcquireSnapshotMigrationLock(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer unlock()
			pin, err := PinVerifiedCatalogManifest(dir, identity, keys, profile, 0)
			if err != nil {
				t.Fatal(err)
			}
			pin.Manifest().Segments = nil
			if err := os.Remove(filepath.Join(dir, SnapshotCatalogFile)); err != nil {
				t.Fatal(err)
			}
			db := openTestPebbleForIngestRestore(t, t.TempDir())
			defer db.Close()
			checked := false
			opts := IngestRestoreOptions{}
			opts.FinalMetadata = func(ethdb.KeyValueWriter, rawdb.StateCommitmentHead) error {
				if pending, err := rawdb.StateCommitmentRestoreInProgress(db); err != nil || !pending {
					t.Fatalf("premature marker clearance: %v %v", pending, err)
				}
				m, err := LoadProductionManifest(dir)
				if profile == FetchProfileFull || profile == FetchProfileMinimal {
					if !os.IsNotExist(err) {
						t.Fatalf("expected removed root: %v", err)
					}
				} else if err != nil || len(m.Segments) != len(pin.Manifest().Segments) {
					t.Fatalf("wrong root: %v", err)
				}
				checked = true
				return nil
			}
			if _, _, err := RestoreSnapshotWithSSTIngestFromPinnedCatalog(db, pin, opts); err != nil {
				t.Fatal(err)
			}
			if !checked {
				t.Fatal("final metadata skipped")
			}
			check(db)
			if pending, err := rawdb.StateCommitmentRestoreInProgress(db); err != nil || pending {
				t.Fatalf("residual marker: %v %v", pending, err)
			}
		})
	}
}

func TestPinnedRestoreRootSyncFailureKeepsMarker(t *testing.T) {
	dir := t.TempDir()
	id, pub, _, _ := seedMultiDomainLatestAndHistoryFixture(t, dir)
	unlock, err := AcquireSnapshotMigrationLock(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	pin, err := PinVerifiedCatalogManifest(dir, id, []ed25519.PublicKey{pub}, FetchProfileBlocks, 0)
	if err != nil {
		t.Fatal(err)
	}
	db := openTestPebbleForIngestRestore(t, t.TempDir())
	defer db.Close()
	prev := testWriteManifestPostRenameSyncHook
	defer func() { testWriteManifestPostRenameSyncHook = prev }()
	failure := errors.New("directory sync failed")
	testWriteManifestPostRenameSyncHook = func(string) error { return failure }
	if _, _, err := RestoreSnapshotWithSSTIngestFromPinnedCatalog(db, pin, IngestRestoreOptions{}); !errors.Is(err, failure) {
		t.Fatalf("want sync failure: %v", err)
	}
	if pending, err := rawdb.StateCommitmentRestoreInProgress(db); err != nil || !pending {
		t.Fatal("lost marker")
	}
	if _, ok, err := rawdb.ReadStateCommitmentHead(db); err != nil || ok {
		t.Fatal("published HEAD")
	}
}

func TestLegacyCatalogLatestFetchScopedRoot(t *testing.T) {
	src, dst := t.TempDir(), t.TempDir()
	id, pub, priv, _ := seedMultiDomainLatestAndHistoryFixture(t, src)
	cat, err := LoadSnapshotCatalog(src)
	if err != nil {
		t.Fatal(err)
	}
	cat.ManifestPath = ManifestFile
	cat.ManifestChecksum, err = checksumFile(filepath.Join(src, ManifestFile))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := cat.signaturePayload()
	if err != nil {
		t.Fatal(err)
	}
	cat.Signature = hex.EncodeToString(ed25519.Sign(priv, payload))
	if err := writeSnapshotCatalog(src, cat); err != nil {
		t.Fatal(err)
	}
	client := snapshotRecorderClient(NewHTTPServer(HTTPServerConfig{Dir: src}))
	assertSnapshotHTTPResponse(t, client, http.MethodGet, "http://snapshot.test/"+ManifestFile, "", http.StatusOK, "no-cache", nil)
	keys := []ed25519.PublicKey{pub}
	if _, err := FetchRemoteSnapshot(t.Context(), FetchRemoteSnapshotOptions{BaseURL: "http://snapshot.test", HTTPClient: snapshotRecorderClient(http.FileServer(http.Dir(src))), Dir: dst, Expected: id, TrustedKeys: keys, Profile: FetchProfileLatest}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := VerifySignedSnapshotCatalogManifestProfile(dst, id, keys, FetchProfileLatest, 0); err != nil {
		t.Fatal(err)
	}
	m, err := LoadProductionManifest(dst)
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range m.Segments {
		if ref.Kind == SegmentHistory {
			t.Fatal("legacy root retained skipped history")
		}
	}
	if err := os.WriteFile(filepath.Join(src, ManifestFile), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	assertSnapshotHTTPResponse(t, client, http.MethodGet, "http://snapshot.test/"+ManifestFile, "", http.StatusServiceUnavailable, "", nil)
}
