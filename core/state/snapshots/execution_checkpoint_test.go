package snapshots

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestExecutionCheckpointSameCutAtomicRestore(t *testing.T) {
	for _, present := range []bool{false, true} {
		for _, abort := range []bool{false, true} {
			source := rawdb.NewMemoryDatabase()
			owner := coldBuilderOwner(7)
			if present {
				if err := rawdb.WriteCycleRewardPending(source, 8, map[common.Address]int64{owner: 91}); err != nil {
					t.Fatal(err)
				}
			}
			seedTestMuHashHead(t, source, 9, 12, common.Hash{9})
			dir := t.TempDir()
			built, err := NewAggregator(dir).BuildLatest(source, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: 12})
			if err != nil {
				t.Fatal(err)
			}
			identity := chainFreezerTestIdentity()
			built.Manifest.Chain = &identity
			if err := PublishManifest(dir, built.Manifest); err != nil {
				t.Fatal(err)
			}
			db := rawdb.NewMemoryDatabase()
			opts := RestoreVerifiedSnapshotOptions{BeforePublish: func(staged ethdb.KeyValueStore, m *Manifest) error {
				if _, ok, err := rawdb.ReadStateCommitmentHead(db); err != nil || ok {
					t.Fatalf("HEAD exposed before publish %v %v", ok, err)
				}
				if _, _, ok, err := rawdb.ReadCycleRewardPending(db); err != nil || ok {
					t.Fatalf("pending exposed before publish %v %v", ok, err)
				}
				_, rewards, ok, err := rawdb.ReadCycleRewardPending(staged)
				if err != nil || ok != present || (present && rewards[owner] != 91) {
					t.Fatalf("overlay pending %v %v %v", rewards, ok, err)
				}
				if abort {
					return errors.New("prepublish chain failure")
				}
				return nil
			}}
			_, err = RestoreLatestFromVerifiedManifestWithOptions(db, dir, identity, opts)
			marker, markerErr := rawdb.StateCommitmentRestoreInProgress(db)
			if markerErr != nil {
				t.Fatal(markerErr)
			}
			if abort {
				if err == nil || !marker {
					t.Fatalf("abort=%v marker=%v", err, marker)
				}
			} else {
				if err != nil || marker {
					t.Fatalf("restore=%v marker=%v", err, marker)
				}
				_, rewards, ok, err := rawdb.ReadCycleRewardPending(db)
				if err != nil || ok != present || (present && rewards[owner] != 91) {
					t.Fatalf("pending %v %v %v", rewards, ok, err)
				}
			}
		}
	}
}

func TestExecutionCheckpointRejectsMissingOrWrongCut(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	head := seedTestMuHashHead(t, db, 1, 1, common.Hash{1})
	dir := t.TempDir()
	value, err := encodeExecutionCheckpoint(db, head)
	if err != nil {
		t.Fatal(err)
	}
	for _, offset := range []int{0, 40, 72, 97} {
		bad := bytes.Clone(value)
		bad[offset] ^= 1
		if _, err := decodeExecutionCheckpoint(bad); err == nil {
			t.Fatalf("invalid field%d accepted", offset)
		}
	}
	refs, err := NewAggregator(dir).buildLatestSegments(db, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}
	kept := refs[:0]
	for _, ref := range refs {
		if ref.Dataset != SegmentDatasetExecutionCheckpoint {
			kept = append(kept, ref)
		}
	}
	if err := NewManifest(1, 1, kept).Validate(); err == nil {
		t.Fatal("missing execution checkpoint accepted")
	}
	// A record with a different HEAD identity remains valid bytes but fails cut authentication.
	bad := bytes.Clone(value)
	bad[8] ^= 1
	ref, _, btree, err := writeLatestBinarySegmentWithCompanionsContext(context.Background(), dir, SegmentRef{Dataset: SegmentDatasetExecutionCheckpoint, Kind: SegmentLatest, FromTxNum: 1, ToTxNum: 1, Path: "bad-execution.seg"}, func(yield func(LatestEntry) error) error {
		return yield(LatestEntry{Key: rawdb.CycleRewardPendingKey(), Value: bad})
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	kept = append(kept, ref, btree)
	identity := chainFreezerTestIdentity()
	if err := PublishManifest(dir, NewManifestForChain(1, 1, kept, identity)); err != nil {
		t.Fatal(err)
	}
	target := rawdb.NewMemoryDatabase()
	if _, err := RestoreLatestFromVerifiedManifest(target, dir, identity); err == nil {
		t.Fatal("execution checkpoint with wrong HEAD identity published")
	}
	if _, present, err := rawdb.ReadStateCommitmentHead(target); err != nil || present {
		t.Fatalf("bad cut published HEAD %v %v", present, err)
	}
}

func TestExecutionCheckpoint_ResolvesTxRangeFromJournalAndColdV7Fallback(t *testing.T) {
	// Subtest 1: Greenfield DB has NO Pebble state-tx-range-v1-* row ->
	// WithExecutionCheckpointTxRangeResolver resolves it from ArchiveJournal!
	t.Run("ArchiveJournalResolver", func(t *testing.T) {
		source := rawdb.NewMemoryDatabase()
		head := seedTestMuHashHead(t, source, 9, 12, common.Hash{9})
		// Delete the hot Pebble StateTxRange row to simulate greenfield chaindata!
		if err := rawdb.DeleteStateTxRange(source, head.BlockNum); err != nil {
			t.Fatal(err)
		}
		if _, present, err := rawdb.ReadStateTxRange(source, head.BlockNum); err != nil || present {
			t.Fatalf("expected Pebble StateTxRange absent: present=%v err=%v", present, err)
		}

		// Seed ArchiveJournal with block 9's exact StateTxRange.
		j, err := archivejournal.Open(archivejournal.Config{
			Dir:          filepath.Join(t.TempDir(), "journal"),
			StateEnabled: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		sf, err := archivejournal.EncodeStateBlockFrame(&rawdb.StateTxRange{
			BlockNum:   head.BlockNum,
			BlockHash:  head.BlockHash,
			BeginTxNum: 10,
			EndTxNum:   head.TxNum,
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := j.AppendBlockFrames([]archivejournal.FlushedBlockFrames{{BlockNum: head.BlockNum, StateFrame: sf}}); err != nil {
			t.Fatal(err)
		}
		if err := j.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := j.PublishAppended(); err != nil {
			t.Fatal(err)
		}

		// Without resolver (and empty dir): must fail closed!
		dir := t.TempDir()
		if _, err := NewAggregator(dir).BuildLatestContext(context.Background(), source, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: head.TxNum}); err == nil {
			t.Fatal("expected BuildLatestContext without StateTxRange or resolver to fail")
		}

		// With ArchiveJournal StateView resolver: succeeds AND restores cleanly!
		view, release := j.PinStateView(head.BlockNum)
		defer release()
		ctx := WithExecutionCheckpointTxRangeResolver(context.Background(), view.ReadStateTxRange)
		built, err := NewAggregator(dir).BuildLatestContext(ctx, source, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: head.TxNum})
		if err != nil {
			t.Fatalf("BuildLatestContext with ArchiveJournal resolver failed: %v", err)
		}
		identity := chainFreezerTestIdentity()
		built.Manifest.Chain = &identity
		if err := PublishManifest(dir, built.Manifest); err != nil {
			t.Fatal(err)
		}
		restored := rawdb.NewMemoryDatabase()
		if _, err := RestoreLatestFromVerifiedManifest(restored, dir, identity); err != nil {
			t.Fatalf("RestoreLatestFromVerifiedManifest failed: %v", err)
		}
		gotRange, ok, err := rawdb.ReadStateTxRange(restored, head.BlockNum)
		if err != nil || !ok || gotRange.BeginTxNum != 10 || gotRange.EndTxNum != head.TxNum || gotRange.BlockHash != head.BlockHash {
			t.Fatalf("unexpected restored StateTxRange: %+v ok=%v err=%v", gotRange, ok, err)
		}
	})

	// Subtest 2: Automatic cold V7 fallback when dir already has published V7
	// covering head.BlockNum and Pebble has no state-tx-range-v1-* row.
	t.Run("ColdV7ManifestFallback", func(t *testing.T) {
		source := rawdb.NewMemoryDatabase()
		head := seedTestMuHashHead(t, source, 5, 10, common.Hash{0, 5})
		if err := rawdb.DeleteStateTxRange(source, head.BlockNum); err != nil {
			t.Fatal(err)
		}

		dir := t.TempDir()
		j, err := archivejournal.Open(archivejournal.Config{
			Dir:          filepath.Join(t.TempDir(), "journal"),
			StateEnabled: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		owner := coldBuilderOwner(3)
		frames := make([]archivejournal.FlushedBlockFrames, 0, 5)
		tx := uint64(1)
		for blk := uint64(1); blk <= 5; blk++ {
			bh := common.Hash{0, byte(blk)}
			f, err := archivejournal.EncodeStateBlockFrame(&rawdb.StateTxRange{
				BlockNum:   blk,
				BlockHash:  bh,
				BeginTxNum: tx,
				EndTxNum:   tx + 1,
			}, []*rawdb.StateDomainChange{{
				BlockNum: blk, BlockHash: bh, TxNum: tx, Seq: 1,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner, Domain: kvdomains.ContractStorage,
				Key: []byte{byte(blk)}, PrevExists: true, Prev: []byte("v"),
			}})
			if err != nil {
				t.Fatal(err)
			}
			frames = append(frames, archivejournal.FlushedBlockFrames{BlockNum: blk, StateFrame: f})
			tx += 2
		}
		if err := j.AppendBlockFrames(frames); err != nil {
			t.Fatal(err)
		}
		if err := j.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := j.PublishAppended(); err != nil {
			t.Fatal(err)
		}
		h, sealed, err := j.SealActiveStateIfNonEmpty()
		if err != nil || !sealed {
			t.Fatalf("seal: sealed=%v err=%v", sealed, err)
		}
		refs, err := BuildV7HistoryFromJournalExtent(context.Background(), h, dir, 1)
		h.Release()
		if err != nil {
			t.Fatal(err)
		}
		pub := NewManifestPublisher(ManifestPublisherConfig{Dir: dir, CoalesceWindow: -1})
		defer pub.Close()
		if _, err := pub.Publish(context.Background(), ManifestMutation{
			Lane:         maintenance.LaneStateHistory,
			Kind:         MutationAddHistory,
			Priority:     PublishImmediate,
			NewSegments:  refs,
			VisibleTxEnd: head.TxNum,
		}); err != nil {
			t.Fatal(err)
		}

		// Even with NO context resolver, buildExecutionCheckpointSegments automatically resolves from cold V7 in dir!
		if _, err := NewAggregator(dir).BuildLatestContext(context.Background(), source, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: head.TxNum}); err != nil {
			t.Fatalf("BuildLatestContext cold V7 fallback failed: %v", err)
		}
	})
}
