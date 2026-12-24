package freezer

import (
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func TestV1AuditF06_UnalignedSnapshotRestoreBridgesToDirectV2Alignment(t *testing.T) {
	for _, windowed := range []bool{false, true} {
		name := "full_restore_head2"
		if windowed {
			name = "windowed_restore_tail5"
		}
		t.Run(name, func(t *testing.T) {
			fz := newFreezer(t)
			fc := newFakeChain()
			t.Cleanup(func() { _ = fc.db.Close() })

			hashes := make(map[uint64]tcommon.Hash)
			for n := uint64(0); n <= 20; n++ {
				h, _ := plantMultiTxBlock(t, fc, n, 1)
				hashes[n] = h
			}

			var restoredHead, anchorBlock uint64
			if !windowed {
				// Simulate full snapshot restore of blocks [0,1] -> head=2 (not divisible by 8).
				restoredHead = 2
				anchorBlock = 1
				if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
					for n := uint64(0); n < restoredHead; n++ {
						rawBlk, _, _ := fc.ReadBlockRawStrict(n)
						rawTx, _, _ := fc.ReadTransactionInfosRawStrict(n)
						rawSR, _ := fc.ReadBlockStateRootRaw(hashes[n])
						if err := op.AppendRaw(rawdbAncientBlocks, n, rawBlk); err != nil {
							return err
						}
						if err := op.AppendRaw(rawdbAncientTxInfos, n, rawTx); err != nil {
							return err
						}
						if err := op.AppendRaw(rawdbAncientStateRoots, n, rawSR); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			} else {
				// Simulate windowed snapshot restore with tailBlock=5 (not divisible by 8).
				restoredHead = 5
				anchorBlock = 5
				if err := fz.AdvanceExpiredV2Range(0, restoredHead); err != nil {
					t.Fatal(err)
				}
			}

			if err := rawdb.WriteAncientRestoreAlignmentBoundary(fc.db, restoredHead, anchorBlock, hashes[anchorBlock]); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageFinish, 20, hashes[20]); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageTxLookup, 20, hashes[20]); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageStateHistoryIndex, 20, hashes[20]); err != nil {
				t.Fatal(err)
			}
			fc.setSolidified(20)

			r := New(fc, fz, Config{
				Enabled:                 true,
				MarginBlocks:            1,
				BatchBlocks:             4,
				V2Enabled:               true,
				DirectV2:                true,
				V2SegmentBlocks:         8,
				V2FrameBlocks:           4,
				TransactionIndexEnabled: true,
				BlockExpiryWindow:       12,
				Interval:                time.Hour,
				SyncActive:              func() bool { return false },
			})

			// Pass 1: publishes the single alignment bridge [restoredHead, 8) and clears boundary.
			frozen1, err := r.OnePass()
			if err != nil {
				t.Fatalf("bridge OnePass() err = %v", err)
			}
			if frozen1 != 8-restoredHead {
				t.Fatalf("bridge OnePass() froze %d blocks, want %d", frozen1, 8-restoredHead)
			}
			if head, err := fz.Ancients(); err != nil || head != 8 {
				t.Fatalf("post-bridge Ancients() = (%d, %v), want (8, nil)", head, err)
			}
			if _, _, _, ok, err := rawdb.ReadAncientRestoreAlignmentBoundary(fc.db); err != nil || ok {
				t.Fatalf("expected restore alignment boundary cleared after bridge, ok=%v err=%v", ok, err)
			}

			// Pass 2: normal aligned DirectV2 segment [8, 16) freezes cleanly.
			frozen2, err := r.OnePass()
			if err != nil {
				t.Fatalf("post-bridge aligned OnePass() err = %v", err)
			}
			if frozen2 != 8 {
				t.Fatalf("post-bridge aligned OnePass() froze %d blocks, want 8", frozen2)
			}
			if head, err := fz.Ancients(); err != nil || head != 16 {
				t.Fatalf("post-aligned Ancients() = (%d, %v), want (16, nil)", head, err)
			}
		})
	}
}

func TestV1AuditF20_ExpiryDeletesLegacyPerTxInfoWhenTxIndexPruneAdvanced(t *testing.T) {
	fz := newFreezer(t)
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })

	hashes := make(map[uint64]tcommon.Hash)
	var legacyTxID tcommon.Hash
	for n := uint64(0); n <= 16; n++ {
		h, txIDs := plantMultiTxBlock(t, fc, n, 1)
		hashes[n] = h
		if n == 2 && len(txIDs) > 0 {
			legacyTxID = txIDs[0]
			if err := fc.db.Put(append([]byte("ti-"), legacyTxID.Bytes()...), []byte("legacy-ti-payload")); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageFinish, 16, hashes[16]); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageTxLookup, 16, hashes[16]); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageStateHistoryIndex, 16, hashes[16]); err != nil {
		t.Fatal(err)
	}
	fc.setSolidified(16)

	r := New(fc, fz, Config{
		Enabled:                 true,
		MarginBlocks:            1,
		BatchBlocks:             4,
		V2Enabled:               true,
		DirectV2:                true,
		V2SegmentBlocks:         8,
		V2FrameBlocks:           4,
		TransactionIndexEnabled: true,
		BlockExpiryWindow:       8,
		Interval:                time.Hour,
		SyncActive:              func() bool { return false },
	})

	// Pass 1: freezes [0,8) and advances tx-index prune stage.
	if _, err := r.OnePass(); err != nil {
		t.Fatalf("pass 1 OnePass() err = %v", err)
	}
	// Advance solidified so [0,8) expires on pass 2 (solid=24, window=8 -> expireTarget=16).
	for n := uint64(17); n <= 24; n++ {
		h, _ := plantMultiTxBlock(t, fc, n, 1)
		hashes[n] = h
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageFinish, 24, hashes[24]); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageTxLookup, 24, hashes[24]); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageStateHistoryIndex, 24, hashes[24]); err != nil {
		t.Fatal(err)
	}
	fc.setSolidified(24)

	if _, err := r.OnePass(); err != nil {
		t.Fatalf("pass 2 OnePass() err = %v", err)
	}
	has, err := fc.db.Has(append([]byte("ti-"), legacyTxID.Bytes()...))
	if err != nil {
		t.Fatal(err)
	}
	if has {
		t.Fatal("legacy ti-* row survived block expiry")
	}
}
