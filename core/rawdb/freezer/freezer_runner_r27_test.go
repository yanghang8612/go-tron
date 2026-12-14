package freezer_test

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/tronprotocol/go-tron/common"
	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	coretypes "github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

type r27TestChain struct {
	db         ethdb.KeyValueStore
	chainDB    *rawdb.ChainDB
	solidified int64
}

func (c *r27TestChain) LatestSolidifiedBlockNum() int64 { return c.solidified }
func (c *r27TestChain) DB() ethdb.KeyValueStore         { return c.db }

func (c *r27TestChain) ReadBlockRawStrict(number uint64) ([]byte, bool, error) {
	return rawdb.ReadBlockRawStrict(c.chainDB, number)
}

func (c *r27TestChain) ReadTransactionInfosRawStrict(number uint64) ([]byte, bool, error) {
	return rawdb.ReadTransactionInfosRawStrict(c.chainDB, number)
}

func (c *r27TestChain) ReadBlockHashByNumberStrict(number uint64) (common.Hash, bool, error) {
	return rawdb.ReadBlockHashByNumberStrict(c.chainDB, number)
}

func (c *r27TestChain) ReadBlockStateRootRaw(hash common.Hash) ([]byte, error) {
	raw, ok, err := rawdb.ReadHotBlockStateRootRaw(c.db, hash)
	if err != nil || !ok {
		return nil, err
	}
	return raw, nil
}

func plantR27TestBlock(t *testing.T, db ethdb.KeyValueStore, num uint64) common.Hash {
	t.Helper()
	pb := &corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    int64(num),
				Timestamp: int64(1_700_000_000_000 + num*3000),
			},
		},
	}
	rawBlock, err := proto.Marshal(pb)
	if err != nil {
		t.Fatal(err)
	}
	blk, err := coretypes.UnmarshalBlock(rawBlock)
	if err != nil {
		t.Fatal(err)
	}
	h := blk.Hash()
	if err := rawdb.WriteBlock(db, blk); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, num, nil); err != nil {
		t.Fatal(err)
	}
	var sr common.Hash
	binary.BigEndian.PutUint64(sr[:8], num+1000)
	if err := rawdb.WriteBlockStateRoot(db, h, sr); err != nil {
		t.Fatal(err)
	}
	return h
}

func TestRound27_R26_P2_2_PostRenameMetaSyncFailureRecoversThroughOnePass(t *testing.T) {
	for _, faultStage := range []string{"before_dir_sync", "before_reopen"} {
		t.Run(faultStage, func(t *testing.T) {
			dir := t.TempDir()
			fz, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, chainfreezer.FreezerTableSet())
			if err != nil {
				t.Fatal(err)
			}
			defer fz.Close()

			db := rawdb.NewMemoryDatabase()
			defer db.Close()
			hashes := make(map[uint64]common.Hash)
			for n := uint64(0); n <= 13; n++ {
				hashes[n] = plantR27TestBlock(t, db, n)
			}
			chain := &r27TestChain{db: db, chainDB: rawdb.NewChainDB(db, rawdb.NewFreezerReader(fz)), solidified: 10}
			for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
				if err := rawdb.WriteStageProgressWithHash(db, stage, 13, hashes[13]); err != nil {
					t.Fatal(err)
				}
			}

			r := chainfreezer.New(chain, fz, chainfreezer.Config{
				Enabled:      true,
				MarginBlocks: 1,
				BatchBlocks:  16,
				Interval:     time.Hour,
				SyncActive:   func() bool { return false },
			})

			// 1. Freeze and sync 10 rows [0,10): flushOffset = (10+1)*6 = 66.
			if frozen, err := r.OnePass(); err != nil || frozen != 10 {
				t.Fatalf("initial OnePass() = (%d, %v), want (10, nil)", frozen, err)
			}
			if off, dirty, ren := fz.TableMetaStateForTest("state_roots"); off != 66 || dirty || ren {
				t.Fatalf("after initial OnePass: meta=(%d, dirty=%v, ren=%v), want (66, false, false)", off, dirty, ren)
			}

			// 2. Advance solidified so blocks 10..11 become freezable (index size 78),
			//    and inject a post-rename metadata sync failure on state_roots.meta!
			chain.solidified = 12
			srMetaPath := filepath.Clean(filepath.Join(dir, "state_roots.meta"))
			injected := errors.New("injected post-rename metadata failure: " + faultStage)
			restore := rawdbfreezer.SetFreezerMetaFaultHookForTest(func(stage, metaPath, _ string, _ *os.File) error {
				if stage == faultStage && filepath.Clean(metaPath) == srMetaPath {
					return injected
				}
				return nil
			})
			_, err = r.OnePass()
			restore()
			if !errors.Is(err, injected) {
				t.Fatalf("OnePass with %s fault err=%v, want %v", faultStage, err, injected)
			}

			// Confirm the exact R26-P2-2 post-rename dirty state: cached flushOffset=66,
			// dirty=true, renamedDirty=true, hot duplicates [10,12) preserved!
			if off, dirty, ren := fz.TableMetaStateForTest("state_roots"); off != 66 || !dirty || !ren {
				t.Fatalf("post-fault meta = (%d, dirty=%v, ren=%v), want (66, true, true)", off, dirty, ren)
			}
			for _, n := range []uint64{10, 11} {
				if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(db, n); err != nil || !hasB || !hasTI {
					t.Fatalf("hot row %d deleted despite Sync fault: hasB=%v hasTI=%v err=%v", n, hasB, hasTI, err)
				}
			}

			// 3. Clear fault and invoke OnePass() again: MUST recover without stalling,
			//    reconcile dirty metadata to 78, delete hot duplicates [10,12), and advance stage!
			if _, err := r.OnePass(); err != nil {
				t.Fatalf("recovery OnePass() after clearing %s fault failed: %v", faultStage, err)
			}
			if off, dirty, ren := fz.TableMetaStateForTest("state_roots"); off != 78 || dirty || ren {
				t.Fatalf("post-recovery meta = (%d, dirty=%v, ren=%v), want (78, false, false)", off, dirty, ren)
			}
			for _, n := range []uint64{10, 11} {
				if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(db, n); err != nil || hasB || hasTI {
					t.Fatalf("hot duplicate %d remained after recovery OnePass: hasB=%v hasTI=%v err=%v", n, hasB, hasTI, err)
				}
			}
			if stagePos, _, err := rawdb.ReadStageProgress(db, rawdb.StageChainFreezer); err != nil || stagePos != 11 {
				t.Fatalf("StageChainFreezer after recovery = %d (err=%v), want 11", stagePos, err)
			}
		})
	}

	t.Run("unexplainedExternalMetaTamperingStillRejected", func(t *testing.T) {
		dir := t.TempDir()
		fz, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, chainfreezer.FreezerTableSet())
		if err != nil {
			t.Fatal(err)
		}
		defer fz.Close()

		db := rawdb.NewMemoryDatabase()
		defer db.Close()
		hashes := make(map[uint64]common.Hash)
		for n := uint64(0); n <= 12; n++ {
			hashes[n] = plantR27TestBlock(t, db, n)
		}
		// Seed 8 synced V1 rows directly, retaining hot duplicates [0,8).
		if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				b, _, _ := rawdb.ReadBlockRawStrict(db, n)
				ti, _, _ := rawdb.ReadTransactionInfosRawStrict(db, n)
				sr, _, _ := rawdb.ReadHotBlockStateRootRaw(db, hashes[n])
				if err := op.AppendRaw("bodies", n, b); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, ti); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, sr); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := fz.Sync(); err != nil {
			t.Fatal(err)
		}

		// Tamper state_roots.meta in place with flushOffset=24 while dirty flags are false!
		tampered, err := rlp.EncodeToBytes(struct {
			Version     uint16
			VirtualTail uint64
			FlushOffset uint64
		}{
			Version:     2,
			VirtualTail: 0,
			FlushOffset: 24,
		})
		if err != nil {
			t.Fatal(err)
		}
		fh, err := os.OpenFile(filepath.Join(dir, "state_roots.meta"), os.O_WRONLY|os.O_TRUNC, 0644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fh.Write(tampered); err != nil {
			_ = fh.Close()
			t.Fatal(err)
		}
		if err := fh.Close(); err != nil {
			t.Fatal(err)
		}

		chain := &r27TestChain{db: db, chainDB: rawdb.NewChainDB(db, rawdb.NewFreezerReader(fz)), solidified: 12}
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(db, stage, 12, hashes[12]); err != nil {
				t.Fatal(err)
			}
		}
		r := chainfreezer.New(chain, fz, chainfreezer.Config{
			Enabled:      true,
			MarginBlocks: 5,
			BatchBlocks:  8,
			Interval:     time.Hour,
			SyncActive:   func() bool { return false },
		})
		if _, err := r.OnePass(); err == nil || !strings.Contains(err.Error(), "conflicts with live") {
			t.Fatalf("OnePass with unexplained tampered .meta err=%v, want conflicts with live", err)
		}
		for n := uint64(0); n < 8; n++ {
			if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(db, n); err != nil || !hasB || !hasTI {
				t.Fatalf("hot row %d deleted despite tampered .meta!", n)
			}
		}
	})
}
