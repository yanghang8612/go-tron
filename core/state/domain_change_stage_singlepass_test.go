package state

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func testSinglePassAddr(i int) tcommon.Address {
	var a tcommon.Address
	a[0] = 0x41
	binary.BigEndian.PutUint64(a[1:9], uint64(i+1))
	return a
}

type singlePassWorkloadResult struct {
	root          tcommon.Hash
	inMemChanges  []*rawdb.StateDomainChange
	persistedB2   []*rawdb.StateDomainChange
	persistedB3   []*rawdb.StateDomainChange
	txRangeB2     *rawdb.StateTxRange
	txRangeB3     *rawdb.StateTxRange
	postingHitsB2 []*rawdb.StateDomainChange
	rawDBSnapshot map[string][]byte
}

func snapshotMemoryDB(t *testing.T, db ethdb.Database) map[string][]byte {
	t.Helper()
	out := make(map[string][]byte)
	it := db.NewIterator(nil, nil)
	defer it.Release()
	for it.Next() {
		out[string(it.Key())] = bytes.Clone(it.Value())
	}
	if err := it.Error(); err != nil {
		t.Fatalf("db iterator error: %v", err)
	}
	return out
}

func readPersistedBlockChanges(t *testing.T, db ethdb.Database, blockNum uint64) []*rawdb.StateDomainChange {
	t.Helper()
	var rows []*rawdb.StateDomainChange
	err := rawdb.IterateStateDomainChanges(db, blockNum, func(ch *rawdb.StateDomainChange) (bool, error) {
		rows = append(rows, cloneStateDomainChangesWithVisits([]*rawdb.StateDomainChange{ch}, nil)[0])
		return true, nil
	})
	if err != nil {
		t.Fatalf("IterateStateDomainChanges(%d): %v", blockNum, err)
	}
	return rows
}

func assertStateDomainChangesEqual(t *testing.T, label string, got, want []*rawdb.StateDomainChange, checkNext bool) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s change count mismatch: got=%d want=%d", label, len(got), len(want))
	}
	for i := range want {
		g, w := got[i], want[i]
		if g.BlockNum != w.BlockNum ||
			g.BlockHash != w.BlockHash ||
			g.TxNum != w.TxNum ||
			g.Seq != w.Seq ||
			g.Domain != w.Domain ||
			g.FlatDomain != w.FlatDomain ||
			g.Owner != w.Owner ||
			g.Generation != w.Generation ||
			g.PrevExists != w.PrevExists ||
			g.NextExists != w.NextExists ||
			!bytes.Equal(g.Key, w.Key) ||
			!bytes.Equal(g.Prev, w.Prev) ||
			(checkNext && !bytes.Equal(g.Next, w.Next)) {
			t.Fatalf("%s change[%d] mismatch:\ngot =%+v\nwant=%+v", label, i, g, w)
		}
	}
}

func runSinglePassWorkload(t *testing.T, singlePass bool, useCollectFinal bool) singlePassWorkloadResult {
	t.Helper()
	db := ethrawdb.NewMemoryDatabase()
	sdb, err := New(tcommon.Hash{}, NewDatabase(db))
	if err != nil {
		t.Fatal(err)
	}
	// Seed initial accounts and KV rows in block 1.
	for i := 0; i < 8; i++ {
		addr := testSinglePassAddr(i)
		sdb.CreateAccount(addr, corepb.AccountType_Normal)
		sdb.AddBalance(addr, 10_000)
		sdb.SetAccountKV(addr, kvdomains.AccountAssetV2, []byte("1000001"), []byte{0, 0, 0, 0, 0, 0, 0, byte(i + 1)})
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	// Block 2: multi-tx workload with transfers, KV writes, intra-tx revert, and delete/recreate.
	txRange := &rawdb.StateTxRange{
		BlockNum:   2,
		BlockHash:  tcommon.HexToHash("0x02"),
		BeginTxNum: 100,
		EndTxNum:   110,
	}
	cfg := DefaultStateDomainChangePublicationConfig()
	cfg.SinglePassCommit = singlePass
	stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, cfg)
	if err != nil {
		t.Fatal(err)
	}

	// Tx 0: balance transfer + KV update
	m0 := stage.JournalMark()
	sdb.SubBalance(testSinglePassAddr(0), 500)
	sdb.AddBalance(testSinglePassAddr(1), 500)
	sdb.SetAccountKV(testSinglePassAddr(0), kvdomains.AccountAssetV2, []byte("1000001"), []byte{0, 0, 0, 0, 0, 0, 0, 99})
	if err := stage.FlushOrdinal(m0, 0); err != nil {
		t.Fatal(err)
	}

	// Tx 1: reverted tx (zero-net ordinal)
	m1 := stage.JournalMark()
	snap := sdb.Snapshot()
	sdb.SubBalance(testSinglePassAddr(2), 100)
	sdb.SetAccountKV(testSinglePassAddr(2), kvdomains.AccountAssetV2, []byte("1000001"), []byte{1, 2, 3})
	sdb.RevertToSnapshot(snap)
	if err := stage.FlushOrdinal(m1, 1); err != nil {
		t.Fatal(err)
	}

	// Tx 2: touch same account as Tx 0 + create fresh account
	m2 := stage.JournalMark()
	sdb.SubBalance(testSinglePassAddr(0), 250)
	sdb.CreateAccount(testSinglePassAddr(99), corepb.AccountType_Normal)
	sdb.AddBalance(testSinglePassAddr(99), 250)
	if err := stage.FlushOrdinal(m2, 2); err != nil {
		t.Fatal(err)
	}

	// Tx 3 & 4: delete account and recreate (tests physical generation bump)
	m3 := stage.JournalMark()
	sdb.DeleteAccount(testSinglePassAddr(3))
	if err := stage.FlushOrdinal(m3, 3); err != nil {
		t.Fatal(err)
	}
	m4 := stage.JournalMark()
	sdb.CreateAccount(testSinglePassAddr(3), corepb.AccountType_Normal)
	sdb.AddBalance(testSinglePassAddr(3), 777)
	if err := stage.FlushOrdinal(m4, 4); err != nil {
		t.Fatal(err)
	}

	// Block-final reward mutation
	sdb.AddBalance(testSinglePassAddr(7), 16_000_000)

	var inMem []*rawdb.StateDomainChange
	if useCollectFinal {
		changes, pubCfg, release, ok, err := stage.CollectFinal()
		if err != nil || !ok {
			t.Fatalf("CollectFinal failed: ok=%v err=%v", ok, err)
		}
		inMem = cloneStateDomainChangesWithVisits(changes, nil)
		runner := NewStateDomainChangeRunner(db, pubCfg)
		if _, err := runner.publishBlock(changes); err != nil {
			t.Fatalf("publishBlock: %v", err)
		}
		if release != nil {
			release()
		}
	} else {
		if err := stage.FlushFinal(); err != nil {
			t.Fatal(err)
		}
	}
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	// Block 3: verify clean reset and next-block execution after Commit.
	txRange3 := &rawdb.StateTxRange{
		BlockNum:   3,
		BlockHash:  tcommon.HexToHash("0x03"),
		BeginTxNum: 111,
		EndTxNum:   115,
	}
	stage3, err := sdb.BeginDomainChangeStageWithConfig(db, txRange3, cfg)
	if err != nil {
		t.Fatalf("block 3 stage after Commit failed: %v", err)
	}
	m30 := stage3.JournalMark()
	sdb.AddBalance(testSinglePassAddr(1), 1)
	if err := stage3.FlushOrdinal(m30, 0); err != nil {
		t.Fatal(err)
	}
	if err := stage3.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	r2, ok2, err := rawdb.ReadStateTxRange(db, 2)
	if err != nil || !ok2 {
		t.Fatalf("ReadStateTxRange(2): ok=%v err=%v", ok2, err)
	}
	r3, ok3, err := rawdb.ReadStateTxRange(db, 3)
	if err != nil || !ok3 {
		t.Fatalf("ReadStateTxRange(3): ok=%v err=%v", ok3, err)
	}

	gen0, _, err := rawdb.ReadStateKVGeneration(db, testSinglePassAddr(0))
	if err != nil {
		t.Fatalf("ReadStateKVGeneration: %v", err)
	}
	var postingHits []*rawdb.StateDomainChange
	err = rawdb.IterateStateDomainChangesByKey(db, 99, 115, rawdb.StateFlatDomainKVLatest, testSinglePassAddr(0), gen0, kvdomains.AccountAssetV2, []byte("1000001"), func(ch *rawdb.StateDomainChange) (bool, error) {
		postingHits = append(postingHits, cloneStateDomainChangesWithVisits([]*rawdb.StateDomainChange{ch}, nil)[0])
		return true, nil
	})
	if err != nil {
		t.Fatalf("IterateStateDomainChangesByKey: %v", err)
	}
	if len(postingHits) == 0 {
		t.Fatalf("expected non-empty posting-index hits for addr 0 KV")
	}

	return singlePassWorkloadResult{
		root:          root,
		inMemChanges:  inMem,
		persistedB2:   readPersistedBlockChanges(t, db, 2),
		persistedB3:   readPersistedBlockChanges(t, db, 3),
		txRangeB2:     r2,
		txRangeB3:     r3,
		postingHitsB2: postingHits,
		rawDBSnapshot: snapshotMemoryDB(t, db),
	}
}

func TestDomainChangeStageSinglePassParity(t *testing.T) {
	for _, useCollectFinal := range []bool{false, true} {
		want := runSinglePassWorkload(t, false, useCollectFinal)
		got := runSinglePassWorkload(t, true, useCollectFinal)
		if got.root != want.root {
			t.Fatalf("collectFinal=%v root mismatch: got=%x want=%x", useCollectFinal, got.root, want.root)
		}
		if *got.txRangeB2 != *want.txRangeB2 || *got.txRangeB3 != *want.txRangeB3 {
			t.Fatalf("collectFinal=%v txRange mismatch: got=(%+v,%+v) want=(%+v,%+v)", useCollectFinal, got.txRangeB2, got.txRangeB3, want.txRangeB2, want.txRangeB3)
		}
		if len(want.persistedB2) == 0 || len(want.persistedB3) == 0 {
			t.Fatalf("collectFinal=%v expected non-empty persisted rows", useCollectFinal)
		}
		assertStateDomainChangesEqual(t, "persistedB2", got.persistedB2, want.persistedB2, false)
		assertStateDomainChangesEqual(t, "persistedB3", got.persistedB3, want.persistedB3, false)
		assertStateDomainChangesEqual(t, "postingHitsB2", got.postingHitsB2, want.postingHitsB2, false)
		if useCollectFinal {
			assertStateDomainChangesEqual(t, "inMemChanges", got.inMemChanges, want.inMemChanges, true)
		}
		if len(got.rawDBSnapshot) != len(want.rawDBSnapshot) {
			t.Fatalf("collectFinal=%v raw DB key count mismatch: got=%d want=%d", useCollectFinal, len(got.rawDBSnapshot), len(want.rawDBSnapshot))
		}
		for k, wv := range want.rawDBSnapshot {
			gv, ok := got.rawDBSnapshot[k]
			if !ok || !bytes.Equal(gv, wv) {
				t.Fatalf("collectFinal=%v raw DB mismatch for key %x", useCollectFinal, []byte(k))
			}
		}
	}
}

func newSinglePassSeededState(t *testing.T) (ethdb.Database, *StateDB, tcommon.Address, tcommon.Address) {
	t.Helper()
	db := ethrawdb.NewMemoryDatabase()
	sdb, err := New(tcommon.Hash{}, NewDatabase(db))
	if err != nil {
		t.Fatal(err)
	}
	addrA, addrB := testSinglePassAddr(1), testSinglePassAddr(2)
	sdb.CreateAccount(addrA, corepb.AccountType_Normal)
	sdb.AddBalance(addrA, 10_000)
	sdb.CreateAccount(addrB, corepb.AccountType_Normal)
	sdb.AddBalance(addrB, 10_000)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	return db, sdb, addrA, addrB
}

func TestDomainChangeStageSinglePassFailClosedGuards(t *testing.T) {
	txRange := &rawdb.StateTxRange{
		BlockNum:   2,
		BlockHash:  tcommon.HexToHash("0x02"),
		BeginTxNum: 10,
		EndTxNum:   20,
	}
	singleCfg := DefaultStateDomainChangePublicationConfig()
	singleCfg.SinglePassCommit = true

	t.Run("reject_from_mark_and_mid_block_copy_and_terminal_flush", func(t *testing.T) {
		db, sdb, addrA, _ := newSinglePassSeededState(t)
		if _, err := sdb.BeginDomainChangeStageFromMarkWithConfig(db, txRange, 0, singleCfg); err == nil {
			t.Fatal("expected BeginDomainChangeStageFromMarkWithConfig to reject SinglePassCommit")
		}
		stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, singleCfg)
		if err != nil {
			t.Fatal(err)
		}
		m0 := stage.JournalMark()
		sdb.AddBalance(addrA, 10)
		if err := stage.FlushOrdinal(m0, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := sdb.Copy(); err == nil {
			t.Fatal("expected Copy() to fail closed under active SinglePassCommit stage")
		}
		if _, err := sdb.CopyBlockExecutionBase(); err == nil {
			t.Fatal("expected CopyBlockExecutionBase() to fail closed under active SinglePassCommit stage")
		}
		if _, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, DefaultStateDomainChangePublicationConfig()); err == nil {
			t.Fatal("expected second BeginDomainChangeStageWithConfig to fail closed")
		}
		if _, err := sdb.BeginDomainChangeStageFromMark(db, txRange, 0); err == nil {
			t.Fatal("expected BeginDomainChangeStageFromMark to fail closed")
		}
		if err := sdb.BeginDomainChangeJournalCaptureFromMark(db, txRange.BlockNum, txRange.BlockHash, txRange.BeginTxNum, txRange.EndTxNum, 0); err == nil {
			t.Fatal("expected BeginDomainChangeJournalCaptureFromMark to fail closed")
		}
		if err := sdb.FlushDomainChangesSince(m0, 11); err == nil {
			t.Fatal("expected direct FlushDomainChangesSince to fail closed")
		}
		if err := stage.FlushFinal(); err != nil {
			t.Fatalf("first FlushFinal failed: %v", err)
		}
		if err := stage.FlushOrdinal(stage.JournalMark(), 1); err == nil {
			t.Fatal("expected FlushOrdinal after terminal SinglePassCommit FlushFinal to fail closed")
		}
		if err := stage.FlushFinal(); err == nil {
			t.Fatal("expected second FlushFinal on SinglePassCommit stage to fail closed")
		}
		if _, _, _, _, err := stage.CollectFinal(); err == nil {
			t.Fatal("expected CollectFinal after terminal SinglePassCommit FlushFinal to fail closed")
		}
		if _, err := sdb.Copy(); err == nil {
			t.Fatal("expected Copy() after SinglePassCommit FlushFinal before Commit to fail closed")
		}
		if _, err := sdb.Commit(); err != nil {
			t.Fatalf("Commit after SinglePassCommit FlushFinal failed: %v", err)
		}
		if _, err := sdb.Copy(); err != nil {
			t.Fatalf("Copy() after Commit should succeed: %v", err)
		}
	})

	t.Run("SP01_commit_before_collection_and_before_finalization_rejected", func(t *testing.T) {
		db, sdb, addrA, _ := newSinglePassSeededState(t)
		stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, singleCfg)
		if err != nil {
			t.Fatal(err)
		}
		// Mutation without any collection at all.
		sdb.AddBalance(addrA, 100)
		if _, err := sdb.Commit(); err == nil {
			t.Fatal("expected Commit before first collection to fail closed")
		}
		// Even after FlushOrdinal, Commit before FlushFinal/CollectFinal must fail closed.
		if err := stage.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := sdb.Commit(); err == nil {
			t.Fatal("expected Commit before FlushFinal/CollectFinal to fail closed")
		}
		if err := stage.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		if _, err := sdb.Commit(); err != nil {
			t.Fatalf("Commit after FlushFinal should succeed: %v", err)
		}
	})

	t.Run("SP01_mutation_after_finalization_rejected", func(t *testing.T) {
		db, sdb, addrA, addrB := newSinglePassSeededState(t)
		stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, singleCfg)
		if err != nil {
			t.Fatal(err)
		}
		sdb.AddBalance(addrA, 100)
		if err := stage.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		sdb.AddBalance(addrB, 200)
		if _, err := sdb.Commit(); err == nil {
			t.Fatal("expected Commit after post-finalization journal mutation to fail closed")
		}
	})

	t.Run("SP01_no_journal_mutation_after_finalization_rejected", func(t *testing.T) {
		db, sdb, addrA, addrB := newSinglePassSeededState(t)
		stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, singleCfg)
		if err != nil {
			t.Fatal(err)
		}
		sdb.AddBalance(addrA, 100)
		if err := stage.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		sdb.AddAllowanceFinalReward(addrB, 50)
		if _, err := sdb.Commit(); err == nil {
			t.Fatal("expected Commit after post-finalization no-journal mutation to fail closed")
		}
	})

	t.Run("SP02_nil_writer_during_active_and_after_finalization_rejected", func(t *testing.T) {
		db, sdb, addrA, _ := newSinglePassSeededState(t)
		stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, singleCfg)
		if err != nil {
			t.Fatal(err)
		}
		sdb.AddBalance(addrA, 100)
		sdb.SetDomainChangeSetWriter(nil, 0, tcommon.Hash{})
		if err := sdb.FlushDomainChangesSince(0, 10); err == nil {
			t.Fatal("expected FlushDomainChangesSince to fail closed even after nil writer reset")
		}
		if err := sdb.FlushPendingDomainChanges(10); err == nil {
			t.Fatal("expected FlushPendingDomainChanges to fail closed even after nil writer reset")
		}
		if err := stage.FlushFinal(); err == nil {
			t.Fatal("expected FlushFinal after nil writer reset to fail closed")
		}
		if _, err := sdb.Commit(); err == nil {
			t.Fatal("expected Commit after mid-stage nil writer reset to fail closed")
		}

		// Also verify nil writer AFTER successful FlushFinal.
		db2, sdb2, addrA2, _ := newSinglePassSeededState(t)
		stage2, err := sdb2.BeginDomainChangeStageWithConfig(db2, txRange, singleCfg)
		if err != nil {
			t.Fatal(err)
		}
		sdb2.AddBalance(addrA2, 100)
		if err := stage2.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		sdb2.SetDomainChangeSetWriter(nil, 0, tcommon.Hash{})
		if _, err := sdb2.Commit(); err == nil {
			t.Fatal("expected Commit after post-finalization nil writer reset to fail closed")
		}
	})

	t.Run("SP02_commit_failure_before_resetJournal_preserves_restrictions", func(t *testing.T) {
		db, sdb, addrA, _ := newSinglePassSeededState(t)
		stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, singleCfg)
		if err != nil {
			t.Fatal(err)
		}
		sdb.AddBalance(addrA, 100)
		if err := stage.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		injected := errors.New("injected FlushLatestDomain failure")
		_, _, err = sdb.CommitWithStatsOptions(CommitOptions{
			FlushLatestDomain: func() error { return injected },
		})
		if !errors.Is(err, injected) {
			t.Fatalf("expected injected FlushLatestDomain error, got: %v", err)
		}
		// Retry Commit must fail closed (single-pass capture lost / writer stale).
		if _, err := sdb.Commit(); err == nil {
			t.Fatal("expected second Commit after failed Commit to fail closed")
		}
		if _, err := sdb.Copy(); err == nil {
			t.Fatal("expected Copy() after failed Commit to remain blocked")
		}
		if _, err := sdb.BeginDomainChangeStageFromMark(db, txRange, 0); err == nil {
			t.Fatal("expected BeginDomainChangeStageFromMark after failed Commit to remain blocked")
		}
	})

	t.Run("SP04_revert_below_accepted_ordinal_and_finalized_checkpoint", func(t *testing.T) {
		db, sdb, addrA, _ := newSinglePassSeededState(t)
		stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, singleCfg)
		if err != nil {
			t.Fatal(err)
		}
		snapBefore := sdb.Snapshot()
		sdb.AddBalance(addrA, 100)
		if err := stage.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		sdb.RevertToSnapshot(snapBefore)
		if err := stage.FlushFinal(); err == nil {
			t.Fatal("expected FlushFinal after revert below accepted ordinal to fail")
		}
		if _, err := sdb.Copy(); err == nil {
			t.Fatal("expected Copy after revert below accepted ordinal to fail")
		}
		if _, err := sdb.Commit(); err == nil {
			t.Fatal("expected Commit after revert below accepted ordinal to fail")
		}

		// Revert below finalized checkpoint.
		db2, sdb2, addrA2, _ := newSinglePassSeededState(t)
		stage2, err := sdb2.BeginDomainChangeStageWithConfig(db2, txRange, singleCfg)
		if err != nil {
			t.Fatal(err)
		}
		snapBefore2 := sdb2.Snapshot()
		sdb2.AddBalance(addrA2, 100)
		if err := stage2.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		sdb2.RevertToSnapshot(snapBefore2)
		if _, err := sdb2.BeginDomainChangeStageFromMark(db2, txRange, 0); err == nil {
			t.Fatal("expected reconstruction after revert below finalized single-pass checkpoint to fail")
		}
		if _, err := sdb2.Commit(); err == nil {
			t.Fatal("expected Commit after revert below finalized single-pass checkpoint to fail")
		}
	})

	t.Run("SP04_partial_write_and_posting_failure_retry_ownership", func(t *testing.T) {
		for _, failPosting := range []bool{false, true} {
			db, sdb, addrA, _ := newSinglePassSeededState(t)
			cfg := DefaultStateDomainChangePublicationConfig()
			cfg.SinglePassCommit = true
			origWriteBlock := cfg.WriteBlock
			origWritePosting := cfg.WritePostingIndex
			failOnce := true
			if !failPosting {
				cfg.WriteBlock = func(w ethdb.KeyValueWriter, changes []*rawdb.StateDomainChange) error {
					if failOnce {
						failOnce = false
						return errors.New("injected WriteBlock failure")
					}
					return origWriteBlock(w, changes)
				}
			} else {
				cfg.WritePostingIndex = func(w ethdb.KeyValueWriter, ch *rawdb.StateDomainChange) error {
					if failOnce {
						failOnce = false
						return errors.New("injected WritePostingIndex failure")
					}
					return origWritePosting(w, ch)
				}
			}

			stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, cfg)
			if err != nil {
				t.Fatal(err)
			}
			m0 := stage.JournalMark()
			sdb.AddBalance(addrA, 100)
			if err := stage.FlushOrdinal(m0, 0); err != nil {
				t.Fatal(err)
			}
			if err := stage.FlushFinal(); err == nil {
				t.Fatalf("failPosting=%v expected first FlushFinal to fail", failPosting)
			}
			// CollectFinal after partial publication failure must fail closed.
			if _, _, _, _, err := stage.CollectFinal(); err == nil {
				t.Fatalf("failPosting=%v expected CollectFinal after partial FlushFinal failure to fail", failPosting)
			}
			// Unchanged FlushFinal retry must succeed cleanly.
			if err := stage.FlushFinal(); err != nil {
				t.Fatalf("failPosting=%v unchanged FlushFinal retry failed: %v", failPosting, err)
			}
			if _, err := sdb.Commit(); err != nil {
				t.Fatalf("failPosting=%v Commit after retry failed: %v", failPosting, err)
			}
			if rows := readPersistedBlockChanges(t, db, txRange.BlockNum); len(rows) == 0 {
				t.Fatalf("failPosting=%v expected persisted rows after retry", failPosting)
			}
		}

		// Retry after intervening mutation must be rejected.
		db, sdb, addrA, addrB := newSinglePassSeededState(t)
		cfg := DefaultStateDomainChangePublicationConfig()
		cfg.SinglePassCommit = true
		origWriteBlock := cfg.WriteBlock
		failOnce := true
		cfg.WriteBlock = func(w ethdb.KeyValueWriter, changes []*rawdb.StateDomainChange) error {
			if failOnce {
				failOnce = false
				return errors.New("injected WriteBlock failure")
			}
			return origWriteBlock(w, changes)
		}
		stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, cfg)
		if err != nil {
			t.Fatal(err)
		}
		sdb.AddBalance(addrA, 100)
		if err := stage.FlushFinal(); err == nil {
			t.Fatal("expected first FlushFinal to fail")
		}
		sdb.AddBalance(addrB, 50)
		if err := stage.FlushFinal(); err == nil {
			t.Fatal("expected FlushFinal retry after intervening mutation to be rejected")
		}
	})

	t.Run("SP04_zero_row_and_no_journal_only_finalization", func(t *testing.T) {
		// Zero-row finalization: terminal, valid checkpoint, Commit succeeds.
		db, sdb, _, _ := newSinglePassSeededState(t)
		stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, singleCfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := stage.FlushFinal(); err != nil {
			t.Fatalf("zero-row FlushFinal failed: %v", err)
		}
		if err := stage.FlushFinal(); err == nil {
			t.Fatal("expected second FlushFinal after zero-row finalization to fail")
		}
		if _, err := sdb.Commit(); err != nil {
			t.Fatalf("Commit after zero-row FlushFinal failed: %v", err)
		}

		// No-journal-only flush (e.g. AddAllowanceFinalReward with zero net balance delta? Use non-zero final reward).
		db2, sdb2, addrA2, _ := newSinglePassSeededState(t)
		stage2, err := sdb2.BeginDomainChangeStageWithConfig(db2, txRange, singleCfg)
		if err != nil {
			t.Fatal(err)
		}
		sdb2.AddAllowanceFinalReward(addrA2, 0)
		if err := stage2.FlushOrdinal(stage2.JournalMark(), 0); err != nil {
			t.Fatalf("no-journal zero-row FlushOrdinal failed: %v", err)
		}
		if !sdb2.domainCaptureHasUnpublishedStage {
			t.Fatal("expected no-journal zero-row flush to establish unpublished-stage ownership")
		}
		if err := stage2.FlushFinal(); err != nil {
			t.Fatalf("no-journal zero-row FlushFinal failed: %v", err)
		}
		if !sdb2.domainCapturePublishedNoJournal {
			t.Fatal("expected no-journal zero-row FlushFinal to latch domainCapturePublishedNoJournal")
		}
		if _, err := sdb2.Commit(); err != nil {
			t.Fatalf("Commit after no-journal zero-row FlushFinal failed: %v", err)
		}
	})

	t.Run("SP_R2_01_forward_journal_gap_rejected", func(t *testing.T) {
		db, sdb, addrA, addrB := newSinglePassSeededState(t)
		stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, singleCfg)
		if err != nil {
			t.Fatal(err)
		}
		sdb.AddBalance(addrA, 100)
		gapMark := stage.JournalMark()
		sdb.AddBalance(addrB, 200)
		if err := stage.FlushOrdinal(gapMark, 0); err == nil {
			t.Fatal("expected FlushOrdinal with forward journal gap to fail closed in single-pass mode")
		}
		// Contiguous collection from mark 0 must still succeed and capture both A and B.
		if err := stage.FlushOrdinal(0, 0); err != nil {
			t.Fatalf("contiguous FlushOrdinal(0, 0) failed: %v", err)
		}
		if err := stage.FlushFinal(); err != nil {
			t.Fatalf("FlushFinal failed: %v", err)
		}
		if _, err := sdb.Commit(); err != nil {
			t.Fatalf("Commit failed: %v", err)
		}
		rows := readPersistedBlockChanges(t, db, txRange.BlockNum)
		var sawA, sawB bool
		for _, row := range rows {
			if row.FlatDomain == rawdb.StateFlatDomainAccountLatest {
				if row.Owner == addrA {
					sawA = true
				}
				if row.Owner == addrB {
					sawB = true
				}
			}
		}
		if !sawA || !sawB {
			t.Fatalf("expected both addrA and addrB in persisted history, got sawA=%v sawB=%v", sawA, sawB)
		}
	})

	t.Run("SP_R2_02_tx_range_widening_and_post_finalization_txnum_rejected", func(t *testing.T) {
		db := ethrawdb.NewMemoryDatabase()
		sdb, err := New(tcommon.Hash{}, NewDatabase(db))
		if err != nil {
			t.Fatal(err)
		}
		contractAddr := testSinglePassAddr(40)
		sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
		sdb.SetContract(contractAddr, &contractpb.SmartContract{
			ContractAddress: contractAddr.Bytes(),
			Name:            "C",
			Abi: &contractpb.SmartContract_ABI{
				Entrys: []*contractpb.SmartContract_ABI_Entry{{Name: "foo", Type: contractpb.SmartContract_ABI_Entry_Function}},
			},
		})
		if _, err := sdb.Commit(); err != nil {
			t.Fatal(err)
		}

		stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, singleCfg)
		if err != nil {
			t.Fatal(err)
		}
		sdb.SetContract(contractAddr, nil)
		sdb.SetDomainChangeTxNum(txRange.EndTxNum + 1)
		if err := stage.FlushFinal(); err == nil {
			t.Fatal("expected FlushFinal to fail after out-of-range SetDomainChangeTxNum")
		}
		// Subsequent in-range SetDomainChangeTxNum must not clear the latched error.
		sdb.SetDomainChangeTxNum(txRange.EndTxNum)
		if err := stage.FlushFinal(); err == nil {
			t.Fatal("expected latched single-pass txNum error to remain sticky")
		}
		if _, err := sdb.Commit(); err == nil {
			t.Fatal("expected Commit to fail closed after out-of-range SetDomainChangeTxNum")
		}

		// Also verify SetDomainChangeTxNum after finalization blocks Commit.
		db2, sdb2, addrA2, _ := newSinglePassSeededState(t)
		stage2, err := sdb2.BeginDomainChangeStageWithConfig(db2, txRange, singleCfg)
		if err != nil {
			t.Fatal(err)
		}
		sdb2.AddBalance(addrA2, 50)
		if err := stage2.FlushFinal(); err != nil {
			t.Fatalf("FlushFinal: %v", err)
		}
		sdb2.SetDomainChangeTxNum(txRange.BeginTxNum)
		if _, err := sdb2.Commit(); err == nil {
			t.Fatal("expected Commit to fail closed after post-finalization SetDomainChangeTxNum")
		}
	})

	t.Run("SP_R2_03_live_account_mutation_after_finalization_blocked_or_isolated", func(t *testing.T) {
		// Case 1: Post-finalization GetAccount returns an isolated copy so
		// mutating it cannot corrupt finalized account post-images or history.
		db, sdb, addrA, _ := newSinglePassSeededState(t)
		origBal := sdb.GetBalance(addrA)
		stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, singleCfg)
		if err != nil {
			t.Fatal(err)
		}
		sdb.AddAllowanceFinalReward(addrA, 0)
		if err := stage.FlushFinal(); err != nil {
			t.Fatalf("FlushFinal: %v", err)
		}
		sdb.GetAccount(addrA).SetBalance(12345)
		if _, err := sdb.Commit(); err != nil {
			t.Fatalf("Commit failed after mutating copied post-finalization GetAccount: %v", err)
		}
		if got := sdb.GetBalance(addrA); got != origBal {
			t.Fatalf("in-memory balance drifted after post-finalization GetAccount mutation: got=%d want=%d", got, origBal)
		}
		reopened, err := New(tcommon.Hash{}, NewDatabase(db))
		if err != nil {
			t.Fatal(err)
		}
		if got := reopened.GetBalance(addrA); got != origBal {
			t.Fatalf("persisted balance drifted after post-finalization GetAccount mutation: got=%d want=%d", got, origBal)
		}

		// Case 2: A live pointer captured BEFORE FlushFinal and mutated AFTER
		// FlushFinal must be detected and rejected fail-closed at Commit.
		db2, sdb2, addrA2, _ := newSinglePassSeededState(t)
		stage2, err := sdb2.BeginDomainChangeStageWithConfig(db2, txRange, singleCfg)
		if err != nil {
			t.Fatal(err)
		}
		sdb2.AddAllowanceFinalReward(addrA2, 0)
		leaked := sdb2.GetAccount(addrA2)
		if err := stage2.FlushFinal(); err != nil {
			t.Fatalf("FlushFinal: %v", err)
		}
		leaked.SetBalance(12345)
		if _, err := sdb2.Commit(); err == nil {
			t.Fatal("expected Commit to fail closed when pre-finalization live account reference is mutated after FlushFinal")
		}
	})

	t.Run("SP_R3_01_revert_across_nonzero_initial_capture_mark_and_regrow_rejected", func(t *testing.T) {
		db, sdb, addrA, _ := newSinglePassSeededState(t)
		snap := sdb.Snapshot()
		// Append a pre-stage journal entry so the stage begins at nonzero mark 1.
		sdb.SetTransientState(addrA, tcommon.BytesToHash([]byte{0x01}), tcommon.BytesToHash([]byte{0xaa}))
		if got := sdb.DomainChangeJournalMark(); got != 1 {
			t.Fatalf("expected journal mark 1 before stage start, got %d", got)
		}
		stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, singleCfg)
		if err != nil {
			t.Fatalf("BeginDomainChangeStageWithConfig: %v", err)
		}
		// Revert across the initial capture boundary (1 -> 0) and regrow the
		// journal back to length 1 with a durable KV mutation on an existing account.
		sdb.RevertToSnapshot(snap)
		sdb.SetAccountKV(addrA, kvdomains.AccountAssetV2, []byte("1000001"), []byte{9, 9, 9})
		if err := stage.FlushOrdinal(1, 0); err == nil {
			t.Fatal("expected FlushOrdinal after rollback across initial single-pass capture mark to fail closed")
		}
		if err := stage.FlushFinal(); err == nil {
			t.Fatal("expected FlushFinal after rollback across initial single-pass capture mark to fail closed")
		}
		if _, err := sdb.Commit(); err == nil {
			t.Fatal("expected Commit after rollback across initial single-pass capture mark to fail closed")
		}
	})

	t.Run("SP_R3_02_cached_accountProto_mutation_detected_on_FlushFinal_and_CollectFinal", func(t *testing.T) {
		for _, useCollectFinal := range []bool{false, true} {
			db, sdb, addrA, _ := newSinglePassSeededState(t)
			stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, singleCfg)
			if err != nil {
				t.Fatalf("collectFinal=%v BeginDomainChangeStageWithConfig: %v", useCollectFinal, err)
			}
			leaked := sdb.GetAccount(addrA)
			// SetCode populates/retains obj.accountProto while marking codeDirty.
			sdb.SetCode(addrA, []byte{0x00})
			if obj := sdb.getStateObject(addrA); obj == nil || obj.accountProto == nil {
				t.Fatalf("collectFinal=%v expected SetCode to leave cached accountProto populated", useCollectFinal)
			}
			if useCollectFinal {
				_, _, release, ok, err := stage.CollectFinal()
				if err != nil || !ok {
					t.Fatalf("collectFinal=true CollectFinal failed: ok=%v err=%v", ok, err)
				}
				if release != nil {
					release()
				}
			} else {
				if err := stage.FlushFinal(); err != nil {
					t.Fatalf("collectFinal=false FlushFinal failed: %v", err)
				}
			}
			leaked.SetBalance(12345)
			if _, err := sdb.Commit(); err == nil {
				t.Fatalf("collectFinal=%v expected Commit to detect live account mutation even with cached accountProto", useCollectFinal)
			}
		}
	})
}

func BenchmarkDomainChangeStageCollectFinal(b *testing.B) {
	for _, tc := range []struct {
		name       string
		singlePass bool
	}{
		{"Default", false},
		{"SinglePass", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			db := ethrawdb.NewMemoryDatabase()
			sdb, err := New(tcommon.Hash{}, NewDatabase(db))
			if err != nil {
				b.Fatal(err)
			}
			const numAccts = 256
			for i := 0; i < numAccts; i++ {
				addr := testSinglePassAddr(i)
				sdb.CreateAccount(addr, corepb.AccountType_Normal)
				sdb.AddBalance(addr, 1_000_000_000)
				sdb.SetAccountKV(addr, kvdomains.AccountAssetV2, []byte("1000001"), []byte{0, 0, 0, 0, 0, 0, 0, 1})
			}
			if _, err := sdb.Commit(); err != nil {
				b.Fatal(err)
			}
			cfg := DefaultStateDomainChangePublicationConfig()
			cfg.SinglePassCommit = tc.singlePass
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				txRange := &rawdb.StateTxRange{
					BlockNum:   uint64(i + 2),
					BlockHash:  tcommon.BytesToHash(binary.BigEndian.AppendUint64(nil, uint64(i+2))),
					BeginTxNum: uint64(i*250 + 1),
					EndTxNum:   uint64((i + 1) * 250),
				}
				stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, cfg)
				if err != nil {
					b.Fatal(err)
				}
				for txIdx := 0; txIdx < 200; txIdx++ {
					m := stage.JournalMark()
					from := testSinglePassAddr(txIdx % numAccts)
					to := testSinglePassAddr((txIdx + 1) % numAccts)
					sdb.SubBalance(from, 1)
					sdb.AddBalance(to, 1)
					if txIdx%2 == 0 {
						sdb.SetAccountKV(from, kvdomains.AccountAssetV2, []byte("1000001"), []byte{0, 0, 0, 0, 0, 0, byte(i), byte(txIdx)})
					}
					if err := stage.FlushOrdinal(m, uint64(txIdx)); err != nil {
						b.Fatal(err)
					}
				}
				_, _, release, ok, err := stage.CollectFinal()
				if err != nil || !ok {
					b.Fatalf("CollectFinal: ok=%v err=%v", ok, err)
				}
				if release != nil {
					release()
				}
				if _, err := sdb.Commit(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestDomainChangeSetCaptureReuseAndCapBounds(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	sdb, err := New(tcommon.Hash{}, NewDatabase(db))
	if err != nil {
		t.Fatal(err)
	}
	addrA := testSinglePassAddr(1)
	addrB := testSinglePassAddr(2)
	sdb.CreateAccount(addrA, corepb.AccountType_Normal)
	sdb.CreateAccount(addrB, corepb.AccountType_Normal)
	sdb.AddBalance(addrA, 1_000_000)
	sdb.AddBalance(addrB, 1_000_000)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	cfg := DefaultStateDomainChangePublicationConfig()
	cfg.SinglePassCommit = true

	// Block 2: populate flushedPhysicalKV, flushedLiveOwners, flushedSinglePassAccountHashes.
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: tcommon.HexToHash("0x02"), BeginTxNum: 1, EndTxNum: 10}
	stage2, err := sdb.BeginDomainChangeStageWithConfig(db, txRange2, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := sdb.SubBalance(addrA, 50); err != nil {
		t.Fatal(err)
	}
	sdb.AddBalance(addrB, 50)
	if err := sdb.SetAccountKV(addrA, kvdomains.AccountAssetV2, []byte("1000001"), []byte{1, 2, 3, 4}); err != nil {
		t.Fatal(err)
	}
	_, _, release2, ok, err := stage2.CollectFinal()
	if err != nil || !ok {
		t.Fatalf("block 2 CollectFinal: ok=%v err=%v", ok, err)
	}
	if release2 != nil {
		release2()
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	// After Commit, maps are retained and cleared for reuse, and retained
	// slice backing arrays hold zeroed entries (no pinned pointers/slices).
	if sdb.changeSet.flushedPhysicalKV == nil || len(sdb.changeSet.flushedPhysicalKV) != 0 {
		t.Fatalf("post-commit flushedPhysicalKV = %v (len=%d), want non-nil empty", sdb.changeSet.flushedPhysicalKV != nil, len(sdb.changeSet.flushedPhysicalKV))
	}
	if sdb.changeSet.flushedLiveOwners == nil || len(sdb.changeSet.flushedLiveOwners) != 0 {
		t.Fatalf("post-commit flushedLiveOwners = %v (len=%d), want non-nil empty", sdb.changeSet.flushedLiveOwners != nil, len(sdb.changeSet.flushedLiveOwners))
	}
	if sdb.changeSet.flushedSinglePassAccountHashes == nil || len(sdb.changeSet.flushedSinglePassAccountHashes) != 0 {
		t.Fatalf("post-commit flushedSinglePassAccountHashes = %v (len=%d), want non-nil empty", sdb.changeSet.flushedSinglePassAccountHashes != nil, len(sdb.changeSet.flushedSinglePassAccountHashes))
	}
	if cap(sdb.changeSet.pendingFlushedPhysicalKV) == 0 {
		t.Fatal("expected positive retained pendingFlushedPhysicalKV cap after Commit")
	}
	for i, entry := range sdb.changeSet.pendingFlushedPhysicalKV[:cap(sdb.changeSet.pendingFlushedPhysicalKV)] {
		if entry.prevVal != nil || entry.nextVal != nil || entry.key.key != "" {
			t.Fatalf("retained pendingFlushedPhysicalKV[%d] was not cleared: %+v", i, entry)
		}
	}

	// Both Copy() and CopyBlockExecutionBase() must never alias parent's retained changeSet maps.
	cp, err := sdb.Copy()
	if err != nil {
		t.Fatal(err)
	}
	if cp.changeSet.flushedPhysicalKV != nil || cp.changeSet.flushedLiveOwners != nil || cp.changeSet.flushedSinglePassAccountHashes != nil {
		t.Fatal("Copy() unexpectedly inherited parent's retained changeSet maps")
	}
	cpExec, err := sdb.CopyBlockExecutionBase()
	if err != nil {
		t.Fatal(err)
	}
	if cpExec.changeSet.flushedPhysicalKV != nil || cpExec.changeSet.flushedLiveOwners != nil || cpExec.changeSet.flushedSinglePassAccountHashes != nil {
		t.Fatal("CopyBlockExecutionBase() unexpectedly inherited parent's retained changeSet maps")
	}

	// Block 3: reuse retained maps with the same owner and physical key;
	// verify clean before-image capture without cross-block leakage.
	txRange3 := &rawdb.StateTxRange{BlockNum: 3, BlockHash: tcommon.HexToHash("0x03"), BeginTxNum: 11, EndTxNum: 20}
	stage3, err := sdb.BeginDomainChangeStageWithConfig(db, txRange3, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := sdb.SetAccountKV(addrA, kvdomains.AccountAssetV2, []byte("1000001"), []byte{9, 8, 7, 6}); err != nil {
		t.Fatal(err)
	}
	changes3, _, release3, ok, err := stage3.CollectFinal()
	if err != nil || !ok {
		t.Fatalf("block 3 CollectFinal: ok=%v err=%v", ok, err)
	}
	foundKV3 := false
	for _, ch := range changes3 {
		if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addrA && ch.Domain == kvdomains.AccountAssetV2 && string(ch.Key) == "1000001" {
			foundKV3 = true
			if !ch.PrevExists || string(ch.Prev) != string([]byte{1, 2, 3, 4}) || !ch.NextExists || string(ch.Next) != string([]byte{9, 8, 7, 6}) {
				t.Fatalf("block 3 KV change mismatch: prev=(%v,%x) next=(%v,%x)", ch.PrevExists, ch.Prev, ch.NextExists, ch.Next)
			}
		}
	}
	if release3 != nil {
		release3()
	}
	if !foundKV3 {
		t.Fatal("block 3 KV change missing on reused capture maps")
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	// Deletion-driven shrinkage (F2): grow flushedPhysicalKV past the retention
	// cap in an ordinal flush, then purge all entries via ResetAccountKV so
	// len(flushedPhysicalKV) shrinks below the cap before Commit. Commit must
	// still release the oversized map instead of retaining its backing tables.
	txRange4 := &rawdb.StateTxRange{BlockNum: 4, BlockHash: tcommon.HexToHash("0x04"), BeginTxNum: 21, EndTxNum: 30}
	defaultCfg := DefaultStateDomainChangePublicationConfig()
	stage4, err := sdb.BeginDomainChangeStageWithConfig(db, txRange4, defaultCfg)
	if err != nil {
		t.Fatal(err)
	}
	m0 := stage4.JournalMark()
	for i := 0; i < domainChangeReuseMaxMapEntries+5; i++ {
		var k [4]byte
		binary.BigEndian.PutUint32(k[:], uint32(i))
		if err := sdb.SetAccountKV(addrA, kvdomains.AccountAssetV2, k[:], []byte{1}); err != nil {
			t.Fatal(err)
		}
	}
	if err := stage4.FlushOrdinal(m0, 0); err != nil {
		t.Fatal(err)
	}
	if len(sdb.changeSet.flushedPhysicalKV) <= domainChangeReuseMaxMapEntries {
		t.Fatalf("expected flushedPhysicalKV > %d before purge, got %d", domainChangeReuseMaxMapEntries, len(sdb.changeSet.flushedPhysicalKV))
	}
	m1 := stage4.JournalMark()
	if err := sdb.ResetAccountKV(addrA); err != nil {
		t.Fatal(err)
	}
	if err := stage4.FlushOrdinal(m1, 1); err != nil {
		t.Fatal(err)
	}
	if len(sdb.changeSet.flushedPhysicalKV) != 0 {
		t.Fatalf("expected flushedPhysicalKV to shrink to 0 after ResetAccountKV, got %d", len(sdb.changeSet.flushedPhysicalKV))
	}
	if !sdb.changeSet.oversizedMaps {
		t.Fatal("expected oversizedMaps to be latched before deletion-driven shrinkage")
	}
	if err := stage4.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	if sdb.changeSet.flushedPhysicalKV != nil {
		t.Fatal("expected oversized flushedPhysicalKV map to be released after deletion-driven shrinkage and Commit")
	}

	// Direct unit check: oversized maps/slices are dropped by resetForReuse.
	big := domainChangeSetCapture{
		flushedLiveOwners:        make(map[tcommon.Address]flushedLiveOwnerState, domainChangeReuseMaxMapEntries+5),
		pendingFlushedPhysicalKV: make([]pendingFlushedPhysicalKV, 0, domainChangeReuseMaxSliceCap+1),
		flushedKVGenerations:     make(map[tcommon.Address]flushedKVGenState, 4),
	}
	for i := 0; i < domainChangeReuseMaxMapEntries+5; i++ {
		big.flushedLiveOwners[testSinglePassAddr(i)] = flushedLiveOwnerState{live: true}
	}
	big.flushedKVGenerations[addrA] = flushedKVGenState{curExists: true, curGen: 1}
	reused := big.resetForReuse()
	if reused.flushedLiveOwners != nil {
		t.Fatal("expected oversized flushedLiveOwners map to be dropped")
	}
	if reused.pendingFlushedPhysicalKV != nil {
		t.Fatal("expected oversized pendingFlushedPhysicalKV slice to be dropped")
	}
	if reused.flushedKVGenerations == nil || len(reused.flushedKVGenerations) != 0 {
		t.Fatal("expected bounded flushedKVGenerations map to be retained and cleared")
	}

	// Verify flushedValSlab copies isolate values, retain bounded slabs, and
	// drop oversized slabs across resetForReuse.
	var slabCap domainChangeSetCapture
	a := slabCap.copyFlushedVal([]byte("alpha"))
	b := slabCap.copyFlushedVal([]byte("beta"))
	if string(a) != "alpha" || string(b) != "beta" || cap(a) != len(a) || cap(b) != len(b) {
		t.Fatalf("copyFlushedVal mismatch: a=%q(cap=%d) b=%q(cap=%d)", a, cap(a), b, cap(b))
	}
	if got := slabCap.copyFlushedVal(nil); got != nil {
		t.Fatalf("copyFlushedVal(nil) = %v, want nil", got)
	}
	if got := slabCap.copyFlushedVal([]byte{}); got == nil || len(got) != 0 {
		t.Fatalf("copyFlushedVal(empty) = %#v, want non-nil empty", got)
	}
	reusedSlab := slabCap.resetForReuse()
	if cap(reusedSlab.flushedValSlab) < flushedValSlabInitCap || len(reusedSlab.flushedValSlab) != 0 || reusedSlab.flushedValSlabs != nil {
		t.Fatalf("expected bounded flushedValSlab to be retained and reset: len=%d cap=%d slabs=%d", len(reusedSlab.flushedValSlab), cap(reusedSlab.flushedValSlab), len(reusedSlab.flushedValSlabs))
	}
	huge := make([]byte, flushedValSlabMaxRetainCap+128)
	_ = reusedSlab.copyFlushedVal(huge)
	afterHuge := reusedSlab.resetForReuse()
	if cap(afterHuge.flushedValSlab) > flushedValSlabMaxRetainCap {
		t.Fatalf("expected oversized flushedValSlab to be dropped, got cap=%d", cap(afterHuge.flushedValSlab))
	}
	var onlyHuge domainChangeSetCapture
	_ = onlyHuge.copyFlushedVal(huge)
	if dropped := onlyHuge.resetForReuse(); dropped.flushedValSlab != nil {
		t.Fatalf("expected sole oversized flushedValSlab to be nil, got cap=%d", cap(dropped.flushedValSlab))
	}
}

func TestDomainChangeStageSinglePassRevertedCreateOverCommittedTombstone(t *testing.T) {
	runCase := func(t *testing.T, name string, preExist, withSetCode, singlePass bool) (tcommon.Hash, map[string][]byte, tcommon.Hash, map[string][]byte) {
		t.Helper()
		db := ethrawdb.NewMemoryDatabase()
		sdb, err := New(tcommon.Hash{}, NewDatabase(db))
		if err != nil {
			t.Fatal(err)
		}
		addr := tcommon.BytesToAddress(tcommon.FromHex("41dc99d0a9811e313334a74ec8398a5214516a018a"))

		if preExist {
			sdb.CreateAccount(addr, corepb.AccountType_Contract)
			sdb.SetCode(addr, []byte{0x60, 0x00, 0x60, 0x00, 0xf3})
			sdb.FinalizeTransaction()
			if _, err := sdb.Commit(); err != nil {
				t.Fatalf("%s block 0 commit: %v", name, err)
			}
		} else {
			sdb.CreateAccount(addr, corepb.AccountType_Contract)
			sdb.SetCode(addr, []byte{0x60, 0x00, 0x60, 0x00, 0xf3})
		}

		// Delete/self-destruct and commit on the reused StateDB (mirrors #64,182,526).
		sdb.SelfDestruct(addr)
		sdb.FinalizeTransaction()
		if _, err := sdb.Commit(); err != nil {
			t.Fatalf("%s block 1 commit: %v", name, err)
		}
		objAfterB1 := sdb.stateObjects[addr]
		if objAfterB1 == nil {
			t.Fatalf("%s after block 1 commit: expected cached committed tombstone in stateObjects", name)
		}
		if !objAfterB1.deleted || objAfterB1.created || objAfterB1.dirty || objAfterB1.codeDirty || objAfterB1.accountKVGeneration != 0 {
			t.Fatalf("%s after block 1 commit: expected clean tombstone (deleted=true created=false dirty=false codeDirty=false gen=0), got deleted=%v created=%v dirty=%v codeDirty=%v gen=%d",
				name, objAfterB1.deleted, objAfterB1.created, objAfterB1.dirty, objAfterB1.codeDirty, objAfterB1.accountKVGeneration)
		}

		// Next block on same reused StateDB: reverted inner CREATE2 over cached tombstone (mirrors #64,182,527).
		txRange := &rawdb.StateTxRange{
			BlockNum:   64182527,
			BlockHash:  tcommon.HexToHash("0x64182527"),
			BeginTxNum: 100,
			EndTxNum:   101,
		}
		cfg := DefaultStateDomainChangePublicationConfig()
		cfg.SinglePassCommit = singlePass
		stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, cfg)
		if err != nil {
			t.Fatalf("%s begin stage: %v", name, err)
		}
		m0 := stage.JournalMark()
		snap := sdb.Snapshot()
		sdb.CreateAccount(addr, corepb.AccountType_Contract)
		if withSetCode {
			sdb.SetCode(addr, []byte{0x60, 0x01})
		}
		sdb.RevertToSnapshot(snap)
		if _, inDirty := sdb.dirtyObjects[addr]; inDirty {
			t.Fatalf("%s after revert: clean tombstone leaked into dirtyObjects", name)
		}
		objAfterRevert := sdb.stateObjects[addr]
		if objAfterRevert == nil || !objAfterRevert.deleted || objAfterRevert.dirty || objAfterRevert.codeDirty || objAfterRevert.created || objAfterRevert.accountKVGeneration != 0 {
			t.Fatalf("%s after revert: expected retained clean tombstone (deleted=true dirty=false codeDirty=false created=false gen=0), got %+v", name, objAfterRevert)
		}
		sdb.FinalizeTransaction()
		if err := stage.FlushOrdinal(m0, 0); err != nil {
			t.Fatalf("%s flush ordinal: %v", name, err)
		}
		if err := stage.FlushFinal(); err != nil {
			t.Fatalf("%s flush final: %v", name, err)
		}
		root, err := sdb.Commit()
		if err != nil {
			t.Fatalf("%s block 2 commit: %v", name, err)
		}
		if sdb.AccountExists(addr) {
			t.Fatalf("%s after block 2 commit: account unexpectedly exists", name)
		}
		snap2 := snapshotMemoryDB(t, db)

		// Subsequent real recreate in block 3 must still advance KV generation past 0.
		txRange3 := &rawdb.StateTxRange{
			BlockNum:   64182528,
			BlockHash:  tcommon.HexToHash("0x64182528"),
			BeginTxNum: 102,
			EndTxNum:   103,
		}
		stage3, err := sdb.BeginDomainChangeStageWithConfig(db, txRange3, cfg)
		if err != nil {
			t.Fatalf("%s begin stage 3: %v", name, err)
		}
		m3 := stage3.JournalMark()
		sdb.CreateAccount(addr, corepb.AccountType_Contract)
		sdb.SetCode(addr, []byte{0x60, 0x02})
		if obj := sdb.stateObjects[addr]; obj == nil || obj.accountKVGeneration != 1 {
			var gen uint64
			if obj != nil {
				gen = obj.accountKVGeneration
			}
			t.Fatalf("%s block 3 recreate: expected accountKVGeneration=1, got %d", name, gen)
		}
		sdb.FinalizeTransaction()
		if err := stage3.FlushOrdinal(m3, 0); err != nil {
			t.Fatalf("%s block 3 flush ordinal: %v", name, err)
		}
		if err := stage3.FlushFinal(); err != nil {
			t.Fatalf("%s block 3 flush final: %v", name, err)
		}
		root3, err := sdb.Commit()
		if err != nil {
			t.Fatalf("%s block 3 commit: %v", name, err)
		}
		if root3 == (tcommon.Hash{}) && root != (tcommon.Hash{}) {
			t.Fatalf("%s unexpected empty root3", name)
		}
		return root, snap2, root3, snapshotMemoryDB(t, db)
	}

	compareDB := func(t *testing.T, label string, gotRoot, wantRoot tcommon.Hash, gotDB, wantDB map[string][]byte) {
		t.Helper()
		if gotRoot != wantRoot {
			t.Fatalf("%s root mismatch: single=%s default=%s", label, gotRoot.Hex(), wantRoot.Hex())
		}
		if len(gotDB) != len(wantDB) {
			t.Fatalf("%s db key count mismatch: single=%d default=%d", label, len(gotDB), len(wantDB))
		}
		for k, v := range gotDB {
			if !bytes.Equal(v, wantDB[k]) {
				t.Fatalf("%s db value mismatch for key %x", label, []byte(k))
			}
		}
	}

	for _, preExist := range []bool{false, true} {
		for _, withSetCode := range []bool{false, true} {
			name := "fresh"
			if preExist {
				name = "preexist"
			}
			if withSetCode {
				name += "_setcode"
			} else {
				name += "_nocode"
			}
			t.Run(name, func(t *testing.T) {
				r2S, db2S, r3S, db3S := runCase(t, name+"/single", preExist, withSetCode, true)
				r2D, db2D, r3D, db3D := runCase(t, name+"/default", preExist, withSetCode, false)
				compareDB(t, "block2", r2S, r2D, db2S, db2D)
				compareDB(t, "block3", r3S, r3D, db3S, db3D)
			})
		}
	}

	// Same-block DeleteAccount followed by reverted CreateAccount must preserve the uncommitted deletion.
	for _, preExist := range []bool{false, true} {
		name := "same_block_delete_fresh"
		if preExist {
			name = "same_block_delete_preexist"
		}
		t.Run(name, func(t *testing.T) {
			db := ethrawdb.NewMemoryDatabase()
			sdb, err := New(tcommon.Hash{}, NewDatabase(db))
			if err != nil {
				t.Fatal(err)
			}
			addr := testSinglePassAddr(77)
			if preExist {
				sdb.CreateAccount(addr, corepb.AccountType_Contract)
				sdb.SetCode(addr, []byte{0x60, 0xaa})
				if _, err := sdb.Commit(); err != nil {
					t.Fatal(err)
				}
			}
			txRange := &rawdb.StateTxRange{
				BlockNum:   10,
				BlockHash:  tcommon.HexToHash("0x10"),
				BeginTxNum: 50,
				EndTxNum:   52,
			}
			cfg := DefaultStateDomainChangePublicationConfig()
			cfg.SinglePassCommit = true
			stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, cfg)
			if err != nil {
				t.Fatal(err)
			}
			m0 := stage.JournalMark()
			if !preExist {
				sdb.CreateAccount(addr, corepb.AccountType_Contract)
				sdb.SetCode(addr, []byte{0x60, 0xaa})
			}
			sdb.DeleteAccount(addr)
			sdb.FinalizeTransaction()
			if err := stage.FlushOrdinal(m0, 0); err != nil {
				t.Fatal(err)
			}

			m1 := stage.JournalMark()
			snap := sdb.Snapshot()
			sdb.CreateAccount(addr, corepb.AccountType_Contract)
			sdb.SetCode(addr, []byte{0x60, 0xbb})
			sdb.RevertToSnapshot(snap)
			sdb.FinalizeTransaction()
			if err := stage.FlushOrdinal(m1, 1); err != nil {
				t.Fatal(err)
			}
			if err := stage.FlushFinal(); err != nil {
				t.Fatal(err)
			}
			if _, err := sdb.Commit(); err != nil {
				t.Fatalf("commit failed: %v", err)
			}
			if sdb.AccountExists(addr) {
				t.Fatal("expected deleted account to stay absent after commit")
			}
			reopened, err := New(tcommon.Hash{}, NewDatabase(db))
			if err != nil {
				t.Fatal(err)
			}
			if reopened.AccountExists(addr) {
				t.Fatal("expected deleted account to stay absent after reopening StateDB")
			}
			if gen, ok, err := rawdb.ReadStateKVGeneration(db, addr); err != nil || !ok || gen != 0 {
				t.Fatalf("persisted generation after delete = (%d, %v, %v), want (0, true, nil)", gen, ok, err)
			}
		})
	}
}
