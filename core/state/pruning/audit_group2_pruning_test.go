package pruning

import (
	"bytes"
	"context"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	statedomains "github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
)

type checkpointIteratorCountingDB struct {
	ethdb.KeyValueStore
	checkpointIterCalls int
}

func (db *checkpointIteratorCountingDB) NewIterator(prefix []byte, start []byte) ethdb.Iterator {
	if bytes.Contains(prefix, []byte("checkpoint/")) {
		db.checkpointIterCalls++
	}
	return db.KeyValueStore.NewIterator(prefix, start)
}

// STATE-10: Legacy no-prune ArchivePolicy (HistoryWindow==0) must skip
// iterating hot commitment checkpoints (0 iterator visits), while cold-backed
// ArchiveColdPolicy and ModeFull prune eligible checkpoints identically.
func TestWorkerArchiveModeSkipsCommitmentCheckpointScan(t *testing.T) {
	runMode := func(t *testing.T, policy Policy, expectVisits bool, expectDeleted int) {
		t.Helper()
		base := rawdb.NewMemoryDatabase()
		for _, blockNum := range []uint64{1, 2, 3} {
			if err := rawdb.WriteStateCommitmentCheckpoint(base, &rawdb.StateCommitmentCheckpoint{
				BlockNum:  blockNum,
				BlockHash: common.Hash{31: byte(blockNum)},
				Root:      common.Hash{30: byte(blockNum)},
				Scheme:    "muhash3072",
			}); err != nil {
				t.Fatal(err)
			}
		}

		counting := &checkpointIteratorCountingDB{KeyValueStore: base}
		stats, err := Worker{DB: counting, Policy: policy}.PruneToContext(context.Background(), 10)
		if err != nil {
			t.Fatalf("PruneToContext: %v", err)
		}
		if expectVisits && counting.checkpointIterCalls == 0 {
			t.Fatalf("expected checkpoint iterator visits > 0 for mode %v", policy.Mode)
		}
		if !expectVisits && counting.checkpointIterCalls != 0 {
			t.Fatalf("ModeArchive visited checkpoint iterator %d times, want 0", counting.checkpointIterCalls)
		}
		if stats.DeletedCommitmentCheckpoints != expectDeleted {
			t.Fatalf("DeletedCommitmentCheckpoints=%d, want %d", stats.DeletedCommitmentCheckpoints, expectDeleted)
		}
	}

	// Legacy no-prune ArchivePolicy (HistoryWindow == 0) must perform 0 checkpoint scans.
	runMode(t, ArchivePolicy(), false, 0)
	// Cold-backed Archive and Full modes must scan and prune checkpoints outside reorg window.
	runMode(t, ArchiveColdPolicy(2, 2), true, 3)
	runMode(t, FullPolicy(2, 2), true, 3)
}

// STATE-16: When a CodeDomain snapshot has FromTxNum > manifest.VisibleTxStart,
// hot CodeDomain rows referenced by accounts/changes valid before FromTxNum must NOT be deleted.
func TestWorkerPreservesHotCodeWhenCodeDomainStartsAfterVisibleTxStart(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	dir := t.TempDir()
	owner := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x5e}, common.AccountIDLength)...))
	code := []byte{0x60, 0x42, 0x60, 0x00}
	hash := common.Keccak256(code)
	if err := rawdb.WriteStateCode(db, hash, code); err != nil {
		t.Fatal(err)
	}
	// Contract created at tx 5 (still valid at tx 50), account changed at tx 500.
	if err := rawdb.WriteStateTxRange(db, 50, common.Hash{0x50}, 50, 50); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateTxRange(db, 500, common.Hash{0x51}, 500, 500); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateDomainChange(db, &rawdb.StateDomainChange{
		BlockNum:   500,
		BlockHash:  common.Hash{0x51},
		TxNum:      500,
		Seq:        1,
		FlatDomain: rawdb.StateFlatDomainAccountLatest,
		Owner:      owner,
		PrevExists: true,
		Prev:       accountLatestEnvelopeBytes(t, hash),
	}); err != nil {
		t.Fatal(err)
	}
	// CodeDomain snapshot starts at FromTxNum = 100 (> VisibleTxStart = 0)!
	codeRef, codeAccessorRef, codeBTreeRef, err := snapshots.BuildCodeSegmentFilesFromDB(db, dir, 100, 1000, "latest/code-100-1000.seg")
	if err != nil {
		t.Fatalf("build code snapshot: %v", err)
	}
	historyRefs, err := snapshots.BuildStateDomainChangeHistorySegmentsFromDB(db, dir, 500, 500, "history/state-domain-change-500-500.seg")
	if err != nil {
		t.Fatalf("build history snapshot: %v", err)
	}
	refs := append([]snapshots.SegmentRef{codeRef, codeAccessorRef, codeBTreeRef}, historyRefs...)
	// VisibleTxStart = 0 < CodeDomain FromTxNum = 100.
	if err := snapshots.PublishManifest(dir, snapshots.NewManifest(0, 1000, refs)); err != nil {
		t.Fatalf("publish manifest: %v", err)
	}

	stats, err := Worker{DB: db, Policy: ArchiveColdPolicy(10, 5), SnapshotDir: dir}.PruneTo(550)
	if err != nil {
		t.Fatalf("PruneTo: %v", err)
	}
	if stats.DeletedStateCodeRows != 0 {
		t.Fatalf("DeletedStateCodeRows=%d, want 0 (hot code needed for tx < 100 was prematurely deleted)", stats.DeletedStateCodeRows)
	}
	if got := rawdb.ReadStateCode(db, hash); !bytes.Equal(got, code) {
		t.Fatalf("hot code row missing or corrupted: got %x, want %x", got, code)
	}
	// With hot code preserved, Checker.Check must pass.
	if _, err := (Checker{DB: db, Policy: ArchiveColdPolicy(10, 5), SnapshotDir: dir}).Check(550); err != nil {
		t.Fatalf("Checker.Check with preserved hot code failed: %v", err)
	}
	// STATE-16 negative test: removing the required hot code row when CodeDomain
	// snapshot starts at FromTxNum=100 (> VisibleTxStart=0) MUST fail Checker.Check!
	if err := rawdb.DeleteStateCode(db, hash); err != nil {
		t.Fatalf("delete hot code: %v", err)
	}
	if _, err := (Checker{DB: db, Policy: ArchiveColdPolicy(10, 5), SnapshotDir: dir}).Check(550); err == nil {
		t.Fatal("Checker.Check unexpectedly passed after deleting required hot code row uncovered at VisibleTxStart=0")
	}
}

type txRangeCountingDB struct {
	ethdb.KeyValueStore
	txRangeGets int
}

func (db *txRangeCountingDB) Get(key []byte) ([]byte, error) {
	if bytes.HasPrefix(key, []byte("state-tx-range-v1-")) {
		db.txRangeGets++
	}
	return db.KeyValueStore.Get(key)
}

// STATE-27: Checker.Check must resolve StateDomainHistoryTxNumAtBlockEnd at most
// once across 100 hot accounts instead of once per account row.
func TestCheckerHoistsTxRangeLookupAcrossHotAccounts(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	if err := rawdb.WriteStateTxRange(base, 10, common.Hash{0x0a}, 1, 100); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		addr := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{byte(i + 1)}, common.AccountIDLength)...))
		writeAccountLatestEnvelope(t, base, addr, common.Hash{})
	}
	if _, err := statedomains.RebuildMuHashCommitment(base); err != nil {
		t.Fatal(err)
	}
	counting := &txRangeCountingDB{KeyValueStore: base}
	report, err := Checker{DB: counting, Policy: ArchivePolicy()}.Check(10)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if report.AccountLatestRows != 100 {
		t.Fatalf("AccountLatestRows=%d, want 100", report.AccountLatestRows)
	}
	if counting.txRangeGets != 1 {
		t.Fatalf("StateTxRange lookups = %d across 100 accounts, want exactly 1", counting.txRangeGets)
	}

	// Empty database: lazy resolution must perform 0 StateTxRange lookups.
	emptyBase := rawdb.NewMemoryDatabase()
	if _, err := statedomains.RebuildMuHashCommitment(emptyBase); err != nil {
		t.Fatal(err)
	}
	emptyCounting := &txRangeCountingDB{KeyValueStore: emptyBase}
	emptyReport, err := Checker{DB: emptyCounting, Policy: ArchivePolicy()}.Check(10)
	if err != nil {
		t.Fatalf("Check(empty): %v", err)
	}
	if emptyReport.AccountLatestRows != 0 {
		t.Fatalf("empty AccountLatestRows=%d, want 0", emptyReport.AccountLatestRows)
	}
	if emptyCounting.txRangeGets != 0 {
		t.Fatalf("empty DB StateTxRange lookups = %d, want 0", emptyCounting.txRangeGets)
	}
}
