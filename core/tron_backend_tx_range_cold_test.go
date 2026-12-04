package core

import (
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
)

func TestTronBackendStageStatusCanonicalHashFallsBackToColdTxRange(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	dir := t.TempDir()

	blockNum := uint64(42)
	wantHash := tcommon.Hash{0x42, 0x99}
	owner := tcommon.BytesToAddress([]byte{0x41, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20})
	if err := rawdb.WriteStateTxRange(db, blockNum, wantHash, 100, 105); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateDomainChange(db, &rawdb.StateDomainChange{
		BlockNum:   blockNum,
		BlockHash:  wantHash,
		TxNum:      101,
		Seq:        1,
		FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner:      owner,
		Domain:     kvdomains.SystemDynamicProperty,
		Key:        []byte("k"),
		NextExists: true,
		Next:       []byte("v"),
	}); err != nil {
		t.Fatal(err)
	}
	refs, err := statesnapshots.BuildStateDomainChangeHistorySegmentsFromDB(db, dir, 100, 105, "history/state-domain-change-100-105.seg")
	if err != nil {
		t.Fatal(err)
	}
	if err := statesnapshots.PublishManifest(dir, statesnapshots.NewManifest(100, 105, refs)); err != nil {
		t.Fatal(err)
	}
	// Delete hot state-tx-range-v1- so only cold snapshots retain block 42's range & hash.
	if err := rawdb.DeleteStateTxRange(db, blockNum); err != nil {
		t.Fatal(err)
	}
	mgr, err := statesnapshots.OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	chain := &BlockChain{chaindb: rawdb.NewChainDB(db, rawdb.NoopAncient{}), db: db}
	backend := &TronBackend{chain: chain, stateColdHistory: mgr}

	gotHash, details := backend.stageStatusCanonicalHash(rawdb.StageSnapshotEventLogBuild, rawdb.StageProgress{
		Stage:    rawdb.StageSnapshotEventLogBuild,
		BlockNum: blockNum,
	})
	if gotHash != wantHash || len(details) != 0 {
		t.Fatalf("stageStatusCanonicalHash = (%x, %v), want (%x, nil)", gotHash, details, wantHash)
	}
}
