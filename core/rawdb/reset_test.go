package rawdb

import (
	"testing"

	"github.com/tronprotocol/go-tron/common"
)

func TestResetMutableStateClearsDomainsAndPostings(t *testing.T) {
	db := NewMemoryDatabase()

	if err := WriteLatestDomainCommitmentRoot(db, common.Hash{0x11}); err != nil {
		t.Fatal(err)
	}
	addr := common.Address{0x41, 0x01}
	if err := WriteStateAccountLatest(db, addr, []byte("acct")); err != nil {
		t.Fatal(err)
	}
	if err := WriteHistoryPruneMode(db, "archive"); err != nil {
		t.Fatal(err)
	}
	incident := ExecutionSafetyIncident{Kind: ExecutionSafetyIncidentSpeculativePublication, BlockNum: 7, BlockHash: common.Hash{0x77}}
	if err := WriteExecutionSafetyIncident(db, incident); err != nil {
		t.Fatal(err)
	}
	if err := WriteExecutionSafetyQualification(db); err != nil {
		t.Fatal(err)
	}
	hash := stateChangePostingHash([]byte("latest"))
	posting, err := encodeStateChangePosting([]uint64{9})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put(stateChangePostingV4Key(hash, 9), posting); err != nil {
		t.Fatal(err)
	}
	if err := db.Put(stateChangeKeyDirectoryKey([]byte("latest")), nil); err != nil {
		t.Fatal(err)
	}
	staged := testSyncStagedBlock(1, common.Hash{0x01})
	if err := WriteSyncStagedBlock(db, staged); err != nil {
		t.Fatal(err)
	}

	if err := ResetMutableState(db); err != nil {
		t.Fatalf("reset: %v", err)
	}

	// Sanity: the root row and latest row are cleared too (already covered, just assert).
	if _, ok, err := ReadLatestDomainCommitmentRoot(db); err != nil || ok {
		t.Fatalf("commitment root survived reset: ok=%v err=%v", ok, err)
	}
	if mode, ok, err := ReadHistoryPruneMode(db); err != nil || !ok || mode != "archive" {
		t.Fatalf("history prune mode should survive reset: mode=%q ok=%v err=%v", mode, ok, err)
	}
	if got, ok, err := ReadExecutionSafetyIncident(db); err != nil || !ok || got != incident {
		t.Fatalf("execution safety incident should survive reset: got=%+v ok=%v err=%v", got, ok, err)
	}
	if qualified, err := ReadExecutionSafetyQualification(db); err != nil || !qualified {
		t.Fatalf("execution safety qualification should survive reset: qualified=%v err=%v", qualified, err)
	}
	if _, ok, err := ReadSyncStagedBlock(db, staged.Number()); err != nil || ok {
		t.Fatalf("sync staged block survived reset: ok=%v err=%v", ok, err)
	}
	for _, prefix := range [][]byte{stateChangePostingV4Prefix, stateChangeKeyDirectoryPrefix} {
		it := db.NewIterator(prefix, nil)
		hasRow := it.Next()
		it.Release()
		if hasRow {
			t.Fatalf("state change posting prefix %q survived reset", prefix)
		}
	}
}
