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
	ctAddr := testCallTraceAddr(0x09)
	if err := WriteCallTraceBlock(db, &CallTraceBlockRecord{
		BlockNum: 1,
		TxCount:  1,
		Entries:  []CallTraceBlockEntry{{Addr: ctAddr, TxIndex: 0, Role: CallTraceRoleFrom}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := WriteCallTraceHotCoverage(db, CallTraceHotCoverageMeta{FromBlock: 1, FromHash: common.Hash{0x01}}); err != nil {
		t.Fatal(err)
	}
	if err := db.Put(callTracePostingKey(0, ctAddr, 1), []byte{1}); err != nil {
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
	if _, ok, err := ReadSyncStagedBlock(db, staged.Number()); err != nil || ok {
		t.Fatalf("sync staged block survived reset: ok=%v err=%v", ok, err)
	}
	for _, prefix := range [][]byte{
		stateChangePostingV4Prefix,
		stateChangeKeyDirectoryPrefix,
		callTraceBlockPrefix,
		callTracePostingPrefix,
		callTraceMetaPrefix,
	} {
		it := db.NewIterator(prefix, nil)
		hasRow := it.Next()
		it.Release()
		if hasRow {
			t.Fatalf("mutable prefix %q survived reset", prefix)
		}
	}
}
