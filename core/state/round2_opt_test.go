package state

import (
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

func TestWriteLegacyContractStorageRowKVParityAndCacheUpdate(t *testing.T) {
	addr := tcommon.BytesToAddress([]byte{0x41, 0x01, 0x02, 0x03, 0x04})
	slot1 := tcommon.Hash{31: 0x01}
	slot2 := tcommon.Hash{31: 0x02}
	val1 := tcommon.HexToHash("0x00000000000000000000000000000000000000000000000000000000000000aa")
	val2 := tcommon.HexToHash("0x00000000000000000000000000000000000000000000000000000000000000bb")
	val3 := tcommon.HexToHash("0x00000000000000000000000000000000000000000000000000000000000000cc")

	dbA := newTestStateDB(t)
	dbB := newTestStateDB(t)
	for _, s := range []*StateDB{dbA, dbB} {
		s.CreateAccount(addr, corepb.AccountType_Contract)
	}

	// Block 1: LegacyTVMStorageCommitter vs generic SetAccountKV.
	cA := dbA.BeginLegacyTVMStorageCommit(addr, true)
	if err := cA.WriteRowWithSlot(slot1, slot1, val1, tcommon.Hash{}, false, false, nil); err != nil {
		t.Fatalf("WriteRowWithSlot slot1: %v", err)
	}
	if err := cA.WriteRowWithSlot(slot2, slot2, val2, tcommon.Hash{}, false, false, nil); err != nil {
		t.Fatalf("WriteRowWithSlot slot2: %v", err)
	}
	if err := dbB.SetAccountKV(addr, kvdomains.ContractStorage, slot1[:], val1[:]); err != nil {
		t.Fatalf("SetAccountKV slot1: %v", err)
	}
	if err := dbB.SetAccountKV(addr, kvdomains.ContractStorage, slot2[:], val2[:]); err != nil {
		t.Fatalf("SetAccountKV slot2: %v", err)
	}

	rootA1, err := dbA.Commit()
	if err != nil {
		t.Fatalf("dbA Commit 1: %v", err)
	}
	rootB1, err := dbB.Commit()
	if err != nil {
		t.Fatalf("dbB Commit 1: %v", err)
	}
	if rootA1 != rootB1 {
		t.Fatalf("block 1 root mismatch: %x != %x", rootA1, rootB1)
	}

	// Verify updateCommittedLegacyStorageRows populated legacy cache accurately.
	v, _, hasBefore, before32, exists, err := dbA.ReadLegacyTVMStorageRow(addr, slot1, slot1)
	if err != nil || !exists || !hasBefore || !before32 || v != val1 {
		t.Fatalf("cached slot1 = (%x, %v, %v, %v, %v), want %x", v, hasBefore, before32, exists, err, val1)
	}

	// Block 2: overwrite slot1, delete slot2, snapshot/revert mid-tx, then commit.
	snapA := dbA.Snapshot()
	snapB := dbB.Snapshot()
	cA = dbA.BeginLegacyTVMStorageCommit(addr, true)
	if err := cA.WriteRow(slot1, val3, val1, true, true, nil); err != nil {
		t.Fatalf("WriteRow slot1 revert test: %v", err)
	}
	if err := dbB.SetAccountKV(addr, kvdomains.ContractStorage, slot1[:], val3[:]); err != nil {
		t.Fatalf("SetAccountKV slot1 revert test: %v", err)
	}
	dbA.RevertToSnapshot(snapA)
	dbB.RevertToSnapshot(snapB)

	// Re-apply: no-op write on slot1, then overwrite slot1 to val3, delete slot2.
	cA = dbA.BeginLegacyTVMStorageCommit(addr, true)
	if err := cA.WriteRow(slot1, val1, val1, true, true, nil); err != nil {
		t.Fatalf("WriteRow noop: %v", err)
	}
	if err := cA.WriteRow(slot1, val3, val1, true, true, nil); err != nil {
		t.Fatalf("WriteRow slot1->val3: %v", err)
	}
	if err := cA.WriteRow(slot2, tcommon.Hash{}, val2, true, true, nil); err != nil {
		t.Fatalf("WriteRow delete slot2: %v", err)
	}
	if err := dbB.SetAccountKV(addr, kvdomains.ContractStorage, slot1[:], val3[:]); err != nil {
		t.Fatalf("SetAccountKV slot1->val3: %v", err)
	}
	if err := dbB.DeleteAccountKV(addr, kvdomains.ContractStorage, slot2[:]); err != nil {
		t.Fatalf("DeleteAccountKV slot2: %v", err)
	}

	rootA2, err := dbA.Commit()
	if err != nil {
		t.Fatalf("dbA Commit 2: %v", err)
	}
	rootB2, err := dbB.Commit()
	if err != nil {
		t.Fatalf("dbB Commit 2: %v", err)
	}
	if rootA2 != rootB2 {
		t.Fatalf("block 2 root mismatch: %x != %x", rootA2, rootB2)
	}

	v1, _, _, _, exists1, err := dbA.ReadLegacyTVMStorageRow(addr, slot1, slot1)
	if err != nil || !exists1 || v1 != val3 {
		t.Fatalf("post-commit slot1 = (%x, %v, %v), want (%x, true, nil)", v1, exists1, err, val3)
	}
	_, _, _, _, exists2, err := dbA.ReadLegacyTVMStorageRow(addr, slot2, slot2)
	if err != nil || exists2 {
		t.Fatalf("post-commit slot2 = (exists=%v, err=%v), want (false, nil)", exists2, err)
	}
}

func TestUpdateCommittedLegacyStorageRowsSkipsDeadMapOnDelete(t *testing.T) {
	addr := tcommon.BytesToAddress([]byte{0x41, 0x09, 0x08, 0x07, 0x06})
	slot1 := tcommon.Hash{31: 0x11}
	slot2 := tcommon.Hash{31: 0x22}
	val1 := tcommon.Hash{31: 0xaa}

	// Case 1: Proposal 108 contract with legacyStorageRows == nil deleting a
	// migrated 32-byte legacy row must NOT allocate legacyStorageRows.
	objNil := &stateObject{address: addr}
	updateCommittedLegacyStorageRows(objNil, []kvCommitItem{
		{
			domain:     kvdomains.ContractStorage,
			logicalKey: slot1[:],
			entry:      kvEntry{deleted: true},
		},
	})
	if objNil.legacyStorageRows != nil || objNil.legacyStorageRowsHighWater != 0 {
		t.Fatalf("expected nil legacyStorageRows after delete on uncached object, got len=%d highWater=%d",
			len(objNil.legacyStorageRows), objNil.legacyStorageRowsHighWater)
	}

	// Case 2: Pre-108 active contract with populated legacyStorageRows must
	// still overwrite positive cached entries with negative tombstones so reads
	// never observe stale values.
	objCached := &stateObject{address: addr}
	objCached.cacheLegacyStorageRow(slot1, legacyPhysicalRow{value: val1, exists: true, before32: true})
	updateCommittedLegacyStorageRows(objCached, []kvCommitItem{
		{
			domain:     kvdomains.ContractStorage,
			logicalKey: slot1[:],
			entry:      kvEntry{deleted: true},
		},
		{
			domain:     kvdomains.ContractStorage,
			logicalKey: slot2[:],
			entry:      kvEntry{deleted: true},
		},
	})
	row1, ok1 := objCached.legacyStorageRows[slot1]
	if !ok1 || row1.exists || !row1.hot {
		t.Fatalf("deleted cached slot1 = (ok=%v row=%+v), want tombstone with hot=true", ok1, row1)
	}
	row2, ok2 := objCached.legacyStorageRows[slot2]
	if !ok2 || row2.exists || row2.hot {
		t.Fatalf("deleted uncached slot2 = (ok=%v row=%+v), want tombstone with hot=false", ok2, row2)
	}
}

func TestVotesStoreScratchKeysAndReadOnlyVotesParity(t *testing.T) {
	sdb := newTestStateDB(t)
	voter := tcommon.BytesToAddress([]byte{0x41, 0x10, 0x20, 0x30})
	sr1 := tcommon.BytesToAddress([]byte{0x41, 0xaa, 0x01})
	sr2 := tcommon.BytesToAddress([]byte{0x41, 0xbb, 0x02})
	sdb.CreateAccount(voter, corepb.AccountType_Normal)

	initial := []*corepb.Vote{{VoteAddress: sr1.Bytes(), VoteCount: 100}}
	sdb.SetVotes(voter, initial)
	if _, err := sdb.Commit(); err != nil {
		t.Fatalf("Commit initial votes: %v", err)
	}

	ro := sdb.GetVotesReadOnly(voter)
	cloned := sdb.GetVotes(voter)
	if len(ro) != 1 || len(cloned) != 1 || !proto.Equal(ro[0], cloned[0]) {
		t.Fatalf("GetVotesReadOnly = %+v, GetVotes = %+v", ro, cloned)
	}

	vrec := &corepb.Votes{
		Address:  voter.Bytes(),
		OldVotes: ro,
		NewVotes: []*corepb.Vote{{VoteAddress: sr2.Bytes(), VoteCount: 250}},
	}
	if err := sdb.WriteVotes(voter, vrec); err != nil {
		t.Fatalf("WriteVotes: %v", err)
	}
	got, ok, err := sdb.ReadVotesStrict(voter)
	if err != nil || !ok || !proto.Equal(got, vrec) {
		t.Fatalf("ReadVotesStrict = (%+v, %v, %v), want %+v", got, ok, err, vrec)
	}
	if idx := sdb.ReadVotesIndex(); len(idx) != 1 || idx[0] != voter {
		t.Fatalf("ReadVotesIndex = %v, want [%s]", idx, voter.Hex())
	}

	// Second vote in same epoch updates pending record without duplicating index.
	vrec.NewVotes = []*corepb.Vote{{VoteAddress: sr1.Bytes(), VoteCount: 50}, {VoteAddress: sr2.Bytes(), VoteCount: 200}}
	if err := sdb.WriteVotes(voter, vrec); err != nil {
		t.Fatalf("second WriteVotes: %v", err)
	}
	if idx := sdb.ReadVotesIndex(); len(idx) != 1 || idx[0] != voter {
		t.Fatalf("second ReadVotesIndex = %v, want [%s]", idx, voter.Hex())
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatalf("Commit votes store: %v", err)
	}
	got2, ok2, err := sdb.ReadVotesStrict(voter)
	if err != nil || !ok2 || !proto.Equal(got2, vrec) {
		t.Fatalf("post-commit ReadVotesStrict = (%+v, %v, %v), want %+v", got2, ok2, err, vrec)
	}
}

func BenchmarkLegacyTVMStorageCommitterWriteRow(b *testing.B) {
	sdb := newTestStateDB(b)
	addr := tcommon.BytesToAddress([]byte{0x41, 0x55, 0x66})
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	slots := make([]tcommon.Hash, 16)
	initVals := make([]tcommon.Hash, 16)
	for i := range slots {
		slots[i][31] = byte(i + 1)
		initVals[i][31] = byte(i + 10)
	}
	c := sdb.BeginLegacyTVMStorageCommit(addr, false)
	for i := range slots {
		if err := c.WriteRow(slots[i], initVals[i], tcommon.Hash{}, false, false, nil); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := sdb.Commit(); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		snap := sdb.Snapshot()
		c := sdb.BeginLegacyTVMStorageCommit(addr, true)
		var nextVal tcommon.Hash
		nextVal[31] = byte(i + 100)
		for j := range slots {
			if err := c.WriteRow(slots[j], nextVal, initVals[j], true, true, nil); err != nil {
				b.Fatal(err)
			}
		}
		sdb.RevertToSnapshot(snap)
	}
}
