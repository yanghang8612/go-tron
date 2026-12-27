package state

import (
	"bytes"
	"encoding/binary"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// TestFlushedKVKeySlabIsolationAcrossCopyCheckpointOverlayAndReset verifies
// that slab-backed flushedPhysicalKVKey strings never alias or corrupt
// copiedPublished, checkpoint baselines, or collected overlays when StateDB
// resets and reuses flushedValSlab across blocks.
func TestFlushedKVKeySlabIsolationAcrossCopyCheckpointOverlayAndReset(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	defer func() { _ = db.Close() }()

	addr := testAddr(0x51)
	b1Hash := tcommon.Hash{1: 0x11}
	b2Hash := tcommon.Hash{1: 0x22}
	b3Hash := tcommon.Hash{1: 0x33}

	s, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s.CreateAccount(addr, corepb.AccountType_Normal)
	s.AddBalance(addr, 1_000_000)
	if _, _, err := s.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1}); err != nil {
		t.Fatal(err)
	}

	// Block 2: flush KV rows backed by flushedValSlab, capture checkpoint delta,
	// take a Copy(), and also promote a standalone preview overlay.
	s.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 10)
	key1 := []byte("alpha-key-0123456789abcdef012345")
	val1 := []byte("val-alpha-1111111111111111111111")
	m1 := s.DomainChangeJournalMark()
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, key1, val1); err != nil {
		t.Fatal(err)
	}
	if err := s.FlushDomainChangesSince(m1, 2); err != nil {
		t.Fatal(err)
	}

	// Copy inherits flushedPhysicalKV via snapshotCopiedPublishedState.
	cp, err := s.Copy()
	if err != nil {
		t.Fatal(err)
	}

	// Standalone preview writes key2 into collectedOverlay.
	key2 := []byte("betaa-key-fedcba9876543210fedcba")
	val2 := []byte("val-betaa-2222222222222222222222")
	m2 := s.DomainChangeJournalMark()
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, key2, val2); err != nil {
		t.Fatal(err)
	}
	if _, err := s.collectDomainChangesSince(m2, 3); err != nil {
		t.Fatal(err)
	}
	// Promote preview into overlay via a second collection.
	key3 := []byte("gamma-key-aaaaaaaaaaaaaaaaaaaaaa")
	val3 := []byte("val-gamma-3333333333333333333333")
	m3 := s.DomainChangeJournalMark()
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, key3, val3); err != nil {
		t.Fatal(err)
	}
	if _, err := s.collectDomainChangesSince(m3, 4); err != nil {
		t.Fatal(err)
	}

	// Capture overlay key strings before committing & reusing flushedValSlab.
	if s.changeSet.collectedOverlay == nil {
		t.Fatal("expected collectedOverlay to be populated")
	}
	ovKey2 := flushedPhysicalKVKey{addr: addr, gen: 0, domain: kvdomains.ContractStorage, key: string(key2)}
	if _, ok := s.changeSet.collectedOverlay.physicalKV[ovKey2]; !ok {
		t.Fatal("expected key2 in collectedOverlay.physicalKV")
	}
	savedCP := s.domainPublishCheckpoint
	if _, _, err := s.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 10}); err != nil {
		t.Fatal(err)
	}

	// Block 3 overwrites reused flushedValSlab with completely different bytes.
	s.BeginDomainChangeJournalCapture(disk, 3, b3Hash, 11, 20)
	overwriteKey := bytes.Repeat([]byte{0xEE}, 64)
	overwriteVal := bytes.Repeat([]byte{0xDD}, 64)
	m4 := s.DomainChangeJournalMark()
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, overwriteKey, overwriteVal); err != nil {
		t.Fatal(err)
	}
	if err := s.FlushDomainChangesSince(m4, 11); err != nil {
		t.Fatal(err)
	}

	// Verify copiedPublished and saved checkpoint baseline still hold exact uncorrupted key1!
	fk1 := flushedPhysicalKVKey{addr: addr, gen: 0, domain: kvdomains.ContractStorage, key: string(key1)}
	if cp.copiedPublished == nil {
		t.Fatal("expected cp.copiedPublished != nil")
	}
	if st, ok := cp.copiedPublished.physicalKV[fk1]; !ok || !bytes.Equal(st.curVal, val1) {
		t.Fatalf("copiedPublished corrupted after slab reuse: ok=%v st=%+v", ok, st)
	}
	for k := range cp.copiedPublished.physicalKV {
		if k.key != string(key1) {
			t.Fatalf("copiedPublished key mutated after slab reuse: got %q want %q", k.key, string(key1))
		}
	}
	if savedCP.publishedBaseline == nil {
		t.Fatal("expected saved checkpoint baseline != nil")
	}
	if st, ok := savedCP.publishedBaseline.physicalKV[fk1]; !ok || !bytes.Equal(st.curVal, val1) {
		t.Fatalf("checkpoint baseline corrupted after slab reuse: ok=%v st=%+v", ok, st)
	}
}

// TestFlushedStorageSlotArenaDoublyLinkedAndFreelist exercises head/middle/tail
// deletions, overwrites, purges, and freelist reuse on domainChangeSetCapture.
func TestFlushedStorageSlotArenaDoublyLinkedAndFreelist(t *testing.T) {
	var c domainChangeSetCapture
	addrA := testAddr(0xa1)
	addrB := testAddr(0xb2)
	agA := flushedAddrGenKey{addr: addrA, gen: 0}
	agB := flushedAddrGenKey{addr: addrB, gen: 1}

	mkKey := func(addr tcommon.Address, gen uint64, i int) flushedStorageSlotKey {
		var slot tcommon.Hash
		binary.BigEndian.PutUint64(slot[24:], uint64(i))
		return flushedStorageSlotKey{addr: addr, gen: gen, slot: slot}
	}
	mkRow := func(i int) tcommon.Hash {
		var row tcommon.Hash
		binary.BigEndian.PutUint64(row[24:], uint64(0x10000+i))
		return row
	}

	// Insert 5 slots for A and 3 slots for B.
	for i := 1; i <= 5; i++ {
		c.setFlushedStorageSlot(mkKey(addrA, 0, i), mkRow(i))
	}
	for i := 1; i <= 3; i++ {
		c.setFlushedStorageSlot(mkKey(addrB, 1, i), mkRow(100+i))
	}
	if got := c.flushedStorageSlotCount(agA); got != 5 {
		t.Fatalf("agA count=%d want 5", got)
	}
	if got := c.flushedStorageSlotCount(agB); got != 3 {
		t.Fatalf("agB count=%d want 3", got)
	}

	// Overwrite existing slot without duplicating node.
	c.setFlushedStorageSlot(mkKey(addrA, 0, 3), mkRow(999))
	if got := c.flushedStorageSlotCount(agA); got != 5 {
		t.Fatalf("agA count after overwrite=%d want 5", got)
	}
	if row, ok := c.getFlushedStorageSlot(mkKey(addrA, 0, 3)); !ok || row != mkRow(999) {
		t.Fatalf("getFlushedStorageSlot(3) = (%x,%v), want (%x,true)", row, ok, mkRow(999))
	}

	// Delete head (5), middle (3), tail (1) of agA.
	c.deleteFlushedStorageSlotLocal(mkKey(addrA, 0, 5))
	c.deleteFlushedStorageSlotLocal(mkKey(addrA, 0, 3))
	c.deleteFlushedStorageSlotLocal(mkKey(addrA, 0, 1))
	if got := c.flushedStorageSlotCount(agA); got != 2 {
		t.Fatalf("agA count after 3 deletes=%d want 2", got)
	}
	for _, keep := range []int{2, 4} {
		if row, ok := c.getFlushedStorageSlot(mkKey(addrA, 0, keep)); !ok || row != mkRow(keep) {
			t.Fatalf("remaining slot %d = (%x,%v), want (%x,true)", keep, row, ok, mkRow(keep))
		}
	}
	for _, gone := range []int{1, 3, 5} {
		if _, ok := c.getFlushedStorageSlot(mkKey(addrA, 0, gone)); ok {
			t.Fatalf("deleted slot %d still present", gone)
		}
	}

	// Re-insert 3 new slots; freelist must keep len(nodes) == 8 (zero growth!).
	nodesBefore := len(c.flushedStorageSlotNodes)
	for i := 10; i < 13; i++ {
		c.setFlushedStorageSlot(mkKey(addrA, 0, i), mkRow(i))
	}
	if len(c.flushedStorageSlotNodes) != nodesBefore {
		t.Fatalf("freelist failed to reuse nodes: len grew from %d to %d", nodesBefore, len(c.flushedStorageSlotNodes))
	}
	if got := c.flushedStorageSlotCount(agA); got != 5 {
		t.Fatalf("agA count after reinsert=%d want 5", got)
	}

	// Purge agA; agB must stay intact.
	c.purgeFlushedStorageSlotsAddrGenLocal(agA)
	if c.hasFlushedStorageSlotAddrGen(agA) || c.flushedStorageSlotCount(agA) != 0 {
		t.Fatalf("agA not empty after purge")
	}
	if got := c.flushedStorageSlotCount(agB); got != 3 {
		t.Fatalf("agB count affected by agA purge: got %d want 3", got)
	}
	for i := 1; i <= 3; i++ {
		if row, ok := c.getFlushedStorageSlot(mkKey(addrB, 1, i)); !ok || row != mkRow(100+i) {
			t.Fatalf("agB slot %d corrupted: (%x,%v)", i, row, ok)
		}
	}

	// ResetForReuse clears everything cleanly while retaining slice/map storage.
	reused := c.resetForReuse()
	if len(reused.flushedStorageSlots) != 0 || len(reused.flushedStorageSlotHeads) != 0 || len(reused.flushedStorageSlotNodes) != 0 || reused.flushedStorageSlotFreeHead != 0 {
		t.Fatalf("resetForReuse left residual storage slot state: slots=%d heads=%d nodes=%d free=%d",
			len(reused.flushedStorageSlots), len(reused.flushedStorageSlotHeads), len(reused.flushedStorageSlotNodes), reused.flushedStorageSlotFreeHead)
	}
	if cap(reused.flushedStorageSlotNodes) == 0 {
		t.Fatal("expected flushedStorageSlotNodes backing slice to be retained across resetForReuse")
	}
}

func BenchmarkDomainChangeStageFlushOrdinalHotLoop(b *testing.B) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	defer func() { _ = db.Close() }()

	const numContracts = 16
	const txPerBlock = 64
	addrs := make([]tcommon.Address, numContracts)
	slots := make([]tcommon.Hash, 4)
	for i := range slots {
		binary.BigEndian.PutUint64(slots[i][24:], uint64(i+1))
	}

	s, err := New(tcommon.Hash{}, db)
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < numContracts; i++ {
		addrs[i] = testAddr(byte(0x20 + i))
		s.CreateAccount(addrs[i], corepb.AccountType_Contract)
		s.AddBalance(addrs[i], 1_000_000_000)
		for j := range slots {
			s.SetState(addrs[i], slots[j], tcommon.Hash{31: byte(j + 1)})
		}
	}
	if _, _, err := s.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: tcommon.Hash{1: 1}, CommitmentTxNum: 1}); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	var txBase uint64 = 2
	for iter := 0; iter < b.N; iter++ {
		blockNum := uint64(iter + 2)
		var bh tcommon.Hash
		binary.BigEndian.PutUint64(bh[24:], blockNum)
		txRange := &rawdb.StateTxRange{
			BlockNum:   blockNum,
			BlockHash:  bh,
			BeginTxNum: txBase,
			EndTxNum:   txBase + txPerBlock,
		}
		cfg := DefaultStateDomainChangePublicationConfig()
		cfg.SinglePassCommit = true
		cfg.SkipPostingIndex = true
		stage, err := s.BeginDomainChangeStageWithConfig(disk, txRange, cfg)
		if err != nil {
			b.Fatal(err)
		}
		for txIdx := 0; txIdx < txPerBlock; txIdx++ {
			mark := stage.JournalMark()
			cAddr := addrs[txIdx%numContracts]
			s.AddBalance(cAddr, 1)
			slot := slots[(iter+txIdx)%len(slots)]
			var val tcommon.Hash
			binary.BigEndian.PutUint64(val[24:], uint64(iter*txPerBlock+txIdx+1))
			s.SetState(cAddr, slot, val)
			s.FinalizeTransaction()
			if err := stage.FlushOrdinal(mark, uint64(txIdx)); err != nil {
				b.Fatal(err)
			}
		}
		_, _, release, _, err := stage.CollectFinal()
		if err != nil {
			b.Fatal(err)
		}
		if release != nil {
			release()
		}
		// Reset capture as block commit would, without paying full DB commit in this microbenchmark.
		s.captureEpoch++
		s.domainCaptureActiveStage = nil
		s.domainCaptureActiveStageRev = 0
		s.domainCaptureSinglePassActive = false
		s.domainPublishCheckpoint = domainCapturePublishCheckpoint{}
		s.changeSet = s.changeSet.resetForReuse()
		s.resetJournal()
		txBase += txPerBlock + 1
	}
}
