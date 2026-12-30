package state

import (
	"bytes"
	"encoding/binary"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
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

func TestEmitDomainChangeScratchPendingEmptyAndSinglePassMapSkip(t *testing.T) {
	contractA := testAddr(0x61)
	synthB := testAddr(0x62)
	synthC := testAddr(0x63)
	contractD := testAddr(0x64)
	b1Hash := tcommon.Hash{1: 0x01}
	b2Hash := tcommon.Hash{1: 0x02}

	seedArm := func() (*Database, ethdb.Database, tcommon.Hash) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		seed, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		seed.CreateAccount(contractA, corepb.AccountType_Contract)
		seed.AddBalance(contractA, 1_000_000)
		seed.SetState(contractA, tcommon.Hash{31: 1}, tcommon.Hash{31: 0x01})
		seed.SetState(contractA, tcommon.Hash{31: 2}, tcommon.Hash{31: 0x02})
		seed.SetState(contractA, tcommon.Hash{31: 3}, tcommon.Hash{31: 0x03})
		seed.CreateAccount(contractD, corepb.AccountType_Contract)
		seed.AddBalance(contractD, 500_000)
		if err := seed.SetAccountKV(contractD, kvdomains.ContractStorage, []byte("k-d"), []byte("v-d")); err != nil {
			t.Fatal(err)
		}
		root1, _, err := seed.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		return db, disk, root1
	}

	var (
		entriesChecked      int
		exitsChecked        int
		expectSinglePass    bool
		sawSingleSynthSkip  bool
		sawSingleLiveSkip   bool
		sawSingleGenSkip    bool
		sawRefSynthMapPop   bool
		sawRefLiveMapPop    bool
		sawRefGenMapPop     bool
		sawPreviewMapPop    bool
		inPreviewInvocation bool
	)
	entryFn := func(st *StateDB) {
		entriesChecked++
		if !st.hasEmptyPendingDomainChangeFlushState() {
			t.Fatalf("emitDomainChangeScratch entered with non-empty pending flush state")
		}
	}
	exitFn := func(st *StateDB) {
		exitsChecked++
		cs := &st.changeSet
		if expectSinglePass {
			if len(cs.pendingSyntheticOwnerMap) != 0 ||
				len(cs.pendingLiveOwnerMap) != 0 ||
				len(cs.pendingFlushedGenMap) != 0 {
				t.Fatalf("single-pass emitDomainChangeScratch populated pending lookup maps: synth=%d live=%d gen=%d",
					len(cs.pendingSyntheticOwnerMap), len(cs.pendingLiveOwnerMap), len(cs.pendingFlushedGenMap))
			}
			if len(cs.pendingSyntheticOwners) > 0 {
				sawSingleSynthSkip = true
			}
			if len(cs.pendingLiveOwners) > 0 {
				sawSingleLiveSkip = true
			}
			if len(cs.pendingFlushedGenerations) > 0 {
				sawSingleGenSkip = true
			}
			return
		}
		if len(cs.pendingSyntheticOwnerMap) > 0 {
			sawRefSynthMapPop = true
			if inPreviewInvocation {
				sawPreviewMapPop = true
			}
		}
		if len(cs.pendingLiveOwnerMap) > 0 {
			sawRefLiveMapPop = true
		}
		if len(cs.pendingFlushedGenMap) > 0 {
			sawRefGenMapPop = true
		}
	}
	prevEntryHook := emitDomainChangeScratchEntryHook.Swap(&entryFn)
	prevExitHook := emitDomainChangeScratchExitHook.Swap(&exitFn)
	defer func() {
		emitDomainChangeScratchEntryHook.Store(prevEntryHook)
		emitDomainChangeScratchExitHook.Store(prevExitHook)
	}()

	runArm := func(singlePass bool) ([]*rawdb.StateDomainChange, tcommon.Hash, map[tcommon.Hash]tcommon.Hash) {
		db, disk, root1 := seedArm()
		defer func() { _ = db.Close() }()

		s, err := New(root1, db)
		if err != nil {
			t.Fatal(err)
		}
		cfg := DefaultStateDomainChangePublicationConfig()
		cfg.SinglePassCommit = singlePass
		cfg.SkipPostingIndex = true
		stage, err := s.BeginDomainChangeStageWithConfig(disk, &rawdb.StateTxRange{
			BlockNum:   2,
			BlockHash:  b2Hash,
			BeginTxNum: 2,
			EndTxNum:   6,
		}, cfg)
		if err != nil {
			t.Fatal(err)
		}

		expectSinglePass = singlePass

		// Tx 0 (txNum=2): multi-slot storage updates/zero/add + live account update + durable-absent synthetic KV creation.
		synthObj := newRestoredLocalStateObject(synthB)
		synthObj.dirtySet = s.dirtyObjects
		s.stateObjects[synthB] = synthObj
		s.dirtyObjects[synthB] = struct{}{}

		m0 := stage.JournalMark()
		s.AddBalance(contractD, 1)
		s.SetState(contractA, tcommon.Hash{31: 1}, tcommon.Hash{31: 0x11})
		s.SetState(contractA, tcommon.Hash{31: 2}, tcommon.Hash{})
		s.SetState(contractA, tcommon.Hash{31: 3}, tcommon.Hash{31: 0x33})
		s.SetState(contractA, tcommon.Hash{31: 4}, tcommon.Hash{31: 0x44})
		if err := s.SetAccountKV(synthB, kvdomains.ContractStorage, []byte("k-synth"), []byte("v-synth")); err != nil {
			t.Fatal(err)
		}
		s.FinalizeTransaction()
		if !singlePass {
			// Exercise standalone preview path before FlushOrdinal accepts Tx 0.
			inPreviewInvocation = true
			if _, err := s.collectDomainChangesSince(m0, 2); err != nil {
				t.Fatal(err)
			}
			inPreviewInvocation = false
			if len(s.changeSet.pendingSyntheticOwnerMap) == 0 || len(s.changeSet.pendingLiveOwnerMap) == 0 {
				t.Fatalf("preview expected populated pending lookup maps: synth=%d live=%d",
					len(s.changeSet.pendingSyntheticOwnerMap), len(s.changeSet.pendingLiveOwnerMap))
			}
		}
		if err := stage.FlushOrdinal(m0, 0); err != nil {
			t.Fatal(err)
		}

		// Tx 1 (txNum=3): aborted (reverted) transaction; tests scratch reuse across reverts.
		m1 := stage.JournalMark()
		snap := s.Snapshot()
		s.SetState(contractA, tcommon.Hash{31: 1}, tcommon.Hash{31: 0xaa})
		s.SetState(contractA, tcommon.Hash{31: 5}, tcommon.Hash{31: 0xbb})
		if err := s.SetAccountKV(synthC, kvdomains.ContractStorage, []byte("k-reverted"), []byte("v-reverted")); err != nil {
			t.Fatal(err)
		}
		s.RevertToSnapshot(snap)
		s.FinalizeTransaction()
		if err := stage.FlushOrdinal(m1, 1); err != nil {
			t.Fatal(err)
		}

		// Tx 2 (txNum=4): actual synthetic owner deletion (disappearance), post-abort slot updates, and generation bump.
		m2 := stage.JournalMark()
		if err := s.DeleteAccountKV(synthB, kvdomains.ContractStorage, []byte("k-synth")); err != nil {
			t.Fatal(err)
		}
		s.SetState(contractA, tcommon.Hash{31: 2}, tcommon.Hash{31: 0x29})
		s.SetState(contractA, tcommon.Hash{31: 5}, tcommon.Hash{31: 0x55})
		if err := s.ResetAccountKV(contractD); err != nil {
			t.Fatal(err)
		}
		s.FinalizeTransaction()
		if err := stage.FlushOrdinal(m2, 2); err != nil {
			t.Fatal(err)
		}

		changes, _, release, ok, err := stage.CollectFinal()
		if err != nil || !ok {
			t.Fatalf("CollectFinal(singlePass=%v) failed: ok=%v err=%v", singlePass, ok, err)
		}
		out := cloneStateDomainChangesWithVisits(changes, nil)
		if release != nil {
			release()
		}
		root2, _, err := s.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 6})
		if err != nil {
			t.Fatal(err)
		}
		slots := make(map[tcommon.Hash]tcommon.Hash, 5)
		for i := byte(1); i <= 5; i++ {
			sl := tcommon.Hash{31: i}
			slots[sl] = s.GetState(contractA, sl)
		}
		return out, root2, slots
	}

	singleChanges, singleRoot, singleSlots := runArm(true)
	refChanges, refRoot, refSlots := runArm(false)

	if entriesChecked < 4 || exitsChecked < 4 {
		t.Fatalf("expected >=4 emitDomainChangeScratch checks, got entry=%d exit=%d", entriesChecked, exitsChecked)
	}
	if !sawSingleSynthSkip || !sawSingleLiveSkip || !sawSingleGenSkip {
		t.Fatalf("single-pass did not exercise skip check for all pending classes: synth=%v live=%v gen=%v",
			sawSingleSynthSkip, sawSingleLiveSkip, sawSingleGenSkip)
	}
	if !sawRefSynthMapPop || !sawRefLiveMapPop || !sawRefGenMapPop || !sawPreviewMapPop {
		t.Fatalf("reference/preview did not populate pending lookup maps: synth=%v live=%v gen=%v preview=%v",
			sawRefSynthMapPop, sawRefLiveMapPop, sawRefGenMapPop, sawPreviewMapPop)
	}
	if singleRoot != refRoot {
		t.Fatalf("commit root mismatch: single=%x ref=%x", singleRoot, refRoot)
	}
	for sl, wantVal := range refSlots {
		if gotVal := singleSlots[sl]; gotVal != wantVal {
			t.Fatalf("slot %x mismatch: single=%x ref=%x", sl, gotVal, wantVal)
		}
	}
	assertStateDomainChangesEqual(t, "singlePass_vs_reference", singleChanges, refChanges, true)

	// Confirm synthetic owner synthB creation + disappearance rows and contractD generation bump were actually emitted.
	var sawSynthCreate, sawSynthDelete, sawGenBump bool
	for _, ch := range singleChanges {
		if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.Owner == synthB {
			if !ch.PrevExists && ch.NextExists && ch.TxNum == 2 {
				sawSynthCreate = true
			}
			if ch.PrevExists && !ch.NextExists && ch.TxNum == 4 {
				sawSynthDelete = true
			}
		}
		if ch.FlatDomain == rawdb.StateFlatDomainKVGeneration && ch.Owner == contractD && ch.TxNum == 4 {
			sawGenBump = true
		}
	}
	if !sawSynthCreate || !sawSynthDelete || !sawGenBump {
		t.Fatalf("missing expected domain change events: create=%v delete=%v genBump=%v",
			sawSynthCreate, sawSynthDelete, sawGenBump)
	}
}
