package domains

import (
	"encoding/binary"
	"errors"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func seedGenesisCommitmentDB(t *testing.T, db CommitmentDB, genesisHash common.Hash) common.Hash {
	t.Helper()
	head := rawdb.NewStateCommitmentHead()
	head.BlockNum = 0
	head.BlockHash = genesisHash
	if err := rawdb.WriteStateCommitmentHead(db, head); err != nil {
		t.Fatalf("WriteStateCommitmentHead: %v", err)
	}
	if err := rawdb.WriteLatestDomainCommitmentRoot(db, head.Root); err != nil {
		t.Fatalf("WriteLatestDomainCommitmentRoot: %v", err)
	}
	return head.Root
}

func makeTestAccountCommitmentKey(seed byte) []byte {
	var addr common.Address
	addr[0] = 0x41
	addr[20] = seed
	return rawdb.StateAccountLatestCommitmentKey(addr)
}

func TestApplyMuHashCommitmentBatchMatchesSerialAndVerifies(t *testing.T) {
	const numBlocks = 12
	genesisHash := common.Hash{0xaa, 0x00}

	// Reference DB: serial per-block ApplyMuHashCommitment.
	serialDisk := rawdb.NewMemoryDatabase()
	defer serialDisk.Close()
	seedGenesisCommitmentDB(t, serialDisk, genesisHash)

	// Batch DB: blockbuffer with MaxInflight(numBlocks) + LayerViews finalized
	// simultaneously via ApplyMuHashCommitmentBatch (Montgomery FinalizeSnapshots).
	batchDisk := rawdb.NewMemoryDatabase()
	defer batchDisk.Close()
	seedGenesisCommitmentDB(t, batchDisk, genesisHash)
	buf := blockbuffer.New(batchDisk)
	buf.SetMaxInflight(numBlocks)

	prevHash := genesisHash
	serialRoots := make([]common.Hash, numBlocks)
	steps := make([]MuHashBatchStep, numBlocks)
	handles := make([]blockbuffer.InflightHandle, numBlocks)
	views := make([]blockbuffer.LayerView, numBlocks)

	liveValues := make(map[byte][]byte)
	for b := 1; b <= numBlocks; b++ {
		var blkHash common.Hash
		binary.BigEndian.PutUint64(blkHash[:8], uint64(b))
		blkHash[31] = byte(b)

		var updates []rawdb.StateCommitmentUpdate
		if b%4 != 0 { // include 0-update empty blocks too!
			for k := 0; k < 3; k++ {
				slot := byte((b*3 + k) % 7)
				key := makeTestAccountCommitmentKey(slot)
				before, hadBefore := liveValues[slot]
				var value []byte
				isDelete := (b+k)%5 == 0
				if !isDelete {
					value = []byte{byte(b), byte(k), slot, 0x5a}
					liveValues[slot] = value
				} else {
					delete(liveValues, slot)
				}
				if isDelete && !hadBefore {
					continue
				}
				updates = append(updates, rawdb.StateCommitmentUpdate{
					Key:          key,
					Before:       before,
					BeforeExists: hadBefore,
					BeforeKnown:  true,
					Value:        value,
					Delete:       isDelete,
				})
			}
		}

		id := CommitmentIdentity{
			BlockNum:   uint64(b),
			BlockHash:  blkHash,
			ParentHash: prevHash,
			TxNum:      uint64(b * 3),
		}
		root, err := ApplyMuHashCommitment(serialDisk, updates, id)
		if err != nil {
			t.Fatalf("serial ApplyMuHashCommitment block %d: %v", b, err)
		}
		serialRoots[b-1] = root

		buf.BeginBlock(blkHash, uint64(b))
		h, ok := buf.NewestInflight()
		if !ok {
			t.Fatalf("block %d missing inflight handle", b)
		}
		handles[b-1] = h
		buf.ViewLayerInto(h, &views[b-1])
		steps[b-1] = MuHashBatchStep{
			DB:       &views[b-1],
			Updates:  updates,
			Identity: id,
		}
		prevHash = blkHash
	}

	beforeBatches, beforeBlocks := MuHashBatchFinalizeStats()
	batchRoots, err := ApplyMuHashCommitmentBatch(steps)
	if err != nil {
		t.Fatalf("ApplyMuHashCommitmentBatch: %v", err)
	}
	afterBatches, afterBlocks := MuHashBatchFinalizeStats()
	if afterBatches != beforeBatches+1 || afterBlocks != beforeBlocks+numBlocks {
		t.Fatalf("batch finalize stats delta = (%d, %d), want (1, %d)", afterBatches-beforeBatches, afterBlocks-beforeBlocks, numBlocks)
	}

	for i := 0; i < numBlocks; i++ {
		if batchRoots[i] != serialRoots[i] {
			t.Fatalf("block %d root mismatch: batch %x != serial %x", i+1, batchRoots[i], serialRoots[i])
		}
		// Verify per-layer commitment HEAD scoped through views[i] before promoting.
		layerHead, ok, err := rawdb.ReadStateCommitmentHead(&views[i])
		if err != nil || !ok {
			t.Fatalf("ReadStateCommitmentHead view %d: ok=%v err=%v", i+1, ok, err)
		}
		if layerHead.Root != serialRoots[i] || layerHead.BlockNum != uint64(i+1) {
			t.Fatalf("block %d layer HEAD mismatch: got %d/%x want %d/%x", i+1, layerHead.BlockNum, layerHead.Root, i+1, serialRoots[i])
		}
		if err := buf.CommitInflight(handles[i]); err != nil {
			t.Fatalf("CommitInflight block %d: %v", i+1, err)
		}
	}
	head, ok, err := rawdb.ReadStateCommitmentHead(buf)
	if err != nil || !ok || head.Root != serialRoots[numBlocks-1] || head.BlockNum != numBlocks {
		t.Fatalf("final committed buffer HEAD = (%d/%x, ok=%v, err=%v), want %d/%x", head.BlockNum, head.Root, ok, err, numBlocks, serialRoots[numBlocks-1])
	}

	if err := buf.Flush(batchDisk); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	verifyRes, err := VerifyMuHashCommitment(batchDisk)
	if err != nil {
		t.Fatalf("VerifyMuHashCommitment: %v", err)
	}
	if !verifyRes.Match || verifyRes.ComputedRoot != serialRoots[numBlocks-1] {
		t.Fatalf("VerifyMuHashCommitment mismatch: %+v, want root %x", verifyRes, serialRoots[numBlocks-1])
	}
}

// TestMuHashBatchSessionTruncateRestoresAccumulatorForContinue verifies MCode-A6 / P2-10:
// truncating a MuHashBatchSession after folding steps 1..3 down to 2 steps (and
// down to 0 steps) restores the running accumulator so folding an alternate
// step 3 produces the exact same root as a clean serial session without leaked deltas.
func TestMuHashBatchSessionTruncateRestoresAccumulatorForContinue(t *testing.T) {
	genHash := common.Keccak256([]byte("gen-trunc"))
	b1Hash := common.Keccak256([]byte("b1"))
	b2Hash := common.Keccak256([]byte("b2"))
	b3BadHash := common.Keccak256([]byte("b3-bad"))
	b3AltHash := common.Keccak256([]byte("b3-alt"))

	k1 := makeTestAccountCommitmentKey(1)
	k2 := makeTestAccountCommitmentKey(2)
	kPolluted := makeTestAccountCommitmentKey(3)

	u1 := []rawdb.StateCommitmentUpdate{{Key: k1, BeforeKnown: true, Value: []byte("v1")}}
	u2 := []rawdb.StateCommitmentUpdate{{Key: k2, BeforeKnown: true, Value: []byte("v2")}}
	u3Bad := []rawdb.StateCommitmentUpdate{{Key: kPolluted, BeforeKnown: true, Value: []byte("leaked-delta")}}
	u3Alt := []rawdb.StateCommitmentUpdate{{Key: k1, Before: []byte("v1"), BeforeExists: true, BeforeKnown: true, Value: []byte("v1-alt")}}

	// Reference serial roots for [b1, b2, b3Alt].
	refDB := rawdb.NewMemoryDatabase()
	defer refDB.Close()
	seedGenesisCommitmentDB(t, refDB, genHash)
	r1, err := ApplyMuHashCommitment(refDB, u1, CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, ParentHash: genHash, TxNum: 1})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := ApplyMuHashCommitment(refDB, u2, CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2})
	if err != nil {
		t.Fatal(err)
	}
	r3Alt, err := ApplyMuHashCommitment(refDB, u3Alt, CommitmentIdentity{BlockNum: 3, BlockHash: b3AltHash, ParentHash: b2Hash, TxNum: 3})
	if err != nil {
		t.Fatal(err)
	}

	// Batch session: fold b1, b2, b3Bad -> Truncate(2) -> fold b3Alt -> Finalize!
	batchDisk := rawdb.NewMemoryDatabase()
	defer batchDisk.Close()
	seedGenesisCommitmentDB(t, batchDisk, genHash)
	buf := blockbuffer.New(batchDisk)
	buf.SetMaxInflight(8)

	var v1, v2, v3Bad, v3Alt blockbuffer.LayerView
	buf.BeginBlock(b1Hash, 1)
	h1, _ := buf.NewestInflight()
	buf.ViewLayerInto(h1, &v1)

	buf.BeginBlock(b2Hash, 2)
	h2, _ := buf.NewestInflight()
	buf.ViewLayerInto(h2, &v2)

	buf.BeginBlock(b3BadHash, 3)
	h3Bad, _ := buf.NewestInflight()
	buf.ViewLayerInto(h3Bad, &v3Bad)

	buf.BeginBlock(b3AltHash, 3)
	h3Alt, _ := buf.NewestInflight()
	buf.ViewLayerInto(h3Alt, &v3Alt)

	sess := BeginMuHashBatch(&v1, &v2, &v3Bad, &v3Alt)
	defer sess.Close()
	if _, err := ApplyMuHashCommitment(&v1, u1, CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, ParentHash: genHash, TxNum: 1}); err != nil {
		t.Fatal(err)
	}
	// Truncate(0) -> resets to empty, then re-fold b1, b2, b3Bad.
	sess.Truncate(0)
	if sess.Len() != 0 {
		t.Fatalf("Len after Truncate(0) = %d, want 0", sess.Len())
	}
	if _, err := ApplyMuHashCommitmentPreMaterialized(&v1, u1, CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, ParentHash: genHash, TxNum: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyMuHashCommitment(&v2, u2, CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyMuHashCommitmentPreMaterialized(&v3Bad, u3Bad, CommitmentIdentity{BlockNum: 3, BlockHash: b3BadHash, ParentHash: b2Hash, TxNum: 3}); err != nil {
		t.Fatal(err)
	}

	// Truncate(2) MUST discard u3Bad from the running accumulator!
	sess.Truncate(2)
	if _, err := ApplyMuHashCommitment(&v3Alt, u3Alt, CommitmentIdentity{BlockNum: 3, BlockHash: b3AltHash, ParentHash: b2Hash, TxNum: 3}); err != nil {
		t.Fatalf("fold b3Alt after Truncate(2): %v", err)
	}
	roots, err := sess.Finalize()
	if err != nil {
		t.Fatalf("Finalize after Truncate(2): %v", err)
	}
	if len(roots) != 3 || roots[0] != r1 || roots[1] != r2 || roots[2] != r3Alt {
		t.Fatalf("roots after Truncate(2)+continue = %x, want [%x %x %x]", roots, r1, r2, r3Alt)
	}
}

type failOnNthPutCommitmentDB struct {
	CommitmentDB
	failAt int
	puts   int
}

func (f *failOnNthPutCommitmentDB) Put(key, value []byte) error {
	f.puts++
	if f.puts == f.failAt {
		return errors.New("injected materialize Put failure after foldMuHashDeltas")
	}
	return f.CommitmentDB.Put(key, value)
}

func TestMuHashBatchSessionFailedRecordStepAndTruncateAtLenRestoresAccumulator(t *testing.T) {
	genHash := common.Hash{0xcc, 0x00}
	b1Hash := common.Hash{0xcc, 0x01}
	b2Hash := common.Hash{0xcc, 0x02}
	b3FailHash := common.Hash{0xcc, 0x03, 0xfa}
	b3GoodHash := common.Hash{0xcc, 0x03, 0x00}

	k1 := makeTestAccountCommitmentKey(0x21)
	k2 := makeTestAccountCommitmentKey(0x22)
	k3FailA := makeTestAccountCommitmentKey(0x23)
	k3FailB := makeTestAccountCommitmentKey(0x24)
	k3Good := makeTestAccountCommitmentKey(0x25)

	u1 := []rawdb.StateCommitmentUpdate{{Key: k1, BeforeKnown: true, Value: []byte{0x11}}}
	u2 := []rawdb.StateCommitmentUpdate{{Key: k2, BeforeKnown: true, Value: []byte{0x22}}}
	u3Fail := []rawdb.StateCommitmentUpdate{
		{Key: k3FailA, BeforeKnown: true, Value: []byte{0xde, 0xad}},
		{Key: k3FailB, BeforeKnown: true, Value: []byte{0xbe, 0xef}},
	}
	u3Good := []rawdb.StateCommitmentUpdate{{Key: k3Good, BeforeKnown: true, Value: []byte{0x33}}}

	// Serial reference over [b1, b2, b3Good].
	refDB := rawdb.NewMemoryDatabase()
	defer refDB.Close()
	seedGenesisCommitmentDB(t, refDB, genHash)
	r1, err := ApplyMuHashCommitment(refDB, u1, CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, ParentHash: genHash, TxNum: 1})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := ApplyMuHashCommitment(refDB, u2, CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2})
	if err != nil {
		t.Fatal(err)
	}
	r3Good, err := ApplyMuHashCommitment(refDB, u3Good, CommitmentIdentity{BlockNum: 3, BlockHash: b3GoodHash, ParentHash: b2Hash, TxNum: 3})
	if err != nil {
		t.Fatal(err)
	}

	batchDisk := rawdb.NewMemoryDatabase()
	defer batchDisk.Close()
	seedGenesisCommitmentDB(t, batchDisk, genHash)
	buf := blockbuffer.New(batchDisk)
	buf.SetMaxInflight(8)

	var v1, v2, v3FailRaw, v3Good blockbuffer.LayerView
	buf.BeginBlock(b1Hash, 1)
	h1, _ := buf.NewestInflight()
	buf.ViewLayerInto(h1, &v1)

	buf.BeginBlock(b2Hash, 2)
	h2, _ := buf.NewestInflight()
	buf.ViewLayerInto(h2, &v2)

	buf.BeginBlock(b3FailHash, 3)
	h3Fail, _ := buf.NewestInflight()
	buf.ViewLayerInto(h3Fail, &v3FailRaw)
	v3Fail := &failOnNthPutCommitmentDB{CommitmentDB: &v3FailRaw, failAt: 2}

	buf.BeginBlock(b3GoodHash, 3)
	h3Good, _ := buf.NewestInflight()
	buf.ViewLayerInto(h3Good, &v3Good)

	sess := BeginMuHashBatch(&v1, &v2, v3Fail, &v3Good)
	defer sess.Close()
	if _, err := ApplyMuHashCommitment(&v1, u1, CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, ParentHash: genHash, TxNum: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyMuHashCommitment(&v2, u2, CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2}); err != nil {
		t.Fatal(err)
	}
	// Step 3 folds u3Fail into s.acc, then fails during materialize on delta #2!
	// Both recordStep's error unwind AND Truncate(sess.Len()) must leave s.acc at step 2.
	if _, err := ApplyMuHashCommitment(v3Fail, u3Fail, CommitmentIdentity{BlockNum: 3, BlockHash: b3FailHash, ParentHash: b2Hash, TxNum: 3}); err == nil {
		t.Fatal("expected injected materialize Put error on step 3")
	}
	if sess.Len() != 2 {
		t.Fatalf("sess.Len() after failed step 3 = %d, want 2", sess.Len())
	}
	sess.Truncate(sess.Len())

	if _, err := ApplyMuHashCommitment(&v3Good, u3Good, CommitmentIdentity{BlockNum: 3, BlockHash: b3GoodHash, ParentHash: b2Hash, TxNum: 3}); err != nil {
		t.Fatalf("fold b3Good after failed step 3 + Truncate(Len()): %v", err)
	}
	roots, err := sess.Finalize()
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	if len(roots) != 3 || roots[0] != r1 || roots[1] != r2 || roots[2] != r3Good {
		t.Fatalf("roots = %x, want [%x %x %x]", roots, r1, r2, r3Good)
	}
}

type nonComparableCommitmentDB struct {
	CommitmentDB
	marker []byte
}

type countedCommitmentStore struct {
	ethdb.KeyValueStore
	writes int
	fail   bool
}

type countedCommitmentBatch struct {
	ethdb.Batch
	store *countedCommitmentStore
}

func (s *countedCommitmentStore) NewBatch() ethdb.Batch {
	return &countedCommitmentBatch{Batch: s.KeyValueStore.NewBatch(), store: s}
}
func (b *countedCommitmentBatch) Write() error {
	b.store.writes++
	if b.store.fail {
		return errors.New("injected batch failure")
	}
	return b.Batch.Write()
}

func TestMuHashSharedBatchDefersPublication(t *testing.T) {
	store := &countedCommitmentStore{KeyValueStore: rawdb.NewMemoryDatabase()}
	defer store.Close()
	genesis := common.Hash{1}
	root := seedGenesisCommitmentDB(t, store, genesis)
	k1, k2 := makeTestAccountCommitmentKey(1), makeTestAccountCommitmentKey(2)
	steps := []MuHashBatchStep{
		{DB: store, Identity: CommitmentIdentity{BlockNum: 1, BlockHash: common.Hash{2}, ParentHash: genesis, TxNum: 1}, Updates: []rawdb.StateCommitmentUpdate{{Key: k1, BeforeKnown: true, Value: []byte{1}}}},
		{DB: store, Identity: CommitmentIdentity{BlockNum: 2, BlockHash: common.Hash{3}, ParentHash: common.Hash{2}, TxNum: 2}, Updates: []rawdb.StateCommitmentUpdate{{Key: k2, BeforeKnown: true, Value: []byte{2}}}},
	}
	unchanged := func() {
		t.Helper()
		for _, key := range [][]byte{k1, k2} {
			if ok, err := store.Has(key); err != nil || ok {
				t.Fatalf("leaked materialization %x: %v/%v", key, ok, err)
			}
		}
		if head, ok, err := rawdb.ReadStateCommitmentHead(store); err != nil || !ok || head.BlockHash != genesis || head.Root != root {
			t.Fatalf("head changed %v/%v", ok, err)
		}
		if mirror, ok, err := rawdb.ReadLatestDomainCommitmentRoot(store); err != nil || !ok || mirror != root {
			t.Fatalf("mirror changed %v/%v", ok, err)
		}
	}
	steps[1].Updates[0].BeforeKnown = false
	if _, err := ApplyMuHashCommitmentBatch(steps); err == nil {
		t.Fatal("accepted malformed step")
	}
	unchanged()
	steps[1].Updates[0].BeforeKnown = true
	steps[1].Identity.ParentHash = genesis
	if _, err := ApplyMuHashCommitmentBatch(steps); err == nil {
		t.Fatal("accepted disconnected step")
	}
	unchanged()
	steps[1].Identity.ParentHash = steps[0].Identity.BlockHash
	if store.writes != 0 {
		t.Fatal("wrote before finalization")
	}
	store.fail = true
	if _, err := ApplyMuHashCommitmentBatch(steps); err == nil {
		t.Fatal("lost write error")
	}
	unchanged()
	store.fail = false
	roots, err := ApplyMuHashCommitmentBatch(steps)
	if err != nil || len(roots) != 2 || store.writes != 2 {
		t.Fatalf("batch roots=%d writes=%d err=%v", len(roots), store.writes, err)
	}
	if result, err := VerifyMuHashCommitment(store); err != nil || !result.Match || result.ComputedRoot != roots[1] {
		t.Fatalf("verification=%+v/%v", result, err)
	}
}

func TestMuHashNonComparableBatchTarget(t *testing.T) {
	disk := rawdb.NewMemoryDatabase()
	defer disk.Close()
	db := nonComparableCommitmentDB{CommitmentDB: disk}
	seedGenesisCommitmentDB(t, db, common.Hash{1})
	s := BeginMuHashBatch(db, disk, nil)
	defer s.Close()
	if lookupMuHashBatchSession(db) != nil || lookupMuHashBatchSession(disk) != s {
		t.Fatal("unexpected registration")
	}
	steps := []MuHashBatchStep{
		{DB: db, Identity: CommitmentIdentity{BlockNum: 1, BlockHash: common.Hash{2}, ParentHash: common.Hash{1}}, Updates: []rawdb.StateCommitmentUpdate{{Key: makeTestAccountCommitmentKey(9), BeforeKnown: true, Value: []byte{3}}}},
		{DB: db, Identity: CommitmentIdentity{BlockNum: 2, BlockHash: common.Hash{3}, ParentHash: common.Hash{2}}},
	}
	if roots, err := ApplyMuHashCommitmentBatch(steps); err != nil || len(roots) != 2 {
		t.Fatalf("batch = %x/%v", roots, err)
	}
	if result, err := VerifyMuHashCommitment(db); err != nil || !result.Match {
		t.Fatalf("verification=%+v/%v", result, err)
	}
}
