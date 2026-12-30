package domains

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/common/muhash3072"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestMuHashUpdatesAndDeltasPreserveValidationOrder(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	bad := []byte("invalid physical key")
	if _, err := ApplyMuHashDeltas(db, []rawdb.StateCommitmentDelta{{Key: bad}}, CommitmentIdentity{}, common.Hash{}); !errors.Is(err, rawdb.ErrStateCommitmentHead) {
		t.Fatal("public Deltas did not check HEAD before delta", err)
	}
	if _, err := ApplyMuHashCommitment(db, []rawdb.StateCommitmentUpdate{{Key: bad}}, CommitmentIdentity{}); err == nil || !strings.Contains(err.Error(), "lacks pre-write") {
		t.Fatal("Updates did not reject unknown before before HEAD", err)
	}
	if _, err := ApplyMuHashCommitment(db, []rawdb.StateCommitmentUpdate{{Key: bad, BeforeKnown: true}}, CommitmentIdentity{}); err == nil || !strings.Contains(err.Error(), "invalid latest-domain") {
		t.Fatal("Updates did not validate physical key before HEAD", err)
	}
	if err := rawdb.InitializeStateCommitment(db); err != nil {
		t.Fatal(err)
	}
	key := rawdb.StateAccountLatestCommitmentKey(common.Address{0x41, 1})
	updates := []rawdb.StateCommitmentUpdate{{Key: key, BeforeKnown: true, Value: []byte("a")}, {Key: key, BeforeKnown: true, BeforeExists: true, Before: []byte("wrong"), Value: []byte("b")}}
	if _, err := ApplyMuHashCommitment(db, updates, CommitmentIdentity{}); err == nil || !strings.Contains(err.Error(), "intermediate") {
		t.Fatal("private owned path skipped continuity validation", err)
	}
}

func TestParallelMuHashFoldingMatchesSerialAndFullRebuild(t *testing.T) {
	for _, n := range []int{63, 64, 128, 341} {
		dbSerial := rawdb.NewMemoryDatabase()
		dbParallel := rawdb.NewMemoryDatabase()
		if err := rawdb.InitializeStateCommitment(dbSerial); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.InitializeStateCommitment(dbParallel); err != nil {
			t.Fatal(err)
		}
		var owner common.Address
		owner[0] = 0x41
		owner[20] = byte(n)
		updates := make([]rawdb.StateCommitmentUpdate, 0, n*2)
		for i := range n {
			var seed [9]byte
			binary.BigEndian.PutUint64(seed[:8], uint64(i))
			slot := sha256.Sum256(seed[:])
			seed[8] = 1
			v1 := sha256.Sum256(seed[:])
			seed[8] = 2
			v2 := sha256.Sum256(seed[:])
			key := rawdb.StateKVLatestCommitmentKey(owner, 1, kvdomains.ContractStorage, slot[:])
			enc1 := rawdb.EncodeStateKVLatestValue(v1[:])
			enc2 := rawdb.EncodeStateKVLatestValue(v2[:])
			// Include both insert-only, update, and delete-after-insert coalescing.
			updates = append(updates, rawdb.StateCommitmentUpdate{
				Key:         key,
				BeforeKnown: true,
				Value:       enc1,
			})
			if i%5 == 0 {
				updates = append(updates, rawdb.StateCommitmentUpdate{
					Key:          key,
					BeforeKnown:  true,
					BeforeExists: true,
					Before:       enc1,
					Delete:       true,
				})
			} else if i%2 == 0 {
				updates = append(updates, rawdb.StateCommitmentUpdate{
					Key:          key,
					BeforeKnown:  true,
					BeforeExists: true,
					Before:       enc1,
					Value:        enc2,
				})
			}
		}
		id := CommitmentIdentity{BlockNum: 1, BlockHash: common.Hash{1, byte(n)}}
		rootParallel, err := ApplyMuHashCommitment(dbParallel, updates, id)
		if err != nil {
			t.Fatalf("n=%d parallel ApplyMuHashCommitment: %v", n, err)
		}
		// Compare against strict serial fold over copied deltas.
		copiedDeltas, err := rawdb.StateCommitmentDeltasFromUpdates(updates)
		if err != nil {
			t.Fatal(err)
		}
		acc := muhash3072.NewAccumulator()
		if err := foldMuHashDeltaSlice(acc, copiedDeltas); err != nil {
			t.Fatal(err)
		}
		final, err := acc.Finalize()
		if err != nil {
			t.Fatal(err)
		}
		if rootParallel != common.Hash(final.Digest) {
			t.Fatalf("n=%d parallel root %x != serial root %x", n, rootParallel, final.Digest)
		}
		// Also verify full read-only scan of dbParallel matches HEAD + root.
		res, err := VerifyMuHashCommitment(dbParallel)
		if err != nil || !res.Match {
			t.Fatalf("n=%d VerifyMuHashCommitment mismatch: match=%v err=%v", n, res.Match, err)
		}
		dbSerial.Close()
		dbParallel.Close()
	}
}

func TestApplyMuHashCommitmentBatchAndPreMaterializedBorrowedParity(t *testing.T) {
	dbSingle := rawdb.NewMemoryDatabase()
	dbBatch := rawdb.NewMemoryDatabase()
	defer dbSingle.Close()
	defer dbBatch.Close()

	if err := rawdb.InitializeStateCommitment(dbSingle); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.InitializeStateCommitment(dbBatch); err != nil {
		t.Fatal(err)
	}

	b1Hash := common.Hash{1: 1}
	b2Hash := common.Hash{1: 2}
	b3Hash := common.Hash{1: 3}
	k1 := rawdb.StateAccountLatestCommitmentKey(common.Address{0x41, 0x10})
	k2 := rawdb.StateKVLatestCommitmentKey(common.Address{0x41, 0x20}, 1, kvdomains.ContractStorage, bytes.Repeat([]byte{0x07}, 32))
	k3 := rawdb.StateKVLatestCommitmentKey(common.Address{0x41, 0x05}, 1, kvdomains.ContractStorage, bytes.Repeat([]byte{0x09}, 32))
	k4 := rawdb.StateKVGenerationCommitmentKey(common.Address{0x41, 0x30})

	// Step 1: unsorted keys + repeated update on k1 + multiple domains to lock
	// exact key-sorted DeltaID & encoded HEAD parity against owned coalescing.
	u1 := []rawdb.StateCommitmentUpdate{
		{Key: k4, BeforeKnown: true, Value: rawdb.EncodeStateKVGenerationValue(1)},
		{Key: k1, BeforeKnown: true, Value: []byte("acc-tmp")},
		{Key: k3, BeforeKnown: true, Value: rawdb.EncodeStateKVLatestValue([]byte("s3"))},
		{Key: k1, BeforeKnown: true, BeforeExists: true, Before: []byte("acc-tmp"), Value: []byte("acc-1")},
	}
	// Step 2: non-empty pre-materialized step mixing update, delete, and a
	// completely cancelling pair so DeltaID covers surviving sorted deltas.
	u2 := []rawdb.StateCommitmentUpdate{
		{Key: k2, BeforeKnown: true, Value: rawdb.EncodeStateKVLatestValue([]byte("v"))},
		{Key: k2, BeforeKnown: true, BeforeExists: true, Before: rawdb.EncodeStateKVLatestValue([]byte("v")), Delete: true},
		{Key: k3, BeforeKnown: true, BeforeExists: true, Before: rawdb.EncodeStateKVLatestValue([]byte("s3")), Delete: true},
		{Key: k1, BeforeKnown: true, BeforeExists: true, Before: []byte("acc-1"), Value: []byte("acc-2")},
	}
	// Step 3 is empty updates.
	var u3 []rawdb.StateCommitmentUpdate

	// Independently compute expected sorted deltas & DeltaIDs via the owned
	// coalescer before running borrowed Apply/Batch paths.
	d1Owned, err := rawdb.StateCommitmentDeltasFromUpdates(u1)
	if err != nil {
		t.Fatal(err)
	}
	d2Owned, err := rawdb.StateCommitmentDeltasFromUpdates(u2)
	if err != nil {
		t.Fatal(err)
	}
	wantDeltaID1 := rawdb.StateCommitmentDeltaID(d1Owned)
	wantDeltaID2 := rawdb.StateCommitmentDeltaID(d2Owned)
	wantDeltaID3 := rawdb.StateCommitmentDeltaID(nil)

	// ApplyMuHashCommitmentPreMaterialized assumes the caller already persisted
	// the surviving post-images into the KV store before folding commitment.
	materializeStep2 := func(db interface {
		Put([]byte, []byte) error
		Delete([]byte) error
	}) {
		if err := db.Delete(k3); err != nil {
			t.Fatal(err)
		}
		if err := db.Put(k1, []byte("acc-2")); err != nil {
			t.Fatal(err)
		}
	}

	r1, err := ApplyMuHashCommitment(dbSingle, u1, CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1})
	if err != nil {
		t.Fatal(err)
	}
	h1, ok, err := rawdb.ReadStateCommitmentHead(dbSingle)
	if err != nil || !ok || h1.DeltaID != wantDeltaID1 {
		t.Fatalf("step 1 HEAD mismatch: ok=%v err=%v deltaID=%x want=%x", ok, err, h1.DeltaID, wantDeltaID1)
	}
	materializeStep2(dbSingle)
	r2, err := ApplyMuHashCommitmentPreMaterialized(dbSingle, u2, CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2})
	if err != nil {
		t.Fatal(err)
	}
	h2, ok, err := rawdb.ReadStateCommitmentHead(dbSingle)
	if err != nil || !ok || h2.DeltaID != wantDeltaID2 {
		t.Fatalf("step 2 HEAD mismatch: ok=%v err=%v deltaID=%x want=%x", ok, err, h2.DeltaID, wantDeltaID2)
	}
	r3, err := ApplyMuHashCommitmentPreMaterialized(dbSingle, u3, CommitmentIdentity{BlockNum: 3, BlockHash: b3Hash, ParentHash: b2Hash, TxNum: 3})
	if err != nil {
		t.Fatal(err)
	}
	h3, ok, err := rawdb.ReadStateCommitmentHead(dbSingle)
	if err != nil || !ok || h3.DeltaID != wantDeltaID3 {
		t.Fatalf("step 3 HEAD mismatch: ok=%v err=%v deltaID=%x want=%x", ok, err, h3.DeltaID, wantDeltaID3)
	}

	sess := BeginMuHashBatch(dbBatch)
	defer sess.Close()
	if _, err := ApplyMuHashCommitment(dbBatch, u1, CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1}); err != nil {
		t.Fatal(err)
	}
	materializeStep2(dbBatch)
	if _, err := ApplyMuHashCommitmentPreMaterialized(dbBatch, u2, CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyMuHashCommitmentPreMaterialized(dbBatch, u3, CommitmentIdentity{BlockNum: 3, BlockHash: b3Hash, ParentHash: b2Hash, TxNum: 3}); err != nil {
		t.Fatal(err)
	}
	roots, err := sess.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	if len(roots) != 3 || roots[0] != r1 || roots[1] != r2 || roots[2] != r3 {
		t.Fatalf("batch roots = %v, want [%x %x %x]", roots, r1, r2, r3)
	}
	hb, ok, err := rawdb.ReadStateCommitmentHead(dbBatch)
	if err != nil || !ok || hb.DeltaID != h3.DeltaID || hb.State != h3.State || hb.Root != h3.Root {
		t.Fatalf("batch final HEAD mismatch vs single-step HEAD")
	}
	res, err := VerifyMuHashCommitment(dbBatch)
	if err != nil || !res.Match {
		t.Fatalf("VerifyMuHashCommitment(dbBatch) = (%+v, %v)", res, err)
	}
}
