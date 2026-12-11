package domains

import (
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
