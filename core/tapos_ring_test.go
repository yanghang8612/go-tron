package core

import (
	"encoding/binary"
	"errors"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

type countingTaposKVStore struct {
	*blockbuffer.Buffer
	reads     int
	injectErr error
}

func (c *countingTaposKVStore) GetNoCopyCachedKeyParts(first, second []byte) ([]byte, error) {
	c.reads++
	if c.injectErr != nil {
		return nil, c.injectErr
	}
	return c.Buffer.GetNoCopyCachedKeyParts(first, second)
}

func makeTaposTx(blockNum uint64, blockHash tcommon.Hash) *types.Transaction {
	var refBytes [2]byte
	binary.BigEndian.PutUint16(refBytes[:], uint16(blockNum&0xFFFF))
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			RefBlockBytes: refBytes[:],
			RefBlockHash:  append([]byte(nil), blockHash[8:16]...),
		},
	})
}

func TestVMTaposRingFastPathContiguityAndInvalidation(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	defer base.Close()
	buf := blockbuffer.New(base)
	h10 := tcommon.Hash{8: 0x10, 9: 0x10, 15: 0x10}
	h11 := tcommon.Hash{8: 0x11, 9: 0x11, 15: 0x11}
	h12 := tcommon.Hash{8: 0x12, 9: 0x12, 15: 0x12}
	hFork11 := tcommon.Hash{8: 0xF1, 9: 0xF1, 15: 0xF1}

	if err := rawdb.WriteTaposRef(base, 10, h10); err != nil {
		t.Fatal(err)
	}
	counting := &countingTaposKVStore{Buffer: buf}
	ring := &vmTaposRing{}
	store := vmKVStore{BufferedKVStore: counting, taposRing: ring}

	// Block 11 starts with cold ring -> misses once to backing store, then hits in O(1).
	ring.prepareBlock(11, h10)
	tx10 := makeTaposTx(10, h10)
	if err := ValidateTAPOS(tx10, store); err != nil {
		t.Fatalf("first validate block 10: %v", err)
	}
	if counting.reads != 1 {
		t.Fatalf("expected 1 backing read on cold slot, got %d", counting.reads)
	}
	if err := ValidateTAPOS(tx10, store); err != nil {
		t.Fatalf("second validate block 10: %v", err)
	}
	if counting.reads != 1 {
		t.Fatalf("expected cached hit with 0 additional backing reads, got %d", counting.reads)
	}

	// Missing slot caches negative lookup cleanly.
	txMissing := makeTaposTx(999, h10)
	if err := ValidateTAPOS(txMissing, store); !errors.Is(err, ErrTaposUnknownRef) {
		t.Fatalf("expected ErrTaposUnknownRef, got %v", err)
	}
	if counting.reads != 2 {
		t.Fatalf("expected 2 backing reads after missing slot, got %d", counting.reads)
	}
	if err := ValidateTAPOS(txMissing, store); !errors.Is(err, ErrTaposUnknownRef) {
		t.Fatalf("expected cached ErrTaposUnknownRef, got %v", err)
	}
	if counting.reads != 2 {
		t.Fatalf("expected negative cache hit with 0 extra reads, got %d", counting.reads)
	}

	// Transient non-NotFound I/O error must NOT poison the ring cache.
	counting.injectErr = errors.New("transient disk error")
	txTransient := makeTaposTx(500, h10)
	if err := ValidateTAPOS(txTransient, store); !errors.Is(err, ErrTaposUnknownRef) {
		t.Fatalf("expected ErrTaposUnknownRef under transient error, got %v", err)
	}
	counting.injectErr = nil
	if err := rawdb.WriteTaposRef(base, 500, h12); err != nil {
		t.Fatal(err)
	}
	if err := ValidateTAPOS(makeTaposTx(500, h12), store); err != nil {
		t.Fatalf("slot 500 was poisoned by transient error: %v", err)
	}

	// Contiguous advance block 11 -> 12 retains slot 10 AND serves slot 11 with 0 backing reads.
	ring.markApplied(11, h11)
	ring.prepareBlock(12, h11)
	readsBefore12 := counting.reads
	if err := ValidateTAPOS(tx10, store); err != nil {
		t.Fatalf("contiguous block 12 slot 10 failed: %v", err)
	}
	if err := ValidateTAPOS(makeTaposTx(11, h11), store); err != nil {
		t.Fatalf("contiguous block 12 slot 11 failed: %v", err)
	}
	if counting.reads != readsBefore12 {
		t.Fatalf("contiguous advance triggered %d unexpected backing reads", counting.reads-readsBefore12)
	}

	// Fork discontinuity (wrong parentHash) must invalidate the ring in O(1).
	if err := rawdb.WriteTaposRef(base, 11, hFork11); err != nil {
		t.Fatal(err)
	}
	ring.prepareBlock(12, hFork11)
	if err := ValidateTAPOS(makeTaposTx(11, h11), store); !errors.Is(err, ErrTaposHashMismatch) {
		t.Fatalf("fork did not invalidate old slot 11 hash: %v", err)
	}
	if err := ValidateTAPOS(makeTaposTx(11, hFork11), store); err != nil {
		t.Fatalf("fork did not load new slot 11 hash: %v", err)
	}

	// Unprepared markApplied at a non-matching height must reset stale slots from
	// earlier heights rather than retaining them under the new generation.
	ring.markApplied(65546, h12) // unprepared jump from block 12 -> must reset!
	ring.prepareBlock(65547, h12)
	if _, _, hit := ring.lookup(11); hit {
		t.Fatal("unprepared markApplied leaked stale slot 11 from earlier height")
	}
	if err := ValidateTAPOS(makeTaposTx(10, h10), store); !errors.Is(err, ErrTaposHashMismatch) {
		t.Fatalf("wraparound slot 10 retained old hash: %v", err)
	}
	if err := ValidateTAPOS(makeTaposTx(65546, h12), store); err != nil {
		t.Fatalf("wraparound slot 10 failed new hash: %v", err)
	}

	// Ring wraparound on a properly prepared block 65546 overwrites slot 10 cleanly.
	ring.prepareBlock(65546, h11)
	ring.markApplied(65546, h12)
	ring.prepareBlock(65547, h12)
	if err := ValidateTAPOS(makeTaposTx(65546, h12), store); err != nil {
		t.Fatalf("prepared wraparound slot 10 failed: %v", err)
	}
}
