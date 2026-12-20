package core

import (
	"encoding/binary"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func makeSyntheticPendingTxs(blockNum uint64, count int) []*types.Transaction {
	txs := make([]*types.Transaction, count)
	for i := 0; i < count; i++ {
		var data [16]byte
		binary.BigEndian.PutUint64(data[0:8], blockNum)
		binary.BigEndian.PutUint64(data[8:16], uint64(i))
		txs[i] = types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{Data: data[:]},
		})
	}
	return txs
}

func TestPendingTxIndexResetsMapsWhenDrainedAfterPeak(t *testing.T) {
	var idx pendingTxIndex
	// Push above pendingTxIndexResetEmptyPeakThreshold (4096).
	for b := uint64(1); b <= 50; b++ {
		idx.AddBlock(b, makeSyntheticPendingTxs(b, 100))
	}
	if idx.peakTxEntries != 5000 || len(idx.txBlock) != 5000 {
		t.Fatalf("before drain: peak=%d len=%d, want 5000/5000", idx.peakTxEntries, len(idx.txBlock))
	}
	genBefore := idx.PruneGeneration()
	idx.PruneUpTo(50)
	if idx.PruneGeneration() <= genBefore {
		t.Fatalf("PruneGeneration did not advance on drain")
	}
	if idx.txBlock != nil || idx.byBlock != nil || idx.blockOrder != nil || idx.peakTxEntries != 0 {
		t.Fatalf("expected nil maps and zero peak after draining past threshold: txNil=%v byNil=%v peak=%d",
			idx.txBlock == nil, idx.byBlock == nil, idx.peakTxEntries)
	}
	// Re-inserting after reset works identically.
	txs := makeSyntheticPendingTxs(51, 3)
	idx.AddBlock(51, txs)
	if !idx.HasBefore(txs[0].Hash(), 52) {
		t.Fatal("missing newly added tx after empty map reset")
	}
}

func TestPendingTxIndexShrinksMapsOnLargePartialPrune(t *testing.T) {
	var idx pendingTxIndex
	// Push above pendingTxIndexShrinkPeakThreshold (65536).
	var tailHashes []tcommon.Hash
	for b := uint64(1); b <= 70; b++ {
		txs := makeSyntheticPendingTxs(b, 1000)
		idx.AddBlock(b, txs)
		if b == 70 {
			for _, tx := range txs {
				tailHashes = append(tailHashes, tx.Hash())
			}
		}
	}
	if idx.peakTxEntries != 70000 {
		t.Fatalf("peak=%d, want 70000", idx.peakTxEntries)
	}
	// Prune 69 blocks leaving 1000 entries (< peak/4).
	idx.PruneUpTo(69)
	if idx.peakTxEntries != 1000 || len(idx.txBlock) != 1000 || len(idx.byBlock) != 1 {
		t.Fatalf("after partial shrink: peak=%d txLen=%d blockLen=%d, want 1000/1000/1",
			idx.peakTxEntries, len(idx.txBlock), len(idx.byBlock))
	}
	for _, h := range tailHashes {
		got, ok := idx.Lookup(h)
		if !ok || got != 70 {
			t.Fatalf("lost surviving tx %x after shrink: got=(%d,%v)", h, got, ok)
		}
	}
}
