package txpool

import (
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

// P1-7: ReorgRePush un-blacklists transactions from dropped orphan blocks out of
// recentMinedA/B and re-admits them into the txpool, while keeping applied txs mined.
func TestWave1_ReorgRePushUnblacklistsAndReadmits(t *testing.T) {
	nowMs := time.Now().UnixMilli()
	makeTx := func(offsetMs int64) *types.Transaction {
		anyC, err := anypb.New(&contractpb.TransferContract{
			OwnerAddress: []byte{0x41, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20},
			ToAddress:    []byte{0x41, 2, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20},
			Amount:       100,
		})
		if err != nil {
			t.Fatal(err)
		}
		return types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  nowMs + offsetMs,
				Expiration: nowMs + offsetMs + 60_000,
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: anyC,
				}},
			},
		})
	}

	txDroppedOnly := makeTx(1000)
	txInBoth := makeTx(2000)
	droppedBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 5, Timestamp: nowMs}},
		Transactions: []*corepb.Transaction{txDroppedOnly.Proto(), txInBoth.Proto()},
	})
	appliedBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 5, Timestamp: nowMs}},
		Transactions: []*corepb.Transaction{txInBoth.Proto()},
	})

	pool := New()
	pool.OnBlock(droppedBlock)
	// Confirm both are initially blacklisted as recently mined.
	if err := pool.Add(txDroppedOnly); err != ErrAlreadyKnown {
		t.Fatalf("expected ErrAlreadyKnown before reorg, got %v", err)
	}

	reAdmitted := pool.ReorgRePush([]*types.Block{droppedBlock}, []*types.Block{appliedBlock}, nil)
	if reAdmitted != 1 {
		t.Fatalf("ReorgRePush reAdmitted = %d, want 1", reAdmitted)
	}
	if pool.Get(txDroppedOnly.Hash()) == nil {
		t.Fatal("txDroppedOnly not re-admitted into pool after ReorgRePush")
	}
	if pool.Get(txInBoth.Hash()) != nil {
		t.Fatal("txInBoth should not be in pool because it is included in appliedBlock")
	}
	if err := pool.Add(txInBoth); err != ErrAlreadyKnown {
		t.Fatalf("expected txInBoth to remain mined, got %v", err)
	}
}
