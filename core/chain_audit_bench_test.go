package core

import (
	"context"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

func buildTransferBatchFixture(tb testing.TB, txCount int, multiTxSenders int) (*state.StateDB, *state.DynamicProperties, *types.Block, tcommon.Address) {
	tb.Helper()
	db := ethrawdb.NewMemoryDatabase()
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(db))
	if err != nil {
		tb.Fatal(err)
	}
	dp := state.NewDynamicProperties()
	dp.SetLatestBlockHeaderTimestamp(3_000)
	dp.SetLatestBlockHeaderNumber(0)
	dp.Set("free_net_limit", 1_000_000_000)
	dp.Set("total_net_limit", 43_200_000_000)
	dp.Set("total_net_weight", 1_000_000)
	dp.Set("transaction_fee", 1000)
	dp.Set("create_account_fee", 100_000)
	dp.Set("next_maintenance_time", 1<<62-1)
	sdb.SetDynamicProperties(dp)

	witness := testProcessorAddr(1)
	sdb.CreateAccount(witness, corepb.AccountType_Normal)
	sdb.AddBalance(witness, 1_000_000_000)

	makeAddr := func(idx int) tcommon.Address {
		var a tcommon.Address
		a[0] = 0x41
		a[18] = byte(idx >> 16)
		a[19] = byte(idx >> 8)
		a[20] = byte(idx)
		return a
	}

	txProtos := make([]*corepb.Transaction, txCount)
	receiver := makeAddr(0x7f0000)
	sdb.CreateAccount(receiver, corepb.AccountType_Normal)
	sdb.AddBalance(receiver, 1_000_000)

	for i := 0; i < txCount; i++ {
		senderIdx := i + 10
		if multiTxSenders > 0 && i < multiTxSenders*3 {
			// Group first multiTxSenders*3 txs into 3-tx chains per sender.
			senderIdx = 10 + (i / 3)
		}
		sender := makeAddr(senderIdx)
		if sdb.GetAccount(sender) == nil {
			sdb.CreateAccount(sender, corepb.AccountType_Normal)
			sdb.AddBalance(sender, 1_000_000_000)
		}
		tc := &contractpb.TransferContract{
			OwnerAddress: sender.Bytes(),
			ToAddress:    receiver.Bytes(),
			Amount:       100 + int64(i),
		}
		param, err := anypb.New(tc)
		if err != nil {
			tb.Fatal(err)
		}
		txProtos[i] = &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  int64(3_000 + i),
				Expiration: int64(60_000 + i),
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: param,
				}},
			},
		}
	}

	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      6_000,
				WitnessAddress: witness.Bytes(),
			},
		},
		Transactions: txProtos,
	})
	return sdb, dp, blk, witness
}

// TestSenderChainPreexecutionSingletonAndMultiTxParity verifies CHAIN-11:
// preexecuteSenderChainsWithRetryState with lazy map-only version resets
// produces identical read-version annotations and execution results for both
// singleton and multi-tx sender chains.
func TestSenderChainPreexecutionSingletonAndMultiTxParity(t *testing.T) {
	sdb, dp, blk, witness := buildTransferBatchFixture(t, 64, 8) // 8x3-tx chains + 40 singleton chains
	db := ethrawdb.NewMemoryDatabase()
	txs := blk.Transactions()
	chains := transferSenderChains(txs)
	if len(chains) != 48 {
		t.Fatalf("expected 48 chains (8 multi-tx + 40 singletons), got %d", len(chains))
	}

	shadow := &discardShadowBlock{base: sdb, sampled: false}
	cfg := discardShadowRunConfig{
		block:            blk,
		db:               db,
		validateEnvelope: false,
		activeWitnesses:  []tcommon.Address{witness},
		genesisTimestamp: 0,
		genesisHash:      params.MainnetGenesisHash,
		transactions:     txs,
	}
	pre := shadow.preexecuteSenderChainsWithRetryState(cfg, chains, preexecutedTransferReady, false, false)
	if pre == nil {
		t.Fatal("preexecuteSenderChainsWithRetryState returned nil")
	}

	// Verify every transaction succeeded and multi-tx chain followers carry expected sender-chain read versions.
	multiFollowerAnnotated := 0
	for i := range txs {
		resIdx := pre.resultByTx[i]
		if resIdx < 0 || resIdx >= len(pre.results) {
			t.Fatalf("missing preexecution result for tx %d", i)
		}
		res := &pre.results[resIdx]
		if res.err != nil {
			t.Fatalf("tx %d preexecution error: %v", i, res.err)
		}
		if res.senderVersioned {
			hasAnnotated := false
			for _, r := range res.reads.Reads {
				if r.HasExpectedWriter && r.ExpectedWriter == res.senderPredecessor {
					hasAnnotated = true
					break
				}
			}
			if !hasAnnotated {
				t.Fatalf("multi-tx chain follower tx %d (pred %d) missing ExpectedWriter annotation", i, res.senderPredecessor)
			}
			multiFollowerAnnotated++
		} else {
			// Singleton or chain-head txs must have zero intra-chain ExpectedWriter annotations.
			for _, r := range res.reads.Reads {
				if r.HasExpectedWriter {
					t.Fatalf("chain head / singleton tx %d unexpectedly had ExpectedWriter=%d", i, r.ExpectedWriter)
				}
			}
		}
	}
	if multiFollowerAnnotated != 16 {
		t.Fatalf("annotated multi-tx followers = %d, want 16", multiFollowerAnnotated)
	}
	_ = dp
}

func BenchmarkPreexecuteSenderChains_1000Tx(b *testing.B) {
	// 800 singleton chains + 66x3-tx chains (~1000 txs total).
	sdb, _, blk, witness := buildTransferBatchFixture(b, 998, 66)
	db := ethrawdb.NewMemoryDatabase()
	txs := blk.Transactions()
	chains := transferSenderChains(txs)
	cfg := discardShadowRunConfig{
		block:            blk,
		db:               db,
		validateEnvelope: false,
		activeWitnesses:  []tcommon.Address{witness},
		genesisTimestamp: 0,
		genesisHash:      params.MainnetGenesisHash,
		transactions:     txs,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		baseCopy, err := sdb.Copy()
		if err != nil {
			b.Fatal(err)
		}
		baseCopy.SetDynamicProperties(sdb.DynamicProperties().Copy())
		shadow := &discardShadowBlock{base: baseCopy, sampled: false}
		pre := shadow.preexecuteSenderChainsWithRetryState(cfg, chains, preexecutedTransferReady, false, false)
		if pre == nil || len(pre.results) != len(txs) {
			b.Fatal("unexpected preexecution result")
		}
	}
}

// TestProcessBlockTracedFromContext_SingleTxWindowParity verifies CHAIN-16:
// single-tx AsOf tracing via ProcessBlockTracedFromContext works identically
// at txIndex=0, middle, and last tx in a multi-tx block while preserving the
// exact backwards-compatible return slice contract (len == txIndex+1, infos[txIndex] populated).
func TestProcessBlockTracedFromContext_SingleTxWindowParity(t *testing.T) {
	sdb, dp, blk, witness := buildTransferBatchFixture(t, 20, 0)
	db := ethrawdb.NewMemoryDatabase()

	// Canonical full-block execution reference.
	refState, err := sdb.Copy()
	if err != nil {
		t.Fatal(err)
	}
	refDP := dp.Copy()
	refInfos, err := ProcessBlock(refState, refDP, blk, db, []tcommon.Address{witness}, 0, false)
	if err != nil {
		t.Fatalf("ProcessBlock ref: %v", err)
	}

	for _, targetIdx := range []int{0, 10, 19} {
		// Build pre-state at targetIdx (execute 0..targetIdx-1 cleanly first).
		preState, err := sdb.Copy()
		if err != nil {
			t.Fatal(err)
		}
		preDP := dp.Copy()
		if targetIdx > 0 {
			if _, err := ProcessBlockTracedContext(context.Background(), preState, preDP, blk, db,
				[]tcommon.Address{witness}, 0, -1, false, forks.NewVersionPassCache(), targetIdx-1, nil); err != nil {
				t.Fatalf("prefix replay to %d: %v", targetIdx-1, err)
			}
		}
		gotInfos, err := ProcessBlockTracedFromContext(context.Background(), preState, preDP, blk, db,
			[]tcommon.Address{witness}, 0, -1, false, forks.NewVersionPassCache(), targetIdx, targetIdx, nil)
		if err != nil {
			t.Fatalf("ProcessBlockTracedFromContext(%d): %v", targetIdx, err)
		}
		if len(gotInfos) != targetIdx+1 {
			t.Fatalf("txIndex=%d: len(gotInfos) = %d, want %d", targetIdx, len(gotInfos), targetIdx+1)
		}
		if gotInfos[targetIdx] == nil {
			t.Fatalf("txIndex=%d: gotInfos[%d] is nil", targetIdx, targetIdx)
		}
		if gotInfos[targetIdx].GetReceipt().GetResult() != refInfos[targetIdx].GetReceipt().GetResult() ||
			gotInfos[targetIdx].GetReceipt().GetNetUsage() != refInfos[targetIdx].GetReceipt().GetNetUsage() {
			t.Fatalf("txIndex=%d: receipt mismatch got=%+v want=%+v", targetIdx, gotInfos[targetIdx].GetReceipt(), refInfos[targetIdx].GetReceipt())
		}
		for j := 0; j < targetIdx; j++ {
			if gotInfos[j] != nil {
				t.Fatalf("txIndex=%d: unexpected non-nil entry at earlier index %d", targetIdx, j)
			}
		}
	}
}

func BenchmarkProcessBlockTracedFromContext_500Tx(b *testing.B) {
	sdb, dp, blk, witness := buildTransferBatchFixture(b, 500, 0)
	db := ethrawdb.NewMemoryDatabase()
	witnesses := []tcommon.Address{witness}

	for _, tc := range []struct {
		name    string
		txIndex int
	}{
		{"FirstTx_0", 0},
		{"MiddleTx_250", 250},
		{"LastTx_499", 499},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				snap := sdb.Snapshot()
				dpSnap := dp.Snapshot()
				infos, err := ProcessBlockTracedFromContext(context.Background(), sdb, dp, blk, db,
					witnesses, 0, -1, false, forks.NewVersionPassCache(), tc.txIndex, tc.txIndex, nil)
				if err != nil || len(infos) <= tc.txIndex || infos[tc.txIndex] == nil {
					b.Fatalf("ProcessBlockTracedFromContext failed: err=%v len=%d", err, len(infos))
				}
				sdb.RevertToSnapshot(snap)
				dp.RevertToSnapshot(dpSnap)
			}
		})
	}
}
