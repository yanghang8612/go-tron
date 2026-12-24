package core

import (
	"bytes"
	"context"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"google.golang.org/protobuf/proto"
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

type captureStartSpyTracer struct {
	startCalls int
	from       tcommon.Address
	to         tcommon.Address
	input      []byte
}

func (s *captureStartSpyTracer) CaptureStart(from, to tcommon.Address, _ bool, input []byte, _ uint64, _ int64) {
	s.startCalls++
	s.from = from
	s.to = to
	s.input = append([]byte(nil), input...)
}
func (*captureStartSpyTracer) CaptureEnd([]byte, uint64, error) {}
func (*captureStartSpyTracer) CaptureEnter(vm.OpCode, tcommon.Address, tcommon.Address, []byte, uint64, int64) {
}
func (*captureStartSpyTracer) CaptureExit([]byte, uint64, error) {}
func (*captureStartSpyTracer) CaptureState(uint64, vm.OpCode, uint64, uint64, *vm.ScopeContext, []byte, int, error) {
}
func (*captureStartSpyTracer) CaptureFault(uint64, vm.OpCode, uint64, uint64, *vm.ScopeContext, int, error) {
}

// TestProcessBlockTracedFromContext_SingleTxWindowParity verifies CHAIN-16:
// single-tx and partial-window AsOf tracing via ProcessBlockTracedFromContext
// executes the exact requested transaction (verified via spy vm.Tracer calldata,
// TransactionInfo.Id, and full proto.Equal against canonical ProcessBlock) while
// preserving the backwards-compatible return slice contract (len == traceTxIndex+1).
func TestProcessBlockTracedFromContext_SingleTxWindowParity(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(db))
	if err != nil {
		t.Fatal(err)
	}
	dp := state.NewDynamicProperties()
	dp.SetLatestBlockHeaderTimestamp(3_000)
	dp.SetLatestBlockHeaderNumber(0)
	dp.Set("free_net_limit", 1_000_000_000)
	dp.Set("total_net_limit", 43_200_000_000)
	dp.Set("total_net_weight", 1_000_000)
	dp.Set("transaction_fee", 1000)
	dp.Set("create_account_fee", 100_000)
	dp.Set("energy_fee", 100)
	dp.Set("total_energy_current_limit", 90_000_000_000)
	dp.Set("total_energy_limit", 90_000_000_000)
	dp.Set("allow_creation_of_contracts", 1)
	dp.Set("allow_tvm_constantinople", 1)
	dp.Set("allow_tvm_solidity059", 1)
	dp.Set("next_maintenance_time", 1<<62-1)
	sdb.SetDynamicProperties(dp)

	witness := testProcessorAddr(1)
	sdb.CreateAccount(witness, corepb.AccountType_Normal)
	sdb.AddBalance(witness, 1_000_000_000)

	// Deploy a simple contract (PUSH1 0x00 CALLDATALOAD PUSH1 0x00 MSTORE PUSH1 0x20 PUSH1 0x00 RETURN)
	// that echoes its 32-byte calldata as ContractResult so every tx produces a unique TransactionInfo!
	contractAddr := testProcessorAddr(0xCC)
	sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
	code := []byte{0x60, 0x00, 0x35, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3}
	sdb.SetCode(contractAddr, code)
	sdb.SetContract(contractAddr, &contractpb.SmartContract{
		OriginAddress:              witness.Bytes(),
		ContractAddress:            contractAddr.Bytes(),
		Bytecode:                   code,
		ConsumeUserResourcePercent: 100,
	})

	const txCount = 20
	txProtos := make([]*corepb.Transaction, txCount)
	senders := make([]tcommon.Address, txCount)
	calldatas := make([][]byte, txCount)
	for i := 0; i < txCount; i++ {
		sender := testProcessorAddr(byte(20 + i))
		senders[i] = sender
		sdb.CreateAccount(sender, corepb.AccountType_Normal)
		sdb.AddBalance(sender, 1_000_000_000)
		data := make([]byte, 32)
		data[31] = byte(i + 1)
		calldatas[i] = data
		param, err := anypb.New(&contractpb.TriggerSmartContract{
			OwnerAddress:    sender.Bytes(),
			ContractAddress: contractAddr.Bytes(),
			Data:            data,
		})
		if err != nil {
			t.Fatal(err)
		}
		txProtos[i] = &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  int64(3_000 + i),
				Expiration: int64(60_000 + i),
				FeeLimit:   100_000_000,
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TriggerSmartContract,
					Parameter: param,
				}},
			},
			Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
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
	if len(refInfos) != txCount {
		t.Fatalf("refInfos len = %d, want %d", len(refInfos), txCount)
	}

	blockTxs := blk.Transactions()
	windows := []struct {
		startIdx  int
		targetIdx int
	}{
		{0, 0},
		{10, 10},
		{19, 19},
		{5, 12}, // multi-tx AsOf window
	}
	for _, w := range windows {
		preState, err := sdb.Copy()
		if err != nil {
			t.Fatal(err)
		}
		preDP := dp.Copy()
		if w.startIdx > 0 {
			if _, err := ProcessBlockTracedContext(context.Background(), preState, preDP, blk, db,
				[]tcommon.Address{witness}, 0, -1, false, forks.NewVersionPassCache(), w.startIdx-1, nil); err != nil {
				t.Fatalf("prefix replay to %d: %v", w.startIdx-1, err)
			}
		}
		spy := &captureStartSpyTracer{}
		gotInfos, err := ProcessBlockTracedFromContext(context.Background(), preState, preDP, blk, db,
			[]tcommon.Address{witness}, 0, -1, false, forks.NewVersionPassCache(), w.startIdx, w.targetIdx, spy)
		if err != nil {
			t.Fatalf("ProcessBlockTracedFromContext(%d..%d): %v", w.startIdx, w.targetIdx, err)
		}
		if len(gotInfos) != w.targetIdx+1 {
			t.Fatalf("window [%d..%d]: len(gotInfos) = %d, want %d", w.startIdx, w.targetIdx, len(gotInfos), w.targetIdx+1)
		}
		// Tracer MUST have executed ONLY on the original targetIdx transaction!
		if spy.startCalls != 1 {
			t.Fatalf("window [%d..%d]: spy.startCalls = %d, want 1", w.startIdx, w.targetIdx, spy.startCalls)
		}
		if spy.from != senders[w.targetIdx] || spy.to != contractAddr || !bytes.Equal(spy.input, calldatas[w.targetIdx]) {
			t.Fatalf("window [%d..%d]: tracer observed wrong tx: from=%x to=%x input=%x; want from=%x to=%x input=%x",
				w.startIdx, w.targetIdx, spy.from, spy.to, spy.input, senders[w.targetIdx], contractAddr, calldatas[w.targetIdx])
		}
		for j := 0; j < w.startIdx; j++ {
			if gotInfos[j] != nil {
				t.Fatalf("window [%d..%d]: unexpected non-nil entry at earlier index %d", w.startIdx, w.targetIdx, j)
			}
		}
		for j := w.startIdx; j <= w.targetIdx; j++ {
			if gotInfos[j] == nil {
				t.Fatalf("window [%d..%d]: gotInfos[%d] is nil", w.startIdx, w.targetIdx, j)
			}
			wantHash := blockTxs[j].Hash()
			if !bytes.Equal(gotInfos[j].GetId(), wantHash.Bytes()) {
				t.Fatalf("window [%d..%d]: gotInfos[%d].Id = %x, want tx hash %x", w.startIdx, w.targetIdx, j, gotInfos[j].GetId(), wantHash)
			}
			if !proto.Equal(gotInfos[j], refInfos[j]) {
				t.Fatalf("window [%d..%d]: gotInfos[%d] != refInfos[%d]:\ngot:  %v\nwant: %v", w.startIdx, w.targetIdx, j, j, gotInfos[j], refInfos[j])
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
