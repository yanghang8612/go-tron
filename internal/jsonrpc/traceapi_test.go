package jsonrpc_test

import (
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/internal/rpc"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm/tracers"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func traceServer(t *testing.T, be jsonrpc.Backend) *httptest.Server {
	t.Helper()
	srv := rpc.NewServer()
	if err := srv.RegisterName("trace", jsonrpc.NewTraceAPI(be)); err != nil {
		t.Fatalf("RegisterName: %v", err)
	}
	t.Cleanup(srv.Stop)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return ts
}

func makeTestTransferTx(t *testing.T, from, to common.Address, amount int64) *types.Transaction {
	t.Helper()
	tc := &contractpb.TransferContract{
		OwnerAddress: from[:],
		ToAddress:    to[:],
		Amount:       amount,
	}
	rawVal, err := proto.Marshal(tc)
	if err != nil {
		t.Fatal(err)
	}
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type: corepb.Transaction_Contract_TransferContract,
				Parameter: &anypb.Any{
					TypeUrl: "type.googleapis.com/protocol.TransferContract",
					Value:   rawVal,
				},
			}},
		},
		Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
	})
}

func makeTestTriggerTx(t *testing.T, from, contractAddr common.Address) *types.Transaction {
	t.Helper()
	tc := &contractpb.TriggerSmartContract{
		OwnerAddress:    from[:],
		ContractAddress: contractAddr[:],
		Data:            []byte{0xde, 0xad, 0xbe, 0xef},
	}
	rawVal, err := proto.Marshal(tc)
	if err != nil {
		t.Fatal(err)
	}
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type: corepb.Transaction_Contract_TriggerSmartContract,
				Parameter: &anypb.Any{
					TypeUrl: "type.googleapis.com/protocol.TriggerSmartContract",
					Value:   rawVal,
				},
			}},
		},
		Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
	})
}

func TestTraceAPI_TransactionAndBlock(t *testing.T) {
	from := common.Address{0x41, 0x01}
	to := common.Address{0x41, 0x02}
	contractAddr := common.Address{0x41, 0x03}

	transferTx := makeTestTransferTx(t, from, to, 1_000_000)
	vmTx := makeTestTriggerTx(t, from, contractAddr)
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    42,
				Timestamp: 1700000000000,
			},
		},
		Transactions: []*corepb.Transaction{transferTx.Proto(), vmTx.Proto()},
	})

	vmFlatFrames := []tracers.FlatCallFrame{
		{
			Action: tracers.FlatCallAction{
				CallType: "call",
				From:     "0x" + from.Hex(),
				To:       "0x" + contractAddr.Hex(),
				Gas:      "0x2710",
				Input:    "0xdeadbeef",
				Value:    "0x0",
			},
			Result: &tracers.FlatCallResult{
				GasUsed: "0x100",
				Output:  "0x01",
			},
			Subtraces:    0,
			TraceAddress: []int{},
			Type:         "call",
		},
	}

	be := &stubBackend{
		blockNumber: 42,
		block:       blk,
		txBlock:     blk,
		tx:          vmTx.Proto(),
		txIndex:     1,
		traceResult: vmFlatFrames,
		traceBlockResult: []jsonrpc.BlockTraceResult{
			{TxHash: "0x" + transferTx.Hash().Hex(), Error: "flatCallTracer: 0 frames still open"},
			{TxHash: "0x" + vmTx.Hash().Hex(), Result: vmFlatFrames},
		},
	}
	ts := traceServer(t, be)

	// 1. trace_transaction on a VM tx stamps block + tx metadata.
	txHash := "0x" + vmTx.Hash().Hex()
	rawRes, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":1,"method":"trace_transaction","params":["`+txHash+`"]}`)
	if errObj != nil {
		t.Fatalf("trace_transaction(VM) error: %+v", errObj)
	}
	var txFrames []tracers.FlatCallFrame
	if err := json.Unmarshal(rawRes, &txFrames); err != nil {
		t.Fatalf("decode trace_transaction: %v", err)
	}
	if len(txFrames) != 1 {
		t.Fatalf("trace_transaction len = %d, want 1", len(txFrames))
	}
	if txFrames[0].BlockNumber == nil || *txFrames[0].BlockNumber != 42 {
		t.Fatalf("blockNumber = %v, want 42", txFrames[0].BlockNumber)
	}
	if txFrames[0].TransactionPosition == nil || *txFrames[0].TransactionPosition != 1 {
		t.Fatalf("transactionPosition = %v, want 1", txFrames[0].TransactionPosition)
	}
	if txFrames[0].TransactionHash == nil || *txFrames[0].TransactionHash != txHash {
		t.Fatalf("transactionHash = %v, want %s", txFrames[0].TransactionHash, txHash)
	}
	if be.gotTraceCfg == nil || be.gotTraceCfg.Tracer == nil || *be.gotTraceCfg.Tracer != "flatCallTracer" {
		t.Fatalf("expected flatCallTracer config, got %+v", be.gotTraceCfg)
	}

	// 2. trace_transaction on native TransferContract synthesizes a call trace.
	be.tx = transferTx.Proto()
	be.txIndex = 0
	transferHash := "0x" + transferTx.Hash().Hex()
	rawRes, errObj = postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":2,"method":"trace_transaction","params":["`+transferHash+`"]}`)
	if errObj != nil {
		t.Fatalf("trace_transaction(Transfer) error: %+v", errObj)
	}
	var transferFrames []tracers.FlatCallFrame
	if err := json.Unmarshal(rawRes, &transferFrames); err != nil {
		t.Fatalf("decode native transfer trace: %v", err)
	}
	if len(transferFrames) != 1 || transferFrames[0].Action.Value != "0xf4240" || transferFrames[0].Action.CallType != "call" {
		t.Fatalf("unexpected native transfer frame: %+v", transferFrames)
	}

	// 3. trace_block merges native TransferContract + VM traces in order.
	rawRes, errObj = postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":3,"method":"trace_block","params":["0x2a"]}`)
	if errObj != nil {
		t.Fatalf("trace_block error: %+v", errObj)
	}
	var blkFrames []tracers.FlatCallFrame
	if err := json.Unmarshal(rawRes, &blkFrames); err != nil {
		t.Fatalf("decode trace_block: %v", err)
	}
	if len(blkFrames) != 2 {
		t.Fatalf("trace_block len = %d, want 2 (1 native transfer + 1 VM)", len(blkFrames))
	}
	if *blkFrames[0].TransactionPosition != 0 || *blkFrames[1].TransactionPosition != 1 {
		t.Fatalf("unexpected tx positions: %d, %d", *blkFrames[0].TransactionPosition, *blkFrames[1].TransactionPosition)
	}
	if blkFrames[0].Action.Value != "0xf4240" || blkFrames[1].Result.Output != "0x01" {
		t.Fatalf("unexpected merged block frames: %+v", blkFrames)
	}

	// 4. trace_transaction for unknown tx returns null.
	be.tx = nil
	rawRes, errObj = postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":4,"method":"trace_transaction","params":["0x`+common.Hash{0x99}.Hex()+`"]}`)
	if errObj != nil {
		t.Fatalf("trace_transaction(missing) error: %+v", errObj)
	}
	if string(rawRes) != "null" {
		t.Fatalf("trace_transaction(missing) = %s, want null", rawRes)
	}
}

func TestTraceAPI_CallAndValidation(t *testing.T) {
	be := &stubBackend{
		traceResult: []tracers.FlatCallFrame{
			{
				Action:       tracers.FlatCallAction{CallType: "call", Input: "0xabcd"},
				Result:       &tracers.FlatCallResult{GasUsed: "0x52", Output: "0x1234"},
				TraceAddress: []int{},
				Type:         "call",
			},
		},
	}
	ts := traceServer(t, be)

	body := `{"jsonrpc":"2.0","id":1,"method":"trace_call","params":[` +
		`{"to":"` + debugTestAddr + `","data":"0xabcd"},["trace"],"latest"]}`
	rawRes, errObj := postRPC(t, ts.URL, body)
	if errObj != nil {
		t.Fatalf("trace_call error: %+v", errObj)
	}
	var callRes jsonrpc.ParityTraceCallResult
	if err := json.Unmarshal(rawRes, &callRes); err != nil {
		t.Fatalf("decode trace_call: %v", err)
	}
	if callRes.Output != "0x1234" || len(callRes.Trace) != 1 {
		t.Fatalf("unexpected trace_call result: %+v", callRes)
	}

	// Unsupported trace type must fail clearly instead of returning silent null.
	badBody := `{"jsonrpc":"2.0","id":2,"method":"trace_call","params":[` +
		`{"to":"` + debugTestAddr + `"},["vmTrace"],"latest"]}`
	if _, errObj := postRPC(t, ts.URL, badBody); errObj == nil {
		t.Fatal("expected error for unsupported trace type vmTrace")
	}

	// Missing traceTypes must fail cleanly.
	emptyBody := `{"jsonrpc":"2.0","id":3,"method":"trace_call","params":[` +
		`{"to":"` + debugTestAddr + `"},[],"latest"]}`
	if _, errObj := postRPC(t, ts.URL, emptyBody); errObj == nil {
		t.Fatal("expected error for empty traceTypes")
	}
}
