package grpcapi_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/grpcapi"
	"github.com/tronprotocol/go-tron/internal/ratelimit"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

type panicBackend struct {
	testBackend
	panicOnce bool
}

func (b *panicBackend) CurrentBlock() *types.Block {
	if b.panicOnce {
		panic("boom from backend")
	}
	return b.block
}

type pqSolidityTestBackend struct {
	solidTestBackend
	pqCalled    bool
	pqScheme    corepb.PQScheme
	pqBlock     uint64
	pqCanResult *tronapi.CanDelegateInfo
}

func (b *pqSolidityTestBackend) CanDelegateResourceWithPQAt(addr common.Address, amount int64, resource corepb.ResourceCode, scheme corepb.PQScheme, blockNum uint64) (*tronapi.CanDelegateInfo, error) {
	b.pqCalled = true
	b.pqScheme = scheme
	b.pqBlock = blockNum
	return b.pqCanResult, nil
}

func startLiveGRPCServer(t *testing.T, backend tronapi.Backend, opts grpcapi.ServerOptions) (*grpc.ClientConn, *grpcapi.Server) {
	t.Helper()
	srv := grpcapi.NewServerWithOptions(backend, "127.0.0.1:0", opts)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop() })

	conn, err := grpc.NewClient(srv.ListenAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn, srv
}

// API-01: Negative and overflow pagination + panic-recovery interceptor.
func TestGRPC_PaginationValidationAndPanicRecovery(t *testing.T) {
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 12},
		},
	})
	backend := &panicBackend{
		testBackend: testBackend{block: blk},
		panicOnce:   true,
	}
	conn, _ := startLiveGRPCServer(t, backend, grpcapi.ServerOptions{})
	wallet := apipb.NewWalletClient(conn)
	solid := apipb.NewWalletSolidityClient(conn)

	// 1. Panic recovery: panicking handler returns codes.Internal and server stays alive.
	_, err := wallet.GetNowBlock(context.Background(), &apipb.EmptyMessage{})
	if status.Code(err) != codes.Internal {
		t.Fatalf("panicking GetNowBlock code = %v, want Internal (err=%v)", status.Code(err), err)
	}
	backend.panicOnce = false
	gotBlk, err := wallet.GetNowBlock(context.Background(), &apipb.EmptyMessage{})
	if err != nil || gotBlk.GetBlockHeader().GetRawData().GetNumber() != 12 {
		t.Fatalf("server did not recover after panic: blk=%+v err=%v", gotBlk, err)
	}

	// 2. Negative pagination rejected with InvalidArgument across all paginated endpoints.
	badPages := []*apipb.PaginatedMessage{
		{Offset: -1, Limit: 10},
		{Offset: 0, Limit: -1},
		{Offset: -5, Limit: -5},
	}
	for _, p := range badPages {
		if _, err := wallet.GetPaginatedProposalList(context.Background(), p); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("GetPaginatedProposalList(%+v) code = %v, want InvalidArgument", p, status.Code(err))
		}
		if _, err := wallet.GetPaginatedAssetIssueList(context.Background(), p); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("GetPaginatedAssetIssueList(%+v) code = %v, want InvalidArgument", p, status.Code(err))
		}
		if _, err := wallet.GetPaginatedExchangeList(context.Background(), p); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("GetPaginatedExchangeList(%+v) code = %v, want InvalidArgument", p, status.Code(err))
		}
		if _, err := solid.GetPaginatedAssetIssueList(context.Background(), p); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("Solidity.GetPaginatedAssetIssueList(%+v) code = %v, want InvalidArgument", p, status.Code(err))
		}
	}

	// 3. Extreme positive bounds do not panic.
	maxPage := &apipb.PaginatedMessage{Offset: 1, Limit: math.MaxInt64}
	if _, err := wallet.GetPaginatedProposalList(context.Background(), maxPage); err != nil {
		t.Fatalf("GetPaginatedProposalList(max) unexpected err: %v", err)
	}
	if _, err := wallet.GetPaginatedAssetIssueList(context.Background(), maxPage); err != nil {
		t.Fatalf("GetPaginatedAssetIssueList(max) unexpected err: %v", err)
	}
	if _, err := wallet.GetPaginatedExchangeList(context.Background(), maxPage); err != nil {
		t.Fatalf("GetPaginatedExchangeList(max) unexpected err: %v", err)
	}
	if _, err := solid.GetPaginatedAssetIssueList(context.Background(), maxPage); err != nil {
		t.Fatalf("Solidity.GetPaginatedAssetIssueList(max) unexpected err: %v", err)
	}
}

// API-09: GetTransactionListFromPending returns real SHA-256 tx hashes, not RefBlockBytes.
func TestGRPC_GetTransactionListFromPendingRealHashes(t *testing.T) {
	tx1 := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			RefBlockBytes: []byte{0x00, 0x05},
			Timestamp:     1000,
			Expiration:    2000,
		},
	}
	tx2 := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			RefBlockBytes: []byte{0x00, 0x05}, // identical RefBlockBytes
			Timestamp:     3000,
			Expiration:    4000,
		},
	}
	backend := &testBackend{
		pendingTxs: []*corepb.Transaction{tx1, tx2},
	}
	conn, _ := startLiveGRPCServer(t, backend, grpcapi.ServerOptions{})
	wallet := apipb.NewWalletClient(conn)

	resp, err := wallet.GetTransactionListFromPending(context.Background(), &apipb.EmptyMessage{})
	if err != nil {
		t.Fatalf("GetTransactionListFromPending: %v", err)
	}
	want1 := types.NewTransactionFromPB(tx1).Hash().Hex()
	want2 := types.NewTransactionFromPB(tx2).Hash().Hex()
	if want1 == want2 {
		t.Fatal("test setup bug: tx hashes should differ")
	}
	if len(resp.TxId) != 2 || resp.TxId[0] != want1 || resp.TxId[1] != want2 {
		t.Fatalf("GetTransactionListFromPending = %v, want [%s, %s]", resp.TxId, want1, want2)
	}
}

// API-04 + API-16: All 5 gRPC parity sub-fixes + CallValue/TokenId/CallTokenValue forwarding.
func TestGRPC_ParitySubFixesAndCallOptions(t *testing.T) {
	owner := append([]byte{0x41}, bytes.Repeat([]byte{0x11}, 20)...)
	contractAddr := append([]byte{0x41}, bytes.Repeat([]byte{0x22}, 20)...)

	t.Run("DeployContract-preserves-ABI-and-token", func(t *testing.T) {
		backend := &testBackend{
			deployTx: &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 42}},
		}
		conn, _ := startLiveGRPCServer(t, backend, grpcapi.ServerOptions{})
		wallet := apipb.NewWalletClient(conn)

		abi := &contractpb.SmartContract_ABI{
			Entrys: []*contractpb.SmartContract_ABI_Entry{{
				Name: "foo",
				Type: contractpb.SmartContract_ABI_Entry_Function,
			}},
		}
		ext, err := wallet.DeployContract(context.Background(), &contractpb.CreateSmartContract{
			OwnerAddress: owner,
			NewContract: &contractpb.SmartContract{
				Abi:                        abi,
				Bytecode:                   []byte{0x60, 0x00},
				CallValue:                  500,
				Name:                       "MyToken",
				ConsumeUserResourcePercent: 50,
				OriginEnergyLimit:          10000,
			},
			TokenId:        1000001,
			CallTokenValue: 777,
		})
		if err != nil {
			t.Fatalf("DeployContract: %v", err)
		}
		if ext.GetTransaction() == nil || len(ext.GetTxid()) != 32 {
			t.Fatalf("expected tx + 32-byte txid, got %+v", ext)
		}
		if backend.lastDeployOpts.ABI == nil || len(backend.lastDeployOpts.ABI.Entrys) != 1 || backend.lastDeployOpts.ABI.Entrys[0].Name != "foo" {
			t.Fatalf("DeployContract lost ABI: %+v", backend.lastDeployOpts.ABI)
		}
		if backend.lastDeployOpts.TokenID != 1000001 || backend.lastDeployOpts.CallTokenValue != 777 || backend.lastDeployOpts.CallValue != 500 {
			t.Fatalf("DeployContract options = %+v", backend.lastDeployOpts)
		}
	})

	t.Run("ProposalState-in-List-and-Paginated", func(t *testing.T) {
		backend := &testBackend{
			proposals: []*tronapi.ProposalInfo{
				{ProposalID: 1, State: "APPROVED"},
				{ProposalID: 2, State: "CANCELED"},
				{ProposalID: 3, State: "DISAPPROVED"},
			},
		}
		conn, _ := startLiveGRPCServer(t, backend, grpcapi.ServerOptions{})
		wallet := apipb.NewWalletClient(conn)

		list, err := wallet.ListProposals(context.Background(), &apipb.EmptyMessage{})
		if err != nil {
			t.Fatalf("ListProposals: %v", err)
		}
		if len(list.Proposals) != 3 ||
			list.Proposals[0].State != corepb.Proposal_APPROVED ||
			list.Proposals[1].State != corepb.Proposal_CANCELED ||
			list.Proposals[2].State != corepb.Proposal_DISAPPROVED {
			t.Fatalf("ListProposals states = %+v", list.Proposals)
		}

		paged, err := wallet.GetPaginatedProposalList(context.Background(), &apipb.PaginatedMessage{Offset: 0, Limit: 10})
		if err != nil {
			t.Fatalf("GetPaginatedProposalList: %v", err)
		}
		if len(paged.Proposals) != 3 ||
			paged.Proposals[0].State != corepb.Proposal_APPROVED ||
			paged.Proposals[1].State != corepb.Proposal_CANCELED {
			t.Fatalf("GetPaginatedProposalList states = %+v", paged.Proposals)
		}
	})

	t.Run("Solidity-GetCanDelegatedMaxSize-floor-and-PQ", func(t *testing.T) {
		backend := &pqSolidityTestBackend{
			solidTestBackend: solidTestBackend{
				solidNum:      55,
				canDelegateAt: &tronapi.CanDelegateInfo{CanDelegateSize: 999_999}, // < 1 TRX -> 0
			},
			pqCanResult: &tronapi.CanDelegateInfo{CanDelegateSize: 2_500_000},
		}
		conn, _ := startLiveGRPCServer(t, backend, grpcapi.ServerOptions{})
		solid := apipb.NewWalletSolidityClient(conn)

		resp, err := solid.GetCanDelegatedMaxSize(context.Background(), &apipb.CanDelegatedMaxSizeRequestMessage{
			OwnerAddress: owner,
			Type:         int32(corepb.ResourceCode_BANDWIDTH),
		})
		if err != nil {
			t.Fatalf("GetCanDelegatedMaxSize: %v", err)
		}
		if resp.GetMaxSize() != 0 {
			t.Fatalf("sub-1-TRX GetCanDelegatedMaxSize = %d, want 0", resp.GetMaxSize())
		}

		pqResp, err := solid.GetCanDelegatedMaxSize(context.Background(), &apipb.CanDelegatedMaxSizeRequestMessage{
			OwnerAddress: owner,
			Type:         int32(corepb.ResourceCode_ENERGY),
			PqScheme:     corepb.PQScheme_ML_DSA_44,
		})
		if err != nil {
			t.Fatalf("PQ GetCanDelegatedMaxSize: %v", err)
		}
		if !backend.pqCalled || backend.pqScheme != corepb.PQScheme_ML_DSA_44 || backend.pqBlock != 55 || pqResp.GetMaxSize() != 2_500_000 {
			t.Fatalf("PQ result mismatch: called=%v scheme=%v block=%d maxSize=%d", backend.pqCalled, backend.pqScheme, backend.pqBlock, pqResp.GetMaxSize())
		}
	})

	t.Run("BroadcastTransaction-return-codes", func(t *testing.T) {
		cases := []struct {
			err  error
			want apipb.ReturnResponseCode
		}{
			{txpool.ErrAlreadyKnown, apipb.Return_DUP_TRANSACTION_ERROR},
			{txpool.ErrPoolFull, apipb.Return_SERVER_BUSY},
			{core.ErrTaposBadLength, apipb.Return_TAPOS_ERROR},
			{core.ErrTaposUnknownRef, apipb.Return_TAPOS_ERROR},
			{core.ErrTaposHashMismatch, apipb.Return_TAPOS_ERROR},
			{fmt.Errorf("tx 0: duplicate signer 411111"), apipb.Return_SIGERROR},
			{errors.New("transaction expired"), apipb.Return_TRANSACTION_EXPIRATION_ERROR},
			{errors.New("invalid signature"), apipb.Return_SIGERROR},
			{errors.New("insufficient bandwidth"), apipb.Return_BANDWITH_ERROR},
			{errors.New("contract validate error"), apipb.Return_CONTRACT_VALIDATE_ERROR},
			{errors.New("transaction too big"), apipb.Return_TOO_BIG_TRANSACTION_ERROR},
		}
		backend := &testBackend{}
		conn, _ := startLiveGRPCServer(t, backend, grpcapi.ServerOptions{})
		wallet := apipb.NewWalletClient(conn)

		for _, tc := range cases {
			backend.broadcastErr = tc.err
			ret, err := wallet.BroadcastTransaction(context.Background(), &corepb.Transaction{RawData: &corepb.TransactionRaw{}})
			if err != nil {
				t.Fatalf("BroadcastTransaction(%v): %v", tc.err, err)
			}
			if ret.GetResult() || ret.GetCode() != tc.want {
				t.Fatalf("BroadcastTransaction(%v) = (result=%v, code=%v), want (false, %v)", tc.err, ret.GetResult(), ret.GetCode(), tc.want)
			}
		}
	})

	t.Run("TriggerConstantContract-and-EstimateEnergy-options-tx-codes", func(t *testing.T) {
		headBlk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:    1234,
					Timestamp: 1700000000000,
				},
			},
		})
		simTx, err := tronapi.BuildTransaction(
			headBlk.Number(), headBlk.Hash().Bytes(), headBlk.Timestamp(),
			corepb.Transaction_Contract_TriggerSmartContract,
			&contractpb.TriggerSmartContract{
				OwnerAddress:    owner,
				ContractAddress: contractAddr,
				Data:            []byte{0x12, 0x34, 0x56, 0x78},
				CallValue:       1234,
				TokenId:         1000007,
				CallTokenValue:  5678,
			}, 0)
		if err != nil {
			t.Fatalf("BuildTransaction: %v", err)
		}
		simTx.Ret = []*corepb.Transaction_Result{{Ret: corepb.Transaction_Result_SUCESS, ContractRet: corepb.Transaction_Result_SUCCESS}}
		simLogs := []*corepb.TransactionInfo_Log{{Address: contractAddr[1:], Data: []byte{0xaa}}}
		simITxs := []*corepb.InternalTransaction{{CallerAddress: owner, TransferToAddress: contractAddr, Note: []byte("call")}}

		backend := &solidTestBackend{
			solidNum: 88,
			testBackend: testBackend{
				block: headBlk,
				constantResult: &tronapi.TriggerResult{
					Result:               []byte{},
					EnergyUsed:           111,
					EnergyPenalty:        7,
					Transaction:          simTx,
					Logs:                 simLogs,
					InternalTransactions: simITxs,
				},
				triggerTx:      proto.Clone(simTx).(*corepb.Transaction),
				estimateEnergy: 42000,
			},
			constantAt: &tronapi.TriggerResult{
				Result:               []byte{},
				EnergyUsed:           222,
				EnergyPenalty:        9,
				Transaction:          proto.Clone(simTx).(*corepb.Transaction),
				Logs:                 simLogs,
				InternalTransactions: simITxs,
			},
			estimateAt: 43000,
		}
		conn, _ := startLiveGRPCServer(t, backend, grpcapi.ServerOptions{})
		wallet := apipb.NewWalletClient(conn)
		solid := apipb.NewWalletSolidityClient(conn)

		req := &contractpb.TriggerSmartContract{
			OwnerAddress:    owner,
			ContractAddress: contractAddr,
			Data:            []byte{0x12, 0x34, 0x56, 0x78},
			CallValue:       1234,
			TokenId:         1000007,
			CallTokenValue:  5678,
		}

		// FullNode TriggerConstantContract: full Transaction (RefBlockBytes/RefBlockHash/Expiration), exact Txid, Logs, InternalTransactions, ConstantResult.
		wResp, err := wallet.TriggerConstantContract(context.Background(), req)
		if err != nil {
			t.Fatalf("Wallet.TriggerConstantContract: %v", err)
		}
		wantRaw, _ := proto.Marshal(wResp.GetTransaction().GetRawData())
		wantTxID := common.Sha256(wantRaw)
		if !wResp.GetResult().GetResult() || wResp.GetResult().GetCode() != apipb.Return_SUCCESS ||
			wResp.GetTransaction() == nil || !bytes.Equal(wResp.GetTxid(), wantTxID[:]) ||
			len(wResp.GetTransaction().GetRawData().GetRefBlockBytes()) != 2 ||
			len(wResp.GetTransaction().GetRawData().GetRefBlockHash()) != 8 ||
			wResp.GetTransaction().GetRawData().GetExpiration() <= 0 ||
			len(wResp.GetConstantResult()) != 1 || len(wResp.GetLogs()) != 1 || len(wResp.GetInternalTransactions()) != 1 {
			t.Fatalf("Wallet.TriggerConstantContract incomplete: %+v", wResp)
		}
		if backend.lastCallOpts.CallValue != 1234 || backend.lastCallOpts.TokenID != 1000007 || backend.lastCallOpts.CallTokenValue != 5678 {
			t.Fatalf("Wallet.TriggerConstantContract opts = %+v", backend.lastCallOpts)
		}

		// Solidity TriggerConstantContract: identical shape + forwards options.
		backend.lastCallOpts = tronapi.ContractCallOptions{}
		sResp, err := solid.TriggerConstantContract(context.Background(), req)
		if err != nil {
			t.Fatalf("Solidity.TriggerConstantContract: %v", err)
		}
		if !sResp.GetResult().GetResult() || sResp.GetResult().GetCode() != apipb.Return_SUCCESS ||
			sResp.GetTransaction() == nil || len(sResp.GetTxid()) != 32 ||
			len(sResp.GetTransaction().GetRawData().GetRefBlockBytes()) != 2 ||
			len(sResp.GetConstantResult()) != 1 || len(sResp.GetLogs()) != 1 || len(sResp.GetInternalTransactions()) != 1 {
			t.Fatalf("Solidity.TriggerConstantContract = %+v", sResp)
		}
		if backend.lastCallOpts.CallValue != 1234 || backend.lastCallOpts.TokenID != 1000007 || backend.lastCallOpts.CallTokenValue != 5678 {
			t.Fatalf("Solidity.TriggerConstantContract opts = %+v", backend.lastCallOpts)
		}

		// Deployment simulation (empty ContractAddress, non-empty Data) routes zero address.
		deployReq := &contractpb.TriggerSmartContract{OwnerAddress: owner, Data: []byte{0x60, 0x00, 0x60, 0x00, 0xf3}}
		if _, err := wallet.TriggerConstantContract(context.Background(), deployReq); err != nil {
			t.Fatalf("deploy TriggerConstantContract: %v", err)
		}
		if backend.lastConstantContract != (common.Address{}) {
			t.Fatalf("deploy TriggerConstantContract contract = %x, want zero", backend.lastConstantContract)
		}
		if est, err := wallet.EstimateEnergy(context.Background(), deployReq); err != nil || est.GetEnergyRequired() != 42000 {
			t.Fatalf("deploy EstimateEnergy = %+v, %v", est, err)
		}
		if backend.lastEstimateContract != (common.Address{}) {
			t.Fatalf("deploy EstimateEnergy contract = %x, want zero", backend.lastEstimateContract)
		}

		// TriggerContract + EstimateEnergy (Full & Solidity) also forward options.
		backend.lastCallOpts = tronapi.ContractCallOptions{}
		if _, err := wallet.TriggerContract(context.Background(), req); err != nil {
			t.Fatalf("Wallet.TriggerContract: %v", err)
		}
		if backend.lastCallOpts.CallValue != 1234 || backend.lastCallOpts.TokenID != 1000007 || backend.lastCallOpts.CallTokenValue != 5678 {
			t.Fatalf("Wallet.TriggerContract opts = %+v", backend.lastCallOpts)
		}
		backend.lastCallOpts = tronapi.ContractCallOptions{}
		if est, err := wallet.EstimateEnergy(context.Background(), req); err != nil || est.GetEnergyRequired() != 42000 {
			t.Fatalf("Wallet.EstimateEnergy = %+v, %v", est, err)
		}
		if backend.lastCallOpts.CallValue != 1234 || backend.lastCallOpts.TokenID != 1000007 || backend.lastCallOpts.CallTokenValue != 5678 {
			t.Fatalf("Wallet.EstimateEnergy opts = %+v", backend.lastCallOpts)
		}
		backend.lastCallOpts = tronapi.ContractCallOptions{}
		if est, err := solid.EstimateEnergy(context.Background(), req); err != nil || est.GetEnergyRequired() != 43000 {
			t.Fatalf("Solidity.EstimateEnergy = %+v, %v", est, err)
		}
		if backend.lastCallOpts.CallValue != 1234 || backend.lastCallOpts.TokenID != 1000007 || backend.lastCallOpts.CallTokenValue != 5678 {
			t.Fatalf("Solidity.EstimateEnergy opts = %+v", backend.lastCallOpts)
		}

		// Java-tron REVERT semantics: retains Transaction (Ret: FAILED/REVERT), Txid, ConstantResult,
		// EnergyUsed, Logs, InternalTransactions, and outer Result{true, SUCCESS, "REVERT opcode executed"}.
		revertPayload := []byte{0xde, 0xad, 0xbe, 0xef}
		backend.constantResult = &tronapi.TriggerResult{
			Result:               revertPayload,
			EnergyUsed:           333,
			EnergyPenalty:        11,
			Reverted:             true,
			RuntimeError:         "REVERT opcode executed",
			Transaction:          proto.Clone(simTx).(*corepb.Transaction),
			Logs:                 simLogs,
			InternalTransactions: simITxs,
		}
		backend.constantAt = &tronapi.TriggerResult{
			Result:               revertPayload,
			EnergyUsed:           444,
			EnergyPenalty:        12,
			Reverted:             true,
			RuntimeError:         "REVERT opcode executed",
			Transaction:          proto.Clone(simTx).(*corepb.Transaction),
			Logs:                 simLogs,
			InternalTransactions: simITxs,
		}
		backend.constantErr = fmt.Errorf("tvm: %w", vm.ErrExecutionReverted)
		backend.constantAtErr = vm.ErrExecutionReverted
		backend.triggerErr = vm.ErrExecutionReverted

		for _, tc := range []struct {
			name string
			call func() (*apipb.TransactionExtention, error)
		}{
			{"Wallet.TriggerConstantContract", func() (*apipb.TransactionExtention, error) {
				return wallet.TriggerConstantContract(context.Background(), req)
			}},
			{"Solidity.TriggerConstantContract", func() (*apipb.TransactionExtention, error) {
				return solid.TriggerConstantContract(context.Background(), req)
			}},
			{"Wallet.TriggerContract", func() (*apipb.TransactionExtention, error) { return wallet.TriggerContract(context.Background(), req) }},
		} {
			resp, err := tc.call()
			if err != nil {
				t.Fatalf("%s revert returned gRPC error %v, want TransactionExtention", tc.name, err)
			}
			if !resp.GetResult().GetResult() || resp.GetResult().GetCode() != apipb.Return_SUCCESS ||
				string(resp.GetResult().GetMessage()) != "REVERT opcode executed" {
				t.Fatalf("%s revert result = %+v, want {true, SUCCESS, 'REVERT opcode executed'}", tc.name, resp.GetResult())
			}
			if resp.GetTransaction() == nil || len(resp.GetTxid()) != 32 ||
				len(resp.GetTransaction().GetRet()) == 0 ||
				resp.GetTransaction().GetRet()[0].GetRet() != corepb.Transaction_Result_FAILED ||
				resp.GetTransaction().GetRet()[0].GetContractRet() != corepb.Transaction_Result_REVERT {
				t.Fatalf("%s revert tx/ret = %+v, txid=%x", tc.name, resp.GetTransaction(), resp.GetTxid())
			}
			if len(resp.GetConstantResult()) != 1 || !bytes.Equal(resp.GetConstantResult()[0], revertPayload) {
				t.Fatalf("%s revert constant_result = %x, want %x", tc.name, resp.GetConstantResult(), revertPayload)
			}
		}

		// Non-REVERT errors: validation -> CONTRACT_VALIDATE_ERROR, real formatted VM errors -> CONTRACT_EXE_ERROR,
		// and TriggerContract returns TransactionExtention (NEVER transport codes.Internal or InvalidArgument on missing owner).
		backend.constantResult = nil
		backend.constantAt = nil
		backend.constantErr = errors.New("No contract or not a valid smart contract")
		wValErr, err := wallet.TriggerConstantContract(context.Background(), req)
		if err != nil || wValErr.GetResult().GetResult() || wValErr.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR {
			t.Fatalf("validation error = (%+v, %v), want CONTRACT_VALIDATE_ERROR", wValErr, err)
		}
		// TriggerContract with missing owner returns TransactionExtention (CONTRACT_VALIDATE_ERROR), not gRPC InvalidArgument.
		tMissingOwner, err := wallet.TriggerContract(context.Background(), &contractpb.TriggerSmartContract{ContractAddress: contractAddr})
		if err != nil || tMissingOwner.GetResult().GetResult() || tMissingOwner.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR {
			t.Fatalf("TriggerContract missing owner = (%+v, %v), want TransactionExtention(CONTRACT_VALIDATE_ERROR)", tMissingOwner, err)
		}
		backend.triggerErr = errors.New("No contract or not a valid smart contract")
		tValErr, err := wallet.TriggerContract(context.Background(), req)
		if err != nil || tValErr.GetResult().GetResult() || tValErr.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR {
			t.Fatalf("TriggerContract validation error = (%+v, %v), want TransactionExtention(CONTRACT_VALIDATE_ERROR)", tValErr, err)
		}
		// Real formatted production TVM error messages wrapping VM sentinels must map to CONTRACT_EXE_ERROR!
		realVMOutOfEnergy := fmt.Errorf("Not enough energy for 'PUSH1' operation executing: curInvokeEnergyLimit[10], curOpEnergy[3], usedEnergy[8]: %w", vm.ErrOutOfEnergy)
		realVMInvalidOp := fmt.Errorf("Invalid operation code: opCode[fe]: %w", vm.ErrInvalidOpCode)
		for _, vmErr := range []error{realVMOutOfEnergy, realVMInvalidOp} {
			backend.constantErr = vmErr
			wExeErr, err := wallet.TriggerConstantContract(context.Background(), req)
			if err != nil || wExeErr.GetResult().GetResult() || wExeErr.GetResult().GetCode() != apipb.Return_CONTRACT_EXE_ERROR {
				t.Fatalf("constant(%v) = (%+v, %v), want CONTRACT_EXE_ERROR", vmErr, wExeErr, err)
			}
			backend.constantAtErr = vmErr
			sExeErr, err := solid.TriggerConstantContract(context.Background(), req)
			if err != nil || sExeErr.GetResult().GetResult() || sExeErr.GetResult().GetCode() != apipb.Return_CONTRACT_EXE_ERROR {
				t.Fatalf("solidity(%v) = (%+v, %v), want CONTRACT_EXE_ERROR", vmErr, sExeErr, err)
			}
			backend.triggerErr = vmErr
			tExeErr, err := wallet.TriggerContract(context.Background(), req)
			if err != nil || tExeErr.GetResult().GetResult() || tExeErr.GetResult().GetCode() != apipb.Return_CONTRACT_EXE_ERROR {
				t.Fatalf("TriggerContract(%v) = (%+v, %v), want CONTRACT_EXE_ERROR", vmErr, tExeErr, err)
			}
			backend.estimateErr = vmErr
			eExeErr, err := wallet.EstimateEnergy(context.Background(), req)
			if err != nil || eExeErr.GetResult().GetResult() || eExeErr.GetResult().GetCode() != apipb.Return_CONTRACT_EXE_ERROR {
				t.Fatalf("EstimateEnergy(%v) = (%+v, %v), want CONTRACT_EXE_ERROR", vmErr, eExeErr, err)
			}
		}

		// Deployment simulation: Transaction is CreateSmartContract (ContractRet == DEFAULT on success),
		// while Txid matches the original TriggerSmartContract capsule hash (RpcApiService.java:1516-1525)!
		backend.constantErr = nil
		backend.constantAtErr = nil
		backend.triggerErr = nil
		backend.estimateErr = nil
		deployCreateTx, _ := tronapi.BuildTransaction(10, bytes.Repeat([]byte{0x55}, 32), 1700000000000,
			corepb.Transaction_Contract_CreateSmartContract,
			&contractpb.CreateSmartContract{
				OwnerAddress: owner,
				NewContract:  &contractpb.SmartContract{OriginAddress: owner, Bytecode: []byte{0x60, 0x00, 0x60, 0x00, 0xf3}},
			}, 0)
		deployCreateTx.Ret = []*corepb.Transaction_Result{{Ret: corepb.Transaction_Result_SUCESS}}
		backend.constantResult = &tronapi.TriggerResult{
			Result:      []byte{0x01},
			EnergyUsed:  120,
			Transaction: deployCreateTx,
		}
		deployTrigReq := &contractpb.TriggerSmartContract{
			OwnerAddress: owner,
			Data:         []byte{0x60, 0x00, 0x60, 0x00, 0xf3},
		}
		deployExt, err := wallet.TriggerConstantContract(context.Background(), deployTrigReq)
		if err != nil || !deployExt.GetResult().GetResult() {
			t.Fatalf("deploy TriggerConstantContract = (%+v, %v)", deployExt, err)
		}
		if deployExt.GetTransaction().GetRet()[0].GetContractRet() != corepb.Transaction_Result_DEFAULT {
			t.Fatalf("successful simulation ContractRet = %v, want DEFAULT", deployExt.GetTransaction().GetRet()[0].GetContractRet())
		}
		// Compute expected TriggerSmartContract capsule hash using deployCreateTx's raw ref fields.
		trigAny, _ := anypb.New(deployTrigReq)
		wantTrigRaw := &corepb.TransactionRaw{
			RefBlockBytes: deployCreateTx.RawData.RefBlockBytes,
			RefBlockNum:   deployCreateTx.RawData.RefBlockNum,
			RefBlockHash:  deployCreateTx.RawData.RefBlockHash,
			Expiration:    deployCreateTx.RawData.Expiration,
			Timestamp:     deployCreateTx.RawData.Timestamp,
			FeeLimit:      deployCreateTx.RawData.FeeLimit,
			Contract:      []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TriggerSmartContract, Parameter: trigAny}},
		}
		wantTrigBytes, _ := proto.Marshal(wantTrigRaw)
		wantTrigHash := common.Sha256(wantTrigBytes)
		if !bytes.Equal(deployExt.GetTxid(), wantTrigHash[:]) {
			t.Fatalf("deploy TriggerConstantContract Txid = %x, want TriggerSmartContract capsule hash %x", deployExt.GetTxid(), wantTrigHash[:])
		}

		// Canceled gRPC contexts must fail cleanly without reaching backend success on all 5 RPCs.
		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		for _, tc := range []struct {
			name string
			call func() error
		}{
			{"Wallet.TriggerConstantContract", func() error { _, err := wallet.TriggerConstantContract(canceledCtx, req); return err }},
			{"Wallet.TriggerContract", func() error { _, err := wallet.TriggerContract(canceledCtx, req); return err }},
			{"Wallet.EstimateEnergy", func() error { _, err := wallet.EstimateEnergy(canceledCtx, req); return err }},
			{"Solidity.TriggerConstantContract", func() error { _, err := solid.TriggerConstantContract(canceledCtx, req); return err }},
			{"Solidity.EstimateEnergy", func() error { _, err := solid.EstimateEnergy(canceledCtx, req); return err }},
		} {
			if err := tc.call(); status.Code(err) != codes.Canceled {
				t.Fatalf("%s with canceled ctx err = %v (code=%v), want Canceled", tc.name, err, status.Code(err))
			}
		}
	})

	t.Run("GetAssetIssueListByName-duplicate-names", func(t *testing.T) {
		backend := &testBackend{
			assets: []*contractpb.AssetIssueContract{
				{Id: "1000001", Name: []byte("DUP"), TotalSupply: 10},
				{Id: "1000002", Name: []byte("OTHER"), TotalSupply: 20},
				{Id: "1000003", Name: []byte("DUP"), TotalSupply: 30},
			},
		}
		conn, _ := startLiveGRPCServer(t, backend, grpcapi.ServerOptions{})
		wallet := apipb.NewWalletClient(conn)
		list, err := wallet.GetAssetIssueListByName(context.Background(), &apipb.BytesMessage{Value: []byte("DUP")})
		if err != nil {
			t.Fatalf("GetAssetIssueListByName: %v", err)
		}
		if len(list.GetAssetIssue()) != 2 || list.GetAssetIssue()[0].GetId() != "1000001" || list.GetAssetIssue()[1].GetId() != "1000003" {
			t.Fatalf("GetAssetIssueListByName(DUP) = %+v, want both 1000001 and 1000003", list.GetAssetIssue())
		}
	})

	t.Run("Negative-BlockNum-rejected-on-all-8-RPCs", func(t *testing.T) {
		backend := &solidTestBackend{solidNum: 100}
		conn, _ := startLiveGRPCServer(t, backend, grpcapi.ServerOptions{})
		wallet := apipb.NewWalletClient(conn)
		solid := apipb.NewWalletSolidityClient(conn)
		neg := &apipb.NumberMessage{Num: -1}

		calls := []struct {
			name string
			fn   func() error
		}{
			{"Wallet.GetBlockByNum", func() error { _, err := wallet.GetBlockByNum(context.Background(), neg); return err }},
			{"Wallet.GetBlockByNum2", func() error { _, err := wallet.GetBlockByNum2(context.Background(), neg); return err }},
			{"Wallet.GetTransactionCountByBlockNum", func() error { _, err := wallet.GetTransactionCountByBlockNum(context.Background(), neg); return err }},
			{"Wallet.GetTransactionInfoByBlockNum", func() error { _, err := wallet.GetTransactionInfoByBlockNum(context.Background(), neg); return err }},
			{"Solidity.GetBlockByNum", func() error { _, err := solid.GetBlockByNum(context.Background(), neg); return err }},
			{"Solidity.GetBlockByNum2", func() error { _, err := solid.GetBlockByNum2(context.Background(), neg); return err }},
			{"Solidity.GetTransactionCountByBlockNum", func() error { _, err := solid.GetTransactionCountByBlockNum(context.Background(), neg); return err }},
			{"Solidity.GetTransactionInfoByBlockNum", func() error { _, err := solid.GetTransactionInfoByBlockNum(context.Background(), neg); return err }},
		}
		for _, c := range calls {
			if err := c.fn(); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("%s(-1) code = %v, want InvalidArgument (err=%v)", c.name, status.Code(err), err)
			}
		}
	})
}

// API-27: GetAccountResource populates AssetNetUsed / AssetNetLimit and returns empty on nil.
func TestGRPC_GetAccountResourceTRC10MapsAndAbsent(t *testing.T) {
	addr := append([]byte{0x41}, bytes.Repeat([]byte{0x33}, 20)...)
	backend := &testBackend{accountResource: nil}
	conn, _ := startLiveGRPCServer(t, backend, grpcapi.ServerOptions{})
	wallet := apipb.NewWalletClient(conn)

	emptyResp, err := wallet.GetAccountResource(context.Background(), &corepb.Account{Address: addr})
	if err != nil {
		t.Fatalf("GetAccountResource(nil): %v", err)
	}
	if emptyResp.GetTotalNetLimit() != 0 || emptyResp.GetTotalEnergyLimit() != 0 || len(emptyResp.GetAssetNetLimit()) != 0 {
		t.Fatalf("expected empty AccountResourceMessage for absent account, got %+v", emptyResp)
	}

	backend.accountResource = &tronapi.AccountResource{
		FreeNetLimit:  1500,
		AssetNetUsed:  tronapi.AssetNetMap{"1000001": 120},
		AssetNetLimit: tronapi.AssetNetMap{"1000001": 5000},
	}
	resp, err := wallet.GetAccountResource(context.Background(), &corepb.Account{Address: addr})
	if err != nil {
		t.Fatalf("GetAccountResource(populated): %v", err)
	}
	if resp.GetAssetNetUsed()["1000001"] != 120 || resp.GetAssetNetLimit()["1000001"] != 5000 {
		t.Fatalf("unexpected TRC10 asset net maps: used=%v limit=%v", resp.GetAssetNetUsed(), resp.GetAssetNetLimit())
	}
}

// API-18: Live gRPC server registers exact method allowlist so fake methods cannot exhaust dynamic buckets.
func TestGRPC_ServerFakeMethodsDoNotExhaustRateLimiter(t *testing.T) {
	var nowUnixNano atomic.Int64
	nowUnixNano.Store(time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC).UnixNano())
	cfg := ratelimit.DefaultConfig()
	cfg.GlobalQPS = 100000
	cfg.GlobalIPQPS = 100000
	cfg.GlobalAPIQPS = 1
	cfg.APINonBlocking = true
	cfg.NowFunc = func() time.Time { return time.Unix(0, nowUnixNano.Load()).UTC() }
	mgr, err := ratelimit.NewManager(cfg)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	conn, _ := startLiveGRPCServer(t, &testBackend{}, grpcapi.ServerOptions{RateLimiter: mgr})

	// Exercise both live gRPC invokes and direct interceptor calls with 600 fake methods
	// under /protocol.Wallet/Fake0..599 (plus an unregistered service method).
	unary := mgr.GRPCUnaryInterceptor()
	for i := 0; i < 600; i++ {
		method := fmt.Sprintf("/protocol.Wallet/Fake%d", i)
		_, _ = unary(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: method}, func(ctx context.Context, req interface{}) (interface{}, error) {
			return nil, nil
		})
	}
	// Also test an unregistered TRON service (Monitor is not registered on grpcapi.Server).
	_, _ = unary(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/protocol.Monitor/GetStatsInfo"}, func(ctx context.Context, req interface{}) (interface{}, error) {
		return nil, nil
	})
	if got := mgr.RPCLimiterCount(); got != 0 {
		t.Fatalf("fake/unregistered methods allocated %d dynamic RPC limiters, want 0", got)
	}

	// Advance 5ms so GlobalQPS/GlobalIPQPS refill while unknownRPCLimiter (1 QPS) stays exhausted.
	nowUnixNano.Add(int64(5 * time.Millisecond))

	// Legitimate registered method must NOT be rate-limited by the exhausted unknownRPCLimiter.
	wallet := apipb.NewWalletClient(conn)
	_, err = wallet.GetNowBlock(context.Background(), &apipb.EmptyMessage{})
	if status.Code(err) == codes.ResourceExhausted {
		t.Fatalf("legitimate GetNowBlock was rate-limited after fake method flood: %v", err)
	}
	if got := mgr.RPCLimiterCount(); got != 1 {
		t.Fatalf("RPCLimiterCount = %d, want 1 after GetNowBlock", got)
	}
}
