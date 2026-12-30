package grpcapi_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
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

type countingSolidTestBackend struct {
	*solidTestBackend
	solidNumCalls atomic.Int64
}

func (b *countingSolidTestBackend) SolidifiedBlockNum() uint64 {
	b.solidNumCalls.Add(1)
	return b.solidTestBackend.SolidifiedBlockNum()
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

	// 2. Negative pagination returns a default message across all paginated endpoints.
	badPages := []*apipb.PaginatedMessage{
		{Offset: -1, Limit: 10},
		{Offset: 0, Limit: -1},
		{Offset: -5, Limit: -5},
	}
	for _, p := range badPages {
		if got, err := wallet.GetPaginatedProposalList(context.Background(), p); err != nil || proto.Size(got) != 0 {
			t.Fatalf("GetPaginatedProposalList(%+v) code = %v, want OK with empty message", p, status.Code(err))
		}
		if got, err := wallet.GetPaginatedAssetIssueList(context.Background(), p); err != nil || proto.Size(got) != 0 {
			t.Fatalf("GetPaginatedAssetIssueList(%+v) code = %v, want OK with empty message", p, status.Code(err))
		}
		if got, err := wallet.GetPaginatedExchangeList(context.Background(), p); err != nil || proto.Size(got) != 0 {
			t.Fatalf("GetPaginatedExchangeList(%+v) code = %v, want OK with empty message", p, status.Code(err))
		}
		if got, err := solid.GetPaginatedAssetIssueList(context.Background(), p); err != nil || proto.Size(got) != 0 {
			t.Fatalf("Solidity.GetPaginatedAssetIssueList(%+v) code = %v, want OK with empty message", p, status.Code(err))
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
		backend := &parityGRPCBackend{}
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
		var built contractpb.CreateSmartContract
		if err := ext.Transaction.RawData.Contract[0].Parameter.UnmarshalTo(&built); err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(built.NewContract.Abi, abi) || built.TokenId != 1000001 || built.CallTokenValue != 777 || built.NewContract.CallValue != 500 {
			t.Fatalf("deployment changed: %v", &built)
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
			ret, err := wallet.BroadcastTransaction(context.Background(), &corepb.Transaction{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TransferContract}}}})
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

		backend := &countingSolidTestBackend{
			solidTestBackend: &solidTestBackend{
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
			},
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

		// Non-REVERT errors: validation -> CONTRACT_VALIDATE_ERROR with Java "Contract validate error : " prefix,
		// real formatted VM errors -> CONTRACT_EXE_ERROR,
		// and TriggerContract returns TransactionExtention (NEVER transport codes.Internal or InvalidArgument on missing owner).
		backend.constantResult = nil
		backend.constantAt = nil
		backend.constantErr = &tronapi.ContractValidateError{Err: errors.New("No contract or not a valid smart contract")}
		wValErr, err := wallet.TriggerConstantContract(context.Background(), req)
		if err != nil || wValErr.GetResult().GetResult() || wValErr.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR ||
			string(wValErr.GetResult().GetMessage()) != "Contract validate error : No contract or not a valid smart contract" {
			t.Fatalf("validation error = (%+v, %v), want CONTRACT_VALIDATE_ERROR with Java prefix", wValErr, err)
		}
		// P2-R12-09: Non-constant Wallet.TriggerContract still rejects empty ContractAddress
		// ("No contract or not a valid smart contract"), whereas all 4 constant/estimate gRPC
		// entry points allow decoded empty initcode (ContractAddress==nil, Data==nil) to reach
		// backend constant deployment (executing STOP per Wallet.java:3310-3325, VMActuator.java:411-426).
		emptyReq := &contractpb.TriggerSmartContract{}
		if r, e := wallet.TriggerContract(context.Background(), emptyReq); e != nil || r.GetResult().GetResult() ||
			r.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR ||
			string(r.GetResult().GetMessage()) != "Contract validate error : No contract or not a valid smart contract" {
			t.Fatalf("Wallet.TriggerContract empty req = (%+v, %v), want CONTRACT_VALIDATE_ERROR", r, e)
		}
		backend.constantErr = nil
		backend.constantAtErr = nil
		backend.estimateErr = nil
		backend.constantResult = &tronapi.TriggerResult{Result: []byte{}, EnergyUsed: 0, Transaction: proto.Clone(simTx).(*corepb.Transaction)}
		backend.constantAt = backend.constantResult
		for _, tc := range []struct {
			name string
			call func() error
		}{
			{"Wallet.TriggerConstantContract", func() error {
				r, e := wallet.TriggerConstantContract(context.Background(), emptyReq)
				if e != nil || !r.GetResult().GetResult() {
					return fmt.Errorf("got (%+v, %v)", r, e)
				}
				return nil
			}},
			{"Wallet.EstimateEnergy", func() error {
				r, e := wallet.EstimateEnergy(context.Background(), emptyReq)
				if e != nil || !r.GetResult().GetResult() {
					return fmt.Errorf("got (%+v, %v)", r, e)
				}
				return nil
			}},
			{"Solidity.TriggerConstantContract", func() error {
				r, e := solid.TriggerConstantContract(context.Background(), emptyReq)
				if e != nil || !r.GetResult().GetResult() {
					return fmt.Errorf("got (%+v, %v)", r, e)
				}
				return nil
			}},
			{"Solidity.EstimateEnergy", func() error {
				r, e := solid.EstimateEnergy(context.Background(), emptyReq)
				if e != nil || !r.GetResult().GetResult() {
					return fmt.Errorf("got (%+v, %v)", r, e)
				}
				return nil
			}},
		} {
			backend.lastCallOpts = tronapi.ContractCallOptions{}
			if err := tc.call(); err != nil {
				t.Fatalf("P2-R12-09 %s empty deploy req failed: %v", tc.name, err)
			}
			if !backend.lastCallOpts.HasRawOwnerAddress || len(backend.lastCallOpts.RawOwnerAddress) != 0 ||
				backend.lastCallOpts.NonEmptyContractAddress {
				t.Fatalf("P2-R12-09 %s opts = %+v, want HasRawOwnerAddress=true len=0 NonEmptyContractAddress=false", tc.name, backend.lastCallOpts)
			}
		}

		// P2-R10-03: Empty OwnerAddress with valid ContractAddress succeeds on nonconstant TriggerContract
		// and forwards explicit empty raw owner (HasRawOwnerAddress=true, len==0, InvalidOwnerAddress=true)
		// across all 5 RPCs.
		emptyOwnerReq := &contractpb.TriggerSmartContract{ContractAddress: contractAddr, Data: []byte{0xde, 0xad, 0xbe, 0xef}}
		backend.constantErr = nil
		backend.constantAtErr = nil
		backend.triggerErr = nil
		backend.estimateErr = nil
		backend.constantResult = &tronapi.TriggerResult{Result: []byte{0x01}, EnergyUsed: 10, Transaction: proto.Clone(simTx).(*corepb.Transaction)}
		backend.constantAt = backend.constantResult
		backend.triggerTx = proto.Clone(simTx).(*corepb.Transaction)
		for _, tc := range []struct {
			name string
			call func() error
		}{
			{"Wallet.TriggerContract", func() error {
				r, e := wallet.TriggerContract(context.Background(), emptyOwnerReq)
				if e != nil || !r.GetResult().GetResult() {
					return fmt.Errorf("got (%+v, %v)", r, e)
				}
				return nil
			}},
			{"Wallet.TriggerConstantContract", func() error {
				r, e := wallet.TriggerConstantContract(context.Background(), emptyOwnerReq)
				if e != nil || !r.GetResult().GetResult() {
					return fmt.Errorf("got (%+v, %v)", r, e)
				}
				return nil
			}},
			{"Wallet.EstimateEnergy", func() error {
				r, e := wallet.EstimateEnergy(context.Background(), emptyOwnerReq)
				if e != nil || !r.GetResult().GetResult() {
					return fmt.Errorf("got (%+v, %v)", r, e)
				}
				return nil
			}},
			{"Solidity.TriggerConstantContract", func() error {
				r, e := solid.TriggerConstantContract(context.Background(), emptyOwnerReq)
				if e != nil || !r.GetResult().GetResult() {
					return fmt.Errorf("got (%+v, %v)", r, e)
				}
				return nil
			}},
			{"Solidity.EstimateEnergy", func() error {
				r, e := solid.EstimateEnergy(context.Background(), emptyOwnerReq)
				if e != nil || !r.GetResult().GetResult() {
					return fmt.Errorf("got (%+v, %v)", r, e)
				}
				return nil
			}},
		} {
			backend.lastCallOpts = tronapi.ContractCallOptions{}
			if err := tc.call(); err != nil {
				t.Fatalf("%s empty OwnerAddress failed: %v", tc.name, err)
			}
			if !backend.lastCallOpts.HasRawOwnerAddress || len(backend.lastCallOpts.RawOwnerAddress) != 0 || !backend.lastCallOpts.InvalidOwnerAddress {
				t.Fatalf("%s empty OwnerAddress opts = %+v, want HasRawOwnerAddress=true len=0 InvalidOwnerAddress=true", tc.name, backend.lastCallOpts)
			}
		}

		// Non-REVERT failure envelope MUST omit Transaction, Txid, EnergyUsed, ConstantResult, Logs, InternalTransactions
		// (matching java-tron Wallet.java:3367-3382 & RpcApiService.java:1528-1546).
		backend.constantResult = &tronapi.TriggerResult{
			Result:               []byte{0x99},
			EnergyUsed:           777,
			EnergyPenalty:        11,
			Transaction:          proto.Clone(simTx).(*corepb.Transaction),
			Logs:                 simLogs,
			InternalTransactions: simITxs,
		}
		backend.constantAt = backend.constantResult
		backend.triggerTx = proto.Clone(simTx).(*corepb.Transaction)

		// Exhaustive sentinel classification buckets (P2-R3-04):
		//  - vm.ErrInsufficientBalance -> CONTRACT_VALIDATE_ERROR (VMActuator.java:573-578)
		//  - vm.ErrTraceTimeout / ErrUnreproducibleJavaHashMapOrder -> OTHER_ERROR
		//  - All VM runtime execution sentinels -> CONTRACT_EXE_ERROR
		sentinelCases := []struct {
			name           string
			err            error
			wantCode       apipb.ReturnResponseCode
			wantTriggerMsg string
			wantEstMsg     string
		}{
			{"ErrInsufficientBalance", fmt.Errorf("transfer: %w", vm.ErrInsufficientBalance), apipb.Return_CONTRACT_VALIDATE_ERROR, "", ""},
			{"TypedContractValidateError", &tronapi.ContractValidateError{Err: errors.New("custom validate")}, apipb.Return_CONTRACT_VALIDATE_ERROR, "Contract validate error : custom validate", "Contract validate error : custom validate"},
			{"AlreadyPrefixedValidateError", &tronapi.ContractValidateError{Err: errors.New("Contract validate error : already prefixed")}, apipb.Return_CONTRACT_VALIDATE_ERROR, "Contract validate error : already prefixed", "Contract validate error : already prefixed"},
			{"TypedContractInfraError", &tronapi.ContractInfraError{Err: errors.New("decode contract metadata 4100: statecodec: field count: invalid uvarint")}, apipb.Return_OTHER_ERROR, "", ""},
			{"SyntheticInfraNoSubstring", &tronapi.ContractInfraError{Err: errors.New("invalid custom")}, apipb.Return_OTHER_ERROR, "invalid custom", "invalid custom"},
			{"SyntheticInfraWrapRevert", &tronapi.ContractInfraError{Err: fmt.Errorf("storage: %w", vm.ErrExecutionReverted)}, apipb.Return_OTHER_ERROR, "", ""},
			{"CorruptMaxFeeLimitDP", errors.New(`load constant-call dynamic properties: dynamic property "max_fee_limit" has length 7, want 8`), apipb.Return_OTHER_ERROR, "", ""},
			{"RevertReplayDiverged", errors.New("revert replay diverged: primary reverted but replay succeeded"), apipb.Return_OTHER_ERROR, "", ""},
			{"ErrTraceTimeout", vm.ErrTraceTimeout, apipb.Return_OTHER_ERROR, "", ""},
			{"ErrUnreproducibleJavaHashMapOrder", vm.ErrUnreproducibleJavaHashMapOrder, apipb.Return_OTHER_ERROR, "", ""},
			{"TypedUnexportedVMExeError", &tronapi.ContractExeError{Err: errors.New("Unknown Exception"), Msg: "Unknown Exception"}, apipb.Return_CONTRACT_EXE_ERROR, "class java.lang.RuntimeException : Unknown Exception", "Unknown Exception"},
			{"ErrOutOfEnergy", &tronapi.ContractExeError{Err: vm.ErrOutOfEnergy, Msg: "Not enough energy for 'PUSH1' operation executing"}, apipb.Return_CONTRACT_EXE_ERROR, "class org.tron.core.vm.program.Program$OutOfEnergyException : Not enough energy for 'PUSH1' operation executing", "Not enough energy for 'PUSH1' operation executing"},
			{"ErrInvalidOpCode", &tronapi.ContractExeError{Err: vm.ErrInvalidOpCode, Msg: "Invalid operation code: opCode[fe];"}, apipb.Return_CONTRACT_EXE_ERROR, "class org.tron.core.vm.program.Program$IllegalOperationException : Invalid operation code: opCode[fe];", "Invalid operation code: opCode[fe];"},
			{"ErrAlreadyTimeOut", &tronapi.ContractExeError{Err: vm.ErrAlreadyTimeOut, Msg: vm.ErrAlreadyTimeOut.Error()}, apipb.Return_CONTRACT_EXE_ERROR, "class org.tron.core.vm.program.Program$OutOfTimeException : Already Time Out", "class org.tron.core.vm.program.Program$OutOfTimeException : Already Time Out"},
			{"ErrDataWordOverflow", &tronapi.ContractExeError{Err: tronapi.ErrDataWordOverflow, Msg: "Data word can't exceed 32 bytes: aa"}, apipb.Return_CONTRACT_EXE_ERROR, "class java.lang.RuntimeException : Data word can't exceed 32 bytes: aa", "class java.lang.RuntimeException : Data word can't exceed 32 bytes: aa"},
			{"ErrEmptyContractRuntime", &tronapi.ContractExeError{Err: tronapi.ErrEmptyContractRuntime, Msg: tronapi.ErrEmptyContractRuntime.Error()}, apipb.Return_CONTRACT_EXE_ERROR, `class java.lang.NullPointerException : Cannot invoke "org.tron.core.vm.program.Program.getResult()" because "this.program" is null`, `class java.lang.NullPointerException : Cannot invoke "org.tron.core.vm.program.Program.getResult()" because "this.program" is null`},
			{"ErrEmptyContractRuntimeBare", tronapi.ErrEmptyContractRuntime, apipb.Return_CONTRACT_EXE_ERROR, `class java.lang.NullPointerException : Cannot invoke "org.tron.core.vm.program.Program.getResult()" because "this.program" is null`, `class java.lang.NullPointerException : Cannot invoke "org.tron.core.vm.program.Program.getResult()" because "this.program" is null`},
			{"ErrInvalidTokenIDTransfer", &tronapi.ContractExeError{Err: vm.ErrInvalidTokenIDTransfer, Msg: "validateForSmartContract failure:not valid token id"}, apipb.Return_CONTRACT_EXE_ERROR, "class org.tron.core.vm.program.Program$TransferException : validateForSmartContract failure:not valid token id", "validateForSmartContract failure:not valid token id"},
			{"ErrInvalidTokenIDTransferBare", vm.ErrInvalidTokenIDTransfer, apipb.Return_CONTRACT_EXE_ERROR, "class org.tron.core.vm.program.Program$TransferException : validateForSmartContract failure:not valid token id", "validateForSmartContract failure:not valid token id"},
			{"ErrContractAlreadyExists", vm.ErrContractAlreadyExists, apipb.Return_CONTRACT_EXE_ERROR, "", ""},
			{"ErrLegacyEndowmentOutOfRange", vm.ErrLegacyEndowmentOutOfRange, apipb.Return_CONTRACT_EXE_ERROR, "", ""},
			{"ErrLegacyCreateEmptyCode", vm.ErrLegacyCreateEmptyCode, apipb.Return_CONTRACT_EXE_ERROR, "", ""},
			{"ErrInvalidTokenID", vm.ErrInvalidTokenID, apipb.Return_CONTRACT_EXE_ERROR, "", ""},
			{"ErrSelfDestructTransferFailure", vm.ErrSelfDestructTransferFailure, apipb.Return_CONTRACT_EXE_ERROR, "", ""},
			{"ErrSelfDestructBalanceAllowanceOverflow", vm.ErrSelfDestructBalanceAllowanceOverflow, apipb.Return_CONTRACT_EXE_ERROR, "", ""},
			{"ErrPrecompileTransferFailure", vm.ErrPrecompileTransferFailure, apipb.Return_CONTRACT_EXE_ERROR, "", ""},
			{"ErrValidateForSmartContract", vm.ErrValidateForSmartContract, apipb.Return_CONTRACT_EXE_ERROR, "", ""},
		}
		assertEmptyFailureExt := func(t *testing.T, label string, ext *apipb.TransactionExtention, err error, wantCode apipb.ReturnResponseCode) {
			t.Helper()
			if err != nil || ext.GetResult().GetResult() || ext.GetResult().GetCode() != wantCode {
				t.Fatalf("%s = (%+v, %v), want code=%v", label, ext, err, wantCode)
			}
			if ext.GetTransaction() != nil || len(ext.GetTxid()) != 0 || ext.GetEnergyUsed() != 0 || ext.GetEnergyPenalty() != 0 ||
				len(ext.GetConstantResult()) != 0 || len(ext.GetLogs()) != 0 || len(ext.GetInternalTransactions()) != 0 {
				t.Fatalf("%s leaked execution payload on non-REVERT failure: %+v", label, ext)
			}
		}
		for _, sc := range sentinelCases {
			backend.constantErr = sc.err
			wExt, err := wallet.TriggerConstantContract(context.Background(), req)
			assertEmptyFailureExt(t, "Wallet.TriggerConstantContract/"+sc.name, wExt, err, sc.wantCode)
			if sc.wantTriggerMsg != "" && string(wExt.GetResult().GetMessage()) != sc.wantTriggerMsg {
				t.Fatalf("Wallet.TriggerConstantContract/%s msg = %q, want %q", sc.name, string(wExt.GetResult().GetMessage()), sc.wantTriggerMsg)
			}

			backend.constantAtErr = sc.err
			sExt, err := solid.TriggerConstantContract(context.Background(), req)
			assertEmptyFailureExt(t, "Solidity.TriggerConstantContract/"+sc.name, sExt, err, sc.wantCode)
			if sc.wantTriggerMsg != "" && string(sExt.GetResult().GetMessage()) != sc.wantTriggerMsg {
				t.Fatalf("Solidity.TriggerConstantContract/%s msg = %q, want %q", sc.name, string(sExt.GetResult().GetMessage()), sc.wantTriggerMsg)
			}

			backend.triggerErr = sc.err
			tExt, err := wallet.TriggerContract(context.Background(), req)
			assertEmptyFailureExt(t, "Wallet.TriggerContract/"+sc.name, tExt, err, sc.wantCode)
			if sc.wantTriggerMsg != "" && string(tExt.GetResult().GetMessage()) != sc.wantTriggerMsg {
				t.Fatalf("Wallet.TriggerContract/%s msg = %q, want %q", sc.name, string(tExt.GetResult().GetMessage()), sc.wantTriggerMsg)
			}

			backend.estimateErr = sc.err
			eExt, err := wallet.EstimateEnergy(context.Background(), req)
			if err != nil || eExt.GetResult().GetResult() || eExt.GetResult().GetCode() != sc.wantCode || eExt.GetEnergyRequired() != 0 {
				t.Fatalf("Wallet.EstimateEnergy/%s = (%+v, %v), want code=%v", sc.name, eExt, err, sc.wantCode)
			}
			if sc.wantEstMsg != "" && string(eExt.GetResult().GetMessage()) != sc.wantEstMsg {
				t.Fatalf("Wallet.EstimateEnergy/%s msg = %q, want %q", sc.name, string(eExt.GetResult().GetMessage()), sc.wantEstMsg)
			}

			backend.estimateAtErr = sc.err
			seExt, err := solid.EstimateEnergy(context.Background(), req)
			if err != nil || seExt.GetResult().GetResult() || seExt.GetResult().GetCode() != sc.wantCode || seExt.GetEnergyRequired() != 0 {
				t.Fatalf("Solidity.EstimateEnergy/%s = (%+v, %v), want code=%v", sc.name, seExt, err, sc.wantCode)
			}
			if sc.wantEstMsg != "" && string(seExt.GetResult().GetMessage()) != sc.wantEstMsg {
				t.Fatalf("Solidity.EstimateEnergy/%s msg = %q, want %q", sc.name, string(seExt.GetResult().GetMessage()), sc.wantEstMsg)
			}
		}
		backend.estimateAtErr = nil

		// Deployment simulation (P2-R3-06 + P2-R4-07):
		// Verify AFFIRMATIVE expected pre-conversion TriggerSmartContract capsule hash for BOTH
		// Wallet.TriggerConstantContract and Solidity.TriggerConstantContract (matching refBlock's
		// exact RefBlockBytes, RefBlockHash, Expiration, TriggerSmartContract, and timestamp within
		// [beforeMs, afterMs]), AND verify Solidity fails cleanly when the solidified ref block is
		// missing or errors (NEVER fabricating a reference-free wall-clock Txid)!
		backend.constantErr = nil
		backend.constantAtErr = nil
		backend.triggerErr = nil
		backend.estimateErr = nil
		refBlock := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:    42,
					Timestamp: 1700000000000,
				},
			},
		})
		backend.block = refBlock
		backend.solidNum = 42
		deployCreateTx, _ := tronapi.BuildTransaction(42, refBlock.Hash().Bytes(), refBlock.Timestamp(),
			corepb.Transaction_Contract_CreateSmartContract,
			&contractpb.CreateSmartContract{
				OwnerAddress: owner,
				NewContract:  &contractpb.SmartContract{OriginAddress: owner, Bytecode: []byte{0x60, 0x00, 0x60, 0x00, 0xf3}},
			}, 0)
		// Deliberately shift CreateSmartContract's timestamp by +5000ms to prove gRPC does NOT
		// reconstruct Trigger Txid from CreateSmartContract's timestamp!
		deployCreateTx.RawData.Timestamp += 5000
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
		assertMatchesExpectedTriggerHash := func(label string, gotTxid []byte, ref *types.Block, tBeforeMs, tAfterMs int64) {
			t.Helper()
			if len(gotTxid) != 32 {
				t.Fatalf("%s deploy Txid len = %d, want 32", label, len(gotTxid))
			}
			baseTrig, err := tronapi.BuildTransaction(ref.Number(), ref.Hash().Bytes(), ref.Timestamp(),
				corepb.Transaction_Contract_TriggerSmartContract, deployTrigReq, 0)
			if err != nil {
				t.Fatalf("BuildTransaction ref: %v", err)
			}
			matched := false
			for ts := tBeforeMs; ts <= tAfterMs; ts++ {
				baseTrig.RawData.Timestamp = ts
				rb, _ := proto.Marshal(baseTrig.RawData)
				h := common.Sha256(rb)
				if bytes.Equal(gotTxid, h[:]) {
					matched = true
					break
				}
			}
			if !matched {
				t.Fatalf("%s deploy Txid = %x did not match affirmative TriggerSmartContract capsule hash for block %d in [%d..%d]",
					label, gotTxid, ref.Number(), tBeforeMs, tAfterMs)
			}
		}

		tBeforeW := time.Now().UnixMilli()
		deployExt, err := wallet.TriggerConstantContract(context.Background(), deployTrigReq)
		tAfterW := time.Now().UnixMilli()
		if err != nil || !deployExt.GetResult().GetResult() {
			t.Fatalf("Wallet deploy TriggerConstantContract = (%+v, %v)", deployExt, err)
		}
		if deployExt.GetTransaction().GetRet()[0].GetContractRet() != corepb.Transaction_Result_DEFAULT {
			t.Fatalf("successful simulation ContractRet = %v, want DEFAULT", deployExt.GetTransaction().GetRet()[0].GetContractRet())
		}
		assertMatchesExpectedTriggerHash("Wallet", deployExt.GetTxid(), refBlock, tBeforeW, tAfterW)

		// P3-R5-01: Solidity deployment MUST sample SolidifiedBlockNum() EXACTLY ONCE!
		backend.solidNumCalls.Store(0)
		tBeforeS := time.Now().UnixMilli()
		solidDeployExt, err := solid.TriggerConstantContract(context.Background(), deployTrigReq)
		tAfterS := time.Now().UnixMilli()
		if err != nil || !solidDeployExt.GetResult().GetResult() {
			t.Fatalf("Solidity deploy TriggerConstantContract = (%+v, %v)", solidDeployExt, err)
		}
		if gotCalls := backend.solidNumCalls.Load(); gotCalls != 1 {
			t.Fatalf("Solidity deploy TriggerConstantContract called SolidifiedBlockNum() %d times, want 1", gotCalls)
		}
		assertMatchesExpectedTriggerHash("Solidity", solidDeployExt.GetTxid(), refBlock, tBeforeS, tAfterS)

		// P3-R5-01 / P2-R17-07: Solidity.GetBlock("") and Solidity.GetBlock(hash) MUST sample SolidifiedBlockNum() EXACTLY ONCE!
		backend.solidNumCalls.Store(0)
		latestBlkExt, err := solid.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: ""})
		if err != nil || latestBlkExt.GetBlockHeader().GetRawData().GetNumber() != 42 {
			t.Fatalf("Solidity.GetBlock(empty) = (%+v, %v), want block 42", latestBlkExt, err)
		}
		if gotCalls := backend.solidNumCalls.Load(); gotCalls != 1 {
			t.Fatalf("Solidity.GetBlock(empty) called SolidifiedBlockNum() %d times, want 1", gotCalls)
		}
		backend.solidNumCalls.Store(0)
		hashBlkExt, err := solid.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: refBlock.Hash().Hex()})
		if err != nil || hashBlkExt.GetBlockHeader().GetRawData().GetNumber() != 42 {
			t.Fatalf("Solidity.GetBlock(hash) = (%+v, %v), want block 42", hashBlkExt, err)
		}
		if gotCalls := backend.solidNumCalls.Load(); gotCalls != 1 {
			t.Fatalf("Solidity.GetBlock(hash) called SolidifiedBlockNum() %d times, want 1", gotCalls)
		}

		// P2-R4-07 + P3-R5-01: Solidity deployment when solidified ref block errors, is nil,
		// has nil BlockHeader, OR has non-nil BlockHeader with nil RawData MUST fail cleanly!
		backend.blockErr = errors.New("solidified header lookup failed")
		solidErrExt, err := solid.TriggerConstantContract(context.Background(), deployTrigReq)
		assertEmptyFailureExt(t, "Solidity.TriggerConstantContract/ref-err", solidErrExt, err, apipb.Return_OTHER_ERROR)
		backend.blockErr = nil
		backend.block = nil
		solidNilExt, err := solid.TriggerConstantContract(context.Background(), deployTrigReq)
		assertEmptyFailureExt(t, "Solidity.TriggerConstantContract/ref-nil", solidNilExt, err, apipb.Return_OTHER_ERROR)
		backend.block = types.NewBlockFromPB(&corepb.Block{})
		solidNilHdrExt, err := solid.TriggerConstantContract(context.Background(), deployTrigReq)
		assertEmptyFailureExt(t, "Solidity.TriggerConstantContract/ref-nil-header", solidNilHdrExt, err, apipb.Return_OTHER_ERROR)
		backend.block = types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{}})
		solidNilRawExt, err := solid.TriggerConstantContract(context.Background(), deployTrigReq)
		assertEmptyFailureExt(t, "Solidity.TriggerConstantContract/ref-nil-rawdata", solidNilRawExt, err, apipb.Return_OTHER_ERROR)
		backend.block = refBlock

		// Server-side in-flight cancellation test (Section 6): verify the gRPC server ACTUALLY
		// dispatches into the backend and propagates client cancellation while the backend is blocked!
		for _, tc := range []struct {
			name string
			call func(ctx context.Context) error
		}{
			{"Wallet.TriggerConstantContract", func(ctx context.Context) error { _, err := wallet.TriggerConstantContract(ctx, req); return err }},
			{"Wallet.TriggerContract", func(ctx context.Context) error { _, err := wallet.TriggerContract(ctx, req); return err }},
			{"Wallet.EstimateEnergy", func(ctx context.Context) error { _, err := wallet.EstimateEnergy(ctx, req); return err }},
			{"Solidity.TriggerConstantContract", func(ctx context.Context) error { _, err := solid.TriggerConstantContract(ctx, req); return err }},
			{"Solidity.EstimateEnergy", func(ctx context.Context) error { _, err := solid.EstimateEnergy(ctx, req); return err }},
		} {
			entered := make(chan struct{})
			sawCanceled := make(chan error, 1)
			backend.onCtxCall = func(ctx context.Context) error {
				close(entered)
				<-ctx.Done()
				sawCanceled <- ctx.Err()
				return ctx.Err()
			}
			rpcCtx, cancel := context.WithCancel(context.Background())
			errCh := make(chan error, 1)
			go func() {
				errCh <- tc.call(rpcCtx)
			}()
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				cancel()
				t.Fatalf("%s never reached backend handler", tc.name)
			}
			cancel()
			select {
			case backendErr := <-sawCanceled:
				if !errors.Is(backendErr, context.Canceled) {
					t.Fatalf("%s backend ctx err = %v, want context.Canceled", tc.name, backendErr)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("%s backend did not observe in-flight cancellation", tc.name)
			}
			if rpcErr := <-errCh; status.Code(rpcErr) != codes.Canceled {
				t.Fatalf("%s in-flight canceled RPC err = %v (code=%v), want Canceled", tc.name, rpcErr, status.Code(rpcErr))
			}
		}
		backend.onCtxCall = nil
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

	t.Run("Negative-BlockNum-defaults-on-all-8-RPCs", func(t *testing.T) {
		backend := &solidTestBackend{solidNum: 100}
		conn, _ := startLiveGRPCServer(t, backend, grpcapi.ServerOptions{})
		wallet := apipb.NewWalletClient(conn)
		solid := apipb.NewWalletSolidityClient(conn)
		neg := &apipb.NumberMessage{Num: -1}

		calls := []struct {
			name string
			fn   func() (proto.Message, error)
		}{
			{"Wallet.GetBlockByNum", func() (proto.Message, error) { return wallet.GetBlockByNum(context.Background(), neg) }},
			{"Wallet.GetBlockByNum2", func() (proto.Message, error) { return wallet.GetBlockByNum2(context.Background(), neg) }},
			{"Wallet.GetTransactionCountByBlockNum", func() (proto.Message, error) { return wallet.GetTransactionCountByBlockNum(context.Background(), neg) }},
			{"Wallet.GetTransactionInfoByBlockNum", func() (proto.Message, error) { return wallet.GetTransactionInfoByBlockNum(context.Background(), neg) }},
			{"Solidity.GetBlockByNum", func() (proto.Message, error) { return solid.GetBlockByNum(context.Background(), neg) }},
			{"Solidity.GetBlockByNum2", func() (proto.Message, error) { return solid.GetBlockByNum2(context.Background(), neg) }},
			{"Solidity.GetTransactionCountByBlockNum", func() (proto.Message, error) { return solid.GetTransactionCountByBlockNum(context.Background(), neg) }},
			{"Solidity.GetTransactionInfoByBlockNum", func() (proto.Message, error) { return solid.GetTransactionInfoByBlockNum(context.Background(), neg) }},
		}
		for _, c := range calls {
			got, err := c.fn()
			if err != nil {
				t.Fatalf("%s(-1): %v", c.name, err)
			}
			if count, ok := got.(*apipb.NumberMessage); ok {
				if count.Num != -1 {
					t.Fatalf("%s(-1)=%v", c.name, got)
				}
			} else if proto.Size(got) != 0 {
				t.Fatalf("%s(-1)=%v", c.name, got)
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

type strictSolidGRPCBackend struct {
	*solidTestBackend
	strictSolidErr error
}

func (b *strictSolidGRPCBackend) SolidifiedBlockNumStrict() (uint64, error) {
	if b.strictSolidErr != nil {
		return 0, b.strictSolidErr
	}
	return b.solidTestBackend.SolidifiedBlockNum(), nil
}

// P2-R8-07 + P2-R8-03: Malformed / all-zero gRPC ContractAddress must NEVER
// become contract creation, malformed OwnerAddress sets InvalidOwnerAddress,
// and strict SolidifiedBlockNumStrict errors fail closed across Database & Solidity RPCs.
func TestGRPC_Round9MalformedAddressesAndStrictSolidBound(t *testing.T) {
	validOwner := append([]byte{0x41}, bytes.Repeat([]byte{0x11}, 20)...)
	validContract := append([]byte{0x41}, bytes.Repeat([]byte{0x22}, 20)...)

	backend := &solidTestBackend{
		solidNum: 42,
		testBackend: testBackend{
			constantResult: &tronapi.TriggerResult{
				Result:     []byte{0x01},
				EnergyUsed: 100,
			},
			estimateEnergy: 42000,
		},
	}
	conn, _ := startLiveGRPCServer(t, backend, grpcapi.ServerOptions{})
	wallet := apipb.NewWalletClient(conn)
	solid := apipb.NewWalletSolidityClient(conn)

	// 1. P2-R8-07: Non-empty malformed ContractAddress (21 zero bytes, 2-byte short,
	// wrong-prefix 21 bytes, and 22-byte truncated-to-valid) must fail with
	// CONTRACT_VALIDATE_ERROR and NEVER invoke contract creation or backend execution.
	badContracts := []struct {
		name string
		raw  []byte
	}{
		{"all_zero_21", make([]byte, 21)},
		{"short_2", []byte{0x41, 0x02}},
		{"wrong_prefix_21", append([]byte{0x42}, bytes.Repeat([]byte{0x22}, 20)...)},
		{"too_long_22_suffix_valid", append([]byte{0x99}, validContract...)},
	}
	for _, bc := range badContracts {
		backend.lastCallOpts = tronapi.ContractCallOptions{}
		req := &contractpb.TriggerSmartContract{
			OwnerAddress:    validOwner,
			ContractAddress: bc.raw,
			Data:            []byte{0x60, 0x00, 0x60, 0x00, 0xf3},
		}
		tExt, err := wallet.TriggerContract(context.Background(), req)
		if err != nil || tExt.GetResult().GetResult() || tExt.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR ||
			string(tExt.GetResult().GetMessage()) != "Contract validate error : No contract or not a valid smart contract" {
			t.Fatalf("Wallet.TriggerContract(%s) = (%+v, %v)", bc.name, tExt, err)
		}
		wExt, err := wallet.TriggerConstantContract(context.Background(), req)
		if err != nil || wExt.GetResult().GetResult() || wExt.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR ||
			string(wExt.GetResult().GetMessage()) != "Contract validate error : Smart contract is not exist." {
			t.Fatalf("Wallet.TriggerConstantContract(%s) = (%+v, %v)", bc.name, wExt, err)
		}
		eExt, err := wallet.EstimateEnergy(context.Background(), req)
		if err != nil || eExt.GetResult().GetResult() || eExt.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR ||
			string(eExt.GetResult().GetMessage()) != "Contract validate error : Smart contract is not exist." {
			t.Fatalf("Wallet.EstimateEnergy(%s) = (%+v, %v)", bc.name, eExt, err)
		}
		sExt, err := solid.TriggerConstantContract(context.Background(), req)
		if err != nil || sExt.GetResult().GetResult() || sExt.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR ||
			string(sExt.GetResult().GetMessage()) != "Contract validate error : Smart contract is not exist." {
			t.Fatalf("Solidity.TriggerConstantContract(%s) = (%+v, %v)", bc.name, sExt, err)
		}
		seExt, err := solid.EstimateEnergy(context.Background(), req)
		if err != nil || seExt.GetResult().GetResult() || seExt.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR ||
			string(seExt.GetResult().GetMessage()) != "Contract validate error : Smart contract is not exist." {
			t.Fatalf("Solidity.EstimateEnergy(%s) = (%+v, %v)", bc.name, seExt, err)
		}
		if backend.lastCallOpts.NonEmptyContractAddress {
			t.Fatalf("malformed contract address %s reached backend unexpectedly", bc.name)
		}
	}

	// 2. P2-R8-07: Malformed OwnerAddress forwards InvalidOwnerAddress=true to backend.
	for _, badOwner := range [][]byte{
		append([]byte{0x42}, bytes.Repeat([]byte{0x11}, 20)...),
		append([]byte{0x99}, validOwner...),
		{0x41, 0x01},
	} {
		backend.lastCallOpts = tronapi.ContractCallOptions{}
		req := &contractpb.TriggerSmartContract{
			OwnerAddress:    badOwner,
			ContractAddress: validContract,
			CallValue:       10,
		}
		if _, err := wallet.TriggerConstantContract(context.Background(), req); err != nil {
			t.Fatalf("TriggerConstantContract malformed owner: %v", err)
		}
		if !backend.lastCallOpts.InvalidOwnerAddress || !backend.lastCallOpts.NonEmptyContractAddress || !bytes.Equal(backend.lastCallOpts.RawOwnerAddress, badOwner) {
			t.Fatalf("malformed owner %x opts = %+v, want InvalidOwnerAddress=true NonEmptyContractAddress=true RawOwnerAddress=%x", badOwner, backend.lastCallOpts, badOwner)
		}
	}

	// 3. P2-R8-03: SolidifiedBlockNumStrict error fails closed across Database & Solidity servers.
	strictBackend := &strictSolidGRPCBackend{
		solidTestBackend: &solidTestBackend{
			solidNum: 42,
			testBackend: testBackend{
				block: types.NewBlockFromPB(&corepb.Block{
					BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 42}},
				}),
			},
		},
		strictSolidErr: errors.New("settle head state snapshot: injected sticky commit failure"),
	}
	sConn, _ := startLiveGRPCServer(t, strictBackend, grpcapi.ServerOptions{})
	dbClient := apipb.NewDatabaseClient(sConn)
	solidClient := apipb.NewWalletSolidityClient(sConn)

	if _, err := dbClient.GetDynamicProperties(context.Background(), &apipb.EmptyMessage{}); status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "injected sticky commit failure") {
		t.Fatalf("Database.GetDynamicProperties = %v, want Internal with sticky commit error", err)
	}
	if _, err := solidClient.GetNowBlock(context.Background(), &apipb.EmptyMessage{}); status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "injected sticky commit failure") {
		t.Fatalf("Solidity.GetNowBlock = %v, want Internal with sticky commit error", err)
	}
	if _, err := solidClient.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: ""}); status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "injected sticky commit failure") {
		t.Fatalf("Solidity.GetBlock = %v, want Internal with sticky commit error", err)
	}
	if _, err := solidClient.GetAccount(context.Background(), &corepb.Account{Address: validOwner}); status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "injected sticky commit failure") {
		t.Fatalf("Solidity.GetAccount = %v, want Internal with sticky commit error", err)
	}
	validReq := &contractpb.TriggerSmartContract{OwnerAddress: validOwner, ContractAddress: validContract}
	if ext, err := solidClient.TriggerConstantContract(context.Background(), validReq); err != nil || ext.GetResult().GetResult() || ext.GetResult().GetCode() != apipb.Return_OTHER_ERROR {
		t.Fatalf("Solidity.TriggerConstantContract(strict solid err) = (%+v, %v), want OTHER_ERROR", ext, err)
	}
	if est, err := solidClient.EstimateEnergy(context.Background(), validReq); err != nil || est.GetResult().GetResult() || est.GetResult().GetCode() != apipb.Return_OTHER_ERROR {
		t.Fatalf("Solidity.EstimateEnergy(strict solid err) = (%+v, %v), want OTHER_ERROR", est, err)
	}
	// P2-R9-03(b): Absent tx lookup on Solidity MUST resolve strict solid bound FIRST (returning codes.Internal, NOT codes.NotFound!).
	absentHash := bytes.Repeat([]byte{0xab}, 32)
	if _, err := solidClient.GetTransactionById(context.Background(), &apipb.BytesMessage{Value: absentHash}); status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "injected sticky commit failure") {
		t.Fatalf("Solidity.GetTransactionById(absent + strict solid err) = %v, want Internal with sticky commit error", err)
	}
	if _, err := solidClient.GetTransactionInfoById(context.Background(), &apipb.BytesMessage{Value: absentHash}); status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "injected sticky commit failure") {
		t.Fatalf("Solidity.GetTransactionInfoById(absent + strict solid err) = %v, want Internal with sticky commit error", err)
	}
}

// P2-R21-01 + P2-R21-02 + P2-R21-03: Canonical Java tx/header normalization across gRPC
// signweight/approvedlist, GetTransactionListFromPending, GetTransactionById (Wallet + Solidity),
// and block/reference endpoints across Wallet, WalletSolidity, and Database.
func TestGRPC_Round22CanonicalTxAndBlockHeaderNormalization(t *testing.T) {
	const (
		ncTxHex          = "0a087002f80101f00102"
		wantNormTxRawHex = "7002f00102f80101"
		wantNCTxIDHex    = "957d1274e792606da4d0b4fae3cae18fadff6dc379e24532d9618c722d608103"
		absentRawTxHex   = "2a10e201050a015a1001e201050a01411002"
		wantEmptyTxIDHex = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
		ncHdrHex         = "0a093805f80101f0018200"
		wantNormHdrHex   = "3805f00102f80101"
		wantCanonBlkID   = "0000000000000005767e6585c9f4bc432c5e33fcf4e454cb385bbc3dc4da25b3"
	)

	ncTxBytes, _ := hex.DecodeString(ncTxHex)
	var ncTx corepb.Transaction
	if err := proto.Unmarshal(ncTxBytes, &ncTx); err != nil {
		t.Fatalf("unmarshal ncTx: %v", err)
	}
	absentBytes, _ := hex.DecodeString(absentRawTxHex)
	var absentTx corepb.Transaction
	if err := proto.Unmarshal(absentBytes, &absentTx); err != nil {
		t.Fatalf("unmarshal absentTx: %v", err)
	}
	ncHdrBytes, _ := hex.DecodeString(ncHdrHex)
	var ncHdr corepb.BlockHeader
	if err := proto.Unmarshal(ncHdrBytes, &ncHdr); err != nil {
		t.Fatalf("unmarshal ncHdr: %v", err)
	}
	ncBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &ncHdr,
		Transactions: []*corepb.Transaction{&ncTx},
	})

	// Build a signed TransferContract carrying reordered unknown fields (f80101f00102) on RawData
	// where the signature signs the CANONICAL Java raw_data SHA-256 digest!
	privKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	ownerAddr := crypto.PubkeyToAddress(&privKey.PublicKey)
	toAddr := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x33}, 20)...))
	paramAny, err := anypb.New(&contractpb.TransferContract{
		OwnerAddress: ownerAddr.Bytes(),
		ToAddress:    toAddr.Bytes(),
		Amount:       100,
	})
	if err != nil {
		t.Fatalf("anypb.New: %v", err)
	}
	signedRaw := &corepb.TransactionRaw{
		Timestamp:  777,
		Expiration: 888,
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TransferContract,
			Parameter: paramAny,
		}},
	}
	unknownReordered, _ := hex.DecodeString("f80101f00102")
	signedRaw.ProtoReflect().SetUnknown(unknownReordered)
	canonSignedRaw, err := types.CanonicalJavaTransactionRawBytes(signedRaw)
	if err != nil {
		t.Fatalf("CanonicalJavaTransactionRawBytes: %v", err)
	}
	canonSignedHash := sha256.Sum256(canonSignedRaw)
	sig, err := crypto.Sign(canonSignedHash[:], privKey)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	signedNCTx := &corepb.Transaction{
		RawData:   signedRaw,
		Signature: [][]byte{sig},
	}

	canonBlkHash := common.HexToHash(wantCanonBlkID)
	canonTxHash := common.HexToHash(wantNCTxIDHex)
	backend := &solidTestBackend{
		solidNum:   5,
		txBlockNum: 5,
		txBlockOK:  true,
		txAt:       proto.Clone(&ncTx).(*corepb.Transaction),
		testBackend: testBackend{
			block:       ncBlock,
			blocksByNum: map[uint64]*types.Block{5: ncBlock},
			blocks:      []*types.Block{ncBlock},
			tx:          proto.Clone(&ncTx).(*corepb.Transaction),
			pendingTxs:  []*corepb.Transaction{proto.Clone(&ncTx).(*corepb.Transaction), &absentTx},
			account:     types.NewAccountFromPB(&corepb.Account{Address: ownerAddr.Bytes(), Balance: 1_000_000}),
		},
	}

	conn, _ := startLiveGRPCServer(t, backend, grpcapi.ServerOptions{})
	wallet := apipb.NewWalletClient(conn)
	solid := apipb.NewWalletSolidityClient(conn)
	dbClient := apipb.NewDatabaseClient(conn)

	// 1. P2-R21-01: GetTransactionListFromPending hashes non-canonical AND absent-RawData txs canonically.
	pendingResp, err := wallet.GetTransactionListFromPending(context.Background(), &apipb.EmptyMessage{})
	if err != nil {
		t.Fatalf("GetTransactionListFromPending: %v", err)
	}
	if len(pendingResp.GetTxId()) != 2 || pendingResp.GetTxId()[0] != wantNCTxIDHex || pendingResp.GetTxId()[1] != wantEmptyTxIDHex {
		t.Fatalf("P2-R21-01 GetTransactionListFromPending = %v, want [%s, %s]", pendingResp.GetTxId(), wantNCTxIDHex, wantEmptyTxIDHex)
	}

	// 2. P2-R21-01: GetTransactionSignWeight & GetTransactionApprovedList recover signer against
	// canonical digest, emit canonical Txid, and normalize returned Transaction.RawData.
	swSigned, err := wallet.GetTransactionSignWeight(context.Background(), signedNCTx)
	if err != nil {
		t.Fatalf("GetTransactionSignWeight(signed): %v", err)
	}
	if swSigned.GetResult().GetCode() != apipb.TransactionSignWeight_Result_ENOUGH_PERMISSION ||
		swSigned.GetCurrentWeight() != 1 ||
		len(swSigned.GetApprovedList()) != 1 || !bytes.Equal(swSigned.GetApprovedList()[0], ownerAddr.Bytes()) ||
		!bytes.Equal(swSigned.GetTransaction().GetTxid(), canonSignedHash[:]) {
		t.Fatalf("P2-R21-01 GetTransactionSignWeight(signed) = %+v, want ENOUGH_PERMISSION + owner + canonical txid", swSigned)
	}
	gotSWRaw, _ := proto.Marshal(swSigned.GetTransaction().GetTransaction().GetRawData())
	if !bytes.Equal(gotSWRaw, canonSignedRaw) {
		t.Fatalf("P2-R21-01 GetTransactionSignWeight returned un-normalized RawData %x, want %x", gotSWRaw, canonSignedRaw)
	}

	alSigned, err := wallet.GetTransactionApprovedList(context.Background(), signedNCTx)
	if err != nil {
		t.Fatalf("GetTransactionApprovedList(signed): %v", err)
	}
	if alSigned.GetResult().GetCode() != apipb.TransactionApprovedList_Result_SUCCESS ||
		len(alSigned.GetApprovedList()) != 1 || !bytes.Equal(alSigned.GetApprovedList()[0], ownerAddr.Bytes()) ||
		!bytes.Equal(alSigned.GetTransaction().GetTxid(), canonSignedHash[:]) {
		t.Fatalf("P2-R21-01 GetTransactionApprovedList(signed) = %+v, want SUCCESS + owner + canonical txid", alSigned)
	}
	gotALRaw, _ := proto.Marshal(alSigned.GetTransaction().GetTransaction().GetRawData())
	if !bytes.Equal(gotALRaw, canonSignedRaw) {
		t.Fatalf("P2-R21-01 GetTransactionApprovedList returned un-normalized RawData %x, want %x", gotALRaw, canonSignedRaw)
	}

	// Bare 0a087002f80101f00102 also emits canonical Txid 957d1274... & normalized 7002f00102f80101.
	swBare, err := wallet.GetTransactionSignWeight(context.Background(), &ncTx)
	if err != nil {
		t.Fatalf("GetTransactionSignWeight(bare): %v", err)
	}
	if hex.EncodeToString(swBare.GetTransaction().GetTxid()) != wantNCTxIDHex {
		t.Fatalf("P2-R21-01 GetTransactionSignWeight(bare) txid = %x, want %s", swBare.GetTransaction().GetTxid(), wantNCTxIDHex)
	}
	gotBareRaw, _ := proto.Marshal(swBare.GetTransaction().GetTransaction().GetRawData())
	if hex.EncodeToString(gotBareRaw) != wantNormTxRawHex {
		t.Fatalf("P2-R21-01 GetTransactionSignWeight(bare) raw = %x, want %s", gotBareRaw, wantNormTxRawHex)
	}

	// P2-R22-01: Absent raw_data fixture (2a10e201050a015a1001e201050a01411002) MUST populate
	// TransactionExtention with canonical Txid = SHA-256("") = e3b0c442... before returning
	// OTHER_ERROR / "Invalid transaction: no valid contract", while still validating
	// signature lengths beforehand.
	swAbsent, err := wallet.GetTransactionSignWeight(context.Background(), &absentTx)
	if err != nil {
		t.Fatalf("GetTransactionSignWeight(absent raw_data): %v", err)
	}
	if swAbsent.GetTransaction() == nil ||
		!swAbsent.GetTransaction().GetResult().GetResult() ||
		swAbsent.GetTransaction().GetResult().GetCode() != apipb.Return_SUCCESS ||
		hex.EncodeToString(swAbsent.GetTransaction().GetTxid()) != wantEmptyTxIDHex ||
		swAbsent.GetResult().GetCode() != apipb.TransactionSignWeight_Result_OTHER_ERROR ||
		swAbsent.GetResult().GetMessage() != "Invalid transaction: no valid contract" {
		t.Fatalf("P2-R22-01 GetTransactionSignWeight(absent raw_data) = %+v, want ext txid=%s + no valid contract", swAbsent, wantEmptyTxIDHex)
	}
	alAbsent, err := wallet.GetTransactionApprovedList(context.Background(), &absentTx)
	if err != nil {
		t.Fatalf("GetTransactionApprovedList(absent raw_data): %v", err)
	}
	if alAbsent.GetTransaction() == nil ||
		!alAbsent.GetTransaction().GetResult().GetResult() ||
		alAbsent.GetTransaction().GetResult().GetCode() != apipb.Return_SUCCESS ||
		hex.EncodeToString(alAbsent.GetTransaction().GetTxid()) != wantEmptyTxIDHex ||
		alAbsent.GetResult().GetCode() != apipb.TransactionApprovedList_Result_OTHER_ERROR ||
		alAbsent.GetResult().GetMessage() != "Invalid transaction: no valid contract" {
		t.Fatalf("P2-R22-01 GetTransactionApprovedList(absent raw_data) = %+v, want ext txid=%s + no valid contract", alAbsent, wantEmptyTxIDHex)
	}
	// Signature length validation still runs BEFORE constructing TransactionExtention.
	absentBadSig := proto.Clone(&absentTx).(*corepb.Transaction)
	absentBadSig.Signature = [][]byte{{0x01, 0x02, 0x03}}
	swAbsentBadSig, err := wallet.GetTransactionSignWeight(context.Background(), absentBadSig)
	if err != nil {
		t.Fatalf("GetTransactionSignWeight(absent + bad sig): %v", err)
	}
	if swAbsentBadSig.GetResult().GetCode() != apipb.TransactionSignWeight_Result_SIGNATURE_FORMAT_ERROR || swAbsentBadSig.GetTransaction() != nil {
		t.Fatalf("P2-R22-01 GetTransactionSignWeight(absent + bad sig) = %+v, want SIGNATURE_FORMAT_ERROR with nil ext", swAbsentBadSig)
	}
	alAbsentBadSig, err := wallet.GetTransactionApprovedList(context.Background(), absentBadSig)
	if err != nil {
		t.Fatalf("GetTransactionApprovedList(absent + bad sig): %v", err)
	}
	if alAbsentBadSig.GetResult().GetCode() != apipb.TransactionApprovedList_Result_SIGNATURE_FORMAT_ERROR || alAbsentBadSig.GetTransaction() != nil {
		t.Fatalf("P2-R22-01 GetTransactionApprovedList(absent + bad sig) = %+v, want SIGNATURE_FORMAT_ERROR with nil ext", alAbsentBadSig)
	}

	// 3. P2-R21-02: Wallet & Solidity GetTransactionById normalize returned tx bytes.
	wTx, err := wallet.GetTransactionById(context.Background(), &apipb.BytesMessage{Value: canonTxHash[:]})
	if err != nil {
		t.Fatalf("Wallet.GetTransactionById: %v", err)
	}
	gotWTxRaw, _ := proto.Marshal(wTx.GetRawData())
	if hex.EncodeToString(gotWTxRaw) != wantNormTxRawHex {
		t.Fatalf("P2-R21-02 Wallet.GetTransactionById raw = %x, want %s", gotWTxRaw, wantNormTxRawHex)
	}
	sTx, err := solid.GetTransactionById(context.Background(), &apipb.BytesMessage{Value: canonTxHash[:]})
	if err != nil {
		t.Fatalf("Solidity.GetTransactionById: %v", err)
	}
	gotSTxRaw, _ := proto.Marshal(sTx.GetRawData())
	if hex.EncodeToString(gotSTxRaw) != wantNormTxRawHex {
		t.Fatalf("P2-R21-02 Solidity.GetTransactionById raw = %x, want %s", gotSTxRaw, wantNormTxRawHex)
	}

	// 4. P2-R21-03: BlockHeader + BlockID + Transaction normalization across Wallet, Solidity, and Database.
	assertNormBlockProto := func(label string, b *corepb.Block) {
		t.Helper()
		hdrRaw, _ := proto.Marshal(b.GetBlockHeader().GetRawData())
		if hex.EncodeToString(hdrRaw) != wantNormHdrHex {
			t.Fatalf("P2-R21-03 %s header raw = %x, want %s", label, hdrRaw, wantNormHdrHex)
		}
		if len(b.GetTransactions()) != 1 {
			t.Fatalf("P2-R21-03 %s tx count = %d, want 1", label, len(b.GetTransactions()))
		}
		txRaw, _ := proto.Marshal(b.GetTransactions()[0].GetRawData())
		if hex.EncodeToString(txRaw) != wantNormTxRawHex {
			t.Fatalf("P2-R21-03 %s tx raw = %x, want %s", label, txRaw, wantNormTxRawHex)
		}
	}
	assertNormBlockExt := func(label string, ext *apipb.BlockExtention) {
		t.Helper()
		if hex.EncodeToString(ext.GetBlockid()) != wantCanonBlkID {
			t.Fatalf("P2-R21-03 %s blockid = %x, want %s", label, ext.GetBlockid(), wantCanonBlkID)
		}
		hdrRaw, _ := proto.Marshal(ext.GetBlockHeader().GetRawData())
		if hex.EncodeToString(hdrRaw) != wantNormHdrHex {
			t.Fatalf("P2-R21-03 %s header raw = %x, want %s", label, hdrRaw, wantNormHdrHex)
		}
		if len(ext.GetTransactions()) != 1 || hex.EncodeToString(ext.GetTransactions()[0].GetTxid()) != wantNCTxIDHex {
			t.Fatalf("P2-R21-03 %s txs = %+v, want 1 tx with id %s", label, ext.GetTransactions(), wantNCTxIDHex)
		}
	}

	if b, err := wallet.GetNowBlock(context.Background(), &apipb.EmptyMessage{}); err != nil {
		t.Fatalf("Wallet.GetNowBlock: %v", err)
	} else {
		assertNormBlockProto("Wallet.GetNowBlock", b)
	}
	if b, err := wallet.GetBlockByNum(context.Background(), &apipb.NumberMessage{Num: 5}); err != nil {
		t.Fatalf("Wallet.GetBlockByNum: %v", err)
	} else {
		assertNormBlockProto("Wallet.GetBlockByNum", b)
	}
	if b, err := wallet.GetBlockById(context.Background(), &apipb.BytesMessage{Value: canonBlkHash[:]}); err != nil {
		t.Fatalf("Wallet.GetBlockById: %v", err)
	} else {
		assertNormBlockProto("Wallet.GetBlockById", b)
	}
	if ext, err := wallet.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: "5", Detail: true}); err != nil {
		t.Fatalf("Wallet.GetBlock: %v", err)
	} else {
		assertNormBlockExt("Wallet.GetBlock", ext)
	}
	if list, err := wallet.GetBlockByLimitNext(context.Background(), &apipb.BlockLimit{StartNum: 5, EndNum: 6}); err != nil || len(list.GetBlock()) != 1 {
		t.Fatalf("Wallet.GetBlockByLimitNext = (%+v, %v)", list, err)
	} else {
		assertNormBlockProto("Wallet.GetBlockByLimitNext", list.GetBlock()[0])
	}
	if list2, err := wallet.GetBlockByLimitNext2(context.Background(), &apipb.BlockLimit{StartNum: 5, EndNum: 6}); err != nil || len(list2.GetBlock()) != 1 {
		t.Fatalf("Wallet.GetBlockByLimitNext2 = (%+v, %v)", list2, err)
	} else {
		assertNormBlockExt("Wallet.GetBlockByLimitNext2", list2.GetBlock()[0])
	}
	if list, err := wallet.GetBlockByLatestNum(context.Background(), &apipb.NumberMessage{Num: 1}); err != nil || len(list.GetBlock()) != 1 {
		t.Fatalf("Wallet.GetBlockByLatestNum = (%+v, %v)", list, err)
	} else {
		assertNormBlockProto("Wallet.GetBlockByLatestNum", list.GetBlock()[0])
	}
	if list2, err := wallet.GetBlockByLatestNum2(context.Background(), &apipb.NumberMessage{Num: 1}); err != nil || len(list2.GetBlock()) != 1 {
		t.Fatalf("Wallet.GetBlockByLatestNum2 = (%+v, %v)", list2, err)
	} else {
		assertNormBlockExt("Wallet.GetBlockByLatestNum2", list2.GetBlock()[0])
	}
	if b, err := solid.GetNowBlock(context.Background(), &apipb.EmptyMessage{}); err != nil {
		t.Fatalf("Solidity.GetNowBlock: %v", err)
	} else {
		assertNormBlockProto("Solidity.GetNowBlock", b)
	}
	if b, err := solid.GetBlockByNum(context.Background(), &apipb.NumberMessage{Num: 5}); err != nil {
		t.Fatalf("Solidity.GetBlockByNum: %v", err)
	} else {
		assertNormBlockProto("Solidity.GetBlockByNum", b)
	}
	if ext, err := solid.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: "5", Detail: true}); err != nil {
		t.Fatalf("Solidity.GetBlock: %v", err)
	} else {
		assertNormBlockExt("Solidity.GetBlock", ext)
	}
	if ref, err := dbClient.GetBlockReference(context.Background(), &apipb.EmptyMessage{}); err != nil {
		t.Fatalf("Database.GetBlockReference: %v", err)
	} else if ref.GetBlockNum() != 5 || hex.EncodeToString(ref.GetBlockHash()) != wantCanonBlkID {
		t.Fatalf("P2-R21-03 Database.GetBlockReference = (num=%d, hash=%x), want (5, %s)", ref.GetBlockNum(), ref.GetBlockHash(), wantCanonBlkID)
	}
	if b, err := dbClient.GetNowBlock(context.Background(), &apipb.EmptyMessage{}); err != nil {
		t.Fatalf("Database.GetNowBlock: %v", err)
	} else {
		assertNormBlockProto("Database.GetNowBlock", b)
	}
	if b, err := dbClient.GetBlockByNum(context.Background(), &apipb.NumberMessage{Num: 5}); err != nil {
		t.Fatalf("Database.GetBlockByNum: %v", err)
	} else {
		assertNormBlockProto("Database.GetBlockByNum", b)
	}
}
