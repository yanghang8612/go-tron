package grpcapi

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (s *Server) buildContractTx(ct corepb.Transaction_Contract_ContractType, msg proto.Message) (*corepb.Transaction, error) {
	if msg == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	tx, err := s.backend.BuildContractTransaction(ct, msg, 0)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return tx, nil
}

func (s *Server) buildContractTxExt(ct corepb.Transaction_Contract_ContractType, msg proto.Message) (*apipb.TransactionExtention, error) {
	if msg == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	tx, err := s.backend.BuildContractTransaction(ct, msg, 0)
	if err != nil {
		var cve *tronapi.ContractValidateError
		if errors.As(err, &cve) {
			return &apipb.TransactionExtention{
				Result: &apipb.Return{
					Result:  false,
					Code:    apipb.Return_CONTRACT_VALIDATE_ERROR,
					Message: []byte(cve.Error()),
				},
			}, nil
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	return txToExtention(tx), nil
}

// ── Account & Permission Transaction Builders ────────────────────────────────

func (s *Server) CreateAccount(_ context.Context, in *contractpb.AccountCreateContract) (*corepb.Transaction, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTx(corepb.Transaction_Contract_AccountCreateContract, in)
}

func (s *Server) CreateAccount2(_ context.Context, in *contractpb.AccountCreateContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_AccountCreateContract, in)
}

func (s *Server) UpdateAccount(_ context.Context, in *contractpb.AccountUpdateContract) (*corepb.Transaction, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTx(corepb.Transaction_Contract_AccountUpdateContract, in)
}

func (s *Server) UpdateAccount2(_ context.Context, in *contractpb.AccountUpdateContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_AccountUpdateContract, in)
}

func (s *Server) SetAccountId(_ context.Context, in *contractpb.SetAccountIdContract) (*corepb.Transaction, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTx(corepb.Transaction_Contract_SetAccountIdContract, in)
}

func (s *Server) AccountPermissionUpdate(_ context.Context, in *contractpb.AccountPermissionUpdateContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_AccountPermissionUpdateContract, in)
}

// ── Witness, Voting & Brokerage Transaction Builders ─────────────────────────

func (s *Server) CreateWitness(_ context.Context, in *contractpb.WitnessCreateContract) (*corepb.Transaction, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTx(corepb.Transaction_Contract_WitnessCreateContract, in)
}

func (s *Server) CreateWitness2(_ context.Context, in *contractpb.WitnessCreateContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_WitnessCreateContract, in)
}

func (s *Server) UpdateWitness(_ context.Context, in *contractpb.WitnessUpdateContract) (*corepb.Transaction, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTx(corepb.Transaction_Contract_WitnessUpdateContract, in)
}

func (s *Server) UpdateWitness2(_ context.Context, in *contractpb.WitnessUpdateContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_WitnessUpdateContract, in)
}

func (s *Server) VoteWitnessAccount(_ context.Context, in *contractpb.VoteWitnessContract) (*corepb.Transaction, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTx(corepb.Transaction_Contract_VoteWitnessContract, in)
}

func (s *Server) WithdrawBalance(_ context.Context, in *contractpb.WithdrawBalanceContract) (*corepb.Transaction, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTx(corepb.Transaction_Contract_WithdrawBalanceContract, in)
}

func (s *Server) WithdrawBalance2(_ context.Context, in *contractpb.WithdrawBalanceContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_WithdrawBalanceContract, in)
}

func (s *Server) UpdateBrokerage(_ context.Context, in *contractpb.UpdateBrokerageContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_UpdateBrokerageContract, in)
}

// ── Stake V1 Transaction Builders ────────────────────────────────────────────

func (s *Server) FreezeBalance(_ context.Context, in *contractpb.FreezeBalanceContract) (*corepb.Transaction, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTx(corepb.Transaction_Contract_FreezeBalanceContract, in)
}

func (s *Server) FreezeBalance2(_ context.Context, in *contractpb.FreezeBalanceContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_FreezeBalanceContract, in)
}

func (s *Server) UnfreezeBalance(_ context.Context, in *contractpb.UnfreezeBalanceContract) (*corepb.Transaction, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTx(corepb.Transaction_Contract_UnfreezeBalanceContract, in)
}

func (s *Server) UnfreezeBalance2(_ context.Context, in *contractpb.UnfreezeBalanceContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_UnfreezeBalanceContract, in)
}

// ── TRC10 Asset Transaction Builders ─────────────────────────────────────────

func (s *Server) CreateAssetIssue(_ context.Context, in *contractpb.AssetIssueContract) (*corepb.Transaction, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTx(corepb.Transaction_Contract_AssetIssueContract, in)
}

func (s *Server) CreateAssetIssue2(_ context.Context, in *contractpb.AssetIssueContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_AssetIssueContract, in)
}

func (s *Server) TransferAsset(_ context.Context, in *contractpb.TransferAssetContract) (*corepb.Transaction, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTx(corepb.Transaction_Contract_TransferAssetContract, in)
}

func (s *Server) TransferAsset2(_ context.Context, in *contractpb.TransferAssetContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_TransferAssetContract, in)
}

func (s *Server) ParticipateAssetIssue(_ context.Context, in *contractpb.ParticipateAssetIssueContract) (*corepb.Transaction, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTx(corepb.Transaction_Contract_ParticipateAssetIssueContract, in)
}

func (s *Server) ParticipateAssetIssue2(_ context.Context, in *contractpb.ParticipateAssetIssueContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_ParticipateAssetIssueContract, in)
}

func (s *Server) UnfreezeAsset(_ context.Context, in *contractpb.UnfreezeAssetContract) (*corepb.Transaction, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTx(corepb.Transaction_Contract_UnfreezeAssetContract, in)
}

func (s *Server) UnfreezeAsset2(_ context.Context, in *contractpb.UnfreezeAssetContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_UnfreezeAssetContract, in)
}

func (s *Server) UpdateAsset(_ context.Context, in *contractpb.UpdateAssetContract) (*corepb.Transaction, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTx(corepb.Transaction_Contract_UpdateAssetContract, in)
}

func (s *Server) UpdateAsset2(_ context.Context, in *contractpb.UpdateAssetContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_UpdateAssetContract, in)
}

// ── Smart Contract & Storage Transaction Builders ────────────────────────────

func (s *Server) UpdateSetting(_ context.Context, in *contractpb.UpdateSettingContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_UpdateSettingContract, in)
}

func (s *Server) UpdateEnergyLimit(_ context.Context, in *contractpb.UpdateEnergyLimitContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_UpdateEnergyLimitContract, in)
}

func (s *Server) ClearContractABI(_ context.Context, in *contractpb.ClearABIContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_ClearABIContract, in)
}

// ── DEX Exchange & Market Transaction Builders ───────────────────────────────

func (s *Server) ExchangeCreate(_ context.Context, in *contractpb.ExchangeCreateContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_ExchangeCreateContract, in)
}

func (s *Server) ExchangeInject(_ context.Context, in *contractpb.ExchangeInjectContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_ExchangeInjectContract, in)
}

func (s *Server) ExchangeWithdraw(_ context.Context, in *contractpb.ExchangeWithdrawContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_ExchangeWithdrawContract, in)
}

func (s *Server) ExchangeTransaction(_ context.Context, in *contractpb.ExchangeTransactionContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_ExchangeTransactionContract, in)
}

func (s *Server) MarketSellAsset(_ context.Context, in *contractpb.MarketSellAssetContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_MarketSellAssetContract, in)
}

func (s *Server) MarketCancelOrder(_ context.Context, in *contractpb.MarketCancelOrderContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_MarketCancelOrderContract, in)
}

// CreateCommonTransaction mirrors java-tron's RpcApiService.createCommonTransaction:
// extracts the single contract from request.RawData.Contract[0] and builds an
// unsigned transaction with current head reference block and expiration.
func (s *Server) CreateCommonTransaction(_ context.Context, in *corepb.Transaction) (*apipb.TransactionExtention, error) {
	if in == nil || in.RawData == nil || len(in.RawData.Contract) != 1 {
		count := 0
		if in != nil && in.RawData != nil {
			count = len(in.RawData.Contract)
		}
		msg := "Contract not exist"
		if count > 1 {
			msg = fmt.Sprintf("Contract size is %d, expected 1", count)
		}
		return &apipb.TransactionExtention{
			Result: &apipb.Return{
				Result:  false,
				Code:    apipb.Return_CONTRACT_VALIDATE_ERROR,
				Message: []byte(msg),
			},
		}, nil
	}
	c := in.RawData.Contract[0]
	if c == nil || c.Parameter == nil {
		return &apipb.TransactionExtention{
			Result: &apipb.Return{
				Result:  false,
				Code:    apipb.Return_CONTRACT_VALIDATE_ERROR,
				Message: []byte("Contract parameter required"),
			},
		}, nil
	}
	inner, err := tronapi.NewContractMessage(c.Type)
	if err != nil {
		return &apipb.TransactionExtention{
			Result: &apipb.Return{
				Result:  false,
				Code:    apipb.Return_CONTRACT_VALIDATE_ERROR,
				Message: []byte(err.Error()),
			},
		}, nil
	}
	if err := proto.Unmarshal(c.Parameter.Value, inner); err != nil {
		return &apipb.TransactionExtention{
			Result: &apipb.Return{
				Result:  false,
				Code:    apipb.Return_CONTRACT_VALIDATE_ERROR,
				Message: []byte(err.Error()),
			},
		}, nil
	}
	if in.RawData.FeeLimit < 0 {
		return &apipb.TransactionExtention{
			Result: &apipb.Return{
				Result:  false,
				Code:    apipb.Return_CONTRACT_VALIDATE_ERROR,
				Message: []byte("fee_limit must be non-negative"),
			},
		}, nil
	}
	tx, err := s.backend.BuildContractTransaction(c.Type, inner, in.RawData.FeeLimit)
	if err != nil {
		code := apipb.Return_OTHER_ERROR
		var cve *tronapi.ContractValidateError
		if errors.As(err, &cve) {
			code = apipb.Return_CONTRACT_VALIDATE_ERROR
		}
		return &apipb.TransactionExtention{
			Result: &apipb.Return{
				Result:  false,
				Code:    code,
				Message: []byte(err.Error()),
			},
		}, nil
	}
	if c.PermissionId > 0 && tx.RawData != nil && len(tx.RawData.Contract) > 0 {
		tx.RawData.Contract[0].PermissionId = c.PermissionId
	}
	if len(in.RawData.Data) > 0 && tx.RawData != nil {
		tx.RawData.Data = append([]byte(nil), in.RawData.Data...)
	}
	return txToExtention(tx), nil
}

// ── Missing Query & Multi-Sig Helpers ────────────────────────────────────────

func (s *Server) GetAccountNet(_ context.Context, in *corepb.Account) (*apipb.AccountNetMessage, error) {
	if in == nil || len(in.Address) == 0 {
		return nil, status.Error(codes.InvalidArgument, "address required")
	}
	addr := common.BytesToAddress(in.Address)
	netMsg, err := s.backend.GetAccountNet(addr)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if netMsg == nil {
		return &apipb.AccountNetMessage{}, nil
	}
	return netMsg, nil
}

func parseProposalIDMessage(in *apipb.BytesMessage) (int64, error) {
	if in == nil || len(in.Value) == 0 {
		return 0, fmt.Errorf("proposal id required")
	}
	if exchangeIDValueLooksText(in.Value) {
		id, err := strconv.ParseInt(strings.TrimSpace(string(in.Value)), 10, 64)
		if err != nil || id <= 0 {
			return 0, fmt.Errorf("proposal id must be numeric")
		}
		return id, nil
	}
	if len(in.Value) > 8 {
		return 0, fmt.Errorf("proposal id must be numeric")
	}
	var buf [8]byte
	copy(buf[8-len(in.Value):], in.Value)
	id := int64(binary.BigEndian.Uint64(buf[:]))
	if id <= 0 {
		return 0, fmt.Errorf("proposal id must be positive")
	}
	return id, nil
}

func proposalStateFromString(s string) corepb.Proposal_State {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "APPROVED":
		return corepb.Proposal_APPROVED
	case "DISAPPROVED":
		return corepb.Proposal_DISAPPROVED
	case "CANCELED":
		return corepb.Proposal_CANCELED
	default:
		return corepb.Proposal_PENDING
	}
}

func proposalLookupNotFound(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(strings.TrimSpace(err.Error()))
	return strings.Contains(msg, "not found")
}

func proposalInfoToPB(p *tronapi.ProposalInfo) *corepb.Proposal {
	if p == nil {
		return nil
	}
	approvals := make([][]byte, len(p.Approvals))
	for i, a := range p.Approvals {
		approvals[i] = common.FromHex(a)
	}
	params := make(map[int64]int64, len(p.Parameters))
	for _, e := range p.Parameters {
		params[e.Key] = e.Value
	}
	return &corepb.Proposal{
		ProposalId:      p.ProposalID,
		ProposerAddress: common.FromHex(p.ProposerAddress),
		Parameters:      params,
		ExpirationTime:  p.ExpirationTime,
		CreateTime:      p.CreateTime,
		Approvals:       approvals,
		State:           proposalStateFromString(p.State),
	}
}

func (s *Server) GetProposalById(_ context.Context, in *apipb.BytesMessage) (*corepb.Proposal, error) {
	id, err := parseProposalIDMessage(in)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	p, err := s.backend.GetProposalByID(id)
	if err != nil {
		if proposalLookupNotFound(err) {
			return nil, status.Error(codes.NotFound, "proposal not found")
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	if p == nil {
		return nil, status.Error(codes.NotFound, "proposal not found")
	}
	return proposalInfoToPB(p), nil
}

func (s *Server) GetTransactionApprovedList(_ context.Context, in *corepb.Transaction) (*apipb.TransactionApprovedList, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "transaction required")
	}
	return tronapi.EvaluateTransactionApprovedList(s.backend, in), nil
}

func decodePendingTxIDMessage(raw []byte) (string, error) {
	if len(raw) == 0 {
		return "", fmt.Errorf("transaction hash required")
	}
	// Accept raw 32-byte hash as well as java-tron's standard 64-byte UTF-8 hex
	// BytesMessage payload (with optional 0x prefix).
	if len(raw) == 32 {
		return hex.EncodeToString(raw), nil
	}
	s := strings.TrimSpace(string(raw))
	s = strings.TrimPrefix(strings.TrimPrefix(s, "0x"), "0X")
	if len(s) == 64 {
		if _, err := hex.DecodeString(s); err == nil {
			return strings.ToLower(s), nil
		}
	}
	return "", fmt.Errorf("invalid transaction hash")
}

func (s *Server) GetTransactionFromPending(_ context.Context, in *apipb.BytesMessage) (*corepb.Transaction, error) {
	if in == nil || len(in.Value) == 0 {
		return nil, status.Error(codes.InvalidArgument, "transaction hash required")
	}
	txID, err := decodePendingTxIDMessage(in.Value)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	tx, err := s.backend.GetTransactionFromPending(txID)
	if err != nil || tx == nil {
		return &corepb.Transaction{}, nil
	}
	return tx, nil
}

func (s *Server) GetMemoFee(_ context.Context, _ *apipb.EmptyMessage) (*apipb.PricesResponseMessage, error) {
	prices := "0:0"
	if mf, ok := s.backend.(tronapi.MemoFeeBackend); ok {
		got, err := mf.GetMemoFeePrices()
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if got != "" {
			prices = got
		}
	}
	return &apipb.PricesResponseMessage{Prices: prices}, nil
}
