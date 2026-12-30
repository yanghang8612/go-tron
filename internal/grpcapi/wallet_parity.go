package grpcapi

import (
	"context"
	"encoding/hex"
	"errors"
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

func legacyBuildResult(tx *corepb.Transaction, err error) (*corepb.Transaction, error) {
	var validation *tronapi.ContractValidateError
	if errors.As(err, &validation) || err == nil && tx == nil {
		return &corepb.Transaction{}, nil
	}
	if err != nil {
		return nil, grpcBackendError(err)
	}
	return tx, nil
}

func invalidBuild(msg string) (*apipb.TransactionExtention, error) {
	return txExtFromBuildResult(nil, &tronapi.ContractValidateError{Msg: msg})
}

type ownedContract interface {
	proto.Message
	GetOwnerAddress() []byte
}

func (s *Server) buildContractTx(ct corepb.Transaction_Contract_ContractType, msg ownedContract) (*corepb.Transaction, error) {
	if msg == nil || len(msg.GetOwnerAddress()) != common.AddressLength {
		return &corepb.Transaction{}, nil
	}
	return legacyBuildResult(s.backend.BuildContractTransaction(ct, msg, 0))
}

func (s *Server) buildContractTxExt(ct corepb.Transaction_Contract_ContractType, msg ownedContract) (*apipb.TransactionExtention, error) {
	if msg == nil || len(msg.GetOwnerAddress()) != common.AddressLength {
		return invalidBuild("Invalid ownerAddress")
	}
	return txExtFromBuildResult(s.backend.BuildContractTransaction(ct, msg, 0))
}

// ── Account & Permission Transaction Builders ────────────────────────────────

func (s *Server) CreateAccount(_ context.Context, in *contractpb.AccountCreateContract) (*corepb.Transaction, error) {
	return s.buildContractTx(corepb.Transaction_Contract_AccountCreateContract, in)
}

func (s *Server) CreateAccount2(_ context.Context, in *contractpb.AccountCreateContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_AccountCreateContract, in)
}

func (s *Server) UpdateAccount(_ context.Context, in *contractpb.AccountUpdateContract) (*corepb.Transaction, error) {
	return s.buildContractTx(corepb.Transaction_Contract_AccountUpdateContract, in)
}

func (s *Server) UpdateAccount2(_ context.Context, in *contractpb.AccountUpdateContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_AccountUpdateContract, in)
}

func (s *Server) SetAccountId(_ context.Context, in *contractpb.SetAccountIdContract) (*corepb.Transaction, error) {
	return s.buildContractTx(corepb.Transaction_Contract_SetAccountIdContract, in)
}

func (s *Server) AccountPermissionUpdate(_ context.Context, in *contractpb.AccountPermissionUpdateContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_AccountPermissionUpdateContract, in)
}

// ── Witness, Voting & Brokerage Transaction Builders ─────────────────────────

func (s *Server) CreateWitness(_ context.Context, in *contractpb.WitnessCreateContract) (*corepb.Transaction, error) {
	return s.buildContractTx(corepb.Transaction_Contract_WitnessCreateContract, in)
}

func (s *Server) CreateWitness2(_ context.Context, in *contractpb.WitnessCreateContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_WitnessCreateContract, in)
}

func (s *Server) UpdateWitness(_ context.Context, in *contractpb.WitnessUpdateContract) (*corepb.Transaction, error) {
	return s.buildContractTx(corepb.Transaction_Contract_WitnessUpdateContract, in)
}

func (s *Server) UpdateWitness2(_ context.Context, in *contractpb.WitnessUpdateContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_WitnessUpdateContract, in)
}

func (s *Server) VoteWitnessAccount(_ context.Context, in *contractpb.VoteWitnessContract) (*corepb.Transaction, error) {
	return s.buildContractTx(corepb.Transaction_Contract_VoteWitnessContract, in)
}

func (s *Server) WithdrawBalance(_ context.Context, in *contractpb.WithdrawBalanceContract) (*corepb.Transaction, error) {
	return s.buildContractTx(corepb.Transaction_Contract_WithdrawBalanceContract, in)
}

func (s *Server) WithdrawBalance2(_ context.Context, in *contractpb.WithdrawBalanceContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_WithdrawBalanceContract, in)
}

func (s *Server) UpdateBrokerage(_ context.Context, in *contractpb.UpdateBrokerageContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_UpdateBrokerageContract, in)
}

// ── Stake V1 Transaction Builders ────────────────────────────────────────────

func (s *Server) FreezeBalance(_ context.Context, in *contractpb.FreezeBalanceContract) (*corepb.Transaction, error) {
	return s.buildContractTx(corepb.Transaction_Contract_FreezeBalanceContract, in)
}

func (s *Server) FreezeBalance2(_ context.Context, in *contractpb.FreezeBalanceContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_FreezeBalanceContract, in)
}

func (s *Server) UnfreezeBalance(_ context.Context, in *contractpb.UnfreezeBalanceContract) (*corepb.Transaction, error) {
	return s.buildContractTx(corepb.Transaction_Contract_UnfreezeBalanceContract, in)
}

func (s *Server) UnfreezeBalance2(_ context.Context, in *contractpb.UnfreezeBalanceContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_UnfreezeBalanceContract, in)
}

// ── TRC10 Asset Transaction Builders ─────────────────────────────────────────

func (s *Server) CreateAssetIssue(_ context.Context, in *contractpb.AssetIssueContract) (*corepb.Transaction, error) {
	return s.buildContractTx(corepb.Transaction_Contract_AssetIssueContract, in)
}

func (s *Server) CreateAssetIssue2(_ context.Context, in *contractpb.AssetIssueContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_AssetIssueContract, in)
}

func (s *Server) TransferAsset(_ context.Context, in *contractpb.TransferAssetContract) (*corepb.Transaction, error) {
	return s.buildContractTx(corepb.Transaction_Contract_TransferAssetContract, in)
}

func (s *Server) TransferAsset2(_ context.Context, in *contractpb.TransferAssetContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_TransferAssetContract, in)
}

func (s *Server) ParticipateAssetIssue(_ context.Context, in *contractpb.ParticipateAssetIssueContract) (*corepb.Transaction, error) {
	return s.buildContractTx(corepb.Transaction_Contract_ParticipateAssetIssueContract, in)
}

func (s *Server) ParticipateAssetIssue2(_ context.Context, in *contractpb.ParticipateAssetIssueContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_ParticipateAssetIssueContract, in)
}

func (s *Server) UnfreezeAsset(_ context.Context, in *contractpb.UnfreezeAssetContract) (*corepb.Transaction, error) {
	return s.buildContractTx(corepb.Transaction_Contract_UnfreezeAssetContract, in)
}

func (s *Server) UnfreezeAsset2(_ context.Context, in *contractpb.UnfreezeAssetContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_UnfreezeAssetContract, in)
}

func (s *Server) UpdateAsset(_ context.Context, in *contractpb.UpdateAssetContract) (*corepb.Transaction, error) {
	return s.buildContractTx(corepb.Transaction_Contract_UpdateAssetContract, in)
}

func (s *Server) UpdateAsset2(_ context.Context, in *contractpb.UpdateAssetContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_UpdateAssetContract, in)
}

// ── Smart Contract & Storage Transaction Builders ────────────────────────────

func (s *Server) UpdateSetting(_ context.Context, in *contractpb.UpdateSettingContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_UpdateSettingContract, in)
}

func (s *Server) UpdateEnergyLimit(_ context.Context, in *contractpb.UpdateEnergyLimitContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_UpdateEnergyLimitContract, in)
}

func (s *Server) ClearContractABI(_ context.Context, in *contractpb.ClearABIContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_ClearABIContract, in)
}

// ── DEX Exchange & Market Transaction Builders ───────────────────────────────

func (s *Server) ExchangeCreate(_ context.Context, in *contractpb.ExchangeCreateContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_ExchangeCreateContract, in)
}

func (s *Server) ExchangeInject(_ context.Context, in *contractpb.ExchangeInjectContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_ExchangeInjectContract, in)
}

func (s *Server) ExchangeWithdraw(_ context.Context, in *contractpb.ExchangeWithdrawContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_ExchangeWithdrawContract, in)
}

func (s *Server) ExchangeTransaction(_ context.Context, in *contractpb.ExchangeTransactionContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_ExchangeTransactionContract, in)
}

func (s *Server) MarketSellAsset(_ context.Context, in *contractpb.MarketSellAssetContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_MarketSellAssetContract, in)
}

func (s *Server) MarketCancelOrder(_ context.Context, in *contractpb.MarketCancelOrderContract) (*apipb.TransactionExtention, error) {
	return s.buildContractTxExt(corepb.Transaction_Contract_MarketCancelOrderContract, in)
}

// CreateCommonTransaction mirrors java-tron's RpcApiService.createCommonTransaction:
// extracts the single contract from request.RawData.Contract[0] and builds an
// unsigned transaction with current head reference block and expiration.
func (s *Server) CreateCommonTransaction(_ context.Context, in *corepb.Transaction) (*apipb.TransactionExtention, error) {
	return txExtFromBuildResult(tronapi.BuildCommonTransaction(s.backend, in))
}

// ── Missing Query & Multi-Sig Helpers ────────────────────────────────────────

func (s *Server) GetAccountNet(_ context.Context, in *corepb.Account) (*apipb.AccountNetMessage, error) {
	if in == nil || len(in.Address) != common.AddressLength {
		return &apipb.AccountNetMessage{}, nil
	}
	addr := common.BytesToAddress(in.Address)
	netMsg, err := s.backend.GetAccountNet(addr)
	if err != nil {
		return nil, grpcBackendError(err)
	}
	if netMsg == nil {
		return &apipb.AccountNetMessage{}, nil
	}
	return netMsg, nil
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
	id, err := parseStoreID(in)
	if err != nil {
		return &corepb.Proposal{}, nil
	}
	p, err := s.backend.GetProposalByID(id)
	if err != nil {
		if proposalLookupNotFound(err) {
			return &corepb.Proposal{}, nil
		}
		return nil, grpcBackendError(err)
	}
	if p == nil {
		return &corepb.Proposal{}, nil
	}
	return proposalInfoToPB(p), nil
}

func (s *Server) GetTransactionApprovedList(_ context.Context, in *corepb.Transaction) (*apipb.TransactionApprovedList, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "transaction required")
	}
	return tronapi.EvaluateTransactionApprovedList(s.backend, in), nil
}

func (s *Server) GetTransactionFromPending(_ context.Context, in *apipb.BytesMessage) (*corepb.Transaction, error) {
	if len(in.GetValue()) != common.HashLength {
		return &corepb.Transaction{}, nil
	}
	tx, err := s.backend.GetTransactionFromPending(hex.EncodeToString(in.Value))
	if err != nil && !tronapi.PendingTransactionMissing(err) {
		if isPrunedHistoryError(err) {
			return nil, grpcBackendError(err)
		}
		return nil, status.Error(codes.Unknown, err.Error())
	}
	if tx == nil {
		return &corepb.Transaction{}, nil
	}
	return tx, nil
}

func (s *Server) GetMemoFee(_ context.Context, _ *apipb.EmptyMessage) (*apipb.PricesResponseMessage, error) {
	prices := "0:0"
	if mf, ok := s.backend.(tronapi.MemoFeeBackend); ok {
		got, err := mf.GetMemoFeePrices()
		if err != nil {
			return nil, grpcBackendError(err)
		}
		if got != "" {
			prices = got
		}
	}
	return &apipb.PricesResponseMessage{Prices: prices}, nil
}
