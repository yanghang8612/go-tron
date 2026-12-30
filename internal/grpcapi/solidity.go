package grpcapi

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"unicode"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// SolidityServer implements the WalletSolidity gRPC service. Block and state
// reads are clamped to the latest solidified block so they share the same
// archive/as-of path as the HTTP /walletsolidity endpoints.
// Shielded and unimplemented-in-wallet methods return codes.Unimplemented via the
// embedded stub.
type pqCanDelegateAtBackend interface {
	CanDelegateResourceWithPQAt(common.Address, int64, corepb.ResourceCode, corepb.PQScheme, uint64) (*tronapi.CanDelegateInfo, error)
}

type solidityContextBackend struct {
	accountAt interface {
		GetAccountAtContext(context.Context, common.Address, uint64) (*types.Account, error)
	}
	witnessesAt interface {
		ListWitnessesAtContext(context.Context, uint64) ([]*tronapi.WitnessInfo, error)
	}
	paginatedWitnessesAt interface {
		GetPaginatedNowWitnessListAtContext(context.Context, uint64, int64, int64) ([]*tronapi.WitnessInfo, error)
	}
	assetListAt interface {
		GetAssetIssueListAtContext(context.Context, uint64) ([]*contractpb.AssetIssueContract, error)
	}
	assetPageAt interface {
		GetAssetIssueListPaginatedAtContext(context.Context, int, int, uint64) ([]*contractpb.AssetIssueContract, error)
	}
	assetNameAt interface {
		GetAssetIssueByNameAtContext(context.Context, []byte, uint64) (*contractpb.AssetIssueContract, error)
	}
	assetListByNameAt interface {
		GetAssetIssueListByNameAtContext(context.Context, []byte, uint64) ([]*contractpb.AssetIssueContract, error)
	}
	exchangesAt interface {
		ListExchangesAtContext(context.Context, uint64) ([]*corepb.Exchange, error)
	}
	rewardAt interface {
		GetRewardAtContext(context.Context, common.Address, uint64) (*tronapi.RewardInfo, error)
	}
	marketOrderByIDAt interface {
		GetMarketOrderByIDAtContext(context.Context, []byte, uint64) (*corepb.MarketOrder, error)
	}
	marketOrdersByAccAt interface {
		GetMarketOrdersByAccountAtContext(context.Context, common.Address, uint64) ([]*corepb.MarketOrder, error)
	}
	marketPriceByPairAt interface {
		GetMarketPriceByPairAtContext(context.Context, []byte, []byte, uint64) (*corepb.MarketPriceList, error)
	}
	marketOrdersByPairAt interface {
		GetMarketOrderListByPairAtContext(context.Context, []byte, []byte, uint64) ([]*corepb.MarketOrder, error)
	}
	marketPairListAt interface {
		GetMarketPairListAtContext(context.Context, uint64) (*corepb.MarketOrderPairList, error)
	}
}

type SolidityServer struct {
	accountByID     func(*corepb.Account) *corepb.Account
	solidLookup     tronapi.SolidityTransactionLookupBackend
	solidInfoLookup tronapi.SolidityTransactionInfoLookupBackend
	apipb.UnimplementedWalletSolidityServer
	backend          tronapi.Backend
	pqCanDelegateAt  pqCanDelegateAtBackend
	strictSolidified strictSolidifiedBlockBackend
	ctxOpt           solidityContextBackend
}

// NewSolidityServer creates a WalletSolidity gRPC service adapter.
func NewSolidityServer(backend tronapi.Backend) *SolidityServer {
	lookup, _ := backend.(tronapi.SolidityTransactionLookupBackend)
	infoLookup, _ := backend.(tronapi.SolidityTransactionInfoLookupBackend)

	pqAt, _ := backend.(pqCanDelegateAtBackend)
	strictSolid, _ := backend.(strictSolidifiedBlockBackend)
	var ctxOpt solidityContextBackend
	ctxOpt.accountAt, _ = backend.(interface {
		GetAccountAtContext(context.Context, common.Address, uint64) (*types.Account, error)
	})
	ctxOpt.witnessesAt, _ = backend.(interface {
		ListWitnessesAtContext(context.Context, uint64) ([]*tronapi.WitnessInfo, error)
	})
	ctxOpt.paginatedWitnessesAt, _ = backend.(interface {
		GetPaginatedNowWitnessListAtContext(context.Context, uint64, int64, int64) ([]*tronapi.WitnessInfo, error)
	})
	ctxOpt.assetListAt, _ = backend.(interface {
		GetAssetIssueListAtContext(context.Context, uint64) ([]*contractpb.AssetIssueContract, error)
	})
	ctxOpt.assetPageAt, _ = backend.(interface {
		GetAssetIssueListPaginatedAtContext(context.Context, int, int, uint64) ([]*contractpb.AssetIssueContract, error)
	})
	ctxOpt.assetNameAt, _ = backend.(interface {
		GetAssetIssueByNameAtContext(context.Context, []byte, uint64) (*contractpb.AssetIssueContract, error)
	})
	ctxOpt.assetListByNameAt, _ = backend.(interface {
		GetAssetIssueListByNameAtContext(context.Context, []byte, uint64) ([]*contractpb.AssetIssueContract, error)
	})
	ctxOpt.exchangesAt, _ = backend.(interface {
		ListExchangesAtContext(context.Context, uint64) ([]*corepb.Exchange, error)
	})
	ctxOpt.rewardAt, _ = backend.(interface {
		GetRewardAtContext(context.Context, common.Address, uint64) (*tronapi.RewardInfo, error)
	})
	ctxOpt.marketOrderByIDAt, _ = backend.(interface {
		GetMarketOrderByIDAtContext(context.Context, []byte, uint64) (*corepb.MarketOrder, error)
	})
	ctxOpt.marketOrdersByAccAt, _ = backend.(interface {
		GetMarketOrdersByAccountAtContext(context.Context, common.Address, uint64) ([]*corepb.MarketOrder, error)
	})
	ctxOpt.marketPriceByPairAt, _ = backend.(interface {
		GetMarketPriceByPairAtContext(context.Context, []byte, []byte, uint64) (*corepb.MarketPriceList, error)
	})
	ctxOpt.marketOrdersByPairAt, _ = backend.(interface {
		GetMarketOrderListByPairAtContext(context.Context, []byte, []byte, uint64) ([]*corepb.MarketOrder, error)
	})
	ctxOpt.marketPairListAt, _ = backend.(interface {
		GetMarketPairListAtContext(context.Context, uint64) (*corepb.MarketOrderPairList, error)
	})
	return &SolidityServer{
		backend: backend, ctxOpt: ctxOpt,
		accountByID: tronapi.AccountByIDFormatter(backend),
		solidLookup: lookup, solidInfoLookup: infoLookup,
		pqCanDelegateAt: pqAt, strictSolidified: strictSolid,
	}
}

// solidNum returns the latest solidified block number, failing closed when the
// backend reports a sticky commit or DP-read error.
func (s *SolidityServer) solidNum() (uint64, error) {
	if s.strictSolidified != nil {
		return s.strictSolidified.SolidifiedBlockNumStrict()
	}
	return s.backend.SolidifiedBlockNum(), nil
}

// ── Block queries (solid-bounded) ──────────────────────────────────────────────

func (s *SolidityServer) GetBlock(_ context.Context, in *apipb.BlockReq) (*apipb.BlockExtention, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	idOrNum := in.GetIdOrNum()
	if idOrNum == "" {
		solidNum, err := s.solidNum()
		if err != nil {
			return nil, grpcBackendError(err)
		}
		return s.getSolidBlockByNumber(solidNum, solidNum, in.GetDetail())
	}

	if num, ok := parseJavaBlockLong(idOrNum); ok {
		if num < 0 {
			return &apipb.BlockExtention{}, nil
		}
		solidNum, err := s.solidNum()
		if err != nil {
			return nil, grpcBackendError(err)
		}
		return s.getSolidBlockByNumber(uint64(num), solidNum, in.GetDetail())
	}

	hash, hashBytes, ok, err := parseGRPCBlockID(idOrNum)
	if !ok || err != nil {
		return nil, status.Error(codes.InvalidArgument, "id must be legal block hash.")
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	hashNum := int64(binary.BigEndian.Uint64(hashBytes[:8]))
	if hashNum < 0 || uint64(hashNum) > solidNum {
		return nil, status.Error(codes.InvalidArgument, "id must be legal block hash.")
	}
	block, err := s.backend.GetBlockByHash(hash)
	if err != nil {
		if isPrunedHistoryError(err) {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		if blockLookupNotFound(err) {
			return &apipb.BlockExtention{}, nil
		}
		return nil, grpcBackendError(err)
	}
	if block == nil || block.Number() > solidNum {
		return &apipb.BlockExtention{}, nil
	}
	return blockToExtentionWithDetail(block, in.GetDetail()), nil
}

func (s *SolidityServer) getSolidBlockByNumber(num, solidBound uint64, detail bool) (*apipb.BlockExtention, error) {
	if num > solidBound {
		return &apipb.BlockExtention{}, nil
	}
	block, err := s.backend.GetBlockByNumber(num)
	if err != nil {
		if isPrunedHistoryError(err) {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		if blockLookupNotFound(err) {
			return &apipb.BlockExtention{}, nil
		}
		return nil, grpcBackendError(err)
	}
	if block == nil {
		return &apipb.BlockExtention{}, nil
	}
	return blockToExtentionWithDetail(block, detail), nil
}

func grpcJavaDecimalDigit(r rune) (int64, bool) {
	if r >= '0' && r <= '9' {
		return int64(r - '0'), true
	}
	if r > 0xFFFF || !unicode.IsDigit(r) {
		return 0, false
	}
	ru := uint16(r)
	for _, rng := range unicode.Digit.R16 {
		if ru < rng.Lo {
			break
		}
		if ru <= rng.Hi && rng.Stride == 1 {
			return int64((ru - rng.Lo) % 10), true
		}
	}
	return 0, false
}

// parseJavaBlockLong mirrors java-tron WalletUtil.isLong (Java Long.parseLong):
// optional leading '+' or '-' followed by BMP Unicode decimal digits fitting in int64.
func parseJavaBlockLong(value string) (int64, bool) {
	if value == "" {
		return 0, false
	}
	neg := false
	i := 0
	if value[0] == '-' {
		neg = true
		i = 1
	} else if value[0] == '+' {
		i = 1
	}
	if i >= len(value) {
		return 0, false
	}
	limit := int64(-math.MaxInt64)
	if neg {
		limit = math.MinInt64
	}
	multMin := limit / 10
	var result int64
	for _, r := range value[i:] {
		d, ok := grpcJavaDecimalDigit(r)
		if !ok {
			return 0, false
		}
		if result < multMin {
			return 0, false
		}
		result *= 10
		if result < limit+d {
			return 0, false
		}
		result -= d
	}
	if neg {
		return result, true
	}
	return -result, true
}

func parseGRPCBlockID(value string) (common.Hash, []byte, bool, error) {
	// Mirror java-tron Wallet.java:4811: id must be exact 64 hex chars (no 0x prefix).
	if len(value) != common.HashLength*2 {
		return common.Hash{}, nil, false, nil
	}
	hashBytes, err := hex.DecodeString(value)
	if err != nil {
		return common.Hash{}, nil, true, err
	}
	return common.BytesToHash(hashBytes), hashBytes, true, nil
}

func (s *SolidityServer) GetNowBlock(_ context.Context, _ *apipb.EmptyMessage) (*corepb.Block, error) {
	// solidNum()==0 on a fresh chain → looks up genesis block (#0), matching
	// java-tron's WalletSolidityApi which returns the solidified-DB head.
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	block, err := s.backend.GetBlockByNumber(solidNum)
	if err != nil {
		if blockLookupNotFound(err) {
			return &corepb.Block{}, nil
		}
		return nil, grpcBackendError(err)
	}
	if block == nil {
		return &corepb.Block{}, nil
	}
	return types.NormalizeJavaBlockProto(block.Proto()), nil
}

func (s *SolidityServer) GetNowBlock2(_ context.Context, _ *apipb.EmptyMessage) (*apipb.BlockExtention, error) {
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	block, err := s.backend.GetBlockByNumber(solidNum)
	if err != nil {
		if blockLookupNotFound(err) {
			return &apipb.BlockExtention{}, nil
		}
		return nil, grpcBackendError(err)
	}
	if block == nil {
		return &apipb.BlockExtention{}, nil
	}
	return blockToExtention(block), nil
}

func (s *SolidityServer) GetBlockByNum(_ context.Context, in *apipb.NumberMessage) (*corepb.Block, error) {
	if in == nil {
		return &corepb.Block{}, nil
	}
	if in.Num < 0 {
		return &corepb.Block{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	if uint64(in.Num) > solidNum {
		return &corepb.Block{}, nil
	}
	block, err := s.backend.GetBlockByNumber(uint64(in.Num))
	if err != nil {
		if blockLookupNotFound(err) {
			return &corepb.Block{}, nil
		}
		return nil, grpcBackendError(err)
	}
	if block == nil {
		return &corepb.Block{}, nil
	}
	return types.NormalizeJavaBlockProto(block.Proto()), nil
}

func (s *SolidityServer) GetBlockByNum2(_ context.Context, in *apipb.NumberMessage) (*apipb.BlockExtention, error) {
	if in == nil {
		return &apipb.BlockExtention{}, nil
	}
	if in.Num < 0 {
		return &apipb.BlockExtention{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	if uint64(in.Num) > solidNum {
		return &apipb.BlockExtention{}, nil
	}
	block, err := s.backend.GetBlockByNumber(uint64(in.Num))
	if err != nil {
		if blockLookupNotFound(err) {
			return &apipb.BlockExtention{}, nil
		}
		return nil, grpcBackendError(err)
	}
	if block == nil {
		return &apipb.BlockExtention{}, nil
	}
	return blockToExtention(block), nil
}

func (s *SolidityServer) GetTransactionInfoByBlockNum(_ context.Context, in *apipb.NumberMessage) (*apipb.TransactionInfoList, error) {
	if in == nil {
		return &apipb.TransactionInfoList{}, nil
	}
	if in.Num < 0 {
		return &apipb.TransactionInfoList{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	if uint64(in.Num) > solidNum {
		return &apipb.TransactionInfoList{}, nil
	}
	infos, err := s.backend.GetTransactionInfoByBlockNum(uint64(in.Num))
	if err != nil {
		if isPrunedHistoryError(err) {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		return nil, grpcBackendError(err)
	}
	return &apipb.TransactionInfoList{TransactionInfo: infos}, nil
}

func (s *SolidityServer) GetTransactionCountByBlockNum(_ context.Context, in *apipb.NumberMessage) (*apipb.NumberMessage, error) {
	if in == nil {
		return &apipb.NumberMessage{Num: -1}, nil
	}
	if in.Num < 0 {
		return &apipb.NumberMessage{Num: -1}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	if uint64(in.Num) > solidNum {
		return &apipb.NumberMessage{Num: -1}, nil
	}
	block, err := s.backend.GetBlockByNumber(uint64(in.Num))
	if err != nil {
		if blockLookupNotFound(err) {
			return &apipb.NumberMessage{Num: -1}, nil
		}
		return nil, grpcBackendError(err)
	}
	if block == nil {
		return &apipb.NumberMessage{Num: -1}, nil
	}
	return &apipb.NumberMessage{Num: int64(len(block.Transactions()))}, nil
}

// ── Account queries (same as Wallet) ──────────────────────────────────────────

func (s *SolidityServer) GetAccount(ctx context.Context, in *corepb.Account) (*corepb.Account, error) {
	if in == nil || len(in.Address) != common.AddressLength {
		return &corepb.Account{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	addr := common.BytesToAddress(in.Address)
	var acc *types.Account
	if s.ctxOpt.accountAt != nil {
		acc, err = s.ctxOpt.accountAt.GetAccountAtContext(ctx, addr, solidNum)
	} else {
		acc, err = s.backend.GetAccountAt(addr, solidNum)
	}
	if err != nil {
		if accountLookupNotFound(err) {
			return &corepb.Account{}, nil
		}
		return nil, grpcBackendError(err)
	}
	if acc == nil {
		return &corepb.Account{}, nil
	}
	return tronapi.WireFormatAccount(acc.Proto()), nil
}

func (s *SolidityServer) GetAccountById(_ context.Context, in *corepb.Account) (*corepb.Account, error) {
	if len(in.GetAccountId()) > 0 {
		solidNum, err := s.solidNum()
		if err != nil {
			return nil, grpcBackendError(err)
		}
		acc, err := s.backend.GetAccountByIdAt(in.AccountId, solidNum)
		if err != nil {
			if accountLookupNotFound(err) {
				return &corepb.Account{}, nil
			}
			return nil, grpcBackendError(err)
		}
		if acc == nil {
			return &corepb.Account{}, nil
		}
		return s.accountByID(acc.Proto()), nil
	}
	return &corepb.Account{}, nil
}

// ── Witness / asset queries ────────────────────────────────────────────────────

func (s *SolidityServer) ListWitnesses(ctx context.Context, _ *apipb.EmptyMessage) (*apipb.WitnessList, error) {
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	var witnesses []*tronapi.WitnessInfo
	if s.ctxOpt.witnessesAt != nil {
		witnesses, err = s.ctxOpt.witnessesAt.ListWitnessesAtContext(ctx, solidNum)
	} else {
		witnesses, err = s.backend.ListWitnessesAt(solidNum)
	}
	if err != nil {
		return nil, grpcBackendError(err)
	}
	return witnessListFromInfos(witnesses), nil
}

func (s *SolidityServer) GetPaginatedNowWitnessList(ctx context.Context, in *apipb.PaginatedMessage) (*apipb.WitnessList, error) {
	if in == nil {
		return &apipb.WitnessList{}, nil
	}
	if in.Offset < 0 || in.Limit <= 0 {
		return &apipb.WitnessList{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	var page []*tronapi.WitnessInfo
	if s.ctxOpt.paginatedWitnessesAt != nil {
		page, err = s.ctxOpt.paginatedWitnessesAt.GetPaginatedNowWitnessListAtContext(ctx, solidNum, in.Offset, in.Limit)
	} else {
		page, err = s.backend.GetPaginatedNowWitnessListAt(solidNum, in.Offset, in.Limit)
	}
	if err != nil {
		return nil, grpcBackendError(err)
	}
	return witnessListFromInfos(page), nil
}

func (s *SolidityServer) GetAssetIssueList(ctx context.Context, _ *apipb.EmptyMessage) (*apipb.AssetIssueList, error) {
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	var assets []*contractpb.AssetIssueContract
	if s.ctxOpt.assetListAt != nil {
		assets, err = s.ctxOpt.assetListAt.GetAssetIssueListAtContext(ctx, solidNum)
	} else {
		assets, err = s.backend.GetAssetIssueListAt(solidNum)
	}
	if err != nil {
		return nil, grpcBackendError(err)
	}
	return &apipb.AssetIssueList{AssetIssue: assets}, nil
}

func (s *SolidityServer) GetPaginatedAssetIssueList(ctx context.Context, in *apipb.PaginatedMessage) (*apipb.AssetIssueList, error) {
	offset, limit, err := parseGRPCPagination(in)
	if err != nil {
		return &apipb.AssetIssueList{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	var assets []*contractpb.AssetIssueContract
	if s.ctxOpt.assetPageAt != nil {
		assets, err = s.ctxOpt.assetPageAt.GetAssetIssueListPaginatedAtContext(ctx, offset, limit, solidNum)
	} else {
		assets, err = s.backend.GetAssetIssueListPaginatedAt(offset, limit, solidNum)
	}
	if err != nil {
		return nil, grpcBackendError(err)
	}
	return &apipb.AssetIssueList{AssetIssue: assets}, nil
}

func (s *SolidityServer) GetAssetIssueByName(ctx context.Context, in *apipb.BytesMessage) (*contractpb.AssetIssueContract, error) {
	if in == nil || len(in.Value) == 0 {
		return &contractpb.AssetIssueContract{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	var ac *contractpb.AssetIssueContract
	if s.ctxOpt.assetNameAt != nil {
		ac, err = s.ctxOpt.assetNameAt.GetAssetIssueByNameAtContext(ctx, in.Value, solidNum)
	} else {
		ac, err = s.backend.GetAssetIssueByNameAt(in.Value, solidNum)
	}
	if err != nil {
		if errors.Is(err, tronapi.ErrNonUniqueAsset) {
			return &contractpb.AssetIssueContract{}, nil
		}
		return nil, grpcBackendError(err)
	}
	if ac == nil {
		return &contractpb.AssetIssueContract{}, nil
	}
	return ac, nil
}

func (s *SolidityServer) GetAssetIssueListByName(ctx context.Context, in *apipb.BytesMessage) (*apipb.AssetIssueList, error) {
	if in == nil || len(in.Value) == 0 {
		return &apipb.AssetIssueList{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	if s.ctxOpt.assetListByNameAt != nil {
		matches, err := s.ctxOpt.assetListByNameAt.GetAssetIssueListByNameAtContext(ctx, in.Value, solidNum)
		if err != nil {
			return nil, grpcBackendError(err)
		}
		return &apipb.AssetIssueList{AssetIssue: matches}, nil
	}
	var all []*contractpb.AssetIssueContract
	if s.ctxOpt.assetListAt != nil {
		all, err = s.ctxOpt.assetListAt.GetAssetIssueListAtContext(ctx, solidNum)
	} else {
		all, err = s.backend.GetAssetIssueListAt(solidNum)
	}
	if err != nil {
		return nil, grpcBackendError(err)
	}
	var matches []*contractpb.AssetIssueContract
	for _, asset := range all {
		if asset != nil && bytes.Equal(asset.GetName(), in.Value) {
			matches = append(matches, asset)
		}
	}
	return &apipb.AssetIssueList{AssetIssue: matches}, nil
}

func (s *SolidityServer) GetAssetIssueById(_ context.Context, in *apipb.BytesMessage) (*contractpb.AssetIssueContract, error) {
	id, ok := tronapi.ParseAssetID(string(in.GetValue()))
	if !ok {
		return &contractpb.AssetIssueContract{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	ac, err := s.backend.GetAssetIssueByIDAt(id, solidNum)
	if err != nil {
		return nil, grpcBackendError(err)
	}
	if ac == nil {
		return &contractpb.AssetIssueContract{}, nil
	}
	return ac, nil
}

// ── Delegation queries ─────────────────────────────────────────────────────────

func (s *SolidityServer) GetDelegatedResource(_ context.Context, in *apipb.DelegatedResourceMessage) (*apipb.DelegatedResourceList, error) {
	if len(in.GetFromAddress()) != common.AddressLength || len(in.GetToAddress()) != common.AddressLength {
		return &apipb.DelegatedResourceList{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	from := common.BytesToAddress(in.FromAddress)
	to := common.BytesToAddress(in.ToAddress)
	infos, err := s.backend.GetDelegatedResourceAt(from, to, solidNum)
	if err != nil {
		return nil, grpcBackendError(err)
	}
	return &apipb.DelegatedResourceList{
		DelegatedResource: delegatedResourcesFromInfos(in.FromAddress, in.ToAddress, infos),
	}, nil
}

func (s *SolidityServer) GetDelegatedResourceV2(_ context.Context, in *apipb.DelegatedResourceMessage) (*apipb.DelegatedResourceList, error) {
	if len(in.GetFromAddress()) != common.AddressLength || len(in.GetToAddress()) != common.AddressLength {
		return &apipb.DelegatedResourceList{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	from := common.BytesToAddress(in.FromAddress)
	to := common.BytesToAddress(in.ToAddress)
	infos, err := s.backend.GetDelegatedResourceV2At(from, to, solidNum)
	if err != nil {
		return nil, grpcBackendError(err)
	}
	return &apipb.DelegatedResourceList{
		DelegatedResource: delegatedResourcesFromInfos(in.FromAddress, in.ToAddress, infos),
	}, nil
}

func (s *SolidityServer) GetDelegatedResourceAccountIndex(_ context.Context, in *apipb.BytesMessage) (*corepb.DelegatedResourceAccountIndex, error) {
	if in == nil || len(in.Value) != common.AddressLength {
		return &corepb.DelegatedResourceAccountIndex{}, nil
	}
	if len(in.Value) != common.AddressLength {
		return &corepb.DelegatedResourceAccountIndex{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	addr := common.BytesToAddress(in.Value)
	idx, err := s.backend.GetDelegatedResourceAccountIndexAt(addr, solidNum)
	if err != nil {
		return nil, grpcBackendError(err)
	}
	if idx == nil {
		return &corepb.DelegatedResourceAccountIndex{Account: in.Value}, nil
	}
	return idx, nil
}

func (s *SolidityServer) GetDelegatedResourceAccountIndexV2(_ context.Context, in *apipb.BytesMessage) (*corepb.DelegatedResourceAccountIndex, error) {
	if in == nil || len(in.Value) != common.AddressLength {
		return &corepb.DelegatedResourceAccountIndex{}, nil
	}
	if len(in.Value) != common.AddressLength {
		return &corepb.DelegatedResourceAccountIndex{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	addr := common.BytesToAddress(in.Value)
	idx, err := s.backend.GetDelegatedResourceAccountIndexV2At(addr, solidNum)
	if err != nil {
		return nil, grpcBackendError(err)
	}
	if idx == nil {
		return &corepb.DelegatedResourceAccountIndex{Account: in.Value}, nil
	}
	fromAccounts := make([][]byte, len(idx.FromAccounts))
	for i, a := range idx.FromAccounts {
		fromAccounts[i] = common.FromHex(a)
	}
	toAccounts := make([][]byte, len(idx.ToAccounts))
	for i, a := range idx.ToAccounts {
		toAccounts[i] = common.FromHex(a)
	}
	return &corepb.DelegatedResourceAccountIndex{
		Account:      in.Value,
		FromAccounts: fromAccounts,
		ToAccounts:   toAccounts,
	}, nil
}

func (s *SolidityServer) GetCanDelegatedMaxSize(_ context.Context, in *apipb.CanDelegatedMaxSizeRequestMessage) (*apipb.CanDelegatedMaxSizeResponseMessage, error) {
	if in == nil || len(in.OwnerAddress) != common.AddressLength {
		return &apipb.CanDelegatedMaxSizeResponseMessage{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	addr := common.BytesToAddress(in.OwnerAddress)
	resource := corepb.ResourceCode(in.Type)
	var info *tronapi.CanDelegateInfo
	if s.pqCanDelegateAt != nil && in.GetPqScheme() != corepb.PQScheme_UNKNOWN_PQ_SCHEME {
		info, err = s.pqCanDelegateAt.CanDelegateResourceWithPQAt(addr, 0, resource, in.GetPqScheme(), solidNum)
	} else {
		info, err = s.backend.CanDelegateResourceAt(addr, 0, resource, solidNum)
	}
	if err != nil {
		return nil, grpcBackendError(err)
	}
	if info == nil {
		return &apipb.CanDelegatedMaxSizeResponseMessage{}, nil
	}
	maxSize := info.CanDelegateSize
	if maxSize < 1_000_000 {
		maxSize = 0
	}
	return &apipb.CanDelegatedMaxSizeResponseMessage{MaxSize: maxSize}, nil
}

func (s *SolidityServer) GetAvailableUnfreezeCount(_ context.Context, in *apipb.GetAvailableUnfreezeCountRequestMessage) (*apipb.GetAvailableUnfreezeCountResponseMessage, error) {
	if in == nil || len(in.OwnerAddress) != common.AddressLength {
		return &apipb.GetAvailableUnfreezeCountResponseMessage{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	addr := common.BytesToAddress(in.OwnerAddress)
	info, err := s.backend.GetAvailableUnfreezeCountAt(addr, solidNum)
	if err != nil {
		return nil, grpcBackendError(err)
	}
	if info == nil {
		return &apipb.GetAvailableUnfreezeCountResponseMessage{}, nil
	}
	return &apipb.GetAvailableUnfreezeCountResponseMessage{Count: info.Count}, nil
}

func (s *SolidityServer) GetCanWithdrawUnfreezeAmount(_ context.Context, in *apipb.CanWithdrawUnfreezeAmountRequestMessage) (*apipb.CanWithdrawUnfreezeAmountResponseMessage, error) {
	if in == nil || len(in.OwnerAddress) != common.AddressLength {
		return &apipb.CanWithdrawUnfreezeAmountResponseMessage{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	addr := common.BytesToAddress(in.OwnerAddress)
	info, err := s.backend.GetCanWithdrawUnfreezeAmountAt(addr, in.Timestamp, solidNum)
	if err != nil {
		return nil, grpcBackendError(err)
	}
	if info == nil {
		return &apipb.CanWithdrawUnfreezeAmountResponseMessage{}, nil
	}
	return &apipb.CanWithdrawUnfreezeAmountResponseMessage{Amount: info.Amount}, nil
}

// ── Exchange queries ───────────────────────────────────────────────────────────

func (s *SolidityServer) ListExchanges(ctx context.Context, _ *apipb.EmptyMessage) (*apipb.ExchangeList, error) {
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	var exchanges []*corepb.Exchange
	if s.ctxOpt.exchangesAt != nil {
		exchanges, err = s.ctxOpt.exchangesAt.ListExchangesAtContext(ctx, solidNum)
	} else {
		exchanges, err = s.backend.ListExchangesAt(solidNum)
	}
	if err != nil {
		return nil, grpcBackendError(err)
	}
	return &apipb.ExchangeList{Exchanges: tronapi.SortedExchanges(exchanges)}, nil
}

func (s *SolidityServer) GetExchangeById(_ context.Context, in *apipb.BytesMessage) (*corepb.Exchange, error) {
	id, err := parseStoreID(in)
	if err != nil {
		return &corepb.Exchange{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	exchange, err := s.backend.GetExchangeByIDAt(id, solidNum)
	if err != nil {
		return nil, grpcBackendError(err)
	}
	if exchange == nil {
		return &corepb.Exchange{}, nil
	}
	return exchange, nil
}

// ── Transaction queries ────────────────────────────────────────────────────────

func (s *SolidityServer) GetTransactionById(_ context.Context, in *apipb.BytesMessage) (*corepb.Transaction, error) {
	if len(in.GetValue()) != common.HashLength {
		return &corepb.Transaction{}, nil
	}
	hash := common.BytesToHash(in.Value)
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	var tx *corepb.Transaction
	if s.solidLookup != nil {
		tx, err = s.solidLookup.GetSolidifiedTransactionByID(hash, solidNum)
	} else {
		height, ok, e := s.transactionWithinSolid(hash, solidNum)
		if e != nil {
			return nil, grpcBackendError(e)
		}
		if !ok {
			return &corepb.Transaction{}, nil
		}
		tx, err = s.backend.GetTransactionByID(hash)
		if err == nil && tx != nil {
			// Recheck both the index and watermark after an unpinned read.
			bound, e := s.solidNum()
			if e != nil {
				return nil, grpcBackendError(e)
			}
			after, ok, e := s.transactionWithinSolid(hash, min(bound, solidNum))
			if e != nil {
				return nil, grpcBackendError(e)
			}
			if !ok || after != height {
				return &corepb.Transaction{}, nil
			}
		}
	}
	if err != nil && !transactionLookupNotFound(err) {
		return nil, grpcBackendError(err)
	}
	if tx == nil {
		return &corepb.Transaction{}, nil
	}
	return types.NormalizeJavaTransactionProtoCopy(tx), nil
}

func (s *SolidityServer) GetTransactionInfoById(_ context.Context, in *apipb.BytesMessage) (*corepb.TransactionInfo, error) {
	if len(in.GetValue()) != common.HashLength {
		return &corepb.TransactionInfo{}, nil
	}
	hash := common.BytesToHash(in.Value)
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	var info *corepb.TransactionInfo
	if s.solidInfoLookup != nil {
		info, err = s.solidInfoLookup.GetSolidifiedTransactionInfoByID(hash, solidNum)
	} else {
		height, ok, e := s.transactionWithinSolid(hash, solidNum)
		if e != nil {
			return nil, grpcBackendError(e)
		}
		if !ok {
			return &corepb.TransactionInfo{}, nil
		}
		info, err = s.backend.GetTransactionInfoByID(hash)
		if err == nil && info != nil {
			// Recheck both the index and watermark after an unpinned read.
			bound, e := s.solidNum()
			if e != nil {
				return nil, grpcBackendError(e)
			}
			after, ok, e := s.transactionWithinSolid(hash, min(bound, solidNum))
			if e != nil {
				return nil, grpcBackendError(e)
			}
			if !ok || after != height || info.BlockNumber != 0 && uint64(info.BlockNumber) != height {
				return &corepb.TransactionInfo{}, nil
			}
		}
	}
	if err != nil && !transactionLookupNotFound(err) {
		return nil, grpcBackendError(err)
	}
	if info == nil || uint64(info.BlockNumber) > solidNum {
		return &corepb.TransactionInfo{}, nil
	}
	return info, nil
}

func (s *SolidityServer) transactionWithinSolid(hash common.Hash, solidNum uint64) (uint64, bool, error) {
	n, ok, err := s.backend.GetTransactionBlockNumByID(hash)
	if transactionLookupNotFound(err) {
		return 0, false, nil
	}
	return n, ok && n <= solidNum, err
}

// ── Reward / brokerage ────────────────────────────────────────────────────────

func (s *SolidityServer) GetRewardInfo(ctx context.Context, in *apipb.BytesMessage) (*apipb.NumberMessage, error) {
	if in == nil || len(in.Value) != common.AddressLength {
		return &apipb.NumberMessage{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	addr := common.BytesToAddress(in.Value)
	var info *tronapi.RewardInfo
	if s.ctxOpt.rewardAt != nil {
		info, err = s.ctxOpt.rewardAt.GetRewardAtContext(ctx, addr, solidNum)
	} else {
		info, err = s.backend.GetRewardAt(addr, solidNum)
	}
	if err != nil {
		return nil, grpcBackendError(err)
	}
	if info == nil {
		return &apipb.NumberMessage{Num: 0}, nil
	}
	return &apipb.NumberMessage{Num: info.Reward}, nil
}

func (s *SolidityServer) GetBrokerageInfo(_ context.Context, in *apipb.BytesMessage) (*apipb.NumberMessage, error) {
	if in == nil || len(in.Value) != common.AddressLength {
		return &apipb.NumberMessage{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	addr := common.BytesToAddress(in.Value)
	rate, err := s.backend.GetBrokerageInfoAt(addr, solidNum)
	if err != nil {
		return nil, grpcBackendError(err)
	}
	return &apipb.NumberMessage{Num: rate}, nil
}

// ── Contract execution ─────────────────────────────────────────────────────────

func (s *SolidityServer) TriggerConstantContract(ctx context.Context, in *contractpb.TriggerSmartContract) (*apipb.TransactionExtention, error) {
	if in == nil {
		return &apipb.TransactionExtention{
			Result: &apipb.Return{
				Result:  false,
				Code:    apipb.Return_CONTRACT_VALIDATE_ERROR,
				Message: formatGRPCConstantCallErrorMessage(apipb.Return_CONTRACT_VALIDATE_ERROR, errors.New("owner_address is required")),
			},
		}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return &apipb.TransactionExtention{
			Result: &apipb.Return{
				Result:  false,
				Code:    apipb.Return_OTHER_ERROR,
				Message: []byte(err.Error()),
			},
		}, nil
	}
	if len(in.ContractAddress) > 0 && !isValidRawTronAddress(in.ContractAddress) {
		return &apipb.TransactionExtention{
			Result: &apipb.Return{
				Result:  false,
				Code:    apipb.Return_CONTRACT_VALIDATE_ERROR,
				Message: formatGRPCConstantCallErrorMessage(apipb.Return_CONTRACT_VALIDATE_ERROR, errors.New("Smart contract is not exist.")),
			},
		}, nil
	}
	var origDeployTxID []byte
	if len(in.GetContractAddress()) == 0 {
		refExt, refErr := s.getSolidBlockByNumber(solidNum, solidNum, false)
		if refErr != nil {
			return &apipb.TransactionExtention{
				Result: &apipb.Return{
					Result:  false,
					Code:    apipb.Return_OTHER_ERROR,
					Message: []byte(refErr.Error()),
				},
			}, nil
		}
		if refExt == nil || refExt.GetBlockHeader().GetRawData() == nil {
			return &apipb.TransactionExtention{
				Result: &apipb.Return{
					Result:  false,
					Code:    apipb.Return_OTHER_ERROR,
					Message: []byte(fmt.Sprintf("solidified block %d not found", solidNum)),
				},
			}, nil
		}
		raw := refExt.GetBlockHeader().GetRawData()
		origDeployTxID = buildOriginalTriggerCapsuleTxIDFromRef(in, uint64(raw.GetNumber()), refExt.GetBlockid(), raw.GetTimestamp(), true)
	}
	owner := common.BytesToAddress(in.OwnerAddress)
	contract := common.BytesToAddress(in.ContractAddress)
	result, err := s.backend.TriggerConstantContractWithOptionsAtContext(ctx, owner, contract, in.Data, triggerCallOptionsWithRawAddresses(in, 0), solidNum)
	if isPrunedHistoryError(err) {
		return nil, grpcBackendError(err)
	}
	return buildTriggerConstantExtention(in, nil, origDeployTxID, result, err), nil
}

func (s *SolidityServer) EstimateEnergy(ctx context.Context, in *contractpb.TriggerSmartContract) (*apipb.EstimateEnergyMessage, error) {
	if in == nil {
		return &apipb.EstimateEnergyMessage{
			Result: &apipb.Return{
				Result:  false,
				Code:    apipb.Return_CONTRACT_VALIDATE_ERROR,
				Message: formatGRPCConstantCallErrorMessage(apipb.Return_CONTRACT_VALIDATE_ERROR, errors.New("owner_address is required")),
			},
		}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return &apipb.EstimateEnergyMessage{
			Result: &apipb.Return{
				Result:  false,
				Code:    apipb.Return_OTHER_ERROR,
				Message: []byte(err.Error()),
			},
		}, nil
	}
	if len(in.ContractAddress) > 0 && !isValidRawTronAddress(in.ContractAddress) {
		return &apipb.EstimateEnergyMessage{
			Result: &apipb.Return{
				Result:  false,
				Code:    apipb.Return_CONTRACT_VALIDATE_ERROR,
				Message: formatGRPCConstantCallErrorMessage(apipb.Return_CONTRACT_VALIDATE_ERROR, errors.New("Smart contract is not exist.")),
			},
		}, nil
	}
	owner := common.BytesToAddress(in.OwnerAddress)
	contract := common.BytesToAddress(in.ContractAddress)
	energy, err := s.backend.EstimateEnergyWithOptionsAtContext(ctx, owner, contract, in.Data, triggerCallOptionsWithRawAddresses(in, 0), solidNum)
	if isPrunedHistoryError(err) {
		return nil, grpcBackendError(err)
	}
	if err != nil {
		code := constantCallErrorCode(err)
		return &apipb.EstimateEnergyMessage{
			Result: &apipb.Return{Result: false, Code: code, Message: formatGRPCEstimateEnergyErrorMessage(code, err)},
		}, nil
	}
	return &apipb.EstimateEnergyMessage{
		Result:         &apipb.Return{Result: true, Code: apipb.Return_SUCCESS},
		EnergyRequired: energy,
	}, nil
}

// ── Market queries ─────────────────────────────────────────────────────────────

func (s *SolidityServer) GetMarketOrderById(ctx context.Context, in *apipb.BytesMessage) (*corepb.MarketOrder, error) {
	if in == nil || len(in.Value) == 0 {
		return &corepb.MarketOrder{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	var order *corepb.MarketOrder
	if s.ctxOpt.marketOrderByIDAt != nil {
		order, err = s.ctxOpt.marketOrderByIDAt.GetMarketOrderByIDAtContext(ctx, in.Value, solidNum)
	} else {
		order, err = s.backend.GetMarketOrderByIDAt(in.Value, solidNum)
	}
	if err != nil {
		return nil, grpcBackendError(err)
	}
	if order == nil {
		return nil, status.Error(codes.Internal, "order not found in store")
	}
	return order, nil
}

func (s *SolidityServer) GetMarketOrderByAccount(ctx context.Context, in *apipb.BytesMessage) (*corepb.MarketOrderList, error) {
	if in == nil || len(in.Value) != common.AddressLength {
		return &corepb.MarketOrderList{}, nil
	}
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	addr := common.BytesToAddress(in.Value)
	var orders []*corepb.MarketOrder
	if s.ctxOpt.marketOrdersByAccAt != nil {
		orders, err = s.ctxOpt.marketOrdersByAccAt.GetMarketOrdersByAccountAtContext(ctx, addr, solidNum)
	} else {
		orders, err = s.backend.GetMarketOrdersByAccountAt(addr, solidNum)
	}
	if err != nil {
		return nil, grpcBackendError(err)
	}
	return &corepb.MarketOrderList{Orders: orders}, nil
}

func (s *SolidityServer) GetMarketPriceByPair(ctx context.Context, in *corepb.MarketOrderPair) (*corepb.MarketPriceList, error) {
	if err := tronapi.CheckMarketPairValid(in.GetSellTokenId(), in.GetBuyTokenId()); err != nil {
		return nil, grpcBackendError(err)
	}

	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	var pl *corepb.MarketPriceList
	if s.ctxOpt.marketPriceByPairAt != nil {
		pl, err = s.ctxOpt.marketPriceByPairAt.GetMarketPriceByPairAtContext(ctx, in.SellTokenId, in.BuyTokenId, solidNum)
	} else {
		pl, err = s.backend.GetMarketPriceByPairAt(in.SellTokenId, in.BuyTokenId, solidNum)
	}
	if err != nil {
		return nil, grpcBackendError(err)
	}
	if pl == nil {
		return &corepb.MarketPriceList{}, nil
	}
	return tronapi.LimitMarketPrices(pl), nil
}

func (s *SolidityServer) GetMarketOrderListByPair(ctx context.Context, in *corepb.MarketOrderPair) (*corepb.MarketOrderList, error) {
	if err := tronapi.CheckMarketPairValid(in.GetSellTokenId(), in.GetBuyTokenId()); err != nil {
		return nil, grpcBackendError(err)
	}

	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	var orders []*corepb.MarketOrder
	if s.ctxOpt.marketOrdersByPairAt != nil {
		orders, err = s.ctxOpt.marketOrdersByPairAt.GetMarketOrderListByPairAtContext(ctx, in.SellTokenId, in.BuyTokenId, solidNum)
	} else {
		orders, err = s.backend.GetMarketOrderListByPairAt(in.SellTokenId, in.BuyTokenId, solidNum)
	}
	if err != nil {
		return nil, grpcBackendError(err)
	}
	return &corepb.MarketOrderList{Orders: orders[:min(len(orders), tronapi.MarketLimit)]}, nil
}

func (s *SolidityServer) GetMarketPairList(ctx context.Context, _ *apipb.EmptyMessage) (*corepb.MarketOrderPairList, error) {
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	var pairs *corepb.MarketOrderPairList
	if s.ctxOpt.marketPairListAt != nil {
		pairs, err = s.ctxOpt.marketPairListAt.GetMarketPairListAtContext(ctx, solidNum)
	} else {
		pairs, err = s.backend.GetMarketPairListAt(solidNum)
	}
	if err != nil {
		return nil, grpcBackendError(err)
	}
	if pairs == nil {
		return &corepb.MarketOrderPairList{}, nil
	}
	return tronapi.LimitMarketPairs(pairs), nil
}

// ── Price history ──────────────────────────────────────────────────────────────

func (s *SolidityServer) GetBandwidthPrices(_ context.Context, _ *apipb.EmptyMessage) (*apipb.PricesResponseMessage, error) {
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	prices, err := s.backend.GetBandwidthPricesAt(solidNum)
	if err != nil {
		return nil, grpcBackendError(err)
	}
	return &apipb.PricesResponseMessage{Prices: prices}, nil
}

func (s *SolidityServer) GetEnergyPrices(_ context.Context, _ *apipb.EmptyMessage) (*apipb.PricesResponseMessage, error) {
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	prices, err := s.backend.GetEnergyPricesAt(solidNum)
	if err != nil {
		return nil, grpcBackendError(err)
	}
	return &apipb.PricesResponseMessage{Prices: prices}, nil
}

func (s *SolidityServer) GetBurnTrx(_ context.Context, _ *apipb.EmptyMessage) (*apipb.NumberMessage, error) {
	solidNum, err := s.solidNum()
	if err != nil {
		return nil, grpcBackendError(err)
	}
	burned, err := s.backend.GetBurnTrxAt(solidNum)
	if err != nil {
		return nil, grpcBackendError(err)
	}
	return &apipb.NumberMessage{Num: burned}, nil
}
