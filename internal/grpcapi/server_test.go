package grpcapi_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/grpcapi"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

const bufSize = 1 << 20

// testBackend is a minimal stub implementation of tronapi.Backend for grpcapi tests.
type testBackend struct {
	block                   *types.Block
	blocksByNum             map[uint64]*types.Block
	blocks                  []*types.Block // for range queries
	blockNumCalls           int
	lastNumQueried          uint64
	hashCalls               int
	lastHashQueried         common.Hash
	blockErr                error
	hashErr                 error
	rangeCalls              int
	lastRangeStart          uint64
	lastRangeEnd            uint64
	account                 *types.Account
	accountErr              error
	accountAtErr            error
	accountIDErr            error
	onCtxCall               func(context.Context) error
	accountIDAtErr          error
	assetErr                error
	assetByName             *contractpb.AssetIssueContract
	assets                  []*contractpb.AssetIssueContract
	marketErr               error
	proposalErr             error
	exchange                *corepb.Exchange
	exchangeErr             error
	tx                      *corepb.Transaction
	txErr                   error
	txInfoErr               error
	txInfoByBlockErr        error
	params                  []tronapi.ChainParameter
	paramsErr               error
	contract                *contractpb.SmartContract
	contractErr             error
	constantResult          *tronapi.TriggerResult
	witnesses               []*tronapi.WitnessInfo
	nextMaint               int64
	nextMaintErr            error
	totalTxErr              error
	burnErr                 error
	bandwidthErr            error
	energyErr               error
	delegatedResources      []*tronapi.DelegatedResourceInfo
	legacyDelegIndex        *corepb.DelegatedResourceAccountIndex
	accountBalanceResp      *contractpb.AccountBalanceResponse
	blockBalanceTrace       *contractpb.BlockBalanceTrace
	lastAccountBalanceReq   *contractpb.AccountBalanceRequest
	lastBlockBalanceTraceID *contractpb.BlockBalanceTrace_BlockIdentifier
	rangeErr                error
	broadcastErr            error
	constantErr             error
	estimateErr             error
	estimateEnergy          int64
	estimateCalls           int
	pendingTxs              []*corepb.Transaction
	accountResource         *tronapi.AccountResource
	proposals               []*tronapi.ProposalInfo
	lastDeployOpts          tronapi.DeployContractOptions
	lastCallOpts            tronapi.ContractCallOptions
	deployTx                *corepb.Transaction
	triggerTx               *corepb.Transaction
	triggerErr              error
	lastConstantContract    common.Address
	lastEstimateContract    common.Address
	buildContractErr        error
	onBuildContract         func(corepb.Transaction_Contract_ContractType, proto.Message)
}

func (b *testBackend) CurrentBlock() *types.Block { return b.block }
func (b *testBackend) GetBlockByNumber(n uint64) (*types.Block, error) {
	b.blockNumCalls++
	b.lastNumQueried = n
	if b.blockErr != nil {
		return nil, b.blockErr
	}
	if b.blocksByNum != nil {
		return b.blocksByNum[n], nil
	}
	return b.block, nil
}
func (b *testBackend) GetAccount(addr common.Address) (*types.Account, error) {
	if b.accountErr != nil {
		return nil, b.accountErr
	}
	return b.account, nil
}
func (b *testBackend) GetAccountAt(addr common.Address, blockNum uint64) (*types.Account, error) {
	if b.accountAtErr != nil {
		return nil, b.accountAtErr
	}
	return b.account, nil
}
func (b *testBackend) BroadcastTransaction(tx *types.Transaction) error { return b.broadcastErr }
func (b *testBackend) GetNodeInfo() *tronapi.NodeInfo                   { return &tronapi.NodeInfo{} }
func (b *testBackend) PendingTransactionCount() int                     { return 0 }
func (b *testBackend) GetContract(addr common.Address) (*contractpb.SmartContract, error) {
	if b.contractErr != nil {
		return nil, b.contractErr
	}
	return b.contract, nil
}
func (b *testBackend) GetContractAt(addr common.Address, blockNum uint64) (*contractpb.SmartContract, error) {
	return b.contract, nil
}
func (b *testBackend) TriggerConstantContract(owner, contract common.Address, data []byte, energyLimit int64) (*tronapi.TriggerResult, error) {
	if b.constantErr != nil {
		return b.constantResult, b.constantErr
	}
	return b.constantResult, nil
}
func (b *testBackend) TriggerConstantContractWithOptions(owner, contract common.Address, data []byte, opts tronapi.ContractCallOptions) (*tronapi.TriggerResult, error) {
	b.lastCallOpts = opts
	b.lastConstantContract = contract
	return b.TriggerConstantContract(owner, contract, data, opts.EnergyLimit)
}
func (b *testBackend) TriggerConstantContractWithOptionsContext(ctx context.Context, owner, contract common.Address, data []byte, opts tronapi.ContractCallOptions) (*tronapi.TriggerResult, error) {
	if b.onCtxCall != nil {
		if err := b.onCtxCall(ctx); err != nil {
			return nil, err
		}
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return b.TriggerConstantContractWithOptions(owner, contract, data, opts)
}
func (b *testBackend) TriggerConstantContractAt(owner, contract common.Address, data []byte, energyLimit int64, blockNum uint64) (*tronapi.TriggerResult, error) {
	if b.constantErr != nil {
		return b.constantResult, b.constantErr
	}
	return b.constantResult, nil
}
func (b *testBackend) TriggerConstantContractWithOptionsAt(owner, contract common.Address, data []byte, opts tronapi.ContractCallOptions, blockNum uint64) (*tronapi.TriggerResult, error) {
	b.lastCallOpts = opts
	return b.TriggerConstantContractAt(owner, contract, data, opts.EnergyLimit, blockNum)
}
func (b *testBackend) TriggerConstantContractWithOptionsAtContext(ctx context.Context, owner, contract common.Address, data []byte, opts tronapi.ContractCallOptions, blockNum uint64) (*tronapi.TriggerResult, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return b.TriggerConstantContractWithOptionsAt(owner, contract, data, opts, blockNum)
}
func (b *testBackend) GetTransactionByID(h common.Hash) (*corepb.Transaction, error) {
	if b.txErr != nil {
		return nil, b.txErr
	}
	return b.tx, nil
}
func (b *testBackend) GetTransactionInfoByID(h common.Hash) (*corepb.TransactionInfo, error) {
	if b.txInfoErr != nil {
		return nil, b.txInfoErr
	}
	return nil, nil
}
func (b *testBackend) GetTransactionBlockNumByID(h common.Hash) (uint64, bool, error) {
	return 0, false, nil
}
func (b *testBackend) GetTransactionInfoByBlockNum(n uint64) ([]*corepb.TransactionInfo, error) {
	if b.txInfoByBlockErr != nil {
		return nil, b.txInfoByBlockErr
	}
	return nil, nil
}
func (b *testBackend) GetBlockByHash(h common.Hash) (*types.Block, error) {
	b.hashCalls++
	b.lastHashQueried = h
	if b.hashErr != nil {
		return nil, b.hashErr
	}
	if b.block != nil && (b.block.Hash() == h || types.CanonicalJavaBlockHash(b.block) == h) {
		return b.block, nil
	}
	for _, blk := range b.blocks {
		if blk.Hash() == h || types.CanonicalJavaBlockHash(blk) == h {
			return blk, nil
		}
	}
	return nil, nil
}
func (b *testBackend) GetBlocksByRange(start, end uint64) ([]*types.Block, error) {
	b.rangeCalls++
	b.lastRangeStart = start
	b.lastRangeEnd = end
	if b.rangeErr != nil {
		return nil, b.rangeErr
	}
	if len(b.blocks) > 0 {
		var result []*types.Block
		for _, blk := range b.blocks {
			n := blk.Number()
			if n >= start && n < end {
				result = append(result, blk)
			}
		}
		return result, nil
	}
	if b.block != nil {
		return []*types.Block{b.block}, nil
	}
	return nil, nil
}
func (b *testBackend) BuildTransferTransaction(owner, to common.Address, amount int64) (*corepb.Transaction, error) {
	if b.buildContractErr != nil {
		return nil, b.buildContractErr
	}
	return nil, nil
}
func (b *testBackend) BuildDeployContractTransaction(owner common.Address, abi string, bytecode []byte, feeLimit, callValue int64, name string, consumePercent, originEnergyLimit int64) (*corepb.Transaction, error) {
	if b.buildContractErr != nil {
		return nil, b.buildContractErr
	}
	if b.deployTx != nil {
		return b.deployTx, nil
	}
	return &corepb.Transaction{RawData: &corepb.TransactionRaw{}}, nil
}
func (b *testBackend) BuildDeployContractTransactionWithOptions(owner common.Address, opts tronapi.DeployContractOptions) (*corepb.Transaction, error) {
	b.lastDeployOpts = opts
	return b.BuildDeployContractTransaction(owner, opts.ABIJSON, opts.Bytecode, opts.FeeLimit, opts.CallValue, opts.Name, opts.ConsumeUserResourcePercent, opts.OriginEnergyLimit)
}
func (b *testBackend) BuildTriggerContractTransaction(owner, contract common.Address, data []byte, feeLimit, callValue int64) (*corepb.Transaction, *tronapi.TriggerResult, error) {
	return b.triggerTx, b.constantResult, b.triggerErr
}
func (b *testBackend) BuildTriggerContractTransactionWithOptions(owner, contract common.Address, data []byte, feeLimit int64, opts tronapi.ContractCallOptions) (*corepb.Transaction, *tronapi.TriggerResult, error) {
	b.lastCallOpts = opts
	return b.BuildTriggerContractTransaction(owner, contract, data, feeLimit, opts.CallValue)
}
func (b *testBackend) BuildTriggerContractTransactionWithOptionsContext(ctx context.Context, owner, contract common.Address, data []byte, feeLimit int64, opts tronapi.ContractCallOptions) (*corepb.Transaction, *tronapi.TriggerResult, error) {
	if b.onCtxCall != nil {
		if err := b.onCtxCall(ctx); err != nil {
			return nil, nil, err
		}
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	return b.BuildTriggerContractTransactionWithOptions(owner, contract, data, feeLimit, opts)
}
func (b *testBackend) EstimateEnergy(owner, contract common.Address, data []byte) (int64, error) {
	b.estimateCalls++
	b.lastEstimateContract = contract
	if b.estimateErr != nil {
		return 0, b.estimateErr
	}
	return b.estimateEnergy, nil
}
func (b *testBackend) EstimateEnergyWithOptions(owner, contract common.Address, data []byte, opts tronapi.ContractCallOptions) (int64, error) {
	b.lastCallOpts = opts
	return b.EstimateEnergy(owner, contract, data)
}
func (b *testBackend) EstimateEnergyWithOptionsContext(ctx context.Context, owner, contract common.Address, data []byte, opts tronapi.ContractCallOptions) (int64, error) {
	if b.onCtxCall != nil {
		if err := b.onCtxCall(ctx); err != nil {
			return 0, err
		}
	}
	if ctx != nil && ctx.Err() != nil {
		return 0, ctx.Err()
	}
	return b.EstimateEnergyWithOptions(owner, contract, data, opts)
}
func (b *testBackend) EstimateEnergyAt(owner, contract common.Address, data []byte, blockNum uint64) (int64, error) {
	if b.estimateErr != nil {
		return 0, b.estimateErr
	}
	return b.estimateEnergy, nil
}
func (b *testBackend) EstimateEnergyWithOptionsAt(owner, contract common.Address, data []byte, opts tronapi.ContractCallOptions, blockNum uint64) (int64, error) {
	b.lastCallOpts = opts
	return b.EstimateEnergyAt(owner, contract, data, blockNum)
}
func (b *testBackend) EstimateEnergyWithOptionsAtContext(ctx context.Context, owner, contract common.Address, data []byte, opts tronapi.ContractCallOptions, blockNum uint64) (int64, error) {
	if ctx != nil && ctx.Err() != nil {
		return 0, ctx.Err()
	}
	return b.EstimateEnergyWithOptionsAt(owner, contract, data, opts, blockNum)
}
func (b *testBackend) GetAccountResourceAt(addr common.Address, blockNum uint64) (*tronapi.AccountResource, error) {
	return nil, nil
}
func (b *testBackend) GetRewardAt(addr common.Address, blockNum uint64) (*tronapi.RewardInfo, error) {
	return nil, nil
}
func (b *testBackend) GetAccountResource(addr common.Address) (*tronapi.AccountResource, error) {
	return b.accountResource, nil
}
func (b *testBackend) GetAccountBalanceTrace(req *contractpb.AccountBalanceRequest) (*contractpb.AccountBalanceResponse, error) {
	b.lastAccountBalanceReq = req
	return b.accountBalanceResp, nil
}
func (b *testBackend) GetBlockBalanceTrace(id *contractpb.BlockBalanceTrace_BlockIdentifier) (*contractpb.BlockBalanceTrace, error) {
	b.lastBlockBalanceTraceID = id
	return b.blockBalanceTrace, nil
}
func (b *testBackend) GetChainParameters() ([]tronapi.ChainParameter, error) {
	if b.paramsErr != nil {
		return nil, b.paramsErr
	}
	return b.params, nil
}
func (b *testBackend) GetChainParametersAt(blockNum uint64) ([]tronapi.ChainParameter, error) {
	return nil, nil
}
func (b *testBackend) ListWitnesses() ([]*tronapi.WitnessInfo, error) {
	return b.witnesses, nil
}
func (b *testBackend) ListWitnessesAt(blockNum uint64) ([]*tronapi.WitnessInfo, error) {
	return b.witnesses, nil
}
func (b *testBackend) NextMaintenanceTime() (int64, error) {
	if b.nextMaintErr != nil {
		return 0, b.nextMaintErr
	}
	return b.nextMaint, nil
}
func (b *testBackend) NextMaintenanceTimeAt(blockNum uint64) (int64, error) {
	return 0, nil
}
func (b *testBackend) BuildProposalCreateTransaction(owner common.Address, params map[int64]int64) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildProposalApproveTransaction(owner common.Address, proposalID int64, approve bool) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildProposalDeleteTransaction(owner common.Address, proposalID int64) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) ListProposals() ([]*tronapi.ProposalInfo, error) {
	if b.proposalErr != nil {
		return nil, b.proposalErr
	}
	return b.proposals, nil
}
func (b *testBackend) ListProposalsAt(blockNum uint64) ([]*tronapi.ProposalInfo, error) {
	if b.proposalErr != nil {
		return nil, b.proposalErr
	}
	return nil, nil
}
func (b *testBackend) GetDelegatedResource(from, to common.Address) ([]*tronapi.DelegatedResourceInfo, error) {
	return b.delegatedResources, nil
}
func (b *testBackend) GetDelegatedResourceAt(from, to common.Address, blockNum uint64) ([]*tronapi.DelegatedResourceInfo, error) {
	return b.delegatedResources, nil
}
func (b *testBackend) GetDelegatedResourceAccountIndex(addr common.Address) (*corepb.DelegatedResourceAccountIndex, error) {
	return b.legacyDelegIndex, nil
}
func (b *testBackend) GetDelegatedResourceAccountIndexAt(addr common.Address, blockNum uint64) (*corepb.DelegatedResourceAccountIndex, error) {
	return b.legacyDelegIndex, nil
}
func (b *testBackend) GetDelegatedResourceV2(from, to common.Address) ([]*tronapi.DelegatedResourceInfo, error) {
	return b.delegatedResources, nil
}
func (b *testBackend) GetDelegatedResourceV2At(from, to common.Address, blockNum uint64) ([]*tronapi.DelegatedResourceInfo, error) {
	return b.delegatedResources, nil
}
func (b *testBackend) GetDelegatedResourceAccountIndexV2(addr common.Address) (*tronapi.DelegationIndexInfo, error) {
	return nil, nil
}
func (b *testBackend) GetDelegatedResourceAccountIndexV2At(addr common.Address, blockNum uint64) (*tronapi.DelegationIndexInfo, error) {
	return nil, nil
}
func (b *testBackend) CanDelegateResource(addr common.Address, amount int64, resource corepb.ResourceCode) (*tronapi.CanDelegateInfo, error) {
	return nil, nil
}
func (b *testBackend) CanDelegateResourceAt(addr common.Address, amount int64, resource corepb.ResourceCode, blockNum uint64) (*tronapi.CanDelegateInfo, error) {
	return nil, nil
}
func (b *testBackend) GetCanWithdrawUnfreezeAmount(addr common.Address, timestamp int64) (*tronapi.CanWithdrawUnfreezeInfo, error) {
	return nil, nil
}
func (b *testBackend) GetCanWithdrawUnfreezeAmountAt(addr common.Address, timestamp int64, blockNum uint64) (*tronapi.CanWithdrawUnfreezeInfo, error) {
	return nil, nil
}
func (b *testBackend) GetAvailableUnfreezeCount(addr common.Address) (*tronapi.AvailableUnfreezeCountInfo, error) {
	return nil, nil
}
func (b *testBackend) GetAvailableUnfreezeCountAt(addr common.Address, blockNum uint64) (*tronapi.AvailableUnfreezeCountInfo, error) {
	return nil, nil
}
func (b *testBackend) GetReward(addr common.Address) (*tronapi.RewardInfo, error) { return nil, nil }
func (b *testBackend) GetTransactionFromPending(txID string) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) GetTransactionListFromPending() ([]*corepb.Transaction, error) {
	return b.pendingTxs, nil
}
func (b *testBackend) ListNodes() ([]*tronapi.PeerInfo, error) { return nil, nil }
func (b *testBackend) GetAssetIssueByID(id int64) (*contractpb.AssetIssueContract, error) {
	return nil, b.assetErr
}
func (b *testBackend) GetAssetIssueByIDAt(id int64, blockNum uint64) (*contractpb.AssetIssueContract, error) {
	return nil, b.assetErr
}
func (b *testBackend) GetAssetIssueByName(name []byte) (*contractpb.AssetIssueContract, error) {
	if b.assetErr != nil {
		return nil, b.assetErr
	}
	return b.assetByName, nil
}
func (b *testBackend) GetAssetIssueByNameAt(name []byte, blockNum uint64) (*contractpb.AssetIssueContract, error) {
	if b.assetErr != nil {
		return nil, b.assetErr
	}
	return b.assetByName, nil
}
func (b *testBackend) GetAssetIssueList() ([]*contractpb.AssetIssueContract, error) {
	if b.assetErr != nil {
		return nil, b.assetErr
	}
	return b.assets, nil
}
func (b *testBackend) GetAssetIssueListAt(blockNum uint64) ([]*contractpb.AssetIssueContract, error) {
	if b.assetErr != nil {
		return nil, b.assetErr
	}
	return b.assets, nil
}
func (b *testBackend) GetAssetIssueListPaginated(offset, limit int) ([]*contractpb.AssetIssueContract, error) {
	return nil, b.assetErr
}
func (b *testBackend) GetAssetIssueListPaginatedAt(offset, limit int, blockNum uint64) ([]*contractpb.AssetIssueContract, error) {
	return nil, b.assetErr
}
func (b *testBackend) GetAssetIssueByAccount(addr common.Address) (*contractpb.AssetIssueContract, error) {
	return nil, b.assetErr
}
func (b *testBackend) GetAssetIssueByAccountAt(addr common.Address, blockNum uint64) (*contractpb.AssetIssueContract, error) {
	return nil, b.assetErr
}
func (b *testBackend) GetMarketOrderByID(orderID []byte) (*corepb.MarketOrder, error) {
	return nil, b.marketErr
}
func (b *testBackend) GetMarketOrderByIDAt(orderID []byte, blockNum uint64) (*corepb.MarketOrder, error) {
	return nil, b.marketErr
}
func (b *testBackend) GetMarketOrdersByAccount(addr common.Address) ([]*corepb.MarketOrder, error) {
	return nil, b.marketErr
}
func (b *testBackend) GetMarketOrdersByAccountAt(addr common.Address, blockNum uint64) ([]*corepb.MarketOrder, error) {
	return nil, b.marketErr
}
func (b *testBackend) GetMarketPriceByPair(sellTokenID, buyTokenID []byte) (*corepb.MarketPriceList, error) {
	return nil, b.marketErr
}
func (b *testBackend) GetMarketPriceByPairAt(sellTokenID, buyTokenID []byte, blockNum uint64) (*corepb.MarketPriceList, error) {
	return nil, b.marketErr
}
func (b *testBackend) GetMarketOrderListByPair(sellTokenID, buyTokenID []byte) ([]*corepb.MarketOrder, error) {
	return nil, b.marketErr
}
func (b *testBackend) GetMarketOrderListByPairAt(sellTokenID, buyTokenID []byte, blockNum uint64) ([]*corepb.MarketOrder, error) {
	return nil, b.marketErr
}
func (b *testBackend) GetMarketPairList() (*corepb.MarketOrderPairList, error) {
	return nil, b.marketErr
}
func (b *testBackend) GetMarketPairListAt(blockNum uint64) (*corepb.MarketOrderPairList, error) {
	return nil, b.marketErr
}
func (b *testBackend) ListExchanges() ([]*corepb.Exchange, error) {
	if b.exchangeErr != nil {
		return nil, b.exchangeErr
	}
	return nil, nil
}
func (b *testBackend) ListExchangesAt(blockNum uint64) ([]*corepb.Exchange, error) {
	if b.exchangeErr != nil {
		return nil, b.exchangeErr
	}
	return nil, nil
}
func (b *testBackend) GetExchangeByID(id int64) (*corepb.Exchange, error) {
	if b.exchangeErr != nil {
		return nil, b.exchangeErr
	}
	return b.exchange, nil
}
func (b *testBackend) GetExchangeByIDAt(id int64, blockNum uint64) (*corepb.Exchange, error) {
	if b.exchangeErr != nil {
		return nil, b.exchangeErr
	}
	return b.exchange, nil
}
func (b *testBackend) GetBrokerageInfo(addr common.Address) (int64, error) { return 0, nil }
func (b *testBackend) GetBrokerageInfoAt(addr common.Address, blockNum uint64) (int64, error) {
	return 0, nil
}
func (b *testBackend) TotalTransaction() (int64, error) {
	if b.totalTxErr != nil {
		return 0, b.totalTxErr
	}
	return 0, nil
}
func (b *testBackend) GetBurnTrx() (int64, error) {
	if b.burnErr != nil {
		return 0, b.burnErr
	}
	return 0, nil
}
func (b *testBackend) GetBurnTrxAt(blockNum uint64) (int64, error) {
	return 0, nil
}
func (b *testBackend) BuildFreezeBalanceV2Transaction(owner common.Address, amount int64, resource corepb.ResourceCode) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildUnfreezeBalanceV2Transaction(owner common.Address, amount int64, resource corepb.ResourceCode) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildDelegateResourceTransaction(owner, receiver common.Address, balance int64, resource corepb.ResourceCode, lock bool, lockPeriod int64) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildUnDelegateResourceTransaction(owner, receiver common.Address, balance int64, resource corepb.ResourceCode) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildCancelAllUnfreezeV2Transaction(owner common.Address) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildWithdrawExpireUnfreezeTransaction(owner common.Address) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildVoteWitnessTransaction(owner common.Address, votes map[common.Address]int64) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) GetBandwidthPrices() (string, error) {
	if b.bandwidthErr != nil {
		return "", b.bandwidthErr
	}
	return "", nil
}
func (b *testBackend) GetBandwidthPricesAt(blockNum uint64) (string, error) {
	return "", nil
}
func (b *testBackend) GetEnergyPrices() (string, error) {
	if b.energyErr != nil {
		return "", b.energyErr
	}
	return "", nil
}
func (b *testBackend) GetEnergyPricesAt(blockNum uint64) (string, error) {
	return "", nil
}
func (b *testBackend) ListProposalsPaginated(offset, limit int) ([]*tronapi.ProposalInfo, error) {
	if b.proposalErr != nil {
		return nil, b.proposalErr
	}
	return b.proposals, nil
}
func (b *testBackend) ListProposalsPaginatedAt(offset, limit int, blockNum uint64) ([]*tronapi.ProposalInfo, error) {
	if b.proposalErr != nil {
		return nil, b.proposalErr
	}
	return nil, nil
}
func (b *testBackend) ListExchangesPaginated(offset, limit int) ([]*corepb.Exchange, error) {
	if b.exchangeErr != nil {
		return nil, b.exchangeErr
	}
	return nil, nil
}
func (b *testBackend) ListExchangesPaginatedAt(offset, limit int, blockNum uint64) ([]*corepb.Exchange, error) {
	if b.exchangeErr != nil {
		return nil, b.exchangeErr
	}
	return nil, nil
}
func (b *testBackend) BuildCreateAccountTransaction(owner, account common.Address) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildUpdateAccountTransaction(owner common.Address, name []byte) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildSetAccountIdTransaction(owner common.Address, accountID []byte) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildAccountPermissionUpdateTransaction(c *contractpb.AccountPermissionUpdateContract) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) GetAccountById(accountID []byte) (*types.Account, error) {
	if b.accountIDErr != nil {
		return nil, b.accountIDErr
	}
	return nil, nil
}
func (b *testBackend) GetAccountByIdAt(accountID []byte, blockNum uint64) (*types.Account, error) {
	if b.accountIDAtErr != nil {
		return nil, b.accountIDAtErr
	}
	return nil, nil
}
func (b *testBackend) GetAccountNet(addr common.Address) (*apipb.AccountNetMessage, error) {
	return nil, nil
}
func (b *testBackend) GetAccountNetAt(addr common.Address, blockNum uint64) (*apipb.AccountNetMessage, error) {
	return nil, nil
}
func (b *testBackend) BuildTransferAssetTransaction(owner, to common.Address, assetName []byte, amount int64) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildParticipateAssetIssueTransaction(owner, to common.Address, assetName []byte, amount int64) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildCreateWitnessTransaction(owner common.Address, url []byte) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildUpdateWitnessTransaction(owner common.Address, url []byte) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildWithdrawBalanceTransaction(owner common.Address) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildUpdateBrokerageTransaction(owner common.Address, brokerage int32) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildFreezeBalanceV1Transaction(owner common.Address, amount, duration int64, resource corepb.ResourceCode, receiver common.Address) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildUnfreezeBalanceV1Transaction(owner common.Address, resource corepb.ResourceCode, receiver common.Address) (*corepb.Transaction, error) {
	return nil, nil
}
func (b *testBackend) BuildContractTransaction(contractType corepb.Transaction_Contract_ContractType, contract proto.Message, feeLimit int64) (*corepb.Transaction, error) {
	if b.onBuildContract != nil {
		b.onBuildContract(contractType, contract)
	}
	if b.buildContractErr != nil {
		return nil, b.buildContractErr
	}
	return nil, nil
}
func (b *testBackend) GetProposalByID(id int64) (*tronapi.ProposalInfo, error) { return nil, nil }
func (b *testBackend) GetProposalByIDAt(id int64, blockNum uint64) (*tronapi.ProposalInfo, error) {
	return nil, nil
}
func (b *testBackend) ValidateAddress(addr string) (bool, string)      { return false, "" }
func (b *testBackend) SolidifiedBlockNum() uint64                      { return 0 }
func (b *testBackend) LatestPbftBlockNum() (int64, error)              { return -1, nil }
func (b *testBackend) ValidateTransaction(tx *types.Transaction) error { return nil }

// newTestClient sets up an in-process gRPC server+client using bufconn.
func newTestClient(t *testing.T, backend tronapi.Backend) apipb.WalletClient {
	t.Helper()
	lis := bufconn.Listen(bufSize)
	srv := grpcapi.NewServer(backend, "" /* addr unused with custom listener */)

	gs := grpc.NewServer()
	apipb.RegisterWalletServer(gs, srv)
	go func() { gs.Serve(lis) }() //nolint:errcheck
	t.Cleanup(gs.GracefulStop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return apipb.NewWalletClient(conn)
}

func TestTriggerConstantContractCarriesEnergyPenalty(t *testing.T) {
	client := newTestClient(t, &testBackend{constantResult: &tronapi.TriggerResult{
		Result:        []byte{0x01},
		EnergyUsed:    123,
		EnergyPenalty: 17,
	}})
	var ownerAddr, contractAddr common.Address
	ownerAddr[0], ownerAddr[20] = 0x41, 0x01
	contractAddr[0], contractAddr[20] = 0x41, 0x02
	resp, err := client.TriggerConstantContract(context.Background(), &contractpb.TriggerSmartContract{
		OwnerAddress:    ownerAddr.Bytes(),
		ContractAddress: contractAddr.Bytes(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetEnergyUsed() != 123 || resp.GetEnergyPenalty() != 17 || len(resp.GetConstantResult()) != 1 || !bytes.Equal(resp.GetConstantResult()[0], []byte{0x01}) {
		t.Fatalf("constant result = %+v, want energy=123 penalty=17 result=01", resp)
	}
}

func TestGetNowBlock_NoBlock(t *testing.T) {
	client := newTestClient(t, &testBackend{block: nil})
	got, err := client.GetNowBlock(context.Background(), &apipb.EmptyMessage{})
	if err != nil || got == nil || proto.Size(got) != 0 {
		t.Fatalf("unexpected miss response %v, err %v", got, err)
	}
}

func TestGetNowBlock_WithBlock(t *testing.T) {
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 42},
		},
	})
	client := newTestClient(t, &testBackend{block: blk})
	resp, err := client.GetNowBlock(context.Background(), &apipb.EmptyMessage{})
	if err != nil {
		t.Fatalf("GetNowBlock: %v", err)
	}
	if resp.GetBlockHeader().GetRawData().GetNumber() != 42 {
		t.Fatalf("block number: want 42, got %d", resp.GetBlockHeader().GetRawData().GetNumber())
	}
}

func TestGetBlockByNum_NotFound(t *testing.T) {
	client := newTestClient(t, &testBackend{block: nil})
	got, err := client.GetBlockByNum(context.Background(), &apipb.NumberMessage{Num: 100})
	if err != nil || got == nil || proto.Size(got) != 0 {
		t.Fatalf("unexpected miss response %v, err %v", got, err)
	}
}

type stubPrunedErr struct{ msg string }

func (e *stubPrunedErr) Error() string       { return e.msg }
func (e *stubPrunedErr) PrunedHistory() bool { return true }

func TestGetBlockByNum_BackendErrorReturnsInternal(t *testing.T) {
	// P2-R19-06: unexpected backend/storage errors must surface as codes.Internal,
	// never masked as NotFound.
	backendErr := errors.New("rawdb: block 1 decode: corrupt")
	client := newTestClient(t, &testBackend{blockErr: backendErr})
	_, err := client.GetBlockByNum(context.Background(), &apipb.NumberMessage{Num: 1})
	if status.Code(err) != codes.Internal {
		t.Fatalf("want Internal, got %v", err)
	}
}

func TestGetAccount_Empty(t *testing.T) {
	client := newTestClient(t, &testBackend{account: nil})
	resp, err := client.GetAccount(context.Background(), &corepb.Account{
		Address: make([]byte, 21),
	})
	if err != nil {
		t.Fatalf("GetAccount: %v", err)
	}
	// java-tron returns an empty account (not an error) when address is unknown.
	if resp == nil {
		t.Fatal("expected non-nil response for unknown account")
	}
}

func TestGetAccount_BackendErrorReturnsInternal(t *testing.T) {
	backendErr := errors.New("state history: cold account segment corrupt")
	client := newTestClient(t, &testBackend{accountErr: backendErr})
	_, err := client.GetAccount(context.Background(), &corepb.Account{Address: make([]byte, 21)})
	if status.Code(err) != codes.Internal {
		t.Fatalf("want Internal, got %v", err)
	}
}

func TestGetAccount_PreservesNotFoundErrorAsEmpty(t *testing.T) {
	client := newTestClient(t, &testBackend{accountErr: errors.New("account not found")})
	resp, err := client.GetAccount(context.Background(), &corepb.Account{Address: make([]byte, 21)})
	if err != nil {
		t.Fatalf("GetAccount: %v", err)
	}
	if resp == nil || len(resp.GetAddress()) != 0 {
		t.Fatalf("GetAccount = %+v, want empty account", resp)
	}
}

func TestGetAccount_ConsumeTimesScaledToMilliseconds(t *testing.T) {
	acct := types.NewAccountFromPB(&corepb.Account{
		Address:               make([]byte, 21),
		LatestConsumeTime:     120,
		LatestConsumeFreeTime: 50,
		AccountResource: &corepb.Account_AccountResource{
			LatestConsumeTimeForEnergy: 10,
		},
	})
	client := newTestClient(t, &testBackend{account: acct})
	resp, err := client.GetAccount(context.Background(), &corepb.Account{Address: make([]byte, 21)})
	if err != nil {
		t.Fatalf("GetAccount: %v", err)
	}
	if resp.GetLatestConsumeTime() != 360_000 || resp.GetLatestConsumeFreeTime() != 150_000 || resp.GetAccountResource().GetLatestConsumeTimeForEnergy() != 30_000 {
		t.Fatalf("consume times = %d/%d/%d, want 360000/150000/30000",
			resp.GetLatestConsumeTime(), resp.GetLatestConsumeFreeTime(), resp.GetAccountResource().GetLatestConsumeTimeForEnergy())
	}
}

func TestGetAccountById_BackendErrorReturnsInternal(t *testing.T) {
	backendErr := errors.New("state history: cold account-id index corrupt")
	client := newTestClient(t, &testBackend{accountIDErr: backendErr})
	_, err := client.GetAccountById(context.Background(), &corepb.Account{AccountId: []byte("user1234")})
	if status.Code(err) != codes.Internal {
		t.Fatalf("want Internal, got %v", err)
	}
}

func TestGetAccountBalanceTrace(t *testing.T) {
	hash := grpcTestBytes(common.HashLength, 0x44)
	addr := grpcTestBytes(common.AddressLength, common.AddressPrefixMainnet)
	backend := &testBackend{
		accountBalanceResp: &contractpb.AccountBalanceResponse{
			Balance: 77,
			BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{
				Number: 9,
				Hash:   hash,
			},
		},
	}
	client := newTestClient(t, backend)
	resp, err := client.GetAccountBalance(context.Background(), &contractpb.AccountBalanceRequest{
		AccountIdentifier: &contractpb.AccountIdentifier{Address: addr},
		BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{
			Number: 9,
			Hash:   hash,
		},
	})
	if err != nil {
		t.Fatalf("GetAccountBalance: %v", err)
	}
	if resp.GetBalance() != 77 || resp.GetBlockIdentifier().GetNumber() != 9 {
		t.Fatalf("response = %+v", resp)
	}
	if backend.lastAccountBalanceReq == nil || backend.lastAccountBalanceReq.GetBlockIdentifier().GetNumber() != 9 {
		t.Fatalf("backend request = %+v", backend.lastAccountBalanceReq)
	}
}

func TestGetBlockBalanceTrace(t *testing.T) {
	hash := grpcTestBytes(common.HashLength, 0x55)
	backend := &testBackend{
		blockBalanceTrace: &contractpb.BlockBalanceTrace{
			BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{
				Number: 10,
				Hash:   hash,
			},
			Timestamp: 1234,
		},
	}
	client := newTestClient(t, backend)
	resp, err := client.GetBlockBalanceTrace(context.Background(), &contractpb.BlockBalanceTrace_BlockIdentifier{
		Number: 10,
		Hash:   hash,
	})
	if err != nil {
		t.Fatalf("GetBlockBalanceTrace: %v", err)
	}
	if resp.GetTimestamp() != 1234 {
		t.Fatalf("timestamp = %d, want 1234", resp.GetTimestamp())
	}
	if backend.lastBlockBalanceTraceID == nil || backend.lastBlockBalanceTraceID.GetNumber() != 10 {
		t.Fatalf("backend block id = %+v", backend.lastBlockBalanceTraceID)
	}
}

func TestGetTransactionById_NotFound(t *testing.T) {
	client := newTestClient(t, &testBackend{tx: nil})
	got, err := client.GetTransactionById(context.Background(), &apipb.BytesMessage{Value: make([]byte, 32)})
	if err != nil || got == nil || proto.Size(got) != 0 {
		t.Fatalf("unexpected miss response %v, err %v", got, err)
	}
}

func TestGetTransactionById_BackendError(t *testing.T) {
	backendErr := errors.New("rawdb: block 1 decode: corrupt")
	client := newTestClient(t, &testBackend{txErr: backendErr})
	_, err := client.GetTransactionById(context.Background(), &apipb.BytesMessage{Value: make([]byte, 32)})
	if status.Code(err) != codes.Internal {
		t.Fatalf("want Internal, got %v", err)
	}
}

func TestGetChainParameters(t *testing.T) {
	params := []tronapi.ChainParameter{
		{Key: "getMaintenanceTimeInterval", Value: 21600000},
		{Key: "getTransactionFee", Value: 1000},
	}
	client := newTestClient(t, &testBackend{params: params})
	resp, err := client.GetChainParameters(context.Background(), &apipb.EmptyMessage{})
	if err != nil {
		t.Fatalf("GetChainParameters: %v", err)
	}
	if len(resp.GetChainParameter()) != 2 {
		t.Fatalf("want 2 params, got %d", len(resp.GetChainParameter()))
	}
	if resp.GetChainParameter()[0].GetKey() != "getMaintenanceTimeInterval" {
		t.Fatalf("param key mismatch: %s", resp.GetChainParameter()[0].GetKey())
	}
}

func TestLiveDynamicPropertyRPCsSurfaceBackendErrors(t *testing.T) {
	backendErr := errors.New("load head dynamic properties: corrupt")
	tests := []struct {
		name string
		b    *testBackend
		call func(apipb.WalletClient) error
	}{
		{name: "GetChainParameters", b: &testBackend{paramsErr: backendErr}, call: func(client apipb.WalletClient) error {
			_, err := client.GetChainParameters(context.Background(), &apipb.EmptyMessage{})
			return err
		}},
		{name: "GetNextMaintenanceTime", b: &testBackend{nextMaintErr: backendErr}, call: func(client apipb.WalletClient) error {
			_, err := client.GetNextMaintenanceTime(context.Background(), &apipb.EmptyMessage{})
			return err
		}},
		{name: "GetBurnTrx", b: &testBackend{burnErr: backendErr}, call: func(client apipb.WalletClient) error {
			_, err := client.GetBurnTrx(context.Background(), &apipb.EmptyMessage{})
			return err
		}},
		{name: "GetBandwidthPrices", b: &testBackend{bandwidthErr: backendErr}, call: func(client apipb.WalletClient) error {
			_, err := client.GetBandwidthPrices(context.Background(), &apipb.EmptyMessage{})
			return err
		}},
		{name: "GetEnergyPrices", b: &testBackend{energyErr: backendErr}, call: func(client apipb.WalletClient) error {
			_, err := client.GetEnergyPrices(context.Background(), &apipb.EmptyMessage{})
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := newTestClient(t, tt.b)
			if err := tt.call(client); status.Code(err) != codes.Internal {
				t.Fatalf("%s error = %v, want Internal", tt.name, err)
			}
		})
	}
}

// ── PR-A1 tests ──────────────────────────────────────────────────────────────

func makeBlock(num int64) *types.Block {
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: num},
		},
	})
}

func grpcTestBytes(n int, start byte) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = start + byte(i)
	}
	return out
}

func TestGetNowBlock2_WithBlock(t *testing.T) {
	blk := makeBlock(7)
	client := newTestClient(t, &testBackend{block: blk})
	resp, err := client.GetNowBlock2(context.Background(), &apipb.EmptyMessage{})
	if err != nil {
		t.Fatalf("GetNowBlock2: %v", err)
	}
	if resp.GetBlockHeader().GetRawData().GetNumber() != 7 {
		t.Fatalf("want block 7, got %d", resp.GetBlockHeader().GetRawData().GetNumber())
	}
}

func TestGetNowBlock2_NoBlock(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	got, err := client.GetNowBlock2(context.Background(), &apipb.EmptyMessage{})
	if err != nil || got == nil || proto.Size(got) != 0 {
		t.Fatalf("unexpected miss response %v, err %v", got, err)
	}
}

func TestGetBlockByNum2_Found(t *testing.T) {
	blk := makeBlock(5)
	client := newTestClient(t, &testBackend{block: blk})
	resp, err := client.GetBlockByNum2(context.Background(), &apipb.NumberMessage{Num: 5})
	if err != nil {
		t.Fatalf("GetBlockByNum2: %v", err)
	}
	if resp.GetBlockHeader().GetRawData().GetNumber() != 5 {
		t.Fatalf("want block 5, got %d", resp.GetBlockHeader().GetRawData().GetNumber())
	}
}

func TestGetBlockLatestUsesCurrentBlock(t *testing.T) {
	blk := makeBlock(8)
	client := newTestClient(t, &testBackend{block: blk})
	resp, err := client.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: "", Detail: true})
	if err != nil {
		t.Fatalf("GetBlock empty (head): %v", err)
	}
	if resp.GetBlockHeader().GetRawData().GetNumber() != 8 {
		t.Fatalf("want block 8, got %d", resp.GetBlockHeader().GetRawData().GetNumber())
	}
	// P2-R17-07: "latest" and "earliest" are NOT valid block selectors in java-tron.
	for _, badSel := range []string{"latest", "earliest"} {
		_, err := client.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: badSel})
		if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "id must be legal block hash.") {
			t.Fatalf("GetBlock(%q) = %v, want InvalidArgument 'id must be legal block hash.'", badSel, err)
		}
	}
}

func TestGetBlockNumberUsesNumberLookup(t *testing.T) {
	blk := makeBlock(9)
	backend := &testBackend{block: blk}
	client := newTestClient(t, backend)
	resp, err := client.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: "9", Detail: true})
	if err != nil {
		t.Fatalf("GetBlock number: %v", err)
	}
	if resp.GetBlockHeader().GetRawData().GetNumber() != 9 {
		t.Fatalf("want block 9, got %d", resp.GetBlockHeader().GetRawData().GetNumber())
	}
	if backend.blockNumCalls != 1 || backend.lastNumQueried != 9 {
		t.Fatalf("number lookup calls/num = %d/%d, want 1/9", backend.blockNumCalls, backend.lastNumQueried)
	}
}

func TestGetBlockIDUsesHashLookup(t *testing.T) {
	blk := makeBlock(10)
	backend := &testBackend{block: blk}
	client := newTestClient(t, backend)
	resp, err := client.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: blk.Hash().Hex(), Detail: true})
	if err != nil {
		t.Fatalf("GetBlock id: %v", err)
	}
	if resp.GetBlockHeader().GetRawData().GetNumber() != 10 {
		t.Fatalf("want block 10, got %d", resp.GetBlockHeader().GetRawData().GetNumber())
	}
	if backend.hashCalls != 1 || backend.lastHashQueried != blk.Hash() {
		t.Fatalf("hash lookup calls/hash = %d/%s, want 1/%s", backend.hashCalls, backend.lastHashQueried.Hex(), blk.Hash().Hex())
	}
}

func TestGetBlockDetailFalseOmitsTransactionBody(t *testing.T) {
	// §5.3 + P2-R18-07: distinct head (11) vs requested height (2), multi-tx ordering,
	// exact raw bytes & independently computed SHA-256, signed hash-prefix bounds,
	// missing numeric -> empty BlockExtention + OK, and Unicode decimal digit "２".
	headBlk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 11},
		},
		Transactions: []*corepb.Transaction{{
			RawData: &corepb.TransactionRaw{Timestamp: 111},
		}},
	})
	blk2 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 2},
		},
		Transactions: []*corepb.Transaction{
			{RawData: &corepb.TransactionRaw{Timestamp: 99}},
			{RawData: &corepb.TransactionRaw{Timestamp: 100}},
		},
	})
	backend := &testBackend{
		block:       headBlk,
		blocksByNum: map[uint64]*types.Block{2: blk2, 11: headBlk},
	}
	client := newTestClient(t, backend)

	// Independently verify exact raw bytes ("7063") and SHA-256 for timestamp=99.
	wantRaw99, _ := hex.DecodeString("7063")
	wantHash99 := sha256.Sum256(wantRaw99)
	if hex.EncodeToString(wantHash99[:]) != "d8463bd3ba4b10e5916f65fa7b0c1f9f91f67ca40cc25b48810fb2f5a3340488" {
		t.Fatalf("unexpected SHA-256 for 7063: %x", wantHash99)
	}
	wantRaw100, _ := hex.DecodeString("7064")
	wantHash100 := sha256.Sum256(wantRaw100)

	// P2-R17-07: detail=false clears transactions (Wallet.java:4836-4840).
	resp, err := client.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: "2"})
	if err != nil {
		t.Fatalf("GetBlock(2, detail=false): %v", err)
	}
	if resp.GetBlockHeader().GetRawData().GetNumber() != 2 || backend.lastNumQueried != 2 {
		t.Fatalf("GetBlock(2) returned num=%d queried=%d, want 2/2", resp.GetBlockHeader().GetRawData().GetNumber(), backend.lastNumQueried)
	}
	if len(resp.GetTransactions()) != 0 {
		t.Fatalf("detail=false transaction count = %d, want 0", len(resp.GetTransactions()))
	}

	assertMultiTxBlock2 := func(label string, ext *apipb.BlockExtention) {
		t.Helper()
		if ext.GetBlockHeader().GetRawData().GetNumber() != 2 {
			t.Fatalf("%s block number = %d, want 2", label, ext.GetBlockHeader().GetRawData().GetNumber())
		}
		txs := ext.GetTransactions()
		if len(txs) != 2 {
			t.Fatalf("%s tx count = %d, want 2", label, len(txs))
		}
		wantRaws := [][]byte{wantRaw99, wantRaw100}
		wantHashes := [][32]byte{wantHash99, wantHash100}
		for i, txExt := range txs {
			if txExt.GetResult() == nil || !txExt.GetResult().GetResult() || txExt.GetResult().GetCode() != apipb.Return_SUCCESS {
				t.Fatalf("%s tx[%d] Result = %+v, want {true, SUCCESS}", label, i, txExt.GetResult())
			}
			gotRaw, mErr := proto.Marshal(txExt.GetTransaction().GetRawData())
			if mErr != nil || !bytes.Equal(gotRaw, wantRaws[i]) {
				t.Fatalf("%s tx[%d] raw bytes = (%x, %v), want %x", label, i, gotRaw, mErr, wantRaws[i])
			}
			if !bytes.Equal(txExt.GetTxid(), wantHashes[i][:]) {
				t.Fatalf("%s tx[%d] txid = %x, want %x", label, i, txExt.GetTxid(), wantHashes[i][:])
			}
		}
	}

	// "+2" (distinct from head 11) and full-width Unicode digit "２" both resolve block 2.
	respPlus2, err := client.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: "+2", Detail: true})
	if err != nil {
		t.Fatalf("GetBlock(+2, detail=true): %v", err)
	}
	if backend.lastNumQueried != 2 {
		t.Fatalf("GetBlock(+2) queried %d, want 2", backend.lastNumQueried)
	}
	assertMultiTxBlock2("GetBlock(+2, detail=true)", respPlus2)

	respFW2, err := client.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: "\uFF12", Detail: true})
	if err != nil {
		t.Fatalf("GetBlock(full-width 2, detail=true): %v", err)
	}
	if backend.lastNumQueried != 2 {
		t.Fatalf("GetBlock(full-width 2) queried %d, want 2", backend.lastNumQueried)
	}
	assertMultiTxBlock2("GetBlock(full-width 2, detail=true)", respFW2)

	now2, err := client.GetNowBlock2(context.Background(), &apipb.EmptyMessage{})
	if err != nil || now2.GetBlockHeader().GetRawData().GetNumber() != 11 || len(now2.GetTransactions()) != 1 ||
		now2.GetTransactions()[0].GetResult() == nil || !now2.GetTransactions()[0].GetResult().GetResult() ||
		now2.GetTransactions()[0].GetResult().GetCode() != apipb.Return_SUCCESS {
		t.Fatalf("GetNowBlock2 = (%+v, %v), want head block 11 with tx Result{true, SUCCESS}", now2, err)
	}
	byNum2, err := client.GetBlockByNum2(context.Background(), &apipb.NumberMessage{Num: 2})
	if err != nil {
		t.Fatalf("GetBlockByNum2(2): %v", err)
	}
	assertMultiTxBlock2("GetBlockByNum2(2)", byNum2)

	// P2-R18-07: Missing / above-head numeric block ("999", missing "5") returns empty BlockExtention + OK.
	for _, missNum := range []string{"-1", "999", "5"} {
		emptyResp, err := client.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: missNum, Detail: true})
		if err != nil {
			t.Fatalf("GetBlock(%q) err = %v, want nil (OK empty BlockExtention)", missNum, err)
		}
		if len(emptyResp.GetBlockid()) != 0 || emptyResp.GetBlockHeader() != nil || len(emptyResp.GetTransactions()) != 0 {
			t.Fatalf("GetBlock(%q) = %+v, want empty BlockExtention{}", missNum, emptyResp)
		}
	}

	// P2-R18-07: Signed 64-bit hash prefix bounds reject height > head (12) and signed negative (-1 = 64*'f')
	// with InvalidArgument "id must be legal block hash." BEFORE touching hash storage.
	prevHashCalls := backend.hashCalls
	for _, badHash := range []string{
		"000000000000000c" + strings.Repeat("a", 48),
		strings.Repeat("f", 64),
	} {
		_, err := client.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: badHash, Detail: true})
		if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "id must be legal block hash.") {
			t.Fatalf("GetBlock(%q) = %v, want InvalidArgument 'id must be legal block hash.'", badHash, err)
		}
	}
	if backend.hashCalls != prevHashCalls {
		t.Fatalf("illegal block hash prefixes triggered %d backend hash lookups, want 0", backend.hashCalls-prevHashCalls)
	}

	// P2-R20-08: Typed NotFound() bool is authoritative — only NotFound()==true maps to empty OK,
	// while pruned errors map to FailedPrecondition and untyped text like "block index segment not found"
	// or explicit NotFound()==false MUST surface as codes.Internal!
	backend.blockErr = &stubGRPCNotFoundErr{msg: "block 2 not found", notFound: true}
	respMissNum, err := client.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: "2", Detail: true})
	if err != nil || respMissNum.GetBlockHeader() != nil || len(respMissNum.GetBlockid()) != 0 {
		t.Fatalf("P2-R20-08 typed NotFound block num = (%+v, %v), want empty OK", respMissNum, err)
	}
	backend.blockErr = &stubPrunedErr{msg: "block 2 pruned"}
	if _, err := client.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: "2", Detail: true}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("P2-R20-08 pruned block num = %v, want FailedPrecondition", err)
	}
	for _, internalErr := range []error{
		errors.New("rawdb: block 2 decode: corrupt"),
		errors.New("block index segment not found"),
		errors.New("block 2 not found"),
		&stubGRPCNotFoundErr{msg: "block 2 not found", notFound: false},
	} {
		backend.blockErr = internalErr
		if _, err := client.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: "2", Detail: true}); status.Code(err) != codes.Internal {
			t.Fatalf("P2-R20-08 GetBlock num(%v) = %v, want Internal", internalErr, err)
		}
		if _, err := client.GetBlockByNum(context.Background(), &apipb.NumberMessage{Num: 2}); status.Code(err) != codes.Internal {
			t.Fatalf("P2-R20-08 GetBlockByNum(%v) = %v, want Internal", internalErr, err)
		}
	}
	backend.blockErr = nil

	legalHash := "0000000000000002" + strings.Repeat("b", 48)
	backend.hashErr = &stubGRPCNotFoundErr{msg: "block not found", notFound: true}
	respMissHash, err := client.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: legalHash, Detail: true})
	if err != nil || respMissHash.GetBlockHeader() != nil || len(respMissHash.GetBlockid()) != 0 {
		t.Fatalf("P2-R20-08 typed NotFound block hash = (%+v, %v), want empty OK", respMissHash, err)
	}
	backend.hashErr = &stubPrunedErr{msg: "block 2 pruned"}
	if _, err := client.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: legalHash, Detail: true}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("P2-R20-08 pruned block hash = %v, want FailedPrecondition", err)
	}
	for _, internalErr := range []error{
		errors.New("block body missing for indexed block 2 hash " + legalHash),
		errors.New("block index segment not found"),
		errors.New("block not found"),
		&stubGRPCNotFoundErr{msg: "block not found", notFound: false},
	} {
		backend.hashErr = internalErr
		if _, err := client.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: legalHash, Detail: true}); status.Code(err) != codes.Internal {
			t.Fatalf("P2-R20-08 GetBlock hash(%v) = %v, want Internal", internalErr, err)
		}
		hashBytes, _ := hex.DecodeString(legalHash)
		if _, err := client.GetBlockById(context.Background(), &apipb.BytesMessage{Value: hashBytes}); status.Code(err) != codes.Internal {
			t.Fatalf("P2-R20-08 GetBlockById(%v) = %v, want Internal", internalErr, err)
		}
	}
	backend.hashErr = nil

	// P2-R20-01: BlockExtention normalizes non-canonical unknown-field transactions & emits Java-canonical Txid.
	nonCanonTxBytes, _ := hex.DecodeString("0a087002f80101f00102")
	var nonCanonPB corepb.Transaction
	if err := proto.Unmarshal(nonCanonTxBytes, &nonCanonPB); err != nil {
		t.Fatalf("unmarshal non-canon tx: %v", err)
	}
	ncBlk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 11}},
		Transactions: []*corepb.Transaction{&nonCanonPB},
	})
	backend.block = ncBlk
	if backend.blocksByNum != nil {
		backend.blocksByNum[11] = ncBlk
	}
	respNC, err := client.GetBlock(context.Background(), &apipb.BlockReq{IdOrNum: "11", Detail: true})
	if err != nil || len(respNC.GetTransactions()) != 1 {
		t.Fatalf("P2-R20-01 GetBlock non-canon tx = (%+v, %v)", respNC, err)
	}
	const wantNCTxID = "957d1274e792606da4d0b4fae3cae18fadff6dc379e24532d9618c722d608103"
	if gotID := hex.EncodeToString(respNC.GetTransactions()[0].GetTxid()); gotID != wantNCTxID {
		t.Fatalf("P2-R20-01 gRPC BlockExtention Txid = %s, want %s", gotID, wantNCTxID)
	}
	gotNCRaw, _ := proto.Marshal(respNC.GetTransactions()[0].GetTransaction().GetRawData())
	if hex.EncodeToString(gotNCRaw) != "7002f00102f80101" {
		t.Fatalf("P2-R20-01 gRPC BlockExtention Transaction.RawData = %x, want 7002f00102f80101", gotNCRaw)
	}
}

type stubGRPCNotFoundErr struct {
	msg      string
	notFound bool
}

func (e *stubGRPCNotFoundErr) Error() string  { return e.msg }
func (e *stubGRPCNotFoundErr) NotFound() bool { return e.notFound }

func TestGetBlockById_NotFound(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	got, err := client.GetBlockById(context.Background(), &apipb.BytesMessage{Value: make([]byte, 32)})
	if err != nil || got == nil || proto.Size(got) != 0 {
		t.Fatalf("unexpected miss response %v, err %v", got, err)
	}
}

func TestGetBlockById_BackendErrorReturnsInternal(t *testing.T) {
	// P2-R19-06: unexpected backend/storage errors must surface as codes.Internal.
	backendErr := errors.New("rawdb: cold block index corrupt")
	client := newTestClient(t, &testBackend{hashErr: backendErr})
	_, err := client.GetBlockById(context.Background(), &apipb.BytesMessage{Value: make([]byte, 32)})
	if status.Code(err) != codes.Internal {
		t.Fatalf("want Internal, got %v", err)
	}
}

func TestGetBlockByLimitNext(t *testing.T) {
	blk1 := makeBlock(1)
	blk2 := makeBlock(2)
	client := newTestClient(t, &testBackend{blocks: []*types.Block{blk1, blk2}})
	resp, err := client.GetBlockByLimitNext(context.Background(), &apipb.BlockLimit{StartNum: 1, EndNum: 3})
	if err != nil {
		t.Fatalf("GetBlockByLimitNext: %v", err)
	}
	if len(resp.GetBlock()) != 2 {
		t.Fatalf("want 2 blocks, got %d", len(resp.GetBlock()))
	}
}

func TestGetBlockByLimitNext2(t *testing.T) {
	blk1 := makeBlock(1)
	blk2 := makeBlock(2)
	client := newTestClient(t, &testBackend{blocks: []*types.Block{blk1, blk2}})
	resp, err := client.GetBlockByLimitNext2(context.Background(), &apipb.BlockLimit{StartNum: 1, EndNum: 3})
	if err != nil {
		t.Fatalf("GetBlockByLimitNext2: %v", err)
	}
	if len(resp.GetBlock()) != 2 {
		t.Fatalf("want 2 blocks, got %d", len(resp.GetBlock()))
	}
}

func TestGetBlockByLimitNextRejectsInvalidRangeBeforeBackend(t *testing.T) {
	cases := []struct {
		name  string
		start int64
		end   int64
	}{
		{name: "negative start", start: -1, end: 3},
		{name: "negative end", start: 1, end: -3},
		{name: "empty", start: 3, end: 3},
		{name: "reversed", start: 4, end: 3},
	}
	for _, tc := range cases {
		t.Run(tc.name+"/block", func(t *testing.T) {
			backend := &testBackend{}
			client := newTestClient(t, backend)
			got, err := client.GetBlockByLimitNext(context.Background(), &apipb.BlockLimit{StartNum: tc.start, EndNum: tc.end})
			if err != nil || got == nil || proto.Size(got) != 0 {
				t.Fatalf("unexpected miss response %v, err %v", got, err)
			}
			if backend.rangeCalls != 0 {
				t.Fatalf("GetBlocksByRange called %d times for invalid range, want 0", backend.rangeCalls)
			}
		})
		t.Run(tc.name+"/extension", func(t *testing.T) {
			backend := &testBackend{}
			client := newTestClient(t, backend)
			got, err := client.GetBlockByLimitNext2(context.Background(), &apipb.BlockLimit{StartNum: tc.start, EndNum: tc.end})
			if err != nil || got == nil || proto.Size(got) != 0 {
				t.Fatalf("unexpected miss response %v, err %v", got, err)
			}
			if backend.rangeCalls != 0 {
				t.Fatalf("GetBlocksByRange called %d times for invalid range, want 0", backend.rangeCalls)
			}
		})
	}
}

func TestGetBlockByLimitNextBackendErrorHandling(t *testing.T) {
	// P2-R21-06: Only typed NotFound()==true returns empty OK; pruned maps to FailedPrecondition;
	// storage corruption, untyped "not found" text, and NotFound()==false surface as codes.Internal.
	for _, internalErr := range []error{
		errors.New("rawdb: block 2 decode: corrupt"),
		errors.New("block index segment not found"),
		errors.New("block not found"),
		&stubGRPCNotFoundErr{msg: "block 2 not found", notFound: false},
	} {
		backend := &testBackend{rangeErr: internalErr}
		client := newTestClient(t, backend)
		if _, err := client.GetBlockByLimitNext(context.Background(), &apipb.BlockLimit{StartNum: 1, EndNum: 3}); status.Code(err) != codes.Internal {
			t.Fatalf("GetBlockByLimitNext(%v) = %v, want Internal", internalErr, err)
		}
		if _, err := client.GetBlockByLimitNext2(context.Background(), &apipb.BlockLimit{StartNum: 1, EndNum: 3}); status.Code(err) != codes.Internal {
			t.Fatalf("GetBlockByLimitNext2(%v) = %v, want Internal", internalErr, err)
		}
		if backend.rangeCalls != 2 || backend.lastRangeStart != 1 || backend.lastRangeEnd != 3 {
			t.Fatalf("range calls = %d [%d,%d), want 2 [1,3)", backend.rangeCalls, backend.lastRangeStart, backend.lastRangeEnd)
		}
	}

	prunedBackend := &testBackend{rangeErr: &stubPrunedErr{msg: "block 2 pruned"}}
	prunedClient := newTestClient(t, prunedBackend)
	if _, err := prunedClient.GetBlockByLimitNext(context.Background(), &apipb.BlockLimit{StartNum: 1, EndNum: 3}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("GetBlockByLimitNext(pruned) = %v, want FailedPrecondition", err)
	}
	if _, err := prunedClient.GetBlockByLimitNext2(context.Background(), &apipb.BlockLimit{StartNum: 1, EndNum: 3}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("GetBlockByLimitNext2(pruned) = %v, want FailedPrecondition", err)
	}

	notFoundBackend := &testBackend{rangeErr: &stubGRPCNotFoundErr{msg: "block 2 not found", notFound: true}}
	notFoundClient := newTestClient(t, notFoundBackend)
	resp, err := notFoundClient.GetBlockByLimitNext(context.Background(), &apipb.BlockLimit{StartNum: 1, EndNum: 3})
	if err != nil || len(resp.GetBlock()) != 0 {
		t.Fatalf("GetBlockByLimitNext(typed notFound) = (%+v, %v), want empty OK", resp, err)
	}
	resp2, err := notFoundClient.GetBlockByLimitNext2(context.Background(), &apipb.BlockLimit{StartNum: 1, EndNum: 3})
	if err != nil || len(resp2.GetBlock()) != 0 {
		t.Fatalf("GetBlockByLimitNext2(typed notFound) = (%+v, %v), want empty OK", resp2, err)
	}
}

func TestGetBlockByLatestNum(t *testing.T) {
	blk := makeBlock(10)
	client := newTestClient(t, &testBackend{block: blk})
	resp, err := client.GetBlockByLatestNum(context.Background(), &apipb.NumberMessage{Num: 1})
	if err != nil {
		t.Fatalf("GetBlockByLatestNum: %v", err)
	}
	if len(resp.GetBlock()) == 0 {
		t.Fatal("want at least one block")
	}
}

func TestGetBlockByLatestNumBackendErrorHandling(t *testing.T) {
	// P2-R21-06: Only typed NotFound()==true returns empty OK; pruned maps to FailedPrecondition;
	// storage corruption, untyped "not found" text, and NotFound()==false surface as codes.Internal.
	for _, internalErr := range []error{
		errors.New("rawdb: block 10 decode: corrupt"),
		errors.New("block index segment not found"),
		errors.New("block not found"),
		&stubGRPCNotFoundErr{msg: "block 10 not found", notFound: false},
	} {
		backend := &testBackend{block: makeBlock(10), rangeErr: internalErr}
		client := newTestClient(t, backend)
		if _, err := client.GetBlockByLatestNum(context.Background(), &apipb.NumberMessage{Num: 1}); status.Code(err) != codes.Internal {
			t.Fatalf("GetBlockByLatestNum(%v) = %v, want Internal", internalErr, err)
		}
		if _, err := client.GetBlockByLatestNum2(context.Background(), &apipb.NumberMessage{Num: 1}); status.Code(err) != codes.Internal {
			t.Fatalf("GetBlockByLatestNum2(%v) = %v, want Internal", internalErr, err)
		}
		if backend.rangeCalls != 2 {
			t.Fatalf("range calls = %d, want 2", backend.rangeCalls)
		}
	}

	prunedBackend := &testBackend{block: makeBlock(10), rangeErr: &stubPrunedErr{msg: "block 10 pruned"}}
	prunedClient := newTestClient(t, prunedBackend)
	if _, err := prunedClient.GetBlockByLatestNum(context.Background(), &apipb.NumberMessage{Num: 1}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("GetBlockByLatestNum(pruned) = %v, want FailedPrecondition", err)
	}
	if _, err := prunedClient.GetBlockByLatestNum2(context.Background(), &apipb.NumberMessage{Num: 1}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("GetBlockByLatestNum2(pruned) = %v, want FailedPrecondition", err)
	}

	notFoundBackend := &testBackend{block: makeBlock(10), rangeErr: &stubGRPCNotFoundErr{msg: "block 10 not found", notFound: true}}
	notFoundClient := newTestClient(t, notFoundBackend)
	resp, err := notFoundClient.GetBlockByLatestNum(context.Background(), &apipb.NumberMessage{Num: 1})
	if err != nil || len(resp.GetBlock()) != 0 {
		t.Fatalf("GetBlockByLatestNum(typed notFound) = (%+v, %v), want empty OK", resp, err)
	}
	resp2, err := notFoundClient.GetBlockByLatestNum2(context.Background(), &apipb.NumberMessage{Num: 1})
	if err != nil || len(resp2.GetBlock()) != 0 {
		t.Fatalf("GetBlockByLatestNum2(typed notFound) = (%+v, %v), want empty OK", resp2, err)
	}
}

func TestGetTransactionCountByBlockNum(t *testing.T) {
	blk := makeBlock(3)
	client := newTestClient(t, &testBackend{block: blk})
	resp, err := client.GetTransactionCountByBlockNum(context.Background(), &apipb.NumberMessage{Num: 3})
	if err != nil {
		t.Fatalf("GetTransactionCountByBlockNum: %v", err)
	}
	if resp.GetNum() < 0 {
		t.Fatal("negative tx count")
	}
}

func TestGetContract_NotFound(t *testing.T) {
	client := newTestClient(t, &testBackend{contract: nil})
	got, err := client.GetContract(context.Background(), &apipb.BytesMessage{Value: make([]byte, 21)})
	if err != nil || got == nil || proto.Size(got) != 0 {
		t.Fatalf("unexpected miss response %v, err %v", got, err)
	}
}

func TestGetContract_BackendErrorReturnsInternal(t *testing.T) {
	backendErr := errors.New("state latest: contract metadata corrupt")
	client := newTestClient(t, &testBackend{contractErr: backendErr})
	_, err := client.GetContract(context.Background(), &apipb.BytesMessage{Value: make([]byte, 21)})
	if status.Code(err) != codes.Internal {
		t.Fatalf("want Internal, got %v", err)
	}
}

func TestGetContract_PreservesNotFoundError(t *testing.T) {
	client := newTestClient(t, &testBackend{contractErr: errors.New("contract not found")})
	got, err := client.GetContract(context.Background(), &apipb.BytesMessage{Value: make([]byte, 21)})
	if err != nil || got == nil || proto.Size(got) != 0 {
		t.Fatalf("unexpected miss response %v, err %v", got, err)
	}
}

func TestGetContract_Found(t *testing.T) {
	sc := &contractpb.SmartContract{Name: "TestContract", Bytecode: []byte{0x60, 0x80}}
	client := newTestClient(t, &testBackend{contract: sc})
	resp, err := client.GetContract(context.Background(), &apipb.BytesMessage{Value: make([]byte, 21)})
	if err != nil {
		t.Fatalf("GetContract: %v", err)
	}
	if resp.GetName() != "TestContract" {
		t.Fatalf("want TestContract, got %s", resp.GetName())
	}
}

func TestGetContractInfo_BackendErrorReturnsInternal(t *testing.T) {
	backendErr := errors.New("state latest: contract bytecode corrupt")
	client := newTestClient(t, &testBackend{contractErr: backendErr})
	_, err := client.GetContractInfo(context.Background(), &apipb.BytesMessage{Value: make([]byte, 21)})
	if status.Code(err) != codes.Internal {
		t.Fatalf("want Internal, got %v", err)
	}
}

func TestGetContractInfo_Found(t *testing.T) {
	sc := &contractpb.SmartContract{Name: "InfoContract", Bytecode: []byte{0xAB}}
	client := newTestClient(t, &testBackend{contract: sc})
	resp, err := client.GetContractInfo(context.Background(), &apipb.BytesMessage{Value: make([]byte, 21)})
	if err != nil {
		t.Fatalf("GetContractInfo: %v", err)
	}
	if resp.GetSmartContract().GetName() != "InfoContract" {
		t.Fatalf("want InfoContract, got %s", resp.GetSmartContract().GetName())
	}
	if len(resp.GetRuntimecode()) == 0 {
		t.Fatal("want runtimecode populated")
	}
}

func TestListWitnesses(t *testing.T) {
	ws := []*tronapi.WitnessInfo{
		{Address: "000000000000000000000000000000000000000001", VoteCount: 100, URL: "http://witness1.tron", IsJobs: true},
	}
	client := newTestClient(t, &testBackend{witnesses: ws})
	resp, err := client.ListWitnesses(context.Background(), &apipb.EmptyMessage{})
	if err != nil {
		t.Fatalf("ListWitnesses: %v", err)
	}
	if len(resp.GetWitnesses()) != 1 {
		t.Fatalf("want 1 witness, got %d", len(resp.GetWitnesses()))
	}
	if resp.GetWitnesses()[0].GetUrl() != "http://witness1.tron" {
		t.Fatalf("url mismatch: %s", resp.GetWitnesses()[0].GetUrl())
	}
}

func TestGetPaginatedNowWitnessList(t *testing.T) {
	ws := []*tronapi.WitnessInfo{
		{Address: "000000000000000000000000000000000000000001", VoteCount: 100, URL: "w1", IsJobs: true},
		{Address: "000000000000000000000000000000000000000002", VoteCount: 200, URL: "w2", IsJobs: false},
		{Address: "000000000000000000000000000000000000000003", VoteCount: 300, URL: "w3", IsJobs: true},
	}
	client := newTestClient(t, &testBackend{witnesses: ws})
	resp, err := client.GetPaginatedNowWitnessList(context.Background(), &apipb.PaginatedMessage{Offset: 1, Limit: 1})
	if err != nil {
		t.Fatalf("GetPaginatedNowWitnessList: %v", err)
	}
	if len(resp.GetWitnesses()) != 1 || string(resp.GetWitnesses()[0].GetUrl()) != "w2" {
		t.Fatalf("page = %+v, want second witness", resp.GetWitnesses())
	}

	resp, err = client.GetPaginatedNowWitnessList(context.Background(), &apipb.PaginatedMessage{Offset: -1, Limit: 1})
	if err != nil || proto.Size(resp) != 0 {
		t.Fatalf("negative offset response = %v, err %v", resp, err)
	}
}

func TestGetNextMaintenanceTime(t *testing.T) {
	client := newTestClient(t, &testBackend{nextMaint: 1234567890000})
	resp, err := client.GetNextMaintenanceTime(context.Background(), &apipb.EmptyMessage{})
	if err != nil {
		t.Fatalf("GetNextMaintenanceTime: %v", err)
	}
	if resp.GetNum() != 1234567890000 {
		t.Fatalf("want 1234567890000, got %d", resp.GetNum())
	}
}

// ── PR-A2 tests ──────────────────────────────────────────────────────────────

func TestGetAccountResource_Empty(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	resp, err := client.GetAccountResource(context.Background(), &corepb.Account{Address: make([]byte, 21)})
	if err != nil {
		t.Fatalf("GetAccountResource: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestGetDelegatedResourceV2_Empty(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	resp, err := client.GetDelegatedResourceV2(context.Background(), &apipb.DelegatedResourceMessage{
		FromAddress: make([]byte, 21),
		ToAddress:   make([]byte, 21),
	})
	if err != nil {
		t.Fatalf("GetDelegatedResourceV2: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestGetDelegatedResource_Legacy(t *testing.T) {
	client := newTestClient(t, &testBackend{
		delegatedResources: []*tronapi.DelegatedResourceInfo{{
			FrozenBalanceForBandwidth: 123,
			ExpireTimeForBandwidth:    456,
		}},
	})
	resp, err := client.GetDelegatedResource(context.Background(), &apipb.DelegatedResourceMessage{
		FromAddress: make([]byte, 21),
		ToAddress:   make([]byte, 21),
	})
	if err != nil {
		t.Fatalf("GetDelegatedResource: %v", err)
	}
	if len(resp.GetDelegatedResource()) != 1 || resp.GetDelegatedResource()[0].GetFrozenBalanceForBandwidth() != 123 {
		t.Fatalf("GetDelegatedResource = %+v, want legacy resource", resp.GetDelegatedResource())
	}
}

func TestGetDelegatedResourceAccountIndex_Legacy(t *testing.T) {
	to := grpcTestBytes(common.AddressLength, 0x33)
	client := newTestClient(t, &testBackend{
		legacyDelegIndex: &corepb.DelegatedResourceAccountIndex{
			Account:    grpcTestBytes(common.AddressLength, 0x22),
			ToAccounts: [][]byte{to},
		},
	})
	resp, err := client.GetDelegatedResourceAccountIndex(context.Background(), &apipb.BytesMessage{Value: grpcTestBytes(common.AddressLength, 0x22)})
	if err != nil {
		t.Fatalf("GetDelegatedResourceAccountIndex: %v", err)
	}
	if len(resp.GetToAccounts()) != 1 || !bytes.Equal(resp.GetToAccounts()[0], to) {
		t.Fatalf("GetDelegatedResourceAccountIndex = %+v, want %x", resp.GetToAccounts(), to)
	}
}

func TestGetRewardInfo_Zero(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	resp, err := client.GetRewardInfo(context.Background(), &apipb.BytesMessage{Value: make([]byte, 21)})
	if err != nil {
		t.Fatalf("GetRewardInfo: %v", err)
	}
	if resp.GetNum() != 0 {
		t.Fatalf("want 0, got %d", resp.GetNum())
	}
}

func TestGetBrokerageInfo(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	resp, err := client.GetBrokerageInfo(context.Background(), &apipb.BytesMessage{Value: make([]byte, 21)})
	if err != nil {
		t.Fatalf("GetBrokerageInfo: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestGetAssetIssueList_Empty(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	resp, err := client.GetAssetIssueList(context.Background(), &apipb.EmptyMessage{})
	if err != nil {
		t.Fatalf("GetAssetIssueList: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestAssetIssueLiveQueriesSurfaceBackendError(t *testing.T) {
	backendErr := errors.New("cold head asset state root corrupt")
	client := newTestClient(t, &testBackend{assetErr: backendErr})

	checks := []struct {
		name string
		call func() error
	}{
		{name: "GetAssetIssueById", call: func() error {
			_, err := client.GetAssetIssueById(context.Background(), &apipb.BytesMessage{Value: []byte("1000001")})
			return err
		}},
		{name: "GetAssetIssueByAccount", call: func() error {
			_, err := client.GetAssetIssueByAccount(context.Background(), &corepb.Account{Address: make([]byte, 21)})
			return err
		}},
		{name: "GetAssetIssueList", call: func() error {
			_, err := client.GetAssetIssueList(context.Background(), &apipb.EmptyMessage{})
			return err
		}},
		{name: "GetPaginatedAssetIssueList", call: func() error {
			_, err := client.GetPaginatedAssetIssueList(context.Background(), &apipb.PaginatedMessage{Offset: 0, Limit: 10})
			return err
		}},
	}
	for _, check := range checks {
		err := check.call()
		if status.Code(err) != codes.Internal {
			t.Fatalf("%s error = %v, want Internal", check.name, err)
		}
	}
}

func TestGetMarketOrderById_NotFound(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	_, err := client.GetMarketOrderById(context.Background(), &apipb.BytesMessage{Value: make([]byte, 32)})
	if status.Code(err) != codes.Internal || status.Convert(err).Message() != "order not found in store" {
		t.Fatalf("unexpected market error: %v", err)
	}
}

func TestMarketLiveQueriesSurfaceBackendError(t *testing.T) {
	backendErr := errors.New("cold head market state root corrupt")
	client := newTestClient(t, &testBackend{marketErr: backendErr})

	checks := []struct {
		name string
		call func() error
	}{
		{name: "GetMarketOrderById", call: func() error {
			_, err := client.GetMarketOrderById(context.Background(), &apipb.BytesMessage{Value: []byte("order")})
			return err
		}},
		{name: "GetMarketOrderByAccount", call: func() error {
			_, err := client.GetMarketOrderByAccount(context.Background(), &apipb.BytesMessage{Value: make([]byte, 21)})
			return err
		}},
		{name: "GetMarketPriceByPair", call: func() error {
			_, err := client.GetMarketPriceByPair(context.Background(), &corepb.MarketOrderPair{
				SellTokenId: []byte("sell"),
				BuyTokenId:  []byte("buy"),
			})
			return err
		}},
		{name: "GetMarketOrderListByPair", call: func() error {
			_, err := client.GetMarketOrderListByPair(context.Background(), &corepb.MarketOrderPair{
				SellTokenId: []byte("sell"),
				BuyTokenId:  []byte("buy"),
			})
			return err
		}},
		{name: "GetMarketPairList", call: func() error {
			_, err := client.GetMarketPairList(context.Background(), &apipb.EmptyMessage{})
			return err
		}},
	}
	for _, check := range checks {
		err := check.call()
		if status.Code(err) != codes.Internal {
			t.Fatalf("%s error = %v, want Internal", check.name, err)
		}
	}
}

func TestListNodes_Empty(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	resp, err := client.ListNodes(context.Background(), &apipb.EmptyMessage{})
	if err != nil {
		t.Fatalf("ListNodes: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestGetNodeInfo(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	resp, err := client.GetNodeInfo(context.Background(), &apipb.EmptyMessage{})
	if err != nil {
		t.Fatalf("GetNodeInfo: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
	if resp.GetConfigNodeInfo() == nil || !strings.HasPrefix(resp.GetConfigNodeInfo().GetCodeVersion(), "go-tron/v") {
		t.Fatalf("ConfigNodeInfo.CodeVersion = %q, want go-tron/v prefix", resp.GetConfigNodeInfo().GetCodeVersion())
	}
}

func TestListProposals_Empty(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	resp, err := client.ListProposals(context.Background(), &apipb.EmptyMessage{})
	if err != nil {
		t.Fatalf("ListProposals: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestProposalListQueriesSurfaceBackendError(t *testing.T) {
	client := newTestClient(t, &testBackend{proposalErr: errors.New("cold proposal state corrupt")})
	tests := []struct {
		name string
		call func() error
	}{
		{name: "ListProposals", call: func() error {
			_, err := client.ListProposals(context.Background(), &apipb.EmptyMessage{})
			return err
		}},
		{name: "GetPaginatedProposalList", call: func() error {
			_, err := client.GetPaginatedProposalList(context.Background(), &apipb.PaginatedMessage{Offset: 0, Limit: 10})
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.call(); status.Code(err) != codes.Internal {
				t.Fatalf("%s error = %v, want Internal", tt.name, err)
			}
		})
	}
}

func TestListExchanges_Empty(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	resp, err := client.ListExchanges(context.Background(), &apipb.EmptyMessage{})
	if err != nil {
		t.Fatalf("ListExchanges: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestGetExchangeById_Found(t *testing.T) {
	client := newTestClient(t, &testBackend{
		exchange: &corepb.Exchange{
			ExchangeId:         7,
			FirstTokenBalance:  70,
			SecondTokenBalance: 700,
		},
	})
	resp, err := client.GetExchangeById(context.Background(), &apipb.BytesMessage{Value: []byte{0, 0, 0, 0, 0, 0, 0, 7}})
	if err != nil {
		t.Fatalf("GetExchangeById: %v", err)
	}
	if resp.GetExchangeId() != 7 || resp.GetFirstTokenBalance() != 70 {
		t.Fatalf("GetExchangeById = %+v, want exchange 7", resp)
	}
}

func TestGetExchangeById_NotFound(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	got, err := client.GetExchangeById(context.Background(), &apipb.BytesMessage{Value: []byte{0, 0, 0, 0, 0, 0, 0, 7}})
	if err != nil || got == nil || proto.Size(got) != 0 {
		t.Fatalf("unexpected miss response %v, err %v", got, err)
	}
}

func TestExchangeLiveQueriesSurfaceBackendError(t *testing.T) {
	client := newTestClient(t, &testBackend{exchangeErr: errors.New("cold exchange state corrupt")})
	tests := []struct {
		name string
		call func() error
	}{
		{name: "ListExchanges", call: func() error {
			_, err := client.ListExchanges(context.Background(), &apipb.EmptyMessage{})
			return err
		}},
		{name: "GetExchangeById", call: func() error {
			_, err := client.GetExchangeById(context.Background(), &apipb.BytesMessage{Value: []byte{0, 0, 0, 0, 0, 0, 0, 7}})
			return err
		}},
		{name: "GetPaginatedExchangeList", call: func() error {
			_, err := client.GetPaginatedExchangeList(context.Background(), &apipb.PaginatedMessage{Offset: 0, Limit: 10})
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.call(); status.Code(err) != codes.Internal {
				t.Fatalf("%s error = %v, want Internal", tt.name, err)
			}
		})
	}
}

func TestGetTransactionInfoById_NotFound(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	got, err := client.GetTransactionInfoById(context.Background(), &apipb.BytesMessage{Value: make([]byte, 32)})
	if err != nil || got == nil || proto.Size(got) != 0 {
		t.Fatalf("unexpected miss response %v, err %v", got, err)
	}
}

func TestGetTransactionInfoById_BackendErrorReturnsInternal(t *testing.T) {
	backendErr := errors.New("rawdb: cold tx lookup corrupt")
	client := newTestClient(t, &testBackend{txInfoErr: backendErr})
	_, err := client.GetTransactionInfoById(context.Background(), &apipb.BytesMessage{Value: make([]byte, 32)})
	if status.Code(err) != codes.Internal {
		t.Fatalf("want Internal, got %v", err)
	}
}

func TestGetTransactionInfoByBlockNum_Empty(t *testing.T) {
	blk := makeBlock(1)
	client := newTestClient(t, &testBackend{block: blk})
	resp, err := client.GetTransactionInfoByBlockNum(context.Background(), &apipb.NumberMessage{Num: 1})
	if err != nil {
		t.Fatalf("GetTransactionInfoByBlockNum: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestGetTransactionInfoByBlockNumBackendErrorReturnsInternal(t *testing.T) {
	backendErr := errors.New("rawdb: transaction info block 1 decode: corrupt")
	client := newTestClient(t, &testBackend{txInfoByBlockErr: backendErr})
	resp, err := client.GetTransactionInfoByBlockNum(context.Background(), &apipb.NumberMessage{Num: 1})
	if status.Code(err) != codes.Internal {
		t.Fatalf("want Internal, got resp=%+v err=%v", resp, err)
	}
}

func TestGetTransactionListFromPending_Empty(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	resp, err := client.GetTransactionListFromPending(context.Background(), &apipb.EmptyMessage{})
	if err != nil {
		t.Fatalf("GetTransactionListFromPending: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestTotalTransaction(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	resp, err := client.TotalTransaction(context.Background(), &apipb.EmptyMessage{})
	if err != nil {
		t.Fatalf("TotalTransaction: %v", err)
	}
	if resp.GetNum() != 0 {
		t.Fatalf("want 0, got %d", resp.GetNum())
	}
}

func TestGetBurnTrx(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	resp, err := client.GetBurnTrx(context.Background(), &apipb.EmptyMessage{})
	if err != nil {
		t.Fatalf("GetBurnTrx: %v", err)
	}
	if resp.GetNum() != 0 {
		t.Fatalf("want 0, got %d", resp.GetNum())
	}
}

func TestTotalTransactionBackendError(t *testing.T) {
	client := newTestClient(t, &testBackend{totalTxErr: errors.New("rawdb: decode total transaction count")})
	_, err := client.TotalTransaction(context.Background(), &apipb.EmptyMessage{})
	if status.Code(err) != codes.Internal {
		t.Fatalf("TotalTransaction error = %v, want Internal", err)
	}
}

// ── PR-B tests ───────────────────────────────────────────────────────────────

func TestCreateTransaction_MissingRequest(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	got, err := client.CreateTransaction(context.Background(), &contractpb.TransferContract{})
	if err != nil || got == nil || proto.Size(got) != 0 {
		t.Fatalf("expected empty transaction, got %v err %v", got, err)
	}
}

func TestCreateTransaction2_ValidationResult(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	got, err := client.CreateTransaction2(context.Background(), &contractpb.TransferContract{})
	if err != nil || got.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR || !strings.HasPrefix(string(got.GetResult().GetMessage()), "Contract validate error : ") {
		t.Fatalf("expected validation result, got %v err %v", got, err)
	}
}

func TestBroadcastTransaction_Success(t *testing.T) {
	blk := makeBlock(1)
	client := newTestClient(t, &testBackend{block: blk})
	resp, err := client.BroadcastTransaction(context.Background(), &corepb.Transaction{
		RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TransferContract}}},
	})
	if err != nil {
		t.Fatalf("BroadcastTransaction: %v", err)
	}
	if !resp.GetResult() {
		t.Fatalf("expected success, got: %s", resp.GetMessage())
	}
}

func TestFreezeBalanceV2_ValidationResult(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	got, err := client.FreezeBalanceV2(context.Background(), &contractpb.FreezeBalanceV2Contract{})
	if err != nil || got.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR || !strings.HasPrefix(string(got.GetResult().GetMessage()), "Contract validate error : ") {
		t.Fatalf("expected validation result, got %v err %v", got, err)
	}
}

func TestDelegateResource_ValidationResult(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	got, err := client.DelegateResource(context.Background(), &contractpb.DelegateResourceContract{})
	if err != nil || got.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR || !strings.HasPrefix(string(got.GetResult().GetMessage()), "Contract validate error : ") {
		t.Fatalf("expected validation result, got %v err %v", got, err)
	}
}

func TestProposalCreate_ValidationResult(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	got, err := client.ProposalCreate(context.Background(), &contractpb.ProposalCreateContract{})
	if err != nil || got.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR || !strings.HasPrefix(string(got.GetResult().GetMessage()), "Contract validate error : ") {
		t.Fatalf("expected validation result, got %v err %v", got, err)
	}
}

func TestDeployContract_ValidationResult(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	got, err := client.DeployContract(context.Background(), &contractpb.CreateSmartContract{})
	if err != nil || got.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR || !strings.HasPrefix(string(got.GetResult().GetMessage()), "Contract validate error : ") {
		t.Fatalf("expected validation result, got %v err %v", got, err)
	}
}

func TestEstimateEnergy_InvalidArgument(t *testing.T) {
	backend := &testBackend{
		estimateEnergy:       4242,
		lastEstimateContract: common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x11}, 20)...)),
	}
	client := newTestClient(t, backend)
	// Transport-level empty TriggerSmartContract (P2-R12-09 / §5.3): reaches backend constant
	// deployment (proving actual backend invocation via non-zero sentinel + call counter).
	emptyResp, err := client.EstimateEnergy(context.Background(), &contractpb.TriggerSmartContract{})
	if err != nil {
		t.Fatalf("EstimateEnergy empty request returned transport error %v, want RPC response envelope", err)
	}
	if !emptyResp.GetResult().GetResult() || emptyResp.GetResult().GetCode() != apipb.Return_SUCCESS ||
		emptyResp.GetEnergyRequired() != 4242 || backend.estimateCalls != 1 || backend.lastEstimateContract != (common.Address{}) {
		t.Fatalf("EstimateEnergy empty request = (%+v, calls=%d, lastContract=%s), want SUCCESS + energy=4242 + 1 backend call with zero contract",
			emptyResp, backend.estimateCalls, backend.lastEstimateContract.Hex())
	}

	// Malformed non-empty contract address is rejected with CONTRACT_VALIDATE_ERROR BEFORE backend.
	resp, err := client.EstimateEnergy(context.Background(), &contractpb.TriggerSmartContract{
		ContractAddress: []byte{0x01, 0x02},
	})
	if err != nil {
		t.Fatalf("EstimateEnergy invalid contract address returned transport error %v, want CONTRACT_VALIDATE_ERROR envelope", err)
	}
	if resp.GetResult().GetResult() || resp.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR ||
		string(resp.GetResult().GetMessage()) != "Contract validate error : Smart contract is not exist." ||
		resp.GetEnergyRequired() != 0 || backend.estimateCalls != 1 {
		t.Fatalf("EstimateEnergy invalid contract address = (%+v, calls=%d), want CONTRACT_VALIDATE_ERROR with 0 additional backend calls", resp, backend.estimateCalls)
	}
}

// ── PR-C/E tests ─────────────────────────────────────────────────────────────

func TestGetTransactionSignWeight(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	resp, err := client.GetTransactionSignWeight(context.Background(), &corepb.Transaction{
		RawData: &corepb.TransactionRaw{},
	})
	if err != nil {
		t.Fatalf("GetTransactionSignWeight: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestGetPaginatedAssetIssueList(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	resp, err := client.GetPaginatedAssetIssueList(context.Background(), &apipb.PaginatedMessage{Offset: 0, Limit: 10})
	if err != nil {
		t.Fatalf("GetPaginatedAssetIssueList: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestGetAssetIssueByNameAndListByName(t *testing.T) {
	asset := &contractpb.AssetIssueContract{
		Id:          "1000001",
		Name:        []byte("TOKEN"),
		TotalSupply: 99,
	}
	client := newTestClient(t, &testBackend{
		assetByName: asset,
		assets:      []*contractpb.AssetIssueContract{asset},
	})

	byName, err := client.GetAssetIssueByName(context.Background(), &apipb.BytesMessage{Value: []byte("TOKEN")})
	if err != nil {
		t.Fatalf("GetAssetIssueByName: %v", err)
	}
	if byName.GetId() != "1000001" || byName.GetTotalSupply() != 99 {
		t.Fatalf("GetAssetIssueByName = %+v, want asset", byName)
	}

	list, err := client.GetAssetIssueListByName(context.Background(), &apipb.BytesMessage{Value: []byte("TOKEN")})
	if err != nil {
		t.Fatalf("GetAssetIssueListByName: %v", err)
	}
	if len(list.GetAssetIssue()) != 1 || list.GetAssetIssue()[0].GetId() != "1000001" {
		t.Fatalf("GetAssetIssueListByName = %+v, want one asset", list.GetAssetIssue())
	}
}

func TestGetAssetIssueByNameNotFound(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	got, err := client.GetAssetIssueByName(context.Background(), &apipb.BytesMessage{Value: []byte("MISSING")})
	if err != nil || got == nil || proto.Size(got) != 0 {
		t.Fatalf("unexpected miss response %v, err %v", got, err)
	}

	list, err := client.GetAssetIssueListByName(context.Background(), &apipb.BytesMessage{Value: []byte("MISSING")})
	if err != nil {
		t.Fatalf("GetAssetIssueListByName missing: %v", err)
	}
	if len(list.GetAssetIssue()) != 0 {
		t.Fatalf("missing list has %d assets, want 0", len(list.GetAssetIssue()))
	}
}

func TestGetPaginatedProposalList(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	resp, err := client.GetPaginatedProposalList(context.Background(), &apipb.PaginatedMessage{Offset: 0, Limit: 10})
	if err != nil {
		t.Fatalf("GetPaginatedProposalList: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestGetBandwidthPrices(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	resp, err := client.GetBandwidthPrices(context.Background(), &apipb.EmptyMessage{})
	if err != nil {
		t.Fatalf("GetBandwidthPrices: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestGetEnergyPrices(t *testing.T) {
	client := newTestClient(t, &testBackend{})
	resp, err := client.GetEnergyPrices(context.Background(), &apipb.EmptyMessage{})
	if err != nil {
		t.Fatalf("GetEnergyPrices: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func (b *testBackend) GetPaginatedNowWitnessList(offset, limit int64) ([]*tronapi.WitnessInfo, error) {
	witnesses, err := b.ListWitnesses()
	return tronapi.WitnessPage(witnesses, offset, limit), err
}

func (b *testBackend) GetPaginatedNowWitnessListAt(blockNum uint64, offset, limit int64) ([]*tronapi.WitnessInfo, error) {
	witnesses, err := b.ListWitnessesAt(blockNum)
	return tronapi.WitnessPage(witnesses, offset, limit), err
}

func TestExchangeCreateContractValidateErrorMapsToExtensionCode(t *testing.T) {
	client := newTestClient(t, &testBackend{
		buildContractErr: &tronapi.ContractValidateError{
			Err: errors.New("exchange is closed"),
		},
	})
	resp, err := client.ExchangeCreate(context.Background(), &contractpb.ExchangeCreateContract{
		OwnerAddress:       common.Address{0x41, 0x01}.Bytes(),
		FirstTokenId:       []byte("_"),
		FirstTokenBalance:  100,
		SecondTokenId:      []byte("1000001"),
		SecondTokenBalance: 100,
	})
	if err != nil {
		t.Fatalf("ExchangeCreate should map ContractValidateError to TransactionExtention, got gRPC err: %v", err)
	}
	if resp.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR {
		t.Fatalf("ExchangeCreate Result.Code = %v, want CONTRACT_VALIDATE_ERROR", resp.GetResult().GetCode())
	}
}

func TestVoteWitnessAccount2RejectsNilVoteAndPreservesDuplicates(t *testing.T) {
	var captured *contractpb.VoteWitnessContract
	be := &testBackend{
		onBuildContract: func(ct corepb.Transaction_Contract_ContractType, msg proto.Message) {
			if vw, ok := msg.(*contractpb.VoteWitnessContract); ok {
				captured = vw
			}
		},
	}
	client := newTestClient(t, be)
	owner := common.Address{0x41, 0x01}.Bytes()
	w1 := common.Address{0x41, 0x02}.Bytes()

	// 1) Nil *Vote element must return a validation result instead of panicking!
	_, err := client.VoteWitnessAccount2(context.Background(), &contractpb.VoteWitnessContract{
		OwnerAddress: owner,
		Votes:        []*contractpb.VoteWitnessContract_Vote{nil},
	})
	// Note: protobuf wire marshal serializes a nil element in repeated message slice
	// as an empty Vote{} on the client side; calling Server directly tests in-process nil pointer safety.
	srv := grpcapi.NewServer(be, "")
	if ext, directErr := srv.VoteWitnessAccount2(context.Background(), &contractpb.VoteWitnessContract{
		OwnerAddress: owner,
		Votes:        []*contractpb.VoteWitnessContract_Vote{nil},
	}); directErr != nil || ext.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR {
		t.Fatalf("direct VoteWitnessAccount2(nil vote) err = %v, want validation result", directErr)
	}
	_ = err

	// 2) Duplicate witness entries MUST be preserved in order (not collapsed by a Go map)!
	_, err = client.VoteWitnessAccount2(context.Background(), &contractpb.VoteWitnessContract{
		OwnerAddress: owner,
		Votes: []*contractpb.VoteWitnessContract_Vote{
			{VoteAddress: w1, VoteCount: 10},
			{VoteAddress: w1, VoteCount: 20},
		},
	})
	if err != nil {
		t.Fatalf("VoteWitnessAccount2: %v", err)
	}
	if captured == nil || len(captured.Votes) != 2 || captured.Votes[0].VoteCount != 10 || captured.Votes[1].VoteCount != 20 {
		t.Fatalf("VoteWitnessAccount2 collapsed duplicate votes: got %+v", captured)
	}
}

func TestGRPCProtobufAdmissionGuardAndBuilderValidateMapping(t *testing.T) {
	be := &testBackend{
		buildContractErr: &tronapi.ContractValidateError{Err: errors.New("amount must be greater than 0")},
	}
	srv := grpcapi.NewServer(be, "127.0.0.1:0")
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer func() { _ = srv.Stop() }()

	conn, err := grpc.Dial(srv.ListenAddr(), grpc.WithInsecure())
	if err != nil {
		t.Fatalf("grpc.Dial: %v", err)
	}
	defer conn.Close()
	client := apipb.NewWalletClient(conn)

	// 1. CreateTransaction2 & DeployContract map ContractValidateError to Return_CONTRACT_VALIDATE_ERROR (status OK).
	owner := common.Address{0x41, 0x01}.Bytes()
	to := common.Address{0x41, 0x02}.Bytes()
	ext, err := client.CreateTransaction2(context.Background(), &contractpb.TransferContract{
		OwnerAddress: owner,
		ToAddress:    to,
		Amount:       -1,
	})
	if err != nil {
		t.Fatalf("CreateTransaction2 should return Result error, got transport err: %v", err)
	}
	if ext.GetResult().GetResult() || ext.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR {
		t.Fatalf("CreateTransaction2 Result = %+v, want CONTRACT_VALIDATE_ERROR", ext.GetResult())
	}

	depExt, err := client.DeployContract(context.Background(), &contractpb.CreateSmartContract{
		OwnerAddress: owner,
		NewContract:  &contractpb.SmartContract{ConsumeUserResourcePercent: 500},
	})
	if err != nil {
		t.Fatalf("DeployContract should return Result error, got transport err: %v", err)
	}
	if depExt.GetResult().GetResult() || depExt.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR {
		t.Fatalf("DeployContract Result = %+v, want CONTRACT_VALIDATE_ERROR", depExt.GetResult())
	}

	// 2. Guarded proto codec rejects legacy StartGroup/EndGroup wire tags and >50,000 fields BEFORE unmarshal.
	counter := metrics.GetOrRegisterCounter("grpc/errors/protocol_Wallet/GetBurnTrx", nil)
	before := counter.Snapshot().Count()
	groupPayload := []byte{0x0b, 0x0c} // field 1 StartGroup (wt=3), field 1 EndGroup (wt=4)
	var out apipb.NumberMessage
	err = conn.Invoke(context.Background(), "/protocol.Wallet/GetBurnTrx", groupPayload, &out, grpc.CallContentSubtype("proto"), grpc.ForceCodec(rawBytesTestCodec{}))
	if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "protobuf request rejected by admission guard") {
		t.Fatalf("StartGroup gRPC wire payload err = %v, want admission guard rejection", err)
	}

	manyFields := bytes.Repeat([]byte{0x08, 0x01}, 50001) // 50,001 varint field occurrences
	err = conn.Invoke(context.Background(), "/protocol.Wallet/GetBurnTrx", manyFields, &out, grpc.CallContentSubtype("proto"), grpc.ForceCodec(rawBytesTestCodec{}))
	if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "protobuf request rejected by admission guard") {
		t.Fatalf(">50,000-field gRPC wire payload err = %v, want admission guard rejection", err)
	}
	if got := counter.Snapshot().Count() - before; got != 2 {
		t.Fatalf("recorded %d admission errors, want 2", got)
	}
}

type rawBytesTestCodec struct{}

func (rawBytesTestCodec) Name() string { return "proto" }
func (rawBytesTestCodec) Marshal(v any) ([]byte, error) {
	if raw, ok := v.([]byte); ok {
		return raw, nil
	}
	return proto.Marshal(v.(proto.Message))
}
func (rawBytesTestCodec) Unmarshal(data []byte, v any) error {
	return proto.Unmarshal(data, v.(proto.Message))
}
