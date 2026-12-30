package tronapi

import (
	"context"
	"encoding/json"
	"errors"
	"sort"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

// NodeConfigInfo is the standard config payload shared by HTTP and gRPC.
type NodeConfigInfo = corepb.NodeInfo_ConfigNodeInfo

// ContractValidateError classifies a contract validation failure
// (java-tron ContractValidateException / VMIllegalException -> CONTRACT_VALIDATE_ERROR).
type ContractValidateError struct {
	Err error
	Msg string // optional Java-compatible validation message
}

func (e *ContractValidateError) Error() string {
	if e == nil {
		return ""
	}
	if e.Msg != "" {
		return e.Msg
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	return ""
}

func (e *ContractValidateError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// ContractExeError classifies a TVM execution failure
// (java-tron RuntimeException / failed estimate probe -> CONTRACT_EXE_ERROR).
type ContractExeError struct {
	Err error
	Msg string // optional Java-compatible runtime message (e.g. "REVERT opcode executed")
}

func (e *ContractExeError) Error() string {
	if e == nil {
		return ""
	}
	if e.Msg != "" {
		return e.Msg
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	return ""
}

func (e *ContractExeError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// ContractInfraError classifies a storage, state, codec, or infrastructure
// failure during contract validation or simulation (maps to OTHER_ERROR even
// when the underlying message contains validation-like substrings such as "invalid").
type ContractInfraError struct {
	Err error
}

func (e *ContractInfraError) Error() string {
	if e == nil || e.Err == nil {
		return ""
	}
	return e.Err.Error()
}

func (e *ContractInfraError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

type NodeInfo struct {
	Block               string                      `json:"block"`
	SolidityBlock       string                      `json:"solidityBlock"`
	BeginSyncNum        int64                       `json:"beginSyncNum"`
	CurrentConnectCount int32                       `json:"currentConnectCount"`
	ActiveConnectCount  int32                       `json:"activeConnectCount"`
	PassiveConnectCount int32                       `json:"passiveConnectCount"`
	TotalFlow           int64                       `json:"totalFlow"`
	PeerList            []*corepb.NodeInfo_PeerInfo `json:"peerList"`
	CheatWitnessInfoMap map[string]string           `json:"cheatWitnessInfoMap,omitempty"`
	Client              string                      `json:"client"`
	Version             string                      `json:"version"`
	ProtocolVersion     string                      `json:"protocolVersion,omitempty"`
	ConfigNodeInfo      *NodeConfigInfo             `json:"configNodeInfo,omitempty"`
	CurrentBlock        uint64                      `json:"currentBlock"`
	// LastInsertTime is the Unix-millisecond timestamp of the last block that
	// successfully reached the canonical chain. It distinguishes a genuinely
	// idle node from an API response that merely happens to repeat a height.
	LastInsertTime int64     `json:"lastInsertTime"`
	Sync           *SyncInfo `json:"syncInfo,omitempty"`
}

// SyncInfo is the HTTP diagnostic view of the downloader. It intentionally
// lives outside the java-tron protobuf NodeInfo message: adding JSON fields is
// backward compatible for wallet clients, while changing the imported proto
// would break wire compatibility.
type SyncInfo struct {
	Active                bool                `json:"active"`
	Paused                bool                `json:"paused"`
	PeerCount             int                 `json:"peerCount"`
	SyncPeerCount         int                 `json:"syncPeerCount"`
	TargetHead            uint64              `json:"targetHead"`
	AppliedTip            uint64              `json:"appliedTip"`
	SessionBlocks         int                 `json:"sessionBlocks"`
	SessionTransactions   int                 `json:"sessionTransactions"`
	Remaining             int64               `json:"remaining"`
	Inflight              int                 `json:"inflight"`
	BufferedBlocks        int                 `json:"bufferedBlocks"`
	BufferedBytes         int64               `json:"bufferedBytes"`
	FetchBackpressured    bool                `json:"fetchBackpressured"`
	RequestedBlocks       int                 `json:"requestedBlocks"`
	RetryBlocks           int                 `json:"retryBlocks"`
	RetainedDecodedBlocks int                 `json:"retainedDecodedBlocks"`
	RetainedDecodedBytes  int64               `json:"retainedDecodedBytes"`
	PauseBlock            uint64              `json:"pauseBlock,omitempty"`
	PauseTime             string              `json:"pauseTime,omitempty"`
	PauseError            string              `json:"pauseError,omitempty"`
	LastPeerFailure       string              `json:"lastPeerFailure,omitempty"`
	LastPeerFailureTime   string              `json:"lastPeerFailureTime,omitempty"`
	HistoryBacklog        *HistoryBacklogInfo `json:"historyBacklog,omitempty"`
}

// HistoryBacklogInfo describes an intentional import-capacity hold; it does
// not change the canonical failure/paused fields or the protobuf wire format.
type HistoryBacklogInfo struct {
	Enabled         bool   `json:"enabled"`
	Holding         bool   `json:"holding"`
	Reason          string `json:"reason"`
	HighBlocks      uint64 `json:"highBlocks"`
	LowBlocks       uint64 `json:"lowBlocks"`
	HeadBlock       uint64 `json:"headBlock"`
	EligibleBlock   uint64 `json:"eligibleBlock"`
	PublishedBlock  uint64 `json:"publishedBlock"`
	LagBlocks       uint64 `json:"lagBlocks"`
	HeadGapBlocks   uint64 `json:"headGapBlocks"`
	ObservedAt      string `json:"observedAt,omitempty"`
	CheckedAt       string `json:"checkedAt,omitempty"`
	Since           string `json:"since,omitempty"`
	LastError       string `json:"lastError,omitempty"`
	Checks          uint64 `json:"checks"`
	ProbeErrors     uint64 `json:"probeErrors"`
	HoldTransitions uint64 `json:"holdTransitions"`
}

type TriggerResult struct {
	Result               []byte                        `json:"result"`
	EnergyUsed           int64                         `json:"energy_used"`
	EnergyPenalty        int64                         `json:"energy_penalty"`
	Transaction          *corepb.Transaction           `json:"transaction,omitempty"`
	Reverted             bool                          `json:"-"`
	RuntimeError         string                        `json:"-"`
	Logs                 []*corepb.TransactionInfo_Log `json:"logs,omitempty"`
	InternalTransactions []*corepb.InternalTransaction `json:"internal_transactions,omitempty"`
}

// ErrDataWordOverflow mirrors java-tron DataWord.java:90-92 when a raw caller
// or origin address exceeds 32 bytes.
var ErrDataWordOverflow = errors.New("Data word can't exceed 32 bytes")

// ErrEmptyContractRuntime mirrors java-tron VMActuator.java:526-570 when
// calling an existing contract whose runtime bytecode is legitimately empty
// (throwing Java 17 NullPointerException on program.getResult() ->
// CONTRACT_EXE_ERROR on gRPC, OTHER_ERROR on HTTP).
var ErrEmptyContractRuntime = errors.New(`Cannot invoke "org.tron.core.vm.program.Program.getResult()" because "this.program" is null`)

// ErrNonUniqueAsset mirrors java-tron Wallet.getAssetIssueByName throwing
// NonUniqueObjectException when multiple TRC10 assets match the requested name/ID.
var ErrNonUniqueAsset = errors.New("To get more than one asset, please use getAssetIssueById syntax")

// ContractCallOptions carries optional TRX value, TRC10 token transfer, and
// fee/energy-limit overrides for smart-contract simulation and transaction
// building.
type ContractCallOptions struct {
	CallValue               int64
	TokenID                 int64
	CallTokenValue          int64
	FeeLimit                int64
	EnergyLimit             int64
	PermissionID            int32
	InvalidOwnerAddress     bool   // caller supplied raw owner_address bytes failing DecodeUtil.addressValid
	NonEmptyContractAddress bool   // caller supplied non-empty raw contract_address bytes (never treat zero as creation)
	HasRawOwnerAddress      bool   // caller explicitly supplied raw owner_address bytes (distinguishes empty []byte{} from omitted option)
	RawOwnerAddress         []byte // optional raw owner_address bytes preserved in unsigned/zero-value tx serialization
}

// DeployContractOptions carries CreateSmartContract parameters including ABI
// (protobuf or JSON string) and optional TRC10 token transfer fields.
type DeployContractOptions struct {
	ABI                        *contractpb.SmartContract_ABI
	ABIJSON                    string
	Bytecode                   []byte
	FeeLimit                   int64
	CallValue                  int64
	Name                       string
	ConsumeUserResourcePercent int64
	OriginEnergyLimit          int64
	TokenID                    int64
	CallTokenValue             int64
}

// AssetNetEntry is one (key, value) pair in TRON's JSON wire format for
// AccountResourceMessage / AccountNetMessage assetNetUsed and assetNetLimit maps.
type AssetNetEntry struct {
	Key   string `json:"key"`
	Value int64  `json:"value"`
}

// AssetNetMap serializes map[string]int64 as TRON's deterministic
// [{"key":"...","value":N}] array format while preserving map ergonomics in Go.
type AssetNetMap map[string]int64

func (m AssetNetMap) MarshalJSON() ([]byte, error) {
	if len(m) == 0 {
		return []byte("[]"), nil
	}
	entries := make([]AssetNetEntry, 0, len(m))
	for k, v := range m {
		entries = append(entries, AssetNetEntry{Key: k, Value: v})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })
	return json.Marshal(entries)
}

type AccountResource struct {
	FreeNetUsed          int64       `json:"freeNetUsed,omitempty"`
	FreeNetLimit         int64       `json:"freeNetLimit,omitempty"`
	NetUsed              int64       `json:"NetUsed,omitempty"`
	NetLimit             int64       `json:"NetLimit,omitempty"`
	AssetNetUsed         AssetNetMap `json:"assetNetUsed,omitempty"`
	AssetNetLimit        AssetNetMap `json:"assetNetLimit,omitempty"`
	TotalNetLimit        int64       `json:"TotalNetLimit,omitempty"`
	TotalNetWeight       int64       `json:"TotalNetWeight,omitempty"`
	TotalTronPowerWeight int64       `json:"TotalTronPowerWeight,omitempty"`
	TronPowerUsed        int64       `json:"tronPowerUsed,omitempty"`
	TronPowerLimit       int64       `json:"tronPowerLimit,omitempty"`
	EnergyUsed           int64       `json:"EnergyUsed,omitempty"`
	EnergyLimit          int64       `json:"EnergyLimit,omitempty"`
	TotalEnergyLimit     int64       `json:"TotalEnergyLimit,omitempty"`
	TotalEnergyWeight    int64       `json:"TotalEnergyWeight,omitempty"`
	StorageUsed          int64       `json:"storageUsed,omitempty"`
	StorageLimit         int64       `json:"storageLimit,omitempty"`
}

// ChainParameter mirrors one entry of java-tron's ChainParameters proto.
// Value carries omitempty to reproduce java's JsonFormat quirk: an entry
// whose value is 0 serializes without a "value" field.
type ChainParameter struct {
	Key   string `json:"key"`
	Value int64  `json:"value,omitempty"`
}

type WitnessInfo struct {
	PubKey         string `json:"pubKey,omitempty"`
	Address        string `json:"address,omitempty"`
	VoteCount      int64  `json:"voteCount,omitempty"`
	URL            string `json:"url,omitempty"`
	IsJobs         bool   `json:"isJobs,omitempty"`
	TotalProduced  int64  `json:"totalProduced,omitempty"`
	TotalMissed    int64  `json:"totalMissed,omitempty"`
	LatestBlockNum int64  `json:"latestBlockNum,omitempty"`
	LatestSlotNum  int64  `json:"latestSlotNum,omitempty"`
}

// ProposalParameterEntry is one (key, value) pair in a proposal's parameters list.
//
// java-tron emits the proto `map<int64, int64> parameters` field as a JSON
// array of MapEntry messages (the wire-format representation), e.g.
// `[{"key":19,"value":259200000}]`. SDKs targeting java-tron expect that
// shape, so we serialize as an array, not as a `{"19": 259200000}` dict.
type ProposalParameterEntry struct {
	Key   int64 `json:"key"`
	Value int64 `json:"value"`
}

type ProposalInfo struct {
	ProposalID      int64                    `json:"proposal_id,omitempty"`
	ProposerAddress string                   `json:"proposer_address,omitempty"`
	Parameters      []ProposalParameterEntry `json:"parameters"`
	ExpirationTime  int64                    `json:"expiration_time,omitempty"`
	CreateTime      int64                    `json:"create_time,omitempty"`
	Approvals       []string                 `json:"approvals,omitempty"`
	State           string                   `json:"state,omitempty"`
}

// PeerInfo describes a connected P2P peer.
type PeerInfo struct {
	Host string `json:"host"`
	Port int    `json:"port"`
}

// DelegatedResourceInfo holds the delegation record between two addresses.
//
// Wire-format parity with java-tron's HTTP /wallet/getdelegatedresourcev2:
// proto-style snake_case field names, with zero-valued amount/expire
// fields elided so a record holding only BANDWIDTH delegation does NOT
// emit a 0-valued frozen_balance_for_energy stub. The addresses stay
// in every response (they identify the record).
type DelegatedResourceInfo struct {
	FromAddress               string `json:"from"`
	ToAddress                 string `json:"to"`
	FrozenBalanceForBandwidth int64  `json:"frozen_balance_for_bandwidth,omitempty"`
	FrozenBalanceForEnergy    int64  `json:"frozen_balance_for_energy,omitempty"`
	ExpireTimeForBandwidth    int64  `json:"expire_time_for_bandwidth,omitempty"`
	ExpireTimeForEnergy       int64  `json:"expire_time_for_energy,omitempty"`
}

// DelegationIndexInfo lists all accounts that have V2 resource delegations
// to/from addr, matching java-tron's protocol.DelegatedResourceAccountIndex.
type DelegationIndexInfo struct {
	Account      string   `json:"account"`
	FromAccounts []string `json:"fromAccounts,omitempty"`
	ToAccounts   []string `json:"toAccounts,omitempty"`
}

// CanDelegateInfo reports how much resource an address can still delegate.
type CanDelegateInfo struct {
	MaxSize         int64 `json:"maxSize"`
	CanDelegateSize int64 `json:"canDelegateSize"`
	Balance         int64 `json:"balance"`
}

// CanWithdrawUnfreezeInfo holds the total withdrawable expired-unfreeze amount.
type CanWithdrawUnfreezeInfo struct {
	Amount int64 `json:"amount,omitempty"`
}

// AvailableUnfreezeCountInfo holds the number of remaining unfreeze slots (max 32).
type AvailableUnfreezeCountInfo struct {
	Count int64 `json:"count,omitempty"`
}

// RewardInfo holds unclaimed witness reward (allowance).
type RewardInfo struct {
	Reward int64 `json:"reward"`
}

type Backend interface {
	// Existing
	CurrentBlock() *types.Block
	GetBlockByNumber(number uint64) (*types.Block, error)
	GetAccount(addr common.Address) (*types.Account, error)
	// GetAccountAt opens state at the post-apply root of the given block
	// number and returns the account. Used by /walletsolidity/getaccount
	// and /walletpbft/getaccount so they don't expose unsolidified state.
	// Returns an error when the block is missing, its state root is
	// missing, or the account doesn't exist at that height.
	GetAccountAt(addr common.Address, blockNum uint64) (*types.Account, error)
	BroadcastTransaction(tx *types.Transaction) error
	GetNodeInfo() *NodeInfo
	PendingTransactionCount() int
	GetContract(addr common.Address) (*contractpb.SmartContract, error)
	GetContractAt(addr common.Address, blockNum uint64) (*contractpb.SmartContract, error)
	TriggerConstantContract(owner, contract common.Address, data []byte, energyLimit int64) (*TriggerResult, error)
	TriggerConstantContractAt(owner, contract common.Address, data []byte, energyLimit int64, blockNum uint64) (*TriggerResult, error)
	TriggerConstantContractWithOptions(owner, contract common.Address, data []byte, opts ContractCallOptions) (*TriggerResult, error)
	TriggerConstantContractWithOptionsContext(ctx context.Context, owner, contract common.Address, data []byte, opts ContractCallOptions) (*TriggerResult, error)
	TriggerConstantContractWithOptionsAt(owner, contract common.Address, data []byte, opts ContractCallOptions, blockNum uint64) (*TriggerResult, error)
	TriggerConstantContractWithOptionsAtContext(ctx context.Context, owner, contract common.Address, data []byte, opts ContractCallOptions, blockNum uint64) (*TriggerResult, error)

	// Transaction queries
	GetTransactionByID(txHash common.Hash) (*corepb.Transaction, error)
	GetTransactionInfoByID(txHash common.Hash) (*corepb.TransactionInfo, error)
	GetTransactionBlockNumByID(txHash common.Hash) (uint64, bool, error)
	GetTransactionInfoByBlockNum(blockNum uint64) ([]*corepb.TransactionInfo, error)

	// Block queries
	GetBlockByHash(hash common.Hash) (*types.Block, error)
	GetBlocksByRange(start, end uint64) ([]*types.Block, error)

	// Transaction building
	BuildTransferTransaction(owner, to common.Address, amount int64) (*corepb.Transaction, error)
	BuildDeployContractTransaction(owner common.Address, abi string, bytecode []byte,
		feeLimit int64, callValue int64, name string, consumePercent int64, originEnergyLimit int64) (*corepb.Transaction, error)
	BuildDeployContractTransactionWithOptions(owner common.Address, opts DeployContractOptions) (*corepb.Transaction, error)
	BuildTriggerContractTransaction(owner, contract common.Address, data []byte,
		feeLimit int64, callValue int64) (*corepb.Transaction, *TriggerResult, error)
	BuildTriggerContractTransactionWithOptions(owner, contract common.Address, data []byte,
		feeLimit int64, opts ContractCallOptions) (*corepb.Transaction, *TriggerResult, error)
	BuildTriggerContractTransactionWithOptionsContext(ctx context.Context, owner, contract common.Address, data []byte,
		feeLimit int64, opts ContractCallOptions) (*corepb.Transaction, *TriggerResult, error)
	EstimateEnergy(owner, contract common.Address, data []byte) (int64, error)
	EstimateEnergyAt(owner, contract common.Address, data []byte, blockNum uint64) (int64, error)
	EstimateEnergyWithOptions(owner, contract common.Address, data []byte, opts ContractCallOptions) (int64, error)
	EstimateEnergyWithOptionsContext(ctx context.Context, owner, contract common.Address, data []byte, opts ContractCallOptions) (int64, error)
	EstimateEnergyWithOptionsAt(owner, contract common.Address, data []byte, opts ContractCallOptions, blockNum uint64) (int64, error)
	EstimateEnergyWithOptionsAtContext(ctx context.Context, owner, contract common.Address, data []byte, opts ContractCallOptions, blockNum uint64) (int64, error)

	// Resource & chain queries
	GetAccountResource(addr common.Address) (*AccountResource, error)
	// GetAccountResourceAt opens state at the given block to compute the
	// per-account net/energy usage figures, used by /walletsolidity/ and
	// /walletpbft/ variants so the bandwidth view matches the bound's
	// commit point rather than live head. DP-derived limits are reconstructed
	// from the same rooted/bound dynamic-property view.
	GetAccountResourceAt(addr common.Address, blockNum uint64) (*AccountResource, error)
	GetAccountBalanceTrace(req *contractpb.AccountBalanceRequest) (*contractpb.AccountBalanceResponse, error)
	GetBlockBalanceTrace(id *contractpb.BlockBalanceTrace_BlockIdentifier) (*contractpb.BlockBalanceTrace, error)
	GetChainParameters() ([]ChainParameter, error)
	GetChainParametersAt(blockNum uint64) ([]ChainParameter, error)
	ListWitnesses() ([]*WitnessInfo, error)
	ListWitnessesAt(blockNum uint64) ([]*WitnessInfo, error)
	GetPaginatedNowWitnessList(offset, limit int64) ([]*WitnessInfo, error)
	GetPaginatedNowWitnessListAt(blockNum uint64, offset, limit int64) ([]*WitnessInfo, error)
	NextMaintenanceTime() (int64, error)
	NextMaintenanceTimeAt(blockNum uint64) (int64, error)

	// Stake 2.0 transaction building
	BuildFreezeBalanceV2Transaction(owner common.Address, amount int64, resource corepb.ResourceCode) (*corepb.Transaction, error)
	BuildUnfreezeBalanceV2Transaction(owner common.Address, amount int64, resource corepb.ResourceCode) (*corepb.Transaction, error)
	BuildDelegateResourceTransaction(owner, receiver common.Address, balance int64, resource corepb.ResourceCode, lock bool, lockPeriod int64) (*corepb.Transaction, error)
	BuildUnDelegateResourceTransaction(owner, receiver common.Address, balance int64, resource corepb.ResourceCode) (*corepb.Transaction, error)
	BuildCancelAllUnfreezeV2Transaction(owner common.Address) (*corepb.Transaction, error)
	BuildWithdrawExpireUnfreezeTransaction(owner common.Address) (*corepb.Transaction, error)

	// Vote
	BuildVoteWitnessTransaction(owner common.Address, votes map[common.Address]int64) (*corepb.Transaction, error)

	// Proposal APIs
	BuildProposalCreateTransaction(owner common.Address, params map[int64]int64) (*corepb.Transaction, error)
	BuildProposalApproveTransaction(owner common.Address, proposalID int64, approve bool) (*corepb.Transaction, error)
	BuildProposalDeleteTransaction(owner common.Address, proposalID int64) (*corepb.Transaction, error)
	ListProposals() ([]*ProposalInfo, error)
	ListProposalsAt(blockNum uint64) ([]*ProposalInfo, error)

	// Delegation/resource queries (Stake 2.0)
	GetDelegatedResource(from, to common.Address) ([]*DelegatedResourceInfo, error)
	GetDelegatedResourceAt(from, to common.Address, blockNum uint64) ([]*DelegatedResourceInfo, error)
	GetDelegatedResourceAccountIndex(addr common.Address) (*corepb.DelegatedResourceAccountIndex, error)
	GetDelegatedResourceAccountIndexAt(addr common.Address, blockNum uint64) (*corepb.DelegatedResourceAccountIndex, error)
	GetDelegatedResourceV2(from, to common.Address) ([]*DelegatedResourceInfo, error)
	GetDelegatedResourceV2At(from, to common.Address, blockNum uint64) ([]*DelegatedResourceInfo, error)
	GetDelegatedResourceAccountIndexV2(addr common.Address) (*DelegationIndexInfo, error)
	GetDelegatedResourceAccountIndexV2At(addr common.Address, blockNum uint64) (*DelegationIndexInfo, error)
	CanDelegateResource(addr common.Address, amount int64, resource corepb.ResourceCode) (*CanDelegateInfo, error)
	CanDelegateResourceAt(addr common.Address, amount int64, resource corepb.ResourceCode, blockNum uint64) (*CanDelegateInfo, error)
	GetCanWithdrawUnfreezeAmount(addr common.Address, timestamp int64) (*CanWithdrawUnfreezeInfo, error)
	GetCanWithdrawUnfreezeAmountAt(addr common.Address, timestamp int64, blockNum uint64) (*CanWithdrawUnfreezeInfo, error)
	GetAvailableUnfreezeCount(addr common.Address) (*AvailableUnfreezeCountInfo, error)
	GetAvailableUnfreezeCountAt(addr common.Address, blockNum uint64) (*AvailableUnfreezeCountInfo, error)

	// Rewards
	GetReward(addr common.Address) (*RewardInfo, error)
	// GetRewardAt opens state at the given block so /walletsolidity/ and
	// /walletpbft/getreward return the allowance as of the bound commit.
	GetRewardAt(addr common.Address, blockNum uint64) (*RewardInfo, error)

	// Transaction pool queries
	GetTransactionFromPending(txID string) (*corepb.Transaction, error)
	GetTransactionListFromPending() ([]*corepb.Transaction, error)

	// Network
	ListNodes() ([]*PeerInfo, error)

	// Asset queries (TRC10)
	GetAssetIssueByID(id int64) (*contractpb.AssetIssueContract, error)
	GetAssetIssueByIDAt(id int64, blockNum uint64) (*contractpb.AssetIssueContract, error)
	GetAssetIssueByName(name []byte) (*contractpb.AssetIssueContract, error)
	GetAssetIssueByNameAt(name []byte, blockNum uint64) (*contractpb.AssetIssueContract, error)
	GetAssetIssueList() ([]*contractpb.AssetIssueContract, error)
	GetAssetIssueListAt(blockNum uint64) ([]*contractpb.AssetIssueContract, error)
	GetAssetIssueListPaginated(offset, limit int) ([]*contractpb.AssetIssueContract, error)
	GetAssetIssueListPaginatedAt(offset, limit int, blockNum uint64) ([]*contractpb.AssetIssueContract, error)
	GetAssetIssueByAccount(addr common.Address) (*contractpb.AssetIssueContract, error)
	GetAssetIssueByAccountAt(addr common.Address, blockNum uint64) (*contractpb.AssetIssueContract, error)

	// Market queries (Phase 13)
	GetMarketOrderByID(orderID []byte) (*corepb.MarketOrder, error)
	GetMarketOrderByIDAt(orderID []byte, blockNum uint64) (*corepb.MarketOrder, error)
	GetMarketOrdersByAccount(addr common.Address) ([]*corepb.MarketOrder, error)
	GetMarketOrdersByAccountAt(addr common.Address, blockNum uint64) ([]*corepb.MarketOrder, error)
	GetMarketPriceByPair(sellTokenID, buyTokenID []byte) (*corepb.MarketPriceList, error)
	GetMarketPriceByPairAt(sellTokenID, buyTokenID []byte, blockNum uint64) (*corepb.MarketPriceList, error)
	GetMarketOrderListByPair(sellTokenID, buyTokenID []byte) ([]*corepb.MarketOrder, error)
	GetMarketOrderListByPairAt(sellTokenID, buyTokenID []byte, blockNum uint64) ([]*corepb.MarketOrder, error)
	GetMarketPairList() (*corepb.MarketOrderPairList, error)
	GetMarketPairListAt(blockNum uint64) (*corepb.MarketOrderPairList, error)

	// Exchange queries
	ListExchanges() ([]*corepb.Exchange, error)
	ListExchangesAt(blockNum uint64) ([]*corepb.Exchange, error)
	GetExchangeByID(id int64) (*corepb.Exchange, error)
	GetExchangeByIDAt(id int64, blockNum uint64) (*corepb.Exchange, error)

	// Brokerage
	GetBrokerageInfo(addr common.Address) (int64, error)
	GetBrokerageInfoAt(addr common.Address, blockNum uint64) (int64, error)

	// Chain-level counters.
	TotalTransaction() (int64, error)
	GetBurnTrx() (int64, error)
	GetBurnTrxAt(blockNum uint64) (int64, error)

	// Historical price strings (encoded as "blockNum:price,blockNum:price,...")
	GetBandwidthPrices() (string, error)
	GetBandwidthPricesAt(blockNum uint64) (string, error)
	GetEnergyPrices() (string, error)
	GetEnergyPricesAt(blockNum uint64) (string, error)

	// Paginated queries
	ListProposalsPaginated(offset, limit int) ([]*ProposalInfo, error)
	ListProposalsPaginatedAt(offset, limit int, blockNum uint64) ([]*ProposalInfo, error)
	ListExchangesPaginated(offset, limit int) ([]*corepb.Exchange, error)
	ListExchangesPaginatedAt(offset, limit int, blockNum uint64) ([]*corepb.Exchange, error)

	// Account / permission (M5.1 PR-1)
	BuildCreateAccountTransaction(owner, account common.Address) (*corepb.Transaction, error)
	BuildUpdateAccountTransaction(owner common.Address, name []byte) (*corepb.Transaction, error)
	BuildSetAccountIdTransaction(owner common.Address, accountID []byte) (*corepb.Transaction, error)
	BuildAccountPermissionUpdateTransaction(c *contractpb.AccountPermissionUpdateContract) (*corepb.Transaction, error)
	GetAccountById(accountID []byte) (*types.Account, error)
	GetAccountByIdAt(accountID []byte, blockNum uint64) (*types.Account, error)
	GetAccountNet(addr common.Address) (*apipb.AccountNetMessage, error)
	GetAccountNetAt(addr common.Address, blockNum uint64) (*apipb.AccountNetMessage, error)

	// Generic contract transaction builder (M5.1 PR-3+)
	// Wraps tronapi.BuildTransaction with head-block context from the chain.
	// Used for contract types that don't need special Go-level parameter handling.
	BuildContractTransaction(contractType corepb.Transaction_Contract_ContractType, contract proto.Message, feeLimit int64) (*corepb.Transaction, error)

	// Transaction builders (M5.1 PR-2)
	BuildTransferAssetTransaction(owner, to common.Address, assetName []byte, amount int64) (*corepb.Transaction, error)
	BuildParticipateAssetIssueTransaction(owner, to common.Address, assetName []byte, amount int64) (*corepb.Transaction, error)
	BuildCreateWitnessTransaction(owner common.Address, url []byte) (*corepb.Transaction, error)
	BuildUpdateWitnessTransaction(owner common.Address, url []byte) (*corepb.Transaction, error)
	BuildWithdrawBalanceTransaction(owner common.Address) (*corepb.Transaction, error)
	BuildUpdateBrokerageTransaction(owner common.Address, brokerage int32) (*corepb.Transaction, error)
	BuildFreezeBalanceV1Transaction(owner common.Address, amount, duration int64, resource corepb.ResourceCode, receiver common.Address) (*corepb.Transaction, error)
	BuildUnfreezeBalanceV1Transaction(owner common.Address, resource corepb.ResourceCode, receiver common.Address) (*corepb.Transaction, error)

	// Proposal queries (M5.1 PR-6)
	GetProposalByID(id int64) (*ProposalInfo, error)
	GetProposalByIDAt(id int64, blockNum uint64) (*ProposalInfo, error)

	// Address validation (M5.1 PR-7) — pure utility, no state needed
	ValidateAddress(addr string) (bool, string)

	// Confirmation-depth block numbers (M8.1)
	SolidifiedBlockNum() uint64         // latest solidified (DPoS 2/3 confirmed) block number
	LatestPbftBlockNum() (int64, error) // latest PBFT-confirmed block number; -1 if not yet active

	// ValidateTransaction validates a transaction's contract logic against current state.
	// Returns nil if valid; a human-readable error otherwise.
	// Returns nil (skips validation) for unsupported contract types.
	ValidateTransaction(tx *types.Transaction) error
}

// BroadcastPreflightBackend can check connectivity, pool capacity, duplicates
// and the chain-dependent envelope without inserting or gossiping a transaction.
type BroadcastPreflightBackend interface {
	CheckBroadcastPreconditions(tx *types.Transaction) error
}

// AuthoritativeBroadcastBackend executes full broadcast preflight, envelope
// validation, actuator Validate(), TxPool admission, and P2P gossip against one
// coherent committed state view, preserving typed *ContractValidateError.
type AuthoritativeBroadcastBackend interface {
	BroadcastTransactionAuthoritative(tx *types.Transaction) error
}

// SolidityTransactionLookupBackend reads the index and record in one view.
type SolidityTransactionLookupBackend interface {
	GetSolidifiedTransactionByID(hash common.Hash, maxBlock uint64) (*corepb.Transaction, error)
}

// SolidityTransactionInfoLookupBackend allows receipt pinning independently
// of the transaction store.
type SolidityTransactionInfoLookupBackend interface {
	GetSolidifiedTransactionInfoByID(hash common.Hash, maxBlock uint64) (*corepb.TransactionInfo, error)
}

type GenesisTimestampBackend interface{ GenesisTimestamp() int64 }
