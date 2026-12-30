package jsonrpc

import (
	"context"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm/tracers"
	"google.golang.org/protobuf/proto"
)

// FilterBlockEvent contains logs captured from a single block's receipts
// while that block is still addressable, including logs from an orphan.
type FilterBlockEvent struct {
	Block   *types.Block
	Logs    []*RPCLog
	Removed bool
}

// FilterEventBackend publishes block events as ordered batches. A reorg batch
// contains removed blocks followed by replacement blocks in one delivery.
type FilterEventBackend interface {
	SubscribeFilterEvents(chan<- []FilterBlockEvent, func() bool)
	UnsubscribeFilterEvents(chan<- []FilterBlockEvent)
}

// LogFilter selects logs across a block range with optional address/topic constraints.
type LogFilter struct {
	FromBlock        *uint64
	ToBlock          *uint64
	BlockHash        *common.Hash
	Addresses        []common.Address
	Topics           [][]common.Hash // Topics[i] = required hashes for position i; nil = any
	MaxResponseBytes int             // optional early-cutoff byte budget (<= 0 means unlimited)
}

// ResponseTooLargeError carries JSON-RPC error code -32003 ("response too large")
// so backend log scans can abort early before materializing oversize responses.
type ResponseTooLargeError struct{}

func (*ResponseTooLargeError) Error() string  { return "response too large" }
func (*ResponseTooLargeError) ErrorCode() int { return -32003 }

// ErrResponseTooLarge is returned by log scans when the cumulative encoded
// response size would exceed LogFilter.MaxResponseBytes.
var ErrResponseTooLarge error = &ResponseTooLargeError{}

// LogsContextBackend is optionally implemented by Backend to support context
// cancellation and early response-size enforcement during eth_getLogs scans.
type LogsContextBackend interface {
	GetLogsContext(ctx context.Context, filter LogFilter) ([]*RPCLog, error)
}

// CallContextBackend is optionally implemented by Backend so latest-state
// eth_call and eth_estimateGas honor request cancellation.
type CallContextBackend interface {
	CallContext(ctx context.Context, from, to *common.Address, data []byte, value int64) ([]byte, error)
	EstimateGasContext(ctx context.Context, from, to *common.Address, data []byte, value int64) (uint64, error)
}

// TraceCallMultiBackend is optionally implemented by Backend to execute
// flatCallTracer and/or prestateTracer in a single TVM call while capturing
// raw return bytes for trace_call.
type TraceCallMultiBackend interface {
	TraceCallMultiContext(ctx context.Context, from, to *common.Address, data []byte, value int64, blockNumber *uint64, wantTrace, wantStateDiff bool, cfg *tracers.TraceConfig) (output []byte, traceRes interface{}, prestateDiff interface{}, err error)
}

// TraceResolvedTxBackend is optionally implemented by Backend to trace a
// transaction whose containing block and index have already been resolved and
// validated, avoiding duplicate lookup and block decoding in trace_transaction.
type TraceResolvedTxBackend interface {
	TraceResolvedTransactionContext(ctx context.Context, hash common.Hash, block *types.Block, txIndex int, cfg *tracers.TraceConfig) (interface{}, error)
}

func asCallContextBackend(backend Backend) CallContextBackend {
	cb, _ := backend.(CallContextBackend)
	return cb
}

func asTraceCallMultiBackend(backend Backend) TraceCallMultiBackend {
	tb, _ := backend.(TraceCallMultiBackend)
	return tb
}

func asTraceResolvedTxBackend(backend Backend) TraceResolvedTxBackend {
	tb, _ := backend.(TraceResolvedTxBackend)
	return tb
}

// BatchContextBackend is optionally implemented by Backend to attach shared
// request-scoped read resources (such as a single MVCC archive snapshot) across
// all calls in a JSON-RPC batch and release them when the batch finishes.
type BatchContextBackend interface {
	BeginBatchContext(ctx context.Context) (context.Context, func())
}

// RPCLog is an Ethereum-format event log entry (fields ordered alphabetically
// to match java-tron's @JsonPropertyOrder(alphabetic = true)).
type RPCLog struct {
	Address          string   `json:"address"`
	BlockHash        string   `json:"blockHash"`
	BlockNumber      string   `json:"blockNumber"`
	BlockTimestamp   string   `json:"blockTimestamp"`
	Data             string   `json:"data"`
	LogIndex         string   `json:"logIndex"`
	Removed          bool     `json:"removed"`
	Topics           []string `json:"topics"`
	TransactionHash  string   `json:"transactionHash"`
	TransactionIndex string   `json:"transactionIndex"`
}

// BlockTraceResult is one entry in debug_traceBlockByNumber/Hash output.
// It follows the geth/Erigon shape: each transaction has its hash plus either
// a tracer result or a trace error.
type BlockTraceResult struct {
	TxHash string      `json:"txHash"`
	Result interface{} `json:"result,omitempty"`
	Error  string      `json:"error,omitempty"`
}

// FreezerStatus summarizes immutable chain data stored outside the hot KV.
type FreezerStatus struct {
	Available       bool                   `json:"available"`
	HasFrozen       bool                   `json:"hasFrozen"`
	FrozenMin       *uint64                `json:"frozenMin,omitempty"`
	FrozenMax       *uint64                `json:"frozenMax,omitempty"`
	TableCounts     map[string]uint64      `json:"tableCounts"`
	TableSizesBytes map[string]uint64      `json:"tableSizesBytes,omitempty"`
	Stage           *FreezerStageStatus    `json:"stage,omitempty"`
	Physical        *FreezerPhysicalStatus `json:"physical,omitempty"`
}

// FreezerStageStatus reports the persisted chain-freezer stage cursor.
type FreezerStageStatus struct {
	BlockNum  uint64 `json:"blockNum"`
	HashBound bool   `json:"hashBound"`
	BlockHash string `json:"blockHash,omitempty"`
}

// FreezerPhysicalStatus mirrors the local freezer file bounds when available.
type FreezerPhysicalStatus struct {
	Datadir          string               `json:"datadir,omitempty"`
	ReadOnly         bool                 `json:"readOnly"`
	Head             uint64               `json:"head"`
	Tail             uint64               `json:"tail"`
	Tables           []FreezerTableStatus `json:"tables,omitempty"`
	RepairApplied    bool                 `json:"repairApplied"`
	RepairTargetHead uint64               `json:"repairTargetHead,omitempty"`
	RepairTargetTail uint64               `json:"repairTargetTail,omitempty"`
	RepairRecordedAt string               `json:"repairRecordedAt,omitempty"`
}

// FreezerTableStatus is one freezer table's physical and visible bounds.
type FreezerTableStatus struct {
	Name         string `json:"name"`
	Head         uint64 `json:"head"`
	PhysicalTail uint64 `json:"physicalTail"`
	HiddenTail   uint64 `json:"hiddenTail"`
	Prunable     bool   `json:"prunable"`
	NoSnappy     bool   `json:"noSnappy"`
	VisibleSize  uint64 `json:"visibleSize"`
	HiddenSize   uint64 `json:"hiddenSize"`
}

// StageStatus reports canonical, sync, snapshot, prune, and freezer stage rows.
type StageStatus struct {
	Status        string              `json:"status"`
	Complete      bool                `json:"complete"`
	Pending       int                 `json:"pending"`
	Stages        []StageStatusRow    `json:"stages"`
	Pipeline      StageStatusPipeline `json:"pipeline"`
	Issues        []string            `json:"issues,omitempty"`
	IssueDetails  []StageStatusIssue  `json:"issueDetails,omitempty"`
	UnknownStages []string            `json:"unknownStages,omitempty"`
}

// StageStatusRow is one persisted stage-progress row plus verification data.
type StageStatusRow struct {
	Stage         string   `json:"stage"`
	Group         string   `json:"group"`
	Present       bool     `json:"present"`
	BlockNum      uint64   `json:"blockNum,omitempty"`
	HashBound     bool     `json:"hashBound"`
	BlockHash     string   `json:"blockHash,omitempty"`
	Verified      string   `json:"verified"`
	CanonicalHash string   `json:"canonicalHash,omitempty"`
	Details       []string `json:"details,omitempty"`
}

// StageStatusPipeline is the next schedulable stage-progress view.
type StageStatusPipeline struct {
	Complete bool                      `json:"complete"`
	Pending  int                       `json:"pending"`
	Issues   int                       `json:"issues"`
	Tasks    []StageStatusPipelineTask `json:"tasks,omitempty"`
}

// StageStatusPipelineTask is one stage edge that can advance or needs repair.
type StageStatusPipelineTask struct {
	Stage          string `json:"stage"`
	Upstream       string `json:"upstream"`
	Status         string `json:"status"`
	TargetValue    uint64 `json:"targetValue"`
	TargetHash     string `json:"targetHash,omitempty"`
	CurrentValue   uint64 `json:"currentValue,omitempty"`
	CurrentHash    string `json:"currentHash,omitempty"`
	CurrentPresent bool   `json:"currentPresent"`
}

// StageStatusIssue is one structured stage verification or ordering issue.
type StageStatusIssue struct {
	Kind            string `json:"kind"`
	Stage           string `json:"stage,omitempty"`
	Upstream        string `json:"upstream,omitempty"`
	Detail          string `json:"detail"`
	DownstreamValue uint64 `json:"downstreamValue,omitempty"`
	UpstreamValue   uint64 `json:"upstreamValue,omitempty"`
	HashMismatch    bool   `json:"hashMismatch,omitempty"`
	MissingUpstream bool   `json:"missingUpstream,omitempty"`
}

// StorageAlerts reports live read-only storage, stage, prune-mode, and
// MuHash3072 health over gtron_storageAlerts without stopping the node.
type StorageAlerts struct {
	Status             string              `json:"status"`
	HeadBlock          uint64              `json:"headBlock"`
	SolidifiedBlock    uint64              `json:"solidifiedBlock"`
	LowestBlock        uint64              `json:"lowestBlock"`
	PruneMode          string              `json:"pruneMode"`
	PruneModePersisted bool                `json:"pruneModePersisted"`
	FreezerStatus      string              `json:"freezerStatus"`
	FreezerIssues      int                 `json:"freezerIssues"`
	StageStatus        string              `json:"stageStatus"`
	StageIssues        int                 `json:"stageIssues"`
	StagePipeline      StageStatusPipeline `json:"stagePipeline"`
	MuHashStatus       string              `json:"muhashStatus"`
	MuHashHeadBlock    uint64              `json:"muhashHeadBlock"`
	MuHashRoot         string              `json:"muhashRoot,omitempty"`
	Issues             []StorageAlertIssue `json:"issues,omitempty"`
}

// StorageAlertIssue describes one live storage alert condition.
type StorageAlertIssue struct {
	Component string `json:"component"`
	Severity  string `json:"severity"`
	Kind      string `json:"kind"`
	Detail    string `json:"detail"`
}

// StorageAlertsBackend is optionally implemented by Backend to serve live
// gtron_storageAlerts diagnostics.
type StorageAlertsBackend interface {
	StorageAlerts() (*StorageAlerts, error)
}

// BuildTransactionBackend is optionally implemented by Backend to serve
// TRON's top-level JSON-RPC buildTransaction method (introduced in java-tron 4.7.7).
type BuildTransactionBackend interface {
	GetContract(addr common.Address) (*contractpb.SmartContract, error)
	BuildContractTransaction(contractType corepb.Transaction_Contract_ContractType, contract proto.Message, feeLimit int64) (*corepb.Transaction, error)
}

// MiningInfoBackend is optionally implemented by Backend to expose local
// witness / block-producer status to eth_coinbase and eth_mining.
type MiningInfoBackend interface {
	Coinbase() (common.Address, bool)
	IsMining() bool
}

// CallTraceBackend is optionally implemented by Backend (core.TronBackend) to
// serve Erigon-compatible trace_filter, ots_searchTransactionsBefore/After,
// ots_getContractCreator, and gtron_getPrecompileCalls over the unified cold+hot
// CallTraces inverted index.
type CallTraceBackend interface {
	CallTraceCoverage() (rawdb.CallTraceCoverage, error)
	IterateAddressCallTraces(
		ctx context.Context,
		addr common.AccountID,
		fromBlock, toBlock uint64,
		roleFilter rawdb.CallTraceRole,
		desc bool,
		cursorTxNum uint64,
		useCursor bool,
		fn func(rawdb.CallTraceHit) (bool, error),
	) error
	FindContractCreation(ctx context.Context, addr common.AccountID) (rawdb.CallTraceHit, bool, bool, error)
	FindCallTraceCandidates(
		ctx context.Context,
		fromAddrs, toAddrs []common.AccountID,
		fromRole, toRole rawdb.CallTraceRole,
		fromBlock, toBlock uint64,
		desc bool,
		cursorTxNum uint64,
		useCursor bool,
		maxHits int,
	) ([]rawdb.CallTraceHit, bool, error)
}

// Backend is the data-access interface for the JSON-RPC API.
// Implemented by core.TronBackend.
type Backend interface {
	// Chain metadata
	ChainID() int64
	BlockNumber() uint64
	SolidifiedBlockNum() uint64

	// Block queries — same signatures as tronapi.Backend, already on TronBackend
	GetBlockByNumber(num uint64) (*types.Block, error)
	GetBlockByHash(hash common.Hash) (*types.Block, error)

	// Account state (always reads latest/current state)
	GetBalance(addr common.Address) (int64, error) // returns raw SUN
	GetCode(addr common.Address) ([]byte, error)
	GetStorageAt(addr common.Address, slot common.Hash) (common.Hash, error)

	// Archive state — the value AS OF the end of blockNum, reconstructed via
	// the State History Index. Callers pass the resolved block number (the
	// handler turns "latest"/"earliest"/"pending"/hex into a number first).
	// On a node not synced with --history.enabled, a query for a block older
	// than head returns an error; a query at head resolves from live state.
	GetBalanceAt(addr common.Address, blockNum uint64) (int64, error) // raw SUN
	GetBalanceAtContext(ctx context.Context, addr common.Address, blockNum uint64) (int64, error)
	GetCodeAt(addr common.Address, blockNum uint64) ([]byte, error)
	GetCodeAtContext(ctx context.Context, addr common.Address, blockNum uint64) ([]byte, error)
	GetStorageAtBlock(addr common.Address, slot common.Hash, blockNum uint64) (common.Hash, error)
	GetStorageAtBlockContext(ctx context.Context, addr common.Address, slot common.Hash, blockNum uint64) (common.Hash, error)

	// Transaction queries
	GetTransactionByHash(hash common.Hash) (*corepb.Transaction, *types.Block, int, error)
	GetTransactionInfo(hash common.Hash) (*corepb.TransactionInfo, error)
	GetTransactionInfoByBlockNum(blockNum uint64) ([]*corepb.TransactionInfo, error)

	// TVM execution (read-only simulation)
	Call(from, to *common.Address, data []byte, value int64) ([]byte, error)
	CallAt(from, to *common.Address, data []byte, value int64, blockNum uint64) ([]byte, error)
	CallAtContext(ctx context.Context, from, to *common.Address, data []byte, value int64, blockNum uint64) ([]byte, error)

	// Tracing (debug namespace). TraceCall replays a read-only call with the
	// configured tracer (blockNumber nil = head, else archive at that block);
	// TraceTransaction re-executes a historical tx from its parent state. Both
	// return the tracer's rendered result. TraceBlock re-executes a whole block
	// from its parent state, returning one result per transaction.
	TraceCall(from, to *common.Address, data []byte, value int64, blockNumber *uint64, cfg *tracers.TraceConfig) (interface{}, error)
	TraceCallContext(ctx context.Context, from, to *common.Address, data []byte, value int64, blockNumber *uint64, cfg *tracers.TraceConfig) (interface{}, error)
	TraceTransaction(hash common.Hash, cfg *tracers.TraceConfig) (interface{}, error)
	TraceTransactionContext(ctx context.Context, hash common.Hash, cfg *tracers.TraceConfig) (interface{}, error)
	TraceBlock(block *types.Block, cfg *tracers.TraceConfig) ([]BlockTraceResult, error)
	TraceBlockContext(ctx context.Context, block *types.Block, cfg *tracers.TraceConfig) ([]BlockTraceResult, error)

	// EstimateGas simulates execution and returns energy used.
	EstimateGas(from, to *common.Address, data []byte, value int64) (uint64, error)
	EstimateGasAt(from, to *common.Address, data []byte, value int64, blockNum uint64) (uint64, error)
	EstimateGasAtContext(ctx context.Context, from, to *common.Address, data []byte, value int64, blockNum uint64) (uint64, error)

	// Log queries
	GetLogs(filter LogFilter) ([]*RPCLog, error)

	// Node metadata
	GasPrice() int64 // energy fee in SUN per energy unit
	GasPriceAt(timestamp int64) (int64, error)
	PeerCount() int
	SyncInfo() *tronapi.SyncInfo
	FreezerStatus() (*FreezerStatus, error)
	StageStatus() (*StageStatus, error)

	// Block subscriptions for the filter subsystem
	SubscribeBlocks(ch chan<- *types.Block)
	UnsubscribeBlocks(ch chan<- *types.Block)
}

// AssetIssueByAccountBackend resolves the issuer's single TRC-10 asset.
type AssetIssueByAccountBackend interface {
	GetAssetIssueByAccount(common.Address) (*contractpb.AssetIssueContract, error)
}

// ConstantTriggerBuildBackend builds and simulates a single capsule against
// the same head and dedicated ABI store (Wallet.triggerContract).
type ConstantTriggerBuildBackend interface {
	BuildTriggerContractTransactionWithOptionsContext(context.Context, common.Address, common.Address, []byte, int64, tronapi.ContractCallOptions) (*corepb.Transaction, *tronapi.TriggerResult, error)
}

// ConstantCallEnergyBackend and its archive counterpart allow a single
// simulation for eth_estimateGas without the fee-bound energy search.
type ConstantCallEnergyBackend interface {
	TriggerConstantContractWithOptionsContext(context.Context, common.Address, common.Address, []byte, tronapi.ContractCallOptions) (*tronapi.TriggerResult, error)
}
type ConstantCallEnergyAtBackend interface {
	TriggerConstantContractWithOptionsAtContext(context.Context, common.Address, common.Address, []byte, tronapi.ContractCallOptions, uint64) (*tronapi.TriggerResult, error)
}

type contractReader interface {
	GetContract(common.Address) (*contractpb.SmartContract, error)
}
type archiveContractReader interface {
	GetContractAt(common.Address, uint64) (*contractpb.SmartContract, error)
}
