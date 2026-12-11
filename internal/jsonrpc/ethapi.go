package jsonrpc

import (
	"context"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/internal/tronapi"
)

// callArgs is the transaction object accepted by eth_call and eth_estimateGas.
type callArgs struct {
	From  string  `json:"from"`
	To    string  `json:"to"`
	Data  string  `json:"data"`
	Input *string `json:"input"`
	Value string  `json:"value"`
}

// CallArgsForTest constructs a callArgs for external package tests.
func CallArgsForTest(to, data string) callArgs {
	return callArgs{To: to, Data: data}
}

// callData validates both aliases and gives an explicitly supplied input precedence.
func (tx callArgs) callData() ([]byte, error) {
	var input []byte
	if tx.Input != nil && *tx.Input != "" {
		hexInput, prefixed := strings.CutPrefix(*tx.Input, "0x")
		var err error
		input, err = hex.DecodeString(hexInput)
		if !prefixed || err != nil {
			return nil, &invalidParamsError{message: `invalid hex string for "input"`}
		}
	}
	hexData := strings.TrimPrefix(tx.Data, "0x")
	if len(hexData)%2 != 0 {
		hexData = "0" + hexData
	}
	data, err := hex.DecodeString(hexData)
	if err != nil {
		return nil, &invalidParamsError{message: `invalid hex string for "data"`}
	}
	if tx.Input != nil {
		return input, nil
	}
	return data, nil
}

// parseCallValue mirrors the legacy tx-value parsing: empty/"0x0"/"0x" => 0,
// otherwise base-0 ParseInt with the parse error ignored (as the legacy did).
func parseCallValue(s string) int64 {
	if s == "" || s == "0x0" || s == "0x" {
		return 0
	}
	v, _ := strconv.ParseInt(s, 0, 64)
	return v
}

// EthAPI implements the "eth" JSON-RPC namespace on the reflection-based
// internal/rpc framework. It is the migration target for the eth_* arms of
// api.go's dispatch switch (jsonrpc-reflection).
//
// Covered so far: the no-parameter methods, param-bearing account readers,
// eth_call/estimateGas, block/tx/receipt readers, eth_getLogs, and filter
// methods, all of which migrate zero-diff against the frozen jsonrpc-corpus
// except where the legacy double-hex-hash bug was intentionally corrected.
//
// Method names map by the framework's reflection rule (first letter lowered):
// ChainId -> eth_chainId, GetBalance -> eth_getBalance, etc. Param-bearing
// methods take string arguments and parse them exactly as the legacy handlers
// did (common.FromHex etc.), with a trailing *string block tag that the
// framework leaves nil when the caller omits it — mirroring the legacy
// resolveBlockArg "default to latest" behavior.
type EthAPI struct {
	backend          Backend
	miningInfo       MiningInfoBackend
	protoVersion     protocolVersionBackend
	headHash         headHashBackend
	logsContext      LogsContextBackend
	filters          *FilterManager
	logLimits        LogQueryLimits
	maxResponseBytes int
}

// NewEthAPI builds an EthAPI over the given backend and filter manager (the
// latter backs the eth_*Filter methods).
func NewEthAPI(backend Backend, filters *FilterManager) *EthAPI {
	return NewEthAPIWithLimits(backend, filters, DefaultLogQueryLimits())
}

// NewEthAPIWithLimits builds an EthAPI with explicit log query limits.
func NewEthAPIWithLimits(backend Backend, filters *FilterManager, limits LogQueryLimits) *EthAPI {
	return NewEthAPIWithOptions(backend, filters, limits, 0)
}

// NewEthAPIWithOptions builds an EthAPI with explicit log query limits and
// optional early response-size cutoff (<= 0 means unlimited).
func NewEthAPIWithOptions(backend Backend, filters *FilterManager, limits LogQueryLimits, maxResponseBytes int) *EthAPI {
	return &EthAPI{
		backend:          backend,
		miningInfo:       asMiningInfoBackend(backend),
		protoVersion:     asProtocolVersionBackend(backend),
		headHash:         asHeadHashBackend(backend),
		logsContext:      asLogsContextBackend(backend),
		filters:          filters,
		logLimits:        limits.normalized(),
		maxResponseBytes: maxResponseBytes,
	}
}

// resolveBlock mirrors api.resolveBlockArg for the framework methods: a nil or
// empty block tag means "latest" (live read path), otherwise the parsed block
// number with the archive read path. Returns (blockNum, isLatest, err).
func (e *EthAPI) resolveBlock(block *string) (uint64, bool, error) {
	tag := "latest"
	if block != nil && *block != "" {
		tag = *block
	}
	num, err := parseBlockParam(tag)
	if err != nil {
		return 0, false, err
	}
	if num == ^uint64(0) { // "latest"/"pending" sentinel
		return e.backend.BlockNumber(), true, nil
	}
	return num, false, nil
}

// ChainId serves eth_chainId. It is deliberately named ChainId (not ChainID)
// so the framework's first-letter-lowering yields the canonical method name
// eth_chainId, matching go-ethereum's own EthereumAPI.ChainId.
func (e *EthAPI) ChainId() string { return hexUint64(uint64(e.backend.ChainID())) }

// BlockNumber serves eth_blockNumber: the current head height as 0x-hex.
func (e *EthAPI) BlockNumber() string { return hexUint64(e.backend.BlockNumber()) }

// SyncProgress is the standard Ethereum eth_syncing object. The fields are
// hexadecimal block quantities, matching geth and Erigon.
type SyncProgress struct {
	StartingBlock string `json:"startingBlock"`
	CurrentBlock  string `json:"currentBlock"`
	HighestBlock  string `json:"highestBlock"`
}

// Syncing serves eth_syncing. Backends without downloader diagnostics retain
// the historical false result, while the production TronBackend exposes the
// live session already used by the HTTP node-info endpoint.
func (e *EthAPI) Syncing() interface{} {
	return ethSyncingResult(e.backend.BlockNumber(), e.backend.SyncInfo())
}

func ethSyncingResult(head uint64, syncInfo *tronapi.SyncInfo) interface{} {
	if syncInfo == nil {
		return false
	}
	current := head
	if syncInfo.AppliedTip > current {
		current = syncInfo.AppliedTip
	}
	highest := syncInfo.TargetHead
	if syncInfo.Remaining > 0 && uint64(syncInfo.Remaining) <= ^uint64(0)-current {
		highest = max(highest, current+uint64(syncInfo.Remaining))
	}
	if !syncInfo.Active && !syncInfo.Paused && syncInfo.Remaining <= 0 && highest <= current {
		return false
	}
	starting := current
	if syncInfo.SessionBlocks > 0 && uint64(syncInfo.SessionBlocks) <= current {
		starting -= uint64(syncInfo.SessionBlocks)
	}
	return SyncProgress{
		StartingBlock: hexUint64(starting),
		CurrentBlock:  hexUint64(current),
		HighestBlock:  hexUint64(max(highest, current)),
	}
}

// GasPrice serves eth_gasPrice: the energy fee in SUN as 0x-hex.
func (e *EthAPI) GasPrice() string { return hexUint64(uint64(e.backend.GasPrice())) }

// ProtocolVersion serves eth_protocolVersion: the current block header version as 0x-hex.
func (e *EthAPI) ProtocolVersion() string {
	if e.protoVersion != nil {
		v := e.protoVersion.HeadProtocolVersion()
		if v < 0 {
			return "0x0"
		}
		return hexUint64(uint64(v))
	}
	block, err := e.backend.GetBlockByNumber(e.backend.BlockNumber())
	if err != nil || block == nil || block.Proto() == nil ||
		block.Proto().BlockHeader == nil || block.Proto().BlockHeader.RawData == nil {
		return "0x0"
	}
	v := block.Proto().BlockHeader.RawData.Version
	if v < 0 {
		return "0x0"
	}
	return hexUint64(uint64(v))
}

// Coinbase serves eth_coinbase: returns the local witness address ("0x" + 21-byte hex,
// matching java-tron Wallet.getCoinbase) when configured, or an internal error otherwise.
func (e *EthAPI) Coinbase() (string, error) {
	if e.miningInfo != nil {
		if addr, has := e.miningInfo.Coinbase(); has {
			return "0x" + hex.EncodeToString(addr.Bytes()), nil
		}
	}
	return "", &internalRPCError{message: "etherbase must be explicitly specified"}
}

// Mining serves eth_mining: reports whether the local node is running as a witness producer.
func (e *EthAPI) Mining() bool {
	if e.miningInfo != nil {
		return e.miningInfo.IsMining()
	}
	return false
}

// Hashrate serves eth_hashrate: DPoS has no PoW mining hashrate, always "0x0".
func (e *EthAPI) Hashrate() string { return "0x0" }

// GetWork serves eth_getWork: returns [currentBlockHash, null, null] matching java-tron.
func (e *EthAPI) GetWork() []interface{} {
	var blockHash interface{}
	if e.headHash != nil {
		if h, ok := e.headHash.CurrentBlockHash(); ok {
			blockHash = hexHash(h)
		}
	} else if block, err := e.backend.GetBlockByNumber(e.backend.BlockNumber()); err == nil && block != nil {
		blockHash = hexHash(block.Hash())
	}
	return []interface{}{blockHash, nil, nil}
}

// Accounts serves eth_accounts: always empty (the node holds no managed keys).
func (e *EthAPI) Accounts() []string { return []string{} }

// GetBalance serves eth_getBalance: the SUN balance scaled by 1e12 (to wei-like
// 18-decimal units) as 0x-hex. The optional block tag selects live vs archive.
func (e *EthAPI) GetBalance(ctx context.Context, addrHex string, block *string) (string, error) {
	addr, err := parseCompatibleAddress(addrHex)
	if err != nil {
		return "", err
	}
	blockNum, isLatest, err := e.resolveBlock(block)
	if err != nil {
		return "", err
	}
	var balSUN int64
	if isLatest {
		balSUN, err = e.backend.GetBalance(addr)
		if err != nil {
			return "", err
		}
	} else if balSUN, err = e.backend.GetBalanceAtContext(ctx, addr, blockNum); err != nil {
		return "", err
	}
	return fmt.Sprintf("0x%x", uint64(balSUN)), nil
}

// GetTransactionCount serves eth_getTransactionCount: TRON has no nonces, so it
// is always 0. The address/block params are accepted for client compatibility
// and ignored, exactly as the legacy handler did.
func (e *EthAPI) GetTransactionCount(_ string, _ *string) string { return "0x0" }

// GetCode serves eth_getCode: the contract bytecode as 0x-hex (live or archive).
func (e *EthAPI) GetCode(ctx context.Context, addrHex string, block *string) (string, error) {
	addr, err := parseCompatibleAddress(addrHex)
	if err != nil {
		return "", err
	}
	blockNum, isLatest, err := e.resolveBlock(block)
	if err != nil {
		return "", err
	}
	if isLatest {
		code, err := e.backend.GetCode(addr)
		if err != nil {
			return "", err
		}
		return hexBytes(code), nil
	}
	code, err := e.backend.GetCodeAtContext(ctx, addr, blockNum)
	if err != nil {
		return "", err
	}
	return hexBytes(code), nil
}

// GetStorageAt serves eth_getStorageAt: the 32-byte storage word at the given
// slot as 0x-hex (live or archive). The slot is right-aligned into 32 bytes,
// matching the legacy handler.
func (e *EthAPI) GetStorageAt(ctx context.Context, addrHex, slotHex string, block *string) (string, error) {
	addr, err := parseCompatibleAddress(addrHex)
	if err != nil {
		return "", err
	}
	var slot common.Hash
	slotBytes := common.FromHex(slotHex)
	if len(slotBytes) > 32 {
		slotBytes = slotBytes[len(slotBytes)-32:]
	}
	copy(slot[32-len(slotBytes):], slotBytes)
	blockNum, isLatest, err := e.resolveBlock(block)
	if err != nil {
		return "", err
	}
	if isLatest {
		val, err := e.backend.GetStorageAt(addr, slot)
		if err != nil {
			return "", err
		}
		return hexBytes(val[:]), nil
	}
	val, err := e.backend.GetStorageAtBlockContext(ctx, addr, slot, blockNum)
	if err != nil {
		return "", err
	}
	return hexBytes(val[:]), nil
}

// Call serves eth_call: read-only TVM execution returning the result bytes as
// 0x-hex. 'to' is required. A numeric block tag executes against archive state;
// latest/pending uses the live head state.
func (e *EthAPI) Call(ctx context.Context, tx callArgs, block *string) (string, error) {
	if tx.To == "" {
		return "", fmt.Errorf("eth_call: 'to' required")
	}
	var from *common.Address
	if tx.From != "" {
		a, err := parseCompatibleAddress(tx.From)
		if err != nil {
			return "", err
		}
		from = &a
	}
	to, err := parseCompatibleAddress(tx.To)
	if err != nil {
		return "", err
	}
	data, err := tx.callData()
	if err != nil {
		return "", err
	}
	blockNum, isLatest, err := e.resolveBlock(block)
	if err != nil {
		return "", err
	}
	var result []byte
	if isLatest {
		result, err = e.backend.Call(from, &to, data, parseCallValue(tx.Value))
	} else {
		result, err = e.backend.CallAtContext(ctx, from, &to, data, parseCallValue(tx.Value), blockNum)
	}
	if err != nil {
		return "", err
	}
	return hexBytes(result), nil
}

// EstimateGas serves eth_estimateGas: the energy used by a simulated execution
// as 0x-hex. Both from and to are optional (to may be nil for creation-style
// estimates, unlike eth_call). A numeric block tag estimates against archive
// state; latest/pending uses the live head state.
func (e *EthAPI) EstimateGas(ctx context.Context, tx callArgs, block *string) (string, error) {
	var from, to *common.Address
	if tx.From != "" {
		a, err := parseCompatibleAddress(tx.From)
		if err != nil {
			return "", err
		}
		from = &a
	}
	if tx.To != "" {
		a, err := parseCompatibleAddress(tx.To)
		if err != nil {
			return "", err
		}
		to = &a
	}
	data, err := tx.callData()
	if err != nil {
		return "", err
	}
	blockNum, isLatest, err := e.resolveBlock(block)
	if err != nil {
		return "", err
	}
	var energy uint64
	if isLatest {
		energy, err = e.backend.EstimateGas(from, to, data, parseCallValue(tx.Value))
	} else {
		energy, err = e.backend.EstimateGasAtContext(ctx, from, to, data, parseCallValue(tx.Value), blockNum)
	}
	if err != nil {
		return "", err
	}
	return hexUint64(energy), nil
}

// GetBlockByNumber serves eth_getBlockByNumber. The optional fullTx flag
// (default false) selects full tx objects vs a hash list. Reuses the shared
// blockToRPC converter. An unknown block resolves to null (Ethereum spec).
func (e *EthAPI) GetBlockByNumber(blockTag string, fullTx *bool) (interface{}, error) {
	num, err := parseBlockLookupParam(blockTag, e.backend.SolidifiedBlockNum)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	if num == ^uint64(0) { // "latest"/"pending"
		num = e.backend.BlockNumber()
	}
	block, err := e.backend.GetBlockByNumber(num)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if block == nil {
		return nil, nil
	}
	return blockToRPC(block, fullTx != nil && *fullTx), nil
}

// GetBlockByHash serves eth_getBlockByHash. Unknown block => null.
func (e *EthAPI) GetBlockByHash(hashHex string, fullTx *bool) (interface{}, error) {
	var hash common.Hash
	copy(hash[:], common.FromHex(hashHex))
	block, err := e.backend.GetBlockByHash(hash)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if block == nil {
		return nil, nil
	}
	return blockToRPC(block, fullTx != nil && *fullTx), nil
}

// GetBlockTransactionCountByNumber serves
// eth_getBlockTransactionCountByNumber. Unknown block => null.
func (e *EthAPI) GetBlockTransactionCountByNumber(blockTag string) (interface{}, error) {
	num, err := parseBlockLookupParam(blockTag, e.backend.SolidifiedBlockNum)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	if num == ^uint64(0) {
		num = e.backend.BlockNumber()
	}
	block, err := e.backend.GetBlockByNumber(num)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if block == nil {
		return nil, nil
	}
	return hexUint64(uint64(len(block.Transactions()))), nil
}

// GetBlockTransactionCountByHash serves eth_getBlockTransactionCountByHash.
// Unknown block => null.
func (e *EthAPI) GetBlockTransactionCountByHash(hashHex string) (interface{}, error) {
	var hash common.Hash
	copy(hash[:], common.FromHex(hashHex))
	block, err := e.backend.GetBlockByHash(hash)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if block == nil {
		return nil, nil
	}
	return hexUint64(uint64(len(block.Transactions()))), nil
}

// GetUncleCountByBlockNumber serves eth_getUncleCountByBlockNumber. TRON has no
// uncle blocks, so known blocks always return 0x0; unknown blocks return null.
func (e *EthAPI) GetUncleCountByBlockNumber(blockTag string) (interface{}, error) {
	num, err := parseBlockParam(blockTag)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	if num == ^uint64(0) {
		num = e.backend.BlockNumber()
	}
	block, err := e.backend.GetBlockByNumber(num)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if block == nil {
		return nil, nil
	}
	return "0x0", nil
}

// GetUncleCountByBlockHash serves eth_getUncleCountByBlockHash. TRON has no
// uncle blocks, so known blocks always return 0x0; unknown blocks return null.
func (e *EthAPI) GetUncleCountByBlockHash(hashHex string) (interface{}, error) {
	var hash common.Hash
	copy(hash[:], common.FromHex(hashHex))
	block, err := e.backend.GetBlockByHash(hash)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if block == nil {
		return nil, nil
	}
	return "0x0", nil
}

// GetUncleByBlockNumberAndIndex serves eth_getUncleByBlockNumberAndIndex.
// Known TRON blocks have no uncles, so every valid index resolves to null.
func (e *EthAPI) GetUncleByBlockNumberAndIndex(blockTag, indexHex string) (interface{}, error) {
	num, err := parseBlockParam(blockTag)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	if num == ^uint64(0) {
		num = e.backend.BlockNumber()
	}
	if _, err := parseQuantityParam(indexHex, "uncle index"); err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	block, err := e.backend.GetBlockByNumber(num)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if block == nil {
		return nil, nil
	}
	return nil, nil
}

// GetUncleByBlockHashAndIndex serves eth_getUncleByBlockHashAndIndex. Known
// TRON blocks have no uncles, so every valid index resolves to null.
func (e *EthAPI) GetUncleByBlockHashAndIndex(hashHex, indexHex string) (interface{}, error) {
	var hash common.Hash
	copy(hash[:], common.FromHex(hashHex))
	if _, err := parseQuantityParam(indexHex, "uncle index"); err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	block, err := e.backend.GetBlockByHash(hash)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if block == nil {
		return nil, nil
	}
	return nil, nil
}

// GetTransactionByHash serves eth_getTransactionByHash. Not found => null.
func (e *EthAPI) GetTransactionByHash(hashHex string) (interface{}, error) {
	var hash common.Hash
	copy(hash[:], common.FromHex(hashHex))
	tx, block, index, err := e.backend.GetTransactionByHash(hash)
	if err != nil {
		return nil, err
	}
	if tx == nil {
		return nil, nil
	}
	if err := validateTransactionLookupMetadata(hash, tx, block, index); err != nil {
		return nil, err
	}
	return txToRPC(tx, hash, block, index), nil
}

// GetTransactionByBlockNumberAndIndex serves
// eth_getTransactionByBlockNumberAndIndex. Unknown block or out-of-range index
// => null.
func (e *EthAPI) GetTransactionByBlockNumberAndIndex(blockTag, indexHex string) (interface{}, error) {
	num, err := parseBlockLookupParam(blockTag, e.backend.SolidifiedBlockNum)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	if num == ^uint64(0) {
		num = e.backend.BlockNumber()
	}
	index, err := parseQuantityParam(indexHex, "transaction index")
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	block, err := e.backend.GetBlockByNumber(num)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return transactionByBlockIndex(block, index), nil
}

// GetTransactionByBlockHashAndIndex serves eth_getTransactionByBlockHashAndIndex.
// Unknown block or out-of-range index => null.
func (e *EthAPI) GetTransactionByBlockHashAndIndex(hashHex, indexHex string) (interface{}, error) {
	var hash common.Hash
	copy(hash[:], common.FromHex(hashHex))
	index, err := parseQuantityParam(indexHex, "transaction index")
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	block, err := e.backend.GetBlockByHash(hash)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return transactionByBlockIndex(block, index), nil
}

// GetTransactionReceipt serves eth_getTransactionReceipt. Not found => null.
func (e *EthAPI) GetTransactionReceipt(hashHex string) (interface{}, error) {
	var hash common.Hash
	copy(hash[:], common.FromHex(hashHex))
	return getTransactionReceiptRPC(e.backend, hash)
}

// GetBlockReceipts serves eth_getBlockReceipts for an Ethereum-compatible block
// tag or 32-byte block hash. Unknown block => null.
func (e *EthAPI) GetBlockReceipts(blockParam string) (interface{}, error) {
	block, err := blockByNumberOrHash(e.backend, blockParam)
	if err != nil {
		return nil, err
	}
	return blockReceiptsToRPC(e.backend, block)
}

// GetLogs serves eth_getLogs. A nil result is normalized to an empty array,
// matching the legacy handler.
func (e *EthAPI) GetLogs(ctx context.Context, filterObj logFilterArgs) ([]*RPCLog, error) {
	limits := e.logLimits.normalized()
	head := e.backend.BlockNumber()
	filter, err := rpcLogFilterWithLimits(filterObj, head, e.backend.SolidifiedBlockNum, limits)
	if err != nil {
		return nil, err
	}
	if err := validateLogBlockRangeWithLimit(filter, head, limits.MaxBlockRange); err != nil {
		return nil, err
	}
	if e.maxResponseBytes > 0 {
		filter.MaxResponseBytes = e.maxResponseBytes
	}
	var logs []*RPCLog
	if e.logsContext != nil {
		logs, err = e.logsContext.GetLogsContext(ctx, filter)
	} else {
		logs, err = e.backend.GetLogs(filter)
	}
	if err != nil {
		return nil, err
	}
	if logs == nil {
		logs = []*RPCLog{}
	}
	return logs, nil
}

// NewFilter serves eth_newFilter: install a log filter and return its id.
func (e *EthAPI) NewFilter(filterObj logFilterArgs) (string, error) {
	lf, err := rpcLogFilterWithLimits(filterObj, e.backend.BlockNumber(), nil, e.logLimits.normalized())
	if err != nil {
		return "", err
	}
	return e.filters.NewLogFilter(lf)
}

// NewBlockFilter serves eth_newBlockFilter: install a block filter, return id.
func (e *EthAPI) NewBlockFilter() (string, error) {
	return e.filters.NewBlockFilter()
}

// UninstallFilter serves eth_uninstallFilter: remove a filter by id, reporting
// whether it existed.
func (e *EthAPI) UninstallFilter(id string) bool {
	return e.filters.UninstallFilter(id)
}

// GetFilterChanges serves eth_getFilterChanges: new items since the last poll.
// An unknown filter id is an error (matching the legacy "filter not found").
func (e *EthAPI) GetFilterChanges(id string) (interface{}, error) {
	result, ok := e.filters.GetFilterChanges(id)
	if !ok {
		return nil, fmt.Errorf("filter not found")
	}
	return result, nil
}

// GetFilterLogs serves eth_getFilterLogs: all logs matching a log filter id.
func (e *EthAPI) GetFilterLogs(id string) (interface{}, error) {
	return e.filters.GetFilterLogs(id)
}
