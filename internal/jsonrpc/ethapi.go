package jsonrpc

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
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

// blockNumberOrHashArg accepts an EIP-1898 block selector: a JSON string tag
// ("latest", "earliest", "finalized", hex/decimal number), null, or
// an object {"blockNumber":"..."} / {"blockHash":"...", "requireCanonical":bool}.
//
// Because TRON archive reads are strictly indexed by canonical height, blockHash
// selectors always enforce fail-closed canonical validation (both before and
// after historical state access) regardless of the optional requireCanonical flag.
type blockNumberOrHashArg struct {
	tag       string
	blockHash *common.Hash
}

// BlockNumberArgForTest constructs a blockNumberOrHashArg from a tag string for
// external package tests.
func BlockNumberArgForTest(tag string) *blockNumberOrHashArg {
	return &blockNumberOrHashArg{tag: tag}
}

func (b *blockNumberOrHashArg) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*b = blockNumberOrHashArg{}
		return nil
	}
	switch trimmed[0] {
	case '"':
		var tag string
		if err := json.Unmarshal(trimmed, &tag); err != nil {
			return &invalidParamsError{message: "invalid block parameter"}
		}
		*b = blockNumberOrHashArg{tag: tag}
		return nil
	case '{':
		var obj struct {
			BlockNumber      *string `json:"blockNumber"`
			BlockHash        *string `json:"blockHash"`
			RequireCanonical *bool   `json:"requireCanonical"`
		}
		if err := json.Unmarshal(trimmed, &obj); err != nil {
			return &invalidParamsError{message: "invalid block parameter object"}
		}
		if obj.BlockNumber != nil && obj.BlockHash != nil {
			return &invalidParamsError{message: "cannot specify both blockNumber and blockHash"}
		}
		if obj.BlockNumber == nil && obj.BlockHash == nil {
			return &invalidParamsError{message: "block object must specify blockNumber or blockHash"}
		}
		if obj.BlockNumber != nil {
			if *obj.BlockNumber == "" {
				return &invalidParamsError{message: "invalid blockNumber"}
			}
			if _, _, err := parseBlockTag(*obj.BlockNumber); err != nil {
				return err
			}
			*b = blockNumberOrHashArg{tag: *obj.BlockNumber}
			return nil
		}
		h, err := parseHash32Param(*obj.BlockHash)
		if err != nil {
			return err
		}
		*b = blockNumberOrHashArg{blockHash: &h}
		return nil
	default:
		return &invalidParamsError{message: "invalid block parameter"}
	}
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

func parseCallValue(s string) (int64, error) { return parseBuildQuantity(s) }

func (tx callArgs) sender() (*common.Address, error) {
	addr := common.AccountID{}.Address(common.AddressPrefixMainnet)
	if tx.From != "" {
		var err error
		addr, err = parseCompatibleAddress(tx.From)
		if err != nil {
			return nil, err
		}
	}
	return &addr, nil
}

// EthAPI implements the "eth" JSON-RPC namespace on the reflection-based
// internal/rpc framework (chain/account queries, eth_call/estimateGas,
// block/tx/receipt readers, eth_getLogs, and filters).
//
// Method names map by the framework's reflection rule (first letter lowered):
// ChainId -> eth_chainId, GetBalance -> eth_getBalance, etc. Param-bearing
// methods accept an optional trailing block selector for state queries.
type EthAPI struct {
	backend          Backend
	miningInfo       MiningInfoBackend
	protoVersion     protocolVersionBackend
	headHash         headHashBackend
	logsContext      LogsContextBackend
	callContext      CallContextBackend
	energy           ConstantCallEnergyBackend
	energyAt         ConstantCallEnergyAtBackend
	contracts        contractReader
	contractsAt      archiveContractReader
	solidifiedStrict strictSolidifiedBackend
	reorgEpoch       reorgEpochBackend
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
	live, _ := backend.(ConstantCallEnergyBackend)
	archive, _ := backend.(ConstantCallEnergyAtBackend)
	if mode, ok := backend.(interface{ EstimateEnergyEnabled() bool }); ok && mode.EstimateEnergyEnabled() {
		live = nil
		archive = nil
	}
	contracts, _ := backend.(contractReader)
	contractsAt, _ := backend.(archiveContractReader)
	return &EthAPI{
		energy:           live,
		energyAt:         archive,
		contracts:        contracts,
		contractsAt:      contractsAt,
		backend:          backend,
		miningInfo:       asMiningInfoBackend(backend),
		protoVersion:     asProtocolVersionBackend(backend),
		headHash:         asHeadHashBackend(backend),
		logsContext:      asLogsContextBackend(backend),
		callContext:      asCallContextBackend(backend),
		solidifiedStrict: asStrictSolidifiedBackend(backend),
		reorgEpoch:       asReorgEpochBackend(backend),
		filters:          filters,
		logLimits:        limits.normalized(),
		maxResponseBytes: maxResponseBytes,
	}
}

// resolveBlock resolves an optional EIP-1898 block selector (string tag,
// {"blockNumber":...}, or {"blockHash":...}). A nil selector means
// "latest" (live read path); "finalized", explicit heights, and canonical
// block hashes resolve to concrete heights on the archive read path.
func (e *EthAPI) resolveBlock(block *blockNumberOrHashArg) (uint64, bool, error) {
	if block == nil {
		return e.backend.BlockNumber(), true, nil
	}
	if block.blockHash != nil {
		targetHash := *block.blockHash
		blk, err := e.backend.GetBlockByHash(targetHash)
		if err != nil {
			if blockLookupNotFound(err) {
				return 0, false, fmt.Errorf("block not found")
			}
			return 0, false, err
		}
		if blk == nil || types.CanonicalJavaBlockHash(blk) != targetHash {
			return 0, false, fmt.Errorf("block not found")
		}
		canon, err := e.backend.GetBlockByNumber(blk.Number())
		if err != nil {
			if blockLookupNotFound(err) {
				return 0, false, fmt.Errorf("block not found")
			}
			return 0, false, err
		}
		if canon == nil || types.CanonicalJavaBlockHash(canon) != targetHash {
			return 0, false, fmt.Errorf("block %s is not canonical", hexHash(targetHash))
		}
		return blk.Number(), false, nil
	}
	return resolveBlockTagStrict(block.tag, e.backend.BlockNumber, e.solidifiedBlockNumStrict)
}

func (e *EthAPI) solidifiedBlockNumStrict() (uint64, error) {
	if e.solidifiedStrict != nil {
		num, err := e.solidifiedStrict.SolidifiedBlockNumStrict()
		if err != nil {
			return 0, &internalRPCError{message: err.Error()}
		}
		return num, nil
	}
	return e.backend.SolidifiedBlockNum(), nil
}

func (e *EthAPI) withBlockHashCheck(ctx context.Context, blockNum uint64, block *blockNumberOrHashArg) context.Context {
	if block != nil && block.blockHash != nil {
		return WithExpectedBlockHash(ctx, blockNum, *block.blockHash)
	}
	return ctx
}

// verifyCanonicalBlockHash re-checks after a height-indexed archive call that a
// blockHash selector still maps to the same canonical block, catching mid-call reorgs.
func (e *EthAPI) verifyCanonicalBlockHash(blockNum uint64, block *blockNumberOrHashArg) error {
	if block == nil || block.blockHash == nil {
		return nil
	}
	canon, err := e.backend.GetBlockByNumber(blockNum)
	return verifyCanonicalBlockLookup(*block.blockHash, canon, err)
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
	return "", fmt.Errorf("etherbase must be explicitly specified")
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
	if block, err := e.backend.GetBlockByNumber(e.backend.BlockNumber()); err == nil && block != nil {
		blockHash = hexHash(types.CanonicalJavaBlockHash(block))
	} else if e.headHash != nil {
		if h, ok := e.headHash.CurrentBlockHash(); ok {
			blockHash = hexHash(h)
		}
	}
	return []interface{}{blockHash, nil, nil}
}

// Accounts serves eth_accounts: always empty (the node holds no managed keys).
func (e *EthAPI) Accounts() []string { return []string{} }

// GetBalance serves eth_getBalance: the SUN balance as 0x-hex. The optional
// block selector selects live vs archive state.
func (e *EthAPI) GetBalance(ctx context.Context, addrHex string, block *blockNumberOrHashArg) (string, error) {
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
	} else {
		balSUN, err = e.backend.GetBalanceAtContext(e.withBlockHashCheck(ctx, blockNum, block), addr, blockNum)
		if err != nil {
			return "", err
		}
		if err := e.verifyCanonicalBlockHash(blockNum, block); err != nil {
			return "", err
		}
	}
	return hexUint64(uint64(balSUN)), nil
}

// GetTransactionCount serves eth_getTransactionCount: TRON has no nonces, so it
// is always 0. When an EIP-1898 blockHash selector is supplied, validate that
// the target block exists and is canonical before returning "0x0".
func (e *EthAPI) GetTransactionCount(_ string, block *blockNumberOrHashArg) (string, error) {
	if block != nil && block.blockHash != nil {
		if _, _, err := e.resolveBlock(block); err != nil {
			return "", err
		}
	}
	return "0x0", nil
}

// GetCode serves eth_getCode: the contract bytecode as 0x-hex (live or archive).
func (e *EthAPI) GetCode(ctx context.Context, addrHex string, block *blockNumberOrHashArg) (string, error) {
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
	code, err := e.backend.GetCodeAtContext(e.withBlockHashCheck(ctx, blockNum, block), addr, blockNum)
	if err != nil {
		return "", err
	}
	if err := e.verifyCanonicalBlockHash(blockNum, block); err != nil {
		return "", err
	}
	return hexBytes(code), nil
}

// GetStorageAt serves eth_getStorageAt: the 32-byte storage word at the given
// slot as 0x-hex (live or archive). The slot is right-aligned into 32 bytes,
// matching the legacy handler.
func (e *EthAPI) GetStorageAt(ctx context.Context, addrHex, slotHex string, block *blockNumberOrHashArg) (string, error) {
	addr, err := parseCompatibleAddress(addrHex)
	if err != nil {
		return "", err
	}
	var slot common.Hash
	if len(strings.TrimPrefix(slotHex, "0x")) > 64 {
		return "", &invalidParamsError{message: "invalid storage key value"}
	}
	slotBytes, err := decodeAddressHex(slotHex)
	if err != nil {
		return "", &invalidParamsError{message: "invalid storage key value"}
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
	val, err := e.backend.GetStorageAtBlockContext(e.withBlockHashCheck(ctx, blockNum, block), addr, slot, blockNum)
	if err != nil {
		return "", err
	}
	if err := e.verifyCanonicalBlockHash(blockNum, block); err != nil {
		return "", err
	}
	return hexBytes(val[:]), nil
}

// Call serves eth_call: read-only TVM execution returning the result bytes as
// 0x-hex. 'to' is required. Supports string block tags and EIP-1898 selector
// objects ({"blockNumber":...} / {"blockHash":...}).
func (e *EthAPI) Call(ctx context.Context, tx callArgs, block *blockNumberOrHashArg) (string, error) {
	if tx.To == "" {
		return "", &invalidRequestError{message: "invalid json request"}
	}
	from, err := tx.sender()
	if err != nil {
		return "", err
	}
	to, err := parseCompatibleAddress(tx.To)
	if err != nil {
		return "", err
	}
	data, err := tx.callData()
	if err != nil {
		return "", err
	}
	val, err := parseCallValue(tx.Value)
	if err != nil {
		return "", err
	}
	blockNum, isLatest, err := e.resolveBlock(block)
	if err != nil {
		return "", err
	}
	var result []byte
	if isLatest {
		if e.callContext != nil {
			result, err = e.callContext.CallContext(ctx, from, &to, data, val)
		} else {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return "", ctxErr
			}
			result, err = e.backend.Call(from, &to, data, val)
		}
	} else {
		result, err = e.backend.CallAtContext(e.withBlockHashCheck(ctx, blockNum, block), from, &to, data, val, blockNum)
		if err == nil {
			err = e.verifyCanonicalBlockHash(blockNum, block)
		}
	}
	if err != nil {
		return "", simulationError(nil, err)
	}
	return hexBytes(result), nil
}

// EstimateGas serves eth_estimateGas: the energy used by a simulated execution
// as 0x-hex. Both from and to are optional (to may be nil for creation-style
// estimates, unlike eth_call). Supports string tags and EIP-1898 selectors.
func (e *EthAPI) EstimateGas(ctx context.Context, tx callArgs, block *blockNumberOrHashArg) (string, error) {
	var to *common.Address
	from, err := tx.sender()
	if err != nil {
		return "", err
	}
	if tx.To != "" && tx.To != "0x" {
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
	val, err := parseCallValue(tx.Value)
	if err != nil {
		return "", err
	}
	blockNum, isLatest, err := e.resolveBlock(block)
	if err != nil {
		return "", err
	}
	if to == nil && len(data) == 0 {
		return "", &invalidRequestError{message: "invalid json request"}
	}
	var energy uint64
	single := isLatest && e.energy != nil || !isLatest && e.energyAt != nil
	// An EOA transfer needs TransferContract validation, not TVM execution.
	if to != nil {
		eoa, lookupErr := e.isEOA(*to, isLatest, blockNum)
		if lookupErr != nil {
			return "", lookupErr
		}
		if eoa {
			if tx.Value == "" {
				return "", &invalidRequestError{message: "invalid json request: invalid value"}
			}
			if val == 0 {
				return "", &invalidRequestError{message: "Amount must be greater than 0."}
			}
			single = false
		}
	}
	if single {
		var target common.Address
		if to != nil {
			target = *to
		}
		opts := tronapi.ContractCallOptions{CallValue: val}
		var res *tronapi.TriggerResult
		if isLatest {
			res, err = e.energy.TriggerConstantContractWithOptionsContext(ctx, *from, target, data, opts)
		} else {
			res, err = e.energyAt.TriggerConstantContractWithOptionsAtContext(e.withBlockHashCheck(ctx, blockNum, block), *from, target, data, opts, blockNum)
		}
		if failure := simulationError(res, err); failure != nil {
			return "", failure
		}
		if res == nil || res.EnergyUsed < 0 {
			return "", fmt.Errorf("invalid constant call energy result")
		}
		energy = uint64(res.EnergyUsed)
	} else if isLatest {
		if e.callContext != nil {
			energy, err = e.callContext.EstimateGasContext(ctx, from, to, data, val)
		} else {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return "", ctxErr
			}
			energy, err = e.backend.EstimateGas(from, to, data, val)
		}
	} else {
		energy, err = e.backend.EstimateGasAtContext(e.withBlockHashCheck(ctx, blockNum, block), from, to, data, val, blockNum)
	}
	if err != nil {
		return "", simulationError(nil, err)
	}
	if !isLatest {
		if err := e.verifyCanonicalBlockHash(blockNum, block); err != nil {
			return "", err
		}
	}
	return hexUint64(energy), nil
}

// GetBlockByNumber serves eth_getBlockByNumber. The required fullTx flag selects
// full transactions or a hash list. An unknown block resolves to null.
func (e *EthAPI) GetBlockByNumber(blockTag string, fullTx bool) (interface{}, error) {
	num, _, err := resolveBlockTagStrict(blockTag, e.backend.BlockNumber, e.solidifiedBlockNumStrict)
	if err != nil {
		return nil, wrapBlockTagError("invalid params: ", err)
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
	return blockToRPCWithBackend(e.backend, block, fullTx)
}

// GetBlockByHash serves eth_getBlockByHash. Unknown block => null.
func (e *EthAPI) GetBlockByHash(hashHex string, fullTx bool) (interface{}, error) {
	hash, err := parseHash32Param(hashHex)
	if err != nil {
		return nil, err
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
	return blockToRPCWithBackend(e.backend, block, fullTx)
}

// GetBlockTransactionCountByNumber serves
// eth_getBlockTransactionCountByNumber. Unknown block => null.
func (e *EthAPI) GetBlockTransactionCountByNumber(blockTag string) (interface{}, error) {
	num, _, err := resolveBlockTagStrict(blockTag, e.backend.BlockNumber, e.solidifiedBlockNumStrict)
	if err != nil {
		return nil, wrapBlockTagError("invalid params: ", err)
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
	hash, err := parseHash32Param(hashHex)
	if err != nil {
		return nil, err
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
	return hexUint64(uint64(len(block.Transactions()))), nil
}

// GetUncleCountByBlockNumber serves eth_getUncleCountByBlockNumber. TRON has no
// uncle blocks, so known blocks always return 0x0; unknown blocks return null.
func (e *EthAPI) GetUncleCountByBlockNumber(blockTag string) (interface{}, error) {
	num, _, err := resolveBlockTagStrict(blockTag, e.backend.BlockNumber, e.solidifiedBlockNumStrict)
	if err != nil {
		return nil, wrapBlockTagError("invalid params: ", err)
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
	hash, err := parseHash32Param(hashHex)
	if err != nil {
		return nil, err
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
	return "0x0", nil
}

// GetUncleByBlockNumberAndIndex serves eth_getUncleByBlockNumberAndIndex.
// Known TRON blocks have no uncles, so every valid index resolves to null.
func (e *EthAPI) GetUncleByBlockNumberAndIndex(blockTag, indexHex string) (interface{}, error) {
	num, _, err := resolveBlockTagStrict(blockTag, e.backend.BlockNumber, e.solidifiedBlockNumStrict)
	if err != nil {
		return nil, wrapBlockTagError("invalid params: ", err)
	}
	if _, err := parseIndexParam(indexHex); err != nil {
		return nil, err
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
	hash, err := parseHash32Param(hashHex)
	if err != nil {
		return nil, err
	}
	if _, err := parseIndexParam(indexHex); err != nil {
		return nil, err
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
	hash, err := parseHash32Param(hashHex)
	if err != nil {
		return nil, err
	}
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
	return txToRPCWithBackend(e.backend, tx, hash, block, index)
}

// GetTransactionByBlockNumberAndIndex serves
// eth_getTransactionByBlockNumberAndIndex. Unknown block or out-of-range index
// => null.
func (e *EthAPI) GetTransactionByBlockNumberAndIndex(blockTag, indexHex string) (interface{}, error) {
	num, _, err := resolveBlockTagStrict(blockTag, e.backend.BlockNumber, e.solidifiedBlockNumStrict)
	if err != nil {
		return nil, wrapBlockTagError("invalid params: ", err)
	}
	index, err := parseIndexParam(indexHex)
	if err != nil {
		return nil, err
	}
	block, err := e.backend.GetBlockByNumber(num)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return transactionByBlockIndexWithBackend(e.backend, block, index)
}

// GetTransactionByBlockHashAndIndex serves eth_getTransactionByBlockHashAndIndex.
// Unknown block or out-of-range index => null.
func (e *EthAPI) GetTransactionByBlockHashAndIndex(hashHex, indexHex string) (interface{}, error) {
	hash, err := parseHash32Param(hashHex)
	if err != nil {
		return nil, err
	}
	index, err := parseIndexParam(indexHex)
	if err != nil {
		return nil, err
	}
	block, err := e.backend.GetBlockByHash(hash)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return transactionByBlockIndexWithBackend(e.backend, block, index)
}

// GetTransactionReceipt serves eth_getTransactionReceipt. Not found => null.
func (e *EthAPI) GetTransactionReceipt(hashHex string) (interface{}, error) {
	hash, err := parseHash32Param(hashHex)
	if err != nil {
		return nil, err
	}
	return getTransactionReceiptRPC(e.backend, hash)
}

// GetBlockReceipts serves eth_getBlockReceipts for an Ethereum-compatible block
// tag or 32-byte block hash. Unknown block => null.
func (e *EthAPI) GetBlockReceipts(blockParam string) (interface{}, error) {
	for attempt := 0; attempt < 3; attempt++ {
		var epochBefore uint64
		if e.reorgEpoch != nil {
			epochBefore = e.reorgEpoch.ReorgEpoch()
		}
		block, err := blockByNumberOrHash(e.backend, blockParam)
		if err != nil || block == nil {
			return nil, err
		}
		receipts, err := blockReceiptsToRPC(e.backend, block)
		if err != nil {
			if e.reorgEpoch != nil && e.reorgEpoch.ReorgEpoch() != epochBefore {
				continue
			}
			return nil, err
		}
		if e.reorgEpoch != nil && e.reorgEpoch.ReorgEpoch() != epochBefore {
			continue
		}
		canon, cerr := e.backend.GetBlockByNumber(block.Number())
		if cerr != nil {
			if blockLookupNotFound(cerr) {
				return nil, nil
			}
			return nil, cerr
		}
		if e.reorgEpoch != nil && e.reorgEpoch.ReorgEpoch() != epochBefore {
			continue
		}
		if canon != nil && types.CanonicalJavaBlockHash(canon) == types.CanonicalJavaBlockHash(block) {
			return receipts, nil
		}
	}
	return nil, &internalRPCError{message: "concurrent chain reorg during block receipts read"}
}

func (e *EthAPI) validateLogBlock(filter LogFilter) error {
	if filter.BlockHash == nil {
		return nil
	}
	block, err := e.backend.GetBlockByHash(*filter.BlockHash)
	if err != nil && !blockLookupNotFound(err) {
		return err
	}
	if block == nil || err != nil {
		return &invalidParamsError{message: "invalid blockHash"}
	}
	return nil
}

// GetLogs serves eth_getLogs. A nil result is normalized to an empty array,
// matching the legacy handler.
func (e *EthAPI) GetLogs(ctx context.Context, filterObj logFilterArgs) ([]*RPCLog, error) {
	limits := e.logLimits.normalized()
	head := e.backend.BlockNumber()
	resolveFinalized := e.backend.SolidifiedBlockNum
	if strings.EqualFold(filterObj.FromBlock, "finalized") || strings.EqualFold(filterObj.ToBlock, "finalized") {
		solid, err := e.solidifiedBlockNumStrict()
		if err != nil {
			return nil, err
		}
		resolveFinalized = func() uint64 { return solid }
	}
	filter, err := rpcLogFilterWithLimits(filterObj, head, resolveFinalized, limits)
	if err != nil {
		return nil, err
	}
	if err := e.validateLogBlock(filter); err != nil {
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
	if err := e.validateLogBlock(lf); err != nil {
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
// Unknown filters return "filter not found"; filters that exceeded max pending
// items are removed and return a -32005 overflow error rather than truncated data.
func (e *EthAPI) GetFilterChanges(id string) (interface{}, error) {
	return e.filters.GetFilterChangesChecked(id)
}

// GetFilterLogs serves eth_getFilterLogs: all logs matching a log filter id,
// honoring request cancellation and early response-size cutoff.
func (e *EthAPI) GetFilterLogs(ctx context.Context, id string) (interface{}, error) {
	return e.filters.GetFilterLogsContext(ctx, id, e.maxResponseBytes)
}
