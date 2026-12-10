package jsonrpc

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/gorilla/websocket"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"github.com/tronprotocol/go-tron/version"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

// API implements http.Handler and dispatches JSON-RPC 2.0 requests.
type API struct {
	backend      Backend
	miningInfo   MiningInfoBackend
	protoVersion protocolVersionBackend
	headHash     headHashBackend
	topLevel     *TronTopLevelAPI
	filters      *FilterManager
	subMgr       *SubscriptionManager
}

// NewAPI creates a new API handler with an active filter manager. Exposed for testing.
func NewAPI(backend Backend) *API {
	sm := newSubscriptionManager()
	fm := NewFilterManager(backend)
	fm.subMgr = sm
	fm.Start()
	return &API{
		backend:      backend,
		miningInfo:   asMiningInfoBackend(backend),
		protoVersion: asProtocolVersionBackend(backend),
		headHash:     asHeadHashBackend(backend),
		topLevel:     NewTronTopLevelAPI(backend),
		filters:      fm,
		subMgr:       sm,
	}
}

// ── JSON-RPC protocol types ────────────────────────────────────────────────

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
	ID      json.RawMessage `json:"id"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	Result  interface{}     `json:"result"` // must be present on success, even if null
	Error   *rpcError       `json:"error,omitempty"`
	ID      json.RawMessage `json:"id"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

const (
	codeParseError     = -32700
	codeInvalidRequest = -32600
	codeMethodNotFound = -32601
	codeInvalidParams  = -32602
	codeInternal       = -32603
)

// ── HTTP handler ────────────────────────────────────────────────────────────

func (api *API) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if websocket.IsWebSocketUpgrade(r) {
		api.subMgr.ServeWS(w, r)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")

	var raw json.RawMessage
	if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
		json.NewEncoder(w).Encode(errResp(nil, codeParseError, "parse error"))
		return
	}

	// Batch vs. single request
	if len(raw) > 0 && raw[0] == '[' {
		var reqs []rpcRequest
		if err := json.Unmarshal(raw, &reqs); err != nil {
			json.NewEncoder(w).Encode(errResp(nil, codeParseError, "parse error"))
			return
		}
		responses := make([]rpcResponse, len(reqs))
		for i, req := range reqs {
			responses[i] = api.dispatch(req)
		}
		json.NewEncoder(w).Encode(responses)
		return
	}

	var req rpcRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		json.NewEncoder(w).Encode(errResp(nil, codeParseError, "parse error"))
		return
	}
	json.NewEncoder(w).Encode(api.dispatch(req))
}

func errResp(id json.RawMessage, code int, msg string) rpcResponse {
	if id == nil {
		id = json.RawMessage("null")
	}
	return rpcResponse{JSONRPC: "2.0", Error: &rpcError{Code: code, Message: msg}, ID: id}
}

// ── Dispatcher ───────────────────────────────────────────────────────────────

func (api *API) dispatch(req rpcRequest) rpcResponse {
	id := req.ID
	if id == nil {
		id = json.RawMessage("null")
	}

	var (
		result interface{}
		err    error
	)
	switch req.Method {
	case "net_version":
		result, err = api.netVersion(req.Params)
	case "web3_clientVersion":
		result, err = api.web3ClientVersion(req.Params)
	case "eth_chainId":
		result, err = api.ethChainId(req.Params)
	case "eth_blockNumber":
		result, err = api.ethBlockNumber(req.Params)
	case "eth_syncing":
		result, err = api.ethSyncing(req.Params)
	case "eth_getBalance":
		result, err = api.ethGetBalance(req.Params)
	case "eth_getTransactionCount":
		result, err = api.ethGetTransactionCount(req.Params)
	case "eth_getCode":
		result, err = api.ethGetCode(req.Params)
	case "eth_getStorageAt":
		result, err = api.ethGetStorageAt(req.Params)
	case "eth_call":
		result, err = api.ethCall(req.Params)
	case "eth_getBlockByNumber":
		result, err = api.ethGetBlockByNumber(req.Params)
	case "eth_getBlockByHash":
		result, err = api.ethGetBlockByHash(req.Params)
	case "eth_getBlockTransactionCountByNumber":
		result, err = api.ethGetBlockTransactionCountByNumber(req.Params)
	case "eth_getBlockTransactionCountByHash":
		result, err = api.ethGetBlockTransactionCountByHash(req.Params)
	case "eth_getUncleCountByBlockNumber":
		result, err = api.ethGetUncleCountByBlockNumber(req.Params)
	case "eth_getUncleCountByBlockHash":
		result, err = api.ethGetUncleCountByBlockHash(req.Params)
	case "eth_getUncleByBlockNumberAndIndex":
		result, err = api.ethGetUncleByBlockNumberAndIndex(req.Params)
	case "eth_getUncleByBlockHashAndIndex":
		result, err = api.ethGetUncleByBlockHashAndIndex(req.Params)
	case "eth_getTransactionByHash":
		result, err = api.ethGetTransactionByHash(req.Params)
	case "eth_getTransactionByBlockNumberAndIndex":
		result, err = api.ethGetTransactionByBlockNumberAndIndex(req.Params)
	case "eth_getTransactionByBlockHashAndIndex":
		result, err = api.ethGetTransactionByBlockHashAndIndex(req.Params)
	case "eth_getTransactionReceipt":
		result, err = api.ethGetTransactionReceipt(req.Params)
	case "eth_getBlockReceipts":
		result, err = api.ethGetBlockReceipts(req.Params)
	case "eth_getLogs":
		result, err = api.ethGetLogs(req.Params)
	case "eth_gasPrice":
		result, err = api.ethGasPrice(req.Params)
	case "eth_protocolVersion":
		result = api.ethProtocolVersion()
	case "eth_coinbase":
		result, err = api.ethCoinbase()
	case "eth_mining":
		result = api.ethMining()
	case "eth_hashrate":
		result = "0x0"
	case "eth_getWork":
		result = api.ethGetWork()
	case "buildTransaction":
		result, err = api.buildTransaction(req.Params)
	case "web3_sha3":
		result, err = api.web3Sha3(req.Params)
	case "net_listening":
		result, err = api.netListening(req.Params)
	case "net_peerCount":
		result, err = api.netPeerCount(req.Params)
	case "eth_accounts":
		result, err = api.ethAccounts(req.Params)
	case "eth_estimateGas":
		result, err = api.ethEstimateGas(req.Params)
	case "eth_newFilter":
		result, err = api.ethNewFilter(req.Params)
	case "eth_newBlockFilter":
		result, err = api.ethNewBlockFilter(req.Params)
	case "eth_uninstallFilter":
		result, err = api.ethUninstallFilter(req.Params)
	case "eth_getFilterChanges":
		result, err = api.ethGetFilterChanges(req.Params)
	case "eth_getFilterLogs":
		result, err = api.ethGetFilterLogs(req.Params)
	case "gtron_freezerStatus":
		result, err = api.gtronFreezerStatus(req.Params)
	case "gtron_stageStatus":
		result, err = api.gtronStageStatus(req.Params)
	case "eth_sendRawTransaction", "eth_sendTransaction", "eth_sign", "eth_signTransaction":
		return errResp(id, codeMethodNotFound, "the method "+req.Method+" does not exist/is not available")
	default:
		return errResp(id, codeMethodNotFound, "method not found")
	}

	if err != nil {
		var coded interface{ ErrorCode() int }
		if errors.As(err, &coded) {
			return errResp(id, coded.ErrorCode(), err.Error())
		}
		return errResp(id, codeInternal, err.Error())
	}
	return rpcResponse{JSONRPC: "2.0", Result: result, ID: id}
}

func (api *API) ethProtocolVersion() string {
	if api.protoVersion != nil {
		v := api.protoVersion.HeadProtocolVersion()
		if v < 0 {
			return "0x0"
		}
		return hexUint64(uint64(v))
	}
	block, err := api.backend.GetBlockByNumber(api.backend.BlockNumber())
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

func (api *API) ethCoinbase() (string, error) {
	if api.miningInfo != nil {
		if addr, has := api.miningInfo.Coinbase(); has {
			return fmt.Sprintf("0x%x", addr.Bytes()), nil
		}
	}
	return "", &internalRPCError{message: "etherbase must be explicitly specified"}
}

func (api *API) ethMining() bool {
	if api.miningInfo != nil {
		return api.miningInfo.IsMining()
	}
	return false
}

func (api *API) ethGetWork() []interface{} {
	var blockHash interface{}
	if api.headHash != nil {
		if h, ok := api.headHash.CurrentBlockHash(); ok {
			blockHash = hexHash(h)
		}
	} else if block, err := api.backend.GetBlockByNumber(api.backend.BlockNumber()); err == nil && block != nil {
		blockHash = hexHash(block.Hash())
	}
	return []interface{}{blockHash, nil, nil}
}

func (api *API) buildTransaction(params json.RawMessage) (interface{}, error) {
	var p []json.RawMessage
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, &invalidParamsError{message: "invalid params"}
	}
	var args BuildArguments
	if err := json.Unmarshal(p[0], &args); err != nil {
		return nil, &invalidParamsError{message: "invalid params"}
	}
	return api.topLevel.BuildTransaction(&args)
}

func (api *API) ethNewFilter(params json.RawMessage) (interface{}, error) {
	var p []json.RawMessage
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	var args logFilterArgs
	if err := json.Unmarshal(p[0], &args); err != nil {
		return nil, fmt.Errorf("invalid filter: %w", err)
	}
	lf, err := rpcLogFilter(args, api.backend.BlockNumber(), nil)
	if err != nil {
		return nil, err
	}
	return api.filters.NewLogFilter(lf)
}
func (api *API) ethNewBlockFilter(_ json.RawMessage) (interface{}, error) {
	return api.filters.NewBlockFilter()
}
func (api *API) ethUninstallFilter(params json.RawMessage) (interface{}, error) {
	var p []string
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	return api.filters.UninstallFilter(p[0]), nil
}
func (api *API) ethGetFilterChanges(params json.RawMessage) (interface{}, error) {
	var p []string
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	result, ok := api.filters.GetFilterChanges(p[0])
	if !ok {
		return nil, fmt.Errorf("filter not found")
	}
	return result, nil
}
func (api *API) ethGetFilterLogs(params json.RawMessage) (interface{}, error) {
	var p []string
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	return api.filters.GetFilterLogs(p[0])
}

func (api *API) ethEstimateGas(params json.RawMessage) (interface{}, error) {
	var p []json.RawMessage
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	var txObj callArgs
	if err := json.Unmarshal(p[0], &txObj); err != nil {
		return nil, fmt.Errorf("invalid tx object: %w", err)
	}
	var from *common.Address
	if txObj.From != "" {
		a := common.BytesToAddress(common.FromHex(txObj.From))
		from = &a
	}
	var to *common.Address
	if txObj.To != "" {
		a := common.BytesToAddress(common.FromHex(txObj.To))
		to = &a
	}
	data, err := txObj.callData()
	if err != nil {
		return nil, err
	}
	var value int64
	if txObj.Value != "" && txObj.Value != "0x0" && txObj.Value != "0x" {
		value, _ = strconv.ParseInt(txObj.Value, 0, 64)
	}
	blockNum, isLatest, err := api.resolveRawBlockArg(p, 1)
	if err != nil {
		return nil, err
	}
	var energy uint64
	if isLatest {
		energy, err = api.backend.EstimateGas(from, to, data, value)
	} else {
		energy, err = api.backend.EstimateGasAt(from, to, data, value, blockNum)
	}
	if err != nil {
		return nil, err
	}
	return hexUint64(energy), nil
}

func (api *API) ethGasPrice(_ json.RawMessage) (interface{}, error) {
	return hexUint64(uint64(api.backend.GasPrice())), nil
}
func (api *API) web3Sha3(params json.RawMessage) (interface{}, error) {
	var p []string
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	input := common.FromHex(p[0])
	return hexBytes(crypto.Keccak256(input)), nil
}
func (api *API) netListening(_ json.RawMessage) (interface{}, error) {
	return api.backend.PeerCount() >= 1, nil
}
func (api *API) netPeerCount(_ json.RawMessage) (interface{}, error) {
	return hexUint64(uint64(api.backend.PeerCount())), nil
}
func (api *API) ethAccounts(_ json.RawMessage) (interface{}, error) {
	return []string{}, nil
}

func (api *API) gtronFreezerStatus(_ json.RawMessage) (interface{}, error) {
	return api.backend.FreezerStatus()
}

func (api *API) gtronStageStatus(_ json.RawMessage) (interface{}, error) {
	return api.backend.StageStatus()
}

// ── Hex helpers ──────────────────────────────────────────────────────────────

// hexUint64 formats n as "0x<hex>".
func hexUint64(n uint64) string { return fmt.Sprintf("0x%x", n) }

// hexBytes formats b as "0x<hex>". Returns "0x" for nil/empty.
func hexBytes(b []byte) string {
	if len(b) == 0 {
		return "0x"
	}
	return fmt.Sprintf("0x%x", b)
}

// hexHash formats a 32-byte hash as "0x"+64-hex.
//
// Do NOT use fmt.Sprintf("0x%x", h) for a common.Hash: %x on an operand that
// implements fmt.Stringer calls String() first (which for common.Hash already
// returns the 64-char hex), then hex-encodes THAT string — yielding a wrong
// 128-char "0x3030…" value. Formatting via Hex() (a plain string) avoids it.
func hexHash(h common.Hash) string { return "0x" + h.Hex() }

// hex20 formats a byte slice's last 20 bytes as "0x<40 hex chars>".
func hex20(b []byte) string {
	if len(b) < 20 {
		return "0x0000000000000000000000000000000000000000"
	}
	return fmt.Sprintf("0x%x", b[len(b)-20:])
}

// parseBlockParam converts a block tag ("latest", "earliest", "pending", "0x1") to uint64.
// Returns ^uint64(0) as sentinel for "latest"/"pending". Returns an error for invalid input.
func parseBlockParam(s string) (uint64, error) {
	switch s {
	case "", "latest", "pending":
		return ^uint64(0), nil
	case "earliest":
		return 0, nil
	default:
		if len(s) > 2 && s[:2] == "0x" {
			n, err := strconv.ParseUint(s[2:], 16, 64)
			if err != nil {
				return 0, fmt.Errorf("invalid block number %q", s)
			}
			return n, nil
		}
		n, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid block number %q", s)
		}
		return n, nil
	}
}

func parseQuantityParam(s, name string) (uint64, error) {
	if len(s) > 2 && s[:2] == "0x" {
		n, err := strconv.ParseUint(s[2:], 16, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid %s %q", name, s)
		}
		return n, nil
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q", name, s)
	}
	return n, nil
}

func isBlockHashParam(s string) bool {
	return len(s) == 66 && s[0:2] == "0x"
}

func parseBlockLookupParam(tag string, solidifiedBlockNum func() uint64) (uint64, error) {
	if strings.EqualFold(tag, "finalized") {
		return solidifiedBlockNum(), nil
	}
	return parseBlockParam(strings.ToLower(tag))
}

func blockByNumberOrHash(backend Backend, blockParam string) (*types.Block, error) {
	if isBlockHashParam(blockParam) {
		var hash common.Hash
		copy(hash[:], common.FromHex(blockParam))
		block, err := backend.GetBlockByHash(hash)
		if err != nil {
			if blockLookupNotFound(err) {
				return nil, nil
			}
			return nil, err
		}
		return block, nil
	}
	num, err := parseBlockLookupParam(blockParam, backend.SolidifiedBlockNum)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	if num == ^uint64(0) {
		num = backend.BlockNumber()
	}
	block, err := backend.GetBlockByNumber(num)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return block, nil
}

// ── Stub handlers (replaced task by task) ───────────────────────────────────

func (api *API) netVersion(_ json.RawMessage) (interface{}, error) {
	return fmt.Sprintf("%d", api.backend.ChainID()), nil
}
func (api *API) web3ClientVersion(_ json.RawMessage) (interface{}, error) {
	return version.Web3ClientVersion(), nil
}
func (api *API) ethChainId(_ json.RawMessage) (interface{}, error) {
	return hexUint64(uint64(api.backend.ChainID())), nil
}
func (api *API) ethBlockNumber(_ json.RawMessage) (interface{}, error) {
	return hexUint64(api.backend.BlockNumber()), nil
}
func (api *API) ethSyncing(_ json.RawMessage) (interface{}, error) {
	return ethSyncingResult(api.backend.BlockNumber(), api.backend.SyncInfo()), nil
}

// resolveBlockArg parses the optional block-tag argument at params[idx]
// (defaulting to "latest" when absent) and resolves the latest/pending
// sentinel to the current head number. Returns (blockNum, isLatest, err):
// isLatest lets callers take the live read path (and skip the archive
// reader) when the request targets head.
func (api *API) resolveBlockArg(p []string, idx int) (uint64, bool, error) {
	tag := "latest"
	if len(p) > idx && p[idx] != "" {
		tag = p[idx]
	}
	num, err := parseBlockParam(tag)
	if err != nil {
		return 0, false, err
	}
	if num == ^uint64(0) { // "latest"/"pending" sentinel
		return api.backend.BlockNumber(), true, nil
	}
	return num, false, nil
}

func (api *API) resolveRawBlockArg(p []json.RawMessage, idx int) (uint64, bool, error) {
	blockNum := api.backend.BlockNumber()
	if len(p) <= idx || len(p[idx]) == 0 || string(p[idx]) == "null" {
		return blockNum, true, nil
	}
	var tag string
	if err := json.Unmarshal(p[idx], &tag); err != nil {
		return 0, false, fmt.Errorf("invalid block param: %w", err)
	}
	num, err := parseBlockParam(tag)
	if err != nil {
		return 0, false, err
	}
	if num == ^uint64(0) {
		return blockNum, true, nil
	}
	return num, false, nil
}

func (api *API) ethGetBalance(params json.RawMessage) (interface{}, error) {
	var p []string
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	addr := common.BytesToAddress(common.FromHex(p[0]))
	blockNum, isLatest, err := api.resolveBlockArg(p, 1)
	if err != nil {
		return nil, err
	}
	var balSUN int64
	if isLatest {
		balSUN, err = api.backend.GetBalance(addr)
		if err != nil {
			return nil, err
		}
	} else if balSUN, err = api.backend.GetBalanceAt(addr, blockNum); err != nil {
		return nil, err
	}
	return fmt.Sprintf("0x%x", uint64(balSUN)), nil
}
func (api *API) ethGetTransactionCount(_ json.RawMessage) (interface{}, error) {
	// TRON has no nonces. Always return 0.
	return "0x0", nil
}
func (api *API) ethGetCode(params json.RawMessage) (interface{}, error) {
	var p []string
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	addr := common.BytesToAddress(common.FromHex(p[0]))
	blockNum, isLatest, err := api.resolveBlockArg(p, 1)
	if err != nil {
		return nil, err
	}
	if isLatest {
		code, err := api.backend.GetCode(addr)
		if err != nil {
			return nil, err
		}
		return hexBytes(code), nil
	}
	code, err := api.backend.GetCodeAt(addr, blockNum)
	if err != nil {
		return nil, err
	}
	return hexBytes(code), nil
}
func (api *API) ethGetStorageAt(params json.RawMessage) (interface{}, error) {
	var p []string
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 2 {
		return nil, fmt.Errorf("invalid params")
	}
	addr := common.BytesToAddress(common.FromHex(p[0]))
	var slot common.Hash
	slotBytes := common.FromHex(p[1])
	if len(slotBytes) > 32 {
		slotBytes = slotBytes[len(slotBytes)-32:]
	}
	copy(slot[32-len(slotBytes):], slotBytes)
	blockNum, isLatest, err := api.resolveBlockArg(p, 2)
	if err != nil {
		return nil, err
	}
	if isLatest {
		val, err := api.backend.GetStorageAt(addr, slot)
		if err != nil {
			return nil, err
		}
		return hexBytes(val[:]), nil
	}
	val, err := api.backend.GetStorageAtBlock(addr, slot, blockNum)
	if err != nil {
		return nil, err
	}
	return hexBytes(val[:]), nil
}
func (api *API) ethCall(params json.RawMessage) (interface{}, error) {
	// params: [{from, to, data, value, gas}, blockParam]
	var p []json.RawMessage
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}

	var txObj callArgs
	if err := json.Unmarshal(p[0], &txObj); err != nil {
		return nil, fmt.Errorf("invalid tx object: %w", err)
	}
	if txObj.To == "" {
		return nil, fmt.Errorf("eth_call: 'to' required")
	}

	var from *common.Address
	if txObj.From != "" {
		a, err := parseCompatibleAddress(txObj.From)
		if err != nil {
			return nil, err
		}
		from = &a
	}
	to, err := parseCompatibleAddress(txObj.To)
	if err != nil {
		return nil, err
	}

	data, err := txObj.callData()
	if err != nil {
		return nil, err
	}

	var value int64
	if txObj.Value != "" && txObj.Value != "0x0" && txObj.Value != "0x" {
		v, _ := strconv.ParseInt(txObj.Value, 0, 64)
		value = v
	}

	blockNum, isLatest, err := api.resolveRawBlockArg(p, 1)
	if err != nil {
		return nil, err
	}

	var result []byte
	if isLatest {
		result, err = api.backend.Call(from, &to, data, value)
	} else {
		result, err = api.backend.CallAt(from, &to, data, value, blockNum)
	}
	if err != nil {
		return nil, err
	}
	return hexBytes(result), nil
}
func (api *API) ethGetBlockByNumber(params json.RawMessage) (interface{}, error) {
	var p []json.RawMessage
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	var blockTag string
	json.Unmarshal(p[0], &blockTag)

	var fullTx bool
	if len(p) > 1 {
		json.Unmarshal(p[1], &fullTx)
	}

	num, err := parseBlockLookupParam(blockTag, api.backend.SolidifiedBlockNum)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	if num == ^uint64(0) { // "latest"
		num = api.backend.BlockNumber()
	}
	block, err := api.backend.GetBlockByNumber(num)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil // unknown block → null (Ethereum spec)
		}
		return nil, err
	}
	if block == nil {
		return nil, nil // unknown block → null (Ethereum spec)
	}
	return blockToRPC(block, fullTx), nil
}
func (api *API) ethGetBlockByHash(params json.RawMessage) (interface{}, error) {
	var p []json.RawMessage
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	var hashStr string
	json.Unmarshal(p[0], &hashStr)

	var fullTx bool
	if len(p) > 1 {
		json.Unmarshal(p[1], &fullTx)
	}

	var hash common.Hash
	copy(hash[:], common.FromHex(hashStr))
	block, err := api.backend.GetBlockByHash(hash)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil // unknown block → null (Ethereum spec)
		}
		return nil, err
	}
	if block == nil {
		return nil, nil // unknown block → null (Ethereum spec)
	}
	return blockToRPC(block, fullTx), nil
}
func (api *API) ethGetBlockTransactionCountByNumber(params json.RawMessage) (interface{}, error) {
	var p []json.RawMessage
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	var blockTag string
	json.Unmarshal(p[0], &blockTag)
	num, err := parseBlockLookupParam(blockTag, api.backend.SolidifiedBlockNum)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	if num == ^uint64(0) {
		num = api.backend.BlockNumber()
	}
	block, err := api.backend.GetBlockByNumber(num)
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
func (api *API) ethGetBlockTransactionCountByHash(params json.RawMessage) (interface{}, error) {
	var p []string
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	var hash common.Hash
	copy(hash[:], common.FromHex(p[0]))
	block, err := api.backend.GetBlockByHash(hash)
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
func (api *API) ethGetUncleCountByBlockNumber(params json.RawMessage) (interface{}, error) {
	var p []string
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	num, err := parseBlockParam(p[0])
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	if num == ^uint64(0) {
		num = api.backend.BlockNumber()
	}
	block, err := api.backend.GetBlockByNumber(num)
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
func (api *API) ethGetUncleCountByBlockHash(params json.RawMessage) (interface{}, error) {
	var p []string
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	var hash common.Hash
	copy(hash[:], common.FromHex(p[0]))
	block, err := api.backend.GetBlockByHash(hash)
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
func (api *API) ethGetUncleByBlockNumberAndIndex(params json.RawMessage) (interface{}, error) {
	var p []string
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 2 {
		return nil, fmt.Errorf("invalid params")
	}
	num, err := parseBlockParam(p[0])
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	if num == ^uint64(0) {
		num = api.backend.BlockNumber()
	}
	if _, err := parseQuantityParam(p[1], "uncle index"); err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	block, err := api.backend.GetBlockByNumber(num)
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
func (api *API) ethGetUncleByBlockHashAndIndex(params json.RawMessage) (interface{}, error) {
	var p []string
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 2 {
		return nil, fmt.Errorf("invalid params")
	}
	var hash common.Hash
	copy(hash[:], common.FromHex(p[0]))
	if _, err := parseQuantityParam(p[1], "uncle index"); err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	block, err := api.backend.GetBlockByHash(hash)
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
func (api *API) ethGetTransactionByHash(params json.RawMessage) (interface{}, error) {
	var p []string
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	var hash common.Hash
	copy(hash[:], common.FromHex(p[0]))

	tx, block, index, err := api.backend.GetTransactionByHash(hash)
	if err != nil {
		return nil, err
	}
	if tx == nil {
		return nil, nil // not found → null
	}
	if err := validateTransactionLookupMetadata(hash, tx, block, index); err != nil {
		return nil, err
	}
	return txToRPC(tx, hash, block, index), nil
}
func (api *API) ethGetTransactionByBlockNumberAndIndex(params json.RawMessage) (interface{}, error) {
	var p []string
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 2 {
		return nil, fmt.Errorf("invalid params")
	}
	num, err := parseBlockLookupParam(p[0], api.backend.SolidifiedBlockNum)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	if num == ^uint64(0) {
		num = api.backend.BlockNumber()
	}
	index, err := parseQuantityParam(p[1], "transaction index")
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	block, err := api.backend.GetBlockByNumber(num)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return transactionByBlockIndex(block, index), nil
}
func (api *API) ethGetTransactionByBlockHashAndIndex(params json.RawMessage) (interface{}, error) {
	var p []string
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 2 {
		return nil, fmt.Errorf("invalid params")
	}
	var hash common.Hash
	copy(hash[:], common.FromHex(p[0]))
	index, err := parseQuantityParam(p[1], "transaction index")
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	block, err := api.backend.GetBlockByHash(hash)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return transactionByBlockIndex(block, index), nil
}

type transactionReceiptLookupBackend interface {
	GetTransactionReceiptData(hash common.Hash) (*corepb.TransactionInfo, *corepb.Transaction, *types.Block, int, []*corepb.TransactionInfo, error)
}

func (api *API) ethGetTransactionReceipt(params json.RawMessage) (interface{}, error) {
	var p []string
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	var hash common.Hash
	copy(hash[:], common.FromHex(p[0]))
	return getTransactionReceiptRPC(api.backend, hash)
}

func getTransactionReceiptRPC(backend Backend, hash common.Hash) (interface{}, error) {
	var (
		info       *corepb.TransactionInfo
		tx         *corepb.Transaction
		block      *types.Block
		index      int
		blockInfos []*corepb.TransactionInfo
		err        error
	)
	if fastBackend, ok := backend.(transactionReceiptLookupBackend); ok {
		info, tx, block, index, blockInfos, err = fastBackend.GetTransactionReceiptData(hash)
		if err != nil {
			return nil, err
		}
		if info == nil {
			return nil, nil // not found → null
		}
		if tx == nil {
			tx, block, index, err = backend.GetTransactionByHash(hash)
			if err != nil {
				return nil, err
			}
		}
	} else {
		info, err = backend.GetTransactionInfo(hash)
		if err != nil {
			return nil, err
		}
		if info == nil {
			return nil, nil // not found → null
		}
		tx, block, index, err = backend.GetTransactionByHash(hash)
		if err != nil {
			return nil, err
		}
	}
	if tx == nil {
		return nil, transactionReceiptLookupError(hash)
	}
	if block == nil {
		return nil, fmt.Errorf("transaction receipt exists for %s but transaction block lookup is missing", rpcHashHex(hash))
	}
	if index < 0 {
		return nil, fmt.Errorf("transaction receipt exists for %s but transaction index is missing", rpcHashHex(hash))
	}
	if err := validateTransactionLookupMetadata(hash, tx, block, index); err != nil {
		return nil, err
	}
	if err := validateTransactionInfoBlockNumber(block.Number(), info, fmt.Sprintf("transaction receipt %s", rpcHashHex(hash))); err != nil {
		return nil, err
	}
	if err := validateTransactionInfoID(hash, info, fmt.Sprintf("transaction receipt %s", rpcHashHex(hash))); err != nil {
		return nil, err
	}
	var progress receiptProgress
	if index > 0 {
		infos := blockInfos
		if infos == nil {
			infos, err = backend.GetTransactionInfoByBlockNum(block.Number())
			if err != nil {
				return nil, err
			}
		}
		progress, err = receiptProgressFromInfos(block, index, infos)
		if err != nil {
			return nil, err
		}
	}
	price, err := backend.GasPriceAt(block.Timestamp())
	if err != nil {
		return nil, err
	}
	return receiptToRPC(hash, block.Transactions()[index], info, block, index, progress, price), nil
}
func (api *API) ethGetBlockReceipts(params json.RawMessage) (interface{}, error) {
	var p []string
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	block, err := blockByNumberOrHash(api.backend, p[0])
	if err != nil {
		return nil, err
	}
	return blockReceiptsToRPC(api.backend, block)
}
func (api *API) ethGetLogs(params json.RawMessage) (interface{}, error) {
	var p []json.RawMessage
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	var args logFilterArgs
	if err := json.Unmarshal(p[0], &args); err != nil {
		return nil, fmt.Errorf("invalid filter: %w", err)
	}
	head := api.backend.BlockNumber()
	filter, err := rpcLogFilter(args, head, api.backend.SolidifiedBlockNum)
	if err != nil {
		return nil, err
	}
	if err := validateLogBlockRange(filter, head); err != nil {
		return nil, err
	}
	logs, err := api.backend.GetLogs(filter)
	if err != nil {
		return nil, err
	}
	if logs == nil {
		logs = []*RPCLog{}
	}
	return logs, nil
}

// ── Block/TX conversion helpers ───────────────────────────────────────────────

// zeroBloom returns 512 hex zeros (256 bytes = logs bloom placeholder).
func zeroBloom() string {
	const zeros = "0000000000000000000000000000000000000000000000000000000000000000" +
		"0000000000000000000000000000000000000000000000000000000000000000" +
		"0000000000000000000000000000000000000000000000000000000000000000" +
		"0000000000000000000000000000000000000000000000000000000000000000" +
		"0000000000000000000000000000000000000000000000000000000000000000" +
		"0000000000000000000000000000000000000000000000000000000000000000" +
		"0000000000000000000000000000000000000000000000000000000000000000" +
		"0000000000000000000000000000000000000000000000000000000000000000"
	return zeros
}

// txToRPC converts a raw TRON transaction proto to Ethereum-format JSON.
func txToRPC(tx *corepb.Transaction, hash common.Hash, block *types.Block, index int) map[string]interface{} {
	from := "0x0000000000000000000000000000000000000000"
	to := "0x0000000000000000000000000000000000000000"
	input := "0x"
	value := "0x0"

	if len(tx.GetRawData().GetContract()) > 0 {
		c := tx.RawData.Contract[0]
		switch c.Type {
		case corepb.Transaction_Contract_TriggerSmartContract:
			var msg contractpb.TriggerSmartContract
			if c.Parameter.UnmarshalTo(&msg) == nil {
				from = hex20(msg.OwnerAddress)
				to = hex20(msg.ContractAddress)
				input = hexBytes(msg.Data)
				value = hexUint64(uint64(msg.CallValue))
			}
		case corepb.Transaction_Contract_CreateSmartContract:
			var msg contractpb.CreateSmartContract
			if c.Parameter.UnmarshalTo(&msg) == nil {
				from = hex20(msg.OwnerAddress)
				to = ""
				if msg.NewContract != nil {
					input = hexBytes(msg.NewContract.Bytecode)
				}
			}
		case corepb.Transaction_Contract_TransferContract:
			var msg contractpb.TransferContract
			if c.Parameter.UnmarshalTo(&msg) == nil {
				from = hex20(msg.OwnerAddress)
				to = hex20(msg.ToAddress)
				value = hexUint64(uint64(msg.Amount))
			}
		}
	}

	result := map[string]interface{}{
		"hash":             hexHash(hash),
		"blockHash":        hexHash(block.Hash()),
		"blockNumber":      hexUint64(block.Number()),
		"transactionIndex": hexUint64(uint64(index)),
		"from":             from,
		"value":            value,
		"gas":              hexUint64(uint64(tx.GetRawData().GetFeeLimit())),
		"gasPrice":         "0x1",
		"input":            input,
		"nonce":            "0x0",
		"type":             "0x0",
		"v":                "0x0",
		"r":                "0x0",
		"s":                "0x0",
	}
	if to != "" {
		result["to"] = to
	} else {
		result["to"] = nil
	}
	return result
}

func transactionByBlockIndex(block *types.Block, index uint64) interface{} {
	if block == nil {
		return nil
	}
	txs := block.Transactions()
	if index >= uint64(len(txs)) {
		return nil
	}
	tx := txs[index]
	return txToRPC(tx.Proto(), tx.Hash(), block, int(index))
}

func blockReceiptsToRPC(backend Backend, block *types.Block) (interface{}, error) {
	if block == nil || block.Number() == 0 {
		return nil, nil
	}
	txs := block.Transactions()
	if len(txs) == 0 {
		return []interface{}{}, nil
	}
	infos, err := backend.GetTransactionInfoByBlockNum(block.Number())
	if err != nil {
		return nil, err
	}
	if len(infos) != len(txs) {
		return nil, fmt.Errorf("transaction info count %d does not match block transaction count %d for block %d", len(infos), len(txs), block.Number())
	}
	price, err := backend.GasPriceAt(block.Timestamp())
	if err != nil {
		return nil, err
	}
	out := make([]interface{}, 0, len(txs))
	var progress receiptProgress
	for i, tx := range txs {
		if tx == nil {
			return nil, fmt.Errorf("block %d transaction %d is nil", block.Number(), i)
		}
		if infos[i] == nil {
			return nil, fmt.Errorf("block %d transaction info %d is nil", block.Number(), i)
		}
		hash := tx.Hash()
		if err := validateTransactionInfoBlockNumber(block.Number(), infos[i], fmt.Sprintf("block %d transaction %d", block.Number(), i)); err != nil {
			return nil, err
		}
		if err := validateTransactionInfoID(hash, infos[i], fmt.Sprintf("block %d transaction %d", block.Number(), i)); err != nil {
			return nil, err
		}
		out = append(out, receiptToRPC(hash, tx, infos[i], block, i, progress, price))
		progress.add(infos[i])
	}
	return out, nil
}

type receiptProgress struct {
	logIndex uint64
	energy   uint64
}

func (p *receiptProgress) add(info *corepb.TransactionInfo) {
	p.logIndex += uint64(len(info.GetLog()))
	p.energy += uint64(info.GetReceipt().GetEnergyUsageTotal())
}

func receiptProgressFromInfos(block *types.Block, txIndex int, infos []*corepb.TransactionInfo) (receiptProgress, error) {
	txs := block.Transactions()
	if len(infos) != len(txs) {
		return receiptProgress{}, fmt.Errorf("transaction info count %d does not match block transaction count %d for block %d", len(infos), len(txs), block.Number())
	}
	var progress receiptProgress
	for i := 0; i < txIndex; i++ {
		if txs[i] == nil {
			return receiptProgress{}, fmt.Errorf("block %d transaction %d is nil", block.Number(), i)
		}
		if infos[i] == nil {
			return receiptProgress{}, fmt.Errorf("block %d transaction info %d is nil", block.Number(), i)
		}
		if err := validateTransactionInfoBlockNumber(block.Number(), infos[i], fmt.Sprintf("block %d transaction %d", block.Number(), i)); err != nil {
			return receiptProgress{}, err
		}
		if len(infos[i].Id) != 0 {
			if err := validateTransactionInfoID(txs[i].Hash(), infos[i], fmt.Sprintf("block %d transaction %d", block.Number(), i)); err != nil {
				return receiptProgress{}, err
			}
		}
		progress.add(infos[i])
	}
	return progress, nil
}

func transactionReceiptLookupError(hash common.Hash) error {
	return fmt.Errorf("transaction receipt exists for %s but transaction lookup is missing", rpcHashHex(hash))
}

func validateTransactionLookupMetadata(hash common.Hash, tx *corepb.Transaction, block *types.Block, index int) error {
	if block == nil {
		return transactionLookupMetadataError(hash, "block")
	}
	if index < 0 {
		return transactionLookupMetadataError(hash, "index")
	}
	txs := block.Transactions()
	if index >= len(txs) {
		return fmt.Errorf("transaction lookup for %s has index %d outside block %d transaction count %d", rpcHashHex(hash), index, block.Number(), len(txs))
	}
	if txs[index] == nil {
		return fmt.Errorf("transaction lookup for %s points to nil transaction at block %d index %d", rpcHashHex(hash), block.Number(), index)
	}
	if txs[index].Hash() != hash {
		return fmt.Errorf("transaction lookup for %s points to block %d index %d with hash %s", rpcHashHex(hash), block.Number(), index, rpcHashHex(txs[index].Hash()))
	}
	if tx == nil {
		return transactionLookupMetadataError(hash, "transaction")
	}
	if tx != txs[index].Proto() {
		if txHash := types.NewTransactionFromPB(tx).Hash(); txHash != hash {
			return fmt.Errorf("transaction lookup for %s returned transaction hash %s", rpcHashHex(hash), rpcHashHex(txHash))
		}
	}
	return nil
}

func transactionLookupMetadataError(hash common.Hash, field string) error {
	return fmt.Errorf("transaction lookup for %s is missing %s metadata", rpcHashHex(hash), field)
}

func rpcHashHex(hash common.Hash) string {
	return "0x" + hash.Hex()
}

func validateTransactionInfoID(hash common.Hash, info *corepb.TransactionInfo, context string) error {
	if info == nil || len(info.Id) == 0 {
		return nil
	}
	if len(info.Id) != common.HashLength {
		return fmt.Errorf("%s transaction info id length %d, want %d", context, len(info.Id), common.HashLength)
	}
	if !bytes.Equal(info.Id, hash[:]) {
		return fmt.Errorf("%s transaction info id 0x%x does not match transaction hash %s", context, info.Id, rpcHashHex(hash))
	}
	return nil
}

func validateTransactionInfoBlockNumber(blockNum uint64, info *corepb.TransactionInfo, context string) error {
	if info == nil || info.BlockNumber == 0 {
		return nil
	}
	if info.BlockNumber != int64(blockNum) {
		return fmt.Errorf("%s transaction info block number %d does not match block %d", context, info.BlockNumber, blockNum)
	}
	return nil
}

// receiptToRPC converts TRON tx + info to an Ethereum receipt JSON object.
func receiptToRPC(hash common.Hash, tx *types.Transaction, info *corepb.TransactionInfo, block *types.Block, index int, progress receiptProgress, price int64) map[string]interface{} {
	owner, _, _ := tx.ContractOwnerAddress()
	to := receiptRecipient(tx)
	var contractAddress any
	if tx.ContractType() == corepb.Transaction_Contract_CreateSmartContract {
		contractAddress = receiptAddress(info.GetContractAddress())
	}
	status := "0x1"
	if info.Result == corepb.TransactionInfo_FAILED {
		status = "0x0"
	}

	energyUsed := int64(0)
	if info.Receipt != nil {
		energyUsed = info.Receipt.EnergyUsageTotal
	}

	// Build logs
	logs := make([]map[string]interface{}, 0)
	for li, l := range info.Log {
		topics := make([]string, len(l.Topics))
		for ti, t := range l.Topics {
			topics[ti] = fmt.Sprintf("0x%064x", t)
		}
		logs = append(logs, map[string]interface{}{
			"address":          hex20(l.Address),
			"topics":           topics,
			"data":             hexBytes(l.Data),
			"blockNumber":      hexUint64(block.Number()),
			"blockTimestamp":   hexUint64(uint64(block.Timestamp() / 1000)),
			"transactionHash":  hexHash(hash),
			"transactionIndex": hexUint64(uint64(index)),
			"blockHash":        hexHash(block.Hash()),
			"logIndex":         hexUint64(progress.logIndex + uint64(li)),
			"removed":          false,
		})
	}

	return map[string]interface{}{
		"transactionHash":   hexHash(hash),
		"transactionIndex":  hexUint64(uint64(index)),
		"blockHash":         hexHash(block.Hash()),
		"blockNumber":       hexUint64(block.Number()),
		"from":              receiptAddress(owner),
		"to":                receiptAddress(to),
		"cumulativeGasUsed": hexUint64(progress.energy + uint64(energyUsed)),
		"effectiveGasPrice": hexUint64(uint64(price)),
		"gasUsed":           hexUint64(uint64(energyUsed)),
		"contractAddress":   contractAddress,
		"logs":              logs,
		"logsBloom":         "0x" + zeroBloom(),
		"status":            status,
		"type":              "0x0",
	}
}

// blockToRPC converts a types.Block to the Ethereum JSON block object.
func blockToRPC(b *types.Block, fullTx bool) map[string]interface{} {
	txs := b.Transactions()

	var transactions interface{}
	if fullTx {
		list := make([]map[string]interface{}, len(txs))
		for i, tx := range txs {
			list[i] = txToRPC(tx.Proto(), tx.Hash(), b, i)
		}
		transactions = list
	} else {
		hashes := make([]string, len(txs))
		for i, tx := range txs {
			hashes[i] = hexHash(tx.Hash())
		}
		transactions = hashes
	}

	witnessAddr := b.WitnessAddress()

	return map[string]interface{}{
		"hash":             hexHash(b.Hash()),
		"parentHash":       hexHash(b.ParentHash()),
		"number":           hexUint64(b.Number()),
		"timestamp":        hexUint64(uint64(b.Timestamp() / 1000)), // ms → s
		"miner":            fmt.Sprintf("0x%x", witnessAddr[:]),
		"difficulty":       "0x0",
		"totalDifficulty":  "0x0",
		"extraData":        "0x",
		"size":             "0x0",
		"gasLimit":         "0x0",
		"gasUsed":          "0x0",
		"nonce":            "0x0000000000000000",
		"sha3Uncles":       "0x1dcc4de8dec75d7aab85b567b6ccd41ad312451b948a7413f0a142fd40d49347",
		"logsBloom":        "0x" + zeroBloom(),
		"transactionsRoot": "0x56e81f171bcc55a6ff8345e692c0f86e5b48e01b996cadc001622fb5e363b421",
		"stateRoot":        hexHash(b.AccountStateRoot()),
		"receiptsRoot":     "0x56e81f171bcc55a6ff8345e692c0f86e5b48e01b996cadc001622fb5e363b421",
		"uncles":           []string{},
		"transactions":     transactions,
	}
}
