package jsonrpc

import (
	"bytes"
	"encoding/hex"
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
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/version"
	"google.golang.org/protobuf/proto"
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
	return api.filters.GetFilterChangesChecked(p[0])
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
	value, err := parseCallValue(txObj.Value)
	if err != nil {
		return nil, err
	}
	blockNum, isLatest, targetHash, err := api.resolveRawBlockArg(p, 1)
	if err != nil {
		return nil, err
	}
	var energy uint64
	if isLatest {
		energy, err = api.backend.EstimateGas(from, to, data, value)
	} else {
		energy, err = api.backend.EstimateGasAt(from, to, data, value, blockNum)
		if err == nil {
			err = api.verifyCanonicalBlockHash(blockNum, targetHash)
		}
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

const (
	zeroAddressHex = "0x0000000000000000000000000000000000000000"
	zeroHashHex    = "0x0000000000000000000000000000000000000000000000000000000000000000"
	zeroBloomHex   = "0x" +
		"0000000000000000000000000000000000000000000000000000000000000000" +
		"0000000000000000000000000000000000000000000000000000000000000000" +
		"0000000000000000000000000000000000000000000000000000000000000000" +
		"0000000000000000000000000000000000000000000000000000000000000000" +
		"0000000000000000000000000000000000000000000000000000000000000000" +
		"0000000000000000000000000000000000000000000000000000000000000000" +
		"0000000000000000000000000000000000000000000000000000000000000000" +
		"0000000000000000000000000000000000000000000000000000000000000000"
)

var (
	emptyStringSlice = []string{}
	emptyRPCLogs     = []RPCLog{}
)

// hexUint64 formats n as "0x<hex>" using stack-allocated strconv.AppendUint.
func hexUint64(n uint64) string {
	if n == 0 {
		return "0x0"
	}
	var buf [18]byte
	buf[0] = '0'
	buf[1] = 'x'
	return string(strconv.AppendUint(buf[:2], n, 16))
}

// hexBytes formats b as "0x<hex>". Returns "0x" for nil/empty.
func hexBytes(b []byte) string {
	if len(b) == 0 {
		return "0x"
	}
	buf := make([]byte, 2+hex.EncodedLen(len(b)))
	buf[0] = '0'
	buf[1] = 'x'
	hex.Encode(buf[2:], b)
	return string(buf)
}

// hexBytes32 formats a 32-byte slice as "0x"+64-hex using a stack buffer.
func hexBytes32(b []byte) string {
	if len(b) != 32 {
		return hexBytes(b)
	}
	var buf [66]byte
	buf[0] = '0'
	buf[1] = 'x'
	hex.Encode(buf[2:], b)
	return string(buf[:])
}

// hexTopic32 formats a log topic as "0x" + 64 zero-left-padded lowercase hex
// chars (matching fmt.Sprintf("0x%064x", b) without reflection).
func hexTopic32(b []byte) string {
	if len(b) <= 32 {
		var buf [66]byte
		buf[0] = '0'
		buf[1] = 'x'
		pad := 64 - len(b)*2
		for i := 0; i < pad; i++ {
			buf[2+i] = '0'
		}
		hex.Encode(buf[2+pad:], b)
		return string(buf[:])
	}
	return hexBytes(b)
}

// hexHash formats a 32-byte hash as "0x"+64-hex using a stack buffer.
func hexHash(h common.Hash) string {
	var buf [66]byte
	buf[0] = '0'
	buf[1] = 'x'
	hex.Encode(buf[2:], h[:])
	return string(buf[:])
}

// hex20 formats a byte slice's last 20 bytes as "0x<40 hex chars>".
func hex20(b []byte) string {
	if len(b) < 20 {
		return zeroAddressHex
	}
	var buf [42]byte
	buf[0] = '0'
	buf[1] = 'x'
	hex.Encode(buf[2:], b[len(b)-20:])
	return string(buf[:])
}

type blockTagKind uint8

const (
	blockTagNumber blockTagKind = iota
	blockTagLatest
	blockTagFinalized
)

// parseBlockTag converts a block tag ("latest", "pending", "earliest",
// "finalized", hex "0x...", or decimal) into a typed kind + numeric value
// without overloading ^uint64(0) as a sentinel.
func parseBlockTag(s string) (uint64, blockTagKind, error) {
	if s == "" || strings.EqualFold(s, "latest") || strings.EqualFold(s, "pending") {
		return 0, blockTagLatest, nil
	}
	if strings.EqualFold(s, "earliest") {
		return 0, blockTagNumber, nil
	}
	if strings.EqualFold(s, "finalized") {
		return 0, blockTagFinalized, nil
	}
	if len(s) > 2 && (s[:2] == "0x" || s[:2] == "0X") {
		n, err := strconv.ParseUint(s[2:], 16, 64)
		if err != nil {
			return 0, blockTagNumber, &invalidParamsError{message: fmt.Sprintf("invalid block number %q", s)}
		}
		return n, blockTagNumber, nil
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, blockTagNumber, &invalidParamsError{message: fmt.Sprintf("invalid block number %q", s)}
	}
	return n, blockTagNumber, nil
}

// resolveBlockTag resolves a block tag string to (blockNum, isLatest, err).
// When solidifiedBlockNum is nil, "finalized" is rejected.
func resolveBlockTag(tag string, latestBlockNum, solidifiedBlockNum func() uint64) (uint64, bool, error) {
	num, kind, err := parseBlockTag(tag)
	if err != nil {
		return 0, false, err
	}
	switch kind {
	case blockTagLatest:
		if latestBlockNum != nil {
			return latestBlockNum(), true, nil
		}
		return 0, true, nil
	case blockTagFinalized:
		if solidifiedBlockNum == nil {
			return 0, false, &invalidParamsError{message: fmt.Sprintf("invalid block number %q", tag)}
		}
		return solidifiedBlockNum(), false, nil
	default:
		return num, false, nil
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

func blockByNumberOrHash(backend Backend, blockParam string) (*types.Block, error) {
	if isBlockHashParam(blockParam) {
		hash, err := parseHash32Param(blockParam, "blockHash")
		if err != nil {
			return nil, err
		}
		block, err := backend.GetBlockByHash(hash)
		if err != nil {
			if blockLookupNotFound(err) {
				return nil, nil
			}
			return nil, err
		}
		return block, nil
	}
	num, _, err := resolveBlockTag(blockParam, backend.BlockNumber, backend.SolidifiedBlockNum)
	if err != nil {
		return nil, &invalidParamsError{message: fmt.Sprintf("invalid params: %v", err)}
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
	return resolveBlockTag(tag, api.backend.BlockNumber, api.backend.SolidifiedBlockNum)
}

func (api *API) resolveRawBlockArg(p []json.RawMessage, idx int) (uint64, bool, *common.Hash, error) {
	if len(p) <= idx || len(bytes.TrimSpace(p[idx])) == 0 || bytes.Equal(bytes.TrimSpace(p[idx]), []byte("null")) {
		return api.backend.BlockNumber(), true, nil, nil
	}
	var selector blockNumberOrHashArg
	if err := json.Unmarshal(p[idx], &selector); err != nil {
		return 0, false, nil, err
	}
	if selector.blockHash != nil {
		targetHash := *selector.blockHash
		blk, err := api.backend.GetBlockByHash(targetHash)
		if err != nil {
			if blockLookupNotFound(err) {
				return 0, false, nil, fmt.Errorf("block not found")
			}
			return 0, false, nil, err
		}
		if blk == nil || blk.Hash() != targetHash {
			return 0, false, nil, fmt.Errorf("block not found")
		}
		canon, err := api.backend.GetBlockByNumber(blk.Number())
		if err != nil {
			if blockLookupNotFound(err) {
				return 0, false, nil, fmt.Errorf("block not found")
			}
			return 0, false, nil, err
		}
		if canon == nil || canon.Hash() != targetHash {
			return 0, false, nil, fmt.Errorf("block %s is not canonical", hexHash(targetHash))
		}
		return blk.Number(), false, &targetHash, nil
	}
	num, isLatest, err := resolveBlockTag(selector.tag, api.backend.BlockNumber, api.backend.SolidifiedBlockNum)
	return num, isLatest, nil, err
}

func (api *API) verifyCanonicalBlockHash(blockNum uint64, targetHash *common.Hash) error {
	if targetHash == nil {
		return nil
	}
	canon, err := api.backend.GetBlockByNumber(blockNum)
	if err != nil {
		if blockLookupNotFound(err) {
			return fmt.Errorf("block %s is no longer canonical", hexHash(*targetHash))
		}
		return err
	}
	if canon == nil || canon.Hash() != *targetHash {
		return fmt.Errorf("block %s is no longer canonical", hexHash(*targetHash))
	}
	return nil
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
	return hexUint64(uint64(balSUN)), nil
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

	value, err := parseCallValue(txObj.Value)
	if err != nil {
		return nil, err
	}

	blockNum, isLatest, targetHash, err := api.resolveRawBlockArg(p, 1)
	if err != nil {
		return nil, err
	}

	var result []byte
	if isLatest {
		result, err = api.backend.Call(from, &to, data, value)
	} else {
		result, err = api.backend.CallAt(from, &to, data, value, blockNum)
		if err == nil {
			err = api.verifyCanonicalBlockHash(blockNum, targetHash)
		}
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

	num, _, err := resolveBlockTag(blockTag, api.backend.BlockNumber, api.backend.SolidifiedBlockNum)
	if err != nil {
		return nil, &invalidParamsError{message: fmt.Sprintf("invalid params: %v", err)}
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
	return blockToRPCWithBackend(api.backend, block, fullTx)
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
	return blockToRPCWithBackend(api.backend, block, fullTx)
}
func (api *API) ethGetBlockTransactionCountByNumber(params json.RawMessage) (interface{}, error) {
	var p []json.RawMessage
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 1 {
		return nil, fmt.Errorf("invalid params")
	}
	var blockTag string
	json.Unmarshal(p[0], &blockTag)
	num, _, err := resolveBlockTag(blockTag, api.backend.BlockNumber, api.backend.SolidifiedBlockNum)
	if err != nil {
		return nil, &invalidParamsError{message: fmt.Sprintf("invalid params: %v", err)}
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
	num, _, err := resolveBlockTag(p[0], api.backend.BlockNumber, api.backend.SolidifiedBlockNum)
	if err != nil {
		return nil, &invalidParamsError{message: fmt.Sprintf("invalid params: %v", err)}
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
	num, _, err := resolveBlockTag(p[0], api.backend.BlockNumber, api.backend.SolidifiedBlockNum)
	if err != nil {
		return nil, &invalidParamsError{message: fmt.Sprintf("invalid params: %v", err)}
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
	return txToRPCWithBackend(api.backend, tx, hash, block, index)
}
func (api *API) ethGetTransactionByBlockNumberAndIndex(params json.RawMessage) (interface{}, error) {
	var p []string
	if err := json.Unmarshal(params, &p); err != nil || len(p) < 2 {
		return nil, fmt.Errorf("invalid params")
	}
	num, _, err := resolveBlockTag(p[0], api.backend.BlockNumber, api.backend.SolidifiedBlockNum)
	if err != nil {
		return nil, &invalidParamsError{message: fmt.Sprintf("invalid params: %v", err)}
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
	return transactionByBlockIndexWithBackend(api.backend, block, index)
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
	return transactionByBlockIndexWithBackend(api.backend, block, index)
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

// ── Block/TX/Receipt typed JSON-RPC representations ──────────────────────────
// Fields are ordered alphabetically to match java-tron's
// @JsonPropertyOrder(alphabetic = true) and map[string]interface{} JSON output.

type rpcTransaction struct {
	BlockHash        string  `json:"blockHash"`
	BlockNumber      string  `json:"blockNumber"`
	From             string  `json:"from"`
	Gas              string  `json:"gas"`
	GasPrice         string  `json:"gasPrice"`
	Hash             string  `json:"hash"`
	Input            string  `json:"input"`
	Nonce            string  `json:"nonce"`
	R                string  `json:"r"`
	S                string  `json:"s"`
	To               *string `json:"to"`
	TransactionIndex string  `json:"transactionIndex"`
	Type             string  `json:"type"`
	V                string  `json:"v"`
	Value            string  `json:"value"`
}

type rpcReceipt struct {
	BlockHash         string   `json:"blockHash"`
	BlockNumber       string   `json:"blockNumber"`
	ContractAddress   *string  `json:"contractAddress"`
	CumulativeGasUsed string   `json:"cumulativeGasUsed"`
	EffectiveGasPrice string   `json:"effectiveGasPrice"`
	From              *string  `json:"from"`
	GasUsed           string   `json:"gasUsed"`
	Logs              []RPCLog `json:"logs"`
	LogsBloom         string   `json:"logsBloom"`
	Status            string   `json:"status"`
	To                *string  `json:"to"`
	TransactionHash   string   `json:"transactionHash"`
	TransactionIndex  string   `json:"transactionIndex"`
	Type              string   `json:"type"`
}

type rpcBlock struct {
	Difficulty       string      `json:"difficulty"`
	ExtraData        string      `json:"extraData"`
	GasLimit         string      `json:"gasLimit"`
	GasUsed          string      `json:"gasUsed"`
	Hash             string      `json:"hash"`
	LogsBloom        string      `json:"logsBloom"`
	Miner            string      `json:"miner"`
	Nonce            string      `json:"nonce"`
	Number           string      `json:"number"`
	ParentHash       string      `json:"parentHash"`
	ReceiptsRoot     string      `json:"receiptsRoot"`
	Sha3Uncles       string      `json:"sha3Uncles"`
	Size             string      `json:"size"`
	StateRoot        string      `json:"stateRoot"`
	Timestamp        string      `json:"timestamp"`
	TotalDifficulty  string      `json:"totalDifficulty"`
	Transactions     interface{} `json:"transactions"`
	TransactionsRoot string      `json:"transactionsRoot"`
	Uncles           []string    `json:"uncles"`
}

func parseSignatureRSV(tx *corepb.Transaction) (v, r, s string) {
	if tx == nil || len(tx.Signature) == 0 || len(tx.Signature[0]) < 65 {
		return "0x00", zeroHashHex, zeroHashHex
	}
	sig := tx.Signature[0]
	r = hexBytes32(sig[0:32])
	s = hexBytes32(sig[32:64])
	vByte := sig[64]
	if vByte < 27 {
		vByte += 27
	}
	v = hexUint64(uint64(vByte))
	return v, r, s
}

func blockEnergyFee(backend Backend, block *types.Block) int64 {
	if backend == nil || block == nil {
		return 0
	}
	price, err := backend.GasPriceAt(block.Timestamp())
	if err != nil {
		// Match java-tron Wallet.getEnergyFee fallback when historical state
		// is unavailable (e.g. blocks indexed without state root/receipts).
		price = backend.GasPrice()
	}
	if price < 0 {
		return 0
	}
	return price
}

// validateTransactionInfoTimestamp checks that when both the receipt and block
// carry positive timestamps, they match. In TRON DPoS, distinct blocks at the
// same height in different slots have distinct timestamps, so this also catches
// A->B->A fork-switch restoration where a receipt was read from B before A was restored.
func validateTransactionInfoTimestamp(block *types.Block, info *corepb.TransactionInfo, ctx string) error {
	if block == nil || info == nil {
		return nil
	}
	if info.BlockTimeStamp > 0 && block.Timestamp() > 0 && info.BlockTimeStamp != block.Timestamp() {
		return fmt.Errorf("%s info timestamp %d does not match block timestamp %d", ctx, info.BlockTimeStamp, block.Timestamp())
	}
	return nil
}

// verifyBlockStillCanonical re-checks after fetching receipt metadata that the
// block is still the canonical block at its height, catching same-height reorgs
// (including replacement blocks carrying identical transaction IDs) and
// fork-switch head rewinds. Only a (nil, nil) response from minimal test stubs
// passes through; explicit errors (including block-not-found after a rewind)
// and hash mismatches are rejected.
func verifyBlockStillCanonical(backend Backend, block *types.Block) error {
	if backend == nil || block == nil {
		return nil
	}
	canon, err := backend.GetBlockByNumber(block.Number())
	if err != nil {
		return err
	}
	if canon != nil && canon.Hash() != block.Hash() {
		return fmt.Errorf("block %s at height %d is not canonical", hexHash(block.Hash()), block.Number())
	}
	return nil
}

// txToRPCWithPrecomputed converts a TRON transaction proto to Ethereum JSON
// using pre-formatted block metadata and Java-compatible gas/gasPrice/v/r/s.
func txToRPCWithPrecomputed(tx *corepb.Transaction, hash common.Hash, blockHashHex, blockNumHex string, index int, energyUsed int64, gasPriceHex string) rpcTransaction {
	from := zeroAddressHex
	toStr := zeroAddressHex
	hasTo := true
	input := "0x"
	value := "0x0"

	if len(tx.GetRawData().GetContract()) > 0 {
		c := tx.RawData.Contract[0]
		switch c.Type {
		case corepb.Transaction_Contract_TriggerSmartContract:
			var msg contractpb.TriggerSmartContract
			if c.Parameter.UnmarshalTo(&msg) == nil {
				from = hex20(msg.OwnerAddress)
				toStr = hex20(msg.ContractAddress)
				input = hexBytes(msg.Data)
				if msg.CallValue != 0 {
					value = hexUint64(uint64(msg.CallValue))
				}
			}
		case corepb.Transaction_Contract_CreateSmartContract:
			var msg contractpb.CreateSmartContract
			if c.Parameter.UnmarshalTo(&msg) == nil {
				from = hex20(msg.OwnerAddress)
				hasTo = false
				if msg.NewContract != nil {
					input = hexBytes(msg.NewContract.Bytecode)
				}
			}
		case corepb.Transaction_Contract_TransferContract:
			var msg contractpb.TransferContract
			if c.Parameter.UnmarshalTo(&msg) == nil {
				from = hex20(msg.OwnerAddress)
				toStr = hex20(msg.ToAddress)
				if msg.Amount != 0 {
					value = hexUint64(uint64(msg.Amount))
				}
			}
		}
	}

	if energyUsed < 0 {
		energyUsed = 0
	}
	v, r, s := parseSignatureRSV(tx)

	out := rpcTransaction{
		Hash:             hexHash(hash),
		BlockHash:        blockHashHex,
		BlockNumber:      blockNumHex,
		TransactionIndex: hexUint64(uint64(index)),
		From:             from,
		Value:            value,
		Gas:              hexUint64(uint64(energyUsed)),
		GasPrice:         gasPriceHex,
		Input:            input,
		Nonce:            "0x0",
		Type:             "0x0",
		V:                v,
		R:                r,
		S:                s,
	}
	if hasTo {
		out.To = &toStr
	}
	return out
}

// txToRPC converts a raw TRON transaction proto to Ethereum-format JSON.
func txToRPC(tx *corepb.Transaction, hash common.Hash, block *types.Block, index int, energyUsed int64, gasPrice int64) *rpcTransaction {
	if gasPrice < 0 {
		gasPrice = 0
	}
	out := txToRPCWithPrecomputed(tx, hash, hexHash(block.Hash()), hexUint64(block.Number()), index, energyUsed, hexUint64(uint64(gasPrice)))
	return &out
}

func txToRPCWithBackend(backend Backend, tx *corepb.Transaction, hash common.Hash, block *types.Block, index int) (*rpcTransaction, error) {
	var energyUsed int64
	if backend != nil && block != nil && block.Number() > 0 {
		info, err := backend.GetTransactionInfo(hash)
		if err != nil {
			return nil, err
		}
		if info != nil {
			ctx := fmt.Sprintf("transaction %s", rpcHashHex(hash))
			if err := validateTransactionInfoBlockNumber(block.Number(), info, ctx); err != nil {
				return nil, err
			}
			if err := validateTransactionInfoID(hash, info, ctx); err != nil {
				return nil, err
			}
			if err := validateTransactionInfoTimestamp(block, info, ctx); err != nil {
				return nil, err
			}
			if info.Receipt != nil && info.Receipt.EnergyUsageTotal > 0 {
				energyUsed = info.Receipt.EnergyUsageTotal
			}
		}
		if err := verifyBlockStillCanonical(backend, block); err != nil {
			return nil, err
		}
	}
	price := blockEnergyFee(backend, block)
	return txToRPC(tx, hash, block, index, energyUsed, price), nil
}

func transactionByBlockIndexWithBackend(backend Backend, block *types.Block, index uint64) (interface{}, error) {
	if block == nil {
		return nil, nil
	}
	txs := block.Transactions()
	if index >= uint64(len(txs)) {
		return nil, nil
	}
	tx := txs[index]
	return txToRPCWithBackend(backend, tx.Proto(), tx.Hash(), block, int(index))
}

func blockReceiptsToRPC(backend Backend, block *types.Block) (interface{}, error) {
	if block == nil || block.Number() == 0 {
		return nil, nil
	}
	txs := block.Transactions()
	if len(txs) == 0 {
		return []rpcReceipt{}, nil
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
	blockHashHex := hexHash(block.Hash())
	blockNumHex := hexUint64(block.Number())
	blockTsHex := hexUint64(blockTimestampSeconds(block))
	priceHex := hexUint64(uint64(price))

	out := make([]rpcReceipt, 0, len(txs))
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
		out = append(out, receiptToRPCWithPrecomputed(hash, tx, infos[i], blockHashHex, blockNumHex, blockTsHex, i, progress, priceHex))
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
	return hexHash(hash)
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

func blockTimestampSeconds(b *types.Block) uint64 {
	if b == nil {
		return 0
	}
	ts := b.Timestamp()
	if ts <= 0 {
		return 0
	}
	return uint64(ts / 1000)
}

func receiptToRPCWithPrecomputed(hash common.Hash, tx *types.Transaction, info *corepb.TransactionInfo, blockHashHex, blockNumHex, blockTsHex string, index int, progress receiptProgress, priceHex string) rpcReceipt {
	owner, _, _ := tx.ContractOwnerAddress()
	to := receiptRecipient(tx)
	var contractAddress *string
	if tx.ContractType() == corepb.Transaction_Contract_CreateSmartContract {
		contractAddress = receiptAddressPtr(info.GetContractAddress())
	}
	status := "0x1"
	if info.Result == corepb.TransactionInfo_FAILED {
		status = "0x0"
	}

	energyUsed := int64(0)
	if info.Receipt != nil {
		energyUsed = info.Receipt.EnergyUsageTotal
	}

	txHashHex := hexHash(hash)
	txIdxHex := hexUint64(uint64(index))

	logs := emptyRPCLogs
	if len(info.Log) > 0 {
		logs = make([]RPCLog, len(info.Log))
		for li, l := range info.Log {
			topics := emptyStringSlice
			if len(l.Topics) > 0 {
				topics = make([]string, len(l.Topics))
				for ti, t := range l.Topics {
					topics[ti] = hexTopic32(t)
				}
			}
			logs[li] = RPCLog{
				Address:          hex20(l.Address),
				Topics:           topics,
				Data:             hexBytes(l.Data),
				BlockNumber:      blockNumHex,
				BlockTimestamp:   blockTsHex,
				TransactionHash:  txHashHex,
				TransactionIndex: txIdxHex,
				BlockHash:        blockHashHex,
				LogIndex:         hexUint64(progress.logIndex + uint64(li)),
				Removed:          false,
			}
		}
	}

	return rpcReceipt{
		TransactionHash:   txHashHex,
		TransactionIndex:  txIdxHex,
		BlockHash:         blockHashHex,
		BlockNumber:       blockNumHex,
		From:              receiptAddressPtr(owner),
		To:                receiptAddressPtr(to),
		CumulativeGasUsed: hexUint64(progress.energy + uint64(energyUsed)),
		EffectiveGasPrice: priceHex,
		GasUsed:           hexUint64(uint64(energyUsed)),
		ContractAddress:   contractAddress,
		Logs:              logs,
		LogsBloom:         zeroBloomHex,
		Status:            status,
		Type:              "0x0",
	}
}

// receiptToRPC converts TRON tx + info to an Ethereum receipt JSON object.
func receiptToRPC(hash common.Hash, tx *types.Transaction, info *corepb.TransactionInfo, block *types.Block, index int, progress receiptProgress, price int64) *rpcReceipt {
	out := receiptToRPCWithPrecomputed(
		hash,
		tx,
		info,
		hexHash(block.Hash()),
		hexUint64(block.Number()),
		hexUint64(blockTimestampSeconds(block)),
		index,
		progress,
		hexUint64(uint64(price)),
	)
	return &out
}

func blockToRPCWithBackend(backend Backend, b *types.Block, fullTx bool) (*rpcBlock, error) {
	var (
		infos    []*corepb.TransactionInfo
		gasPrice int64
	)
	txs := b.Transactions()
	if backend != nil && b != nil && len(txs) > 0 {
		if b.Number() > 0 {
			fetched, err := backend.GetTransactionInfoByBlockNum(b.Number())
			if err != nil {
				return nil, err
			}
			if fetched != nil {
				if len(fetched) != len(txs) {
					return nil, fmt.Errorf("transaction info count %d does not match block transaction count %d for block %d", len(fetched), len(txs), b.Number())
				}
				for i, tx := range txs {
					if tx == nil {
						return nil, fmt.Errorf("block %d transaction %d is nil", b.Number(), i)
					}
					if fetched[i] == nil {
						return nil, fmt.Errorf("block %d transaction info %d is nil", b.Number(), i)
					}
					ctx := fmt.Sprintf("block %d transaction %d", b.Number(), i)
					if err := validateTransactionInfoBlockNumber(b.Number(), fetched[i], ctx); err != nil {
						return nil, err
					}
					if err := validateTransactionInfoID(tx.Hash(), fetched[i], ctx); err != nil {
						return nil, err
					}
					if err := validateTransactionInfoTimestamp(b, fetched[i], ctx); err != nil {
						return nil, err
					}
				}
				infos = fetched
			}
			if err := verifyBlockStillCanonical(backend, b); err != nil {
				return nil, err
			}
		}
		if fullTx {
			gasPrice = blockEnergyFee(backend, b)
		}
	}
	return blockToRPCWithInfo(b, fullTx, infos, gasPrice), nil
}

// blockToRPC converts a types.Block to the Ethereum JSON block object without
// querying backend receipts (used by WebSocket newHeads notifications).
func blockToRPC(b *types.Block, fullTx bool) *rpcBlock {
	return blockToRPCWithInfo(b, fullTx, nil, 0)
}

func blockToRPCWithInfo(b *types.Block, fullTx bool, infos []*corepb.TransactionInfo, gasPrice int64) *rpcBlock {
	txs := b.Transactions()
	blockHashHex := hexHash(b.Hash())
	blockNumHex := hexUint64(b.Number())
	if gasPrice < 0 {
		gasPrice = 0
	}

	var (
		gasLimitInBlock int64
		gasUsedInBlock  uint64
		transactions    interface{}
	)
	if fullTx {
		gasPriceHex := hexUint64(uint64(gasPrice))
		list := make([]rpcTransaction, len(txs))
		for i, tx := range txs {
			txPB := tx.Proto()
			gasLimitInBlock += txPB.GetRawData().GetFeeLimit()
			var energyUsed int64
			if i < len(infos) && infos[i] != nil && infos[i].Receipt != nil && infos[i].Receipt.EnergyUsageTotal > 0 {
				energyUsed = infos[i].Receipt.EnergyUsageTotal
				gasUsedInBlock += uint64(energyUsed)
			}
			list[i] = txToRPCWithPrecomputed(txPB, tx.Hash(), blockHashHex, blockNumHex, i, energyUsed, gasPriceHex)
		}
		transactions = list
	} else {
		hashes := make([]string, len(txs))
		for i, tx := range txs {
			gasLimitInBlock += tx.Proto().GetRawData().GetFeeLimit()
			if i < len(infos) && infos[i] != nil && infos[i].Receipt != nil && infos[i].Receipt.EnergyUsageTotal > 0 {
				gasUsedInBlock += uint64(infos[i].Receipt.EnergyUsageTotal)
			}
			hashes[i] = hexHash(tx.Hash())
		}
		transactions = hashes
	}

	miner := zeroAddressHex
	if b.Number() != 0 {
		witnessAddr := b.WitnessAddress()
		miner = hex20(witnessAddr[:])
	}

	var sizeBytes uint64
	if pb := b.Proto(); pb != nil {
		sizeBytes = uint64(proto.Size(pb))
	}

	return &rpcBlock{
		Hash:             blockHashHex,
		ParentHash:       hexHash(b.ParentHash()),
		Number:           blockNumHex,
		Timestamp:        hexUint64(blockTimestampSeconds(b)),
		Miner:            miner,
		Difficulty:       "0x0",
		TotalDifficulty:  "0x0",
		ExtraData:        "0x",
		Size:             hexUint64(sizeBytes),
		GasLimit:         hexUint64(uint64(gasLimitInBlock)),
		GasUsed:          hexUint64(gasUsedInBlock),
		Nonce:            "0x0000000000000000",
		Sha3Uncles:       "0x1dcc4de8dec75d7aab85b567b6ccd41ad312451b948a7413f0a142fd40d49347",
		LogsBloom:        zeroBloomHex,
		TransactionsRoot: hexHash(b.TransactionMerkleRoot()),
		StateRoot:        hexHash(b.AccountStateRoot()),
		ReceiptsRoot:     zeroHashHex,
		Uncles:           emptyStringSlice,
		Transactions:     transactions,
	}
}
