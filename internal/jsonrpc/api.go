package jsonrpc

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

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

func errResp(id json.RawMessage, code int, msg string) rpcResponse {
	if id == nil {
		id = json.RawMessage("null")
	}
	return rpcResponse{JSONRPC: "2.0", Error: &rpcError{Code: code, Message: msg}, ID: id}
}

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

// parseBlockTag converts a block tag ("latest", "earliest",
// "finalized", hex "0x...", or decimal) into a typed kind + numeric value
// without overloading ^uint64(0) as a sentinel.
func parseBlockTag(s string) (uint64, blockTagKind, error) {
	if strings.EqualFold(s, "pending") || strings.EqualFold(s, "safe") {
		return 0, blockTagNumber, &invalidParamsError{message: "TAG " + strings.ToLower(s) + " not supported"}
	}
	if strings.EqualFold(s, "latest") {
		return 0, blockTagLatest, nil
	}
	if strings.EqualFold(s, "earliest") {
		return 0, blockTagNumber, nil
	}
	if strings.EqualFold(s, "finalized") {
		return 0, blockTagFinalized, nil
	}
	if len(s) > 20 {
		return 0, blockTagNumber, &invalidParamsError{message: "invalid block number"}
	}
	digits, hexNumber := strings.CutPrefix(s, "0x")
	base := 10
	if hexNumber {
		base = 16
	}
	n, err := strconv.ParseUint(digits, base, 63)
	if err != nil {
		return 0, blockTagNumber, &invalidParamsError{message: "invalid block number"}
	}
	return n, blockTagNumber, nil
}

type strictSolidifiedBackend interface {
	SolidifiedBlockNumStrict() (uint64, error)
}

func asStrictSolidifiedBackend(backend Backend) strictSolidifiedBackend {
	sb, _ := backend.(strictSolidifiedBackend)
	return sb
}

type reorgEpochBackend interface {
	ReorgEpoch() uint64
}

func asReorgEpochBackend(backend Backend) reorgEpochBackend {
	rb, _ := backend.(reorgEpochBackend)
	return rb
}

func solidifiedBlockNumStrict(backend Backend) (uint64, error) {
	if backend == nil {
		return 0, &invalidParamsError{message: "backend unavailable"}
	}
	if sb, ok := backend.(strictSolidifiedBackend); ok {
		num, err := sb.SolidifiedBlockNumStrict()
		if err != nil {
			return 0, &internalRPCError{message: err.Error()}
		}
		return num, nil
	}
	return backend.SolidifiedBlockNum(), nil
}

func wrapBlockTagError(prefix string, err error) error {
	if strings.HasPrefix(err.Error(), "TAG ") {
		return err
	}
	var intErr *internalRPCError
	if errors.As(err, &intErr) {
		return intErr
	}
	return &invalidParamsError{message: fmt.Sprintf("%s%v", prefix, err)}
}

func resolveBlockTagStrict(tag string, latestBlockNum func() uint64, solidifiedBlockNum func() (uint64, error)) (uint64, bool, error) {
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
		solid, err := solidifiedBlockNum()
		if err != nil {
			return 0, false, err
		}
		return solid, false, nil
	default:
		return num, false, nil
	}
}

// resolveBlockTagForBackend resolves a block tag string using SolidifiedBlockNumStrict
// for "finalized" when supported so DB/storage errors fail closed instead of
// silently serving Genesis block #0.
func resolveBlockTagForBackend(tag string, backend Backend) (uint64, bool, error) {
	if backend == nil {
		return resolveBlockTagStrict(tag, nil, nil)
	}
	return resolveBlockTagStrict(tag, backend.BlockNumber, func() (uint64, error) {
		return solidifiedBlockNumStrict(backend)
	})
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

func parseIndexParam(s string) (uint64, error) {
	body, ok := strings.CutPrefix(s, "0x")
	if !ok || len(body) > 8 {
		return 0, &invalidParamsError{message: "invalid index value"}
	}
	n, err := strconv.ParseUint(body, 16, 31)
	if err != nil {
		return 0, &invalidParamsError{message: "invalid index value"}
	}
	return n, nil
}

func isBlockHashParam(s string) bool {
	return len(strings.TrimPrefix(s, "0x")) == 64
}

func blockByNumberOrHash(backend Backend, blockParam string) (*types.Block, error) {
	if isBlockHashParam(blockParam) {
		hash, err := parseHash32Param(blockParam)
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
	num, _, err := resolveBlockTagForBackend(blockParam, backend)
	if err != nil {
		return nil, wrapBlockTagError("invalid params: ", err)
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

type transactionReceiptLookupBackend interface {
	GetTransactionReceiptData(hash common.Hash) (*corepb.TransactionInfo, *corepb.Transaction, *types.Block, int, []*corepb.TransactionInfo, error)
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
	BaseFeePerGas    string      `json:"baseFeePerGas"`
	MixHash          string      `json:"mixHash"`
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
	if canon != nil && types.CanonicalJavaBlockHash(canon) != types.CanonicalJavaBlockHash(block) {
		return fmt.Errorf("block %s at height %d is not canonical", hexHash(types.CanonicalJavaBlockHash(block)), block.Number())
	}
	return nil
}

// rpcTransactionAmount mirrors java-tron JsonRpcApiUtil.getTransactionAmount
// (JsonRpcApiUtil.java:256-380) across non-Transfer/non-TVM TRON contract types.
func rpcTransactionAmount(backend Backend, c *corepb.Transaction_Contract, info *corepb.TransactionInfo) int64 {
	if c == nil || c.Parameter == nil {
		return 0
	}
	switch c.Type {
	case corepb.Transaction_Contract_UnfreezeAssetContract:
		var msg contractpb.UnfreezeAssetContract
		assets, ok := backend.(AssetIssueByAccountBackend)
		if ok && c.Parameter.UnmarshalTo(&msg) == nil && len(msg.OwnerAddress) == common.AddressLength {
			asset, err := assets.GetAssetIssueByAccount(common.BytesToAddress(msg.OwnerAddress))
			if err == nil {
				// Java sums all frozen supplies for the single issuer asset, regardless of expiry.
				var total int64
				for _, supply := range asset.GetFrozenSupply() {
					total += supply.GetFrozenAmount()
				}
				return total
			}
		}
	case corepb.Transaction_Contract_VoteWitnessContract:
		var msg contractpb.VoteWitnessContract
		if c.Parameter.UnmarshalTo(&msg) == nil {
			var total int64
			for _, v := range msg.Votes {
				if v != nil {
					total += v.VoteCount
				}
			}
			return total
		}
	case corepb.Transaction_Contract_WitnessCreateContract:
		return 9_999_000_000
	case corepb.Transaction_Contract_AssetIssueContract,
		corepb.Transaction_Contract_ExchangeCreateContract:
		return 1_024_000_000
	case corepb.Transaction_Contract_FreezeBalanceContract:
		var msg contractpb.FreezeBalanceContract
		if c.Parameter.UnmarshalTo(&msg) == nil {
			return msg.FrozenBalance
		}
	case corepb.Transaction_Contract_ExchangeInjectContract:
		var msg contractpb.ExchangeInjectContract
		if c.Parameter.UnmarshalTo(&msg) == nil {
			return msg.Quant
		}
	case corepb.Transaction_Contract_ExchangeWithdrawContract:
		var msg contractpb.ExchangeWithdrawContract
		if c.Parameter.UnmarshalTo(&msg) == nil {
			return msg.Quant
		}
	case corepb.Transaction_Contract_ExchangeTransactionContract:
		var msg contractpb.ExchangeTransactionContract
		if c.Parameter.UnmarshalTo(&msg) == nil {
			return msg.Quant
		}
	case corepb.Transaction_Contract_AccountPermissionUpdateContract:
		return 100_000_000
	case corepb.Transaction_Contract_ShieldedTransferContract:
		var msg contractpb.ShieldedTransferContract
		if c.Parameter.UnmarshalTo(&msg) == nil {
			if msg.FromAmount > 0 {
				return msg.FromAmount
			}
			if msg.ToAmount > 0 {
				return msg.ToAmount
			}
		}
	case corepb.Transaction_Contract_UnfreezeBalanceContract,
		corepb.Transaction_Contract_UnfreezeBalanceV2Contract:
		if info != nil {
			return info.GetUnfreezeAmount()
		}
	case corepb.Transaction_Contract_WithdrawBalanceContract:
		if info != nil {
			return info.GetWithdrawAmount()
		}
	case corepb.Transaction_Contract_WithdrawExpireUnfreezeContract:
		if info != nil {
			return info.GetWithdrawExpireAmount()
		}
	case corepb.Transaction_Contract_CancelAllUnfreezeV2Contract:
		if info != nil {
			var sum int64
			for _, v := range info.GetCancelUnfreezeV2Amount() {
				sum += v
			}
			return sum
		}
	}
	return 0
}

// txToRPCWithPrecomputed converts a TRON transaction proto to Ethereum JSON
// using pre-formatted block metadata and Java-compatible gas/gasPrice/v/r/s.
func txToRPCWithPrecomputed(tx *corepb.Transaction, hash common.Hash, blockHashHex, blockNumHex string, index int, energyUsed int64, gasPriceHex string) rpcTransaction {
	return txToRPCWithPrecomputedInfo(tx, hash, blockHashHex, blockNumHex, index, energyUsed, gasPriceHex, nil)
}

func txToRPCWithPrecomputedInfo(tx *corepb.Transaction, hash common.Hash, blockHashHex, blockNumHex string, index int, energyUsed int64, gasPriceHex string, info *corepb.TransactionInfo) rpcTransaction {
	return formatRPCTransaction(nil, tx, hash, blockHashHex, blockNumHex, index, energyUsed, gasPriceHex, info)
}

func formatRPCTransaction(backend Backend, tx *corepb.Transaction, hash common.Hash, blockHashHex, blockNumHex string, index int, energyUsed int64, gasPriceHex string, info *corepb.TransactionInfo) rpcTransaction {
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
		case corepb.Transaction_Contract_TransferAssetContract:
			var msg contractpb.TransferAssetContract
			if c.Parameter.UnmarshalTo(&msg) == nil {
				from = hex20(msg.OwnerAddress)
				toStr = hex20(msg.ToAddress)
				if msg.Amount != 0 {
					value = hexUint64(uint64(msg.Amount))
				}
			}
		default:
			txObj := types.NewTransactionFromPB(tx)
			if ownerBytes, _, err := txObj.ContractOwnerAddress(); err == nil && len(ownerBytes) > 0 {
				from = hex20(ownerBytes)
			}
			if toBytes := receiptRecipient(txObj); len(toBytes) > 0 {
				toStr = hex20(toBytes)
				hasTo = true
			} else {
				hasTo = false
			}
			if amt := rpcTransactionAmount(backend, c, info); amt > 0 {
				value = hexUint64(uint64(amt))
			}
		}
		if blockNumHex == "0x0" {
			from = zeroAddressHex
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
	out := txToRPCWithPrecomputed(tx, hash, hexHash(types.CanonicalJavaBlockHash(block)), hexUint64(block.Number()), index, energyUsed, hexUint64(uint64(gasPrice)))
	return &out
}

func txToRPCWithBackend(backend Backend, tx *corepb.Transaction, hash common.Hash, block *types.Block, index int) (*rpcTransaction, error) {
	var (
		energyUsed int64
		info       *corepb.TransactionInfo
	)
	if backend != nil && block != nil && block.Number() > 0 {
		var err error
		info, err = backend.GetTransactionInfo(hash)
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
	if price < 0 {
		price = 0
	}
	out := formatRPCTransaction(backend, tx, hash, hexHash(types.CanonicalJavaBlockHash(block)), hexUint64(block.Number()), index, energyUsed, hexUint64(uint64(price)), info)
	return &out, nil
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
	return txToRPCWithBackend(backend, tx.Proto(), types.CanonicalJavaTransactionHash(tx), block, int(index))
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
	blockHashHex := hexHash(types.CanonicalJavaBlockHash(block))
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
		hash := types.CanonicalJavaTransactionHash(tx)
		ctx := fmt.Sprintf("block %d transaction %d", block.Number(), i)
		if err := validateTransactionInfoBlockNumber(block.Number(), infos[i], ctx); err != nil {
			return nil, err
		}
		if err := validateTransactionInfoID(hash, infos[i], ctx); err != nil {
			return nil, err
		}
		if err := validateTransactionInfoTimestamp(block, infos[i], ctx); err != nil {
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
			if err := validateTransactionInfoID(types.CanonicalJavaTransactionHash(txs[i]), infos[i], fmt.Sprintf("block %d transaction %d", block.Number(), i)); err != nil {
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
	if types.CanonicalJavaTransactionHash(txs[index]) != hash {
		return fmt.Errorf("transaction lookup for %s points to block %d index %d with hash %s", rpcHashHex(hash), block.Number(), index, rpcHashHex(types.CanonicalJavaTransactionHash(txs[index])))
	}
	if tx == nil {
		return transactionLookupMetadataError(hash, "transaction")
	}
	if tx != txs[index].Proto() {
		cand := types.NewTransactionFromPB(tx)
		if txHash := types.CanonicalJavaTransactionHash(cand); txHash != hash {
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
		hexHash(types.CanonicalJavaBlockHash(block)),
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
					if err := validateTransactionInfoID(types.CanonicalJavaTransactionHash(tx), fetched[i], ctx); err != nil {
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
	return blockToRPCWithInfo(backend, b, fullTx, infos, gasPrice), nil
}

// blockToRPC converts a types.Block to the Ethereum JSON block object without
// querying backend receipts (used by WebSocket newHeads notifications).
func blockToRPC(b *types.Block, fullTx bool) *rpcBlock {
	return blockToRPCWithInfo(nil, b, fullTx, nil, 0)
}

func blockToRPCWithInfo(backend Backend, b *types.Block, fullTx bool, infos []*corepb.TransactionInfo, gasPrice int64) *rpcBlock {
	txs := b.Transactions()
	blockHashHex := hexHash(types.CanonicalJavaBlockHash(b))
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
			var (
				energyUsed int64
				txInfo     *corepb.TransactionInfo
			)
			if i < len(infos) && infos[i] != nil {
				txInfo = infos[i]
				if txInfo.Receipt != nil && txInfo.Receipt.EnergyUsageTotal > 0 {
					energyUsed = txInfo.Receipt.EnergyUsageTotal
					gasUsedInBlock += uint64(energyUsed)
				}
			}
			list[i] = formatRPCTransaction(backend, txPB, types.CanonicalJavaTransactionHash(tx), blockHashHex, blockNumHex, i, energyUsed, gasPriceHex, txInfo)
		}
		transactions = list
	} else {
		hashes := make([]string, len(txs))
		for i, tx := range txs {
			gasLimitInBlock += tx.Proto().GetRawData().GetFeeLimit()
			if i < len(infos) && infos[i] != nil && infos[i].Receipt != nil && infos[i].Receipt.EnergyUsageTotal > 0 {
				gasUsedInBlock += uint64(infos[i].Receipt.EnergyUsageTotal)
			}
			hashes[i] = hexHash(types.CanonicalJavaTransactionHash(tx))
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
		BaseFeePerGas: "0x0", MixHash: zeroHashHex,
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
