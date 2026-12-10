package jsonrpc

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

const callDataConflictErrMsg = `both "data" and "input" are set and not equal. Please use "input" to pass transaction call data`

type invalidRequestError struct {
	message string
}

func (e *invalidRequestError) Error() string  { return e.message }
func (e *invalidRequestError) ErrorCode() int { return codeInvalidRequest }

type internalRPCError struct {
	message string
}

func (e *internalRPCError) Error() string  { return e.message }
func (e *internalRPCError) ErrorCode() int { return codeInternal }

// BuildArguments mirrors java-tron's org.tron.core.services.jsonrpc.types.BuildArguments
// for the top-level JSON-RPC buildTransaction method.
type BuildArguments struct {
	From                       string  `json:"from"`
	To                         string  `json:"to"`
	Gas                        string  `json:"gas"`
	GasPrice                   string  `json:"gasPrice"`
	Value                      string  `json:"value"`
	Data                       *string `json:"data"`
	Input                      *string `json:"input"`
	Nonce                      string  `json:"nonce"`
	TokenID                    int64   `json:"tokenId"`
	TokenValue                 int64   `json:"tokenValue"`
	ABI                        string  `json:"abi"`
	ConsumeUserResourcePercent int64   `json:"consumeUserResourcePercent"`
	OriginEnergyLimit          int64   `json:"originEnergyLimit"`
	Name                       string  `json:"name"`
	PermissionID               int32   `json:"permissionId"`
	ExtraData                  string  `json:"extraData"`
	Visible                    bool    `json:"visible"`
}

// TransactionJson mirrors java-tron's TronJsonRpc.TransactionJson response wrapper.
type TransactionJson struct {
	Transaction map[string]any `json:"transaction"`
}

// TronTopLevelAPI exposes un-namespaced TRON JSON-RPC methods such as buildTransaction.
type TronTopLevelAPI struct {
	backend Backend
}

// NewTronTopLevelAPI constructs the top-level TRON JSON-RPC service.
func NewTronTopLevelAPI(backend Backend) *TronTopLevelAPI {
	return &TronTopLevelAPI{backend: backend}
}

func asMiningInfoBackend(backend Backend) MiningInfoBackend {
	mi, _ := backend.(MiningInfoBackend)
	return mi
}

type protocolVersionBackend interface {
	HeadProtocolVersion() int32
}

func asProtocolVersionBackend(backend Backend) protocolVersionBackend {
	pv, _ := backend.(protocolVersionBackend)
	return pv
}

// BuildTransaction serves the top-level JSON-RPC method "buildTransaction"
// introduced in java-tron 4.7.7. It constructs an unsigned TRON transaction
// (CreateSmartContract, TriggerSmartContract, TransferAssetContract, or
// TransferContract) from Ethereum-style call parameters.
func (api *TronTopLevelAPI) BuildTransaction(args *BuildArguments) (*TransactionJson, error) {
	if args == nil {
		return nil, &invalidParamsError{message: "invalid params"}
	}
	builder, ok := api.backend.(BuildTransactionBackend)
	if !ok {
		return nil, &internalRPCError{message: "buildTransaction not supported by backend"}
	}

	if strings.TrimSpace(args.From) == "" {
		return nil, &invalidRequestError{message: "invalid json request"}
	}
	fromAddr, err := parseCompatibleAddress(args.From)
	if err != nil {
		return nil, &invalidRequestError{message: "invalid json request"}
	}

	resolvedData, hasData, err := args.resolveDataBytes()
	if err != nil {
		return nil, err
	}

	contractType, toAddr, err := args.resolveContractType(builder, hasData)
	if err != nil {
		return nil, err
	}

	switch contractType {
	case corepb.Transaction_Contract_CreateSmartContract:
		return api.buildCreateSmartContract(builder, fromAddr, resolvedData, args)
	case corepb.Transaction_Contract_TriggerSmartContract:
		return api.buildTriggerSmartContract(builder, fromAddr, toAddr, resolvedData, args)
	case corepb.Transaction_Contract_TransferAssetContract:
		return api.buildTransferAsset(builder, fromAddr, toAddr, args)
	case corepb.Transaction_Contract_TransferContract:
		return api.buildTransfer(builder, fromAddr, toAddr, args)
	default:
		return nil, &invalidRequestError{message: "invalid json request"}
	}
}

func (a *BuildArguments) resolveDataBytes() ([]byte, bool, error) {
	var (
		inputBytes []byte
		hasInput   bool
		dataBytes  []byte
		hasData    bool
	)
	if a.Input != nil {
		hasInput = true
		if *a.Input != "" {
			hexStr, prefixed := strings.CutPrefix(*a.Input, "0x")
			if !prefixed || len(hexStr)%2 != 0 {
				return nil, false, &invalidParamsError{message: `invalid hex string for "input"`}
			}
			dec, err := hex.DecodeString(hexStr)
			if err != nil {
				return nil, false, &invalidParamsError{message: `invalid hex string for "input"`}
			}
			inputBytes = dec
		}
	}
	if a.Data != nil {
		hasData = true
		if *a.Data != "" {
			hexStr := strings.TrimPrefix(*a.Data, "0x")
			if len(hexStr)%2 != 0 {
				hexStr = "0" + hexStr
			}
			dec, err := hex.DecodeString(hexStr)
			if err != nil {
				return nil, false, &invalidParamsError{message: `invalid hex string for "data"`}
			}
			dataBytes = dec
		}
	}
	if hasInput && hasData && !bytes.Equal(inputBytes, dataBytes) {
		return nil, false, &invalidParamsError{message: callDataConflictErrMsg}
	}
	if hasInput {
		return inputBytes, len(inputBytes) > 0, nil
	}
	if hasData {
		return dataBytes, len(dataBytes) > 0, nil
	}
	return nil, false, nil
}

func (a *BuildArguments) resolveContractType(builder BuildTransactionBackend, hasData bool) (corepb.Transaction_Contract_ContractType, common.Address, error) {
	if strings.TrimSpace(a.To) == "" {
		if !hasData {
			return 0, common.Address{}, &invalidRequestError{message: "invalid json request"}
		}
		return corepb.Transaction_Contract_CreateSmartContract, common.Address{}, nil
	}

	toAddr, err := parseCompatibleAddress(a.To)
	if err != nil {
		return 0, common.Address{}, err
	}
	if sc, err := builder.GetContract(toAddr); err == nil && sc != nil {
		return corepb.Transaction_Contract_TriggerSmartContract, toAddr, nil
	}

	if a.TokenID > 0 && a.TokenValue > 0 && isZeroOrEmptyQuantity(a.Value) {
		return corepb.Transaction_Contract_TransferAssetContract, toAddr, nil
	}
	if strings.TrimSpace(a.Value) != "" {
		return corepb.Transaction_Contract_TransferContract, toAddr, nil
	}
	return 0, common.Address{}, &invalidRequestError{message: "invalid json request"}
}

func isZeroOrEmptyQuantity(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" || s == "0" || s == "0x" || s == "0x0" {
		return true
	}
	v, err := parseBuildQuantity(s)
	return err == nil && v == 0
}

func parseBuildQuantity(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" || s == "0x" {
		return 0, nil
	}
	if strings.HasPrefix(s, "0x") || strings.HasPrefix(s, "0X") {
		v, err := strconv.ParseInt(s[2:], 16, 64)
		if err != nil || v < 0 {
			return 0, &invalidParamsError{message: fmt.Sprintf("invalid quantity: %s", s)}
		}
		return v, nil
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v < 0 {
		return 0, &invalidParamsError{message: fmt.Sprintf("invalid quantity: %s", s)}
	}
	return v, nil
}

func calcBuildFeeLimit(gas, energyFee int64) (int64, error) {
	if gas == 0 || energyFee == 0 {
		return 0, nil
	}
	if gas < 0 || energyFee < 0 {
		return 0, &invalidParamsError{message: "invalid gas: fee limit overflow"}
	}
	if gas > math.MaxInt64/energyFee {
		return 0, &invalidParamsError{message: "invalid gas: fee limit overflow"}
	}
	return gas * energyFee, nil
}

func (api *TronTopLevelAPI) buildCreateSmartContract(builder BuildTransactionBackend, owner common.Address, bytecode []byte, args *BuildArguments) (*TransactionJson, error) {
	val, err := parseBuildQuantity(args.Value)
	if err != nil {
		return nil, err
	}
	gas, err := parseBuildQuantity(args.Gas)
	if err != nil {
		return nil, err
	}
	feeLimit, err := calcBuildFeeLimit(gas, api.backend.GasPrice())
	if err != nil {
		return nil, err
	}

	abiMsg := &contractpb.SmartContract_ABI{}
	if strings.TrimSpace(args.ABI) != "" {
		abiMsg, err = parseContractABIJSON(args.ABI)
		if err != nil {
			return nil, &invalidParamsError{message: "invalid abi"}
		}
	}
	if args.Name != "" && !utf8.ValidString(args.Name) {
		return nil, &invalidParamsError{message: "invalid name"}
	}

	csc := &contractpb.CreateSmartContract{
		OwnerAddress:   owner[:],
		CallTokenValue: args.TokenValue,
		TokenId:        args.TokenID,
		NewContract: &contractpb.SmartContract{
			OriginAddress:              owner[:],
			Abi:                        abiMsg,
			Bytecode:                   bytecode,
			CallValue:                  val,
			ConsumeUserResourcePercent: args.ConsumeUserResourcePercent,
			OriginEnergyLimit:          args.OriginEnergyLimit,
			Name:                       args.Name,
		},
	}

	tx, err := builder.BuildContractTransaction(corepb.Transaction_Contract_CreateSmartContract, csc, feeLimit)
	if err != nil {
		return nil, &internalRPCError{message: err.Error()}
	}
	applyBuildTxPermissionID(tx, args.PermissionID)
	// java-tron buildCreateSmartContractTransaction calls Util.printCreateTransaction(tx, false)
	return &TransactionJson{Transaction: tronapi.MarshalTransactionMap(tx, false)}, nil
}

func (api *TronTopLevelAPI) buildTriggerSmartContract(builder BuildTransactionBackend, owner, contractAddr common.Address, callData []byte, args *BuildArguments) (*TransactionJson, error) {
	val, err := parseBuildQuantity(args.Value)
	if err != nil {
		return nil, err
	}
	gas, err := parseBuildQuantity(args.Gas)
	if err != nil {
		return nil, err
	}
	feeLimit, err := calcBuildFeeLimit(gas, api.backend.GasPrice())
	if err != nil {
		return nil, err
	}

	tsc := &contractpb.TriggerSmartContract{
		OwnerAddress:    owner[:],
		ContractAddress: contractAddr[:],
		Data:            callData,
		CallValue:       val,
		CallTokenValue:  args.TokenValue,
		TokenId:         args.TokenID,
	}

	tx, err := builder.BuildContractTransaction(corepb.Transaction_Contract_TriggerSmartContract, tsc, feeLimit)
	if err != nil {
		return nil, &internalRPCError{message: err.Error()}
	}
	applyBuildTxPermissionID(tx, args.PermissionID)
	return &TransactionJson{Transaction: tronapi.MarshalTransactionMap(tx, args.Visible)}, nil
}

func (api *TronTopLevelAPI) buildTransfer(builder BuildTransactionBackend, owner, to common.Address, args *BuildArguments) (*TransactionJson, error) {
	amount, err := parseBuildQuantity(args.Value)
	if err != nil {
		return nil, err
	}
	tc := &contractpb.TransferContract{
		OwnerAddress: owner[:],
		ToAddress:    to[:],
		Amount:       amount,
	}
	tx, err := builder.BuildContractTransaction(corepb.Transaction_Contract_TransferContract, tc, 0)
	if err != nil {
		return nil, &internalRPCError{message: err.Error()}
	}
	applyBuildTxPermissionID(tx, args.PermissionID)
	if err := applyBuildTxExtraData(tx, args.ExtraData, args.Visible); err != nil {
		return nil, err
	}
	return &TransactionJson{Transaction: tronapi.MarshalTransactionMap(tx, args.Visible)}, nil
}

func (api *TronTopLevelAPI) buildTransferAsset(builder BuildTransactionBackend, owner, to common.Address, args *BuildArguments) (*TransactionJson, error) {
	tac := &contractpb.TransferAssetContract{
		OwnerAddress: owner[:],
		ToAddress:    to[:],
		AssetName:    []byte(strconv.FormatInt(args.TokenID, 10)),
		Amount:       args.TokenValue,
	}
	tx, err := builder.BuildContractTransaction(corepb.Transaction_Contract_TransferAssetContract, tac, 0)
	if err != nil {
		return nil, &internalRPCError{message: err.Error()}
	}
	applyBuildTxPermissionID(tx, args.PermissionID)
	if err := applyBuildTxExtraData(tx, args.ExtraData, args.Visible); err != nil {
		return nil, err
	}
	return &TransactionJson{Transaction: tronapi.MarshalTransactionMap(tx, args.Visible)}, nil
}

func applyBuildTxPermissionID(tx *corepb.Transaction, permID int32) {
	if tx == nil || tx.RawData == nil || len(tx.RawData.Contract) == 0 || permID <= 0 {
		return
	}
	tx.RawData.Contract[0].PermissionId = permID
}

func applyBuildTxExtraData(tx *corepb.Transaction, extraData string, visible bool) error {
	if tx == nil || tx.RawData == nil || extraData == "" {
		return nil
	}
	if visible {
		tx.RawData.Data = []byte(extraData)
		return nil
	}
	hexStr := strings.TrimPrefix(extraData, "0x")
	if len(hexStr)%2 != 0 {
		hexStr = "0" + hexStr
	}
	decoded, err := hex.DecodeString(hexStr)
	if err != nil {
		return &invalidParamsError{message: "invalid extraData"}
	}
	tx.RawData.Data = decoded
	return nil
}

func parseContractABIJSON(raw string) (*contractpb.SmartContract_ABI, error) {
	type abiParam struct {
		Indexed bool   `json:"indexed"`
		Name    string `json:"name"`
		Type    string `json:"type"`
	}
	type abiEntry struct {
		Anonymous       bool       `json:"anonymous"`
		Constant        bool       `json:"constant"`
		Name            string     `json:"name"`
		Inputs          []abiParam `json:"inputs"`
		Outputs         []abiParam `json:"outputs"`
		Type            string     `json:"type"`
		Payable         bool       `json:"payable"`
		StateMutability string     `json:"stateMutability"`
	}

	var entries []abiEntry
	if err := json.Unmarshal([]byte(raw), &entries); err != nil {
		return nil, err
	}

	pbEntries := make([]*contractpb.SmartContract_ABI_Entry, 0, len(entries))
	for _, e := range entries {
		pe := &contractpb.SmartContract_ABI_Entry{
			Anonymous:       e.Anonymous,
			Constant:        e.Constant,
			Name:            e.Name,
			Payable:         e.Payable,
			Type:            parseABIEntryType(e.Type),
			StateMutability: parseABIStateMutability(e.StateMutability),
		}
		for _, in := range e.Inputs {
			pe.Inputs = append(pe.Inputs, &contractpb.SmartContract_ABI_Entry_Param{
				Indexed: in.Indexed,
				Name:    in.Name,
				Type:    in.Type,
			})
		}
		for _, out := range e.Outputs {
			pe.Outputs = append(pe.Outputs, &contractpb.SmartContract_ABI_Entry_Param{
				Indexed: out.Indexed,
				Name:    out.Name,
				Type:    out.Type,
			})
		}
		pbEntries = append(pbEntries, pe)
	}
	return &contractpb.SmartContract_ABI{Entrys: pbEntries}, nil
}

func parseABIEntryType(s string) contractpb.SmartContract_ABI_Entry_EntryType {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "constructor":
		return contractpb.SmartContract_ABI_Entry_Constructor
	case "function":
		return contractpb.SmartContract_ABI_Entry_Function
	case "event":
		return contractpb.SmartContract_ABI_Entry_Event
	case "fallback":
		return contractpb.SmartContract_ABI_Entry_Fallback
	case "receive":
		return contractpb.SmartContract_ABI_Entry_Receive
	case "error":
		return contractpb.SmartContract_ABI_Entry_Error
	default:
		return contractpb.SmartContract_ABI_Entry_UnknownEntryType
	}
}

func parseABIStateMutability(s string) contractpb.SmartContract_ABI_Entry_StateMutabilityType {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "pure":
		return contractpb.SmartContract_ABI_Entry_Pure
	case "view":
		return contractpb.SmartContract_ABI_Entry_View
	case "nonpayable":
		return contractpb.SmartContract_ABI_Entry_Nonpayable
	case "payable":
		return contractpb.SmartContract_ABI_Entry_Payable
	default:
		return contractpb.SmartContract_ABI_Entry_UnknownMutabilityType
	}
}
