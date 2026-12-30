package jsonrpc

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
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
	nameHasUnpairedSurrogate   bool
	abiHasUnpairedSurrogate    bool
}

func (a *BuildArguments) UnmarshalJSON(data []byte) error {
	type alias BuildArguments
	aux := struct {
		*alias
		RawName json.RawMessage `json:"name"`
		RawABI  json.RawMessage `json:"abi"`
	}{alias: (*alias)(a)}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	if raw := bytes.TrimSpace(aux.RawName); len(raw) > 0 && !bytes.Equal(raw, []byte("null")) {
		if err := json.Unmarshal(raw, &a.Name); err != nil {
			return err
		}
		a.nameHasUnpairedSurrogate = jsonStringHasUnpairedSurrogate(raw)
	}
	if raw := bytes.TrimSpace(aux.RawABI); len(raw) > 0 && !bytes.Equal(raw, []byte("null")) {
		if raw[0] == '"' {
			if err := json.Unmarshal(raw, &a.ABI); err != nil {
				return err
			}
			a.abiHasUnpairedSurrogate = jsonStringHasUnpairedSurrogate(raw)
		} else {
			a.ABI = string(raw)
			a.abiHasUnpairedSurrogate = jsonRawContainsUnpairedSurrogate(raw)
		}
	}
	return nil
}

func jsonRawContainsUnpairedSurrogate(raw []byte) bool {
	inString := false
	for i := 0; i < len(raw); i++ {
		if !inString {
			if raw[i] == '"' {
				inString = true
			}
			continue
		}
		if raw[i] == '"' {
			inString = false
			continue
		}
		if raw[i] != '\\' {
			continue
		}
		if i+1 >= len(raw) {
			return false
		}
		if raw[i+1] != 'u' {
			i++
			continue
		}
		if i+6 > len(raw) {
			return false
		}
		code, err := strconv.ParseUint(string(raw[i+2:i+6]), 16, 16)
		if err != nil {
			i += 5
			continue
		}
		switch {
		case code >= 0xD800 && code <= 0xDBFF:
			if i+12 <= len(raw) && raw[i+6] == '\\' && raw[i+7] == 'u' {
				low, lerr := strconv.ParseUint(string(raw[i+8:i+12]), 16, 16)
				if lerr == nil && low >= 0xDC00 && low <= 0xDFFF {
					i += 11
					continue
				}
			}
			return true
		case code >= 0xDC00 && code <= 0xDFFF:
			return true
		}
		i += 5
	}
	return false
}

// jsonStringHasUnpairedSurrogate reports whether a raw JSON string literal
// contains an unpaired UTF-16 surrogate escape (\uD800..\uDFFF) or invalid UTF-8
// bytes, matching java-tron v4.8.3 JsonFormat.hasUnpairedSurrogate (#7102).
func jsonStringHasUnpairedSurrogate(raw []byte) bool {
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return false
	}
	inner := raw[1 : len(raw)-1]
	if !utf8.Valid(inner) {
		return true
	}
	for i := 0; i < len(inner); {
		if inner[i] != '\\' {
			i++
			continue
		}
		if i+1 >= len(inner) {
			return false
		}
		if inner[i+1] != 'u' {
			i += 2
			continue
		}
		if i+6 > len(inner) {
			return false
		}
		v1, err := strconv.ParseUint(string(inner[i+2:i+6]), 16, 16)
		if err != nil {
			i += 2
			continue
		}
		if v1 >= 0xD800 && v1 <= 0xDBFF {
			if i+12 <= len(inner) && inner[i+6] == '\\' && inner[i+7] == 'u' {
				if v2, err2 := strconv.ParseUint(string(inner[i+8:i+12]), 16, 16); err2 == nil && v2 >= 0xDC00 && v2 <= 0xDFFF {
					i += 12
					continue
				}
			}
			return true
		}
		if v1 >= 0xDC00 && v1 <= 0xDFFF {
			return true
		}
		i += 6
	}
	return false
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

type headHashBackend interface {
	CurrentBlockHash() (common.Hash, bool)
}

func asHeadHashBackend(backend Backend) headHashBackend {
	hh, _ := backend.(headHashBackend)
	return hh
}

func asLogsContextBackend(backend Backend) LogsContextBackend {
	lc, _ := backend.(LogsContextBackend)
	return lc
}

// BuildTransaction serves the top-level JSON-RPC method "buildTransaction"
// introduced in java-tron 4.7.7. It constructs an unsigned TRON transaction
// (CreateSmartContract, TriggerSmartContract, TransferAssetContract, or
// TransferContract) from Ethereum-style call parameters.
func (api *TronTopLevelAPI) BuildTransaction(ctx context.Context, args *BuildArguments) (*TransactionJson, error) {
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

	contractType, toAddr, sc, err := args.resolveContractType(builder, hasData)
	if err != nil {
		return nil, err
	}

	switch contractType {
	case corepb.Transaction_Contract_CreateSmartContract:
		return api.buildCreateSmartContract(builder, fromAddr, resolvedData, args)
	case corepb.Transaction_Contract_TriggerSmartContract:
		return api.buildTriggerSmartContract(ctx, builder, sc, fromAddr, toAddr, resolvedData, args)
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
			hexStr := strings.TrimPrefix(strings.TrimPrefix(*a.Data, "0x"), "0X")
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

func (a *BuildArguments) resolveContractType(builder BuildTransactionBackend, hasData bool) (corepb.Transaction_Contract_ContractType, common.Address, *contractpb.SmartContract, error) {
	if a.To == "" || a.To == "0x" {
		if !hasData {
			return 0, common.Address{}, nil, &invalidRequestError{message: "invalid json request"}
		}
		return corepb.Transaction_Contract_CreateSmartContract, common.Address{}, nil, nil
	}

	toAddr, err := parseCompatibleAddress(a.To)
	if err != nil {
		return 0, common.Address{}, nil, err
	}
	sc, err := builder.GetContract(toAddr)
	if err != nil && strings.TrimSpace(err.Error()) != "contract not found" {
		return 0, common.Address{}, nil, buildError(err)
	}
	if sc != nil {
		return corepb.Transaction_Contract_TriggerSmartContract, toAddr, sc, nil
	}

	if a.TokenID > 0 && a.TokenValue > 0 && (a.Value == "" || a.Value == "0x0") {
		return corepb.Transaction_Contract_TransferAssetContract, toAddr, nil, nil
	}
	if a.Value != "" {
		return corepb.Transaction_Contract_TransferContract, toAddr, nil, nil
	}
	return 0, common.Address{}, nil, &invalidRequestError{message: "invalid json request"}
}

func parseBuildQuantity(s string) (int64, error) {
	if s == "" {
		return 0, nil
	}
	body, ok := strings.CutPrefix(s, "0x")
	v, err := strconv.ParseUint(body, 16, 63)
	if !ok || err != nil {
		return 0, &invalidParamsError{message: "invalid param value: invalid hex number"}
	}
	return int64(v), nil
}

func buildError(err error) error {
	var validation *tronapi.ContractValidateError
	if errors.As(err, &validation) {
		return &invalidRequestError{message: validation.Error()}
	}
	return &internalRPCError{message: err.Error()}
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

func validateBuildCommonFields(args *BuildArguments, checkDeployParams bool) error {
	// Match java-tron Util.setTransactionPermissionId (Util.java:558-568):
	// permissionId <= 0 is a no-op, not an error.
	if args.TokenID < 0 || args.TokenValue < 0 {
		return &invalidParamsError{message: "invalid tokenId or tokenValue"}
	}
	if checkDeployParams {
		if args.ConsumeUserResourcePercent < 0 || args.ConsumeUserResourcePercent > 100 {
			return &invalidRequestError{message: "percent must be >= 0 and <= 100"}
		}
		if args.OriginEnergyLimit < 0 {
			return &invalidParamsError{message: "originEnergyLimit must be non-negative"}
		}
	}
	return nil
}

func (api *TronTopLevelAPI) buildCreateSmartContract(builder BuildTransactionBackend, owner common.Address, bytecode []byte, args *BuildArguments) (*TransactionJson, error) {
	if err := validateBuildCommonFields(args, true); err != nil {
		return nil, err
	}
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
	if args.abiHasUnpairedSurrogate {
		return nil, &invalidParamsError{message: "invalid abi"}
	}
	if strings.TrimSpace(args.ABI) != "" {
		abiMsg, err = parseContractABIJSON(args.ABI)
		if err != nil {
			return nil, &invalidParamsError{message: "invalid abi"}
		}
	}
	if args.nameHasUnpairedSurrogate || (args.Name != "" && !utf8.ValidString(args.Name)) {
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
		return nil, buildError(err)
	}
	applyBuildTxPermissionID(tx, args.PermissionID)
	// Match java-tron TronJsonRpcImpl.java:1263-1271: CreateSmartContract
	// applies permissionId only (no extraData) and always calls
	// Util.printCreateTransaction(tx, false).
	return &TransactionJson{Transaction: tronapi.MarshalCreateTransactionMap(tx, false)}, nil
}

func (api *TronTopLevelAPI) buildTriggerSmartContract(ctx context.Context, builder BuildTransactionBackend, sc *contractpb.SmartContract, owner, contractAddr common.Address, callData []byte, args *BuildArguments) (*TransactionJson, error) {
	if err := validateBuildCommonFields(args, false); err != nil {
		return nil, err
	}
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

	// Delay permissionId until after simulation, including when the backend
	// builds and executes a single pinned capsule.
	opts := tronapi.ContractCallOptions{CallValue: val, TokenID: args.TokenID, CallTokenValue: args.TokenValue, FeeLimit: feeLimit}
	var tx *corepb.Transaction
	var result *tronapi.TriggerResult
	if b, ok := builder.(ConstantTriggerBuildBackend); ok {
		tx, result, err = b.BuildTriggerContractTransactionWithOptionsContext(ctx, owner, contractAddr, callData, feeLimit, opts)
	} else {
		tx, err = builder.BuildContractTransaction(corepb.Transaction_Contract_TriggerSmartContract, tsc, feeLimit)
		if b, ok := builder.(ConstantCallEnergyBackend); err == nil && ok && constantSelector(sc.GetAbi(), callData) {
			result, err = b.TriggerConstantContractWithOptionsContext(ctx, owner, contractAddr, callData, opts)
			if err == nil && result == nil {
				return nil, &internalRPCError{message: "missing constant call result"}
			}
		}
	}
	if result != nil {
		if failure := simulationError(result, err); failure != nil {
			return nil, failure
		}
		if tx != nil && len(tx.Ret) == 0 {
			tx.Ret = []*corepb.Transaction_Result{{Ret: corepb.Transaction_Result_SUCESS}}
		}
	} else if err != nil {
		return nil, buildError(err)
	}
	if tx == nil {
		return nil, &internalRPCError{message: "missing trigger transaction"}
	}
	applyBuildTxPermissionID(tx, args.PermissionID)
	// Match java-tron TronJsonRpcImpl.java:1316: TriggerSmartContract applies
	// permissionId only and does NOT set extraData.
	return &TransactionJson{Transaction: tronapi.MarshalQueryTransactionMap(tx, args.Visible)}, nil
}

// constantSelector is used only by backends without the pinned trigger builder.
func constantSelector(abi *contractpb.SmartContract_ABI, data []byte) bool {
	if len(data) < 4 {
		return false
	}
	for _, entry := range abi.GetEntrys() {
		if entry.GetType() != contractpb.SmartContract_ABI_Entry_Function {
			continue
		}
		var inputs []string
		for _, p := range entry.Inputs {
			inputs = append(inputs, p.GetType())
		}
		sig := entry.Name + "(" + strings.Join(inputs, ",") + ")"
		hash := common.Keccak256([]byte(sig))
		if bytes.Equal(hash[:4], data[:4]) {
			return entry.Constant || entry.StateMutability == contractpb.SmartContract_ABI_Entry_View || entry.StateMutability == contractpb.SmartContract_ABI_Entry_Pure
		}
	}
	return false
}

func (api *TronTopLevelAPI) buildTransfer(builder BuildTransactionBackend, owner, to common.Address, args *BuildArguments) (*TransactionJson, error) {
	if err := validateBuildCommonFields(args, false); err != nil {
		return nil, err
	}
	amount, err := parseBuildQuantity(args.Value)
	if err != nil {
		return nil, err
	}
	if amount == 0 {
		return nil, &invalidRequestError{message: "Amount must be greater than 0."}
	}
	tc := &contractpb.TransferContract{
		OwnerAddress: owner[:],
		ToAddress:    to[:],
		Amount:       amount,
	}
	tx, err := builder.BuildContractTransaction(corepb.Transaction_Contract_TransferContract, tc, 0)
	if err != nil {
		return nil, buildError(err)
	}
	applyBuildTxPermissionID(tx, args.PermissionID)
	// Match java-tron TronJsonRpcImpl.java:1346-1347 (createTransactionJson):
	// TransferContract applies both permissionId and extraData.
	if err := applyBuildTxExtraData(tx, args.ExtraData, args.Visible); err != nil {
		return nil, err
	}
	return &TransactionJson{Transaction: tronapi.MarshalCreateTransactionMap(tx, args.Visible)}, nil
}

func (api *TronTopLevelAPI) buildTransferAsset(builder BuildTransactionBackend, owner, to common.Address, args *BuildArguments) (*TransactionJson, error) {
	if err := validateBuildCommonFields(args, false); err != nil {
		return nil, err
	}
	tac := &contractpb.TransferAssetContract{
		OwnerAddress: owner[:],
		ToAddress:    to[:],
		AssetName:    []byte(strconv.FormatInt(args.TokenID, 10)),
		Amount:       args.TokenValue,
	}
	tx, err := builder.BuildContractTransaction(corepb.Transaction_Contract_TransferAssetContract, tac, 0)
	if err != nil {
		return nil, buildError(err)
	}
	applyBuildTxPermissionID(tx, args.PermissionID)
	// Match java-tron TronJsonRpcImpl.java:1346-1347 (createTransactionJson):
	// TransferAssetContract applies both permissionId and extraData.
	if err := applyBuildTxExtraData(tx, args.ExtraData, args.Visible); err != nil {
		return nil, err
	}
	return &TransactionJson{Transaction: tronapi.MarshalCreateTransactionMap(tx, args.Visible)}, nil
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
	trimmed := strings.TrimSpace(raw)
	if strings.HasPrefix(trimmed, "{") {
		var wrapped struct {
			Entrys  []abiEntry `json:"entrys"`
			Entries []abiEntry `json:"entries"`
		}
		if err := json.Unmarshal([]byte(trimmed), &wrapped); err != nil {
			return nil, err
		}
		if len(wrapped.Entrys) > 0 {
			entries = wrapped.Entrys
		} else {
			entries = wrapped.Entries
		}
	} else {
		if err := json.Unmarshal([]byte(trimmed), &entries); err != nil {
			return nil, err
		}
	}

	pbEntries := make([]*contractpb.SmartContract_ABI_Entry, 0, len(entries))
	for _, e := range entries {
		kind, err := parseABIEntryType(e.Type)
		if err != nil {
			return nil, err
		}
		mutability, err := parseABIStateMutability(e.StateMutability)
		if err != nil {
			return nil, err
		}
		pe := &contractpb.SmartContract_ABI_Entry{
			Anonymous:       e.Anonymous,
			Constant:        e.Constant,
			Name:            e.Name,
			Payable:         e.Payable,
			Type:            kind,
			StateMutability: mutability,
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

func parseABIEntryType(s string) (contractpb.SmartContract_ABI_Entry_EntryType, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "constructor":
		return contractpb.SmartContract_ABI_Entry_Constructor, nil
	case "function":
		return contractpb.SmartContract_ABI_Entry_Function, nil
	case "event":
		return contractpb.SmartContract_ABI_Entry_Event, nil
	case "fallback":
		return contractpb.SmartContract_ABI_Entry_Fallback, nil
	case "receive":
		return contractpb.SmartContract_ABI_Entry_Receive, nil
	case "error":
		return contractpb.SmartContract_ABI_Entry_Error, nil
	case "":
		return contractpb.SmartContract_ABI_Entry_UnknownEntryType, nil
	default:
		return 0, &invalidParamsError{message: "invalid abi"}
	}
}

func parseABIStateMutability(s string) (contractpb.SmartContract_ABI_Entry_StateMutabilityType, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "pure":
		return contractpb.SmartContract_ABI_Entry_Pure, nil
	case "view":
		return contractpb.SmartContract_ABI_Entry_View, nil
	case "nonpayable":
		return contractpb.SmartContract_ABI_Entry_Nonpayable, nil
	case "payable":
		return contractpb.SmartContract_ABI_Entry_Payable, nil
	case "":
		return contractpb.SmartContract_ABI_Entry_UnknownMutabilityType, nil
	default:
		return 0, &invalidParamsError{message: "invalid abi"}
	}
}
