package tronapi

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const httpBlockLimitNum = 100

// MemoFeeBackend is optionally implemented by Backend to serve /wallet/getmemofee
// and gRPC GetMemoFee from DynamicProperties.MemoFeeHistory.
type MemoFeeBackend interface {
	GetMemoFeePrices() (string, error)
}

// ── /wallet/getblock, /walletsolidity/getblock, /walletpbft/getblock ─────────

func (api *API) getBlock(w http.ResponseWriter, r *http.Request) {
	api.handleGetBlockAtBound(w, r, nil)
}

func (api *API) getSolidBlock(w http.ResponseWriter, r *http.Request) {
	api.handleGetBlockAtBound(w, r, api.solidBoundNum)
}

func (api *API) getPbftBlock(w http.ResponseWriter, r *http.Request) {
	api.handleGetBlockAtBound(w, r, api.pbftBoundNum)
}

func (api *API) handleGetBlockAtBound(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var (
		idOrNum string
		detail  bool
		visible bool
	)
	if r.Method == http.MethodGet {
		q := r.URL.Query()
		idOrNum = strings.TrimSpace(q.Get("id_or_num"))
		detail = strings.EqualFold(q.Get("detail"), "true")
		visible = strings.EqualFold(q.Get("visible"), "true")
	} else {
		var body struct {
			IDOrNum string `json:"id_or_num"`
			Detail  bool   `json:"detail"`
			Visible bool   `json:"visible"`
		}
		if r.Body != nil {
			raw, _ := io.ReadAll(r.Body)
			if len(strings.TrimSpace(string(raw))) > 0 {
				if err := json.Unmarshal(raw, &body); err != nil {
					writeJSONError(w, http.StatusOK, errors.New("INVALID JSON body"))
					return
				}
			}
		}
		idOrNum = strings.TrimSpace(body.IDOrNum)
		detail = body.Detail
		visible = body.Visible
	}

	var (
		block *types.Block
		err   error
	)

	var bound uint64
	hasBound := boundFn != nil
	if hasBound {
		var ok bool
		bound, ok = resolveBound(w, boundFn)
		if !ok {
			return
		}
	}

	switch {
	case idOrNum == "" || strings.EqualFold(idOrNum, "latest"):
		if hasBound {
			block, err = api.backend.GetBlockByNumber(bound)
		} else {
			block = api.backend.CurrentBlock()
		}
	case strings.EqualFold(idOrNum, "earliest"):
		block, err = api.backend.GetBlockByNumber(0)
	default:
		trimmed := strings.TrimPrefix(strings.TrimPrefix(idOrNum, "0x"), "0X")
		if len(trimmed) == 64 {
			hashBytes, decErr := hex.DecodeString(trimmed)
			if decErr != nil {
				writeJSONError(w, http.StatusOK, errors.New("invalid id_or_num"))
				return
			}
			block, err = api.backend.GetBlockByHash(common.BytesToHash(hashBytes))
		} else {
			num, parseErr := strconv.ParseUint(idOrNum, 10, 64)
			if parseErr != nil {
				writeJSONError(w, http.StatusOK, errors.New("invalid id_or_num"))
				return
			}
			if hasBound && num > bound {
				w.Header().Set("Content-Type", "application/json")
				w.Write([]byte("{}"))
				return
			}
			block, err = api.backend.GetBlockByNumber(num)
		}
	}

	if err != nil {
		if isPrunedHistoryError(err) {
			writeJSONError(w, http.StatusGone, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}
	if block == nil || (hasBound && block.Number() > bound) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}

	pbBlock := block.Proto()
	if !detail && pbBlock != nil {
		pbBlock = &corepb.Block{
			BlockHeader: pbBlock.BlockHeader,
		}
	}
	opts := responseTronJSON(w).withVisible(visible)
	data, err := json.Marshal(opts.block(pbBlock))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

// ── /wallet*/getblockbylatestnum ─────────────────────────────────────────────

func (api *API) getBlockByLatestNum(w http.ResponseWriter, r *http.Request) {
	api.handleGetBlockByLatestNumAtBound(w, r, nil)
}

func (api *API) getSolidBlockByLatestNum(w http.ResponseWriter, r *http.Request) {
	api.handleGetBlockByLatestNumAtBound(w, r, api.solidBoundNum)
}

func (api *API) getPbftBlockByLatestNum(w http.ResponseWriter, r *http.Request) {
	api.handleGetBlockByLatestNumAtBound(w, r, api.pbftBoundNum)
}

func (api *API) handleGetBlockByLatestNumAtBound(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var (
		num     int64
		visible bool
	)
	if r.Method == http.MethodGet {
		q := r.URL.Query()
		visible = strings.EqualFold(q.Get("visible"), "true")
		if raw := q.Get("num"); raw != "" {
			parsed, err := strconv.ParseInt(raw, 10, 64)
			if err != nil {
				writeJSONError(w, http.StatusBadRequest, errors.New("invalid num"))
				return
			}
			num = parsed
		}
	} else {
		var body struct {
			Num     int64 `json:"num"`
			Visible bool  `json:"visible"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeJSONError(w, http.StatusBadRequest, errors.New("invalid request"))
			return
		}
		num = body.Num
		visible = body.Visible
	}

	// java-tron GetBlockByLatestNumServlet: num > 0 && num < 100
	if num <= 0 || num >= httpBlockLimitNum {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}

	var headNum uint64
	if boundFn != nil {
		var ok bool
		headNum, ok = resolveBound(w, boundFn)
		if !ok {
			return
		}
	} else {
		cur := api.backend.CurrentBlock()
		if cur == nil {
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte("{}"))
			return
		}
		headNum = cur.Number()
	}

	end := headNum + 1
	start := uint64(0)
	if end > uint64(num) {
		start = end - uint64(num)
	}
	blocks, err := api.backend.GetBlocksByRange(start, end)
	if err != nil {
		if isPrunedHistoryError(err) {
			writeJSONError(w, http.StatusGone, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}

	opts := responseTronJSON(w).withVisible(visible)
	blockMaps := make([]map[string]any, 0, len(blocks))
	for _, b := range blocks {
		blockMaps = append(blockMaps, opts.block(b.Proto()))
	}
	data, _ := json.Marshal(map[string]any{"block": blockMaps})
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

// ── /wallet*/getcandelegatedmaxsize ──────────────────────────────────────────

func (api *API) getCanDelegatedMaxSize(w http.ResponseWriter, r *http.Request) {
	api.handleGetCanDelegatedMaxSize(w, r, nil)
}

func (api *API) getSolidCanDelegatedMaxSize(w http.ResponseWriter, r *http.Request) {
	api.handleGetCanDelegatedMaxSize(w, r, api.solidBoundNum)
}

func (api *API) getPbftCanDelegatedMaxSize(w http.ResponseWriter, r *http.Request) {
	api.handleGetCanDelegatedMaxSize(w, r, api.pbftBoundNum)
}

func (api *API) handleGetCanDelegatedMaxSize(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var (
		ownerStr string
		resType  int32
		visible  bool
	)
	if r.Method == http.MethodGet {
		q := r.URL.Query()
		ownerStr = q.Get("owner_address")
		visible = strings.EqualFold(q.Get("visible"), "true")
		if ts := q.Get("type"); ts != "" {
			t, err := strconv.ParseInt(ts, 10, 32)
			if err != nil {
				http.Error(w, "invalid type", http.StatusBadRequest)
				return
			}
			resType = int32(t)
		}
	} else {
		var body struct {
			OwnerAddress string `json:"owner_address"`
			Type         int32  `json:"type"`
			Visible      bool   `json:"visible"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		ownerStr = body.OwnerAddress
		resType = body.Type
		visible = body.Visible
	}
	if ownerStr == "" {
		http.Error(w, "owner_address required", http.StatusBadRequest)
		return
	}
	addr, err := parseAddress(ownerStr, visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}

	var info *CanDelegateInfo
	if boundFn == nil {
		info, err = api.backend.CanDelegateResource(addr, 0, corepb.ResourceCode(resType))
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		info, err = api.backend.CanDelegateResourceAt(addr, 0, corepb.ResourceCode(resType), blockNum)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	maxSize := int64(0)
	if info != nil && info.CanDelegateSize >= 1_000_000 {
		maxSize = info.CanDelegateSize
	}
	out := map[string]any{}
	if maxSize > 0 {
		out["max_size"] = responseTronJSON(w).int64(maxSize)
	}
	data, _ := json.Marshal(out)
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

// ── /wallet/broadcasthex ─────────────────────────────────────────────────────

func (api *API) broadcastHex(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		Transaction string `json:"transaction"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || strings.TrimSpace(body.Transaction) == "" {
		writeJSONError(w, http.StatusBadRequest, errors.New("transaction hex required"))
		return
	}
	raw, err := hex.DecodeString(strings.TrimPrefix(strings.TrimSpace(body.Transaction), "0x"))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, errors.New("invalid transaction hex"))
		return
	}
	var pbTx corepb.Transaction
	if err := proto.Unmarshal(raw, &pbTx); err != nil || pbTx.RawData == nil {
		writeJSONError(w, http.StatusBadRequest, errors.New("invalid transaction protobuf"))
		return
	}
	rawDataBytes, err := proto.Marshal(pbTx.RawData)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	h := sha256.Sum256(rawDataBytes)
	txID := hex.EncodeToString(h[:])
	tx := types.NewTransactionFromPB(&pbTx)

	txJSONBytes, _ := json.Marshal(MarshalTransactionMap(&pbTx, true))
	resp := map[string]any{
		"txid":        txID,
		"transaction": string(txJSONBytes),
	}

	if err := api.backend.ValidateTransaction(tx); err != nil {
		resp["result"] = false
		resp["code"] = "CONTRACT_VALIDATE_ERROR"
		resp["message"] = err.Error()
		data, _ := json.Marshal(resp)
		w.Header().Set("Content-Type", "application/json")
		w.Write(data)
		return
	}
	if err := api.backend.BroadcastTransaction(tx); err != nil {
		resp["result"] = false
		resp["code"] = "OTHER_ERROR"
		resp["message"] = err.Error()
		data, _ := json.Marshal(resp)
		w.Header().Set("Content-Type", "application/json")
		w.Write(data)
		return
	}
	resp["result"] = true
	resp["code"] = "SUCCESS"
	resp["message"] = ""
	data, _ := json.Marshal(resp)
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

// ── /wallet/getcontractinfo ──────────────────────────────────────────────────

func (api *API) getContractInfo(w http.ResponseWriter, r *http.Request) {
	var (
		value   string
		visible bool
	)
	if r.Method == http.MethodGet {
		q := r.URL.Query()
		value = q.Get("value")
		visible = strings.EqualFold(q.Get("visible"), "true")
	} else {
		var body struct {
			Value   string `json:"value"`
			Visible bool   `json:"visible"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		value = body.Value
		visible = body.Visible
	}
	if value == "" {
		http.Error(w, "value required", http.StatusBadRequest)
		return
	}
	addr, err := parseAddress(value, visible)
	if err != nil {
		httpFieldErr(w, "value", err)
		return
	}
	sc, err := api.backend.GetContract(addr)
	if err != nil || sc == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}
	wrapper := &contractpb.SmartContractDataWrapper{
		SmartContract: sc,
		Runtimecode:   sc.Bytecode,
	}
	data, err := responseTronJSON(w).withVisible(visible).marshal(wrapper)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

// ── /wallet/totaltransaction ─────────────────────────────────────────────────

func (api *API) totalTransaction(w http.ResponseWriter, r *http.Request) {
	total, err := api.backend.TotalTransaction()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	out := map[string]any{}
	if total != 0 {
		out["num"] = responseTronJSON(w).int64(total)
	}
	data, _ := json.Marshal(out)
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

// ── /wallet/unfreezeasset ────────────────────────────────────────────────────

func (api *API) unfreezeAsset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
		PermissionID int32  `json:"Permission_id"`
		Visible      bool   `json:"visible"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.OwnerAddress == "" {
		http.Error(w, "owner_address required", http.StatusBadRequest)
		return
	}
	owner, err := parseAddress(body.OwnerAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	contract := &contractpb.UnfreezeAssetContract{
		OwnerAddress: owner[:],
	}
	tx, err := api.backend.BuildContractTransaction(corepb.Transaction_Contract_UnfreezeAssetContract, contract, 0)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if body.PermissionID > 0 && tx.RawData != nil && len(tx.RawData.Contract) > 0 {
		tx.RawData.Contract[0].PermissionId = body.PermissionID
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

// ── /wallet/getmemofee ───────────────────────────────────────────────────────

func (api *API) getMemoFee(w http.ResponseWriter, r *http.Request) {
	prices := "0:0"
	if mf, ok := api.backend.(MemoFeeBackend); ok {
		got, err := mf.GetMemoFeePrices()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if got != "" {
			prices = got
		}
	}
	data, _ := json.Marshal(map[string]any{"prices": prices})
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

// ── /wallet/getsignweight & /wallet/getapprovedlist ──────────────────────────

func decodeHTTPTransactionBody(r *http.Request) (*corepb.Transaction, bool, error) {
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, false, err
	}
	var envelope struct {
		RawDataHex string   `json:"raw_data_hex"`
		Signature  []string `json:"signature"`
		Visible    bool     `json:"visible"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, false, errors.New("INVALID JSON body")
	}
	if envelope.RawDataHex == "" {
		return nil, envelope.Visible, errors.New("missing raw_data_hex")
	}
	rawBytes, err := hex.DecodeString(strings.TrimPrefix(envelope.RawDataHex, "0x"))
	if err != nil {
		return nil, envelope.Visible, errors.New("invalid raw_data_hex")
	}
	var rawData corepb.TransactionRaw
	if err := proto.Unmarshal(rawBytes, &rawData); err != nil {
		return nil, envelope.Visible, errors.New("invalid raw_data proto")
	}
	sigs := make([][]byte, 0, len(envelope.Signature))
	for _, s := range envelope.Signature {
		sigBytes, err := hex.DecodeString(strings.TrimPrefix(s, "0x"))
		if err != nil {
			return nil, envelope.Visible, errors.New("invalid signature hex")
		}
		sigs = append(sigs, sigBytes)
	}
	return &corepb.Transaction{
		RawData:   &rawData,
		Signature: sigs,
	}, envelope.Visible, nil
}

func (api *API) getSignWeight(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}
	pbTx, visible, err := decodeHTTPTransactionBody(r)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	reply := EvaluateTransactionSignWeight(api.backend, pbTx)
	data, err := responseTronJSON(w).withVisible(visible).marshal(reply)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) getApprovedList(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}
	pbTx, visible, err := decodeHTTPTransactionBody(r)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	reply := EvaluateTransactionApprovedList(api.backend, pbTx)
	data, err := responseTronJSON(w).withVisible(visible).marshal(reply)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

// ── /wallet/createCommonTransaction ──────────────────────────────────────────

func (api *API) createCommonTransaction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	var meta map[string]any
	if err := json.Unmarshal(raw, &meta); err != nil {
		writeJSONError(w, http.StatusBadRequest, errors.New("INVALID JSON body"))
		return
	}
	ctName, _ := meta["contractType"].(string)
	if strings.TrimSpace(ctName) == "" {
		writeJSONError(w, http.StatusBadRequest, errors.New("Field 'contractType' is missing"))
		return
	}
	ctVal, ok := corepb.Transaction_Contract_ContractType_value[ctName]
	if !ok {
		writeJSONError(w, http.StatusBadRequest, errors.New("invalid contractType: expect a ContractType name"))
		return
	}
	ct := corepb.Transaction_Contract_ContractType(ctVal)
	msg, err := NewContractMessage(ct)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}

	visible, _ := meta["visible"].(bool)
	var permID int32
	if pid, ok := meta["Permission_id"].(float64); ok {
		permID = int32(pid)
	}
	var feeLimit int64
	if fl, ok := meta["fee_limit"].(float64); ok {
		feeLimit = int64(fl)
	}

	// Normalize TRON hex/Base58 bytes fields into base64 for protojson.Unmarshal.
	normalized := normalizeProtoJSONBytesFields(meta, msg.ProtoReflect().Descriptor(), visible)
	delete(normalized, "contractType")
	delete(normalized, "visible")
	delete(normalized, "Permission_id")
	delete(normalized, "fee_limit")

	normBytes, err := json.Marshal(normalized)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(normBytes, msg); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Errorf("parse %s: %w", ctName, err))
		return
	}

	tx, err := api.backend.BuildContractTransaction(ct, msg, feeLimit)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	if permID > 0 && tx.RawData != nil && len(tx.RawData.Contract) > 0 {
		tx.RawData.Contract[0].PermissionId = permID
	}
	writeVisibleTransactionJSON(w, tx, visible)
}

func writeVisibleTransactionJSON(w http.ResponseWriter, tx *corepb.Transaction, visible bool) {
	if tx == nil {
		http.Error(w, "nil transaction", http.StatusInternalServerError)
		return
	}
	opts := responseTronJSON(w).withVisible(visible)
	result := opts.marshalMessage(tx.ProtoReflect())
	addTxComputedFields(result, tx.ProtoReflect())
	if visible {
		result["visible"] = true
	}
	data, _ := json.Marshal(result)
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

// normalizeProtoJSONBytesFields converts hex/Base58 string values of protobuf
// `bytes` fields into standard JSON base64 strings so protojson can unmarshal
// TRON HTTP JSON payloads cleanly.
func normalizeProtoJSONBytesFields(src map[string]any, desc protoreflect.MessageDescriptor, visible bool) map[string]any {
	out := make(map[string]any, len(src))
	for k, v := range src {
		fd := desc.Fields().ByName(protoreflect.Name(k))
		if fd == nil {
			fd = desc.Fields().ByJSONName(k)
		}
		if fd == nil {
			out[k] = v
			continue
		}
		switch {
		case fd.Kind() == protoreflect.BytesKind && !fd.IsList() && !fd.IsMap():
			if s, ok := v.(string); ok {
				out[k] = decodeTronBytesField(string(fd.Name()), s, visible)
			} else {
				out[k] = v
			}
		case fd.Kind() == protoreflect.MessageKind && !fd.IsList() && !fd.IsMap():
			if m, ok := v.(map[string]any); ok {
				out[k] = normalizeProtoJSONBytesFields(m, fd.Message(), visible)
			} else {
				out[k] = v
			}
		case fd.Kind() == protoreflect.MessageKind && fd.IsList():
			if arr, ok := v.([]any); ok {
				res := make([]any, len(arr))
				for i, item := range arr {
					if m, ok := item.(map[string]any); ok {
						res[i] = normalizeProtoJSONBytesFields(m, fd.Message(), visible)
					} else {
						res[i] = item
					}
				}
				out[k] = res
			} else {
				out[k] = v
			}
		default:
			out[k] = v
		}
	}
	return out
}

func decodeTronBytesField(fieldName, val string, visible bool) []byte {
	if val == "" {
		return nil
	}
	lower := strings.ToLower(fieldName)
	if strings.Contains(lower, "address") {
		if addr, err := parseAddress(val, visible); err == nil {
			return append([]byte(nil), addr[:]...)
		}
	}
	if visible && (strings.Contains(lower, "name") || strings.Contains(lower, "url") || strings.Contains(lower, "description") || strings.Contains(lower, "abbr") || strings.Contains(lower, "token_id")) {
		return []byte(val)
	}
	if dec, err := hex.DecodeString(strings.TrimPrefix(val, "0x")); err == nil {
		return dec
	}
	return []byte(val)
}

// NewContractMessage instantiates the empty protobuf message corresponding to ct.
func NewContractMessage(ct corepb.Transaction_Contract_ContractType) (proto.Message, error) {
	switch ct {
	case corepb.Transaction_Contract_AccountCreateContract:
		return &contractpb.AccountCreateContract{}, nil
	case corepb.Transaction_Contract_TransferContract:
		return &contractpb.TransferContract{}, nil
	case corepb.Transaction_Contract_TransferAssetContract:
		return &contractpb.TransferAssetContract{}, nil
	case corepb.Transaction_Contract_WitnessCreateContract:
		return &contractpb.WitnessCreateContract{}, nil
	case corepb.Transaction_Contract_VoteWitnessContract:
		return &contractpb.VoteWitnessContract{}, nil
	case corepb.Transaction_Contract_AssetIssueContract:
		return &contractpb.AssetIssueContract{}, nil
	case corepb.Transaction_Contract_WitnessUpdateContract:
		return &contractpb.WitnessUpdateContract{}, nil
	case corepb.Transaction_Contract_ParticipateAssetIssueContract:
		return &contractpb.ParticipateAssetIssueContract{}, nil
	case corepb.Transaction_Contract_AccountUpdateContract:
		return &contractpb.AccountUpdateContract{}, nil
	case corepb.Transaction_Contract_FreezeBalanceContract:
		return &contractpb.FreezeBalanceContract{}, nil
	case corepb.Transaction_Contract_UnfreezeBalanceContract:
		return &contractpb.UnfreezeBalanceContract{}, nil
	case corepb.Transaction_Contract_WithdrawBalanceContract:
		return &contractpb.WithdrawBalanceContract{}, nil
	case corepb.Transaction_Contract_UnfreezeAssetContract:
		return &contractpb.UnfreezeAssetContract{}, nil
	case corepb.Transaction_Contract_UpdateAssetContract:
		return &contractpb.UpdateAssetContract{}, nil
	case corepb.Transaction_Contract_ProposalCreateContract:
		return &contractpb.ProposalCreateContract{}, nil
	case corepb.Transaction_Contract_ProposalApproveContract:
		return &contractpb.ProposalApproveContract{}, nil
	case corepb.Transaction_Contract_ProposalDeleteContract:
		return &contractpb.ProposalDeleteContract{}, nil
	case corepb.Transaction_Contract_SetAccountIdContract:
		return &contractpb.SetAccountIdContract{}, nil
	case corepb.Transaction_Contract_CreateSmartContract:
		return &contractpb.CreateSmartContract{}, nil
	case corepb.Transaction_Contract_TriggerSmartContract:
		return &contractpb.TriggerSmartContract{}, nil
	case corepb.Transaction_Contract_UpdateSettingContract:
		return &contractpb.UpdateSettingContract{}, nil
	case corepb.Transaction_Contract_ExchangeCreateContract:
		return &contractpb.ExchangeCreateContract{}, nil
	case corepb.Transaction_Contract_ExchangeInjectContract:
		return &contractpb.ExchangeInjectContract{}, nil
	case corepb.Transaction_Contract_ExchangeWithdrawContract:
		return &contractpb.ExchangeWithdrawContract{}, nil
	case corepb.Transaction_Contract_ExchangeTransactionContract:
		return &contractpb.ExchangeTransactionContract{}, nil
	case corepb.Transaction_Contract_UpdateEnergyLimitContract:
		return &contractpb.UpdateEnergyLimitContract{}, nil
	case corepb.Transaction_Contract_AccountPermissionUpdateContract:
		return &contractpb.AccountPermissionUpdateContract{}, nil
	case corepb.Transaction_Contract_ClearABIContract:
		return &contractpb.ClearABIContract{}, nil
	case corepb.Transaction_Contract_UpdateBrokerageContract:
		return &contractpb.UpdateBrokerageContract{}, nil
	case corepb.Transaction_Contract_MarketSellAssetContract:
		return &contractpb.MarketSellAssetContract{}, nil
	case corepb.Transaction_Contract_MarketCancelOrderContract:
		return &contractpb.MarketCancelOrderContract{}, nil
	case corepb.Transaction_Contract_FreezeBalanceV2Contract:
		return &contractpb.FreezeBalanceV2Contract{}, nil
	case corepb.Transaction_Contract_UnfreezeBalanceV2Contract:
		return &contractpb.UnfreezeBalanceV2Contract{}, nil
	case corepb.Transaction_Contract_WithdrawExpireUnfreezeContract:
		return &contractpb.WithdrawExpireUnfreezeContract{}, nil
	case corepb.Transaction_Contract_DelegateResourceContract:
		return &contractpb.DelegateResourceContract{}, nil
	case corepb.Transaction_Contract_UnDelegateResourceContract:
		return &contractpb.UnDelegateResourceContract{}, nil
	case corepb.Transaction_Contract_CancelAllUnfreezeV2Contract:
		return &contractpb.CancelAllUnfreezeV2Contract{}, nil
	default:
		return nil, fmt.Errorf("unsupported contractType %s", ct.String())
	}
}
