package tronapi

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"
)

const httpBlockLimitNum = 100

// MemoFeeBackend is optionally implemented by Backend to serve /wallet/getmemofee
// and gRPC GetMemoFee from DynamicProperties.MemoFeeHistory.
type MemoFeeBackend interface {
	GetMemoFeePrices() (string, error)
}

// ContractInfoBackend is optionally implemented by Backend to serve
// /wallet/getcontractinfo and gRPC GetContractInfo with deployed runtime
// bytecode and dynamic-energy ContractState.
type ContractInfoBackend interface {
	GetContractInfo(addr common.Address) (*contractpb.SmartContractDataWrapper, error)
}

func isMaxBytesError(err error) bool {
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		return true
	}
	var bme *jettyBadMessageError
	return errors.As(err, &bme) && bme.code == http.StatusRequestEntityTooLarge
}

func isJavaServletBodyError(err error) bool {
	var jhe *javaHTTPException
	if errors.As(err, &jhe) {
		return true
	}
	var bme *jettyBadMessageError
	return errors.As(err, &bme) && bme.code == http.StatusRequestEntityTooLarge
}

func writeReadBodyError(w http.ResponseWriter, err error) {
	var jhe *javaHTTPException
	if errors.As(err, &jhe) {
		writeHTTPProcessError(w, jhe)
		return
	}
	var bme *jettyBadMessageError
	if errors.As(err, &bme) && bme.code == http.StatusRequestEntityTooLarge {
		writeHTTPProcessError(w, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
			fmt.Sprintf("body size is too big, the limit is %d", bme.limit), true))
		return
	}
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		writeJSONError(w, http.StatusRequestEntityTooLarge, errors.New("request body too large"))
		return
	}
	writeJSONError(w, http.StatusBadRequest, errors.New("failed to read request body"))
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
		idOrNum = q.Get("id_or_num")
		detail = strings.EqualFold(q.Get("detail"), "true")
		visible = strings.EqualFold(q.Get("visible"), "true")
	} else {
		if r.Body != nil && r.Body != http.NoBody {
			raw, readErr := api.readDecodedJavaServletBody(r)
			if readErr != nil {
				writeReadBodyError(w, readErr)
				return
			}
			bodyJSON, paramErr := decodeHTTPPostParams(r, raw)
			if paramErr != nil {
				writeHTTPProcessError(w, paramErr)
				return
			}
			jsonObj, parseErr := parseJavaJSONObjectForVisiblePost(bodyJSON)
			if parseErr != nil {
				writeHTTPProcessError(w, parseErr)
				return
			}
			visible = jsonObj != nil && jsonObj.getJavaVisible()
			// Mirror java-tron GetBlockServlet.buildRequest (GetBlockServlet.java:68):
			// !Strings.isNullOrEmpty(params) invokes JsonFormat.merge even on whitespace-only
			// bodies like " " (yielding "1:2: Expected \"{\"."), while empty "" selects head.
			if len(bodyJSON) > 0 {
				merged, mergeErr := mergeBlockReqJSON(bodyJSON)
				if mergeErr != nil {
					writeHTTPProcessError(w, mergeErr)
					return
				}
				idOrNum = merged.idOrNum
				detail = merged.detail
			}
		}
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

	if idOrNum == "" {
		if hasBound {
			block, err = api.backend.GetBlockByNumber(bound)
		} else {
			block = api.backend.CurrentBlock()
		}
	} else if num, ok := parseJavaBlockLong(idOrNum); ok {
		// Mirror java-tron Wallet.java:4798-4811 (WalletUtil.isLong -> Long.parseLong):
		// accepts "+11", "11", "2", "0", and Unicode decimal digits (e.g. "２"); rejects negative numbers.
		if num < 0 {
			writeHTTPProcessError(w, newJavaHTTPException("java.lang.IllegalArgumentException", "num must be non-positive number.", true))
			return
		}
		uNum := uint64(num)
		if hasBound && uNum > bound {
			writeJavaServletJSON(w, []byte("{}"))
			return
		}
		if !hasBound {
			if cur := api.backend.CurrentBlock(); cur != nil && uNum > cur.Number() {
				writeJavaServletJSON(w, []byte("{}"))
				return
			}
		}
		block, err = api.backend.GetBlockByNumber(uNum)
	} else {
		// Mirror java-tron Wallet.java:4812-4831: non-numeric selector must be an
		// exact 64-hex block hash whose signed 64-bit height prefix satisfies 0 <= num <= head.
		if len(idOrNum) != common.HashLength*2 {
			writeHTTPProcessError(w, newJavaHTTPException("java.lang.IllegalArgumentException", "id must be legal block hash.", true))
			return
		}
		hashBytes, decErr := hex.DecodeString(idOrNum)
		if decErr != nil {
			writeHTTPProcessError(w, newJavaHTTPException("java.lang.IllegalArgumentException", "id must be legal block hash.", true))
			return
		}
		var headNum uint64
		if hasBound {
			headNum = bound
		} else if cur := api.backend.CurrentBlock(); cur != nil {
			headNum = cur.Number()
		}
		hashNum := int64(binary.BigEndian.Uint64(hashBytes[:8]))
		if hashNum < 0 || uint64(hashNum) > headNum {
			writeHTTPProcessError(w, newJavaHTTPException("java.lang.IllegalArgumentException", "id must be legal block hash.", true))
			return
		}
		block, err = api.backend.GetBlockByHash(common.BytesToHash(hashBytes))
	}

	if err != nil {
		if isPrunedHistoryError(err) {
			writeJSONError(w, http.StatusGone, err)
			return
		}
		writeJavaServletJSON(w, []byte("{}"))
		return
	}
	if block == nil || (hasBound && block.Number() > bound) {
		writeJavaServletJSON(w, []byte("{}"))
		return
	}

	pbBlock := block.Proto()
	if !detail && pbBlock != nil {
		pbBlock = &corepb.Block{
			BlockHeader: pbBlock.BlockHeader,
		}
	}
	opts := responseTronJSON(w).withVisible(visible)
	opts.writeBlock(w, pbBlock)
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
		// Mirror java-tron GetBlockByLatestNumServlet.doPost (GetBlockByLatestNumServlet.java:34-43):
		// read/decode POST body via PostParams (never inspecting query params on POST) and
		// reject non-object JSON (e.g. "[]") with HTTP 200 INVALID JSON body.
		if r.Body != nil && r.Body != http.NoBody {
			raw, readErr := api.readDecodedJavaServletBody(r)
			if readErr != nil {
				writeReadBodyError(w, readErr)
				return
			}
			bodyJSON, paramErr := decodeHTTPPostParams(r, raw)
			if paramErr != nil {
				writeHTTPProcessError(w, paramErr)
				return
			}
			jsonObj, parseErr := parseJavaJSONObjectForVisiblePost(bodyJSON)
			if parseErr != nil {
				writeHTTPProcessError(w, parseErr)
				return
			}
			if jsonObj != nil {
				visible = jsonObj.getJavaVisible()
				parsed, _, numErr := extractJavaJSONInt64Field(jsonObj, "num")
				if numErr != nil {
					writeHTTPProcessError(w, numErr)
					return
				}
				num = parsed
			}
		}
	}

	// java-tron GetBlockByLatestNumServlet: num > 0 && num < 100
	if num <= 0 || num >= httpBlockLimitNum {
		writeJavaServletJSON(w, []byte("{}"))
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
	opts.writeBlockList(w, blocks)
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
		if isPrunedHistoryError(err) {
			writeJSONError(w, http.StatusGone, err)
			return
		}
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

// decodeJavaHexString mirrors java-tron ByteArray.fromHexString (ByteArray.java:46-57)
// + BouncyCastle Hex.decode: strips ONLY lowercase "0x" (NOT "0X"), left-pads
// odd-length raw string with "0", and ignores ASCII whitespace (' ', '\t', '\r', '\n').
func decodeJavaHexString(data string) ([]byte, error) {
	if data == "" {
		return nil, nil
	}
	if strings.HasPrefix(data, "0x") {
		data = data[2:]
	}
	if len(data)%2 != 0 {
		data = "0" + data
	}
	// Strip BouncyCastle ignored whitespace bytes (' ', '\t', '\r', '\n').
	cleaned := make([]byte, 0, len(data))
	for i := 0; i < len(data); i++ {
		switch data[i] {
		case ' ', '\t', '\r', '\n':
			continue
		default:
			cleaned = append(cleaned, data[i])
		}
	}
	if len(cleaned)%2 != 0 {
		return nil, errors.New("invalid hex string length")
	}
	out := make([]byte, hex.DecodedLen(len(cleaned)))
	if _, err := hex.Decode(out, cleaned); err != nil {
		return nil, err
	}
	return out, nil
}

// checkJavaProtobufAdmission mirrors java-tron ProtobufAdmissionGuard.checkTransaction
// (ProtobufAdmissionGuard.java:34-137): rejects malformed protobuf wire bytes (incl.
// zero tag "00"), legacy group wire types, depth > 32, and > 50,000 field occurrences.
func checkJavaProtobufAdmission(raw []byte) error {
	const (
		maxOccurrences = 50000
		maxDepth       = 32
	)
	used := 0
	var scan func(b []byte, desc protoreflect.MessageDescriptor, depth int) error
	scan = func(b []byte, desc protoreflect.MessageDescriptor, depth int) error {
		if depth > maxDepth {
			return errors.New("too deep")
		}
		for len(b) > 0 {
			num, wt, n := protowire.ConsumeTag(b)
			if n < 0 {
				return errors.New("malformed tag")
			}
			used++
			if used > maxOccurrences {
				return errors.New("over budget")
			}
			if wt == protowire.StartGroupType || wt == protowire.EndGroupType {
				return errors.New("group wire type")
			}
			b = b[n:]
			var childDesc protoreflect.MessageDescriptor
			if wt == protowire.BytesType && desc != nil {
				if fd := desc.Fields().ByNumber(num); fd != nil && fd.Kind() == protoreflect.MessageKind {
					childDesc = fd.Message()
				}
			}
			if childDesc != nil {
				sub, m := protowire.ConsumeBytes(b)
				if m < 0 {
					return errors.New("malformed length-delimited field")
				}
				b = b[m:]
				if err := scan(sub, childDesc, depth+1); err != nil {
					return err
				}
				continue
			}
			m := protowire.ConsumeFieldValue(num, wt, b)
			if m < 0 {
				return errors.New("malformed field value")
			}
			b = b[m:]
		}
		return nil
	}
	return scan(raw, (&corepb.Transaction{}).ProtoReflect().Descriptor(), 1)
}

// ── /wallet/broadcasthex ─────────────────────────────────────────────────────

func (api *API) broadcastHex(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	// Mirror java-tron BroadcastHexServlet.java:30-60: validate Content-Type charset
	// and read transport-bounded bytes directly WITHOUT Util.checkBodySize on decoded UTF-8.
	cs, csErr := resolveJavaServletCharset(r)
	if csErr != nil {
		writeReadBodyError(w, csErr)
		return
	}
	rawWire, readErr := readServletRequestBody(r)
	if readErr != nil {
		writeReadBodyError(w, readErr)
		return
	}
	rawBody := decodeJavaServletBodyWithCharset(cs, rawWire)
	jsonObj, err := parseJavaJSONObject(rawBody)
	if err != nil {
		writeHTTPProcessError(w, invalidJSONBodyErr())
		return
	}
	txHex, hasTx := jsonObj.getJavaString("transaction")
	var raw []byte
	if hasTx {
		raw, err = decodeJavaHexString(txHex)
		if err != nil {
			writeHTTPProcessError(w, newJavaHTTPException("org.bouncycastle.util.encoders.DecoderException", err.Error(), false))
			return
		}
	}
	if err := checkJavaProtobufAdmission(raw); err != nil {
		writeHTTPProcessError(w, newJavaHTTPException("org.tron.core.admission.ProtobufAdmissionException",
			"transaction rejected by admission check", true))
		return
	}
	var pbTx corepb.Transaction
	if err := proto.Unmarshal(raw, &pbTx); err != nil {
		writeHTTPProcessError(w, newJavaHTTPException("com.google.protobuf.InvalidProtocolBufferException", err.Error(), false))
		return
	}
	var rawDataBytes []byte
	if pbTx.RawData != nil {
		rawDataBytes, err = proto.Marshal(pbTx.RawData)
		if err != nil {
			writeHTTPProcessError(w, newJavaHTTPException("java.lang.RuntimeException", err.Error(), false))
			return
		}
	}
	h := sha256.Sum256(rawDataBytes)
	txID := hex.EncodeToString(h[:])
	tx := types.NewTransactionFromPB(&pbTx)

	// Mirror java-tron BroadcastHexServlet.java:50-57:
	//   - transaction uses JsonFormat.printToString(transaction, true) verbatim (proto
	//     field-number order, ": " spacing, raw hex Any.value without unpacking, no
	//     computed txID/raw_data_hex);
	//   - message is raw UTF-8 (result.getMessage().toStringUtf8()), NOT hex-encoded.
	txJSONStr := marshalJavaJsonFormatString(pbTx.ProtoReflect(), true)
	resp := map[string]any{
		"txid":        txID,
		"transaction": txJSONStr,
	}

	if err := api.backend.ValidateTransaction(tx); err != nil {
		resp["result"] = false
		resp["code"] = "CONTRACT_VALIDATE_ERROR"
		resp["message"] = err.Error()
		data, _ := json.Marshal(resp)
		writeJavaServletJSON(w, data)
		return
	}
	if err := api.backend.BroadcastTransaction(tx); err != nil {
		resp["result"] = false
		resp["code"] = "OTHER_ERROR"
		resp["message"] = err.Error()
		data, _ := json.Marshal(resp)
		writeJavaServletJSON(w, data)
		return
	}
	resp["result"] = true
	resp["code"] = "SUCCESS"
	resp["message"] = ""
	data, _ := json.Marshal(resp)
	writeJavaServletJSON(w, data)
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
	var wrapper *contractpb.SmartContractDataWrapper
	if ci, ok := api.backend.(ContractInfoBackend); ok {
		wrapper, err = ci.GetContractInfo(addr)
	} else {
		var sc *contractpb.SmartContract
		sc, err = api.backend.GetContract(addr)
		if err == nil && sc != nil {
			wrapper = &contractpb.SmartContractDataWrapper{
				SmartContract: sc,
				Runtimecode:   sc.Bytecode,
			}
		}
	}
	if err != nil {
		if contractLookupNotFound(err) {
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte("{}"))
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if wrapper == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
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
	if r.Method == http.MethodGet {
		w.Header().Set("Content-Type", "application/json;charset=utf-8")
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	rawBody, err := api.readDecodedJavaServletBody(r)
	if err != nil {
		writeReadBodyError(w, err)
		return
	}
	// Match java-tron UnFreezeAssetServlet.java:30-44 & PostParams.java:23-30:
	// form-urlencoded conversion (when Content-Type is application/x-www-form-urlencoded)
	// -> Util.getVisiblePost (blank skips JSON parse) -> JsonFormat.merge ->
	// build tx -> Util.setTransactionPermissionId AFTER tx construction, emitting
	// HTTP 200 Util.processError JSON envelope on errors.
	bodyJSON, err := decodeHTTPPostParams(r, rawBody)
	if err != nil {
		writeHTTPProcessError(w, err)
		return
	}
	jsonObj, err := parseJavaJSONObjectForVisiblePost(bodyJSON)
	if err != nil {
		writeHTTPProcessError(w, err)
		return
	}
	visible := jsonObj != nil && jsonObj.getJavaVisible()
	merged, err := mergeUnfreezeAssetContractJSON(bodyJSON, visible)
	if err != nil {
		writeHTTPProcessError(w, err)
		return
	}
	if len(merged.ownerRaw) != common.AddressLength || merged.ownerRaw[0] != common.AddressPrefixMainnet {
		writeHTTPProcessError(w, newJavaHTTPException("org.tron.core.exception.ContractValidateException", "Invalid address", true))
		return
	}
	owner := common.BytesToAddress(merged.ownerRaw)
	contract := &contractpb.UnfreezeAssetContract{
		OwnerAddress: owner[:],
	}
	tx, err := api.backend.BuildContractTransaction(corepb.Transaction_Contract_UnfreezeAssetContract, contract, 0)
	if err != nil {
		writeHTTPProcessError(w, err)
		return
	}
	// Apply Permission_id AFTER transaction construction (UnFreezeAssetServlet.java:39).
	permID, err := parseJavaPermissionIDNode(jsonObj)
	if err != nil {
		writeHTTPProcessError(w, err)
		return
	}
	if permID > 0 && tx.RawData != nil && len(tx.RawData.Contract) > 0 {
		tx.RawData.Contract[0].PermissionId = permID
	}
	writeVisibleTransactionJSON(w, tx, visible)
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

func parsePQAuthSigsJSON(raw []json.RawMessage) ([]*corepb.PQAuthSig, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make([]*corepb.PQAuthSig, 0, len(raw))
	for _, item := range raw {
		var entry struct {
			Scheme    json.RawMessage `json:"scheme"`
			PublicKey string          `json:"public_key"`
			Signature string          `json:"signature"`
		}
		if err := json.Unmarshal(item, &entry); err != nil {
			return nil, errors.New("invalid pq_auth_sig entry")
		}
		var scheme corepb.PQScheme
		trimmedScheme := bytes.TrimSpace(entry.Scheme)
		if len(trimmedScheme) > 0 && !bytes.Equal(trimmedScheme, []byte("null")) {
			if trimmedScheme[0] == '"' {
				var s string
				if err := json.Unmarshal(trimmedScheme, &s); err != nil {
					return nil, errors.New("invalid pq_auth_sig scheme")
				}
				s = strings.TrimSpace(s)
				if v, ok := corepb.PQScheme_value[s]; ok {
					scheme = corepb.PQScheme(v)
				} else if v, ok := corepb.PQScheme_value[strings.ToUpper(s)]; ok {
					scheme = corepb.PQScheme(v)
				} else if n, err := strconv.ParseInt(s, 10, 32); err == nil {
					scheme = corepb.PQScheme(n)
				} else {
					return nil, fmt.Errorf("invalid pq_auth_sig scheme %q", s)
				}
			} else {
				dec := json.NewDecoder(bytes.NewReader(trimmedScheme))
				dec.UseNumber()
				var num json.Number
				if err := dec.Decode(&num); err != nil {
					return nil, errors.New("invalid pq_auth_sig scheme")
				}
				n, err := num.Int64()
				if err != nil || n < math.MinInt32 || n > math.MaxInt32 {
					return nil, errors.New("invalid pq_auth_sig scheme")
				}
				scheme = corepb.PQScheme(n)
			}
		}
		var pubKey []byte
		if s := strings.TrimSpace(entry.PublicKey); s != "" {
			var err error
			pubKey, err = hex.DecodeString(strings.TrimPrefix(strings.TrimPrefix(s, "0x"), "0X"))
			if err != nil {
				return nil, errors.New("invalid pq_auth_sig public_key hex")
			}
		}
		var sig []byte
		if s := strings.TrimSpace(entry.Signature); s != "" {
			var err error
			sig, err = hex.DecodeString(strings.TrimPrefix(strings.TrimPrefix(s, "0x"), "0X"))
			if err != nil {
				return nil, errors.New("invalid pq_auth_sig signature hex")
			}
		}
		out = append(out, &corepb.PQAuthSig{
			Scheme:    scheme,
			PublicKey: pubKey,
			Signature: sig,
		})
	}
	return out, nil
}

// contractSizeNotEqualToOneError mirrors java-tron ContractSizeNotEqualToOneException
// raised by Util.packTransaction when raw_data.contract has more than 1 entry.
type contractSizeNotEqualToOneError struct {
	count int
}

func (e *contractSizeNotEqualToOneError) Error() string {
	return fmt.Sprintf("contract size should be exactly 1, this is extend feature ,actual :%d", e.count)
}

func (api *API) decodeHTTPTransactionBody(r *http.Request) (*corepb.Transaction, []byte, bool, error) {
	raw, err := api.readDecodedJavaServletBody(r)
	if err != nil {
		return nil, nil, false, err
	}
	bodyJSON, err := decodeHTTPPostParams(r, raw)
	if err != nil {
		return nil, nil, false, err
	}
	jsonObj, err := parseJavaJSONObject(bodyJSON)
	if err != nil {
		return nil, nil, false, invalidJSONBodyErr()
	}
	visible := jsonObj.getJavaVisible()
	var envelope struct {
		RawData   json.RawMessage   `json:"raw_data"`
		Signature []string          `json:"signature"`
		Ret       []json.RawMessage `json:"ret"`
		PqAuthSig []json.RawMessage `json:"pq_auth_sig"`
	}
	if err := json.Unmarshal(bodyJSON, &envelope); err != nil {
		return nil, nil, visible, invalidJSONBodyErr()
	}

	// Mirror java-tron Util.packTransaction (Util.java:358-425):
	// always require structured raw_data (and raw_data.contract) and build the
	// protobuf transaction from raw_data, ignoring raw_data_hex.
	trimmedRaw := bytes.TrimSpace(envelope.RawData)
	if len(trimmedRaw) == 0 || bytes.Equal(trimmedRaw, []byte("null")) {
		return nil, nil, visible, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
			"Field 'raw_data' is missing", true)
	}
	rawData, err := decodeStructuredTransactionRaw(trimmedRaw, visible)
	if err != nil {
		return nil, nil, visible, err
	}
	rawBytes, err := (proto.MarshalOptions{Deterministic: true}).Marshal(rawData)
	if err != nil {
		return nil, nil, visible, err
	}

	sigs := make([][]byte, 0, len(envelope.Signature))
	for _, s := range envelope.Signature {
		sigBytes, err := decodeJavaHexString(s)
		if err != nil {
			return nil, nil, visible, errors.New("invalid signature hex")
		}
		sigs = append(sigs, sigBytes)
	}

	var rets []*corepb.Transaction_Result
	if len(envelope.Ret) > 0 {
		retDesc := (&corepb.Transaction_Result{}).ProtoReflect().Descriptor()
		rets = make([]*corepb.Transaction_Result, 0, len(envelope.Ret))
		for _, rj := range envelope.Ret {
			dec := json.NewDecoder(bytes.NewReader(rj))
			dec.UseNumber()
			var rm map[string]any
			if err := dec.Decode(&rm); err != nil || rm == nil {
				return nil, nil, visible, invalidJSONBodyErr()
			}
			normRet, err := normalizeProtoJSONBytesFields(rm, retDesc, visible)
			if err != nil {
				return nil, nil, visible, err
			}
			rb, err := json.Marshal(normRet)
			if err != nil {
				return nil, nil, visible, err
			}
			var res corepb.Transaction_Result
			if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(rb, &res); err != nil {
				return nil, nil, visible, fmt.Errorf("invalid ret entry: %w", err)
			}
			rets = append(rets, &res)
		}
	}

	pqSigs, err := parsePQAuthSigsJSON(envelope.PqAuthSig)
	if err != nil {
		return nil, nil, visible, err
	}
	return &corepb.Transaction{
		RawData:   rawData,
		Signature: sigs,
		Ret:       rets,
		PqAuthSig: pqSigs,
	}, rawBytes, visible, nil
}

func decodeStructuredTransactionRaw(rawJSON []byte, visible bool) (*corepb.TransactionRaw, error) {
	dec := json.NewDecoder(bytes.NewReader(rawJSON))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil || m == nil {
		return nil, invalidJSONBodyErr()
	}
	rawContracts, hasContracts := m["contract"]
	if !hasContracts || rawContracts == nil {
		return nil, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
			"Field 'contract' is missing", true)
	}
	arr, ok := rawContracts.([]any)
	if !ok {
		return nil, invalidJSONBodyErr()
	}
	// Mirror java-tron Util.packTransaction (Util.java:377-380): check contract
	// count BEFORE processing individual contract entries.
	if len(arr) > 1 {
		return nil, &contractSizeNotEqualToOneError{count: len(arr)}
	}
	delete(m, "contract")

	normalized, err := normalizeProtoJSONBytesFields(m, (&corepb.TransactionRaw{}).ProtoReflect().Descriptor(), visible)
	if err != nil {
		return nil, err
	}
	normBytes, err := json.Marshal(normalized)
	if err != nil {
		return nil, err
	}
	var out corepb.TransactionRaw
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(normBytes, &out); err != nil {
		return nil, fmt.Errorf("invalid raw_data: %w", err)
	}
	for _, item := range arr {
		// Mirror java-tron Util.packTransaction (Util.java:383-420): skip malformed
		// individual contract entries instead of failing the whole transaction.
		cm, ok := item.(map[string]any)
		if !ok || cm == nil {
			continue
		}
		paramObj, ok := cm["parameter"].(map[string]any)
		if !ok || paramObj == nil {
			continue
		}
		ctName, _ := cm["type"].(string)
		if ctName == "" {
			continue
		}
		ctVal, ok := corepb.Transaction_Contract_ContractType_value[ctName]
		if !ok {
			continue
		}
		ct := corepb.Transaction_Contract_ContractType(ctVal)
		// Do NOT synthesize absent type_url — mirrors Util.java:404-408 which
		// replaces parameter.value with hex bytes while preserving supplied parameter fields.
		typeURL, _ := paramObj["type_url"].(string)
		innerMsg, err := NewContractMessage(ct)
		if err != nil {
			continue
		}
		var paramBytes []byte
		switch val := paramObj["value"].(type) {
		case map[string]any:
			normVal, err := normalizeProtoJSONBytesFields(val, innerMsg.ProtoReflect().Descriptor(), visible)
			if err != nil {
				continue
			}
			vb, err := json.Marshal(normVal)
			if err != nil {
				continue
			}
			if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(vb, innerMsg); err != nil {
				continue
			}
			paramBytes, err = marshalStructuredContractProto(innerMsg, val, visible)
			if err != nil {
				continue
			}
		case string:
			rawParam, err := decodeJavaHexString(val)
			if err != nil {
				continue
			}
			if err := proto.Unmarshal(rawParam, innerMsg); err != nil {
				continue
			}
			paramBytes = rawParam
		default:
			continue
		}
		var permID int32
		if pid, hasPID, err := parseJSONInt64Field(cm, "Permission_id"); err != nil {
			return nil, err
		} else if hasPID {
			permID = int32(pid)
		}
		var providerBytes []byte
		if provStr, ok := cm["provider"].(string); ok && provStr != "" {
			pb, err := decodeJavaHexString(provStr)
			if err != nil {
				return nil, errors.New("invalid contract provider hex")
			}
			providerBytes = pb
		}
		var contractNameBytes []byte
		if cnStr, ok := cm["ContractName"].(string); ok && cnStr != "" {
			if visible {
				contractNameBytes = []byte(cnStr)
			} else {
				cb, err := decodeJavaHexString(cnStr)
				if err != nil {
					return nil, errors.New("invalid ContractName hex")
				}
				contractNameBytes = cb
			}
		}
		out.Contract = append(out.Contract, &corepb.Transaction_Contract{
			Type: ct,
			Parameter: &anypb.Any{
				TypeUrl: typeURL,
				Value:   paramBytes,
			},
			Provider:     providerBytes,
			ContractName: contractNameBytes,
			PermissionId: permID,
		})
	}
	return &out, nil
}

func marshalSignReplyWithComputedTx(opts tronJSON, reply proto.Message, tx *corepb.Transaction, rawBytes []byte) ([]byte, error) {
	out := opts.marshalMessage(reply.ProtoReflect())
	if txExt, ok := out["transaction"].(map[string]any); ok && tx != nil {
		if innerTx, ok := txExt["transaction"].(map[string]any); ok {
			if tx.RawData != nil {
				if rawMap, ok := innerTx["raw_data"].(map[string]any); ok {
					if _, hasContract := rawMap["contract"]; !hasContract {
						rawMap["contract"] = []any{}
					}
				} else {
					innerTx["raw_data"] = map[string]any{"contract": []any{}}
				}
			}
			if len(rawBytes) > 0 {
				h := sha256.Sum256(rawBytes)
				innerTx["txID"] = hex.EncodeToString(h[:])
				innerTx["raw_data_hex"] = hex.EncodeToString(rawBytes)
				if contractAddr, ok := computeCreateSmartContractAddress(tx.GetRawData(), h[:]); ok {
					innerTx["contract_address"] = hex.EncodeToString(contractAddr[:])
				}
			} else {
				addTxComputedFields(innerTx, tx.ProtoReflect())
			}
		}
	}
	return json.Marshal(out)
}

func (api *API) getSignWeight(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJavaServletJSON(w, []byte("{}"))
		return
	}
	pbTx, rawBytes, visible, err := api.decodeHTTPTransactionBody(r)
	if err != nil {
		var csErr *contractSizeNotEqualToOneError
		if errors.As(err, &csErr) {
			data, _ := json.Marshal(map[string]any{
				"result": map[string]any{
					"code":    "OTHER_ERROR",
					"message": "Invalid transaction: " + csErr.Error(),
				},
			})
			writeJavaServletJSON(w, data)
			return
		}
		if isJavaServletBodyError(err) || isMaxBytesError(err) {
			writeReadBodyError(w, err)
			return
		}
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	reply := EvaluateTransactionSignWeightWithRawBytes(api.backend, pbTx, rawBytes)
	data, err := marshalSignReplyWithComputedTx(responseTronJSON(w).withVisible(visible), reply, pbTx, rawBytes)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJavaServletJSON(w, data)
}

func (api *API) getApprovedList(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJavaServletJSON(w, []byte("{}"))
		return
	}
	pbTx, rawBytes, visible, err := api.decodeHTTPTransactionBody(r)
	if err != nil {
		var csErr *contractSizeNotEqualToOneError
		if errors.As(err, &csErr) {
			data, _ := json.Marshal(map[string]any{
				"result": map[string]any{
					"code":    "OTHER_ERROR",
					"message": "Invalid transaction: " + csErr.Error(),
				},
			})
			writeJavaServletJSON(w, data)
			return
		}
		if isJavaServletBodyError(err) || isMaxBytesError(err) {
			writeReadBodyError(w, err)
			return
		}
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	reply := EvaluateTransactionApprovedListWithRawBytes(api.backend, pbTx, rawBytes)
	data, err := marshalSignReplyWithComputedTx(responseTronJSON(w).withVisible(visible), reply, pbTx, rawBytes)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJavaServletJSON(w, data)
}

// ── /wallet/createCommonTransaction ──────────────────────────────────────────

func parseJSONInt64Field(m map[string]any, key string) (int64, bool, error) {
	raw, exists := m[key]
	if !exists || raw == nil {
		return 0, false, nil
	}
	switch v := raw.(type) {
	case json.Number:
		n, err := v.Int64()
		if err != nil {
			return 0, true, fmt.Errorf("invalid integer field %q", key)
		}
		return n, true, nil
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v {
			return 0, true, fmt.Errorf("invalid integer field %q", key)
		}
		return int64(v), true, nil
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if err != nil {
			return 0, true, fmt.Errorf("invalid integer field %q", key)
		}
		return n, true, nil
	default:
		return 0, true, fmt.Errorf("invalid integer field %q", key)
	}
}

func (api *API) createCommonTransaction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	raw, err := api.readDecodedJavaServletBody(r)
	if err != nil {
		writeReadBodyError(w, err)
		return
	}
	bodyJSON, paramErr := decodeHTTPPostParams(r, raw)
	if paramErr != nil {
		writeHTTPProcessError(w, paramErr)
		return
	}
	jsonObj, err := parseJavaJSONObject(bodyJSON)
	if err != nil {
		writeHTTPProcessError(w, invalidJSONBodyErr())
		return
	}
	dec := json.NewDecoder(bytes.NewReader(bodyJSON))
	dec.UseNumber()
	var meta map[string]any
	if err := dec.Decode(&meta); err != nil || meta == nil {
		writeHTTPProcessError(w, invalidJSONBodyErr())
		return
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		writeHTTPProcessError(w, invalidJSONBodyErr())
		return
	}
	ctRaw, hasCT := meta["contractType"]
	if !hasCT || ctRaw == nil {
		writeHTTPProcessError(w, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
			"Field 'contractType' is missing", true))
		return
	}
	ctName, ok := ctRaw.(string)
	if !ok {
		writeHTTPProcessError(w, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
			"invalid contractType: expect a ContractType name", true))
		return
	}
	ctVal, ok := corepb.Transaction_Contract_ContractType_value[ctName]
	if !ok {
		writeHTTPProcessError(w, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
			"invalid contractType: expect a ContractType name", true))
		return
	}
	ct := corepb.Transaction_Contract_ContractType(ctVal)
	msg, err := NewContractMessage(ct)
	if err != nil {
		writeHTTPProcessError(w, newJavaHTTPException("org.tron.core.exception.ContractValidateException", err.Error(), true))
		return
	}

	visible := jsonObj.getJavaVisible()
	permID64, hasPermID, err := parseJSONInt64Field(meta, "Permission_id")
	if err != nil || (hasPermID && (permID64 < 0 || permID64 > math.MaxInt32)) {
		writeJSONError(w, http.StatusBadRequest, errors.New("invalid Permission_id"))
		return
	}
	permID := int32(permID64)
	feeLimit, hasFeeLimit, err := parseJSONInt64Field(meta, "fee_limit")
	if err != nil || (hasFeeLimit && feeLimit < 0) {
		writeJSONError(w, http.StatusBadRequest, errors.New("invalid fee_limit"))
		return
	}
	extraDataStr, _ := meta["extra_data"].(string)

	// Normalize TRON hex/Base58 bytes fields into base64 for protojson.Unmarshal.
	normalized, err := normalizeProtoJSONBytesFields(meta, msg.ProtoReflect().Descriptor(), visible)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	delete(normalized, "contractType")
	delete(normalized, "visible")
	delete(normalized, "Permission_id")
	delete(normalized, "fee_limit")
	delete(normalized, "extra_data")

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
	if extraDataStr != "" && tx.RawData != nil {
		if visible {
			tx.RawData.Data = []byte(extraDataStr)
		} else {
			decExtra, err := hex.DecodeString(strings.TrimPrefix(strings.TrimPrefix(extraDataStr, "0x"), "0X"))
			if err != nil {
				writeJSONError(w, http.StatusBadRequest, errors.New("invalid extra_data hex"))
				return
			}
			tx.RawData.Data = decExtra
		}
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
	// Match java-tron Util.printCreateTransaction (Util.java:235-239):
	// always include top-level "visible" (both true and false).
	result["visible"] = visible
	data, _ := json.Marshal(result)
	writeJavaServletJSON(w, data)
}

// normalizeProtoJSONBytesFields converts hex/Base58 string values of protobuf
// `bytes` and `repeated bytes` fields into standard JSON base64 strings and
// converts TRON map-entry arrays (`[{"key": k, "value": v}]`) into JSON objects
// so protojson can unmarshal TRON HTTP JSON payloads cleanly without precision loss.
func normalizeProtoJSONBytesFields(src map[string]any, desc protoreflect.MessageDescriptor, visible bool) (map[string]any, error) {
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
		case fd.IsMap():
			valDesc := fd.MapValue()
			normalizeMapVal := func(val any) (any, error) {
				if val == nil {
					return proto3ZeroJSONValue(valDesc), nil
				}
				switch valDesc.Kind() {
				case protoreflect.BytesKind:
					if s, ok := val.(string); ok {
						return decodeTronBytesField(valDesc, s, visible)
					}
				case protoreflect.MessageKind:
					if m, ok := val.(map[string]any); ok {
						return normalizeProtoJSONBytesFields(m, valDesc.Message(), visible)
					}
				}
				return val, nil
			}
			switch mv := v.(type) {
			case []any:
				obj := make(map[string]any, len(mv))
				for _, entry := range mv {
					em, ok := entry.(map[string]any)
					if !ok {
						return nil, fmt.Errorf("invalid map entry for %s", k)
					}
					rawKey, hasKey := em["key"]
					if !hasKey {
						return nil, fmt.Errorf("missing map key for %s", k)
					}
					keyStr, err := formatProtoJSONMapKey(rawKey)
					if err != nil {
						return nil, fmt.Errorf("invalid map key for %s: %w", k, err)
					}
					nv, err := normalizeMapVal(em["value"])
					if err != nil {
						return nil, err
					}
					obj[keyStr] = nv
				}
				out[k] = obj
			case map[string]any:
				obj := make(map[string]any, len(mv))
				for mk, mvVal := range mv {
					nv, err := normalizeMapVal(mvVal)
					if err != nil {
						return nil, err
					}
					obj[mk] = nv
				}
				out[k] = obj
			default:
				out[k] = v
			}
		case fd.Kind() == protoreflect.BytesKind && !fd.IsList():
			if s, ok := v.(string); ok {
				decoded, err := decodeTronBytesField(fd, s, visible)
				if err != nil {
					return nil, err
				}
				out[k] = decoded
			} else {
				out[k] = v
			}
		case fd.Kind() == protoreflect.BytesKind && fd.IsList():
			if arr, ok := v.([]any); ok {
				res := make([]any, len(arr))
				for i, item := range arr {
					if s, ok := item.(string); ok {
						decoded, err := decodeTronBytesField(fd, s, visible)
						if err != nil {
							return nil, err
						}
						res[i] = decoded
					} else {
						res[i] = item
					}
				}
				out[k] = res
			} else {
				out[k] = v
			}
		case fd.Kind() == protoreflect.MessageKind && !fd.IsList():
			if m, ok := v.(map[string]any); ok {
				sub, err := normalizeProtoJSONBytesFields(m, fd.Message(), visible)
				if err != nil {
					return nil, err
				}
				out[k] = sub
			} else {
				out[k] = v
			}
		case fd.Kind() == protoreflect.MessageKind && fd.IsList():
			if arr, ok := v.([]any); ok {
				res := make([]any, len(arr))
				for i, item := range arr {
					if m, ok := item.(map[string]any); ok {
						sub, err := normalizeProtoJSONBytesFields(m, fd.Message(), visible)
						if err != nil {
							return nil, err
						}
						res[i] = sub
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
	return out, nil
}

func formatProtoJSONMapKey(rawKey any) (string, error) {
	switch kv := rawKey.(type) {
	case string:
		return kv, nil
	case json.Number:
		return kv.String(), nil
	case bool:
		return strconv.FormatBool(kv), nil
	case float64:
		return strconv.FormatInt(int64(kv), 10), nil
	default:
		return "", fmt.Errorf("unsupported map key type %T", rawKey)
	}
}

func proto3ZeroJSONValue(fd protoreflect.FieldDescriptor) any {
	switch fd.Kind() {
	case protoreflect.BoolKind:
		return false
	case protoreflect.StringKind, protoreflect.BytesKind:
		return ""
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return map[string]any{}
	default:
		return 0
	}
}

// marshalStructuredContractProto deterministically serializes a contract
// message reconstructed from structured TRON HTTP JSON. For protobuf map fields
// supplied as TRON's ordered [{"key": k, "value": v}] array (such as
// ProposalCreateContract.parameters), it preserves exact Java LinkedHashMap
// insertion order in the wire bytes so the resulting Any.Value and SHA-256 txID
// remain stable and identical to java-tron.
func marshalStructuredContractProto(msg proto.Message, rawVal map[string]any, visible bool) ([]byte, error) {
	refl := msg.ProtoReflect()
	desc := refl.Descriptor()
	fields := desc.Fields()

	orderedMaps := make(map[protoreflect.FieldNumber][]any)
	for k, v := range rawVal {
		arr, ok := v.([]any)
		if !ok || len(arr) <= 1 {
			continue
		}
		fd := fields.ByName(protoreflect.Name(k))
		if fd == nil {
			fd = fields.ByJSONName(k)
		}
		if fd != nil && fd.IsMap() {
			orderedMaps[fd.Number()] = arr
		}
	}
	if len(orderedMaps) == 0 {
		return (proto.MarshalOptions{Deterministic: true}).Marshal(msg)
	}

	sortedFields := make([]protoreflect.FieldDescriptor, fields.Len())
	for i := 0; i < fields.Len(); i++ {
		sortedFields[i] = fields.Get(i)
	}
	sort.Slice(sortedFields, func(i, j int) bool {
		return sortedFields[i].Number() < sortedFields[j].Number()
	})

	detMarshal := proto.MarshalOptions{Deterministic: true}
	var out []byte
	for _, fd := range sortedFields {
		if !refl.Has(fd) {
			continue
		}
		if rawArr, isOrdered := orderedMaps[fd.Number()]; isOrdered {
			// Deduplicate keys preserving first-seen insertion order with last
			// value, matching Java LinkedHashMap.put semantics.
			type orderedEntry struct {
				key string
				raw map[string]any
			}
			var dedup []orderedEntry
			idxByKey := make(map[string]int, len(rawArr))
			for _, item := range rawArr {
				em, ok := item.(map[string]any)
				if !ok {
					continue
				}
				keyStr, err := formatProtoJSONMapKey(em["key"])
				if err != nil {
					return nil, err
				}
				if pos, exists := idxByKey[keyStr]; exists {
					dedup[pos].raw = em
				} else {
					idxByKey[keyStr] = len(dedup)
					dedup = append(dedup, orderedEntry{key: keyStr, raw: em})
				}
			}
			fieldName := string(fd.Name())
			for _, entry := range dedup {
				singleRaw := map[string]any{fieldName: []any{entry.raw}}
				normSingle, err := normalizeProtoJSONBytesFields(singleRaw, desc, visible)
				if err != nil {
					return nil, err
				}
				vb, err := json.Marshal(normSingle)
				if err != nil {
					return nil, err
				}
				entryMsg := refl.New().Interface()
				if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(vb, entryMsg); err != nil {
					return nil, fmt.Errorf("invalid contract parameter map entry: %w", err)
				}
				eb, err := detMarshal.Marshal(entryMsg)
				if err != nil {
					return nil, err
				}
				out = append(out, eb...)
			}
			continue
		}
		// Marshal non-ordered field deterministically in field-number order.
		fieldMsg := refl.New()
		fieldMsg.Set(fd, refl.Get(fd))
		fb, err := detMarshal.Marshal(fieldMsg.Interface())
		if err != nil {
			return nil, err
		}
		out = append(out, fb...)
	}
	return out, nil
}

func decodeTronBytesField(fd protoreflect.FieldDescriptor, val string, visible bool) ([]byte, error) {
	if val == "" {
		return []byte{}, nil
	}
	fieldName := string(fd.Name())
	lower := strings.ToLower(fieldName)
	if strings.Contains(lower, "address") || fieldName == "approved_list" {
		addr, err := parseAddress(val, visible)
		if err != nil {
			return nil, fmt.Errorf("invalid %s: %w", fieldName, err)
		}
		return append([]byte(nil), addr[:]...), nil
	}
	if visible && isVisibleNameStringField(fd.FullName()) {
		return []byte(val), nil
	}
	dec, err := hex.DecodeString(strings.TrimPrefix(strings.TrimPrefix(val, "0x"), "0X"))
	if err != nil {
		return nil, fmt.Errorf("invalid hex for %s: %w", fieldName, err)
	}
	return dec, nil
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
