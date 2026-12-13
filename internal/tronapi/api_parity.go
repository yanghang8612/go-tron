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
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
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
		if blockLookupNotFound(err) {
			writeJavaServletJSON(w, []byte("{}"))
			return
		}
		writeJSONError(w, http.StatusInternalServerError, err)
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
		// read/decode POST body -> PostParams -> JsonFormat.merge onto NumberMessage
		// (never inspecting query params on POST, rejecting empty POST with 1:1: Expected "{".,
		// rejecting "[]" with INVALID JSON body, and rejecting form-quoted "num":"2").
		var raw []byte
		if r.Body != nil && r.Body != http.NoBody {
			var readErr error
			raw, readErr = api.readDecodedJavaServletBody(r)
			if readErr != nil {
				writeReadBodyError(w, readErr)
				return
			}
		}
		bodyJSON, paramErr := decodeHTTPPostParams(r, raw)
		if paramErr != nil {
			writeHTTPProcessError(w, paramErr)
			return
		}
		if len(bodyJSON) > 0 {
			jsonObj, parseErr := parseJavaJSONObjectForVisiblePost(bodyJSON)
			if parseErr != nil {
				writeHTTPProcessError(w, parseErr)
				return
			}
			if jsonObj != nil {
				visible = jsonObj.getJavaVisible()
			}
		}
		var numMsg apipb.NumberMessage
		if err := mergeJavaJsonFormatMessage(bodyJSON, &numMsg, visible); err != nil {
			writeHTTPProcessError(w, err)
			return
		}
		num = numMsg.Num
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
		rawDataBytes, err = types.CanonicalJavaTransactionRawBytes(pbTx.RawData)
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

func marshalJSONNoEscapeHTML(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	b := buf.Bytes()
	if len(b) > 0 && b[len(b)-1] == '\n' {
		b = b[:len(b)-1]
	}
	return b, nil
}

// extractJavaJSONObjectField mirrors org.tron.json.JSONObject.getJSONObject(key):
// exact-case key lookup, null/absent -> (nil, false, nil), JSON object -> direct map,
// string -> auto-parsed JSON object (matching Fastjson/org.tron.json form conversion),
// any other type -> JSONException/INVALID JSON body.
func extractJavaJSONObjectField(m map[string]any, key string) (map[string]any, bool, error) {
	raw, exists := m[key]
	if !exists || raw == nil {
		return nil, false, nil
	}
	switch v := raw.(type) {
	case map[string]any:
		return v, true, nil
	case string:
		dec := json.NewDecoder(strings.NewReader(v))
		dec.UseNumber()
		var sub map[string]any
		if err := dec.Decode(&sub); err != nil || sub == nil {
			return nil, true, invalidJSONBodyErr()
		}
		var trailing any
		if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
			return nil, true, invalidJSONBodyErr()
		}
		return sub, true, nil
	default:
		return nil, true, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
			fmt.Sprintf("Field '%s' is not an object", key), true)
	}
}

// extractJavaJSONArrayField mirrors org.tron.json.JSONObject.getJSONArray(key):
// exact-case key lookup, null/absent -> (nil, false, nil), JSON array -> direct slice,
// string -> auto-parsed JSON array, any other type -> error.
func extractJavaJSONArrayField(m map[string]any, key string) ([]any, bool, error) {
	raw, exists := m[key]
	if !exists || raw == nil {
		return nil, false, nil
	}
	switch v := raw.(type) {
	case []any:
		return v, true, nil
	case string:
		dec := json.NewDecoder(strings.NewReader(v))
		dec.UseNumber()
		var sub []any
		if err := dec.Decode(&sub); err != nil || sub == nil {
			return nil, true, invalidJSONBodyErr()
		}
		var trailing any
		if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
			return nil, true, invalidJSONBodyErr()
		}
		return sub, true, nil
	default:
		return nil, true, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
			fmt.Sprintf("Field '%s' is not an array", key), true)
	}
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

	// Decode exact-case map preserving arbitrary numbers (json.Number) for Java
	// Util.packTransaction (Util.java:358-425) + JsonFormat.merge.
	dec := json.NewDecoder(bytes.NewReader(bodyJSON))
	dec.UseNumber()
	var meta map[string]any
	if err := dec.Decode(&meta); err != nil || meta == nil {
		return nil, nil, visible, invalidJSONBodyErr()
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, nil, visible, invalidJSONBodyErr()
	}

	// Preserve optional go-tron PQ signature extension separately before Java JsonFormat.merge.
	var pqSigs []*corepb.PQAuthSig
	if rawPQ, hasPQ := meta["pq_auth_sig"]; hasPQ && rawPQ != nil {
		pqBytes, mErr := marshalJSONNoEscapeHTML(rawPQ)
		if mErr != nil {
			return nil, nil, visible, errors.New("invalid pq_auth_sig")
		}
		var pqEntries []json.RawMessage
		if err := json.Unmarshal(pqBytes, &pqEntries); err != nil {
			return nil, nil, visible, errors.New("invalid pq_auth_sig")
		}
		pqSigs, err = parsePQAuthSigsJSON(pqEntries)
		if err != nil {
			return nil, nil, visible, err
		}
		delete(meta, "pq_auth_sig")
	}

	rawDataMap, hasRawData, err := extractJavaJSONObjectField(meta, "raw_data")
	if err != nil {
		return nil, nil, visible, err
	}
	if !hasRawData || rawDataMap == nil {
		return nil, nil, visible, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
			"Field 'raw_data' is missing", true)
	}
	rawContracts, hasContracts, err := extractJavaJSONArrayField(rawDataMap, "contract")
	if err != nil {
		return nil, nil, visible, err
	}
	if !hasContracts || rawContracts == nil {
		return nil, nil, visible, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
			"Field 'contract' is missing", true)
	}
	if len(rawContracts) > 1 {
		return nil, nil, visible, &contractSizeNotEqualToOneError{count: len(rawContracts)}
	}

	rebuiltContracts := make([]any, 0, len(rawContracts))
	for _, item := range rawContracts {
		// Mirror java-tron Util.packTransaction (Util.java:383-420):
		// decode each contract's parameter.value as a JSON object via JsonFormat.merge,
		// replace ONLY parameter.value with hex bytes (never synthesizing type_url),
		// and skip malformed/unparseable individual contract entries.
		var cm map[string]any
		switch v := item.(type) {
		case map[string]any:
			cm = v
		case string:
			subDec := json.NewDecoder(strings.NewReader(v))
			subDec.UseNumber()
			if err := subDec.Decode(&cm); err != nil || cm == nil {
				continue
			}
		default:
			continue
		}
		paramObj, hasParam, pErr := extractJavaJSONObjectField(cm, "parameter")
		if pErr != nil || !hasParam || paramObj == nil {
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
		innerMsg, err := NewContractMessage(ct)
		if err != nil {
			continue
		}
		// parameter.value MUST be a JSON object (or stringified JSON object) — raw hex
		// strings like "1801" fail JSONObject.getJSONObject("value") and skip the contract.
		valObj, hasVal, vErr := extractJavaJSONObjectField(paramObj, "value")
		if vErr != nil || !hasVal || valObj == nil {
			continue
		}
		valJSON, err := marshalJSONNoEscapeHTML(valObj)
		if err != nil {
			continue
		}
		if err := mergeJavaJsonFormatMessage(valJSON, innerMsg, visible); err != nil {
			continue
		}
		paramBytes, err := marshalStructuredContractProto(innerMsg, valObj, visible)
		if err != nil {
			continue
		}
		paramObj["value"] = hex.EncodeToString(paramBytes)
		cm["parameter"] = paramObj
		rebuiltContracts = append(rebuiltContracts, cm)
	}
	rawDataMap["contract"] = rebuiltContracts
	meta["raw_data"] = rawDataMap

	txJSON, err := marshalJSONNoEscapeHTML(meta)
	if err != nil {
		return nil, nil, visible, invalidJSONBodyErr()
	}
	var pbTx corepb.Transaction
	if err := mergeJavaJsonFormatMessage(txJSON, &pbTx, visible); err != nil {
		return nil, nil, visible, err
	}
	if len(pqSigs) > 0 {
		pbTx.PqAuthSig = pqSigs
	}
	rawBytes, err := types.CanonicalJavaTransactionRawBytes(pbTx.GetRawData())
	if err != nil {
		return nil, nil, visible, err
	}
	return &pbTx, rawBytes, visible, nil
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
		var jErr *javaHTTPException
		if errors.As(err, &jErr) {
			writeHTTPProcessError(w, err)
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
		var jErr *javaHTTPException
		if errors.As(err, &jErr) {
			writeHTTPProcessError(w, err)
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
	// Mirror java-tron CreateCommonTransactionServlet.doPost (lines 43-47):
	// merge contract fields via Java JsonFormat.merge FIRST (rejecting quoted integers
	// from form-urlencoded such as "amount":"1" BEFORE building), construct the transaction,
	// and apply Permission_id AFTER construction via Util.setTransactionPermissionId.
	if err := mergeJavaJsonFormatMessage(bodyJSON, msg, visible); err != nil {
		writeHTTPProcessError(w, err)
		return
	}

	var feeLimit int64
	if fl, hasFL, err := parseJSONInt64Field(meta, "fee_limit"); err == nil && hasFL && fl >= 0 {
		feeLimit = fl
	}
	tx, err := api.backend.BuildContractTransaction(ct, msg, feeLimit)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	if rawPerm, hasPerm := meta["Permission_id"]; hasPerm {
		permID, permErr := parseJavaPermissionIDValue(rawPerm)
		if permErr != nil {
			writeHTTPProcessError(w, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
				"invalid Permission_id: expect a 32-bit integer", true))
			return
		}
		if permID > 0 && tx.RawData != nil && len(tx.RawData.Contract) > 0 {
			tx.RawData.Contract[0].PermissionId = permID
		}
	}
	if extraDataStr, ok := meta["extra_data"].(string); ok && extraDataStr != "" && tx.RawData != nil {
		if visible {
			tx.RawData.Data = []byte(extraDataStr)
		} else {
			decExtra, err := decodeJavaHexString(extraDataStr)
			if err != nil {
				writeHTTPProcessError(w, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
					"invalid extra_data hex", true))
				return
			}
			tx.RawData.Data = decExtra
		}
	}
	writeVisibleTransactionJSON(w, tx, visible)
}

// parseJavaPermissionIDValue mirrors java-tron Util.setTransactionPermissionId (Util.java:537-556):
// accepts a 32-bit signed integer JSON number or decimal string; rejects floats, booleans,
// null, or out-of-int32-range values.
func parseJavaPermissionIDValue(raw any) (int32, error) {
	switch v := raw.(type) {
	case json.Number:
		s := v.String()
		n, err := strconv.ParseInt(s, 10, 32)
		if err != nil {
			return 0, err
		}
		return int32(n), nil
	case string:
		n, err := strconv.ParseInt(v, 10, 32)
		if err != nil {
			return 0, err
		}
		return int32(n), nil
	default:
		return 0, errors.New("invalid Permission_id")
	}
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
