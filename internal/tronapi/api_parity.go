package tronapi

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
		if blockLookupNotFound(err) {
			writeJavaServletJSON(w, []byte("{}"))
			return
		}
		writeJSONError(w, http.StatusInternalServerError, err)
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

type pqCanDelegateHTTPBackend interface {
	CanDelegateResourceWithPQ(common.Address, int64, corepb.ResourceCode, corepb.PQScheme) (*CanDelegateInfo, error)
}

type pqCanDelegateAtHTTPBackend interface {
	CanDelegateResourceWithPQAt(common.Address, int64, corepb.ResourceCode, corepb.PQScheme, uint64) (*CanDelegateInfo, error)
}

func parseHTTPPQSchemeField(raw json.RawMessage) (corepb.PQScheme, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return corepb.PQScheme_UNKNOWN_PQ_SCHEME, nil
	}
	var num int32
	if err := json.Unmarshal(raw, &num); err == nil {
		return corepb.PQScheme(num), nil
	}
	var name string
	if err := json.Unmarshal(raw, &name); err == nil {
		return parseHTTPPQSchemeString(name)
	}
	return 0, errors.New("invalid pq_scheme")
}

func parseHTTPPQSchemeString(s string) (corepb.PQScheme, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return corepb.PQScheme_UNKNOWN_PQ_SCHEME, nil
	}
	if n, err := strconv.ParseInt(s, 10, 32); err == nil {
		return corepb.PQScheme(n), nil
	}
	if v, ok := corepb.PQScheme_value[s]; ok {
		return corepb.PQScheme(v), nil
	}
	return 0, errors.New("invalid pq_scheme")
}

func (api *API) handleGetCanDelegatedMaxSize(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var (
		ownerStr string
		resType  int32
		pqScheme corepb.PQScheme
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
		if ps := q.Get("pq_scheme"); ps != "" {
			scheme, err := parseHTTPPQSchemeString(ps)
			if err != nil {
				http.Error(w, "invalid pq_scheme", http.StatusBadRequest)
				return
			}
			pqScheme = scheme
		}
	} else {
		var body struct {
			OwnerAddress string          `json:"owner_address"`
			Type         int32           `json:"type"`
			PQScheme     json.RawMessage `json:"pq_scheme"`
			Visible      bool            `json:"visible"`
		}
		if !api.decodeQueryBody(w, r, &body) {
			return
		}
		ownerStr = body.OwnerAddress
		resType = body.Type
		visible = body.Visible
		if len(body.PQScheme) > 0 {
			scheme, err := parseHTTPPQSchemeField(body.PQScheme)
			if err != nil {
				http.Error(w, "invalid pq_scheme", http.StatusBadRequest)
				return
			}
			pqScheme = scheme
		}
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
		if pqScheme != 0 && api.archiveOpt.pqCanDelegate != nil {
			info, err = api.archiveOpt.pqCanDelegate.CanDelegateResourceWithPQ(addr, 0, corepb.ResourceCode(resType), pqScheme)
		} else {
			info, err = api.backend.CanDelegateResource(addr, 0, corepb.ResourceCode(resType))
		}
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		if pqScheme != 0 && api.archiveOpt.pqCanDelegateAt != nil {
			info, err = api.archiveOpt.pqCanDelegateAt.CanDelegateResourceWithPQAt(addr, 0, corepb.ResourceCode(resType), pqScheme, blockNum)
		} else {
			info, err = api.backend.CanDelegateResourceAt(addr, 0, corepb.ResourceCode(resType), blockNum)
		}
	}
	if err != nil {
		if isPrunedHistoryError(err) {
			writeJSONError(w, http.StatusGone, err)
			return
		}
		writeBackendError(w, err)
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

type effectiveContractAny struct {
	payloadDesc protoreflect.MessageDescriptor
	valueTagEnd int
}

var (
	admissionContractDesc = (&corepb.Transaction_Contract{}).ProtoReflect().Descriptor()
	admissionAnyDesc      = (&anypb.Any{}).ProtoReflect().Descriptor()
)

func anyTypeURLMatchesFullName(typeURL []byte, fullName protoreflect.FullName) bool {
	slash := bytes.LastIndexByte(typeURL, '/')
	if slash < 0 {
		return false
	}
	return string(typeURL[slash+1:]) == string(fullName)
}

func resolveAdmissionContractAny(b []byte, baseOffset int, budgetLeft int) (*effectiveContractAny, error) {
	left := budgetLeft
	var (
		contractType int32
		lastTypeURL  []byte
		hasTypeURL   bool
		valueTagEnd  = -1
	)
	off := 0
	for off < len(b) {
		num, wt, n := protowire.ConsumeTag(b[off:])
		if n < 0 {
			return nil, errors.New("malformed tag")
		}
		if left <= 0 {
			return nil, errors.New("over budget")
		}
		left--
		if wt == protowire.StartGroupType || wt == protowire.EndGroupType {
			return nil, errors.New("group wire type")
		}
		off += n
		switch {
		case num == 1 && wt == protowire.VarintType:
			v, m := protowire.ConsumeVarint(b[off:])
			if m < 0 {
				return nil, errors.New("malformed contract type")
			}
			contractType = int32(v)
			off += m
		case num == 2 && wt == protowire.BytesType:
			paramBytes, m := protowire.ConsumeBytes(b[off:])
			if m < 0 {
				return nil, errors.New("malformed contract parameter")
			}
			paramStart := off + (m - len(paramBytes))
			off += m
			pOff := 0
			for pOff < len(paramBytes) {
				pNum, pWt, pn := protowire.ConsumeTag(paramBytes[pOff:])
				if pn < 0 {
					return nil, errors.New("malformed tag")
				}
				if left <= 0 {
					return nil, errors.New("over budget")
				}
				left--
				if pWt == protowire.StartGroupType || pWt == protowire.EndGroupType {
					return nil, errors.New("group wire type")
				}
				pOff += pn
				switch {
				case pNum == 1 && pWt == protowire.BytesType:
					urlBytes, pm := protowire.ConsumeBytes(paramBytes[pOff:])
					if pm < 0 {
						return nil, errors.New("malformed type_url")
					}
					lastTypeURL = urlBytes
					hasTypeURL = true
					pOff += pm
				case pNum == 2 && pWt == protowire.BytesType:
					valueTagEnd = baseOffset + paramStart + pOff
					_, pm := protowire.ConsumeBytes(paramBytes[pOff:])
					if pm < 0 {
						return nil, errors.New("malformed any value")
					}
					pOff += pm
				default:
					pm := protowire.ConsumeFieldValue(pNum, pWt, paramBytes[pOff:])
					if pm < 0 {
						return nil, errors.New("malformed field value")
					}
					pOff += pm
				}
			}
		default:
			m := protowire.ConsumeFieldValue(num, wt, b[off:])
			if m < 0 {
				return nil, errors.New("malformed field value")
			}
			off += m
		}
	}
	msg, err := NewContractMessage(corepb.Transaction_Contract_ContractType(contractType))
	if err != nil || msg == nil || !hasTypeURL {
		return &effectiveContractAny{valueTagEnd: valueTagEnd}, nil
	}
	payloadDesc := msg.ProtoReflect().Descriptor()
	if !anyTypeURLMatchesFullName(lastTypeURL, payloadDesc.FullName()) {
		return &effectiveContractAny{valueTagEnd: valueTagEnd}, nil
	}
	return &effectiveContractAny{
		payloadDesc: payloadDesc,
		valueTagEnd: valueTagEnd,
	}, nil
}

// CheckProtobufMessageAdmission mirrors java-tron ProtobufAdmissionGuard /
// GuardedRequestMarshaller (ProtobufAdmissionGuard.java:34-250, GuardedRequestMarshaller.java:33-179):
// rejects malformed protobuf wire bytes (incl. zero tag "00"), legacy group
// wire types, depth > 32, and > 50,000 field occurrences (including the
// concrete unpacked Transaction.Contract.parameter Any payload) before proto.Unmarshal.
func CheckProtobufMessageAdmission(raw []byte, rootDesc protoreflect.MessageDescriptor) error {
	const (
		maxOccurrences = 50000
		maxDepth       = 32
	)
	used := 0
	var scan func(b []byte, baseOffset int, desc protoreflect.MessageDescriptor, effective *effectiveContractAny, depth int) error
	scan = func(b []byte, baseOffset int, desc protoreflect.MessageDescriptor, effective *effectiveContractAny, depth int) error {
		if depth > maxDepth {
			return errors.New("too deep")
		}
		off := 0
		for off < len(b) {
			num, wt, n := protowire.ConsumeTag(b[off:])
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
			off += n
			var childDesc protoreflect.MessageDescriptor
			if wt == protowire.BytesType && desc != nil {
				if desc == admissionAnyDesc && num == 2 {
					if effective != nil && baseOffset+off == effective.valueTagEnd {
						childDesc = effective.payloadDesc
					}
				} else if fd := desc.Fields().ByNumber(num); fd != nil && fd.Kind() == protoreflect.MessageKind {
					childDesc = fd.Message()
				}
			}
			if childDesc != nil {
				sub, m := protowire.ConsumeBytes(b[off:])
				if m < 0 {
					return errors.New("malformed length-delimited field")
				}
				subOffset := baseOffset + off + (m - len(sub))
				off += m
				var nextEffective *effectiveContractAny
				if childDesc == admissionContractDesc {
					var err error
					nextEffective, err = resolveAdmissionContractAny(sub, subOffset, maxOccurrences-used)
					if err != nil {
						return err
					}
				} else if desc == admissionContractDesc {
					nextEffective = effective
				}
				if err := scan(sub, subOffset, childDesc, nextEffective, depth+1); err != nil {
					return err
				}
				continue
			}
			m := protowire.ConsumeFieldValue(num, wt, b[off:])
			if m < 0 {
				return errors.New("malformed field value")
			}
			off += m
		}
		return nil
	}
	return scan(raw, 0, rootDesc, nil, 1)
}

func checkJavaProtobufAdmission(raw []byte) error {
	return CheckProtobufMessageAdmission(raw, (&corepb.Transaction{}).ProtoReflect().Descriptor())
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
	rawWire, readErr := api.readLimitedBody(r)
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
	// Normalize unknown protobuf fields in place BEFORE constructing types.Transaction
	// so response txid, ValidateTransaction, BroadcastTransaction, txpool, and gossip
	// all operate on the exact protobuf-java canonical transaction representation.
	types.NormalizeJavaTransactionProto(&pbTx)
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
	//     field-number order, ": " spacing, raw hex Any.value without unpacking, wire
	//     map insertion order, and no computed txID/raw_data_hex);
	//   - message is raw UTF-8 (result.getMessage().toStringUtf8()), NOT hex-encoded.
	txJSONStr := marshalJavaJsonFormatStringWithWire(pbTx.ProtoReflect(), raw, true)
	resp := map[string]any{
		"txid":        txID,
		"transaction": txJSONStr,
	}

	result := Broadcast(api.backend, tx)
	resp["result"] = result.Result
	resp["code"] = result.Code.String()
	resp["message"] = string(result.Message)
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
		if !api.decodeQueryBody(w, r, &body) {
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
		writeBackendError(w, err)
		return
	}
	if wrapper == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}
	data, err := responseTronJSON(w).withVisible(visible).marshal(wrapper)
	if err != nil {
		writeBackendError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

// ── /wallet/totaltransaction ─────────────────────────────────────────────────

func (api *API) totalTransaction(w http.ResponseWriter, r *http.Request) {
	total, err := api.backend.TotalTransaction()
	if err != nil {
		writeBackendError(w, err)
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
		var cve *ContractValidateError
		if errors.As(err, &cve) {
			writeBuildContractError(w, err)
		} else {
			writeHTTPProcessError(w, err)
		}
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
			writeBackendError(w, err)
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

func isJavaJSONNullLiteral(s string) bool {
	trimmed := trimJavaASCII([]byte(s))
	return len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null"))
}

// extractJavaJSONNodeObject mirrors org.tron.json.JSONObject.getJSONObject(key) +
// JSON.parseObject: exact-case key lookup, missing/null/blank/"null" -> (nil, nil),
// object -> direct node, string -> full-consumption Java/Jackson parse (accepting
// unquoted keys, single quotes, comments, trailing commas, and BigDecimal normalization),
// non-object JSON string -> "can not cast to JSONObject.", malformed string -> "INVALID JSON body",
// any other type -> "Field '<key>' is not an object".
func extractJavaJSONNodeObject(obj *javaJSONNode, key string) (*javaJSONNode, error) {
	if obj == nil || obj.kind != jObject {
		return nil, nil
	}
	child, exists := obj.fields[key]
	if !exists || child == nil || child.kind == jNull {
		return nil, nil
	}
	switch child.kind {
	case jObject:
		return child, nil
	case jString:
		if isJavaJSONNullLiteral(child.str) {
			return nil, nil
		}
		parsed, err := parseJavaJSONValueNode(child.stringifiedJSONBytes())
		if err != nil {
			return nil, invalidJSONBodyErr()
		}
		if parsed == nil || parsed.kind == jNull {
			return nil, nil
		}
		if parsed.kind != jObject {
			return nil, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
				"can not cast to JSONObject.", true)
		}
		return parsed, nil
	default:
		return nil, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
			fmt.Sprintf("Field '%s' is not an object", key), true)
	}
}

// extractJavaJSONNodeArray mirrors org.tron.json.JSONObject.getJSONArray(key) +
// JSON.parseArray.
func extractJavaJSONNodeArray(obj *javaJSONNode, key string) (*javaJSONNode, error) {
	if obj == nil || obj.kind != jObject {
		return nil, nil
	}
	child, exists := obj.fields[key]
	if !exists || child == nil || child.kind == jNull {
		return nil, nil
	}
	switch child.kind {
	case jArray:
		return child, nil
	case jString:
		if isJavaJSONNullLiteral(child.str) {
			return nil, nil
		}
		parsed, err := parseJavaJSONValueNode(child.stringifiedJSONBytes())
		if err != nil {
			return nil, invalidJSONBodyErr()
		}
		if parsed == nil || parsed.kind == jNull {
			return nil, nil
		}
		if parsed.kind != jArray {
			return nil, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
				"can not cast to JSONArray.", true)
		}
		return parsed, nil
	default:
		return nil, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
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
	// Parse once with Java/Jackson parser preserving field order, non-strict syntax
	// (unquoted keys, single quotes, comments, trailing commas), and BigDecimal number
	// normalization (e.g. 1.0 and 1e0 -> 1) matching Util.packTransaction (Util.java:358-425).
	jsonObj, err := parseJavaJSONObject(bodyJSON)
	if err != nil {
		return nil, nil, false, invalidJSONBodyErr()
	}
	visible := jsonObj.getJavaVisible()

	// Preserve optional go-tron PQ signature extension separately before Java JsonFormat.merge.
	var pqSigs []*corepb.PQAuthSig
	if rawPQ, hasPQ := jsonObj.fields["pq_auth_sig"]; hasPQ && rawPQ != nil && rawPQ.kind != jNull {
		var pqSB strings.Builder
		rawPQ.writeCompactJSON(&pqSB)
		var pqEntries []json.RawMessage
		if err := json.Unmarshal([]byte(pqSB.String()), &pqEntries); err != nil {
			return nil, nil, visible, errors.New("invalid pq_auth_sig")
		}
		pqSigs, err = parsePQAuthSigsJSON(pqEntries)
		if err != nil {
			return nil, nil, visible, err
		}
		jsonObj.deleteField("pq_auth_sig")
	}

	rawDataNode, err := extractJavaJSONNodeObject(jsonObj, "raw_data")
	if err != nil {
		return nil, nil, visible, err
	}
	if rawDataNode == nil {
		return nil, nil, visible, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
			"Field 'raw_data' is missing", true)
	}
	contractsNode, err := extractJavaJSONNodeArray(rawDataNode, "contract")
	if err != nil {
		return nil, nil, visible, err
	}
	if contractsNode == nil {
		return nil, nil, visible, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
			"Field 'contract' is missing", true)
	}
	if len(contractsNode.elems) > 1 {
		return nil, nil, visible, &contractSizeNotEqualToOneError{count: len(contractsNode.elems)}
	}

	rebuiltContracts := make([]*javaJSONNode, 0, len(contractsNode.elems))
	for _, item := range contractsNode.elems {
		// Mirror java-tron Util.packTransaction (Util.java:383-420):
		// decode each contract's parameter.value as a JSON object via JsonFormat.merge,
		// replace ONLY parameter.value with hex bytes (never synthesizing type_url),
		// and skip malformed/unparseable individual contract entries.
		if item == nil {
			continue
		}
		var cm *javaJSONNode
		switch item.kind {
		case jObject:
			cm = item
		case jString:
			if isJavaJSONNullLiteral(item.str) {
				continue
			}
			parsed, pErr := parseJavaJSONValueNode(item.stringifiedJSONBytes())
			if pErr != nil || parsed == nil || parsed.kind != jObject {
				continue
			}
			cm = parsed
		default:
			continue
		}
		paramObj, pErr := extractJavaJSONNodeObject(cm, "parameter")
		if pErr != nil || paramObj == nil {
			continue
		}
		ctName, hasCT := cm.getJavaString("type")
		if !hasCT || ctName == "" {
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
		valObj, vErr := extractJavaJSONNodeObject(paramObj, "value")
		if vErr != nil || valObj == nil {
			continue
		}
		var valSB strings.Builder
		valObj.writeCompactJSON(&valSB)
		orderedMaps, err := mergeJavaJsonFormatMessageWithOrderedMaps([]byte(valSB.String()), innerMsg, visible)
		if err != nil {
			continue
		}
		paramBytes, err := marshalStructuredContractProtoOrdered(innerMsg, orderedMaps)
		if err != nil {
			continue
		}
		paramObj.setField("value", &javaJSONNode{kind: jString, str: hex.EncodeToString(paramBytes)})
		cm.setField("parameter", paramObj)
		rebuiltContracts = append(rebuiltContracts, cm)
	}
	rawDataNode.setField("contract", &javaJSONNode{kind: jArray, elems: rebuiltContracts})
	jsonObj.setField("raw_data", rawDataNode)

	var txSB strings.Builder
	jsonObj.writeCompactJSON(&txSB)
	var pbTx corepb.Transaction
	if err := mergeJavaJsonFormatMessage([]byte(txSB.String()), &pbTx, visible); err != nil {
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
	if r.Method == http.MethodGet {
		return
	}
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
		writeBackendError(w, err)
		return
	}
	writeJavaServletJSON(w, data)
}

func (api *API) getApprovedList(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		return
	}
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
		writeBackendError(w, err)
		return
	}
	writeJavaServletJSON(w, data)
}

// ── /wallet/createCommonTransaction ──────────────────────────────────────────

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
	ctName, hasCT := jsonObj.getJavaString("contractType")
	if !hasCT {
		writeHTTPProcessError(w, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
			"Field 'contractType' is missing", true))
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
	// merge contract fields via Java JsonFormat.merge FIRST (preserving ordered map
	// entries such as ProposalCreateContract.parameters matching Java LinkedHashMap,
	// P2-R21-08), construct the transaction (without applying request-level fee_limit
	// or extra_data), and apply Permission_id AFTER construction via Util.setTransactionPermissionId.
	orderedMaps, err := mergeJavaJsonFormatMessageWithOrderedMaps(bodyJSON, msg, visible)
	if err != nil {
		writeHTTPProcessError(w, err)
		return
	}

	tx, err := api.backend.BuildContractTransaction(ct, msg, 0)
	if err != nil {
		var cve *ContractValidateError
		if errors.As(err, &cve) {
			writeBuildContractError(w, err)
			return
		}
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	if len(orderedMaps) > 0 && tx != nil && tx.RawData != nil && len(tx.RawData.Contract) > 0 &&
		tx.RawData.Contract[0] != nil && tx.RawData.Contract[0].Parameter != nil {
		orderedBytes, mErr := marshalStructuredContractProtoOrdered(msg, orderedMaps)
		if mErr != nil {
			writeJSONError(w, http.StatusInternalServerError, mErr)
			return
		}
		tx.RawData.Contract[0].Parameter.Value = orderedBytes
	}
	permID, permErr := parseJavaPermissionIDNode(jsonObj)
	if permErr != nil {
		writeHTTPProcessError(w, permErr)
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
	result := opts.transactionMap(tx)
	// Match java-tron Util.printCreateTransaction (Util.java:235-239):
	// always include top-level "visible" (both true and false).
	result["visible"] = visible
	data, _ := json.Marshal(result)
	writeJavaServletJSON(w, data)
}

func appendJavaProtoWireField(buf []byte, num protowire.Number, fd protoreflect.FieldDescriptor, v protoreflect.Value) ([]byte, error) {
	switch fd.Kind() {
	case protoreflect.BoolKind:
		var b uint64
		if v.Bool() {
			b = 1
		}
		buf = protowire.AppendTag(buf, num, protowire.VarintType)
		return protowire.AppendVarint(buf, b), nil
	case protoreflect.Int32Kind, protoreflect.Int64Kind:
		buf = protowire.AppendTag(buf, num, protowire.VarintType)
		return protowire.AppendVarint(buf, uint64(v.Int())), nil
	case protoreflect.Sint32Kind, protoreflect.Sint64Kind:
		buf = protowire.AppendTag(buf, num, protowire.VarintType)
		return protowire.AppendVarint(buf, protowire.EncodeZigZag(v.Int())), nil
	case protoreflect.Uint32Kind, protoreflect.Uint64Kind:
		buf = protowire.AppendTag(buf, num, protowire.VarintType)
		return protowire.AppendVarint(buf, v.Uint()), nil
	case protoreflect.Fixed32Kind:
		buf = protowire.AppendTag(buf, num, protowire.Fixed32Type)
		return protowire.AppendFixed32(buf, uint32(v.Uint())), nil
	case protoreflect.Sfixed32Kind:
		buf = protowire.AppendTag(buf, num, protowire.Fixed32Type)
		return protowire.AppendFixed32(buf, uint32(v.Int())), nil
	case protoreflect.Fixed64Kind:
		buf = protowire.AppendTag(buf, num, protowire.Fixed64Type)
		return protowire.AppendFixed64(buf, v.Uint()), nil
	case protoreflect.Sfixed64Kind:
		buf = protowire.AppendTag(buf, num, protowire.Fixed64Type)
		return protowire.AppendFixed64(buf, uint64(v.Int())), nil
	case protoreflect.FloatKind:
		buf = protowire.AppendTag(buf, num, protowire.Fixed32Type)
		return protowire.AppendFixed32(buf, math.Float32bits(float32(v.Float()))), nil
	case protoreflect.DoubleKind:
		buf = protowire.AppendTag(buf, num, protowire.Fixed64Type)
		return protowire.AppendFixed64(buf, math.Float64bits(v.Float())), nil
	case protoreflect.EnumKind:
		buf = protowire.AppendTag(buf, num, protowire.VarintType)
		return protowire.AppendVarint(buf, uint64(v.Enum())), nil
	case protoreflect.StringKind:
		buf = protowire.AppendTag(buf, num, protowire.BytesType)
		return protowire.AppendString(buf, v.String()), nil
	case protoreflect.BytesKind:
		buf = protowire.AppendTag(buf, num, protowire.BytesType)
		return protowire.AppendBytes(buf, v.Bytes()), nil
	case protoreflect.MessageKind, protoreflect.GroupKind:
		mb, err := (proto.MarshalOptions{Deterministic: true}).Marshal(v.Message().Interface())
		if err != nil {
			return nil, err
		}
		buf = protowire.AppendTag(buf, num, protowire.BytesType)
		return protowire.AppendBytes(buf, mb), nil
	default:
		return nil, fmt.Errorf("unsupported protobuf map field kind %v", fd.Kind())
	}
}

// marshalStructuredContractProtoOrdered deterministically serializes a contract
// message merged via mergeJavaJsonFormatMessageWithOrderedMaps. For protobuf map
// fields (such as ProposalCreateContract.parameters), it encodes every entry in
// exact Java LinkedHashMap insertion order with both field 1 (key) and field 2
// (value) always written (matching protobuf-java MapEntryLite.writeTo even when
// key or value defaulted to 0).
func marshalStructuredContractProtoOrdered(msg proto.Message, orderedMaps map[protoreflect.FullName][]orderedProtoMapEntry) ([]byte, error) {
	if len(orderedMaps) == 0 {
		return (proto.MarshalOptions{Deterministic: true}).Marshal(msg)
	}
	refl := msg.ProtoReflect()
	desc := refl.Descriptor()
	fields := desc.Fields()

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
		if entries, ok := orderedMaps[fd.FullName()]; ok && fd.IsMap() && len(entries) > 0 {
			keyFD := fd.MapKey()
			valFD := fd.MapValue()
			for _, entry := range entries {
				var eb []byte
				var err error
				eb, err = appendJavaProtoWireField(eb, 1, keyFD, entry.key.Value())
				if err != nil {
					return nil, err
				}
				eb, err = appendJavaProtoWireField(eb, 2, valFD, entry.val)
				if err != nil {
					return nil, err
				}
				out = protowire.AppendTag(out, fd.Number(), protowire.BytesType)
				out = protowire.AppendBytes(out, eb)
			}
			continue
		}
		if !refl.Has(fd) {
			continue
		}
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
	case corepb.Transaction_Contract_ShieldedTransferContract:
		return &contractpb.ShieldedTransferContract{}, nil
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
